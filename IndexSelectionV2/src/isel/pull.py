"""Read-only pulls from crawlerdb: the split table and the full pool.

Every statement is a single read through `ReadOnlySession`, paced by
`pull.min_interval_s` and held by the read guard. The training sample and the
positives are derived from the full export (`isel.derive`), so they come from
the same read as every scored row. The full export reads each shard in key
ranges, one short `COPY ... (FORMAT CSV)` per range; pyarrow parses the CSV in
C++ and a worker thread writes it while the next range streams. No statement
sorts or aggregates on the server.

crawlerdb is YugabyteDB (YSQL). A shard table is hash-sharded on `url`, so its
key space is `yb_hash_code(url)` in [0, 65536) and a range is a primary-key scan
that only asks the tablets holding it.
"""

from __future__ import annotations

import logging
import queue
import shutil
import threading
import time
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pcsv
import pyarrow.parquet as pq
from psycopg import errors

from isel.config import YB_HASH_SPACE, Config
from isel.io import AtomicParquetWriter, atomic_write_json, read_json, write_parquet_atomic
from isel.pg import ByteRate, ReadOnlySession

BOOL, INT2, INT4, INT8, TEXT, FLOAT8, TSTZ = 16, 21, 23, 20, 25, 701, 1184
_ARROW = {BOOL: pa.bool_(), INT2: pa.int16(), INT4: pa.int32(), INT8: pa.int64(),
          TEXT: pa.string(), FLOAT8: pa.float64(), TSTZ: pa.timestamp("us", tz="UTC")}

# (column, SQL expression, type OID). `url_score` and `source` are pulled only
# for the forward-only baselines; `features.FORBIDDEN` keeps both out of models.
CRAWL_COLUMNS: tuple[tuple[str, str, int], ...] = (
    ("url", "url::text", TEXT),
    ("domain_id", "domain_id::int8", INT8),
    ("last_fetch_ok", "last_fetch_ok::timestamptz", TSTZ),
    ("title_len", "char_length(title)::int4", INT4),
    ("has_anchor", "(anchor_text IS NOT NULL)", BOOL),
    ("discovery_source_type", "discovery_source_type::int2", INT2),
    ("robots_bits", "robots_bits::int2", INT2),
    ("is_redirect", "is_redirect::bool", BOOL),
    ("redirect_hop_count", "redirect_hop_count::int4", INT4),
    ("has_json_ld", "has_json_ld::bool", BOOL),
    ("hreflang_count", "hreflang_count::int4", INT4),
    ("has_last_modified", "(last_modified IS NOT NULL)", BOOL),
    ("has_cache_control", "(cache_control IS NOT NULL)", BOOL),
    ("inlink_count_approx", "inlink_count_approx::int8", INT8),
    ("inlink_count_external", "inlink_count_external::int8", INT8),
    ("url_score", "url_score::float8", FLOAT8),
    ("source", "source::int2", INT2),
)
# The full export reads CSV: pyarrow parses it about 15x faster than psycopg decodes
# binary rows, and the server writes CSV no slower. A naive UTC timestamp keeps the text zone-free.
_CSV_EXPRESSIONS = {"last_fetch_ok": "(last_fetch_ok AT TIME ZONE 'UTC')"}
FULL_COLUMNS = tuple((name, _CSV_EXPRESSIONS.get(name, expr), oid)
                     for name, expr, oid in CRAWL_COLUMNS)
FULL_SCHEMA = pa.schema(
    [(name, _ARROW[oid]) for name, _, oid in FULL_COLUMNS] + [("shard", pa.int16())]
)
_CSV_NAMES = [name for name, _, _ in FULL_COLUMNS]
# PostgreSQL CSV: NULL is an unquoted empty field and an empty string is "".
_CSV_CONVERT = pcsv.ConvertOptions(
    column_types={name: (pa.timestamp("us") if oid == TSTZ else _ARROW[oid])
                  for name, _, oid in FULL_COLUMNS},
    true_values=["t"], false_values=["f"], null_values=[""],
    strings_can_be_null=True, quoted_strings_can_be_null=False)
_CSV_PARSE = pcsv.ParseOptions(newlines_in_values=True)
# A shard that hits its timeout or lock_timeout, or keeps failing serialization
# (a YugabyteDB read restart), is retried on the next run.
_RETRYABLE = (errors.QueryCanceled, errors.LockNotAvailable, errors.SerializationFailure)
_sleep = time.sleep

log = logging.getLogger(__name__)


def _shards(cfg: Config, shards: Iterable[int] | None) -> list[int]:
    chosen = list(shards) if shards else list(cfg.pull.shards)
    return chosen or list(range(cfg.crawlerdb.num_shards))


def _table_name(cfg: Config, shard: int) -> str:
    return cfg.crawlerdb.url_table_fmt.format(shard)


def _select_list(cfg: Config, columns: Sequence[tuple[str, str, int]] = CRAWL_COLUMNS) -> str:
    return ", ".join(f"{expr} AS {name}" for name, expr, _ in columns)


def _chunk_span(cfg: Config) -> int:
    """Hash codes per COPY."""
    return YB_HASH_SPACE // cfg.full.hash_chunks


def pull_dims(cfg: Config, session: ReadOnlySession, out_dir: Path) -> dict[str, Any]:
    """Writes the split-subdomain whitelist (host, migrated_at)."""
    rows = session.fetchall(
        f"SELECT host::text, migrated_at::timestamptz FROM {cfg.crawlerdb.split_table}")
    table = pa.table({"host": [r[0] for r in rows], "migrated_at": [r[1] for r in rows]},
                     schema=pa.schema([("host", pa.string()),
                                       ("migrated_at", pa.timestamp("us", tz="UTC"))]))
    write_parquet_atomic(table, out_dir / "split_hosts.parquet")
    return {"split_hosts": table.num_rows,
            "pending": sum(r[1] is None for r in rows)}


def full_sql(cfg: Config, shard: int, lo: int, hi: int, since: datetime | None = None) -> str:
    """One COPY over hash codes [lo, hi) of a shard; with `since`, only rows fetched from it."""
    keys = f"yb_hash_code(url) >= {int(lo)} AND yb_hash_code(url) < {int(hi)}"
    fetched = ("last_fetch_ok IS NOT NULL" if since is None
               else f"last_fetch_ok >= '{since.astimezone(UTC).isoformat()}'::timestamptz")
    return (f"COPY (SELECT {_select_list(cfg, FULL_COLUMNS)} FROM {_table_name(cfg, shard)} "
            f"WHERE {keys} AND {fetched}) TO STDOUT (FORMAT CSV)")


def _csv_table(data: bytes | bytearray, shard: int) -> pa.Table:
    """Parses one chunk of `full_sql` output into `FULL_SCHEMA` rows of `shard`."""
    if not data:
        return FULL_SCHEMA.empty_table()
    table = pcsv.read_csv(pa.BufferReader(data), pcsv.ReadOptions(column_names=_CSV_NAMES),
                          _CSV_PARSE, _CSV_CONVERT)
    table = table.append_column("shard", pa.repeat(pa.scalar(shard, pa.int16()),
                                                   table.num_rows))
    return table.cast(FULL_SCHEMA)


def estimate_full(cfg: Config, session: ReadOnlySession,
                  shards: Iterable[int] | None = None) -> dict[str, Any]:
    """Counts the COPY statements and the tservers the sessions can spread over.

    YugabyteDB reports no heap size, so the read time is not estimated.
    """
    chosen = _shards(cfg, shards)
    (nodes,) = session.fetchone("SELECT count(*) FROM yb_servers()")
    return {"shards": len(chosen), "chunks": len(chosen) * cfg.full.hash_chunks,
            "chunk_timeout_s": cfg.guard.timeout_cap_s, "tservers": int(nodes)}


def _check_disk(cfg: Config, path: Path) -> None:
    free = shutil.disk_usage(path).free
    if free < cfg.full.min_free_gb * 1e9:
        raise RuntimeError(f"only {free / 1e9:.0f} GB free under {path}; "
                           f"full.min_free_gb is {cfg.full.min_free_gb:.0f}")


def _copy_chunk(cfg: Config, session: ReadOnlySession, sql: str, shard: int) -> bytearray:
    """Reads one chunk; a serialization failure discards the partial output and rereads it."""
    for attempt in range(cfg.full.chunk_retries + 1):
        try:
            return session.copy_bytes(sql)
        except errors.SerializationFailure:
            if attempt == cfg.full.chunk_retries:
                raise
            log.warning("shard %03d: serialization failure, rereading the chunk (%d of %d)",
                        shard, attempt + 1, cfg.full.chunk_retries)
            _sleep(2 ** attempt)
    raise AssertionError("unreachable")


def _export_file(cfg: Config, session: ReadOnlySession, final: Path, shard: int,
                 lo: int, hi: int, rate: ByteRate, since: datetime | None) -> int:
    """Streams keys [lo, hi) of one shard into `final`, one COPY per chunk.

    A worker thread parses and writes each chunk while the next COPY streams;
    pyarrow releases the GIL, so the server rarely waits for this client. A
    chunk's size is unknown before it is read, so the CSV bytes it returned are
    charged to `rate` after it.
    """
    span = _chunk_span(cfg)
    start, read = time.monotonic(), 0
    session.set_statement_timeout(cfg.guard.timeout_cap_s)
    with AtomicParquetWriter(final, FULL_SCHEMA) as writer, ThreadPoolExecutor(1) as pool:
        pending = None
        for c_lo in range(lo, hi, span):
            c_hi = min(c_lo + span, hi)
            data = _copy_chunk(cfg, session, full_sql(cfg, shard, c_lo, c_hi, since), shard)
            read += len(data)
            rate.wait(len(data))
            if pending is not None:
                pending.result()
            pending = pool.submit(lambda d=data: writer.write(_csv_table(d, shard)))
        if pending is not None:
            pending.result()
    seconds = time.monotonic() - start
    log.info("shard %03d keys %d-%d: %d rows in %.0f s, %.0f MB/s of CSV", shard, lo, hi,
             writer.rows, seconds, read / 1e6 / max(seconds, 1e-9))
    return writer.rows


def _export_shard(cfg: Config, session: ReadOnlySession, out_dir: Path, shard: int,
                  rate: ByteRate, since: datetime | None) -> int:
    """Exports a shard as files of `chunks_per_file` chunks; skips done files."""
    span = _chunk_span(cfg) * cfg.full.chunks_per_file
    shard_dir = out_dir / f"shard={shard:03d}"
    rows = 0
    for f_lo in range(0, YB_HASH_SPACE, span):
        f_hi = min(f_lo + span, YB_HASH_SPACE)
        final = shard_dir / f"part-{f_lo:010d}-{f_hi:010d}.parquet"
        if final.exists():
            rows += pq.ParquetFile(final).metadata.num_rows
            continue
        _check_disk(cfg, out_dir)
        rows += _export_file(cfg, session, final, shard, f_lo, f_hi, rate, since)
    return rows


def pull_full(cfg: Config, sessions: Sequence[ReadOnlySession], out_dir: Path,
              shards: Iterable[int] | None = None, now: datetime | None = None,
              rate: ByteRate | None = None, since: datetime | None = None) -> dict[str, Any]:
    """Exports every crawled row into `shard=NNN/part-<lo>-<hi>.parquet`, resumably.

    Each session takes whole shards from a shared queue and keeps its own read
    guard; one `ByteRate` caps the CSV bytes all of them read per second. The
    chunk layout is recorded in `_meta.json`, so a resumed run with another
    layout is refused and file ranges never move. A shard
    whose COPY hits its timeout or lock_timeout, or fails serialization after
    `full.chunk_retries` rereads, is recorded in `shards_failed` and resumed by
    the next run at file granularity. Any other error stops every session after
    its current shard and is raised. `_meta.json` holds `started_at` before the
    first part file, so an export cut off in its first shard still has its start.
    `finished_at` is set once every configured shard is done. The pool filter
    `last_fetch_ok < as_of` drops rows fetched after the sample's S0, so a later
    export still scores consistently.

    With `since`, only rows fetched at or after it are read: the delta lane's scan
    (`isel.delta`). `since` is part of the recorded layout, like the chunk layout.
    """
    now = now or datetime.now(UTC)
    rate = rate or ByteRate(cfg.full.max_mb_s * 1e6)
    out_dir.mkdir(parents=True, exist_ok=True)
    meta_path = out_dir / "_meta.json"
    meta = read_json(meta_path) or {}
    layout = {"hash_chunks": cfg.full.hash_chunks, "chunks_per_file": cfg.full.chunks_per_file,
              "since": since and since.astimezone(UTC).isoformat()}
    if meta and any(meta.get(k) != v for k, v in layout.items()):
        raise RuntimeError("the existing export used a different full.hash_chunks, "
                           "full.chunks_per_file or since; finish it with the same ones")
    if "started_at" not in meta:
        meta.update(layout, started_at=now.isoformat())
    done = set(meta.get("shards_done", []))
    failed: dict[str, str] = meta.setdefault("shards_failed", {})
    meta.setdefault("shards_done", sorted(done))
    lock = threading.Lock()   # guards `meta` and its file

    def save() -> None:
        with lock:
            atomic_write_json(meta_path, meta)

    save()
    todo: queue.Queue[int] = queue.Queue()
    for shard in _shards(cfg, shards):
        if shard not in done:
            todo.put(shard)
    total = todo.qsize()
    stop = threading.Event()

    def export(session: ReadOnlySession, shard: int) -> None:
        key = str(shard)
        start = time.monotonic()
        try:
            rows = _export_shard(cfg, session, out_dir, shard, rate, since)
        except _RETRYABLE as exc:
            with lock:
                failed[key] = type(exc).__name__
            log.warning("shard %03d failed (%s); it resumes on the next run",
                        shard, type(exc).__name__)
        else:
            seconds = round(time.monotonic() - start)
            with lock:
                done.add(shard)
                failed.pop(key, None)
                meta.setdefault("rows", {})[key] = rows
                meta.setdefault("seconds", {})[key] = seconds
                meta["shards_done"] = sorted(done)
                finished = len(done)
            log.info("shard %03d: %d crawled rows in %d s (%d done in total, %d queued this run)",
                     shard, rows, seconds, finished, total)
        save()

    def work(session: ReadOnlySession) -> None:
        try:
            while not stop.is_set():
                try:
                    shard = todo.get_nowait()
                except queue.Empty:
                    return
                export(session, shard)
        except BaseException:
            stop.set()
            raise

    pa.set_cpu_count(cfg.full.parse_threads)
    with ThreadPoolExecutor(len(sessions), thread_name_prefix="pull-full") as pool:
        futures = [pool.submit(work, session) for session in sessions]
    for future in futures:
        future.result()
    missing = sorted(set(_shards(cfg, None)) - done)
    if missing:
        meta.pop("finished_at", None)
    elif "finished_at" not in meta:
        meta["finished_at"] = datetime.now(UTC).isoformat()
    save()
    return {"shards_done": len(done), "shards_missing": len(missing),
            "shards_failed": sorted(int(s) for s in failed),
            "rows": sum(meta.get("rows", {}).values())}
