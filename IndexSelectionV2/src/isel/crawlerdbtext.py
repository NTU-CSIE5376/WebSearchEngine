"""crawlerdb's title and anchor text for the listed docs the text index has no text for.

A doc that was never fetched, was refused, or got only a bot-challenge page is indexed by
its URL alone (`isel.textindex`). The normal crawler often saw such a page before, and
crawlerdb keeps the title it read and the first anchor text that linked to it. This module
reads both, for exactly the docs a build would index without text, into a small Parquet
dataset that the next build joins.

Every statement is one primary-key read through `ReadOnlySession`: `url = ANY(...)` on one
shard table, paced by `pull.min_interval_s` and held by the read guard. Nothing is written
to crawlerdb. The key is the crawler's canonical URL, which is the list's URL, and a URL
can live in either of its candidate shards (`ShardRouter.candidate_shards`).
"""

from __future__ import annotations

import logging
import os
import shutil
import time
from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from isel.config import Config
from isel.io import (
    TMP_SUFFIX,
    atomic_write_json,
    code_version,
    file_lock,
    open_duckdb,
    sql_str,
    write_parquet_atomic,
)
from isel.pg import ReadOnlySession, next_allowed_start, open_crawlerdb
from isel.pull import _table_name
from isel.textindex import (
    PULL_RECORD,
    TEXTLESS,
    TextIndexError,
    build_lock_path,
    crawlerdb_text_old,
    parquet_scan,
    pick_docs,
    resolve_prior,
)
from isel.urlnorm import DomainKeyer, ShardRouter

log = logging.getLogger(__name__)

# One row per doc that crawlerdb has a title or an anchor text for; the other one may be null.
CRAWLERDB_TEXT_SCHEMA = pa.schema([("doc_id", pa.uint64()), ("title", pa.string()),
                                   ("anchor", pa.string())])


class ReadWindowClosed(TextIndexError):
    """No crawlerdb lookup fits before the pull's limit or deadline: the read windows."""


def shard_router(cfg: Config) -> ShardRouter:
    """The crawler's URL-to-shard rule, from `dims/split_hosts.parquet`.

    Raises:
        TextIndexError: If the file is missing (`pull-dims` writes it).
    """
    split = cfg.work_dir / "dims" / "split_hosts.parquet"
    if not split.exists():
        raise TextIndexError("dims/split_hosts.parquet is missing; run pull-dims first")
    hosts = pq.read_table(split, columns=["host"]).column("host").to_pylist()
    return ShardRouter(DomainKeyer(hosts, offline=cfg.routing.tldextract_offline),
                       cfg.crawlerdb.num_shards, cfg.routing.overrides)


def lookup_sql(cfg: Config, shard: int) -> str:
    """The read of one chunk of URLs from a shard table, by its primary key."""
    return f"SELECT url, title, anchor_text FROM {_table_name(cfg, shard)} WHERE url = ANY(%s)"


def _chunks(docs: Iterable[pa.RecordBatch], router: ShardRouter,
            size: int) -> Iterator[tuple[int, dict[str, int]]]:
    """(shard, doc id by URL) lookups of at most `size` URLs, in the order of `docs`.

    A URL goes to each of its candidate shards. A shard's chunk is sent when it is full,
    so the best ranks are asked first; the partial chunks follow at the end.
    """
    pending: dict[int, dict[str, int]] = defaultdict(dict)
    for batch in docs:
        for doc_id, url in zip(batch.column("doc_id").to_pylist(),
                               batch.column("url").to_pylist(), strict=True):
            for shard in router.candidate_shards(url):
                pending[shard][url] = doc_id
                if len(pending[shard]) == size:
                    yield shard, pending.pop(shard)
    yield from sorted(pending.items())


def _window_wait(cfg: Config, session: ReadOnlySession, now: Callable[[], datetime]) -> float:
    """Seconds the read guard would hold the next lookup for its read window; 0 unguarded."""
    if session.guard is None:
        return 0.0
    current = now()
    return (next_allowed_start(current, session.timeout_s or 0, cfg.guard)
            - current).total_seconds()


def _text(value: str | None, chars: int | None = None) -> str | None:
    return (value or "").strip()[:chars] or None


def _replace_dataset(staging: Path, root: Path) -> None:
    """Puts `staging` in the place of `root` by two renames, then deletes the old dataset.

    Between the renames only `<root>.old` exists; a build then reads that one
    (`textindex.crawlerdb_text_dir`), and the next pull moves it back first.
    """
    old = crawlerdb_text_old(root)
    if root.exists():
        os.replace(root, old)
    os.replace(staging, root)
    shutil.rmtree(old, ignore_errors=True)


def run_pull(cfg: Config, text_root: Path, until: datetime | None = None) -> dict[str, Any]:
    """`pull_crawlerdb_text` over a crawlerdb session of its own, closed at the end.

    It holds the work lock shared only while it reads `dims/split_hosts.parquet`, which a
    refresh step rewrites, so a refresh tick is never held up by the lookups.

    Raises:
        LockBusy: If a refresh step holds the work lock.
    """
    from isel.refresh import work_lock

    with work_lock(cfg, exclusive=False):
        router = shard_router(cfg)
    session = open_crawlerdb(cfg)
    try:
        return pull_crawlerdb_text(cfg, session, router, text_root, until=until)
    finally:
        session.close()


def pull_crawlerdb_text(cfg: Config, session: ReadOnlySession, router: ShardRouter,
                        text_root: Path, *, until: datetime | None = None,
                        clock: Callable[[], float] = time.monotonic,
                        now: Callable[[], datetime] = lambda: datetime.now(UTC),
                        ) -> dict[str, Any]:
    """Replaces the dataset under `crawlerdb_text_root` with what crawlerdb holds now.

    The docs asked for are the listed docs that `pick_docs` leaves without text, best list
    rank first. After `crawlerdb_text_max_minutes` of lookups, or at `until`, no further one
    starts, and the report says `stopped`. A stopped pull keeps the previous dataset's rows
    of the wanted docs it found nothing for, so it never holds less than before.

    A lookup that the read guard would hold past the limit or `until` is not sent either:
    the guard can wait out a closed read window for hours.

    The new files are written beside the dataset and take its place only at the end, so a
    run that fails, or stops before its first lookup, leaves the previous dataset as it
    was. The report goes into the dataset as `PULL_RECORD`, so it always describes the
    rows beside it. The run holds the text index build lock, so a build never reads a
    dataset that is being replaced, and two runs never share the staging folder.

    Raises:
        TextIndexError: If `crawlerdb_text_root` or the list (`prior_file`) is not set.
        ReadWindowClosed: If the read windows leave no lookup within the limit or `until`.
        LockBusy: If a build or another run holds the build lock.
    """
    t = cfg.text_index
    if not t.crawlerdb_text_root:
        raise TextIndexError("text_index.crawlerdb_text_root is not set")
    prior_file, prior_run = resolve_prior(cfg)
    if not prior_file:
        raise TextIndexError("the crawlerdb lookup needs the list: set text_index.prior_file")
    root = Path(t.crawlerdb_text_root)
    with file_lock(build_lock_path(cfg)):
        return _pull(cfg, session, router, text_root, prior_file, prior_run, root, until,
                     clock, now)


def _pull(cfg: Config, session: ReadOnlySession, router: ShardRouter, text_root: Path,
          prior_file: str, prior_run: str | None, root: Path, until: datetime | None,
          clock: Callable[[], float], now: Callable[[], datetime]) -> dict[str, Any]:
    t = cfg.text_index
    old = crawlerdb_text_old(root)
    if old.exists():
        # A run died between the two renames of `_replace_dataset`.
        if root.exists():
            shutil.rmtree(old)
        else:
            os.replace(old, root)
    staging = root.with_name(root.name + TMP_SUFFIX)
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)
    started, started_at = clock(), now()
    rows: list[dict[str, Any]] = []
    files = found = titles = anchors = queries = kept = 0
    stopped = False
    # A doc with two candidate shards can be in both; it gets one row.
    seen: set[int] = set()

    def flush() -> None:
        nonlocal files
        write_parquet_atomic(pa.Table.from_pylist(rows, schema=CRAWLERDB_TEXT_SCHEMA),
                             staging / f"part-{files:05d}.parquet")
        files += 1
        rows.clear()

    def closed(wait_s: float, deadline: float | None) -> bool:
        if deadline is not None and clock() + wait_s >= deadline:
            return True
        return until is not None and now() + timedelta(seconds=wait_s) >= until

    con = open_duckdb(cfg, cfg.work_dir / "text_index" / "crawlerdb_text_tmp")
    try:
        pick_docs(con, text_root, prior_file, cfg.recrawl.challenge_sha1)
        con.execute(f"""CREATE OR REPLACE TEMP TABLE wanted AS
            SELECT p.doc_id, arg_min(p.url, p.rank) AS url, min(p.rank) AS rank
            FROM {parquet_scan(prior_file)} p SEMI JOIN ({TEXTLESS}) t ON p.doc_id = t.doc_id
            GROUP BY p.doc_id""")
        (wanted,) = con.execute("SELECT count(*) FROM wanted").fetchone()
        docs = con.execute("SELECT doc_id, url FROM wanted ORDER BY rank, doc_id"
                           ).to_arrow_reader(t.read_batch_rows)
        # The limit bounds the time on crawlerdb, not the local pick of the docs before it.
        lookups_started = clock()
        deadline = (lookups_started + 60 * t.crawlerdb_text_max_minutes
                    if t.crawlerdb_text_max_minutes else None)
        for shard, urls in _chunks(docs, router, t.crawlerdb_text_chunk):
            if closed(_window_wait(cfg, session, now), deadline):
                stopped = True
                break
            queries += 1
            for url, title, anchor in session.fetchall(lookup_sql(cfg, shard), (list(urls),)):
                doc_id = urls[url]
                title, anchor = _text(title), _text(anchor, t.crawlerdb_anchor_chars)
                if doc_id in seen or (title is None and anchor is None):
                    continue
                if len(router.candidate_shards(url)) > 1:
                    seen.add(doc_id)
                rows.append({"doc_id": doc_id, "title": title, "anchor": anchor})
                found += 1
                titles += title is not None
                anchors += anchor is not None
            if len(rows) >= t.crawlerdb_text_file_rows:
                flush()
            if queries % t.progress_every == 0:
                log.info("crawlerdb text: %d queries, %d of %d docs found in %.0f s",
                         queries, found, wanted, clock() - lookups_started)
        lookup_seconds = clock() - lookups_started
        if stopped and not queries:
            raise ReadWindowClosed("no crawlerdb lookup fits before the read windows close "
                                   "within crawlerdb_text_max_minutes or the deadline; the "
                                   "dataset is left as it was")
        if rows:
            flush()
        if stopped and next(root.glob("*.parquet"), None) is not None:
            kept = _keep_unfound(con, root, staging)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        con.close()
    report = {"crawlerdb_text_root": str(root), "prior_file": prior_file,
              "prior_run": prior_run, "started_at": started_at.isoformat(),
              "finished_at": now().isoformat(), "docs_wanted": int(wanted),
              "docs_found": found, "docs_kept": kept, "with_title": titles,
              "with_anchor": anchors, "queries": queries, "files": files,
              "stopped": stopped, "lookup_seconds": round(lookup_seconds, 3),
              "seconds": round(clock() - started, 3), "code_version": code_version()}
    atomic_write_json(staging / PULL_RECORD, report)
    _replace_dataset(staging, root)
    return report


def _keep_unfound(con: Any, root: Path, staging: Path) -> int:
    """Copies the previous dataset's rows of the wanted docs this pull has no row for."""
    found = "(SELECT NULL::UBIGINT AS doc_id WHERE false)"
    if next(staging.glob("*.parquet"), None) is not None:
        found = parquet_scan(str(staging / "*.parquet"))
    query = f"""SELECT c.doc_id::UBIGINT AS doc_id, c.title::VARCHAR AS title,
            c.anchor::VARCHAR AS anchor
        FROM {parquet_scan(str(root / "*.parquet"))} c
        SEMI JOIN wanted w ON c.doc_id = w.doc_id
        ANTI JOIN {found} f ON c.doc_id = f.doc_id"""
    (kept,) = con.execute(f"SELECT count(*) FROM ({query})").fetchone()
    if kept:
        con.execute(f"COPY ({query} ORDER BY c.doc_id) TO "
                    f"{sql_str(str(staging / 'kept.parquet'))} (FORMAT parquet)")
    return int(kept)
