"""crawlerdb's title and anchor text for the listed docs the text index has no text for.

A doc that was never fetched, was refused, or got only a bot-challenge page is indexed by
its URL alone (`isel.textindex`). The normal crawler often saw such a page before, and
crawlerdb keeps the title it read and the first anchor text that linked to it. This module
reads both, for exactly the docs a build would index without text, into a small Parquet
dataset that the next build joins.

Every statement is one primary-key read through `ReadOnlySession`: `url = ANY(...)` on one
shard table, paced by `text_index.crawlerdb_text_min_interval_s` and held by the read
guard. Nothing is written to crawlerdb. The key is the crawler's canonical URL, which is
the list's URL, and a URL can live in either of its candidate shards
(`ShardRouter.candidate_shards`).

A pull is incremental: a wanted doc that the dataset already has a row for keeps it,
whichever list the row was pulled for, and only the other wanted docs are looked up. A
pull that stops early keeps what it found and says it is not `complete`; the next pull
of the same list asks only the rest, without the docs crawlerdb had nothing for
(`UNFOUND_DIR`), so a list is always pulled to the end in a bounded number of runs. A
`doc_id` is fixed by its canonical URL, so rows carry over from one list to the next.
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
from psycopg import errors

from isel.config import Config
from isel.io import (
    TMP_SUFFIX,
    atomic_write_json,
    code_version,
    file_lock,
    open_duckdb,
    read_json,
    sql_str,
    write_parquet_atomic,
)
from isel.pg import ReadDeadline, ReadOnlySession, connection_lost, open_crawlerdb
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
# A folder of the dataset: the doc ids an unfinished pull asked and crawlerdb had nothing
# for, so the next pull of the same list skips them. Not `*.parquet`, which a build reads.
UNFOUND_DIR = "unfound"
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


def _chunks(docs: Iterable[pa.RecordBatch], router: ShardRouter, size: int
            ) -> Iterator[tuple[int, dict[str, int], dict[int, int]]]:
    """(shard, doc id by URL, shards by doc id) lookups of at most `size` URLs, in order.

    A URL goes to each of its candidate shards. A shard's chunk is sent when it is full,
    so the best ranks are asked first; the partial chunks follow at the end. The last
    item counts the candidate shards of the chunk's docs that have more than one: such
    a doc is asked only once its chunks of every shard are sent (`_Asked`).
    """
    pending: dict[int, dict[str, int]] = defaultdict(dict)
    multi: dict[int, dict[int, int]] = defaultdict(dict)
    for batch in docs:
        for doc_id, url in zip(batch.column("doc_id").to_pylist(),
                               batch.column("url").to_pylist(), strict=True):
            shards = router.candidate_shards(url)
            for shard in shards:
                pending[shard][url] = doc_id
                if len(shards) > 1:
                    multi[shard][doc_id] = len(shards)
                if len(pending[shard]) == size:
                    yield shard, pending.pop(shard), multi.pop(shard, {})
    for shard, urls in sorted(pending.items()):
        yield shard, urls, multi.pop(shard, {})


class _Asked:
    """The docs whose lookups were sent to every candidate shard."""

    def __init__(self) -> None:
        self.ids: list[pa.Array] = []
        self.docs = 0
        self._left: dict[int, int] = {}

    def sent(self, urls: dict[str, int], multi: dict[int, int]) -> None:
        done = []
        for doc_id in urls.values():
            shards = multi.get(doc_id)
            if shards is not None:
                left = self._left.get(doc_id, shards) - 1
                if left:
                    self._left[doc_id] = left
                    continue
                self._left.pop(doc_id, None)
            done.append(doc_id)
        self.ids.append(pa.array(done, pa.uint64()))
        self.docs += len(done)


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

    The session is paced by `crawlerdb_text_min_interval_s` and runs each lookup under
    `crawlerdb_text_statement_timeout_s`, so the read guard admits lookups until shortly
    before each closed window. It holds the work lock shared only while it reads
    `dims/split_hosts.parquet`, which a refresh step rewrites, so a refresh tick is never
    held up by the lookups.

    Raises:
        LockBusy: If a refresh step holds the work lock.
    """
    from isel.refresh import work_lock

    t = cfg.text_index
    with work_lock(cfg, exclusive=False):
        router = shard_router(cfg)
    session = open_crawlerdb(cfg, t.crawlerdb_text_min_interval_s)
    try:
        session.set_statement_timeout(t.crawlerdb_text_statement_timeout_s)
        return pull_crawlerdb_text(cfg, session, router, text_root, until=until)
    finally:
        session.close()


def pull_crawlerdb_text(cfg: Config, session: ReadOnlySession, router: ShardRouter,
                        text_root: Path, *, until: datetime | None = None,
                        clock: Callable[[], float] = time.monotonic,
                        now: Callable[[], datetime] = lambda: datetime.now(UTC),
                        ) -> dict[str, Any]:
    """Brings the dataset under `crawlerdb_text_root` up to the live list.

    The wanted docs are the listed docs that `pick_docs` leaves without text. The dataset's
    rows of wanted docs are kept, and the wanted docs without a row are looked up, best
    list rank first; the rows of docs no longer wanted go. A doc crawlerdb had nothing for
    has no row, so it is asked again next time.

    The lookups end by the earlier of `crawlerdb_text_max_minutes` after the first one and
    `until`: the read guard sends a lookup only if it can end by then at the session's
    full statement timeout, and raises instead of waiting out a closed read window or a
    load pause past it. A lookup cut by its statement timeout or a lost connection also
    ends them. After at least one lookup, the rows found so far are kept and the report
    says `complete` false with the `stop_reason`, so the next pull goes on from there.

    The new files are written beside the dataset and take its place only at the end, so a
    run that fails, or stops before its first lookup, leaves the previous dataset as it
    was. The report goes into the dataset as `PULL_RECORD`, so it always describes the
    rows beside it. The run holds the text index build lock, so a build never reads a
    dataset that is being replaced, and two runs never share the staging folder.

    Raises:
        TextIndexError: If `crawlerdb_text_root` or the list (`prior_file`) is not set.
        ReadWindowClosed: If the read windows leave no lookup within the limit or `until`.
        LockBusy: If a build or another run holds the build lock.
        psycopg.Error: If the first lookup fails; the dataset is left as it was.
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
    admitted = session.admit_s
    rows: list[dict[str, Any]] = []
    asked = _Asked()
    files = found = titles = anchors = queries = sent = 0
    stop_reason: str | None = None
    # A doc with two candidate shards can be in both; it gets one row.
    seen: set[int] = set()

    def flush() -> None:
        nonlocal files
        write_parquet_atomic(pa.Table.from_pylist(rows, schema=CRAWLERDB_TEXT_SCHEMA),
                             staging / f"part-{files:05d}.parquet")
        files += 1
        rows.clear()

    con = open_duckdb(cfg, cfg.work_dir / "text_index" / "crawlerdb_text_tmp")
    try:
        pick_docs(con, text_root, prior_file, cfg.recrawl.challenge_sha1)
        con.execute(f"""CREATE OR REPLACE TEMP TABLE wanted AS
            SELECT p.doc_id, arg_min(p.url, p.rank) AS url, min(p.rank) AS rank
            FROM {parquet_scan(prior_file)} p SEMI JOIN ({TEXTLESS}) t ON p.doc_id = t.doc_id
            GROUP BY p.doc_id""")
        (wanted,) = con.execute("SELECT count(*) FROM wanted").fetchone()
        reused = _reuse(con, root, staging)
        skipped = _skip_unfound(con, root, prior_run)
        ask = ("SELECT doc_id, url, rank FROM wanted ANTI JOIN reused USING (doc_id) "
               "ANTI JOIN skipped USING (doc_id)")
        (to_ask,) = con.execute(f"SELECT count(*) FROM ({ask})").fetchone()
        docs = con.execute(f"SELECT doc_id, url FROM ({ask}) ORDER BY rank, doc_id"
                           ).to_arrow_reader(t.read_batch_rows)
        # The limit bounds the time on crawlerdb, not the local pick of the docs before it.
        lookups_started = clock()
        limit = (now() + timedelta(minutes=t.crawlerdb_text_max_minutes)
                 if t.crawlerdb_text_max_minutes else None)
        deadline = min((d for d in (limit, until) if d is not None), default=None)
        for shard, urls, multi in _chunks(docs, router, t.crawlerdb_text_chunk):
            try:
                found_rows = session.fetchall(lookup_sql(cfg, shard), (list(urls),),
                                              deadline=deadline)
            except Exception as exc:
                stop_reason = _stop_reason(exc)
                # Without a lookup done, only the read windows end a pull: ReadWindowClosed.
                if stop_reason is None or (not queries and stop_reason != "deadline"):
                    raise
                break
            queries += 1
            asked.sent(urls, multi)
            sent += len(urls)
            for url, title, anchor in found_rows:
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
                log.info("crawlerdb text: %d queries, %d of %d docs asked, %d found in %.0f s",
                         queries, asked.docs, to_ask, found, clock() - lookups_started)
        lookup_seconds = clock() - lookups_started
        if stop_reason == "deadline" and not queries:
            raise ReadWindowClosed("no crawlerdb lookup fits before the read windows close "
                                   "within crawlerdb_text_max_minutes or the deadline; the "
                                   "dataset is left as it was")
        if rows:
            flush()
        if stop_reason is not None:
            _write_unfound(con, asked.ids, staging)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    finally:
        con.close()
    report = {"crawlerdb_text_root": str(root), "prior_file": prior_file,
              "prior_run": prior_run, "started_at": started_at.isoformat(),
              "finished_at": now().isoformat(), "docs_wanted": int(wanted),
              "docs_reused": reused, "docs_skipped": skipped, "docs_to_ask": int(to_ask),
              "docs_asked": asked.docs,
              "docs_found": found, "with_title": titles, "with_anchor": anchors,
              "queries": queries, "urls_sent": sent, "files": files + bool(reused),
              "complete": stop_reason is None, "stop_reason": stop_reason,
              "lookup_seconds": round(lookup_seconds, 3),
              "admit_seconds": round(session.admit_s - admitted, 3),
              "seconds": round(clock() - started, 3), "code_version": code_version()}
    atomic_write_json(staging / PULL_RECORD, report)
    _replace_dataset(staging, root)
    return report


def _stop_reason(exc: BaseException) -> str | None:
    """Why a lookup that raised `exc` ends the lookups; None if the pull must fail."""
    if isinstance(exc, ReadDeadline):
        return "deadline"
    if isinstance(exc, errors.QueryCanceled):
        return "statement_timeout"
    if connection_lost(exc):
        return "connection_lost"
    return None


def _reuse(con: Any, root: Path, staging: Path) -> int:
    """Copies the dataset's rows of the wanted docs into `staging`; returns how many.

    Leaves their doc ids in the temp table `reused`, which is empty without a dataset.
    """
    con.execute("CREATE OR REPLACE TEMP TABLE reused (doc_id UBIGINT)")
    if next(root.glob("*.parquet"), None) is None:
        return 0
    query = f"""SELECT c.doc_id::UBIGINT AS doc_id, c.title::VARCHAR AS title,
            c.anchor::VARCHAR AS anchor
        FROM {parquet_scan(str(root / "*.parquet"))} c
        SEMI JOIN wanted w ON c.doc_id = w.doc_id"""
    con.execute(f"INSERT INTO reused SELECT doc_id FROM ({query})")
    (reused,) = con.execute("SELECT count(*) FROM reused").fetchone()
    if reused:
        con.execute(f"COPY ({query} ORDER BY c.doc_id) TO "
                    f"{sql_str(str(staging / 'reused.parquet'))} (FORMAT parquet)")
    return int(reused)


def _skip_unfound(con: Any, root: Path, prior_run: str | None) -> int:
    """Fills the temp table `skipped` with the wanted docs to skip; returns how many.

    They are the docs an unfinished pull of the same list asked and crawlerdb had nothing
    for. A finished pull, or one of another list, skips nothing: crawlerdb may have
    stored a title since.
    """
    con.execute("CREATE OR REPLACE TEMP TABLE skipped (doc_id UBIGINT)")
    record = read_json(root / PULL_RECORD) or {}
    folder = root / UNFOUND_DIR
    if (record.get("complete", True) or record.get("prior_run") != prior_run
            or next(folder.glob("*.parquet"), None) is None):
        return 0
    con.execute(f"""INSERT INTO skipped SELECT DISTINCT u.doc_id::UBIGINT
        FROM {parquet_scan(str(folder / "*.parquet"))} u SEMI JOIN wanted w
        ON u.doc_id = w.doc_id""")
    (skipped,) = con.execute("SELECT count(*) FROM skipped").fetchone()
    return int(skipped)


def _write_unfound(con: Any, asked_ids: list[pa.Array], staging: Path) -> None:
    """Writes the docs skipped or asked without a row found into `staging/UNFOUND_DIR`."""
    asked = pa.table({"doc_id": pa.chunked_array(asked_ids, pa.uint64())})
    con.register("asked_now", asked)
    found = "(SELECT NULL::UBIGINT AS doc_id WHERE false)"
    if next(staging.glob("part-*.parquet"), None) is not None:
        found = f"(SELECT doc_id FROM {parquet_scan(str(staging / 'part-*.parquet'))})"
    folder = staging / UNFOUND_DIR
    folder.mkdir()
    con.execute(f"""COPY (SELECT DISTINCT a.doc_id FROM (SELECT doc_id FROM asked_now
            UNION ALL SELECT doc_id FROM skipped) a ANTI JOIN {found} f ON a.doc_id = f.doc_id
            ORDER BY a.doc_id) TO {sql_str(str(folder / "ids.parquet"))} (FORMAT parquet)""")
    con.unregister("asked_now")
