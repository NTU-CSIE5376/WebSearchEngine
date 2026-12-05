from __future__ import annotations

import re
import shutil
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import replace, small_cfg
from psycopg import errors

from isel import crawlerdbtext
from isel.crawlerdbtext import (
    CRAWLERDB_TEXT_SCHEMA,
    ReadWindowClosed,
    pull_crawlerdb_text,
    run_pull,
)
from isel.io import LockBusy, file_lock, open_duckdb, write_parquet_atomic
from isel.pg import ReadGuard, ReadOnlySession, assert_read_only_sql
from isel.recrawl import TEXT_SCHEMA
from isel.refresh import work_lock
from isel.textindex import (
    TextIndexError,
    build_lock_path,
    crawlerdb_text_old,
    latest_docs,
    read_pull_record,
)
from isel.urlnorm import DomainKeyer, ShardRouter, md5_number_lower

SHARDS = 4
CHALLENGE_SHA1 = "c" * 40
SPLIT_HOST = "news.split.com"
REAL = "https://real.example/page"
CHALLENGED = "https://www.cosmo.example/horoscope-leo"
EMPTY = "https://waf.example/empty"
VINEGARY = "https://www.merriam-webster.com/dictionary/vinegary"
OFF_LIST = "https://off.example/"
LISTED = [REAL, CHALLENGED, EMPTY, VINEGARY]


class CrawlerDb:
    """A stand-in for a crawlerdb connection: `tables` maps a shard table to its rows by URL."""

    def __init__(self, tables: dict[str, dict[str, tuple[str | None, str | None]]]) -> None:
        self.tables = tables
        self.executed: list[tuple[str, list[str]]] = []
        self.settings: list[tuple[str, tuple]] = []

    def cursor(self):
        db = self

        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def execute(self, text, params=None):
                if text.startswith("SELECT set_config("):
                    db.settings.append((text, params))
                    return
                (urls,) = params
                db.executed.append((text, urls))
                table = db.tables.get(re.search(r"FROM (\w+)", text)[1], {})
                self._rows = [(u, *table[u]) for u in urls if u in table]

            def fetchall(self):
                return self._rows

        return Cursor()


def _router() -> ShardRouter:
    return ShardRouter(DomainKeyer([SPLIT_HOST], offline=True), SHARDS, {})


def _table(url: str, candidate: int = 0) -> str:
    return f"url_state_current_{_router().candidate_shards(url)[candidate]:03d}"


def _doc_id(url: str) -> int:
    return md5_number_lower(url)


def _page(url: str, title: str | None, body: str, payload_sha1: str = "x") -> dict:
    return {"doc_id": _doc_id(url), "batch_id": 1, "url": url, "final_url": None,
            "fetched_at": datetime(2026, 10, 20, tzinfo=UTC), "http_status": 200, "lang": "en",
            "title": title, "description": None, "body": body, "text_len": len(body),
            "payload_sha1": payload_sha1}


def _list(path: Path, urls: list[str]) -> str:
    write_parquet_atomic(pa.table({"doc_id": pa.array([_doc_id(u) for u in urls], pa.uint64()),
                                   "rank": pa.array(range(len(urls)), pa.int64()),
                                   "url": urls}), path)
    return str(path)


@pytest.fixture
def cfg(tmp_path):
    """REAL has a page, CHALLENGED a challenge page, EMPTY an empty one and VINEGARY none."""
    write_parquet_atomic(pa.Table.from_pylist([
        _page(REAL, "Real page", "real text"), _page(EMPTY, None, ""),
        _page(CHALLENGED, "Client Challenge", "Enable JavaScript.", CHALLENGE_SHA1),
        _page(OFF_LIST, None, "")], schema=TEXT_SCHEMA), tmp_path / "text" / "job-1.parquet")
    cfg = replace(small_cfg(tmp_path / "work"), "recrawl", challenge_sha1=[CHALLENGE_SHA1])
    return replace(cfg, "text_index", prior_file=_list(tmp_path / "list" / "s.parquet", LISTED),
                   crawlerdb_text_root=str(tmp_path / "crawlerdb_text"))


class _Clock:
    """Wall time that moves only when the read guard sleeps."""

    def __init__(self, at: datetime) -> None:
        self.at = at
        self.slept: list[float] = []

    def now(self) -> datetime:
        return self.at

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.at += timedelta(seconds=seconds)


def _pull(cfg, db: CrawlerDb, tmp_path: Path, guarded: bool = False,
          io_waiters: Callable[[], int] = lambda: 0, **kw) -> dict:
    """A pull through a session of `timeout_s` 120; `guarded` adds the real read guard.

    The guarded pull runs on a `_Clock` from `now()`: the guard's waits move the time
    the pull sees, as they would on the server.
    """
    session = ReadOnlySession(db, timeout_s=120, now=kw.get("now", lambda: datetime.now(UTC)))
    if guarded:
        clock = _Clock(kw.pop("now", lambda: OPEN_HOUR)())
        session = ReadOnlySession(db, timeout_s=120, now=clock.now)
        session.guard = ReadGuard(cfg.guard, io_waiters, now=clock.now, sleep=clock.sleep,
                                  monotonic=lambda: clock.at.timestamp())
        kw["now"] = clock.now
    return pull_crawlerdb_text(cfg, session, _router(), tmp_path / "text", **kw)


def _dataset(cfg) -> dict[int, tuple[str | None, str | None]]:
    files = sorted(Path(cfg.text_index.crawlerdb_text_root).glob("*.parquet"))
    table = pa.concat_tables([pq.read_table(f) for f in files])
    assert table.schema.equals(CRAWLERDB_TEXT_SCHEMA)
    assert table.num_rows == len(set(table["doc_id"].to_pylist()))
    return {r["doc_id"]: (r["title"], r["anchor"]) for r in table.to_pylist()}


def _crawlerdb(rows: dict[str, tuple[str | None, str | None]]) -> CrawlerDb:
    """A crawlerdb that holds (title, anchor text) for each URL, in the URL's first shard."""
    tables: dict[str, dict] = {}
    for url, text in rows.items():
        tables.setdefault(_table(url), {})[url] = text
    return CrawlerDb(tables)


def _everything(*urls: str) -> CrawlerDb:
    return _crawlerdb({url: (f"title of {url}", f"anchor of {url}") for url in urls})


def test_the_docs_without_text_are_looked_up_and_never_a_doc_with_text(cfg, tmp_path):
    db = _everything(*LISTED, OFF_LIST)
    report = _pull(replace(cfg, "text_index", crawlerdb_text_chunk=1), db, tmp_path)
    # One URL per query here, so the queries show the order: best list rank first.
    assert [urls for _, urls in db.executed] == [[CHALLENGED], [EMPTY], [VINEGARY]]
    assert _dataset(cfg) == {_doc_id(u): (f"title of {u}", f"anchor of {u}")
                             for u in (CHALLENGED, EMPTY, VINEGARY)}
    assert {k: report[k] for k in ("docs_wanted", "docs_reused", "docs_to_ask", "docs_asked",
                                   "docs_found", "with_title", "with_anchor", "queries",
                                   "urls_sent", "complete", "stop_reason")} == {
        "docs_wanted": 3, "docs_reused": 0, "docs_to_ask": 3, "docs_asked": 3, "docs_found": 3,
        "with_title": 3, "with_anchor": 3, "queries": 3, "urls_sent": 3, "complete": True,
        "stop_reason": None}
    # What the build leaves without text is what was asked for.
    *_, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), tmp_path / "text", 10,
                             cfg.text_index.prior_file, [CHALLENGE_SHA1])
    textless = {r["doc_id"] for r in reader.read_all().to_pylist()
                if not (r["title"] or r["description"] or r["body"])}
    assert textless == set(_dataset(cfg))


def test_every_statement_is_one_read_of_a_shard_table_by_url(cfg, tmp_path):
    db = _everything(*LISTED)
    _pull(cfg, db, tmp_path)
    assert db.executed
    for text, urls in db.executed:
        assert_read_only_sql(text)
        assert re.fullmatch(r"SELECT url, title, anchor_text FROM url_state_current_\d{3} "
                            r"WHERE url = ANY\(%s\)", text)
        assert f"url_state_current_{_router().candidate_shards(urls[0])[0]:03d}" in text


def test_empty_text_is_left_out_and_the_anchor_is_cut(cfg, tmp_path):
    db = _crawlerdb({CHALLENGED: ("  ", "x" * 500), EMPTY: ("", None),
                     VINEGARY: (" VINEGARY Definition ", "")})
    report = _pull(replace(cfg, "text_index", crawlerdb_anchor_chars=7), db, tmp_path)
    assert _dataset(cfg) == {_doc_id(CHALLENGED): (None, "xxxxxxx"),
                             _doc_id(VINEGARY): ("VINEGARY Definition", None)}
    assert (report["docs_wanted"], report["docs_found"], report["with_title"],
            report["with_anchor"]) == (3, 2, 1, 1)


def test_a_url_is_looked_up_in_both_of_its_candidate_shards(cfg, tmp_path):
    migrated, waiting, both, missing = (f"https://{SPLIT_HOST}/{name}"
                                        for name in ("migrated", "waiting", "both", "missing"))
    assert len(_router().candidate_shards(migrated)) == 2
    cfg = replace(cfg, "text_index", prior_file=_list(
        tmp_path / "list" / "split.parquet", [migrated, waiting, both, missing]))
    db = CrawlerDb({_table(migrated, 0): {migrated: ("first", None), both: ("one", None)},
                    _table(migrated, 1): {waiting: ("second", None), both: ("two", None)}})
    report = _pull(cfg, db, tmp_path)
    found = _dataset(cfg)
    assert found[_doc_id(migrated)] == ("first", None)
    assert found[_doc_id(waiting)] == ("second", None)
    assert found[_doc_id(both)] in (("one", None), ("two", None))
    assert _doc_id(missing) not in found
    assert (report["docs_wanted"], report["docs_found"], report["queries"]) == (4, 3, 2)
    # Each split-host URL went to both shards, and each doc counts once.
    assert (report["docs_asked"], report["urls_sent"]) == (4, 8)


def test_a_rerun_reuses_every_row_and_sends_no_lookup(cfg, tmp_path):
    small = replace(cfg, "text_index", crawlerdb_text_file_rows=1, crawlerdb_text_chunk=1)
    first = _pull(small, _everything(*LISTED), tmp_path)
    before = _dataset(cfg)
    assert (first["files"], first["docs_reused"], first["complete"]) == (3, 0, True)
    db = _everything(*LISTED)
    again = _pull(small, db, tmp_path)
    assert db.executed == []
    assert _dataset(cfg) == before
    assert {k: again[k] for k in ("docs_wanted", "docs_reused", "docs_to_ask", "queries",
                                  "files", "complete")} == {
        "docs_wanted": 3, "docs_reused": 3, "docs_to_ask": 0, "queries": 0, "files": 1,
        "complete": True}
    root = Path(cfg.text_index.crawlerdb_text_root)
    assert sorted(f.name for f in root.iterdir()) == ["_PULL.json", "reused.parquet"]
    assert not list(root.parent.glob("crawlerdb_text.*"))


def test_only_the_wanted_docs_without_a_row_are_asked(cfg, tmp_path):
    # crawlerdb has nothing for VINEGARY yet: it gets no row and is asked again later.
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    assert set(_dataset(cfg)) == {_doc_id(CHALLENGED), _doc_id(EMPTY)}
    db = _everything(*LISTED)
    report = _pull(cfg, db, tmp_path)
    assert [urls for _, urls in db.executed] == [[VINEGARY]]
    assert (report["docs_reused"], report["docs_to_ask"], report["docs_found"]) == (2, 1, 1)
    assert set(_dataset(cfg)) == {_doc_id(u) for u in (CHALLENGED, EMPTY, VINEGARY)}


def test_rows_of_another_list_carry_over_and_unwanted_rows_go(cfg, tmp_path, monkeypatch):
    _pull(cfg, _everything(*LISTED), tmp_path)
    # The next list keeps CHALLENGED and EMPTY, drops VINEGARY and adds a new doc.
    new = "https://fresh.example/story"
    monkeypatch.setattr(crawlerdbtext, "resolve_prior", lambda c: (
        _list(tmp_path / "list" / "next.parquet", [REAL, CHALLENGED, EMPTY, new]), "run-2"))
    db = _everything(*LISTED, new)
    report = _pull(cfg, db, tmp_path)
    assert [urls for _, urls in db.executed] == [[new]]
    assert (report["prior_run"], report["docs_reused"], report["docs_found"]) == ("run-2", 2, 1)
    assert set(_dataset(cfg)) == {_doc_id(u) for u in (CHALLENGED, EMPTY, new)}
    assert read_pull_record(Path(cfg.text_index.crawlerdb_text_root))["complete"] is True


def test_a_doc_that_got_text_loses_its_row(cfg, tmp_path):
    _pull(cfg, _everything(*LISTED), tmp_path)
    write_parquet_atomic(pa.Table.from_pylist([_page(VINEGARY, "Vinegary", "sour")],
                                              schema=TEXT_SCHEMA),
                         tmp_path / "text" / "job-2.parquet")
    db = _everything(*LISTED)
    report = _pull(cfg, db, tmp_path)
    assert db.executed == []
    assert (report["docs_wanted"], report["docs_reused"]) == (2, 2)
    assert set(_dataset(cfg)) == {_doc_id(CHALLENGED), _doc_id(EMPTY)}


def test_a_run_past_its_time_stops_and_leaves_what_it_found(cfg, tmp_path):
    seconds = iter(range(0, 10_000, 40))
    db = _everything(*LISTED)
    timed = replace(cfg, "text_index", crawlerdb_text_chunk=1, crawlerdb_text_max_minutes=3.0)
    report = _pull(timed, db, tmp_path,
                   now=lambda: OPEN_HOUR + timedelta(seconds=next(seconds)))
    # The lookups start at 40 s, so they end by 220 s. At its 120 s timeout the first
    # lookup, sent at 80 s, ends in time; the second, at 120 s, would not.
    assert [urls for _, urls in db.executed] == [[CHALLENGED]]
    assert (report["complete"], report["stop_reason"], report["docs_wanted"],
            report["docs_found"], report["docs_asked"]) == (False, "deadline", 3, 1, 1)
    assert set(_dataset(cfg)) == {_doc_id(CHALLENGED)}
    *counts, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), tmp_path / "text", 10,
                                  cfg.text_index.prior_file, [CHALLENGE_SHA1],
                                  Path(cfg.text_index.crawlerdb_text_root), 100)
    assert counts[-1] == 1 and reader.read_all().num_rows == len(LISTED)


def test_a_failed_run_keeps_the_previous_dataset(cfg, tmp_path):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before = _dataset(cfg)

    class Down(CrawlerDb):
        def cursor(self):
            raise ConnectionError("crawlerdb is down")

    with pytest.raises(ConnectionError):
        _pull(cfg, Down({}), tmp_path)
    assert _dataset(cfg) == before


@pytest.mark.parametrize(("option", "message"), [
    ("prior_file", "needs the list"), ("crawlerdb_text_root", "crawlerdb_text_root is not set")])
def test_the_lookup_needs_a_list_and_a_root(cfg, tmp_path, option, message):
    db = _everything(*LISTED)
    with pytest.raises(TextIndexError, match=message):
        _pull(replace(cfg, "text_index", **{option: ""}), db, tmp_path)
    assert db.executed == []


def test_a_build_or_another_run_holding_the_lock_stops_the_run(cfg, tmp_path):
    _pull(cfg, _everything(*LISTED), tmp_path)
    before = _dataset(cfg)
    db = _everything(VINEGARY)
    with file_lock(build_lock_path(cfg)), pytest.raises(LockBusy):
        _pull(cfg, db, tmp_path)
    assert db.executed == []
    assert _dataset(cfg) == before


def test_a_run_that_died_between_its_renames_loses_no_dataset(cfg, tmp_path):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before = _dataset(cfg)
    root = Path(cfg.text_index.crawlerdb_text_root)
    root.rename(crawlerdb_text_old(root))
    # A build in between reads the old dataset.
    *counts, _ = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), tmp_path / "text", 10,
                             cfg.text_index.prior_file, [CHALLENGE_SHA1], root, 100)
    assert counts[-1] == len(before)
    # The next run puts it back first, so a run that then fails keeps it.

    class Down(CrawlerDb):
        def cursor(self):
            raise ConnectionError("crawlerdb is down")

    with pytest.raises(ConnectionError):
        _pull(cfg, Down({}), tmp_path)
    assert _dataset(cfg) == before
    assert not crawlerdb_text_old(root).exists()


GOLDEN_DAY = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)   # month_window holds reads until 20:00
OPEN_HOUR = datetime(2026, 12, 2, 3, 20, tzinfo=UTC)   # 38 min before the hourly window


def test_a_lookup_the_guard_would_hold_past_the_limit_is_not_sent(cfg, tmp_path):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before = _dataset(cfg)
    db = _everything(VINEGARY)
    timed = replace(cfg, "text_index", crawlerdb_text_max_minutes=60.0)
    with pytest.raises(TextIndexError, match="read windows close"):
        _pull(timed, db, tmp_path, guarded=True, now=lambda: GOLDEN_DAY)
    assert db.executed == []
    assert _dataset(cfg) == before
    assert not list(Path(cfg.text_index.crawlerdb_text_root).parent.glob("crawlerdb_text.*"))


def test_a_lookup_that_fits_the_window_and_the_limit_is_sent(cfg, tmp_path):
    db = _everything(*LISTED)
    timed = replace(cfg, "text_index", crawlerdb_text_max_minutes=60.0)
    report = _pull(timed, db, tmp_path, guarded=True, now=lambda: OPEN_HOUR)
    assert (report["complete"], report["docs_found"]) == (True, 3)
    # Unlimited, the guard is left to wait as long as it must.
    shutil.rmtree(cfg.text_index.crawlerdb_text_root)
    assert _pull(cfg, _everything(*LISTED), tmp_path, guarded=True,
                 now=lambda: GOLDEN_DAY)["complete"]


def test_the_pull_record_comes_in_with_the_rows_and_goes_out_with_them(cfg, tmp_path):
    root = Path(cfg.text_index.crawlerdb_text_root)
    report = _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path, now=lambda: OPEN_HOUR)
    record = read_pull_record(root)
    assert record == report
    assert (record["prior_run"], record["started_at"], record["docs_found"]) == (
        None, OPEN_HOUR.isoformat(), 2)

    class Down(CrawlerDb):
        def cursor(self):
            raise ConnectionError("crawlerdb is down")

    with pytest.raises(ConnectionError):
        _pull(cfg, Down({}), tmp_path)
    assert read_pull_record(root) == record
    # Between the renames of a later pull, a build reads the old dataset and its record.
    root.rename(crawlerdb_text_old(root))
    assert read_pull_record(root) == record


def test_no_lookup_starts_at_or_after_the_deadline(cfg, tmp_path):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before, record = _dataset(cfg), read_pull_record(Path(cfg.text_index.crawlerdb_text_root))
    db = _everything(VINEGARY)
    with pytest.raises(ReadWindowClosed):
        _pull(cfg, db, tmp_path, until=OPEN_HOUR, now=lambda: OPEN_HOUR)
    assert db.executed == []
    assert _dataset(cfg) == before
    assert read_pull_record(Path(cfg.text_index.crawlerdb_text_root)) == record
    # The guard's wait counts: a lookup it would hold past the deadline is not sent.
    with pytest.raises(ReadWindowClosed):
        _pull(cfg, db, tmp_path, guarded=True, until=GOLDEN_DAY + timedelta(hours=1),
              now=lambda: GOLDEN_DAY)
    assert db.executed == []


def test_a_stopped_pull_keeps_what_it_found_and_the_next_asks_only_the_rest(cfg,
                                                                           tmp_path):
    one = replace(cfg, "text_index", crawlerdb_text_chunk=1)
    db = _everything(*LISTED)
    # The deadline passes right after the first lookup.
    report = _pull(one, db, tmp_path, until=OPEN_HOUR + timedelta(hours=1),
                   now=lambda: OPEN_HOUR + timedelta(hours=2 if db.executed else 0))
    assert [urls for _, urls in db.executed] == [[CHALLENGED]]
    assert (report["complete"], report["stop_reason"], report["docs_found"]) == (
        False, "deadline", 1)
    assert set(_dataset(cfg)) == {_doc_id(CHALLENGED)}
    rest = _everything(*LISTED)
    report = _pull(one, rest, tmp_path)
    assert [urls for _, urls in rest.executed] == [[EMPTY], [VINEGARY]]
    assert (report["complete"], report["docs_reused"], report["docs_found"]) == (True, 1, 2)
    assert set(_dataset(cfg)) == {_doc_id(u) for u in (CHALLENGED, EMPTY, VINEGARY)}


def test_a_doc_asked_in_one_of_its_two_shards_is_asked_again_after_a_stop(cfg, tmp_path):
    # Its row waits in the second shard; the pull stops after the first shard's lookup.
    waiting = f"https://{SPLIT_HOST}/waiting"
    one = replace(cfg, "text_index", crawlerdb_text_chunk=1, prior_file=_list(
        tmp_path / "list" / "split.parquet", [waiting]))
    db = CrawlerDb({_table(waiting, 1): {waiting: ("second", None)}})
    report = _pull(one, db, tmp_path, until=OPEN_HOUR + timedelta(hours=1),
                   now=lambda: OPEN_HOUR + timedelta(hours=2 if db.executed else 0))
    assert len(db.executed) == 1 and _table(waiting, 0) in db.executed[0][0]
    assert (report["complete"], report["docs_asked"], report["docs_found"]) == (False, 0, 0)
    assert _unfound(one) == set()
    report = _pull(one, db, tmp_path)
    assert (report["complete"], report["docs_skipped"], report["docs_found"]) == (True, 0, 1)
    assert _dataset(one) == {_doc_id(waiting): ("second", None)}


def _unfound(cfg) -> set[int]:
    path = Path(cfg.text_index.crawlerdb_text_root) / crawlerdbtext.UNFOUND_DIR / "ids.parquet"
    return set(pq.read_table(path).column("doc_id").to_pylist())


@pytest.mark.parametrize(("error", "reason"), [
    (errors.QueryCanceled("canceling statement due to statement timeout"),
     "statement_timeout"),
    (psycopg.OperationalError("server closed the connection unexpectedly"),
     "connection_lost")])
def test_a_lookup_cut_by_its_timeout_or_a_lost_connection_keeps_the_rows_before(
        cfg, tmp_path, error, reason):
    one = replace(cfg, "text_index", crawlerdb_text_chunk=1)

    class Breaks(CrawlerDb):
        def cursor(self):
            if self.executed:
                raise error
            return super().cursor()

    report = _pull(one, Breaks(_everything(*LISTED).tables), tmp_path)
    assert (report["complete"], report["stop_reason"], report["docs_found"]) == (
        False, reason, 1)
    assert set(_dataset(cfg)) == {_doc_id(CHALLENGED)}


@pytest.mark.parametrize("error", [
    errors.QueryCanceled("canceling statement due to statement timeout"),
    psycopg.OperationalError("server closed the connection unexpectedly")])
def test_a_first_lookup_that_breaks_leaves_the_dataset(cfg, tmp_path, error):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before = _dataset(cfg)

    class Breaks(CrawlerDb):
        def cursor(self):
            raise error

    with pytest.raises(type(error)):
        _pull(cfg, Breaks({}), tmp_path)
    assert _dataset(cfg) == before


def test_a_pull_under_io_load_stops_before_its_deadline_and_keeps_what_it_found(cfg,
                                                                              tmp_path):
    # The TA's run: the load rises after the first lookup and stays high past 19:00.
    # Each lookup reads the load afresh: the fake clock moves only while the guard sleeps.
    one = replace(replace(cfg, "text_index", crawlerdb_text_chunk=1), "guard", probe_ttl_s=0.0)
    db = _everything(*LISTED)
    probes = iter([0] * cfg.guard.probes + [cfg.guard.max_io_waiters + 5] * 10_000)
    until = datetime(2026, 11, 30, 17, 30, tzinfo=UTC)
    report = _pull(one, db, tmp_path, guarded=True, io_waiters=lambda: next(probes),
                   until=until, now=lambda: datetime(2026, 11, 30, 17, 15, tzinfo=UTC))
    assert len(db.executed) == 1
    assert (report["complete"], report["docs_found"]) == (False, 1)
    assert datetime.fromisoformat(report["finished_at"]) <= until
    assert read_pull_record(Path(cfg.text_index.crawlerdb_text_root)) == report


def test_a_pull_that_io_load_holds_from_the_start_leaves_the_dataset(cfg, tmp_path):
    _pull(cfg, _everything(CHALLENGED, EMPTY), tmp_path)
    before = _dataset(cfg)
    db = _everything(VINEGARY)
    with pytest.raises(ReadWindowClosed):
        _pull(cfg, db, tmp_path, guarded=True,
              io_waiters=lambda: cfg.guard.max_io_waiters + 5,
              until=datetime(2026, 11, 30, 17, 30, tzinfo=UTC),
              now=lambda: datetime(2026, 11, 30, 17, 15, tzinfo=UTC))
    assert db.executed == []
    assert _dataset(cfg) == before


def test_run_pull_reads_the_shard_rule_under_the_work_lock_and_queries_without_it(
        cfg, tmp_path, monkeypatch):
    db = _everything(*LISTED)

    class Probe(CrawlerDb):
        def cursor(self):
            # A refresh step could take the work lock while the lookups run.
            with work_lock(cfg, exclusive=True):
                pass
            return db.cursor()

        def close(self):
            pass

    opened: list[float] = []

    def open_crawlerdb(c, min_interval_s):
        opened.append(min_interval_s)
        return ReadOnlySession(Probe({}), timeout_s=120)

    monkeypatch.setattr(crawlerdbtext, "shard_router", lambda c: _router())
    monkeypatch.setattr(crawlerdbtext, "open_crawlerdb", open_crawlerdb)
    paced = replace(cfg, "text_index", crawlerdb_text_min_interval_s=0.1,
                    crawlerdb_text_statement_timeout_s=30)
    assert run_pull(paced, tmp_path / "text")["docs_found"] == 3
    # The pull paces and times out its own lookups.
    assert opened == [0.1]
    assert db.settings == [("SELECT set_config('statement_timeout', %s, false)", ("30s",))]
    with work_lock(cfg, exclusive=True), pytest.raises(LockBusy):
        run_pull(cfg, tmp_path / "text")


def test_a_missing_shard_rule_is_an_error_not_an_exit(cfg):
    with pytest.raises(TextIndexError, match=r"split_hosts\.parquet is missing"):
        crawlerdbtext.shard_router(cfg)


def test_a_prepull_then_a_delta_swap_leaves_g_minus_1_only_the_new_docs(cfg, tmp_path,
                                                                        monkeypatch):
    # End to end on the real pull and the build's doc pick: a full list of 60 docs without
    # text, a pre-pull that stops at its limit and goes on, then a derived list that
    # pushes out the last 10 docs and adds 10 fresh ones on G-1.
    full = [f"https://site{i % 7}.example/page-{i}" for i in range(60)]
    fresh = [f"https://news{i % 3}.example/today-{i}" for i in range(10)]
    derived = fresh[:5] + full[:50] + fresh[5:]
    unknown = {full[3], full[40], fresh[2]}       # crawlerdb has nothing for these
    db = _everything(*(u for u in full + fresh if u not in unknown))

    def use(urls, run):
        monkeypatch.setattr(crawlerdbtext, "resolve_prior", lambda c: (
            _list(tmp_path / "list" / f"{run}.parquet", urls), run))

    small = replace(cfg, "text_index", crawlerdb_text_chunk=5)
    use(full, "run-full")
    reports = []
    for _ in range(20):
        # Each pull has time for two lookups of five URLs.
        seconds = iter(range(0, 10_000, 30))
        timed = replace(small, "text_index", crawlerdb_text_max_minutes=3.0)
        reports.append(_pull(timed, db, tmp_path,
                             now=lambda s=seconds: OPEN_HOUR + timedelta(seconds=next(s))))
        if reports[-1]["complete"]:
            break
    assert len(reports) > 2 and reports[-1]["complete"]
    assert not any(r["complete"] for r in reports[:-1])
    # Each doc is asked once: a resumed pull skips what an earlier one found nothing for.
    assert sum(r["docs_asked"] for r in reports) == 60
    assert reports[-1]["docs_skipped"] == 2
    assert set(_dataset(cfg)) == {_doc_id(u) for u in full if u not in unknown}

    use(derived, "run-delta")
    db.executed.clear()
    g1 = _pull(small, db, tmp_path)
    asked = {u for _, urls in db.executed for u in urls}
    # Only the fresh docs and the two docs crawlerdb had nothing for.
    assert asked == set(fresh) | {full[3], full[40]}
    assert (g1["docs_wanted"], g1["docs_reused"], g1["docs_to_ask"], g1["complete"]) == (
        60, 48, 12, True)
    # A finished pull keeps no list of docs to skip: the next list asks them again.
    assert not (Path(cfg.text_index.crawlerdb_text_root) / crawlerdbtext.UNFOUND_DIR).exists()
    # The build gives a crawlerdb title to every doc of the derived list crawlerdb knows.
    *_, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), tmp_path / "text", 10,
                             str(tmp_path / "list" / "run-delta.parquet"), [CHALLENGE_SHA1],
                             Path(cfg.text_index.crawlerdb_text_root), 1_000)
    titled = {r["doc_id"] for r in reader.read_all().to_pylist() if r["title"]}
    assert titled == {_doc_id(u) for u in derived if u not in unknown}
