"""The delta lane: on G-1, the pages fetched since the live snapshot join the live list.

A refresh cuts its list from an export that is days old by the golden day, and pages
first fetched after it hold many golden URLs (docs/DESIGN.md §12). `isel delta` reads
only those pages and keeps the best K of the live list and them:

1. scan: `pull.pull_full` with `since`, the live run's `snapshot_at` by default, into
   `work/delta/run=<live>/scan=<UTC day>/export`. A shard that fails is recorded and left out; the
   other shards still count.
2. score: the live cycle's FeatureStore and model in frame mode "delta", so a page
   fetched after the snapshot scores as if fetched at it (`fetch_age_days` 0) and every
   other feature is the one a full export row would get. Rows below the live list's
   boundary score cannot enter it and are not kept.
3. derive: the live manifest's rows and the kept rows, each URL at its best score, the
   top K in `RANK_ORDER`, written by `manifest.write_run` with the live run as parent.
   `_MANIFEST.json` keeps the live run's facts, so `publish` reads it like any
   select-full run, and adds `derived_from`, `delta_since`, `admitted` and `pushed_out`.
   A refresh never takes such a run for its own (`refresh._model_run`).
4. publish (`--publish`): `publish.load_selection`, `publish.swap`, `recrawl.sync`.

The derived run has its own label, so recrawl, the rank job's pull and build, and
Metric follow it as they follow any swap; its `cutoff_datetime` is the live run's, so
the cycle stays the same. `--dry-run` writes the derived run under the scan's
`selection` and writes no database.

`isel delta --loop` (the `delta` service) runs the lane once per golden day on G-1, as
`delta.mode` says: "dry_run" writes the run only, "publish" swaps it in (`tick`).
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time
from collections.abc import Callable, Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, NoReturn

import pyarrow as pa

from isel.config import Config, hhmm_minutes
from isel.io import (
    LockBusy,
    atomic_write_json,
    code_version,
    file_lock,
    open_duckdb,
    read_json,
    sql_str,
    utc_id,
    write_parquet_atomic,
)
from isel.notify import alert
from isel.schedule import cycle_at, golden_days, swap_allowed, utc

log = logging.getLogger(__name__)

DELTA_DIR = "delta"
# Facts of the live run that the derived run keeps: publish and model_runs read them.
LIVE_FACTS = ("scope", "k", "candidates", "tau", "model_dir", "snapshot_at", "target_batch",
              "model_meta")


class DeltaRefused(RuntimeError):
    """Raised when the delta lane must not run now, or not on this live run."""


@dataclass(frozen=True)
class Live:
    """The live run: its `model_runs` row and its select-full manifest."""

    id: int
    label: str
    cutoff_at: datetime | None
    run_dir: Path
    meta: Mapping[str, Any]


def delta_dir(cfg: Config, label: str) -> Path:
    """The delta lane's files for live run `label`; refresh's CLEAR deletes them."""
    return cfg.work_dir / DELTA_DIR / f"run={label}"


def read_live(cfg: Config) -> Live:
    """The live run, read as the reader role, and its manifest after a checksum check.

    Raises:
        DeltaRefused: If selectdb has no single live run.
    """
    from isel.manifest import validate_run
    from isel.selectdb import connect

    conn = connect(cfg, cfg.selectdb.reader_dsn_env, read_only=True)
    try:
        rows = conn.execute("SELECT id, run_label, cutoff_datetime FROM public.model_runs "
                            "WHERE status = 'live'").fetchall()
    finally:
        conn.close()
    if len(rows) != 1:
        raise DeltaRefused(f"expected one live run, found {len(rows)}")
    ((run_id, label, cutoff),) = rows
    run_dir = cfg.work_dir / "full" / "selection" / f"run={label}"
    return Live(int(run_id), label, cutoff, run_dir, validate_run(run_dir))


# ---------------------------------------------------------------- refusals


def golden_day_after(day: date, cfg: Config) -> date:
    """The first `guard.month_days` day after `day`: the next day Metric measures."""
    return next(golden_days(day + timedelta(days=1), cfg.guard.month_days))


def _at(day: date, hhmm: str) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(
        minutes=hhmm_minutes(hhmm))


def refusals(cfg: Config, now: datetime, live: Live, *, publish: bool,
             admitted: int | None = None, unswapped: int | None = None) -> list[str]:
    """Why the lane must not run on `live` now; empty if it may.

    Every run needs a select-full live run of the cycle that owns `now`, not derived
    already. `publish` adds the clock: `delta.mode` "publish", the day G - `delta.day_offset`
    for the next `guard.month_days` day G, not before `delta.scan_start`, not at or
    after `delta.publish_by`, outside the swap freeze and the guard's month window.
    `admitted` (known after the derive) must not exceed `delta.max_admit`, and
    `unswapped` (known before the load) must be 0: a load drops loaded runs that were
    never swapped, which would take a refresh's pending run.
    """
    d, now = cfg.delta, utc(now)
    out = []
    if live.meta.get("scope") != "full":
        out.append(f"the live run {live.label} is not a select-full run")
    if "derived_from" in live.meta:
        out.append(f"the live run {live.label} is a delta run already "
                   f"(of {live.meta['derived_from']})")
    start = cycle_at(now, cfg).start_at
    if live.cutoff_at is None or live.cutoff_at < start:
        out.append(f"the live run {live.label} is not this cycle's (cycle start "
                   f"{start.isoformat()}, cutoff {live.cutoff_at})")
    if not publish:
        return out
    if d.mode != "publish":
        out.append(f"delta.mode is {d.mode!r}, not 'publish'")
    target = golden_day_after(now.date(), cfg)
    day = target - timedelta(days=d.day_offset)
    if now.date() != day:
        out.append(f"the lane publishes on {day} for golden day {target}, not on {now.date()}")
    elif now < _at(day, d.scan_start):
        out.append(f"the lane starts no scan before {_at(day, d.scan_start).isoformat()}")
    elif now >= _at(day, d.publish_by):
        out.append(f"the lane publishes nothing from {_at(day, d.publish_by).isoformat()}")
    window = cfg.guard.month_window
    if (now.day in cfg.guard.month_days
            and _at(now.date(), window[0]) <= now < _at(now.date(), window[1])):
        out.append("inside the guard's month window: Metric may be reading the list")
    if not swap_allowed(now, cfg.schedule):
        out.append("inside the swap freeze window")
    if admitted is not None and admitted > d.max_admit:
        out.append(f"{admitted} pages would join the list, more than delta.max_admit "
                   f"{d.max_admit}")
    if unswapped:
        out.append(f"selectdb holds {unswapped} loaded runs that were never swapped in")
    return out


def _check(cfg: Config, now: datetime, live: Live, **kw: Any) -> None:
    reasons = refusals(cfg, now, live, **kw)
    if reasons:
        raise DeltaRefused("; ".join(reasons))


# ---------------------------------------------------------------- scan, score, derive


def pull_delta(cfg: Config, since: datetime, out: Path,
               now: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict[str, Any]:
    """Reads the rows fetched at or after `since` into `out/export`, resumably."""
    from isel.pg import open_crawlerdb
    from isel.pull import pull_full

    with ExitStack() as stack:
        sessions = [stack.enter_context(closing(open_crawlerdb(cfg)))
                    for _ in range(cfg.delta.connections)]
        return pull_full(cfg, sessions, out / "export", now=now(), since=since)


def score_delta(cfg: Config, work_dir: Path, live: Mapping[str, Any],
                out: Path) -> dict[str, Any]:
    """Scores every exported delta row with the live run's model; keeps the possible ones.

    Writes `out/scored/shard=NNN.parquet` (url, shard, h, score) for the rows scoring at
    least the live list's boundary score, one shard at a time; a shard already written
    is skipped, so a rerun resumes.

    Raises:
        DeltaRefused: If the scan finished no shard, or the work dir no longer holds the
            live run's sample, model or target batch (a later cycle cleared it).
    """
    from isel.backtest import frozen_model
    from isel.features import open_store
    from isel.score import SCORED_SCHEMA, _scored

    export = out / "export"
    exported = read_json(export / "_meta.json") or {}
    shards = sorted(exported.get("shards_done", []))
    if not shards:
        raise DeltaRefused(f"the delta scan in {export} finished no shard")
    store = open_store(cfg, work_dir, next_batch=True)
    if store.snapshot_at != datetime.fromisoformat(live["snapshot_at"]):
        raise DeltaRefused(f"the sample is of the snapshot {store.snapshot_at.isoformat()}, "
                           f"not the live run's {live['snapshot_at']}")
    model = frozen_model(cfg, store, Path(live["model_dir"]))
    target = store.batches[-1].batch_id
    if target != live["target_batch"]:
        raise DeltaRefused(f"golden now ends at batch {target}; the live run scored "
                           f"batch {live['target_batch']}")
    floor = float(live["boundary_score"])
    scored_dir = out / "scored"
    meta_path = scored_dir / "_meta.json"
    header = {"run_id": live["run_id"], "model_dir": live["model_dir"], "floor": floor,
              "since": exported.get("since"), "export_started_at": exported["started_at"]}
    meta = read_json(meta_path) or {}
    if meta and any(meta.get(key) != value for key, value in header.items()):
        raise DeltaRefused(f"{scored_dir} holds scores of another run or scan; move it away")
    meta.update(header, code_version=code_version())
    done: dict[str, dict[str, int]] = meta.setdefault("shards", {})
    for shard in shards:
        if str(shard) in done:
            continue
        kept, scored = [SCORED_SCHEMA.empty_table()], 0
        for path in sorted((export / f"shard={shard:03d}").glob("part-*.parquet")):
            store.load_chunk(path)
            frame, scores = _scored(model, store.frame(target, "delta"))
            kept.append(pa.table({"url": frame.column("url"), "shard": frame.column("shard"),
                                  "h": frame.column("h"), "score": pa.array(scores)},
                                 schema=SCORED_SCHEMA).filter(pa.array(scores >= floor)))
            scored += frame.num_rows
        table = pa.concat_tables(kept)
        write_parquet_atomic(table, scored_dir / f"shard={shard:03d}.parquet")
        done[str(shard)] = {"scored": scored, "kept": table.num_rows}
        atomic_write_json(meta_path, meta)
        log.info("delta shard %03d: kept %d of %d rows", shard, table.num_rows, scored)
    meta["finished_at"] = datetime.now(UTC).isoformat()
    atomic_write_json(meta_path, meta)
    return {"shards": len(done), "scored": sum(v["scored"] for v in done.values()),
            "kept": sum(v["kept"] for v in done.values()), "floor": floor}


def derive_run(cfg: Config, work_dir: Path, live: Live, out: Path, selection_dir: Path,
               run_id: str | None = None) -> dict[str, Any]:
    """Writes the top K of the live list and the kept delta rows as a new run.

    A URL on both keeps its better score; on a tie the live row (and its shard). A
    delta row's `domain_id` comes from its export shard, as `select_full` does.
    """
    from isel.manifest import RANK_ORDER, write_run

    k = int(live.meta["k"])
    scored = out / "scored"
    con = open_duckdb(cfg, work_dir / "duckdb_tmp")
    try:
        con.execute("CREATE TEMP TABLE live_rows AS SELECT url, crawl_shard, domain_id, "
                    "score, reason FROM read_parquet("
                    f"{sql_str(str(live.run_dir / 'manifest' / '*.parquet'))})")
        con.execute("CREATE TEMP TABLE fresh (url VARCHAR, crawl_shard SMALLINT, "
                    "domain_id BIGINT, score DOUBLE)")
        for path in sorted(scored.glob("shard=*.parquet")):
            shard = int(path.stem.removeprefix("shard="))
            parts = sql_str(str(out / "export" / f"shard={shard:03d}" / "part-*.parquet"))
            con.execute(
                "INSERT INTO fresh SELECT s.url, s.shard, e.domain_id, s.score "
                f"FROM read_parquet({sql_str(str(path))}) s LEFT JOIN "
                f"(SELECT url, min(domain_id) AS domain_id FROM read_parquet({parts}, "
                "hive_partitioning = false) GROUP BY url) e USING (url)")
        (delta_rows,) = con.execute("SELECT count(*) FROM fresh").fetchone()
        con.execute(f"""CREATE TEMP TABLE derived AS
            SELECT url, crawl_shard, domain_id, score, reason FROM (
              SELECT *, md5_number_lower(url) AS h FROM (
                SELECT url, crawl_shard, domain_id, score, reason, 1 AS on_live FROM live_rows
                UNION ALL
                SELECT url, crawl_shard, domain_id, score, NULL::VARCHAR[], 0 FROM fresh)
              QUALIFY row_number() OVER (PARTITION BY url
                                         ORDER BY score DESC, on_live DESC,
                                                  crawl_shard ASC) = 1)
            ORDER BY {RANK_ORDER} LIMIT {k}""")
        admitted, pushed_out = con.execute(
            "SELECT (SELECT count(*) FROM derived ANTI JOIN live_rows USING (url)), "
            "(SELECT count(*) FROM live_rows ANTI JOIN derived USING (url))").fetchone()
        facts = {key: live.meta[key] for key in LIVE_FACTS}
        meta = write_run(
            cfg, con, "SELECT url, crawl_shard, domain_id, score, reason FROM derived",
            selection_dir, run_id or utc_id(),
            {**facts, "derived_from": live.label,
             "delta_since": (read_json(out / "export" / "_meta.json") or {}).get("since"),
             "delta_rows": int(delta_rows), "admitted": int(admitted),
             "pushed_out": int(pushed_out), "code_version": code_version(),
             "selected_at": datetime.now(UTC).isoformat()},
            parent_dir=live.run_dir)
    finally:
        con.close()
    return meta


# ---------------------------------------------------------------- publish


def unswapped_runs(conn: Any) -> int:
    """Loaded runs never swapped in: tables `publish` would drop on the next load."""
    from isel.publish import RUN_TABLE_RE

    (n,) = conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public' "
                        "AND tablename ~ %s", (RUN_TABLE_RE,)).fetchone()
    return int(n)


def publish_delta(cfg: Config, live: Live, run_dir: Path, out: Path,
                  clock: Callable[[], datetime] = lambda: datetime.now(UTC)
                  ) -> dict[str, Any]:
    """Moves the derived run into `full/selection`, loads it, swaps it in, syncs the recrawl.

    The run stays in the scan's `selection` until every check passes, so a refused run
    never becomes the parent of a later select-full run. A load, a recheck or a swap
    that fails drops the loaded table and moves the run to `out/rejected`. The recheck
    of `delta.publish_by` comes after the load; the swap's own retries may still end
    a few minutes past it, before `rank.pull_start`.

    Raises:
        DeltaRefused: If a check fails before the swap; the live list is unchanged.
    """
    from isel.publish import _drop_unswapped, load_selection, swap
    from isel.recrawl import sync
    from isel.selectdb import admin

    meta = read_json(run_dir / "_MANIFEST.json")
    target = cfg.work_dir / "full" / "selection" / run_dir.name
    with admin(cfg) as conn:
        _check(cfg, clock(), live, publish=True, admitted=meta["admitted"],
               unswapped=unswapped_runs(conn))
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(run_dir, target)
        try:
            loaded = load_selection(cfg, conn, target, cfg.work_dir)
            try:
                _check(cfg, clock(), live, publish=True)
                swapped = swap(cfg, conn, loaded["db_run_id"], now=clock)
                if not swapped["swapped"]:
                    raise DeltaRefused(f"the swap was refused: {swapped['reason']}")
            except BaseException:
                _drop_unswapped(conn)
                raise
        except BaseException:
            rejected = out / "rejected"
            rejected.mkdir(parents=True, exist_ok=True)
            os.replace(target, rejected / target.name)
            raise
    with admin(cfg, ready=True) as conn:
        synced = sync(cfg, conn, now=clock)
    return {"db_run_id": loaded["db_run_id"], "run_dir": str(target), "load": loaded,
            "swap": swapped, "sync": synced}


# ---------------------------------------------------------------- the command


def scan_dir(cfg: Config, label: str, day: date) -> Path:
    """The scan of live run `label` started on `day`: a rerun that day resumes it.

    A scan of an earlier day misses the pages fetched since, so it is never reused.
    """
    return delta_dir(cfg, label) / f"scan={day.isoformat()}"


def _same_since(out: Path, since: datetime) -> None:
    exported = read_json(out / "export" / "_meta.json") or {}
    want = since.astimezone(UTC).isoformat()
    if exported and exported.get("since") != want:
        raise DeltaRefused(f"{out} holds a scan since {exported.get('since')}, not {want}; "
                           "move it away")


def run_delta(cfg: Config, *, publish: bool, since: datetime | None = None,
              clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict[str, Any]:
    """`isel delta`: scan, score, derive; with `publish`, load, swap and sync.

    The scan goes to `scan_dir` for today. It holds no lock: it reads crawlerdb into
    the delta dir only. Scoring, the derive and the publish read what a refresh step
    rebuilds, so they hold the work lock shared.

    Raises:
        DeltaRefused: If a refusal holds (`refusals`); nothing was published.
        LockBusy: If a refresh step holds the work lock after the scan; a rerun the
            same day resumes the scan.
    """
    from isel.refresh import work_lock

    live = read_live(cfg)
    now = utc(clock())
    _check(cfg, now, live, publish=publish)
    since = since or datetime.fromisoformat(live.meta["snapshot_at"])
    out = scan_dir(cfg, live.label, now.date())
    _same_since(out, since)
    scan = pull_delta(cfg, since, out, now=clock)
    with work_lock(cfg, exclusive=False):
        scoring = score_delta(cfg, cfg.work_dir, live.meta, out)
        meta = derive_run(cfg, cfg.work_dir, live, out, out / "selection")
        run_dir = out / "selection" / f"run={meta['run_id']}"
        report = {"live_run": live.label, "since": since.isoformat(), "scan": scan,
                  "score": scoring, "run_id": meta["run_id"], "admitted": meta["admitted"],
                  "pushed_out": meta["pushed_out"], "boundary_score": meta["boundary_score"],
                  "run_dir": str(run_dir)}
        if publish:
            report["publish"] = publish_delta(cfg, live, run_dir, out, clock)
            report["run_dir"] = report["publish"]["run_dir"]
    return report


# ---------------------------------------------------------------- the loop

# Outside DELTA_DIR, which a refresh CLEAR deletes: one record per golden day G.
STATE_DIR = "delta_state"
PENDING, DONE, REFUSED, FAILED = "pending", "done", "refused", "failed"
TERMINAL = frozenset({DONE, REFUSED, FAILED})


def state_path(cfg: Config, golden_day: date) -> Path:
    return cfg.work_dir / STATE_DIR / f"{golden_day.isoformat()}.json"


def read_state(cfg: Config, golden_day: date) -> dict[str, Any]:
    return read_json(state_path(cfg, golden_day)) or {
        "golden_day": golden_day.isoformat(), "status": PENDING, "attempts": 0}


def _outage(exc: BaseException) -> bool:
    """True for an outage a later tick may get past: it uses up no attempt."""
    from isel.pg import connection_lost

    return isinstance(exc, LockBusy) or connection_lost(exc)


def tick(cfg: Config, clock: Callable[[], datetime] = lambda: datetime.now(UTC),
         run: Callable[..., dict[str, Any]] = run_delta) -> dict[str, Any]:
    """One round of `isel delta --loop`: on G - `delta.day_offset`, runs the lane once.

    It idles while `delta.mode` is "off", outside [`scan_start`, `publish_by`) of that
    day, and once G's record is final. Otherwise it runs `run_delta`, publishing only in
    mode "publish": success is `done`, a refusal `refused`; an outage defers to the next
    tick and any other error counts an attempt, `failed` at `delta.max_attempts`. A
    record still pending at `publish_by` is `failed`: the live list stays.
    """
    d, now = cfg.delta, utc(clock())
    g = golden_day_after(now.date(), cfg)
    day = g - timedelta(days=d.day_offset)
    start, end = _at(day, d.scan_start), _at(day, d.publish_by)
    out: dict[str, Any] = {"golden_day": g.isoformat(), "delta_day": day.isoformat(),
                           "mode": d.mode}
    if d.mode == "off":
        return {**out, "decision": "idle", "why": "delta.mode is off"}
    if now < start:
        return {**out, "decision": "idle", "why": f"works from {start.isoformat()}"}
    try:
        with file_lock(cfg.work_dir / STATE_DIR / "lock"):
            record = read_state(cfg, g)
            if record["status"] in TERMINAL:
                return {**out, "decision": "idle",
                        "why": f"the record of {g} is {record['status']}"}
            if now >= end:
                if "started_at" not in record:
                    return {**out, "decision": "idle",
                            "why": f"no tick ran before {end.isoformat()}"}
                record.update(status=FAILED, finished_at=now.isoformat(),
                              reason=f"not done by delta.publish_by {end.isoformat()}: "
                                     f"{record.get('reason')}")
                atomic_write_json(state_path(cfg, g), record)
                alert(cfg, "delta", g, FAILED, live=record.get("live_run"))
                return {**out, "decision": "failed", "why": record["reason"]}
            record.setdefault("started_at", now.isoformat())
            record["mode"] = d.mode
            decision = _run(cfg, record, clock, run)
            atomic_write_json(state_path(cfg, g), record)
            if record["status"] in (REFUSED, FAILED):
                alert(cfg, "delta", g, record["status"], live=record.get("live_run"))
    except LockBusy:
        return {**out, "decision": "idle", "why": "another delta tick holds the lock"}
    return {**out, "decision": decision, "status": record["status"],
            "why": record.get("reason")}


def _run(cfg: Config, record: dict[str, Any], clock: Callable[[], datetime],
         run: Callable[..., dict[str, Any]]) -> str:
    """Runs the lane for `record`, updating it in place; returns the decision."""
    try:
        live = read_live(cfg)
        record["live_run"] = live.label
        if "derived_from" in live.meta:
            record.update(status=DONE, reason=f"the live run {live.label} is a delta run "
                          f"already (of {live.meta['derived_from']})")
            return "done"
        report = run(cfg, publish=cfg.delta.mode == "publish", clock=clock)
    except DeltaRefused as exc:
        record.update(status=REFUSED, reason=str(exc))
        return "refused"
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        if _outage(exc):
            log.warning("delta tick deferred: %s", reason)
            record["reason"] = f"deferred: {reason}"
            return "deferred"
        log.exception("delta tick failed")
        attempts = int(record.get("attempts", 0)) + 1
        record.update(attempts=attempts, reason=reason,
                      status=FAILED if attempts >= cfg.delta.max_attempts else PENDING)
        return f"attempt {attempts} failed"
    record.update(status=DONE, reason=None, run_id=report["run_id"],
                  finished_at=utc(clock()).isoformat(), report=report)
    return "published" if "publish" in report else "dry_run"


def status(cfg: Config) -> list[dict[str, Any]]:
    """Every golden day's record of the loop, oldest first."""
    folder = cfg.work_dir / STATE_DIR
    return [read_json(p) for p in sorted(folder.glob("*.json"))] if folder.exists() else []


def _exit_on_sigterm(signum: int, frame: Any) -> None:
    raise SystemExit(0)


def run_loop(cfg: Config, clock: Callable[[], datetime] = lambda: datetime.now(UTC),
             sleep: Callable[[float], None] = time.sleep) -> NoReturn:
    """Ticks every `delta.poll_s`, printing one JSON line per tick.

    SIGTERM becomes SystemExit; any other exception in a tick is logged and retried.
    """
    signal.signal(signal.SIGTERM, _exit_on_sigterm)
    while True:
        try:
            result = tick(cfg, clock)
        except Exception:
            log.exception("delta tick failed")
        else:
            print(json.dumps(result, sort_keys=True, default=str), flush=True)
        sleep(cfg.delta.poll_s)
