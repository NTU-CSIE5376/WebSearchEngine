"""The delta lane: on G-1, the pages fetched since the live snapshot join the live list.

A refresh cuts its list from an export that is days old by the golden day, and pages
first fetched after it hold many golden URLs (docs/DESIGN.md §12). `isel delta` reads
only those pages and keeps the best K of the live list and them:

1. scan: `pull.pull_full` with `since`, the live run's `snapshot_at` by default, into
   `work/delta/run=<live>/export`. A shard that fails is recorded and left out; the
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
the cycle stays the same. `--dry-run` writes the derived run under
`work/delta/run=<live>/selection` and writes no database.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa

from isel.config import Config, hhmm_minutes
from isel.io import (
    atomic_write_json,
    code_version,
    open_duckdb,
    read_json,
    sql_str,
    utc_id,
    write_parquet_atomic,
)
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
    already. `publish` adds the clock: `delta.enabled`, the day G - `delta.day_offset`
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
    if not d.enabled:
        out.append("delta.enabled is false")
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
                                         ORDER BY score DESC, on_live DESC) = 1)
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


def publish_delta(cfg: Config, live: Live, run_dir: Path,
                  clock: Callable[[], datetime] = lambda: datetime.now(UTC)
                  ) -> dict[str, Any]:
    """Loads the derived run, swaps it in before `delta.publish_by`, syncs the recrawl.

    A load or a swap that ends past `delta.publish_by`, or a refused swap, drops the
    loaded table again, so the live list stays the one it was.

    Raises:
        DeltaRefused: If a check fails before the swap; the live list is unchanged.
    """
    from isel.publish import _drop_unswapped, load_selection, swap
    from isel.recrawl import sync
    from isel.selectdb import admin

    meta = read_json(run_dir / "_MANIFEST.json")
    with admin(cfg) as conn:
        _check(cfg, clock(), live, publish=True, admitted=meta["admitted"],
               unswapped=unswapped_runs(conn))
        loaded = load_selection(cfg, conn, run_dir, cfg.work_dir)
        try:
            _check(cfg, clock(), live, publish=True)
            swapped = swap(cfg, conn, loaded["db_run_id"], now=clock)
            if not swapped["swapped"]:
                raise DeltaRefused(f"the swap was refused: {swapped['reason']}")
        except BaseException:
            _drop_unswapped(conn)
            raise
    with admin(cfg, ready=True) as conn:
        synced = sync(cfg, conn, now=clock)
    return {"db_run_id": loaded["db_run_id"], "load": loaded, "swap": swapped,
            "sync": synced}


# ---------------------------------------------------------------- the command


def run_delta(cfg: Config, *, publish: bool, since: datetime | None = None,
              clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> dict[str, Any]:
    """`isel delta`: scan, score, derive; with `publish`, load, swap and sync.

    The scan holds no lock: it reads crawlerdb into the delta dir only. Scoring, the
    derive and the publish read what a refresh step rebuilds, so they hold the work
    lock shared.

    Raises:
        DeltaRefused: If a refusal holds (`refusals`); nothing was published.
    """
    from isel.refresh import work_lock

    live = read_live(cfg)
    _check(cfg, clock(), live, publish=publish)
    since = since or datetime.fromisoformat(live.meta["snapshot_at"])
    out = delta_dir(cfg, live.label)
    scan = pull_delta(cfg, since, out, now=clock)
    with work_lock(cfg, exclusive=False):
        scoring = score_delta(cfg, cfg.work_dir, live.meta, out)
        selection = (cfg.work_dir / "full" / "selection") if publish else out / "selection"
        meta = derive_run(cfg, cfg.work_dir, live, out, selection)
        report = {"live_run": live.label, "since": since.isoformat(), "scan": scan,
                  "score": scoring, "run_id": meta["run_id"], "admitted": meta["admitted"],
                  "pushed_out": meta["pushed_out"], "boundary_score": meta["boundary_score"],
                  "run_dir": str(selection / f"run={meta['run_id']}")}
        if publish:
            report["publish"] = publish_delta(cfg, live, selection / f"run={meta['run_id']}",
                                              clock)
    return report
