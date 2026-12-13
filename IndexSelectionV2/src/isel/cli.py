"""Command line: `isel --config base.toml [--config overlay.toml] <command> [options]`.

Exit codes: 0 success, 2 config error, 3 a refresh step holds the work dir.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from isel import refresh
from isel.config import Config, ConfigError, load_config
from isel.io import LockBusy, atomic_write_json, configure_logging, open_duckdb, sql_str

WORK_BUSY = ("refresh is running a step on this work dir (see `isel refresh --status`); "
             "retry when it is done, or stop the refresh service first")


def _ids(text: str | None) -> list[int] | None:
    """Parses `0-3,7,10-12` into a sorted id list."""
    if not text:
        return None
    out: set[int] = set()
    for part in text.split(","):
        lo, _, hi = part.partition("-")
        out.update(range(int(lo), int(hi or lo) + 1))
    return sorted(out)


def _names(text: str | None, default: list[str]) -> list[str]:
    return [n for n in text.split(",") if n] if text else list(default)


def _baselines(text: str | None, cfg: Config) -> list[str]:
    """Baseline names from `--baselines` (default `eval.baselines`); unknown names exit."""
    from isel.config import KNOWN_BASELINES

    names = _names(text, cfg.eval.baselines)
    unknown = sorted(set(names) - set(KNOWN_BASELINES))
    if unknown:
        raise SystemExit(f"unknown baselines {unknown}; known: {', '.join(KNOWN_BASELINES)}")
    return names


def _print(obj: Any) -> None:
    print(json.dumps(obj, indent=2, sort_keys=True, default=str))


def _router(cfg: Config):
    from isel.crawlerdbtext import shard_router
    from isel.textindex import TextIndexError

    try:
        return shard_router(cfg)
    except TextIndexError as exc:
        raise SystemExit(str(exc)) from exc


def cmd_pull_golden(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.golden import pull_golden
    from isel.pg import open_metricdb

    session = open_metricdb(cfg)
    try:
        return pull_golden(session, cfg.work_dir / "golden", cfg.golden.tags)
    finally:
        session.close()


def cmd_pull_dims(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.pg import open_crawlerdb
    from isel.pull import pull_dims

    session = open_crawlerdb(cfg)
    try:
        return pull_dims(cfg, session, cfg.work_dir / "dims")
    finally:
        session.close()


def cmd_pull_full(cfg: Config, args: argparse.Namespace) -> Any:
    import shutil

    from isel.pg import next_allowed_start, next_forbidden_window, open_crawlerdb
    from isel.pull import estimate_full, pull_full

    out = cfg.work_dir / "full" / "export"
    out.mkdir(parents=True, exist_ok=True)
    sessions = []
    try:
        for _ in range(1 if args.dry_run else cfg.full.connections):
            sessions.append(open_crawlerdb(cfg))
        if args.dry_run:
            session = sessions[0]
            estimate = estimate_full(cfg, session, _ids(args.shards))
            now = datetime.now(UTC)
            return {**estimate, "io_waiters_now": session.io_waiters(),
                    "work_dir_free_gb": round(shutil.disk_usage(out).free / 1e9, 1),
                    "forbidden_window_next": [t.isoformat()
                                              for t in next_forbidden_window(now, cfg.guard)],
                    "next_chunk_start": next_allowed_start(
                        now, estimate["chunk_timeout_s"], cfg.guard).isoformat()}
        return pull_full(cfg, sessions, out, _ids(args.shards))
    finally:
        for session in sessions:
            session.close()


def cmd_validate_routing(cfg: Config, args: argparse.Namespace) -> Any:
    """Row-weighted share of sample rows whose shard the router predicts."""
    from isel.urlnorm import HOST_RE

    router = _router(cfg)
    con = open_duckdb(cfg, cfg.work_dir / "duckdb_tmp")
    glob = sql_str(str(cfg.work_dir / "sample" / "shard=*.parquet"))
    pairs = con.execute(
        f"SELECT lower(regexp_extract(url, {sql_str(HOST_RE)}, 1)) AS host, shard, count(*) "
        f"FROM read_parquet({glob}) GROUP BY ALL").fetchall()
    total = primary = candidate = 0
    misses: Counter[str] = Counter()
    for host, shard, n in pairs:
        url = f"https://{host}/"
        total += n
        if router.shard_for_key(router.keyer.key_for_host(host)) == shard:
            primary += n
        if shard in router.candidate_shards(url):
            candidate += n
        else:
            misses[host] += n
    return {"rows": total, "primary_rate": primary / total if total else None,
            "candidate_rate": candidate / total if total else None,
            "top_misses": misses.most_common(20)}


def cmd_build_dataset(cfg: Config, args: argparse.Namespace) -> Any:
    """Writes per-batch pool sizes, label counts, label audit and history flags.

    `canonical_only_positives` are positives whose crawler URL matches only the
    canonical spelling; the official metric compares the raw spelling, so it can
    never count them as indexed.
    """
    from isel.features import open_store

    store = open_store(cfg, cfg.work_dir)
    summary = {}
    for b in store.batches:
        (positives, head, rand, canonical_only) = store.con.execute(
            f"SELECT count(*), count(*) FILTER (WHERE l.in_head), "
            f"count(*) FILTER (WHERE l.in_random), count(*) FILTER (WHERE r.url IS NULL) "
            f"FROM crawl c JOIN label_urls l ON l.url = c.url AND l.batch_id = {b.batch_id} "
            f"LEFT JOIN (SELECT DISTINCT raw_url AS url FROM gold "
            f"WHERE batch_id = {b.batch_id}) r ON r.url = c.url "
            f"WHERE c.last_fetch_ok < '{b.as_of.isoformat()}'::TIMESTAMPTZ").fetchone()
        (golden_urls,) = store.con.execute(
            f"SELECT count(DISTINCT raw_url) FROM gold WHERE batch_id = {b.batch_id}").fetchone()
        summary[str(b.batch_id)] = {
            "created_at": b.created_at, "as_of": b.as_of, "golden_urls": golden_urls,
            "pool_rows_est": store.pool_size(b.batch_id) / store.rate,
            "positive_rows": positives, "head_rows": head, "random_rows": rand,
            "canonical_only_positives": canonical_only,
            "has_history": store.has_history(b.batch_id),
            **store.label_audit(b.batch_id),
        }
    atomic_write_json(cfg.work_dir / "datasets" / "summary.json", summary)
    return summary


def cmd_backtest(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.backtest import run_backtest

    out = run_backtest(cfg, cfg.work_dir, _names(args.feature_sets, [cfg.model.feature_set]),
                       _baselines(args.baselines, cfg))
    return {"results": str(out / "results.json"), "report": str(out / "report.md")}


def cmd_report(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.evaluate import render_report
    from isel.io import read_json

    results = read_json(Path(args.results))
    if results is None:
        raise SystemExit(f"{args.results} not found")
    sys.stdout.write(render_report(results))
    return None


def cmd_train(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.backtest import train_frozen

    return {"model_dir": str(train_frozen(cfg, cfg.work_dir,
                                          _baselines(args.baselines, cfg)))}


def cmd_forward_eval(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.backtest import forward_eval

    out = forward_eval(cfg, cfg.work_dir, [Path(d) for d in args.model_dir], args.batch,
                       _baselines(args.baselines, cfg))
    return {"results": str(out / "results.json"), "report": str(out / "report.md")}


def cmd_derive_sample(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.derive import derive_sample

    return derive_sample(cfg, cfg.work_dir)


def cmd_derive_positives(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.derive import derive_positives

    return derive_positives(cfg, cfg.work_dir, _ids(args.batches))


def cmd_select_sample(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.backtest import select_sample

    meta = select_sample(cfg, cfg.work_dir, Path(args.model_dir), args.k or cfg.eval.k_headline)
    return {k: v for k, v in meta.items() if k != "files"}


def cmd_score_full(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.score import score_full

    return score_full(cfg, cfg.work_dir, Path(args.model_dir), args.k or cfg.eval.k_headline)


def cmd_select_full(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.score import select_full

    meta = select_full(cfg, cfg.work_dir, args.k or cfg.eval.k_headline)
    return {k: v for k, v in meta.items() if k != "files"}


def cmd_migrate_selectdb(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.selectdb import admin, init_role, migrate, render_sql

    if args.sql:
        render_sql(args.stamp_baseline, sys.stdout)
        return None
    with admin(cfg) as conn:
        result = migrate(conn, args.stamp_baseline)
    with admin(cfg) as conn:
        init_role(cfg, conn)
    return {**result, "reader_role": cfg.selectdb.reader_role}


def cmd_publish(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.publish import load_selection
    from isel.selectdb import admin

    with admin(cfg) as conn:
        return load_selection(cfg, conn, Path(args.run_dir), cfg.work_dir)


def cmd_swap(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.publish import swap
    from isel.selectdb import admin

    with admin(cfg) as conn:
        return swap(cfg, conn, args.db_run_id)


def cmd_rollback(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.publish import rollback
    from isel.selectdb import admin

    with admin(cfg) as conn:
        return rollback(cfg, conn)


def cmd_delta(cfg: Config, args: argparse.Namespace) -> Any:
    from isel import delta
    from isel.delta import DeltaRefused, run_delta
    from isel.io import LockBusy

    if args.status:
        return delta.status(cfg)
    if args.loop:
        delta.run_loop(cfg)
    if args.since and not args.dry_run:
        raise SystemExit("--since needs --dry-run: a publish scans from the live snapshot")
    since = datetime.fromisoformat(args.since) if args.since else None
    if since is not None and since.tzinfo is None:
        raise SystemExit("--since needs a time zone, such as 2026-12-11T02:15:00+00:00")
    try:
        return run_delta(cfg, publish=args.publish, since=since)
    except DeltaRefused as exc:
        raise SystemExit(f"delta refused: {exc}") from exc
    except LockBusy as exc:
        raise SystemExit(f"delta: {exc}; run it again when the refresh step ends, the "
                         "same day's scan resumes") from exc


def cmd_verify_live(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.publish import verify_live

    return verify_live(cfg, cfg.work_dir, args.batch)


def cmd_recrawl_sync(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.recrawl import swap_report, sync
    from isel.selectdb import admin

    if args.dry_run:
        with admin(cfg, read_only=True, ready=True) as conn:
            return swap_report(cfg, conn, args.run)
    if args.run:
        raise SystemExit("--run needs --dry-run: a sync always loads the live run")
    with admin(cfg, ready=True) as conn:
        return sync(cfg, conn)


def cmd_recrawl_plan(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.recrawl import capacity_report, run_planner
    from isel.selectdb import admin

    if args.dry_run:
        with admin(cfg, read_only=True, ready=True) as conn:
            return capacity_report(cfg.recrawl, conn, datetime.now(UTC))
    with admin(cfg, ready=True) as conn:
        return run_planner(cfg, conn, args.once)


def cmd_recrawl_archive(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.recrawl import run_archiver
    from isel.selectdb import admin

    with admin(cfg, ready=True) as conn:
        return run_archiver(cfg, conn, args.once)


def _text_index_client(cfg: Config):
    from isel.textindex import OpenSearch

    t = cfg.text_index
    return OpenSearch(t.url, t.timeout_s, t.retries, t.backoff_s)


def cmd_text_index_build(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.textindex import build

    return build(cfg, _text_index_client(cfg), Path(args.text_root or cfg.recrawl.text_root))


def cmd_text_index_crawlerdb_text(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.crawlerdbtext import run_pull

    return run_pull(cfg, Path(args.text_root or cfg.recrawl.text_root))


def cmd_text_index_eval(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.textindex import evaluate_golden

    return evaluate_golden(cfg, _text_index_client(cfg), args.batch)


def cmd_validate_manifest(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.manifest import validate_run

    meta = validate_run(Path(args.run_dir))
    return {"run_id": meta["run_id"], "rows": meta["rows"], "ok": True}


def cmd_refresh(cfg: Config, args: argparse.Namespace) -> Any:
    if args.status:
        return refresh.status(cfg)
    if args.once:
        return refresh.tick(cfg).as_json()
    refresh.run_loop(cfg)


def cmd_rank(cfg: Config, args: argparse.Namespace) -> Any:
    from isel import rankjob
    from isel.recrawl import run_loop
    from isel.textindex import LIVE_PRIOR

    golden_day = args.golden_day and date.fromisoformat(args.golden_day)
    if golden_day and golden_day.day not in cfg.guard.month_days:
        raise SystemExit(f"{golden_day} is not a guard.month_days day")
    if args.loop and golden_day:
        raise SystemExit("--golden-day runs once; it does not go with --loop")
    if not (args.loop or args.once or args.dry_run or golden_day):
        raise SystemExit("choose --loop, --once, --dry-run or --golden-day")
    # Without the live list as prior, a build records no prior run, so the job would
    # rebuild the shared alias on every attempt and never find it fresh.
    if cfg.text_index.prior_file != LIVE_PRIOR:
        raise SystemExit(f"rank needs text_index.prior_file = {LIVE_PRIOR!r} "
                         "(config/text_index/host2.toml)")

    def once() -> dict[str, Any]:
        with rankjob.real_ports(cfg) as ports:
            if args.dry_run:
                return rankjob.dry_run(cfg, ports, golden_day=golden_day)
            return rankjob.tick(cfg, ports, golden_day=golden_day)

    if args.loop:
        run_loop(once, cfg.rank.poll_s, once=False)
    return once()


def cmd_ltr_train(cfg: Config, args: argparse.Namespace) -> Any:
    from isel import ltrtrain, rankjob
    from isel.io import file_lock

    if not cfg.ltr.bundles:
        raise SystemExit("ltr-train takes its recipe from ltr.bundles[0]; set ltr.bundles")
    golden_day = date.fromisoformat(args.golden_day)
    try:
        # The rank service trains under the same lock.
        with file_lock(rankjob.rank_dir(cfg) / "lock"):
            return ltrtrain.train_next(cfg, golden_day)
    except LockBusy as exc:
        raise SystemExit(f"ltr-train: {exc}; run it again when the rank tick ends") from exc


def cmd_ltr_backfill(cfg: Config, args: argparse.Namespace) -> Any:
    from isel import ltrtrain, rankjob
    from isel.io import file_lock

    if not cfg.ltr.bundles:
        raise SystemExit("ltr-backfill collects by ltr.bundles[0]'s recipe; set ltr.bundles")
    golden_day = date.fromisoformat(args.golden_day)
    try:
        with file_lock(rankjob.rank_dir(cfg) / "lock"), rankjob.real_ports(cfg) as ports:
            return ltrtrain.backfill(cfg, ports, golden_day)
    except ltrtrain.Unusable as exc:
        raise SystemExit(f"ltr-backfill {golden_day}: {exc}") from exc
    except LockBusy as exc:
        raise SystemExit(f"ltr-backfill {golden_day}: {exc}; run it again when the rank "
                         "tick or the refresh step ends") from exc


def cmd_notify_test(cfg: Config, args: argparse.Namespace) -> Any:
    from isel.notify import send

    if not send(cfg, "isel: test message, the alert webhook works"):
        raise SystemExit("the test message was not sent; the log line above says why")


def cmd_check_config(cfg: Config, args: argparse.Namespace) -> Any:
    out: dict[str, Any] = {"config_sha256": cfg.sha256()}
    from isel.features import resolve_set

    out["feature_sets"] = {n: len(resolve_set(cfg, n)) for n in cfg.features.sets}
    return out


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="isel")
    parser.add_argument("--config", action="append", required=True,
                        help="TOML config; repeat to layer overlays")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("check-config")
    sub.add_parser("notify-test", help="send one test message to the alert webhook")
    sub.add_parser("pull-golden")
    sub.add_parser("pull-dims")
    p = sub.add_parser("pull-full", help="export every crawled row in ctid block ranges")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--shards")
    sub.add_parser("derive-sample", help="hash-sample the full export into sample/")
    p = sub.add_parser("derive-positives", help="golden URLs' rows from the full export")
    p.add_argument("--batches")
    sub.add_parser("validate-routing")
    sub.add_parser("build-dataset")
    p = sub.add_parser("backtest")
    p.add_argument("--feature-sets")
    p.add_argument("--baselines")
    p = sub.add_parser("report")
    p.add_argument("--results", required=True)
    p = sub.add_parser("train")
    p.add_argument("--baselines")
    p = sub.add_parser("forward-eval")
    p.add_argument("--model-dir", required=True, action="append",
                   help="repeat to compare models")
    p.add_argument("--batch", type=int, required=True)
    p.add_argument("--baselines")
    p = sub.add_parser("select-sample")
    p.add_argument("--model-dir", required=True)
    p.add_argument("--k", type=int)
    p = sub.add_parser("score-full", help="score the full export with a frozen model")
    p.add_argument("--model-dir", required=True)
    p.add_argument("--k", type=int)
    p = sub.add_parser("select-full", help="write the exact top-K list")
    p.add_argument("--k", type=int)
    p = sub.add_parser("migrate-selectdb",
                       help="bring selectdb to the newest schema revision; set the reader role")
    p.add_argument("--sql", action="store_true", help="print the DDL instead of running it")
    p.add_argument("--stamp-baseline", action="store_true",
                   help="record revision 0001 on a selectdb made before Alembic, then upgrade")
    p = sub.add_parser("publish", help="load a select-full run into a new selectdb table")
    p.add_argument("--run-dir", required=True)
    p = sub.add_parser("swap", help="make a loaded run live")
    p.add_argument("--db-run-id", type=int, required=True)
    sub.add_parser("rollback", help="make the previous list live again")
    p = sub.add_parser("delta", help="add pages fetched since the live snapshot to the list "
                                     "(G-1); docs/DESIGN.md §12")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true",
                      help="scan, score and write the run under work/delta; no database "
                           "but crawlerdb")
    mode.add_argument("--publish", action="store_true",
                      help="also load, swap and recrawl-sync it, within the [delta] times")
    mode.add_argument("--loop", action="store_true",
                      help="run the lane once per golden day on G-1 as delta.mode says "
                           "(the delta service)")
    mode.add_argument("--status", action="store_true",
                      help="print the loop's record of each golden day")
    p.add_argument("--since", metavar="ISO",
                   help="with --dry-run: scan from this time instead of the live snapshot")
    p = sub.add_parser("verify-live", help="indexed rate of a batch under the live list")
    p.add_argument("--batch", type=int, required=True)
    p = sub.add_parser("recrawl-sync", help="load the live run into the recrawl frontier")
    p.add_argument("--dry-run", action="store_true",
                   help="report what a sync would keep, add and drop, per host; write nothing")
    p.add_argument("--run", help="with --dry-run: the run label to compare (default: live)")
    p = sub.add_parser("recrawl-plan", help="send due docs as jobs to the crawler API (loop)")
    p.add_argument("--once", action="store_true", help="run one cycle and exit")
    p.add_argument("--dry-run", action="store_true",
                   help="print the per-host capacity report; send nothing")
    p = sub.add_parser("recrawl-archive", help="apply finished jobs; store page text (loop)")
    p.add_argument("--once", action="store_true", help="run one cycle and exit")
    p = sub.add_parser("text-index-build",
                       help="index the newest text of each doc; swap the alias to it")
    p.add_argument("--text-root", help="text Parquet root (default recrawl.text_root)")
    p = sub.add_parser("text-index-crawlerdb-text",
                       help="read crawlerdb's title and anchor text of the listed docs "
                            "without text, for the next build (rank does it on G-1)")
    p.add_argument("--text-root", help="text Parquet root (default recrawl.text_root)")
    p = sub.add_parser("text-index-eval", help="Recall@k of a golden batch on the alias")
    p.add_argument("--batch", type=int, required=True)
    p = sub.add_parser("validate-manifest")
    p.add_argument("--run-dir", required=True)
    p = sub.add_parser("refresh", help="a new list for every golden day, unattended")
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--loop", action="store_true", help="tick until stopped (the service)")
    mode.add_argument("--once", action="store_true", help="run one tick and print it")
    mode.add_argument("--status", action="store_true",
                      help="print the cycle, its outcome, the evidence and the next step; "
                           "change nothing")
    p = sub.add_parser("rank", help="the index built on G-1, the rank rate of G written on G")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--loop", action="store_true", help="tick until stopped (the service)")
    mode.add_argument("--once", action="store_true", help="run one tick and print it")
    mode.add_argument("--dry-run", action="store_true",
                      help="print what a tick would decide and, if G has a pinned "
                           "index, its counts; build nothing, write nothing")
    p.add_argument("--golden-day", metavar="YYYY-MM-DD",
                   help="this golden day at any time and whoever activated the live run; "
                        "builds if G has no index of the live list. A done, refused or "
                        "failed record stays: delete work/rank/<G>.json to run it again")
    p = sub.add_parser("ltr-train",
                       help="train, gate and maybe adopt G's re-ranking bundle now, as the "
                            "rank service does before G (ltr.auto); writes work/ltr/auto/<G>.json")
    p.add_argument("--golden-day", metavar="YYYY-MM-DD", required=True)
    p = sub.add_parser("ltr-backfill",
                       help="save a done G's candidates on the index it was measured on, "
                            "for ltr-train, if they cannot hold G's answers")
    p.add_argument("--golden-day", metavar="YYYY-MM-DD", required=True)
    return parser


@dataclass(frozen=True)
class Command:
    run: Callable[[Config, argparse.Namespace], Any]
    # True when the command reads or writes what `refresh` rebuilds (export, sample,
    # positives, models, scores, selection runs, selectdb) or uses work_dir/duckdb_tmp.
    # It then holds the work lock shared: it runs beside other commands, never beside a
    # refresh step. No default, so every new command must decide.
    work: bool


COMMANDS: dict[str, Command] = {
    "check-config": Command(cmd_check_config, work=False),
    "notify-test": Command(cmd_notify_test, work=False),
    "pull-golden": Command(cmd_pull_golden, work=True),
    "pull-dims": Command(cmd_pull_dims, work=True),
    "pull-full": Command(cmd_pull_full, work=True),
    "derive-sample": Command(cmd_derive_sample, work=True),
    "derive-positives": Command(cmd_derive_positives, work=True),
    "validate-routing": Command(cmd_validate_routing, work=True),
    "build-dataset": Command(cmd_build_dataset, work=True),
    "backtest": Command(cmd_backtest, work=True),
    "report": Command(cmd_report, work=False),
    "train": Command(cmd_train, work=True),
    "forward-eval": Command(cmd_forward_eval, work=True),
    "select-sample": Command(cmd_select_sample, work=True),
    "score-full": Command(cmd_score_full, work=True),
    "select-full": Command(cmd_select_full, work=True),
    "migrate-selectdb": Command(cmd_migrate_selectdb, work=True),
    "publish": Command(cmd_publish, work=True),
    "swap": Command(cmd_swap, work=True),
    "rollback": Command(cmd_rollback, work=True),
    # Takes the lock itself, shared, only after its crawlerdb scan.
    "delta": Command(cmd_delta, work=False),
    "verify-live": Command(cmd_verify_live, work=False),
    "recrawl-sync": Command(cmd_recrawl_sync, work=True),
    # The loops run as services; holding the lock would stop refresh for good.
    "recrawl-plan": Command(cmd_recrawl_plan, work=False),
    "recrawl-archive": Command(cmd_recrawl_archive, work=False),
    "text-index-build": Command(cmd_text_index_build, work=False),
    # `run_pull` takes the lock itself, only while it reads dims/split_hosts.parquet.
    "text-index-crawlerdb-text": Command(cmd_text_index_crawlerdb_text, work=False),
    "text-index-eval": Command(cmd_text_index_eval, work=False),
    "validate-manifest": Command(cmd_validate_manifest, work=False),
    # Takes the lock itself, exclusively, for each tick that runs a step.
    "refresh": Command(cmd_refresh, work=False),
    # A loop service like the recrawl loops; its build reads only the live run.
    "rank": Command(cmd_rank, work=False),
    # Like rank: golden.parquet is replaced whole; the export's reader locks it itself.
    "ltr-train": Command(cmd_ltr_train, work=False),
    "ltr-backfill": Command(cmd_ltr_backfill, work=False),
}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging()
    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    command = COMMANDS[args.command]
    with ExitStack() as stack:
        if command.work:
            # Only this acquisition means exit 3: a LockBusy raised inside a command
            # (text-index-build's own lock) surfaces as itself.
            try:
                stack.enter_context(refresh.work_lock(cfg, exclusive=False))
            except LockBusy:
                print(WORK_BUSY, file=sys.stderr)
                return 3
        result = command.run(cfg, args)
    if result is not None:
        _print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
