from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest
from conftest import BASE, ROOT, replace, small_cfg
from synth import SNAPSHOT, crawl_rows, make_world, write_work_dir

from isel import delta
from isel.backtest import train_frozen
from isel.config import load_config
from isel.delta import Live, derive_run, golden_day_after, refusals, run_delta, score_delta
from isel.features import open_store
from isel.io import atomic_write_json, read_json, write_parquet_atomic
from isel.manifest import validate_run
from isel.pull import FULL_SCHEMA
from isel.score import score_full, select_full
from isel.urlnorm import md5_number_lower

K = 1000
FETCHED = SNAPSHOT + timedelta(days=2)


@pytest.fixture(scope="module")
def world():
    return make_world()


@pytest.fixture(scope="module")
def live_work(tmp_path_factory, world):
    """A cycle's work dir with its live run: a half sample, a model, the exact top K."""
    work = tmp_path_factory.mktemp("cycle")
    write_work_dir(world, work, sample_percent=50.0)
    cfg = replace(small_cfg(work), "full", sample_percent=50.0)
    model_dir = train_frozen(cfg, work, [])
    score_full(cfg, work, model_dir, K)
    meta = select_full(cfg, work, K)
    return work, meta["run_id"]


def _live(work, label, **over):
    run_dir = work / "full" / "selection" / f"run={label}"
    return dataclasses.replace(Live(1, label, SNAPSHOT, run_dir, validate_run(run_dir)), **over)


def _fresh_rows(world, work, label):
    """Delta rows: new pages on the best domains, a refetch of a listed page, weak pages."""
    listed = pq.read_table(work / "full" / "selection" / f"run={label}" / "manifest")
    best = listed.sort_by([("score", "descending")]).column("url").to_pylist()
    by_url = {r["url"]: r for r in crawl_rows(world)}
    rows = []
    for i, url in enumerate(best[:60]):
        page = by_url[url]
        rows.append({**page, "url": f"{url.rstrip('/')}/fresh{i}", "last_fetch_ok": FETCHED})
    rows.append({**by_url[best[-1]], "last_fetch_ok": FETCHED})          # a refetch
    weak = sorted(crawl_rows(world), key=lambda r: r["inlink_count_external"])[:40]
    rows += [{**r, "url": f"{r['url'].rstrip('/')}/weak", "last_fetch_ok": FETCHED,
              "title_len": None} for r in weak]
    return rows


def _write_scan(out, rows, since=SNAPSHOT):
    table = pa.Table.from_pylist(rows, schema=FULL_SCHEMA)
    shards = sorted(set(table.column("shard").to_pylist()))
    for shard in shards:
        part = table.filter(pc.equal(table.column("shard"), shard))
        write_parquet_atomic(part, out / "export" / f"shard={shard:03d}"
                             / "part-0000000000-0000065536.parquet")
    atomic_write_json(out / "export" / "_meta.json", {
        "started_at": FETCHED.isoformat(), "finished_at": FETCHED.isoformat(),
        "since": since.isoformat(), "shards_done": shards})


def _expected_top(listed, scored):
    best = {}
    for table in (listed, scored):
        for url, score in zip(table.column("url").to_pylist(), table.column("score").to_pylist(),
                              strict=True):
            best[url] = max(score, best.get(url, float("-inf")))
    order = sorted(best, key=lambda u: (-best[u], md5_number_lower(u), u))
    return order[:K]


def test_the_delta_lane_keeps_the_exact_top_k_of_the_live_list_and_the_fresh_pages(
        tmp_path, live_work, world):
    work, label = live_work
    cfg = replace(small_cfg(work), "full", sample_percent=50.0)
    live = _live(work, label)
    out = tmp_path / "delta"
    _write_scan(out, _fresh_rows(world, work, label))
    report = score_delta(cfg, work, live.meta, out)
    assert report["scored"] == 101 and 0 < report["kept"] < 101
    scored = pq.read_table(out / "scored")
    assert min(scored.column("score").to_pylist()) >= live.meta["boundary_score"]
    # A fresh page scores with the live model at age 0: the same as `delta` mode frames it.
    store = open_store(cfg, work, next_batch=True)
    store.load_chunk(next((out / "export").glob("shard=*/part-*.parquet")))
    frame = store.frame(store.batches[-1].batch_id, "delta")
    assert set(frame.column("fetch_age_days").to_pylist()) == {0.0}

    meta = derive_run(cfg, work, live, out, tmp_path / "selection", "d1")
    listed = pq.read_table(live.run_dir / "manifest")
    derived = pq.read_table(tmp_path / "selection" / "run=d1" / "manifest").sort_by("rank")
    assert meta["rows"] == derived.num_rows == K
    assert derived.column("url").to_pylist() == _expected_top(listed, scored)
    added = set(derived.column("url").to_pylist()) - set(listed.column("url").to_pylist())
    assert meta["admitted"] == meta["pushed_out"] == len(added) > 0
    assert all("/fresh" in u for u in added)
    assert meta["derived_from"] == label and meta["delta_since"] == SNAPSHOT.isoformat()
    assert meta["delta_rows"] == report["kept"]
    for key in ("scope", "k", "model_dir", "snapshot_at", "target_batch", "model_meta"):
        assert meta[key] == live.meta[key]
    assert meta["parent_run_id"] == label
    removed = pq.read_table(tmp_path / "selection" / "run=d1" / "deltas" / "removed.parquet")
    assert removed.num_rows == meta["pushed_out"]
    # Fresh rows route like exported rows: their domain_id comes from their shard's export.
    fresh = derived.filter(pc.is_in(derived.column("url"), pa.array(sorted(added))))
    assert None not in fresh.column("domain_id").to_pylist()


def test_score_delta_resumes_and_refuses_scores_of_another_scan(tmp_path, live_work, world):
    work, label = live_work
    cfg = replace(small_cfg(work), "full", sample_percent=50.0)
    live = _live(work, label)
    out = tmp_path / "delta"
    _write_scan(out, _fresh_rows(world, work, label))
    first = score_delta(cfg, work, live.meta, out)
    assert score_delta(cfg, work, live.meta, out) == first
    _write_scan(out, _fresh_rows(world, work, label), since=SNAPSHOT - timedelta(days=1))
    with pytest.raises(delta.DeltaRefused, match="another run or scan"):
        score_delta(cfg, work, live.meta, out)


@pytest.mark.parametrize("over, match", [
    ({"snapshot_at": (SNAPSHOT - timedelta(days=14)).isoformat()}, "not the live run's"),
    ({"target_batch": 99}, "the live run scored batch 99"),
])
def test_score_delta_refuses_a_work_dir_of_another_cycle(tmp_path, live_work, world, over,
                                                         match):
    work, label = live_work
    cfg = replace(small_cfg(work), "full", sample_percent=50.0)
    out = tmp_path / "delta"
    _write_scan(out, _fresh_rows(world, work, label))
    with pytest.raises(delta.DeltaRefused, match=match):
        score_delta(cfg, work, {**_live(work, label).meta, **over}, out)


def test_score_delta_refuses_a_scan_without_a_finished_shard(tmp_path, live_work):
    work, label = live_work
    atomic_write_json(tmp_path / "export" / "_meta.json", {"started_at": "x", "shards_done": []})
    with pytest.raises(delta.DeltaRefused, match="finished no shard"):
        score_delta(small_cfg(work), work, _live(work, label).meta, tmp_path)


def test_a_dry_run_scans_from_the_live_snapshot_and_writes_under_the_delta_dir(
        live_work, world, monkeypatch):
    work, label = live_work
    cfg = replace(small_cfg(work), "full", sample_percent=50.0)
    live = _live(work, label)
    scans = []

    def pull_delta(cfg, since, out, now):
        scans.append(since)
        _write_scan(out, _fresh_rows(world, work, label), since)
        return {"shards_missing": 0}

    monkeypatch.setattr(delta, "read_live", lambda cfg: live)
    monkeypatch.setattr(delta, "pull_delta", pull_delta)
    clock = lambda: datetime(2026, 5, 21, 10, tzinfo=UTC)   # noqa: E731
    report = run_delta(cfg, publish=False, clock=clock)
    assert scans == [SNAPSHOT]
    scan = delta.delta_dir(cfg, label) / "scan=2026-05-21"
    run_dir = scan / "selection" / f"run={report['run_id']}"
    assert report["run_dir"] == str(run_dir)
    assert read_json(run_dir / "_MANIFEST.json")["rows"] == K
    assert not (work / "full" / "selection" / f"run={report['run_id']}").exists()
    # The base config publishes nothing: delta.mode is off and 05-21 is not G-1.
    with pytest.raises(delta.DeltaRefused, match=r"delta\.mode is 'off'"):
        run_delta(cfg, publish=True, clock=clock)
    assert len(scans) == 1
    # Another scan since a different time cannot resume today's.
    with pytest.raises(delta.DeltaRefused, match="holds a scan since"):
        run_delta(cfg, publish=False, since=SNAPSHOT + timedelta(hours=1), clock=clock)
    # A run on a later day scans again: an older scan misses the pages fetched since.
    run_delta(cfg, publish=False, clock=lambda: datetime(2026, 5, 22, 10, tzinfo=UTC))
    assert len(scans) == 2
    assert (delta.delta_dir(cfg, label) / "scan=2026-05-22" / "export").is_dir()


# ---------------------------------------------------------------- refusals

CUTOFF = datetime(2026, 12, 13, 3, tzinfo=UTC)       # the Dec 15 cycle starts 12-13 02:15


@pytest.fixture
def dec_cfg():
    # December's golden days on the base schedule; the lane publishes.
    cfg = replace(load_config([BASE]), "guard", month_days=[1, 8, 15])
    cfg = replace(cfg, "schedule", swap_freeze_days=[1, 8, 15])
    return replace(cfg, "delta", mode="publish")


def _december_live(**over):
    meta = {"scope": "full", **over.pop("meta", {})}
    return Live(7, "r7", over.pop("cutoff_at", CUTOFF), ROOT, meta)


def _at(day, hh, mm=0):
    return datetime(2026, 12, day, hh, mm, tzinfo=UTC)


def test_the_lane_publishes_on_g_minus_one_between_scan_start_and_publish_by(dec_cfg):
    assert golden_day_after(_at(14, 10).date(), dec_cfg).day == 15
    assert refusals(dec_cfg, _at(14, 9, 10), _december_live(), publish=True) == []
    assert refusals(dec_cfg, _at(14, 14, 29), _december_live(), publish=True,
                    admitted=8_000_000, unswapped=0) == []


@pytest.mark.parametrize("now, cfg_over, live_over, kw, match", [
    (_at(14, 9, 9), {}, {}, {}, "starts no scan before 2026-12-14T09:10"),
    (_at(14, 14, 30), {}, {}, {}, "publishes nothing from 2026-12-14T14:30"),
    (_at(13, 10), {}, {}, {}, "publishes on 2026-12-14 for golden day 2026-12-15"),
    (_at(14, 10), {"mode": "dry_run"}, {}, {}, "delta.mode is 'dry_run'"),
    (_at(14, 10), {}, {"cutoff_at": datetime(2026, 11, 27, 3, tzinfo=UTC)}, {},
     "is not this cycle's"),
    (_at(14, 10), {}, {"cutoff_at": None}, {}, "is not this cycle's"),
    (_at(14, 10), {}, {"meta": {"derived_from": "r6"}}, {}, "a delta run already"),
    (_at(14, 10), {}, {"meta": {"scope": "sample"}}, {}, "not a select-full run"),
    (_at(14, 10), {}, {}, {"admitted": 8_000_001}, "more than delta.max_admit"),
    (_at(14, 10), {}, {}, {"unswapped": 1}, "never swapped in"),
])
def test_the_lane_refuses(dec_cfg, now, cfg_over, live_over, kw, match):
    cfg = replace(dec_cfg, "delta", **cfg_over) if cfg_over else dec_cfg
    reasons = refusals(cfg, now, _december_live(**live_over), publish=True, **kw)
    assert any(match in r for r in reasons), reasons


def test_the_lane_refuses_inside_the_guard_month_window(dec_cfg):
    cfg = replace(dec_cfg, "guard", month_days=[1, 8, 14, 15])
    reasons = refusals(cfg, _at(14, 10), _december_live(), publish=True)
    assert any("month window" in r for r in reasons)


def test_a_dry_run_needs_only_a_select_full_live_run_of_this_cycle(dec_cfg):
    # Dec 7: the Dec 8 cycle owns it, and its list went live on Dec 6.
    dec8 = _december_live(cutoff_at=datetime(2026, 12, 6, 3, tzinfo=UTC))
    assert refusals(dec_cfg, _at(7, 9, 10), dec8, publish=False) == []
    assert refusals(replace(dec_cfg, "delta", mode="off"), _at(14, 2), _december_live(),
                    publish=False) == []
    assert refusals(dec_cfg, _at(14, 10), dec8, publish=False) != []
    # A Dec 8 cycle that has not swapped by Dec 7 leaves the Dec 1 list: no dry run.
    dec1 = _december_live(cutoff_at=datetime(2026, 11, 29, 3, tzinfo=UTC))
    assert refusals(dec_cfg, _at(7, 9, 10), dec1, publish=False) != []


def test_the_cli_refuses_since_without_dry_run(tmp_path, capsys):
    from isel.cli import main

    with pytest.raises(SystemExit, match="--since needs --dry-run"):
        main(["--config", str(BASE), "delta", "--publish", "--since", "2026-12-11T00:00:00Z"])
    with pytest.raises(SystemExit, match="needs a time zone"):
        main(["--config", str(BASE), "delta", "--dry-run", "--since", "2026-12-11T00:00:00"])


def test_the_cli_reports_a_busy_work_lock_and_that_a_rerun_resumes(monkeypatch):
    from isel.cli import main
    from isel.io import LockBusy

    def busy(cfg, **kw):
        raise LockBusy("another process holds /work/refresh/lock")

    monkeypatch.setattr(delta, "run_delta", busy)
    with pytest.raises(SystemExit, match="same day's scan resumes"):
        main(["--config", str(BASE), "delta", "--dry-run"])


# ---------------------------------------------------------------- the loop


class Lane:
    """A fake `run_delta` and live run for the loop; `fail` raises once per item."""

    def __init__(self, monkeypatch, live=None, fail=()):
        self.calls, self.fail = [], list(fail)
        monkeypatch.setattr(delta, "read_live", lambda cfg: live or _december_live())

    def __call__(self, cfg, *, publish, clock):
        self.calls.append((clock(), publish))
        if self.fail:
            raise self.fail.pop(0)
        report = {"run_id": f"d{len(self.calls)}", "admitted": 5}
        return {**report, "publish": {"swap": {"swapped": True}}} if publish else report


@pytest.fixture
def loop_cfg(dec_cfg, tmp_path):
    return replace(dec_cfg, "run", work_dir=str(tmp_path))


def test_loop_publishes_once_on_g_minus_1(loop_cfg, monkeypatch, alerts):
    lane = Lane(monkeypatch)
    ticks = [delta.tick(loop_cfg, lambda at=at: at, run=lane)
             for at in (_at(13, 23), _at(14, 9), _at(14, 9, 10), _at(14, 9, 20), _at(14, 14, 31))]
    assert [t["decision"] for t in ticks] == ["idle", "idle", "published", "idle", "idle"]
    assert ticks[1]["why"] == "works from 2026-12-14T09:10:00+00:00"
    assert {t["golden_day"] for t in ticks} == {"2026-12-15"}
    assert lane.calls == [(_at(14, 9, 10), True)]
    record = delta.read_state(loop_cfg, _at(15, 0).date())
    assert (record["status"], record["run_id"], record["live_run"]) == ("done", "d1", "r7")
    assert delta.status(loop_cfg) == [record]
    assert alerts == []


def test_loop_in_dry_run_mode_writes_no_database(loop_cfg, monkeypatch):
    lane = Lane(monkeypatch)
    cfg = replace(loop_cfg, "delta", mode="dry_run")
    assert delta.tick(cfg, lambda: _at(14, 10), run=lane)["decision"] == "dry_run"
    assert lane.calls == [(_at(14, 10), False)]


def test_loop_idles_while_off(loop_cfg, monkeypatch):
    lane = Lane(monkeypatch)
    cfg = replace(loop_cfg, "delta", mode="off")
    assert delta.tick(cfg, lambda: _at(14, 10), run=lane)["why"] == "delta.mode is off"
    assert lane.calls == [] and delta.status(cfg) == []


def test_loop_defers_an_outage_and_resumes_at_the_next_tick(loop_cfg, monkeypatch):
    from isel.io import LockBusy

    lane = Lane(monkeypatch, fail=[LockBusy("another process holds the work lock")])
    first = delta.tick(loop_cfg, lambda: _at(14, 12), run=lane)
    assert (first["decision"], first["status"]) == ("deferred", "pending")
    assert delta.read_state(loop_cfg, _at(15, 0).date())["attempts"] == 0
    assert delta.tick(loop_cfg, lambda: _at(14, 12, 5), run=lane)["decision"] == "published"


def test_loop_records_a_refusal_and_does_not_try_again(loop_cfg, monkeypatch, alerts):
    lane = Lane(monkeypatch, fail=[delta.DeltaRefused("4 pages more than delta.max_admit")])
    assert delta.tick(loop_cfg, lambda: _at(14, 10), run=lane)["status"] == "refused"
    assert delta.tick(loop_cfg, lambda: _at(14, 10, 5), run=lane)["decision"] == "idle"
    assert len(lane.calls) == 1
    assert alerts == ["isel delta: golden day 2026-12-15 ended refused (live: r7)"]


def test_loop_fails_after_max_attempts(loop_cfg, monkeypatch, alerts):
    lane = Lane(monkeypatch, fail=[RuntimeError("boom"), RuntimeError("boom")])
    assert delta.tick(loop_cfg, lambda: _at(14, 10), run=lane)["status"] == "pending"
    assert alerts == []
    assert delta.tick(loop_cfg, lambda: _at(14, 10, 5), run=lane)["status"] == "failed"
    assert delta.tick(loop_cfg, lambda: _at(14, 10, 10), run=lane)["decision"] == "idle"
    assert len(lane.calls) == 2
    assert alerts == ["isel delta: golden day 2026-12-15 ended failed (live: r7)"]


def test_loop_fails_a_record_still_pending_at_publish_by(loop_cfg, monkeypatch, alerts):
    from isel.io import LockBusy

    lane = Lane(monkeypatch, fail=[LockBusy("busy")])
    delta.tick(loop_cfg, lambda: _at(14, 14), run=lane)
    late = delta.tick(loop_cfg, lambda: _at(14, 14, 30), run=lane)
    assert late["decision"] == "failed" and "not done by delta.publish_by" in late["why"]
    assert len(lane.calls) == 1
    assert alerts == ["isel delta: golden day 2026-12-15 ended failed (live: r7)"]


def test_loop_takes_a_live_delta_run_as_done(loop_cfg, monkeypatch):
    lane = Lane(monkeypatch, live=_december_live(meta={"derived_from": "r6"}))
    assert delta.tick(loop_cfg, lambda: _at(14, 10), run=lane)["status"] == "done"
    assert lane.calls == []


def test_run_loop_prints_a_tick_and_survives_an_error(loop_cfg, monkeypatch, capsys):
    results = iter([RuntimeError("selectdb down"), {"decision": "idle"}])

    def tick(cfg, clock):
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    sleeps = []

    def sleep(s):
        sleeps.append(s)
        if len(sleeps) == 2:
            raise SystemExit(0)

    monkeypatch.setattr(delta, "tick", tick)
    monkeypatch.setattr(delta.signal, "signal", lambda *a: None)
    with pytest.raises(SystemExit):
        delta.run_loop(loop_cfg, sleep=sleep)
    assert sleeps == [300.0, 300.0]
    assert capsys.readouterr().out.strip() == '{"decision": "idle"}'
