from __future__ import annotations

import dataclasses
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import numpy as np
import pytest
from conftest import replace, small_cfg
from test_ltr import RECIPE, _model

from isel import ltr, ltrtrain, rankjob
from isel.golden import golden_path, golden_table, read_golden
from isel.io import atomic_write_json, read_json, write_parquet_atomic
from isel.rankjob import Batch, GoldenRow, IndexBuild, RankRecord, Snapshot, Status
from isel.urlnorm import canonicalize, md5_number_lower

# Golden days and their batches; the next G is 12-16.
DAYS = {date(2026, 11, 1): 20, date(2026, 11, 16): 21, date(2026, 12, 1): 22}
NEXT = date(2026, 12, 16)
KEYWORDS, PAGES = 60, 20


def _created(day):
    return datetime(day.year, day.month, day.day, 0, 5, tzinfo=UTC)


def _index(day):
    return f"isel-text-{day:%Y%m%d}"


def _doc(url):
    return str(md5_number_lower(canonicalize(url)))


@pytest.fixture
def cfg(tmp_path):
    cfg = small_cfg(tmp_path)
    base = ltr.save_bundle(cfg.work_dir / ltr.LTR_DIR, "20261101", RECIPE, ltr.FEATURES,
                           np.outer([-500.0, 500.0], np.ones(len(ltr.FEATURES))),
                           [_model(ltr.FEATURES, "bb")], ltr.history_rows(_history(), 22), {})
    auto = dataclasses.replace(
        cfg.ltr.auto, enabled=True, seeds=2, trees=40, bootstrap=300,
        params={**cfg.ltr.auto.params, "min_data_in_leaf": 5, "num_leaves": 7})
    return replace(cfg, "ltr", mode="on", bundles=[base], num_threads=1, auto=auto)


def _history():
    """Golden rows of batches 18 to 22: each keyword's answers sit on hosts h0 to h2."""
    created = {18: datetime(2026, 10, 1, tzinfo=UTC), 19: datetime(2026, 10, 16, tzinfo=UTC),
               **{b: _created(d) for d, b in DAYS.items()}}
    return golden_table([(b, at, b * 100 + q, f"past {b} {q}", 1, ["head"], r,
                          f"https://h{r}.com/{b}/{q}")
                         for b, at in created.items() for q in range(5) for r in range(3)])


def _batch(cfg, day, *, signal=True, **meta):
    """A done G: its snapshot, and the rows the job saved when it ranked G.

    Each keyword has one golden page. With `signal` its body matches best; the title,
    which the formula's top k follows, matches it a little less often.
    """
    rng = np.random.default_rng(DAYS[day])
    batch, index, created = DAYS[day], _index(day), _created(day)
    golden, tokens, cands, formula = [], {}, {}, {}
    for q in range(KEYWORDS):
        kw = f"keyword {batch} {q}"
        urls = [f"https://site{n}.com/{batch}/{q}" for n in range(PAGES)]
        gold = int(rng.integers(PAGES))
        body = rng.uniform(0, 6, PAGES)
        title = rng.uniform(0, 6, PAGES)
        if signal:
            body[gold] = 9.0
            title[gold] = rng.uniform(1.5, 6.5)
        found = [ltr.Candidate(_doc(u), u, f"page {n}", "en", 10.0,
                               (title[n], 0.0, body[n], 0.0, 0.0), n)
                 for n, u in enumerate(urls)]
        tokens[kw], cands[kw] = kw.split(), sorted(found, key=lambda c: c.id)
        order = sorted(found, key=lambda c: (-c.bm25[0], int(c.id)))
        formula[kw] = [c.id for c in order[:10]]
        golden.append(GoldenRow(batch * 1000 + q, batch * 100 + q, kw, ("head",), urls[gold],
                                True, 5))
    snapshot = Snapshot(batch, tuple(golden), {}, day, day + timedelta(days=14))
    atomic_write_json(rankjob.snapshot_path(cfg, day),
                      {"index": index, "snapshot": snapshot.to_json()})
    atomic_write_json(rankjob.record_path(cfg, day),
                      RankRecord(day, Status.DONE, batch_id=batch, index=index).to_json())
    rows = ltr.Rows(RECIPE, index, tokens, cands, None, {
        "golden_day": day.isoformat(), "batch_id": batch, "batch_created_at": created.isoformat(),
        "index_started_at": (created - timedelta(hours=7)).isoformat(),
        "list_snapshot_at": (created - timedelta(days=2)).isoformat(),
        "export_started_at": None, "formula": formula, **meta})
    ltr.save_rows(rankjob.ltr_rows_path(cfg, day), rows)


def _world(cfg, **only):
    write_parquet_atomic(_history(), golden_path(cfg.work_dir))
    for day in DAYS:
        _batch(cfg, day, **only.get(day.isoformat(), {}))


def test_a_model_that_beats_the_formula_is_adopted_for_the_next_g(cfg):
    _world(cfg)
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["adopted"] and decision["why"] is None
    assert decision == read_json(rankjob.ltr_decision_path(cfg, NEXT))
    assert [b["used"] for b in decision["batches"]] == [True] * 3
    # Each batch's history ends before it: batch 20's holds 18 and 19 only.
    assert [b["history_batch"] for b in decision["batches"]] == [19, 20, 21]
    assert [(f["train"], f["test"]) for f in decision["folds"]] == [
        (["2026-11-01"], "2026-11-16"), (["2026-11-01", "2026-11-16"], "2026-12-01")]
    newest = decision["folds"][-1]
    assert newest["interval"][0] > 0 and newest["model"]["head"] > newest["formula"]["head"]
    assert decision["placebo"]["interval"][0] <= 0
    bundle = ltr.load_bundle(cfg.work_dir / ltr.LTR_DIR, decision["bundle"])
    assert decision["bundle"].startswith("20261216-") and decision["trained_on"] == [20, 21, 22]
    assert bundle.recipe == dataclasses.replace(RECIPE, history_batch=22)
    assert bundle.features == ltrtrain.FEATURE_SETS["hist"] and len(bundle.boosters) == 2
    # The rank job may use it for the next G, never for a G it was trained on.
    assert rankjob.auto_bundle(cfg, NEXT, Batch(23, _created(NEXT)))[0] == decision["bundle"]
    assert rankjob.auto_bundle(cfg, NEXT, Batch(22, _created(NEXT)))[0] is None


def test_one_usable_batch_adopts_nothing(cfg):
    _world(cfg)
    decision = ltrtrain.train_next(cfg, date(2026, 11, 16))
    assert not decision["adopted"] and decision["bundle"] is None
    assert decision["why"] == "1 usable batches; ltr.auto.min_batches is 2"
    assert [b["golden_day"] for b in decision["batches"]] == ["2026-11-01"]


def test_labels_without_a_signal_adopt_nothing(cfg):
    _world(cfg, **{d.isoformat(): {"signal": False} for d in DAYS})
    decision = ltrtrain.train_next(cfg, NEXT)
    assert not decision["adopted"] and "lower end is not above 0" in decision["why"]
    assert not list((cfg.work_dir / ltr.LTR_DIR).glob("20261216-*"))


LATE = (_created(date(2026, 11, 16)) + timedelta(minutes=1)).isoformat()


@pytest.mark.parametrize(("meta", "why"), [
    ({"index_started_at": LATE}, "the index build"),
    ({"list_snapshot_at": LATE}, "the cut of the index's list"),
    ({"list_snapshot_at": None}, "the cut of the index's list (None)"),
    ({"batch_id": 25}, "collected for batch 25"),
    ({"batch_created_at": None}, "creation time is unknown")])
def test_rows_that_could_hold_their_batch_s_answers_are_left_out(cfg, meta, why):
    _world(cfg)
    path = rankjob.ltr_rows_path(cfg, date(2026, 11, 16))
    rows = ltr.read_rows(path)
    ltr.save_rows(path, dataclasses.replace(rows, meta={**rows.meta, **meta}))
    decision = ltrtrain.train_next(cfg, NEXT)
    left = decision["batches"][1]
    assert (left["golden_day"], left["used"]) == ("2026-11-16", False) and why in left["why"]
    assert [b["used"] for b in decision["batches"]] == [True, False, True]
    assert [(f["train"], f["test"]) for f in decision["folds"]] == [(["2026-11-01"], "2026-12-01")]


def test_rows_of_another_index_or_inlinks_of_a_later_export_are_left_out(cfg):
    _world(cfg)
    day = date(2026, 11, 16)
    rows = ltr.read_rows(rankjob.ltr_rows_path(cfg, day))
    links = {c.url: (1, 1) for found in rows.cands.values() for c in found}
    ltr.save_rows(rankjob.ltr_rows_path(cfg, day), dataclasses.replace(
        rows, index="isel-text-other", links=links,
        meta={**rows.meta, "export_started_at": LATE}))
    why = ltrtrain.train_next(cfg, NEXT)["batches"][1]["why"]
    assert "collected on isel-text-other" in why and "inlinks' export" in why


FOLD = {"test": "2026-12-01", "gain": 0.03, "interval": [0.01, 0.05]}
PLACEBO = {**FOLD, "interval": [-0.2, 0.1]}
NO_BASE = {"bundle": None, "test": "2026-12-01", "skipped": {}}
BASE = {"bundle": "20261130-0123456789ab", "test": "2026-12-01", "gain": 0.0}


@pytest.mark.parametrize(("folds", "placebo", "baseline", "min_gain", "why"), [
    ([FOLD], PLACEBO, NO_BASE, 0.0, None),
    ([FOLD, {**FOLD, "interval": [0.0, 0.05]}], FOLD, NO_BASE, 0.0,
     "its lower end is not above 0"),
    ([{**FOLD, "gain": -0.09}, FOLD], PLACEBO, NO_BASE, 0.0, "mean gain"),
    ([FOLD], FOLD, NO_BASE, 0.0, "a model of shuffled labels beats the formula"),
    ([FOLD], PLACEBO, BASE, 0.0, None),
    ([FOLD], PLACEBO, {**BASE, "gain": -0.002}, 0.0,
     "gains -0.002 over 20261130-0123456789ab, which G would use without it"),
    ([FOLD], PLACEBO, {**BASE, "gain": -0.002}, -0.01, None)])
def test_the_gate(folds, placebo, baseline, min_gain, why):
    out = ltrtrain.gate(folds, placebo, baseline, min_gain)
    assert out is None if why is None else why in out


def _bundle(cfg, best, notes, features=ltrtrain.FEATURE_SETS["hist"], recipe=RECIPE):
    return ltr.save_bundle(cfg.work_dir / ltr.LTR_DIR, "20261130", recipe, features,
                           np.outer([-500.0, 500.0], np.ones(len(features))),
                           [_model(features, best)], ltr.history_rows(_history(), 21), notes)


def test_the_model_is_compared_with_the_bundle_g_would_use_without_it(cfg):
    _world(cfg)
    first = cfg.ltr.bundles[0]                  # its notes name no batches
    learned = _bundle(cfg, "bb", {"trained_on": [21, 22]})
    late = _bundle(cfg, "bb", {"trained_on": [20, 21]},
                   recipe=dataclasses.replace(RECIPE, history_batch=22))
    links = _bundle(cfg, "bb", {"trained_on": [20, 21]}, ltrtrain.FEATURE_SETS["links"])
    weak = _bundle(cfg, "is_root", {"trained_on": [20, 21]})   # one score for all pages
    cfg = replace(cfg, "ltr", bundles=[first, learned, late, links, weak])
    decision = ltrtrain.train_next(cfg, NEXT)
    base = decision["baseline"]
    assert decision["adopted"] and (base["bundle"], base["test"]) == (weak, "2026-12-01")
    assert base["gain"] > 0 and base["interval"][0] > 0
    assert base["rates"]["head"] < decision["folds"][-1]["model"]["head"]
    assert list(base["skipped"]) == [first, learned, late, links]
    assert "do not name the batches" in base["skipped"][first]
    assert "learned from batch 22" in base["skipped"][learned]
    assert "learned from batch 22" in base["skipped"][late]
    assert "have no inlinks" in base["skipped"][links]


def test_a_model_no_better_than_the_bundle_g_would_use_is_not_adopted(cfg):
    _world(cfg)
    best = _bundle(cfg, "bb", {"trained_on": [20, 21]})     # the golden page's own feature
    auto = dataclasses.replace(cfg.ltr.auto, min_gain_over_bundle=0.01)
    cfg = replace(cfg, "ltr", bundles=[cfg.ltr.bundles[0], best], auto=auto)
    decision = ltrtrain.train_next(cfg, NEXT)
    assert not decision["adopted"] and decision["bundle"] is None
    assert decision["baseline"]["bundle"] == best and decision["baseline"]["gain"] <= 0
    assert f"over {best}, which G would use without it" in decision["why"]
    assert not list((cfg.work_dir / ltr.LTR_DIR).glob("20261216-*"))


def test_without_a_bundle_to_compare_the_gate_skips_the_comparison(cfg):
    _world(cfg)
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["adopted"] and decision["baseline"]["bundle"] is None


def test_newest_rows_gone_before_the_comparison_adopt_nothing(cfg, monkeypatch):
    _world(cfg)
    newest, real = max(DAYS), ltrtrain.labeled

    def labeled(cfg, day, *args):
        out = real(cfg, day, *args)
        if day == newest:      # the comparison reads them again; the batches keep none
            rankjob.ltr_rows_path(cfg, day).unlink()
        return out

    monkeypatch.setattr(ltrtrain, "labeled", labeled)
    decision = ltrtrain.train_next(cfg, NEXT)
    assert not decision["adopted"] and decision["why"] == "the training failed: FileNotFoundError"
    assert not list((cfg.work_dir / ltr.LTR_DIR).glob("20261216-*"))


def test_a_first_bundle_that_cannot_be_read_does_not_stop_the_training(cfg):
    _world(cfg)
    cfg = replace(cfg, "ltr", bundles=["20261101-000000000000", *cfg.ltr.bundles])
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["adopted"] and "is missing" in decision["baseline"]["skipped"][
        "20261101-000000000000"]
    bundle = ltr.load_bundle(cfg.work_dir / ltr.LTR_DIR, decision["bundle"])
    assert bundle.recipe == dataclasses.replace(RECIPE, history_batch=22)


def test_the_drift_reference_is_every_candidate_like_the_ones_ranked(cfg):
    _world(cfg)
    day = date(2026, 11, 1)
    gold = {r.keyword: r.url for r in Snapshot.from_json(
        read_json(rankjob.snapshot_path(cfg, day))["snapshot"]).rows}
    rows = ltr.read_rows(rankjob.ltr_rows_path(cfg, day))
    # Half its keywords lose the golden page: training skips them, ranking would not.
    cands = {kw: [c for c in found if c.url != gold[kw]] if n % 2 else found
             for n, (kw, found) in enumerate(rows.cands.items())}
    ltr.save_rows(rankjob.ltr_rows_path(cfg, day), dataclasses.replace(rows, cands=cands))
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["adopted"]
    bundle = ltr.load_bundle(cfg.work_dir / ltr.LTR_DIR, decision["bundle"])
    features = ltrtrain.FEATURE_SETS["hist"]
    x = np.vstack([ltrtrain.labeled(cfg, d, RECIPE, features, read_golden(cfg.work_dir)).x
                   for d in DAYS])
    assert len(x) == 3 * KEYWORDS * PAGES - KEYWORDS // 2
    np.testing.assert_allclose(bundle.mean, x.mean(axis=0, dtype=np.float64), rtol=1e-6)


def test_rows_that_cannot_be_read_leave_out_their_batch_only(cfg):
    _world(cfg)
    rankjob.ltr_rows_path(cfg, date(2026, 11, 16)).write_bytes(b"not parquet")
    (cfg.work_dir / rankjob.LTR_ROWS_DIR / "notes.parquet").write_bytes(b"")
    decision = ltrtrain.train_next(cfg, NEXT)
    assert [b["used"] for b in decision["batches"]] == [True, False, True]
    assert decision["batches"][1]["why"] == "its files cannot be read (ArrowInvalid)"


def test_a_batch_that_two_golden_days_measured_counts_once(cfg):
    _world(cfg)
    _batch(cfg, date(2026, 12, 1))
    for path in (rankjob.ltr_rows_path, rankjob.snapshot_path, rankjob.record_path):
        path(cfg, date(2026, 12, 2)).write_bytes(path(cfg, date(2026, 12, 1)).read_bytes())
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["batches"][-1] == {"golden_day": "2026-12-02", "used": False,
                                       "why": "batch 22 is 2026-12-01's too"}


def test_a_g_that_is_not_done_is_left_out(cfg):
    _world(cfg)
    atomic_write_json(rankjob.record_path(cfg, date(2026, 11, 1)),
                      RankRecord(date(2026, 11, 1), Status.REFUSED).to_json())
    decision = ltrtrain.train_next(cfg, NEXT)
    assert decision["batches"][0]["why"] == "its rank record is refused"


def test_an_error_is_written_as_a_decision(cfg):
    _world(cfg)
    golden_path(cfg.work_dir).unlink()
    decision = ltrtrain.train_next(cfg, NEXT)
    assert not decision["adopted"]
    # `why` goes into the alert: the class only. The message stays in the file.
    assert decision["why"] == "the training failed: FileNotFoundError"
    assert decision["error"].startswith("FileNotFoundError: ")
    assert rankjob.ltr_decision_path(cfg, NEXT).exists()


def _backfill_ports(cfg, day, index_started_at):
    batch = Batch(DAYS[day], _created(day))
    collected = ltr.read_rows(rankjob.ltr_rows_path(cfg, day))
    rankjob.ltr_rows_path(cfg, day).unlink()
    collected = dataclasses.replace(collected, meta={"export_started_at": None})
    searches = []

    def search(index, kw):
        searches.append(kw)
        return []

    return SimpleNamespace(
        metric=SimpleNamespace(batch_before=lambda until: batch),
        builds=lambda: [IndexBuild(_index(day), "run-1", index_started_at)],
        search=search, collect=lambda index, keywords, created, wait: collected), searches


def test_backfill_saves_rows_that_cannot_hold_their_batch_s_answers(cfg):
    _world(cfg)
    day = date(2026, 11, 16)
    atomic_write_json(cfg.work_dir / "full" / "selection" / "run=run-1" / "_MANIFEST.json",
                      {"snapshot_at": "2026-11-14T02:15:00+00:00"})
    ports, searches = _backfill_ports(cfg, day, _created(day) - timedelta(hours=7))
    out = ltrtrain.backfill(cfg, ports, day)
    assert (out["keywords"], out["inlinks"]) == (KEYWORDS, False)
    assert len(searches) == KEYWORDS        # G had no tops: the formula searched again
    rows = ltr.read_rows(rankjob.ltr_rows_path(cfg, day))
    assert rows.meta["list_snapshot_at"] == "2026-11-14T02:15:00+00:00"
    with pytest.raises(ltrtrain.Unusable, match="exists"):
        ltrtrain.backfill(cfg, ports, day)


def test_backfill_refuses_an_index_built_after_the_batch(cfg):
    _world(cfg)
    day = date(2026, 11, 16)
    atomic_write_json(cfg.work_dir / "full" / "selection" / "run=run-1" / "_MANIFEST.json",
                      {"snapshot_at": "2026-11-14T02:15:00+00:00"})
    ports, _ = _backfill_ports(cfg, day, _created(day) + timedelta(days=6))
    with pytest.raises(ltrtrain.Unusable, match="the index build"):
        ltrtrain.backfill(cfg, ports, day)
    assert not rankjob.ltr_rows_path(cfg, day).exists()
