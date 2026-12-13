from __future__ import annotations

import dataclasses
import os
from datetime import UTC, datetime
from math import log, log1p

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pytest
from conftest import ROOT, replace, small_cfg
from opensearch_fakes import OpenSearchStub

from isel import ltr
from isel.golden import GOLDEN_SCHEMA
from isel.io import LockBusy, atomic_write_json, write_parquet_atomic
from isel.ltr import Candidate, LtrError, Pool, Recipe
from isel.pull import FULL_SCHEMA
from isel.refresh import work_lock
from isel.textindex import OpenSearch

RECIPE = Recipe(
    fields=("title^2", "description", "body", "url_words^2", "anchor"),
    minimum_should_match="2<75%", pools=(Pool(0.3, 4500), Pool(1.0, 80000)), pool_k=200,
    host_cap=2, score_digits=4, title_chars=300, lang_top=20, history_batch=21, ngrams=(2, 4),
    neighbours=50, min_similarity=0.1, script_pseudo=50.0)
BIG = str(2**64 - 5)                 # a doc id that a float would round to 2^64
INDEX = "isel-text-1"
CREATED = datetime(2026, 12, 15, 0, 5, tzinfo=UTC)     # the batch; the export is older


def _cand(id="1", url="https://www.a.com/x", title="", lang="en", prior=0.0,
          bm25=(0.0, 0.0, 0.0, 0.0, 0.0), first_pos=None):
    return Candidate(id, url, title, lang, prior, bm25, first_pos)


def _text(keyword, tokens, cands, recipe=RECIPE):
    x = ltr.text_features(recipe, keyword, tokens, cands)
    assert x.dtype == np.float32 and x.shape == (len(cands), len(ltr.TEXT_FEATURES))
    return [dict(zip(ltr.TEXT_FEATURES, map(float, row), strict=True)) for row in x]


# ---------------------------------------------------------------- text features


def test_text_features_of_two_pages():
    cafe = _cand(title="Café Olé: opening hours", prior=100.0, bm25=(3.0, 1.0, 2.0, 0.5, 9.0),
                 url="https://www.a.com/shop/caf%C3%A9-123456?x=1", first_pos=0)
    other = _cand("2", "https://b.org/", "Кафе", "ru", 0.0, (0.0, 0.0, 4.0, 1.0, 0.0), 25)
    a, b = _text("Café hours", ["cafe", "hours"], [cafe, other])
    assert (a["bt"], a["bb"], a["bu"]) == (3.0, 2.0, 0.5)
    # The best weighted field: the anchor's 9 beats the title's 2 x 3.
    assert (a["tx"], b["tx"]) == (9.0, 4.0)
    assert a["fb"] == pytest.approx(9 * (1 + 0.3 * log1p(100))) and b["fb"] == 4.0
    assert (a["n_bt"], a["n_bb"], a["n_bu"], a["n_tx"]) == (1.0, 0.5, 0.5, 1.0)
    assert b["n_fb"] == pytest.approx(b["fb"] / a["fb"])
    assert (a["cov_t"], a["cov_u"], b["cov_t"]) == (1.0, 0.5, 0.0)
    assert (a["ex_t"], a["st_t"], a["ntok"]) == (0.0, 0.0, 2.0)
    assert a["len_t"] == 23 and a["ratio_t"] == pytest.approx(10 / 23)
    assert a["lp"] == pytest.approx(log1p(100))
    assert (a["depth"], a["has_q"], a["is_root"], a["digits"]) == (2, 1, 0, 1)
    assert (b["depth"], b["has_q"], b["is_root"], b["digits"], b["url_len"]) == (0, 0, 1, 0, 14)
    assert (a["same_script"], b["same_script"], a["en"], b["en"]) == (1, 0, 1, 0)
    # Only the first pool's top 20 count, over 20: position 25 does not.
    assert (a["lang_share"], b["lang_share"]) == (pytest.approx(1 / 20), 0.0)


def test_the_whole_keyword_in_a_title_ignores_case_and_accents():
    a, b = _text("los angeles", ["los", "angeles"],
                 [_cand(title="LOS ÁNGELES guide"), _cand("2", title="Guide to Los Angeles")])
    assert (a["ex_t"], a["st_t"], b["ex_t"], b["st_t"]) == (1, 1, 1, 0)


def test_a_keyword_no_field_matches_divides_by_no_zero():
    row, = _text("!!", [], [_cand()])
    assert np.isfinite(list(row.values())).all() and row["cov_t"] == 0.0


@pytest.mark.parametrize(("text", "expected"), [
    ("東京オリンピック", "kana"), ("颱風警報", "han"), ("news 頭條新聞", "latin"),
    ("погода", "cyrillic"), ("2026 !?", "none")])
def test_script(text, expected):
    assert ltr.script(text) == expected


# ---------------------------------------------------------------- history


def _golden(rows):
    return pa.Table.from_pylist([{
        "batch_id": batch, "batch_created_at": datetime(2026, 11, 1, tzinfo=UTC),
        "query_id": query, "keyword": kw, "frequency": 1, "tags": ["head"], "rank": rank,
        "raw_url": url, "canonical_url": url, "host": "unused"}
        for batch, query, kw, rank, url in rows], schema=GOLDEN_SCHEMA)


PAST = [(20, 1, "tokyo weather", 1, "https://www.weather.com/jp/tokyo"),
        (20, 1, "tokyo weather", 3, "https://weather.com/jp/osaka"),
        (21, 2, "osaka weather", 2, "https://weather.com/us/x"),
        (21, 3, "погода", 5, "https://gismeteo.ru/"),
        (22, 4, "tokyo weather", 1, "https://later.example/")]


def _history(rows=PAST, recipe=RECIPE):
    return ltr.History(recipe, ltr.history_rows(_golden(rows), recipe.history_batch))


def _past(history, keyword, *urls):
    x = history.features(keyword, [_cand(url=u) for u in urls])
    assert x.dtype == np.float32
    return [dict(zip(ltr.HISTORY_FEATURES, map(float, row), strict=True)) for row in x]


def test_history_counts_hosts_paths_and_scripts_up_to_its_batch():
    weather, gis, later = _past(_history(), "kyoto weather", "https://weather.com/jp/kyoto",
                                "https://gismeteo.ru/", "https://later.example/")
    # Two of three past keywords showed weather.com, one of them its /jp pages twice.
    assert weather["h_all"] == pytest.approx(log1p(2)) and weather["h_hp"] == pytest.approx(log(2))
    assert weather["h_pos"] == 2.0 and later["h_pos"] == ltr.NO_RANK
    assert weather["h_script"] == pytest.approx(log((2 + 50 * 2 / 3) / (2 + 50) + 1e-6))
    assert gis["h_script"] == pytest.approx(log((50 * 1 / 3) / (2 + 50) + 1e-6))
    assert later["h_all"] == later["h_knn"] == 0.0     # batch 22 is after the history
    assert weather["h_knn"] > weather["h_knn_hp"] > 0 == gis["h_knn"]


def test_history_before_a_batch_holds_only_the_batches_created_before_it():
    golden = _golden(PAST).set_column(1, "batch_created_at", pa.array(
        [datetime(2026, 11, b - 19, tzinfo=UTC) for b, *_ in PAST], pa.timestamp("us", tz="UTC")))
    rows, last = ltr.history_before(golden, datetime(2026, 11, 2, 0, 0, 1, tzinfo=UTC))
    assert last == 21 and set(rows["query_id"].to_pylist()) == {1, 2, 3}
    rows, last = ltr.history_before(golden, datetime(2026, 11, 2, tzinfo=UTC))
    assert last == 20 and set(rows["query_id"].to_pylist()) == {1}
    assert ltr.history_before(golden, datetime(2026, 11, 1, tzinfo=UTC))[1] == 0


def test_equally_similar_past_keywords_vote_in_their_order():
    # Two past keywords tie, and one vote is left: the first one gets it on every machine.
    rows = [(20, n, "same words", 1, f"https://h{n}.com/") for n in range(40)]
    one = dataclasses.replace(RECIPE, neighbours=1)
    votes = _past(_history(rows, one), "same words", *(f"https://h{n}.com/" for n in range(40)))
    assert [v["h_knn"] > 0 for v in votes] == [True] + [False] * 39


# ---------------------------------------------------------------- links


def _export(work, rows, finished=True):
    export = work / "full" / "export"
    for shard in (0, 7):
        part = [{**dict.fromkeys(FULL_SCHEMA.names), "url": url, "shard": shard,
                 "inlink_count_approx": every, "inlink_count_external": external}
                for s, url, every, external in rows if s == shard]
        write_parquet_atomic(pa.Table.from_pylist(part, schema=FULL_SCHEMA),
                             export / f"shard={shard:03d}" / "part-000.parquet")
    atomic_write_json(export / "_meta.json", {"started_at": "2026-12-13T02:20:00+00:00",
                                              **({"finished_at": "x"} if finished else {})})


def test_links_come_from_every_shard_and_a_page_without_a_row_has_none(tmp_path):
    cfg = small_cfg(tmp_path)
    a, b, gone = "https://a.com/x", "https://b.com/", "https://gone.com/"
    _export(tmp_path, [(0, a, 3, 1), (7, a, 8, None), (7, b, None, None), (0, "https://c.com/", 9, 9)])
    links, snapshot = ltr.read_links(cfg, [a, b, gone, a])
    assert links == {a: (8, 1), b: (0, 0)} and snapshot == "2026-12-13T02:20:00+00:00"
    x = ltr.link_features(links, [gone, a])
    assert x.tolist() == [[0.0, 0.0], [pytest.approx(log1p(8)), pytest.approx(log1p(1))]]


def test_links_need_a_finished_export_and_the_work_lock(tmp_path):
    cfg = small_cfg(tmp_path)
    with pytest.raises(LtrError, match="no finished export"):
        ltr.read_links(cfg, ["https://a.com/"])
    _export(tmp_path, [], finished=False)
    with pytest.raises(LtrError, match="no finished export"):
        ltr.read_links(cfg, ["https://a.com/"])
    with work_lock(cfg, exclusive=True), pytest.raises(LockBusy):
        ltr.read_links(cfg, ["https://a.com/"])


# ---------------------------------------------------------------- candidates and bundles


def _model(features, best, seed=0):
    """A model whose score rises with the feature `best` alone."""
    rng = np.random.default_rng(seed)
    x = np.zeros((600, len(features)), np.float32)
    x[:, features.index(best)] = rng.uniform(0, 10, 600)
    return lgb.train({"objective": "regression", "verbose": -1, "num_threads": 1, "seed": seed,
                      "min_data_in_leaf": 5},
                     lgb.Dataset(x, x[:, features.index(best)].copy()), 60)


def _save(root, features=ltr.FEATURES, best="bb", x=None, recipe=RECIPE):
    if x is None:      # so wide that no batch of these tests drifts
        x = np.outer([-500.0, 500.0], np.ones(len(features)))
    return ltr.save_bundle(root, "20261213", recipe, features, x,
                           [_model(features, best, seed) for seed in (0, 1)],
                           ltr.history_rows(_golden(PAST), RECIPE.history_batch), {"kind": "test"})


@pytest.fixture
def stub():
    s = OpenSearchStub()
    yield s
    s.close()


PAGES = {BIG: "https://www.a.com/1", "7": "https://a.com/2", "8": "https://a.com/3",
         "9": "https://b.com/"}


@pytest.fixture
def world(tmp_path, stub):
    """An index of four pages, whose body BM25 is the model's only signal."""
    cfg = replace(small_cfg(tmp_path), "ltr", max_drift=1.5, num_threads=1)
    cfg = replace(cfg, "text_index", url=stub.url, shards=8,
                  settings_file=str(ROOT / "config/text_index/icu.json"))
    stub.indices[INDEX] = {"settings": {}, "body": {}, "docs": {
        i: {"url": u, "title": "T" * 400, "lang": "en", "sel_prior": 10.0} for i, u in PAGES.items()}}
    stub.pool_hits = {("alpha", 0.3): ["7", BIG], ("alpha", 1.0): ["9", "8", "7"]}
    stub.field_scores = {("body", "alpha"): {BIG: 9.0, "7": 5.00006, "8": 7.0, "9": 2.0},
                         ("title", "alpha"): {"7": 1.0}}
    _export(tmp_path, [(0, PAGES["9"], 3, 1)])
    return cfg, OpenSearch(stub.url, 5.0, 0, 0.0)


def _rerank(cfg, client, name, keywords, created=CREATED):
    return ltr.rerank(cfg, name, ltr.collect(cfg, client, RECIPE, INDEX, keywords, created,
                                             wait_for_links=True))


def test_candidates_are_the_union_of_the_pools_with_every_field_score(world, stub):
    cfg, client = world
    tokens, cands = ltr.candidates(client, cfg.text_index, RECIPE, INDEX, "alpha")
    assert tokens == ["alpha"] and {c.id: c.first_pos for c in cands} == {
        "7": 0, BIG: 1, "8": None, "9": None}
    seven = next(c for c in cands if c.id == "7")
    assert seven.bm25 == (1.0, 0.0, 5.0001, 0.0, 0.0) and len(seven.title) == 300
    pools = next(body for _, path, body in stub.requests if path.endswith("_msearch"))[1::2]
    assert [p["rescore"]["window_size"] for p in pools] == [563, 10000]
    assert all(p["size"] == 200 and p["query"]["multi_match"]["minimum_should_match"] == "2<75%"
               and p["query"]["multi_match"]["type"] == "best_fields" for p in pools)


def test_the_pools_follow_the_recipe_and_not_the_formulas_config(world):
    cfg, _ = world
    other = replace(cfg, "text_index", prior_boost=9.0, prior_depth=999, fetch_k=50, host_cap=0,
                    fields=["title"], query_type="most_fields", prior_score_mode="total")
    assert (ltr.pool_body(other.text_index, RECIPE, RECIPE.pools[0], "alpha")
            == ltr.pool_body(cfg.text_index, RECIPE, RECIPE.pools[0], "alpha"))


def test_rerank_orders_by_the_model_and_caps_each_host(world, tmp_path):
    cfg, client = world
    name = _save(tmp_path / "ltr")
    tops, facts = _rerank(cfg, client, name, ["nothing", "alpha"])
    # Body scores 9, 7, 5, 2: the cap of two drops a.com's third page. www.a.com is a.com.
    assert tops == {"alpha": [BIG, "8", "9"], "nothing": []}
    assert facts["candidates"] == 4 and facts["export"] == "2026-12-13T02:20:00+00:00"
    assert set(facts["drift"]) == {"feature", "sd"}


def test_equal_scores_are_ordered_by_doc_id(world, stub, tmp_path):
    cfg, client = world
    stub.field_scores = {("body", "alpha"): dict.fromkeys(PAGES, 5.0)}
    name = _save(tmp_path / "ltr", recipe=dataclasses.replace(RECIPE, host_cap=9))
    tops, _ = _rerank(cfg, client, name, ["alpha"])
    assert tops["alpha"] == ["7", "8", "9", BIG]


@pytest.mark.parametrize("export", ["missing", "after the batch"])
def test_a_bundle_without_link_features_needs_no_export(world, tmp_path, export):
    cfg, client = world
    if export == "missing":
        (tmp_path / "full" / "export" / "_meta.json").unlink()
    # An export that started after the batch may know pages its answers led to.
    created = datetime(2026, 12, 13, 2, 20, tzinfo=UTC) if export != "missing" else CREATED
    rows = ltr.collect(cfg, client, RECIPE, INDEX, ["alpha"], created, wait_for_links=True)
    assert rows.links is None and len(rows.cands["alpha"]) == 4
    why = "no finished export" if export == "missing" else "after the batch was created"
    with pytest.raises(LtrError, match=f"have no inlinks: .*{why}"):
        ltr.rerank(cfg, _save(tmp_path / "ltr"), rows)
    features = (*ltr.TEXT_FEATURES, *ltr.HISTORY_FEATURES)
    tops, facts = ltr.rerank(cfg, _save(tmp_path / "ltr", features), rows)
    assert tops["alpha"] == [BIG, "8", "9"] and "export" not in facts


def test_a_refresh_step_holds_the_inlinks_back_only_while_the_job_waits(world):
    cfg, client = world
    with work_lock(cfg, exclusive=True):
        with pytest.raises(LockBusy):
            ltr.collect(cfg, client, RECIPE, INDEX, ["alpha"], CREATED, wait_for_links=True)
        rows = ltr.collect(cfg, client, RECIPE, INDEX, ["alpha"], CREATED,
                           wait_for_links=False)
    assert rows.links is None and len(rows.cands["alpha"]) == 4
    assert rows.meta["links_missing"] == "a refresh step held the work lock"


def test_an_export_that_cannot_be_read_leaves_only_the_inlinks_out(world, tmp_path):
    cfg, client = world
    for part in (tmp_path / "full" / "export").glob("shard=*/part-*.parquet"):
        part.write_bytes(b"not parquet")
    rows = ltr.collect(cfg, client, RECIPE, INDEX, ["alpha"], CREATED, wait_for_links=True)
    assert rows.links is None and len(rows.cands["alpha"]) == 4
    assert rows.meta["links_missing"].startswith("the export cannot be read (")
    features = (*ltr.TEXT_FEATURES, *ltr.HISTORY_FEATURES)
    assert ltr.rerank(cfg, _save(tmp_path / "ltr", features), rows)[0]["alpha"] == [BIG, "8", "9"]


def test_saved_rows_rank_as_the_collected_ones(world, tmp_path):
    cfg, client = world
    rows = ltr.collect(cfg, client, RECIPE, INDEX, ["nothing", "alpha"], CREATED,
                       wait_for_links=True)
    rows = dataclasses.replace(rows, meta={**rows.meta, "batch_id": 25})
    ltr.save_rows(tmp_path / "rows.parquet", rows)
    back = ltr.read_rows(tmp_path / "rows.parquet")
    # A page the export lacks is saved with no inlinks, as `link_features` reads it.
    assert dataclasses.replace(back, links=rows.links) == rows
    assert back.links == {u: (3, 1) if u == PAGES["9"] else (0, 0) for u in PAGES.values()}
    assert list(back.tokens) == ["alpha", "nothing"]
    name = _save(tmp_path / "ltr")
    assert ltr.rerank(cfg, name, back)[0] == ltr.rerank(cfg, name, rows)[0]
    assert back.only(["alpha"]).tokens == {"alpha": ["alpha"]} and back.fits(INDEX, ["alpha"])
    assert not back.fits("isel-text-2", ["alpha"]) and not back.fits(INDEX, ["beta"])


def test_a_bundle_of_other_candidates_cannot_rank_the_rows(world, tmp_path):
    cfg, client = world
    rows = ltr.collect(cfg, client, RECIPE, INDEX, ["alpha"], CREATED, wait_for_links=True)
    other = _save(tmp_path / "ltr", recipe=dataclasses.replace(RECIPE, pool_k=100))
    with pytest.raises(LtrError, match="other candidates"):
        ltr.rerank(cfg, other, rows)
    # Scoring settings may differ: they do not change the candidates.
    same = _save(tmp_path / "ltr", recipe=dataclasses.replace(RECIPE, host_cap=9, lang_top=5))
    assert ltr.rerank(cfg, same, rows)[0]["alpha"] == [BIG, "8", "7", "9"]


def test_a_batch_far_from_the_training_data_is_refused(world, tmp_path):
    cfg, client = world
    x = np.random.default_rng(0).normal(0, 1, (100, len(ltr.FEATURES)))
    with pytest.raises(LtrError, match=r"moved by .* sd from the training data"):
        _rerank(cfg, client, _save(tmp_path / "ltr", x=x), ["alpha"])


def test_a_nan_feature_is_drift(tmp_path):
    bundle = ltr.load_bundle(tmp_path, _save(tmp_path))
    x = np.zeros((3, len(ltr.FEATURES)))
    def drift(x):
        return ltr.check_drift(bundle.features, bundle.mean, bundle.sd, x.mean(axis=0), 0.5)

    assert drift(x)["sd"] == 0.0
    x[1, 4] = np.nan
    with pytest.raises(LtrError, match=ltr.FEATURES[4]):
        drift(x)


def test_no_candidates_for_the_whole_batch_is_an_error(world, tmp_path):
    cfg, client = world
    with pytest.raises(LtrError, match="no candidates for any of 1 keywords"):
        _rerank(cfg, client, _save(tmp_path / "ltr"), ["nothing"])


def test_a_bundle_name_pins_every_file(tmp_path):
    name = _save(tmp_path)
    assert _save(tmp_path) == name           # the same training again: the same bundle
    loaded = ltr.load_bundle(tmp_path, name)
    assert loaded.recipe == RECIPE and loaded.features == ltr.FEATURES
    assert len(loaded.boosters) == 2 and loaded.notes == {"kind": "test"}
    for file in ("model-1.txt", ltr.HISTORY, ltr.META):
        path = tmp_path / name / file
        data = path.read_bytes()
        path.write_bytes(data + b" ")
        with pytest.raises(LtrError, match="match"):
            ltr.load_bundle(tmp_path, name)
        path.unlink()
        with pytest.raises(LtrError, match="is missing"):
            ltr.load_bundle(tmp_path, name)
        path.write_bytes(data)
    ltr.load_bundle(tmp_path, name)


def test_a_bundle_appears_whole_or_not_at_all(tmp_path, monkeypatch):
    real = os.rename

    def crash(src, dst):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "rename", crash)
    with pytest.raises(OSError):
        _save(tmp_path)
    assert [p.name for p in tmp_path.iterdir()] == [p.name for p in tmp_path.glob(".*.tmp")]
    # The next save replaces what the crash left.
    monkeypatch.setattr(os, "rename", real)
    name = _save(tmp_path)
    assert [p.name for p in tmp_path.iterdir()] == [name]
    ltr.load_bundle(tmp_path, name)


def test_the_recipe_comes_from_the_first_bundle_that_can_be_read(tmp_path):
    cfg = small_cfg(tmp_path)
    root = cfg.work_dir / ltr.LTR_DIR
    first = _save(root)
    second = _save(root, recipe=dataclasses.replace(RECIPE, history_batch=22))
    cfg = replace(cfg, "ltr", bundles=[first, second])
    assert ltr.candidate_recipe(cfg) == RECIPE
    (root / first / ltr.META).write_text("{}")
    assert ltr.candidate_recipe(cfg).history_batch == 22
    (root / second / "model-0.txt").unlink()
    with pytest.raises(LtrError, match=f"{first}: LtrError; {second}: LtrError"):
        ltr.candidate_recipe(cfg)


def test_a_bundle_with_a_feature_this_code_lacks_is_refused(tmp_path, monkeypatch):
    name = _save(tmp_path)
    monkeypatch.setattr(ltr, "FEATURES", ltr.FEATURES[:-1])
    with pytest.raises(LtrError, match=r"no features \['lnext'\]"):
        ltr.load_bundle(tmp_path, name)
