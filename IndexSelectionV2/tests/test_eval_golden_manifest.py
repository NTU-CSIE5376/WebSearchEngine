from __future__ import annotations

import multiprocessing
import os
import re
import subprocess
import sys
from concurrent.futures import Future, ProcessPoolExecutor
from datetime import UTC, datetime

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import replace

from isel.dataset import tag_weights
from isel.evaluate import (
    Golden,
    Ranker,
    _per_query,
    bootstrap,
    metric_rate,
    paired_bootstrap,
    rates,
)
from isel.golden import golden_table, read_golden, summarize
from isel.manifest import ManifestError, _worker_env, to_pg_bigint, validate_run, write_run
from isel.recrawl import _stage_docs
from isel.urlnorm import md5_number_lower


def _frame(scores_h_sample_label_url):
    s, h, sample, label, url = zip(*scores_h_sample_label_url, strict=True)
    return np.array(s, float), pa.table({
        "h": pa.array(h, pa.uint64()), "is_sample": pa.array(sample),
        "label": pa.array([int(x) for x in label], pa.int32()), "url": pa.array(url)})


def _exact_topk(rows, k):
    sample = sorted((r for r in rows if r[2]), key=lambda r: (-r[0], r[1]))
    if k >= len(sample):
        return {r[4] for r in rows if r[3]}
    bs, bh = sample[k - 1][0], sample[k - 1][1]
    return {r[4] for r in rows if r[3] and (r[0] > bs or (r[0] == bs and r[1] <= bh))}


@pytest.mark.parametrize("k", [1, 3, 5, 8, 50])
def test_ranker_equals_exact_topk_at_full_sample(k):
    rows = [(1.0, 5, True, False, "a"), (2.0, 1, True, True, "b"), (2.0, 9, True, True, "c"),
            (0.5, 2, True, False, "d"), (2.0, 4, True, False, "e"), (3.0, 7, False, True, "f"),
            (0.1, 3, True, True, "g"), (np.nan, 8, True, True, "h")]
    scores, frame = _frame(rows)
    ranker = Ranker(scores, frame, rate=1.0)
    clean = [(-np.inf if np.isnan(r[0]) else r[0], *r[1:]) for r in rows]
    assert ranker.listed_at_rank(ranker.rank_for_k(k)) == _exact_topk(clean, k)


def test_ranker_scales_rank_by_sample_rate():
    rng = np.random.default_rng(0)
    n = 20_000
    scores = rng.normal(size=n)
    frame = pa.table({"h": pa.array(rng.integers(0, 2**63, n), pa.uint64()),
                      "is_sample": pa.array(rng.random(n) < 0.1),
                      "label": pa.array((rng.random(n) < 0.05).astype(np.int32)),
                      "url": pa.array([f"u{i}" for i in range(n)])})
    estimate = Ranker(scores, frame, rate=0.1).listed_at_rank(round(5000 * 0.1))
    labels = frame.column("label").to_numpy().astype(bool)
    exact = {f"u{i}" for i in np.flatnonzero(labels & (scores >= np.sort(scores)[-5000]))}
    overlap = len(estimate & exact) / len(exact)
    assert overlap > 0.9


def test_per_query_weights_shared_urls():
    queries = {1: {"a", "b"}, 2: {"b"}}
    assert _per_query(queries, {"b"}) == [(0.5, 1.5), (0.5, 0.5)]


def test_bootstrap_is_deterministic_and_paired():
    queries = {i: {f"u{i}", f"v{i}"} for i in range(40)}
    hits = {f"u{i}" for i in range(20)}
    assert bootstrap(queries, hits, 200, 1) == bootstrap(queries, hits, 200, 1)
    lo, hi = paired_bootstrap(queries, hits, hits, 200, 1)
    assert lo == hi == 0.0


def test_rates_count_exact_and_canonical():
    g = Golden({1: {"https://a/#x", "https://b/"}}, {"https://a/#x": "https://a/",
                                                    "https://b/": "https://b/"})
    exact, r_exact, r_canon = rates(g, {"https://a/"})
    assert exact == set() and r_exact == 0.0 and r_canon == 0.5


def test_metric_rate_counts_each_canonical_url_once_as_the_metric_does():
    g = Golden({1: {"https://a/?y=2&x=1", "https://a/?x=1&y=2", "https://b/#f"}},
               {"https://a/?y=2&x=1": "https://a/?x=1&y=2",
                "https://a/?x=1&y=2": "https://a/?x=1&y=2",
                "https://b/#f": "https://b/"})
    assert metric_rate(g, {"https://a/?x=1&y=2"}) == 0.5
    assert metric_rate(g, {"https://b/#f"}) == 0.0     # a listed raw spelling is not the key


def test_tag_weights_balance_head_and_random():
    head = np.array([1, 1, 1, 0, 0], bool)
    rand = np.array([0, 0, 0, 1, 1], bool)
    w = tag_weights(head, rand)
    assert np.isclose(w.sum(), 5)
    assert np.isclose(w[head].sum(), w[rand].sum())


def test_golden_summary_reports_drift_and_recurrence():
    t1 = datetime(2026, 2, 1, tzinfo=UTC)
    t2 = datetime(2026, 2, 15, tzinfo=UTC)
    rows = [(1, t1, 1, "k", 10, ["head"], 1, "https://a.com/x#f"),
            (1, t1, 2, "k2", 5, ["random"], 1, "https://b.com/"),
            (2, t2, 3, "k", 10, ["head"], 1, "https://a.com/x")]
    summary = summarize(golden_table(rows), ["head", "random"])
    assert summary["1"]["head"]["raw_ne_canonical_rate"] == 1.0
    assert summary["2"]["recurring_canonical_rate"] == 1.0
    assert summary["1"]["random"]["queries"] == 1


def test_read_golden_drops_columns_of_older_pulls(tmp_path):
    t1 = datetime(2026, 2, 1, tzinfo=UTC)
    table = golden_table([(1, t1, 1, "k", 10, ["head"], 1, "https://a.com/")])
    older = (table.append_column("available_at", pa.array([t1], pa.timestamp("us", tz="UTC")))
             .append_column("label_source", pa.array(["official"])))
    (tmp_path / "golden").mkdir()
    pq.write_table(older, tmp_path / "golden" / "golden.parquet")
    assert read_golden(tmp_path).equals(table)


def _write(cfg, urls, scores, sel, run_id):
    con = duckdb.connect()
    con.register("rows", pa.table({
        "url": urls, "crawl_shard": pa.array([1] * len(urls), pa.int16()),
        "domain_id": pa.array([7] * len(urls), pa.int64()),
        "score": pa.array(scores, pa.float64()),
        "reason": pa.array([["x:+1"]] * len(urls), pa.list_(pa.string()))}))
    return write_run(cfg, con, "SELECT * FROM rows", sel, run_id)


def test_manifest_runs_deltas_and_validation(tmp_path, base_cfg):
    cfg = replace(base_cfg, "manifest", index_shards=4)
    sel = tmp_path / "selection"
    first = _write(cfg, ["https://a/", "https://b/", "https://c/"], [3, 2, 1], sel, "r1")
    assert first["parent_run_id"] is None and first["rows"] == 3
    second = _write(cfg, ["https://b/", "https://d/"], [5, 4], sel, "r2")
    assert second["parent_run_id"] == "r1"
    run = sel / "run=r2"
    added = pq.read_table(run / "deltas" / "added.parquet").column("url").to_pylist()
    removed = pq.read_table(run / "deltas" / "removed.parquet").column("url").to_pylist()
    assert added == ["https://d/"] and sorted(removed) == ["https://a/", "https://c/"]
    manifest = pq.read_table(run / "manifest").sort_by("rank")
    assert manifest.column("url").to_pylist() == ["https://b/", "https://d/"]
    assert manifest.column("rank").to_pylist() == [1, 2]
    assert manifest.column("host").to_pylist() == ["b", "d"]
    assert manifest.column("domain_id").to_pylist() == [7, 7]
    assert manifest.column("doc_id").to_pylist() == [md5_number_lower(u)
                                                     for u in ["https://b/", "https://d/"]]
    assert len(list((run / "manifest").glob("index_shard=*.parquet"))) == 4
    assert validate_run(run)["rows"] == 2
    pq.write_table(manifest.slice(0, 1), run / "manifest" / "index_shard=00.parquet")
    with pytest.raises(ManifestError):
        validate_run(run)


def test_manifest_rejects_duplicate_urls(tmp_path, base_cfg):
    with pytest.raises(ManifestError, match="duplicate"):
        _write(base_cfg, ["https://a/", "https://a/"], [1, 2], tmp_path, "r1")


def test_spellings_of_one_page_share_a_doc_id(tmp_path, base_cfg):
    # The crawler stored both spellings; canonicalize resolves the dot segment.
    meta = _write(base_cfg, ["https://a.example/x/./y", "https://a.example/x/y"], [2, 1],
                  tmp_path, "r1")
    manifest = pq.read_table(tmp_path / "run=r1" / "manifest")
    assert meta["rows"] == 2 and meta["docs"] == 1
    assert set(manifest.column("canonical_url").to_pylist()) == {"https://a.example/x/y"}
    added = pq.read_table(tmp_path / "run=r1" / "deltas" / "added.parquet")
    assert added.column("url").to_pylist() == ["https://a.example/x/./y"]   # best-ranked spelling


def test_doc_ids_map_to_signed_bigint_and_back():
    ids = pa.array([0, 2**63 - 1, 2**63, 2**64 - 1], pa.uint64())
    signed = to_pg_bigint(ids)
    assert signed.to_pylist() == [0, 2**63 - 1, -(2**63), -1]
    assert pa.compute.cast(signed, pa.uint64(), safe=False).equals(ids)


def test_the_canonicalize_pool_matches_the_inline_path(tmp_path, base_cfg):
    urls = [f"https://a{i}.example/x/./p{i}" if i % 7 == 0 else f"https://a{i}.example/p{i}"
            for i in range(3000)]
    metas = []
    for workers in (1, 2):
        cfg = replace(base_cfg, "manifest", canonical_workers=workers, canonical_batch_rows=500)
        metas.append(_write(cfg, urls, list(range(len(urls))), tmp_path / str(workers), "r1"))
    assert metas[0]["docs"] == metas[1]["docs"] == len(urls)
    tables = [pq.read_table(tmp_path / str(w) / "run=r1" / "manifest").sort_by("rank")
              for w in (1, 2)]
    assert tables[0].column("canonical_url").equals(tables[1].column("canonical_url"))
    rows = tables[0].to_pylist()
    assert sum(r["url"] != r["canonical_url"] for r in rows) == len(range(0, len(urls), 7))


def test_canonicalize_workers_start_with_one_blas_thread(monkeypatch):
    # OpenBLAS starts a thread per CPU in every worker; 16 workers broke a 512-pid limit.
    monkeypatch.delenv("OPENBLAS_NUM_THREADS", raising=False)
    spawn = multiprocessing.get_context("spawn")
    with _worker_env(), ProcessPoolExecutor(1, mp_context=spawn) as pool:
        assert pool.submit(os.getenv, "OPENBLAS_NUM_THREADS").result() == "1"
    assert "OPENBLAS_NUM_THREADS" not in os.environ


def test_canonicalize_workers_do_not_import_duckdb(tmp_path, base_cfg, monkeypatch):
    # A spawn worker re-imports the console script (isel.cli) and the module of the function
    # it gets. DuckDB 1.4-1.5 starts one thread per CPU on import: 16 workers of 33 threads
    # broke the 512-pid limit, and the Dec 8 list was never published.
    submitted = []

    class InlinePool:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            pass

        def submit(self, fn, *args):
            submitted.append(fn)
            done = Future()
            done.set_result(fn(*args))
            return done

    monkeypatch.setattr("isel.manifest.ProcessPoolExecutor", InlinePool)
    cfg = replace(base_cfg, "manifest", canonical_workers=2)
    _write(cfg, ["https://a.example/p"], [0], tmp_path, "r1")
    (module,) = {fn.__module__ for fn in submitted}
    code = f"import sys, isel.cli, {module}; print('duckdb' in sys.modules)"
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                         check=True)
    assert out.stdout.strip() == "False", f"{module} loads DuckDB in every worker"


def test_ranked_tables_are_sorted_between_the_window_and_the_write(tmp_path, base_cfg):
    # Before DuckDB 2.0 a window that feeds an order-preserving table write can hang forever
    # (duckdb#26720). It took a 64M-row list to fill the write's memory, so check the plan.
    plans = {}

    class PlanSpy:
        def __init__(self, con):
            self.con = con

        def __getattr__(self, name):
            return getattr(self.con, name)

        def execute(self, sql, *args):
            if table := re.search(r"TEMP TABLE (manifest_rows|sync_rows) AS", sql):
                plans[table[1]] = self.con.execute("EXPLAIN " + sql).fetchall()[0][1]
            return self.con.execute(sql, *args)

    con = PlanSpy(duckdb.connect(config={"threads": 4}))
    rows = ("SELECT 'https://a.example/' || i AS url, 1::SMALLINT AS crawl_shard, "
            "7::BIGINT AS domain_id, i::DOUBLE AS score, NULL::VARCHAR[] AS reason "
            "FROM range(10) t(i)")
    write_run(base_cfg, con, rows, tmp_path, "r1")
    _stage_docs(con, tmp_path / "run=r1")
    assert set(plans) == {"manifest_rows", "sync_rows"}
    for table, plan in plans.items():       # the top of a plan is its last operator
        assert re.search(r"\b(ORDER_BY|WINDOW)\b", plan)[0] == "ORDER_BY", (table, plan)
