from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from conftest import BASE, replace, small_cfg
from synth import SNAPSHOT, crawl_rows, make_world, write_work_dir

from isel.config import load_config
from isel.features import LeakageError, open_store, resolve_set
from isel.io import write_parquet_atomic
from isel.pull import FULL_SCHEMA


def _overlay(tmp_path: Path, text: str) -> list[Path]:
    path = tmp_path / "overlay.toml"
    path.write_text(text)
    return [BASE, path]


def test_feature_set_with_forbidden_column_is_rejected(tmp_path):
    cfg = load_config(_overlay(tmp_path, "[features.sets]\nbad = ['log_ext', 'url_score']\n"))
    with pytest.raises(LeakageError, match="forbidden"):
        resolve_set(cfg, "bad")
    cfg = load_config(_overlay(tmp_path, "[features.sets]\nbad = ['nope']\n"))
    with pytest.raises(LeakageError, match="unregistered"):
        resolve_set(cfg, "bad")


def _fresh_copies(world, shard, n, at):
    """`n` pages of `shard` fetched again at `at`, as a delta scan reads them."""
    rows = [r for r in crawl_rows(world) if r["shard"] == shard][:n]
    return [{**r, "last_fetch_ok": at} for r in rows]


def test_delta_mode_scores_rows_fetched_after_the_snapshot_at_age_zero(tmp_path):
    world = make_world()
    write_work_dir(world, tmp_path, sample_percent=50.0)
    cfg = replace(small_cfg(tmp_path), "full", sample_percent=50.0)
    store = open_store(cfg, tmp_path, next_batch=True)
    target = store.batches[-1]
    assert target.as_of == SNAPSHOT
    after = _fresh_copies(world, 1, 40, SNAPSHOT + timedelta(days=3))
    before = [{**r, "last_fetch_ok": SNAPSHOT - timedelta(seconds=1)} for r in after]
    path = tmp_path / "chunk" / "shard=001" / "part.parquet"
    write_parquet_atomic(pa.Table.from_pylist(after, schema=FULL_SCHEMA), path)
    store.load_chunk(path)
    assert store.frame(target.batch_id, "score").num_rows == 0      # outside the pool
    fresh = store.frame(target.batch_id, "delta").sort_by("url")
    assert fresh.num_rows == 40
    assert set(fresh.column("fetch_age_days").to_pylist()) == {0.0}
    write_parquet_atomic(pa.Table.from_pylist(before, schema=FULL_SCHEMA), path)
    store.load_chunk(path)
    pool = store.frame(target.batch_id, "score").sort_by("url")
    # Fetched one second before the snapshot, the same pages get every other feature as
    # they do fetched after it, and the delta mode scores pool rows as the full scoring does.
    assert pool.column("fetch_age_days").to_pylist() == [1 / 86400] * 40
    others = [n for n in pool.column_names if n != "fetch_age_days"]
    assert pool.select(others).equals(fresh.select(others))
    assert store.frame(target.batch_id, "delta").sort_by("url").equals(pool)


def test_frame_refuses_an_unknown_mode(tmp_path):
    world = make_world(domains=20)
    write_work_dir(world, tmp_path)
    store = open_store(small_cfg(tmp_path), tmp_path, next_batch=True)
    with pytest.raises(ValueError, match="unknown mode"):
        store.frame(store.batches[-1].batch_id, "fresh")
