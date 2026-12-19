from __future__ import annotations

import dataclasses
import urllib.error
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import duckdb
import psycopg
import pyarrow.parquet as pq
import pytest
from conftest import BASE, replace
from opensearch_fakes import OpenSearchStub

from isel import ltr, rankjob, textindex
from isel.cli import main as cli_main
from isel.config import load_config
from isel.io import LockBusy, atomic_write_json, read_json, utc_id
from isel.rankjob import (
    Batch,
    CoverageRow,
    GoldenRow,
    LiveRun,
    Ports,
    RankRecord,
    Status,
    count_ranks,
    dry_run,
    pick_golden_day,
    shadow_counts,
    tick,
)
from isel.urlnorm import canonicalize, md5_number_lower

HOST2 = BASE.parent / "text_index" / "host2.toml"
G = date(2026, 11, 16)
PULL = datetime(2026, 11, 15, 15, 0, tzinfo=UTC)       # G-1 at rank.pull_start
BUILD = datetime(2026, 11, 15, 17, 30, tzinfo=UTC)     # G-1 at rank.build_start
MEASURE = datetime(2026, 11, 16, 16, 0, tzinfo=UTC)    # G's guard.month_window ends
LIVE = LiveRun("run-1114", datetime(2026, 11, 14, 4, 0, tzinfo=UTC))
TOKEN = "AfmBOoqfCkB7Gr36L8FzV4ncwpCatQZRYNOjavRk_Qp1ZbjcmArzMmZw"


def _row(i, keyword, tags, url, indexed, shard):
    return GoldenRow(i, 100 + i, keyword, tuple(tags), url, indexed, shard)


# Batch 22, measured on G. head: a.com/x (shard 5, team a) twice under two keywords,
# b.com/y (team b), a srsltid URL whose index doc is the stripped form (team b), and
# d.com/w with no shard, found by the search but not indexed. random: e.com/q (team a).
ROWS = [
    _row(1, "alpha", ["head"], "https://a.com/x", True, 5),
    _row(2, "alpha", ["head"], "https://b.com/y", True, 200),
    _row(3, "alpha", ["head"], f"https://c.com/z?srsltid={TOKEN}", True, 130),
    _row(4, "alpha", ["head"], "https://d.com/w", False, -1),
    _row(5, "beta", ["head"], "https://a.com/x#top", True, 5),
    _row(6, "gamma", ["random"], "https://e.com/q", True, 10),
]
INDEXED_URLS = ["https://a.com/x", "https://c.com/z", "https://d.com/w", "https://e.com/q",
                "https://f.com/other"]
# The live list as selectdb holds it: what Metric reads as indexed (row 4 is not on it).
LISTED = {"https://a.com/x", "https://b.com/y", "https://c.com/z", "https://e.com/q"}
TOP = {"alpha": ["https://f.com/other", "https://c.com/z", "https://a.com/x",
                 "https://d.com/w"],
       "beta": ["https://f.com/other"],
       "gamma": ["https://e.com/q"]}
# (tag, team) -> (total, indexed_num) as Metric measured them.
MEASURED = {("head", "total"): (4, 3), ("head", "a"): (1, 1), ("head", "b"): (2, 2),
            ("random", "total"): (1, 1), ("random", "a"): (1, 1), ("random", "b"): (0, 0)}
# The head measurement ran past midnight; random finished on G.
STAT_DATE = {"head": G + timedelta(days=1), "random": G}
RANKED = {("head", "total"): 2, ("head", "a"): 1, ("head", "b"): 1,
          ("random", "total"): 1, ("random", "a"): 1, ("random", "b"): 0}
SHADOW = {"head": {"pairs_found": 3, "pairs_total": 5, "total": 4, "indexed_num": 3,
                   "indexed_rate": 0.75, "ranked_num": 2, "ranked_rate": 0.5},
          "random": {"pairs_found": 1, "pairs_total": 1, "total": 1, "indexed_num": 1,
                     "indexed_rate": 1.0, "ranked_num": 1, "ranked_rate": 1.0}}


# The learned re-ranking's top k: it finds b.com/y for "alpha" and loses gamma's e.com/q.
LTR_TOP = {"alpha": ["https://b.com/y", "https://c.com/z", "https://a.com/x"],
           "beta": ["https://f.com/other"],
           "gamma": ["https://f.com/other"]}
LTR_RANKED = {("head", "total"): 3, ("head", "a"): 1, ("head", "b"): 2,
              ("random", "total"): 0, ("random", "a"): 0, ("random", "b"): 0}
LINKS, HIST = "20261112-0123456789ab", "20261112-ba9876543210"
AUTO = "20261116-00000000aaaa"       # the bundle `isel ltr-train` adopts for G
EXPORT_AT = "2026-11-14T02:20:00+00:00"    # G's refresh cycle: before batch 22
RECIPE = ltr.Recipe(fields=("title^2", "body"), minimum_should_match="2<75%",
                    pools=(ltr.Pool(0.3, 4500),), pool_k=200, host_cap=3, score_digits=4,
                    title_chars=300, lang_top=20, history_batch=21, ngrams=(2, 4),
                    neighbours=50, min_similarity=0.1, script_pseudo=50.0)


def _doc_id(url):
    return str(md5_number_lower(canonicalize(url)))


class FakeMetricDb:
    """Batches, rows and coverage tables in memory; `write` applies all of it or nothing."""

    def __init__(self):
        self.batches = [Batch(21, datetime(2026, 11, 1, 12, tzinfo=UTC)),
                        Batch(22, datetime(2026, 11, 16, 12, tzinfo=UTC))]
        self.rows = {22: list(ROWS)}
        self.coverage = {}
        for (tag, team), (total, indexed) in MEASURED.items():
            table = f"metric_{tag}set_{team}"
            self.coverage[table] = {
                date(2026, 11, 2): {"total": 9, "indexed_num": 1, "ranked_num": None},
                # A manual re-measure on 11-12, before G.
                date(2026, 11, 12): {"total": total, "indexed_num": 0, "ranked_num": None},
                STAT_DATE[tag]: {"total": total, "indexed_num": indexed, "ranked_num": None,
                                 "ranked_rate": None},
            }
        self.is_ranked = {r.id: None for r in ROWS}
        self.reads = 0
        self.batch_reads = 0       # reads of the batch and its rows, not the coverage
        self.writes = 0
        self.crash_after_commit = False
        self.write_error = None

    def batch_before(self, until):
        self.reads += 1
        self.batch_reads += 1
        older = [b for b in self.batches if b.created_at < until]
        return max(older, key=lambda b: b.created_at) if older else None

    def batch_rows(self, batch_id):
        self.reads += 1
        self.batch_reads += 1
        return list(self.rows.get(batch_id, []))

    def coverage_rows(self, table, first, last):
        self.reads += 1
        return [CoverageRow(d, r["total"], r["indexed_num"])
                for d, r in sorted(self.coverage[table].items()) if first <= d <= last]

    def write(self, snapshot, ranked, rows):
        if self.write_error is not None:
            error, self.write_error = self.write_error, None
            raise error
        locked = rankjob.Snapshot(
            snapshot.batch_id, tuple(sorted(self.rows.get(snapshot.batch_id, []),
                                            key=lambda r: r.id)),
            {t: tuple(self.coverage_rows(t, snapshot.first, snapshot.last))
             for t in snapshot.coverage}, snapshot.first, snapshot.last)
        changes = rankjob.snapshot_changes(snapshot, locked)
        if changes:
            raise rankjob.SnapshotStale("; ".join(changes))
        assert set(ranked) <= set(self.is_ranked)
        for w in rows:
            assert w.stat_date in self.coverage[w.table]
        self.is_ranked.update(ranked)
        for w in rows:
            self.coverage[w.table][w.stat_date].update(ranked_num=w.ranked_num,
                                                       ranked_rate=w.ranked_rate)
        self.writes += 1
        if self.crash_after_commit:
            self.crash_after_commit = False
            raise ConnectionError("lost the reply after COMMIT")


class Clock:
    def __init__(self, now):
        self.now = now

    def __call__(self):
        return self.now


@pytest.fixture
def stub():
    s = OpenSearchStub()
    s.hits = {kw: [_doc_id(u) for u in urls] for kw, urls in TOP.items()}
    yield s
    s.close()


class World:
    """The rank job against fake metricdb and selectdb, and the OpenSearch stub."""

    def __init__(self, cfg, stub):
        self.cfg = cfg
        self.stub = stub
        self.metric = FakeMetricDb()
        self.live = LIVE
        self.listed = set(LISTED)
        self.builds = []
        self.build_error = None
        self.pulls = []            # the deadline of each pull
        self.pull_error = None
        self.pull_complete = True
        self.on_search = None      # called with the number of searches so far
        self.reranks = []          # the bundle of each re-ranking
        self.rerank_errors = {}    # bundle -> the error it raises
        self.on_rerank = None
        self.collects = []         # (index, keywords, batch creation) of each collection
        self.links_error = None    # what reading the export raises
        self.trains = []           # the golden day of each training
        self.train_error = None
        self.decision = {"adopted": False, "why": "1 usable batches"}
        self.search_count = 0
        self.client = textindex.OpenSearch(stub.url, 5.0, 0, 0.0)

    def put_index(self, started_at, prior_run, urls=INDEXED_URLS):
        """A build, as `textindex.build` leaves it: aliased, the older ones kept."""
        alias = self.cfg.text_index.alias
        name = f"{alias}-{utc_id(started_at).lower()}"
        docs = {_doc_id(u): {"url": canonicalize(u)} for u in urls}
        self.stub.indices[name] = {"docs": docs, "body": {}, "settings": {}}
        self.stub.aliases[alias] = {name}
        atomic_write_json(self.cfg.work_dir / "text_index" / "build" / f"{name}.json",
                          {"index": name, "prior_run": prior_run})
        return name

    def ports(self, clock):
        def build():
            if self.build_error is not None:
                raise self.build_error
            self.builds.append(self.put_index(clock(), self.live and self.live.label))

        def pull(until):
            self.pulls.append(until)
            if self.pull_error is not None:
                raise self.pull_error
            run = self.live and self.live.label
            report = {"prior_run": run, "started_at": clock().isoformat(), "docs_wanted": 3,
                      "docs_reused": 0, "docs_to_ask": 3, "docs_asked": 3, "docs_found": 2,
                      "complete": self.pull_complete,
                      "stop_reason": None if self.pull_complete else "deadline"}
            atomic_write_json(Path(self.cfg.text_index.crawlerdb_text_root)
                              / textindex.PULL_RECORD, report)
            return report

        def search(index, kw):
            self.search_count += 1
            if self.on_search is not None:
                self.on_search(self.search_count)
            return textindex.search(self.client, self.cfg.text_index, kw, index)[0]

        return Ports(metric=self.metric, live_run=lambda: self.live,
                     builds=lambda: rankjob.index_builds(self.cfg, self.client),
                     build=build,
                     search=search,
                     listed=lambda urls: {u for u in urls if u in self.listed},
                     pin=lambda index, holder: textindex.pin(self.cfg, self.client, index,
                                                             holder),
                     pull=pull, collect=self.collect, rerank=self.rerank, train=self.train)

    def collect(self, index, keywords, created_at, wait_for_links):
        # The real collection: `world` stubs only its searches and the export it reads.
        self.collects.append((index, list(keywords), created_at))
        return ltr.collect(self.cfg, self.client, RECIPE, index, keywords, created_at,
                           wait_for_links=wait_for_links)

    def read_links(self, cfg, urls):
        if self.links_error is not None:
            raise self.links_error
        return {}, EXPORT_AT

    def rerank(self, bundle, rows):
        self.reranks.append(bundle)
        if self.on_rerank is not None:
            self.on_rerank()
        if bundle in self.rerank_errors:
            raise self.rerank_errors[bundle]
        if bundle == LINKS and rows.links is None:     # as `ltr.matrix` refuses it
            raise ltr.LtrError(f"the candidates on {rows.index} have no inlinks: "
                               f"{rows.meta['links_missing']}")
        return {kw: [_doc_id(u) for u in LTR_TOP[kw]] for kw in rows.tokens}, {"candidates": 9}

    def train(self, golden_day):
        self.trains.append(golden_day)
        if self.train_error is not None:
            raise self.train_error
        decision = {"golden_day": golden_day.isoformat(), **self.decision}
        atomic_write_json(rankjob.ltr_decision_path(self.cfg, golden_day), decision)
        return decision

    def tick(self, now, golden_day=None):
        clock = Clock(now)
        return tick(self.cfg, self.ports(clock), clock, golden_day)

    def record(self, golden_day=G):
        return rankjob.read_record(self.cfg, golden_day)

    def ranked(self):
        return {(tag, team): self.metric.coverage[f"metric_{tag}set_{team}"][STAT_DATE[tag]]
                ["ranked_num"] for tag, team in MEASURED}

    def searched(self):
        return [p.split("/")[1] for p in self.stub.paths("POST") if "_search" in p]

    def pins(self):
        return textindex.pins(self.cfg)


def _unmeasured(world):
    """Metric has not measured G yet: hides G's coverage rows and returns all of them."""
    saved = world.metric.coverage
    world.metric.coverage = {t: {d: r for d, r in rows.items() if d < G}
                             for t, rows in saved.items()}
    return saved


@pytest.fixture
def world(base_cfg, tmp_path, stub, monkeypatch):
    cfg = replace(base_cfg, "run", work_dir=str(tmp_path))
    cfg = replace(cfg, "text_index", url=stub.url)
    w = World(cfg, stub)
    monkeypatch.setattr(ltr, "candidates", lambda client, t, recipe, index, kw: ([kw], []))
    monkeypatch.setattr(ltr, "read_links", lambda cfg, urls: w.read_links(cfg, urls))
    return w


def test_g_is_picked_from_its_pull_start_on(base_cfg):
    assert rankjob.work_from(G, base_cfg.rank) == PULL
    assert rankjob.build_from(G, base_cfg.rank) == BUILD
    assert rankjob.measure_from(G, base_cfg) == MEASURE
    assert pick_golden_day(PULL - timedelta(minutes=1), base_cfg) == date(2026, 11, 1)
    assert pick_golden_day(PULL, base_cfg) == G
    assert pick_golden_day(datetime(2026, 11, 30, 14, 59, tzinfo=UTC), base_cfg) == G


def test_january_ranks_the_1st_and_16th_with_the_re_ranking_on_host2(base_cfg):
    cfg = load_config([BASE, HOST2])
    jan16 = date(2027, 1, 16)
    assert pick_golden_day(datetime(2027, 1, 15, 15, 0, tzinfo=UTC), cfg) == jan16
    assert pick_golden_day(datetime(2027, 1, 15, 14, 59, tzinfo=UTC), cfg) == date(2027, 1, 1)
    assert rankjob.measure_from(jan16, cfg) == datetime(2027, 1, 16, 16, tzinfo=UTC)
    assert rankjob.next_golden_day(date(2026, 12, 16), cfg) == date(2027, 1, 1)
    assert rankjob.next_golden_day(date(2027, 1, 1), cfg) == jan16
    assert (cfg.ltr.mode, len(cfg.ltr.bundles)) == ("on", 2) and base_cfg.ltr.mode == "off"


def test_g_minus_1_builds_without_reading_metricdb(world):
    out = world.tick(BUILD)
    assert out["decision"] == "idle" and "is built" in out["why"]
    assert len(world.builds) == 1 and world.metric.reads == 0
    assert world.record().status is Status.PENDING
    # Built: the next tick neither builds nor reads metricdb.
    world.tick(BUILD + timedelta(minutes=10))
    assert len(world.builds) == 1 and world.metric.reads == 0


@pytest.mark.parametrize("index, builds", [
    ("fresh", 0),          # the live list, built in G-1's window
    ("other_run", 1),      # another list
    ("before_window", 1),  # the live list, built before G-1's window (no new list)
    ("none", 1),
])
def test_builds_unless_the_newest_build_is_the_live_list_from_this_window(world, index, builds):
    if index == "fresh":
        world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    elif index == "other_run":
        world.put_index(BUILD + timedelta(minutes=5), "run-1030")
    elif index == "before_window":
        world.put_index(BUILD - timedelta(days=7), LIVE.label)
    world.tick(BUILD + timedelta(minutes=20))
    assert len(world.builds) == builds


def test_no_build_starts_after_build_latest(world):
    out = world.tick(rankjob.build_until(G, world.cfg.rank) + timedelta(minutes=1))
    assert out["decision"] == "idle" and "no build may start" in out["why"]
    assert world.builds == []


# A 64M build takes about 4.3 h: the first one ends around 21:50.
SECOND_BUILD = datetime(2026, 11, 15, 22, 0, tzinfo=UTC)
AFTER_MIDNIGHT = datetime(2026, 11, 16, 3, 30, tzinfo=UTC)


def test_a_build_that_failed_late_is_built_again_and_pinned_on_g(world):
    _unmeasured(world)
    world.build_error = textindex.TextIndexError("isel-text-x holds 9 docs, expected 10")
    world.tick(BUILD)
    assert (world.record().status, world.record().attempts) == (Status.PENDING, 1)
    world.build_error = None
    world.tick(SECOND_BUILD)
    assert len(world.builds) == 1
    # The second build ends after midnight; it started before G, so G pins it.
    world.tick(AFTER_MIDNIGHT)
    assert set(world.pins()) == set(world.builds)


def test_a_swap_during_the_build_is_built_again_before_build_latest(world):
    _unmeasured(world)
    world.tick(BUILD)
    world.live = LiveRun("run-1115", datetime(2026, 11, 15, 21, 0, tzinfo=UTC))
    world.tick(SECOND_BUILD)
    assert len(world.builds) == 2
    world.tick(AFTER_MIDNIGHT)
    assert set(world.pins()) == {world.builds[-1]}
    assert world.record().index == world.builds[-1]


def test_g_waits_for_metric_reading_only_the_coverage_rows(world):
    saved = _unmeasured(world)
    world.tick(BUILD)
    assert world.metric.reads == 0
    out = world.tick(MEASURE - timedelta(minutes=1))
    assert out["decision"] == "idle" and "waiting for Metric to measure" in out["why"]
    assert world.metric.batch_reads == 0 and world.metric.writes == 0
    assert world.record().status is Status.PENDING and world.record().shadow_at is None
    # Metric measures before its deadline: the next tick ranks G.
    world.metric.coverage = saved
    out = world.tick(MEASURE - timedelta(minutes=1))
    assert out["decision"] == "measurewrite" and world.ranked() == RANKED


def test_g_shadows_then_writes_only_the_rank_fields(world):
    world.tick(BUILD)
    out = world.tick(MEASURE)
    assert out["decision"] == "measurewrite"
    assert world.ranked() == RANKED
    head = world.metric.coverage["metric_headset_total"]
    assert head[STAT_DATE["head"]]["ranked_rate"] == pytest.approx(2 / 4)
    assert head[STAT_DATE["head"]]["indexed_num"] == 3
    assert head[date(2026, 11, 12)]["ranked_num"] is None
    assert world.metric.coverage["metric_randomset_b"][G]["ranked_rate"] == 0.0
    # Row 4 is in the top 10 but not indexed; row 5's keyword does not find a.com/x.
    assert world.metric.is_ranked == {1: True, 2: False, 3: True, 4: False, 5: False,
                                      6: True}
    record = world.record()
    assert record.status is Status.DONE and record.attempts == 0
    assert (record.batch_id, record.live_run, record.index) == (22, LIVE.label,
                                                                world.builds[0])
    assert record.shadow == SHADOW and record.shadow_at == MEASURE
    assert record.tags["head"]["pairs_found"] == 3
    assert record.tags["head"]["pairs_total"] == 5
    assert record.tags["head"]["teams"]["total"]["stat_date"] == "2026-11-17"
    audit = pq.read_table(world.cfg.work_dir / "rank" / "2026-11-16.ranked.parquet")
    assert dict(zip(audit["metric_url_id"].to_pylist(), audit["hit"].to_pylist(),
                    strict=True)) == {1: True, 2: False, 3: True, 4: True, 5: False, 6: True}
    # Each keyword once for the shadow and once for the write, on the pinned index.
    assert world.searched() == [world.builds[0]] * (2 * len(TOP))


def test_the_shadow_is_written_before_metric_measures(world):
    saved = _unmeasured(world)
    world.tick(BUILD)
    out = world.tick(MEASURE)
    assert out["decision"] == "idle" and "waiting for Metric's coverage rows" in out["why"]
    record = world.record()
    assert record.status is Status.PENDING and record.shadow == SHADOW
    assert world.metric.writes == 0
    # Metric's rows appear later; a row dated before the next golden day is G's.
    world.metric.coverage = saved
    world.tick(MEASURE + timedelta(days=3))
    assert world.record().status is Status.DONE and world.ranked() == RANKED
    assert world.record().shadow_at == MEASURE


# Metric measured both tags of G's batch at 07:50, as on Dec 15.
METRIC_DONE = datetime(2026, 11, 16, 7, 50, tzinfo=UTC)


def test_g_is_ranked_as_soon_as_metric_has_measured_every_tag(world, alerts):
    saved = _unmeasured(world)
    world.tick(BUILD)
    out = world.tick(METRIC_DONE - timedelta(minutes=2))
    assert out["decision"] == "idle" and world.metric.batch_reads == 0
    world.metric.coverage = saved
    out = world.tick(METRIC_DONE + timedelta(minutes=2))
    assert out["decision"] == "measurewrite" and world.ranked() == RANKED
    record = world.record()
    assert record.status is Status.DONE and record.written_at == METRIC_DONE + timedelta(
        minutes=2)
    assert record.shadow == SHADOW and world.pins() == {} and alerts == []


def test_a_batch_older_than_g_waits_instead_of_refusing_before_the_deadline(world):
    # A re-measure of the last batch on G, before G's batch is created.
    _old_batch(world)
    world.tick(BUILD)
    out = world.tick(METRIC_DONE)
    assert out["decision"] == "idle" and "waiting for Metric" in out["why"]
    assert world.record().status is Status.PENDING
    out = world.tick(MEASURE)
    assert out["decision"] == "refuse"
    assert "the newest batch 21 was created on 2026-11-01" in world.record().reason


def test_a_named_golden_day_waits_for_metric_before_the_deadline(world):
    # A tick by hand before G's batch exists must not refuse G for good.
    _old_batch(world)
    world.tick(BUILD)
    out = world.tick(METRIC_DONE, golden_day=G)
    assert out["decision"] == "idle" and "waiting for Metric" in out["why"]
    assert world.record().status is Status.PENDING and world.metric.writes == 0


def test_a_tag_metric_has_not_measured_waits_without_reading_the_batch(world):
    for team in ("total", "a", "b"):
        world.metric.coverage[f"metric_headset_{team}"].pop(STAT_DATE["head"])
    world.tick(BUILD)
    out = world.tick(METRIC_DONE)
    assert out["decision"] == "idle" and world.metric.batch_reads == 0
    assert world.metric.writes == 0


def test_counts_that_disagree_before_the_deadline_wait_for_metric(world, alerts):
    # Head re-inserted rows random had counted: random's row is off until measured again.
    _wrong_total(world)
    world.tick(BUILD)
    out = world.tick(METRIC_DONE)
    assert out["decision"] == "idle" and "waiting for Metric to measure again" in out["why"]
    assert world.record().status is Status.PENDING and world.metric.writes == 0
    world.metric.coverage["metric_headset_b"][STAT_DATE["head"]]["total"] = 2
    out = world.tick(METRIC_DONE + timedelta(minutes=30))
    assert out["decision"] == "measurewrite" and world.ranked() == RANKED and alerts == []


def test_counts_that_still_disagree_at_the_deadline_refuse(world):
    _remeasured(world)
    world.tick(BUILD)
    assert world.tick(METRIC_DONE)["decision"] == "idle"
    world.tick(MEASURE)
    assert world.record().status is Status.REFUSED and world.metric.writes == 0


def test_metric_late_past_the_deadline_warns_once(world, alerts):
    saved = _unmeasured(world)
    world.tick(BUILD)
    world.tick(METRIC_DONE)
    assert alerts == []
    out = world.tick(MEASURE)
    assert out["decision"] == "idle" and "waiting for Metric's coverage rows" in out["why"]
    world.tick(MEASURE + timedelta(minutes=2))
    assert len(alerts) == 1 and "golden day 2026-11-16 still waits" in alerts[0]
    world.metric.coverage = saved
    world.tick(MEASURE + timedelta(hours=1))
    assert world.record().status is Status.DONE and len(alerts) == 1


def test_g_keeps_its_index_after_the_next_build(world):
    # Built on G-1, then rebuilt from the same list after G; G still searches its own.
    first = world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    second = world.put_index(datetime(2026, 11, 20, tzinfo=UTC), LIVE.label)
    out = world.tick(datetime(2026, 11, 30, 14, 59, tzinfo=UTC))
    assert out["decision"] == "measurewrite"
    assert world.record().index == first
    assert set(world.searched()) == {first} and second != first


def test_a_head_only_batch_ranks_head(world):
    world.metric.rows[22] = [r for r in ROWS if "random" not in r.tags]
    for team in ("total", "a", "b"):
        world.metric.coverage[f"metric_randomset_{team}"].pop(G)
    world.tick(BUILD)
    world.tick(MEASURE)
    record = world.record()
    assert record.status is Status.DONE
    assert set(record.tags) == set(record.shadow) == {"head"}
    assert world.metric.coverage["metric_headset_total"][STAT_DATE["head"]]["ranked_num"] == 2


def test_golden_rows_with_credential_words_are_ranked_and_written(world):
    # Dec 1's batch held "victoria secret", "trade secret" and URLs with "-token-".
    keyword, url = "victoria secret", "https://b.com/crypto-token-crashes"
    world.metric.rows[22] = [
        dataclasses.replace(r, keyword=keyword if r.keyword == "alpha" else r.keyword,
                            url=url if r.url == "https://b.com/y" else r.url)
        for r in ROWS]
    world.listed = (LISTED - {"https://b.com/y"}) | {canonicalize(url)}
    world.stub.hits[keyword] = world.stub.hits.pop("alpha")
    world.tick(BUILD)
    world.tick(MEASURE)
    record = world.record()
    assert (record.status, record.attempts, record.reason) == (Status.DONE, 0, None)
    assert world.ranked() == RANKED
    snapshot = rankjob.snapshot_path(world.cfg, G).read_text()
    assert keyword in snapshot and url in snapshot


def test_a_done_record_idles(world, alerts):
    world.tick(BUILD)
    world.tick(MEASURE)
    writes = world.metric.writes
    out = world.tick(MEASURE + timedelta(hours=1))
    assert out["decision"] == "idle"
    assert world.metric.writes == writes and alerts == []


def _no_batch(w):
    w.metric.batches = []


def _old_batch(w):
    w.metric.batches = w.metric.batches[:1]
    w.metric.rows[21] = list(ROWS)


def _no_golden_rows(w):
    w.metric.rows[22] = [dataclasses.replace(r, tags=("trending",)) for r in ROWS]


def _late_activation(w):
    w.live = dataclasses.replace(LIVE, activated_at=datetime(2026, 11, 16, 11, 30, tzinfo=UTC))


def _two_rows(w):
    w.metric.coverage["metric_headset_a"][date(2026, 11, 20)] = {"total": 1, "indexed_num": 1}


def _remeasured(w):
    # A later run rewrote is_indexed of one URL after the row was written.
    w.metric.rows[22] = [dataclasses.replace(r, is_indexed=False) if r.id == 2 else r
                         for r in ROWS]


def _wrong_total(w):
    w.metric.coverage["metric_headset_b"][STAT_DATE["head"]]["total"] = 3


def _no_live(w):
    w.live = None


def _no_index(w):
    pass    # no build at all: a scheduled tick does not build on G


@pytest.mark.parametrize("break_it, reason", [
    (_no_batch, "no metric batch was created before 2026-11-17"),
    (_old_batch, "the newest batch 21 was created on 2026-11-01, not on 2026-11-16"),
    (_no_golden_rows, "batch 22 has no head or random rows"),
    (_late_activation, "it is not the list measured on G"),
    (_two_rows, "metric_headset_a has 2 rows dated 2026-11-16 or later"),
    (_remeasured, "metric_headset_total 2026-11-17: total 4 and indexed_num 3"),
    (_wrong_total, "metric_headset_b 2026-11-17: total 3"),
    (_no_live, "selectdb has no live run"),
    (_no_index, "no index of run-1114 was built before 2026-11-16"),
])
def test_refusals_write_nothing_and_stay_refused(world, alerts, break_it, reason):
    if break_it is not _no_index:
        world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    break_it(world)
    out = world.tick(MEASURE)
    assert out["decision"] == "refuse"
    record = world.record()
    assert record.status is Status.REFUSED and reason in record.reason
    assert world.metric.writes == 0 and world.builds == [] and world.pins() == {}
    assert not (world.cfg.work_dir / "rank" / "2026-11-16.ranked.parquet").exists()
    assert world.tick(MEASURE + timedelta(hours=1))["decision"] == "idle"
    assert len(alerts) == 1 and "isel rank: golden day 2026-11-16 ended refused" in alerts[0]


@pytest.mark.parametrize("break_it, reason", [
    (_late_activation, "it is not the list measured on G"),
    (_no_live, "selectdb has no live run"),
    (_no_index, "no index of run-1114 was built before 2026-11-16"),
])
def test_a_scheduled_tick_refuses_nothing_before_the_deadline(world, alerts, break_it, reason):
    # A tick by hand may still fix these until the deadline, so they only warn before it.
    if break_it is not _no_index:
        world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    break_it(world)
    out = world.tick(METRIC_DONE)
    assert out["decision"] == "idle" and reason in out["why"]
    assert world.record().status is Status.PENDING
    world.tick(METRIC_DONE + timedelta(minutes=5))
    assert len(alerts) == 1 and "golden day 2026-11-16 still waits" in alerts[0]
    assert reason in alerts[0]
    assert world.tick(MEASURE)["decision"] == "refuse"
    assert world.record().status is Status.REFUSED and reason in world.record().reason
    assert len(alerts) == 2 and "ended refused" in alerts[1]
    assert world.metric.writes == 0 and world.pins() == {}


def test_a_missed_build_is_built_and_ranked_by_hand_before_the_deadline(world, alerts):
    # Neither G-1 build left an index: the scheduled tick only warns, so one by hand can.
    out = world.tick(METRIC_DONE)
    assert out["decision"] == "idle" and len(alerts) == 1
    out = world.tick(METRIC_DONE + timedelta(minutes=10), golden_day=G)
    assert out["decision"] == "measurewrite" and world.ranked() == RANKED
    record = world.record()
    assert record.status is Status.DONE and record.index == world.builds[0]
    assert len(alerts) == 1


def _built(world):
    world.put_index(BUILD + timedelta(minutes=5), LIVE.label)


@pytest.mark.parametrize("off_by", [1, -1])
def test_a_count_off_by_one_refuses(world, off_by):
    # Metric counts the rows it measured: any difference means the rows changed after.
    _built(world)
    world.metric.coverage["metric_headset_a"][STAT_DATE["head"]]["total"] += off_by
    world.tick(MEASURE)
    record = world.record()
    assert record.status is Status.REFUSED and "metric_headset_a" in record.reason
    assert world.metric.writes == 0


def test_named_golden_day_builds_at_any_time_and_past_a_later_activation(world):
    # A G whose build was missed: by hand, the job builds now and pins that build.
    _late_activation(world)
    out = world.tick(MEASURE + timedelta(days=2), golden_day=G)
    assert out["decision"] == "measurewrite"
    assert world.ranked() == RANKED
    record = world.record()
    assert record.index == world.builds[0] and record.shadow == SHADOW


def test_named_golden_day_still_refuses_mismatched_rows(world):
    _remeasured(world)
    world.tick(MEASURE, golden_day=G)
    assert world.record().status is Status.REFUSED
    assert world.metric.writes == 0 and world.builds == []


def test_dry_run_builds_and_writes_nothing(world):
    index = world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    _late_activation(world)
    out = dry_run(world.cfg, world.ports(Clock(MEASURE)), Clock(MEASURE))
    assert out["would"] == "refuse"
    assert any("not the list measured on G" in p for p in out["problems"])
    assert (out["index"], out["index_fresh"], out["missing_rows"]) == (index, True, [])
    assert out["measured"]["random"]["teams"]["a"]["ranked_num"] == 1
    assert out["shadow"] == SHADOW
    assert world.builds == [] and world.metric.writes == 0
    assert not (world.cfg.work_dir / "rank").exists()


def test_dry_run_without_an_index_reports_instead_of_searching(world):
    # Before the first build the alias names no index, so a search would 404.
    out = dry_run(world.cfg, world.ports(Clock(BUILD)), Clock(BUILD))
    assert (out["would"], out["index"], out["index_fresh"]) == ("build", None, False)
    assert "measured" not in out and "shadow" not in out
    out = dry_run(world.cfg, world.ports(Clock(MEASURE)), Clock(MEASURE))
    assert out["would"] == "refuse"
    assert not world.searched()


def test_rerun_after_a_crash_past_commit_converges(world):
    world.tick(BUILD)
    world.metric.crash_after_commit = True
    first = world.tick(MEASURE)
    assert first["decision"] == "idle" and world.record().status is Status.PENDING
    assert world.record().attempts == 1
    assert world.ranked() == RANKED
    world.tick(MEASURE + timedelta(minutes=10))
    assert world.record().status is Status.DONE
    assert world.ranked() == RANKED
    assert len(world.builds) == 1
    assert world.metric.writes == 2


def test_attempts_end_in_failed(world, alerts):
    def down(*args):
        raise ConnectionError("metricdb down")

    _built(world)
    world.metric.batch_before = down
    for n in range(world.cfg.rank.max_attempts):
        world.tick(MEASURE + timedelta(minutes=10 * n))
    record = world.record()
    assert record.status is Status.FAILED
    assert record.attempts == world.cfg.rank.max_attempts
    assert "metricdb down" in record.reason
    assert world.tick(MEASURE + timedelta(hours=2))["decision"] == "idle"
    assert len(alerts) == 1 and "isel rank: golden day 2026-11-16 ended failed" in alerts[0]
    assert "metricdb down" not in alerts[0]


def test_a_failure_that_names_a_dsn_records_only_the_exception_class(world):
    def down(*args):
        raise ConnectionError("no route to postgresql://isel:hunter2@db:5433/metricdb")

    _built(world)
    world.metric.batch_before = down
    world.tick(MEASURE)
    assert world.record().reason == "ConnectionError"
    assert "hunter2" not in rankjob.record_path(world.cfg, G).read_text()


@pytest.mark.parametrize("outage", [
    psycopg.errors.AdminShutdown("terminating connection due to administrator command"),
    psycopg.errors.IdleSessionTimeout("terminating connection due to idle-session timeout"),
    textindex.TextIndexError("GET /_alias/isel-text: ConnectionRefusedError()"),
    LockBusy("another process holds text_index/build.lock"),
])
def test_an_outage_defers_without_using_an_attempt(world, outage):
    if isinstance(outage, textindex.TextIndexError):
        outage.__cause__ = ConnectionRefusedError()

    def down(*args):
        raise outage

    _built(world)
    world.metric.batch_before = down
    for n in range(world.cfg.rank.max_attempts + 1):
        out = world.tick(MEASURE + timedelta(minutes=10 * n))
        assert out["decision"] == "idle" and out["why"].startswith("deferred")
    record = world.record()
    assert record.status is Status.PENDING and record.attempts == 0
    del world.metric.batch_before
    world.tick(MEASURE + timedelta(hours=1))
    assert world.record().status is Status.DONE
    assert world.ranked() == RANKED


def test_a_failed_build_check_uses_an_attempt(world):
    world.build_error = textindex.TextIndexError("isel-text-x holds 9 docs, expected 10")
    world.tick(BUILD)
    assert world.record().attempts == 1


def test_an_http_error_reply_uses_an_attempt(world):
    # urllib's HTTPError is an OSError; a reply the node repeats is not an outage.
    error = textindex.TextIndexError("PUT /isel-text-x: HTTP 403 cluster_block_exception", 403)
    error.__cause__ = urllib.error.HTTPError("http://127.0.0.1:9200", 403, "Forbidden",
                                             None, None)
    world.build_error = error
    world.tick(BUILD)
    assert world.record().attempts == 1


def test_rank_refuses_a_config_without_the_live_prior(tmp_path):
    path = tmp_path / "overlay.toml"
    path.write_text(f'[run]\nwork_dir = "{tmp_path / "work"}"\n')
    with pytest.raises(SystemExit, match="prior_file"):
        cli_main(["--config", str(BASE), "--config", str(path), "rank", "--once"])


def test_ranked_urls_are_a_subset_of_indexed_ones(base_cfg):
    # Everything is in every top 10; only indexed URLs may count as ranked.
    every = [_doc_id(r.url) for r in ROWS] + [_doc_id("https://c.com/z")]
    ranking = count_ranks(ROWS, lambda kw: every, ["head", "random"], base_cfg.rank)
    for tag, tc in ranking.tags.items():
        for team, c in tc.teams.items():
            assert c.ranked_num == c.indexed_num == MEASURED[(tag, team)][1]


def test_the_shadow_reads_indexed_from_the_list_not_from_metric(base_cfg):
    # Metric has not measured yet: every is_indexed is False, every shard -1.
    unmeasured = [dataclasses.replace(r, is_indexed=False, shard_id=-1) for r in ROWS]
    every = [_doc_id(r.url) for r in ROWS] + [_doc_id("https://c.com/z")]
    out = shadow_counts(unmeasured, LISTED, lambda kw: every, ["head", "random"],
                        base_cfg.rank)
    assert (out["head"]["indexed_num"], out["head"]["ranked_num"]) == (3, 3)
    assert out["random"]["indexed_rate"] == 1.0


def test_record_round_trips(world):
    world.tick(BUILD)
    world.tick(MEASURE)
    record = world.record()
    assert record.shadow and RankRecord.from_json(record.to_json()) == record


def _replace_url(w, row_id, url):
    w.metric.rows[22] = [dataclasses.replace(r, url=url) if r.id == row_id else r
                         for r in w.metric.rows[22]]


def test_g_is_pinned_from_midnight_without_reading_the_batch(world):
    saved = _unmeasured(world)
    world.tick(BUILD)
    out = world.tick(datetime(2026, 11, 16, 0, 10, tzinfo=UTC))
    assert out["decision"] == "idle" and "waiting for Metric" in out["why"]
    assert set(world.pins()) == {world.builds[0]} and world.metric.batch_reads == 0
    assert world.pins()[world.builds[0]]["golden_day"] == G.isoformat()
    assert world.record().index == world.builds[0]
    # Done: the pin goes, so the next G's build may delete the index.
    world.metric.coverage = saved
    world.tick(MEASURE)
    assert world.record().status is Status.DONE and world.pins() == {}


def test_a_refusal_drops_the_pin(world):
    saved = _unmeasured(world)
    world.tick(BUILD)
    world.tick(datetime(2026, 11, 16, 0, 10, tzinfo=UTC))
    world.metric.coverage = saved
    _wrong_total(world)
    world.tick(MEASURE)
    assert world.record().status is Status.REFUSED and world.pins() == {}


def test_an_alias_switch_mid_run_leaves_every_search_on_the_pin(world):
    # A manual text-index-build moves the alias while G counts: G keeps its index.
    world.tick(BUILD)
    first = world.builds[0]
    later = []

    def switch(n):
        if n == 1:
            later.append(world.put_index(MEASURE + timedelta(seconds=1), LIVE.label))

    world.on_search = switch
    world.tick(MEASURE)
    assert world.stub.aliases["isel-text"] == {later[0]}
    assert set(world.searched()) == {first}
    record = world.record()
    assert record.status is Status.DONE and record.index == first
    assert world.ranked() == RANKED


def test_a_pinned_index_that_goes_defers_and_never_falls_back(world):
    # An older build of the same list exists; G must not quietly rank on it.
    world.put_index(BUILD - timedelta(days=7), LIVE.label)
    world.tick(BUILD)
    pin = world.builds[0]

    def drop(n):
        if n == 1:
            world.stub.indices.pop(pin)

    world.on_search = drop
    out = world.tick(MEASURE)
    assert out["decision"] == "idle" and out["why"].startswith("deferred")
    assert "answered 404" in out["why"]
    record = world.record()
    assert record.status is Status.PENDING and record.attempts == 0
    out = world.tick(MEASURE + timedelta(minutes=10))
    assert out["decision"] == "idle" and f"pinned index {pin} is missing" in out["why"]
    assert set(world.searched()) == {pin} and world.metric.writes == 0
    assert world.record().attempts == 0


def test_a_url_replaced_after_the_snapshot_refuses(world):
    # The first write is lost after the snapshot; then a rerun replaces b.com/y with a
    # listed URL of the same team: the counts stay, the rows do not.
    world.tick(BUILD)
    world.metric.write_error = RuntimeError("write lost")
    world.tick(MEASURE)
    record = world.record()
    assert record.status is Status.PENDING and record.attempts == 1
    assert rankjob.snapshot_path(world.cfg, G).exists()
    world.listed.add("https://b.com/y2")
    _replace_url(world, 2, "https://b.com/y2")
    world.tick(MEASURE + timedelta(minutes=10))
    record = world.record()
    assert record.status is Status.REFUSED
    assert "metricdb changed since the snapshot: 1 rows changed" in record.reason
    assert world.metric.writes == 0


def test_a_url_replaced_during_the_searches_is_caught_by_the_write(world):
    # The shadow searches 3 keywords, then the write's searches begin: a rerun lands.
    world.tick(BUILD)
    world.listed.add("https://b.com/y2")

    def rerun(n):
        if n == len(TOP) + 1:
            _replace_url(world, 2, "https://b.com/y2")

    world.on_search = rerun
    world.tick(MEASURE)
    record = world.record()
    assert record.status is Status.PENDING and record.attempts == 1
    assert "SnapshotStale" in record.reason and world.metric.writes == 0
    world.on_search = None
    world.tick(MEASURE + timedelta(minutes=10))
    assert world.record().status is Status.REFUSED and world.metric.writes == 0


def test_rows_inserted_after_the_measurement_wait(world):
    # A rerun inserted row 6 again; Metric has not measured it yet.
    world.tick(BUILD)
    world.metric.rows[22] = [dataclasses.replace(r, is_indexed=False, shard_id=None)
                             if r.id == 6 else r for r in ROWS]
    out = world.tick(MEASURE)
    assert out["decision"] == "idle" and "waiting for Metric to measure 1 rows" in out["why"]
    assert world.record().status is Status.PENDING and world.metric.writes == 0
    world.metric.rows[22] = list(ROWS)
    world.tick(MEASURE + timedelta(minutes=10))
    assert world.record().status is Status.DONE and world.ranked() == RANKED


def test_rows_measured_against_another_list_refuse(world):
    # e.com/q is indexed in Metric, but the live list does not hold it.
    world.tick(BUILD)
    world.listed.discard("https://e.com/q")
    world.tick(MEASURE)
    record = world.record()
    assert record.status is Status.REFUSED
    assert "1 rows' is_indexed disagree with the list of run-1114 (first id 6)" in record.reason
    assert world.metric.writes == 0


def test_the_snapshot_is_what_was_ranked(world):
    world.tick(BUILD)
    world.tick(MEASURE)
    record = world.record()
    saved = rankjob.read_snapshot(world.cfg, G)
    assert saved.rows == tuple(ROWS) and saved.batch_id == 22
    assert saved.coverage["metric_headset_total"] == (
        CoverageRow(STAT_DATE["head"], 4, 3),)
    assert record.snapshot_sha256 == saved.sha256()
    assert rankjob.Snapshot.from_json(saved.to_json()) == saved


def test_dry_run_reports_rows_that_disagree_with_the_list(world):
    world.put_index(BUILD + timedelta(minutes=5), LIVE.label)
    world.listed.discard("https://e.com/q")
    out = dry_run(world.cfg, world.ports(Clock(MEASURE)), Clock(MEASURE))
    assert out["would"] == "refuse" and out["indexed_mismatch_ids"] == [6]
    assert any("disagree with the live list" in p for p in out["problems"])
    assert world.pins() == {} and world.metric.writes == 0


# ---------------------------------------------------------------- crawlerdb text pull


@pytest.fixture
def pulling(world, tmp_path):
    """The world with a crawlerdb text dataset root, as config/text_index/host2.toml sets."""
    world.cfg = replace(world.cfg, "text_index",
                        crawlerdb_text_root=str(tmp_path / "crawlerdb_text"))
    return world


def _dataset_of(w, run, complete=True):
    atomic_write_json(Path(w.cfg.text_index.crawlerdb_text_root) / textindex.PULL_RECORD,
                      {"prior_run": run, "started_at": PULL.isoformat(), "complete": complete})


def test_g_minus_1_pulls_for_the_live_list_then_builds_on_time(pulling):
    w = pulling
    assert w.tick(PULL - timedelta(minutes=1))["golden_day"] == "2026-11-01"
    assert w.pulls == []
    w.metric.reads = 0     # that tick read 11-01's batch
    out = w.tick(PULL)
    assert out["decision"] == "pull" and w.pulls == [BUILD]
    record = w.record()
    assert record.pull["run"] == LIVE.label and record.pull["status"] == "done"
    assert record.pull["docs_found"] == 2 and record.attempts == 0
    # Pulled: the job waits for the build time, then builds once; no metricdb read.
    out = w.tick(PULL + timedelta(minutes=10))
    assert out["decision"] == "idle" and "builds from" in out["why"]
    w.tick(BUILD)
    assert len(w.builds) == 1 and len(w.pulls) == 1 and w.metric.reads == 0


@pytest.mark.parametrize("dataset_run, pulls", [
    (LIVE.label, 0),     # pulled for the live list already (no new list)
    ("run-1030", 1),     # the list before the swap
    (None, 1),           # no pull record: a dataset pulled by hand before records
])
def test_pulls_unless_the_dataset_holds_the_live_list(pulling, dataset_run, pulls):
    if dataset_run is not None:
        _dataset_of(pulling, dataset_run)
    pulling.tick(PULL + timedelta(minutes=5))
    assert len(pulling.pulls) == pulls


def test_no_pull_without_a_dataset_root(world):
    world.tick(PULL)
    assert world.pulls == [] and world.record().pull is None


def test_a_failed_pull_uses_no_attempt_and_never_stops_the_build(pulling):
    w = pulling
    w.pull_error = textindex.TextIndexError("dims/split_hosts.parquet is missing")
    w.tick(PULL)
    record = w.record()
    assert record.status is Status.PENDING and record.attempts == 0
    assert record.pull["status"] == "failed" and "split_hosts" in record.pull["reason"]
    # Not tried again for the same list; the build runs on the dataset it has.
    w.tick(PULL + timedelta(minutes=10))
    assert len(w.pulls) == 1
    w.tick(BUILD)
    assert len(w.builds) == 1 and w.record().pull["status"] == "failed"


@pytest.mark.parametrize("outage", [
    LockBusy("refresh holds the work dir lock"),
    pytest.param("window", id="read-window-closed"),
])
def test_a_pull_that_cannot_run_defers_until_the_build(pulling, outage):
    from isel.crawlerdbtext import ReadWindowClosed

    w = pulling
    w.pull_error = ReadWindowClosed("no lookup fits") if outage == "window" else outage
    for n in range(w.cfg.rank.max_attempts + 1):
        out = w.tick(PULL + timedelta(minutes=10 * n))
        assert out["decision"] == "idle" and out["why"].startswith("deferred")
    assert w.record().attempts == 0 and w.record().pull is None
    # At the build time the job builds on the older dataset and says so.
    w.tick(BUILD)
    record = w.record()
    assert len(w.builds) == 1
    assert record.pull["status"] == "skipped" and record.pull["run"] == LIVE.label
    assert "deferred" in record.pull["reason"] and record.pull["dataset_run"] is None


def test_a_swap_after_the_pull_pulls_the_new_list_before_the_build(pulling):
    w = pulling
    w.tick(PULL)
    w.live = LiveRun("run-1115", datetime(2026, 11, 15, 15, 30, tzinfo=UTC))
    w.tick(PULL + timedelta(minutes=40))
    assert len(w.pulls) == 2 and w.record().pull["run"] == "run-1115"
    w.tick(BUILD)
    assert len(w.builds) == 1 and len(w.pulls) == 2


def test_a_named_golden_day_builds_without_pulling(pulling):
    pulling.tick(datetime(2026, 11, 20, tzinfo=UTC), golden_day=G)
    assert pulling.pulls == [] and len(pulling.builds) == 1


def test_dry_run_reports_the_pull_without_pulling(pulling):
    _dataset_of(pulling, "run-1030")
    out = dry_run(pulling.cfg, pulling.ports(Clock(PULL)), Clock(PULL))
    assert out["would"] == "pull"
    assert out["crawlerdb_text"] == {"dataset_run": "run-1030", "dataset_complete": True,
                                     "pull_due": True, "pull": None}
    assert pulling.pulls == []


def test_a_record_with_a_pull_round_trips_and_an_older_one_loads(pulling):
    pulling.tick(PULL)
    record = pulling.record()
    assert record.pull and RankRecord.from_json(record.to_json()) == record
    old = record.to_json()
    del old["pull"]
    assert RankRecord.from_json(old).pull is None


# ---------------------------------------------------------------- resumable pulls, pre-pull

NEXT_G = date(2026, 12, 1)
NEXT_PULL = datetime(2026, 11, 30, 15, 0, tzinfo=UTC)    # the next G-1 at rank.pull_start
NEXT_BUILD = datetime(2026, 11, 30, 17, 30, tzinfo=UTC)
FREE_DAY = datetime(2026, 11, 20, 3, 0, tzinfo=UTC)      # no guard day


def _done(w):
    """Runs G to its write, as the job does on G."""
    w.tick(BUILD)
    w.tick(MEASURE)
    assert w.record().status is Status.DONE
    w.metric.reads = 0


def test_a_pull_that_stopped_early_goes_on_until_it_is_complete(pulling):
    w = pulling
    w.pull_complete = False
    assert w.tick(PULL)["decision"] == "pull"
    assert w.tick(PULL + timedelta(minutes=10))["decision"] == "pull"
    w.pull_complete = True
    assert w.tick(PULL + timedelta(minutes=20))["decision"] == "pull"
    out = w.tick(PULL + timedelta(minutes=30))
    assert out["decision"] == "idle" and "builds from" in out["why"]
    assert w.pulls == [BUILD] * 3 and w.record().pull["complete"] is True


def test_a_pull_still_incomplete_at_the_build_keeps_its_record(pulling):
    w = pulling
    w.pull_complete = False
    w.tick(PULL)
    w.tick(BUILD)
    record = w.record()
    assert len(w.builds) == 1
    assert (record.pull["status"], record.pull["complete"], record.pull["stop_reason"]) == (
        "done", False, "deadline")


def test_once_g_is_done_the_job_prepulls_for_the_next_g(pulling):
    w = pulling
    _done(w)
    before = w.record()
    out = w.tick(FREE_DAY)
    assert (out["golden_day"], out["decision"]) == (NEXT_G.isoformat(), "pull")
    # A pre-pull ends by the next G-1's pull time and reads no metricdb.
    assert w.pulls == [NEXT_PULL] and w.metric.reads == 0
    assert w.record(NEXT_G).pull["status"] == "done"
    assert w.record(NEXT_G).status is Status.PENDING and w.record() == before
    # Complete for the live list: nothing more until the next G-1.
    out = w.tick(FREE_DAY + timedelta(minutes=10))
    assert out["decision"] == "idle" and "works from" in out["why"]
    assert len(w.pulls) == 1


def test_a_swap_on_the_next_g_minus_1_pulls_only_at_its_pull_time(pulling):
    # The delta lane swaps a derived run in on G-1 before the pull time.
    w = pulling
    _done(w)
    w.tick(FREE_DAY)
    w.live = LiveRun("run-delta", NEXT_PULL - timedelta(hours=1, minutes=30))
    out = w.tick(NEXT_PULL - timedelta(minutes=30))
    assert out["decision"] == "idle" and len(w.pulls) == 1
    out = w.tick(NEXT_PULL)
    assert out["decision"] == "pull" and w.pulls[-1] == NEXT_BUILD
    assert w.record(NEXT_G).pull["run"] == "run-delta"


@pytest.mark.parametrize("case", ["guard_day", "just_activated", "no_activation",
                                  "dataset_complete", "prepull_off", "g_pending",
                                  "publish_lane_window", "dry_run_lane_window"])
def test_no_prepull(pulling, case):
    w = pulling
    now = FREE_DAY
    if case != "g_pending":
        _done(w)
    if case == "guard_day":
        now = MEASURE + timedelta(hours=1)
    elif case == "just_activated":
        w.live = LiveRun("run-1120", FREE_DAY - timedelta(hours=2))
    elif case == "no_activation":
        w.live = LiveRun("run-1120", None)
    elif case == "dataset_complete":
        _dataset_of(w, LIVE.label)
    elif case == "prepull_off":
        w.cfg = replace(w.cfg, "rank", prepull=False)
    elif case.endswith("_lane_window"):
        w.cfg = replace(w.cfg, "delta", mode=case.removesuffix("_lane_window"))
        now = _lane_at(w.cfg, w.cfg.delta.scan_start)
    out = w.tick(now)
    assert w.pulls == []
    # The job moves on to the next G only when G is final and pre-pulls are on.
    stays = case in ("g_pending", "prepull_off")
    assert out["golden_day"] == (G if stays else NEXT_G).isoformat()


def test_a_failed_prepull_waits_and_leaves_g_minus_1_its_pull(pulling):
    w = pulling
    _done(w)
    w.pull_error = textindex.TextIndexError("dims/split_hosts.parquet is missing")
    w.tick(FREE_DAY)
    record = w.record(NEXT_G)
    assert (record.pull["status"], record.attempts, record.status) == (
        rankjob.PREPULL_FAILED, 0, Status.PENDING)
    # The next pre-pull of the same list waits rank.prepull_after_h.
    wait = timedelta(hours=w.cfg.rank.prepull_after_h)
    w.tick(FREE_DAY + wait - timedelta(minutes=10))
    assert len(w.pulls) == 1
    w.tick(FREE_DAY + wait)
    assert len(w.pulls) == 2
    # Still failing on G-1: the pull at its pull time runs all the same.
    out = w.tick(NEXT_PULL)
    assert out["decision"] == "pull" and w.pulls[-1] == NEXT_BUILD
    assert w.record(NEXT_G).pull["status"] == "failed"


def test_a_failed_prepull_does_not_hold_back_a_new_list(pulling):
    w = pulling
    _done(w)
    w.pull_error = textindex.TextIndexError("dims/split_hosts.parquet is missing")
    w.tick(FREE_DAY)
    w.pull_error = None
    w.live = LiveRun("run-1120", FREE_DAY - timedelta(hours=7))
    w.tick(FREE_DAY + timedelta(minutes=10))
    assert len(w.pulls) == 2 and w.record(NEXT_G).pull["run"] == "run-1120"


def test_errors_in_prepull_ticks_never_fail_the_next_g(pulling):
    w = pulling
    _done(w)
    ports = w.ports

    def boom():
        raise psycopg.OperationalError("selectdb: relation model_runs does not exist")

    w.ports = lambda clock: dataclasses.replace(ports(clock), live_run=boom)
    for n in range(w.cfg.rank.max_attempts + 2):
        out = w.tick(FREE_DAY + timedelta(minutes=10 * n))
        assert out["decision"] == "idle" and out["why"].startswith("early tick deferred")
    record = w.record(NEXT_G)
    assert (record.status, record.attempts, record.pull) == (Status.PENDING, 0, None)
    # G-1 works as if nothing happened.
    w.ports = ports
    assert w.tick(NEXT_PULL)["decision"] == "pull"


def test_a_prepull_that_cannot_run_defers_without_an_attempt(pulling):
    from isel.crawlerdbtext import ReadWindowClosed

    w = pulling
    _done(w)
    w.pull_error = ReadWindowClosed("no lookup fits")
    out = w.tick(FREE_DAY)
    assert out["decision"] == "idle" and out["why"].startswith("early tick deferred")
    assert w.record(NEXT_G).attempts == 0 and w.record(NEXT_G).pull is None


def test_dry_run_after_g_reports_the_prepull(pulling):
    _done(pulling)
    out = dry_run(pulling.cfg, pulling.ports(Clock(FREE_DAY)), Clock(FREE_DAY))
    # It reports G itself, and the pre-pull a tick would run for the next G.
    assert out["golden_day"] == G.isoformat()
    assert (out["prepull"]["golden_day"], out["prepull"]["due"]) == (NEXT_G.isoformat(), True)
    assert pulling.pulls == []


def _lane_at(cfg, hhmm: str) -> datetime:
    from isel.delta import _at

    return _at((NEXT_PULL - timedelta(hours=12)).date(), hhmm)


@pytest.mark.parametrize(("mode", "hhmm", "until"), [
    ("off", "09:10", None), ("dry_run", "09:09", "09:10"), ("dry_run", "14:30", None),
    ("publish", "09:09", "09:10"), ("publish", "14:30", None)])
def test_the_delta_lane_day_prepulls_outside_the_lane_window(pulling, mode, hhmm, until):
    """A pre-pull before a running lane's scan_start ends there, the others at G-1's
    pull time: a list swapped in on G-2 still pre-pulls on G-1 morning."""
    w = pulling
    _done(w)
    w.cfg = replace(w.cfg, "delta", mode=mode)
    end = _lane_at(w.cfg, until) if until else NEXT_PULL
    assert w.tick(_lane_at(w.cfg, hhmm))["decision"] == "pull" and w.pulls == [end]


# ---------------------------------------------------------------- the learned re-ranking


def _ltr(w, mode="on", bundles=(LINKS, HIST)):
    w.cfg = replace(w.cfg, "ltr", mode=mode, bundles=list(bundles))


@pytest.fixture
def ltr_world(world):
    _ltr(world)
    _built(world)
    return world


def _head(counts):
    return counts["head"]["teams"]["total"]["ranked_num"]


def test_ltr_on_writes_the_re_ranking_and_records_the_formula(ltr_world):
    w = ltr_world
    assert w.tick(MEASURE)["decision"] == "measurewrite"
    assert w.ranked() == LTR_RANKED
    assert w.metric.is_ranked == {1: True, 2: True, 3: True, 4: False, 5: False, 6: False}
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert record.shadow["head"]["ranked_num"] == 3 and _head(record.tags) == 3
    assert (record.ltr["official"], record.ltr["failed"], record.ltr["candidates"]) == (
        LINKS, {}, 9)
    compared = record.ltr["compared"]
    assert compared["scorer"] == rankjob.FORMULA
    assert compared["shadow"] == SHADOW and _head(compared["tags"]) == RANKED["head", "total"]
    # The shadow and the write share one ranking of the batch by each scorer.
    assert w.reranks == [LINKS] and len(w.searched()) == len(TOP)
    assert RankRecord.from_json(record.to_json()) == record


def test_without_ltr_g_leaves_no_trace_of_it(world):
    _built(world)
    world.tick(MEASURE)
    assert world.record().ltr is None and world.reranks == []
    assert not rankjob.tops_path(world.cfg, G).exists()


@pytest.mark.parametrize(("error", "reason"), [
    (RuntimeError("no finished export"), "RuntimeError: no finished export"),
    # A bundle file the service cannot read is no outage: G does not wait for give_up_h.
    (PermissionError(13, "Permission denied"), "PermissionError: [Errno 13] Permission denied"),
])
def test_a_bundle_that_fails_passes_the_whole_batch_to_the_next(ltr_world, error, reason):
    w = ltr_world
    w.rerank_errors = {LINKS: error}
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [LINKS, HIST] and w.ranked() == LTR_RANKED
    assert record.ltr["official"] == HIST
    assert record.ltr["failed"] == {LINKS: reason}


@pytest.mark.parametrize(("case", "text"), [
    ("none", None),
    ("links fails", f"on {HIST} (failed: {LINKS}, refused: none)"),
    ("every one fails", f"on formula (failed: {LINKS}, {HIST}, refused: none)"),
    ("decision refused", f"on {LINKS} (failed: none, refused: auto)")])
def test_a_bundle_that_fails_or_a_refused_decision_alerts_with_names_only(ltr_world, alerts,
                                                                           case, text):
    w = ltr_world
    secret = RuntimeError("password=hunter2")
    if case == "links fails":
        w.rerank_errors = {LINKS: secret}
    elif case == "every one fails":
        w.rerank_errors = {LINKS: secret, HIST: secret}
    elif case == "decision refused":
        _auto(w, trained_on=[22])
    w.tick(MEASURE)
    w.tick(MEASURE + timedelta(minutes=10))
    assert w.record().status is Status.DONE
    assert alerts == ([] if text is None else [f"isel rank ltr: golden day {G} ended {text}"])


def test_when_every_bundle_fails_the_whole_batch_keeps_the_formula(ltr_world):
    w = ltr_world
    w.rerank_errors = {LINKS: textindex.TextIndexError("HTTP 400", 400), HIST: MemoryError()}
    w.tick(MEASURE)
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert w.ranked() == RANKED and record.shadow == SHADOW
    assert record.ltr["official"] == rankjob.FORMULA and set(record.ltr["failed"]) == {LINKS, HIST}
    assert "compared" not in record.ltr


def _no_answer():
    error = textindex.TextIndexError("POST /i/_msearch: TimeoutError()")
    error.__cause__ = TimeoutError()
    return error


@pytest.mark.parametrize("outage", [_no_answer(),
                                    textindex.TextIndexError("msearch: rejected", 429)])
def test_an_outage_of_the_re_ranking_defers_g_until_give_up(ltr_world, outage):
    w = ltr_world
    w.rerank_errors = {LINKS: outage}
    for n in range(w.cfg.rank.max_attempts + 1):
        out = w.tick(MEASURE + timedelta(minutes=10 * n))
        assert out["decision"] == "idle" and out["why"].startswith("deferred")
    assert (w.record().status, w.record().attempts) == (Status.PENDING, 0)
    assert w.metric.writes == 0 and set(w.reranks) == {LINKS}
    # Past the deadline the outage counts as a failure: the next bundle ranks G.
    w.tick(MEASURE + timedelta(hours=w.cfg.ltr.give_up_h))
    assert w.record().status is Status.DONE and w.record().ltr["official"] == HIST


def test_a_refresh_step_on_the_export_defers_g_then_leaves_the_inlinks_out(ltr_world):
    w = ltr_world
    w.links_error = LockBusy("a refresh step")
    for n in range(w.cfg.rank.max_attempts + 1):
        out = w.tick(MEASURE + timedelta(minutes=10 * n))
        assert out["decision"] == "idle" and out["why"].startswith("deferred")
    assert (w.record().status, w.record().attempts, w.reranks) == (Status.PENDING, 0, [])
    # Past give_up the candidates go without inlinks: only the bundle that needs them fails.
    w.tick(MEASURE + timedelta(hours=w.cfg.ltr.give_up_h))
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert record.ltr["official"] == HIST and w.ranked() == LTR_RANKED
    assert "a refresh step held the work lock" in record.ltr["failed"][LINKS]


@pytest.mark.parametrize(("error", "why"), [
    (duckdb.IOException("No files found that match the pattern"), "IOException"),
    (OSError(5, "Input/output error"), "OSError")])
def test_an_export_that_cannot_be_read_fails_only_the_bundles_that_need_it(ltr_world, error,
                                                                          why):
    w = ltr_world
    w.links_error = error
    w.tick(MEASURE)
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert record.ltr["official"] == HIST and w.reranks == [LINKS, HIST]
    assert f"the export cannot be read ({why})" in record.ltr["failed"][LINKS]
    assert ltr.read_rows(rankjob.ltr_rows_path(w.cfg, G)).links is None


def test_rows_that_cannot_be_saved_still_rank_g(ltr_world, monkeypatch):
    w = ltr_world

    def save_rows(path, rows):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(ltr, "save_rows", save_rows)
    w.tick(MEASURE)
    record = w.record()
    assert record.status is Status.DONE and record.ltr["official"] == LINKS
    assert record.ltr["rows_unsaved"] == "OSError" and w.ranked() == LTR_RANKED
    assert not rankjob.ltr_rows_path(w.cfg, G).exists()


def test_an_outage_that_ends_leaves_g_on_the_best_bundle(ltr_world):
    w = ltr_world
    w.links_error = LockBusy("a refresh step")
    w.tick(MEASURE)
    w.links_error = None
    w.tick(MEASURE + timedelta(minutes=10))
    assert w.record().ltr["official"] == LINKS and w.ranked() == LTR_RANKED


def test_an_error_of_the_formula_uses_an_attempt_with_ltr_on_too(ltr_world):
    w = ltr_world
    w.stub.fail = ["_search"]
    w.tick(MEASURE)
    assert w.record().attempts == 1 and w.reranks == [] and w.metric.writes == 0


def test_a_replay_past_commit_writes_the_saved_ranking_whatever_changed_since(ltr_world):
    w = ltr_world
    w.metric.crash_after_commit = True
    w.tick(MEASURE)
    assert w.record().status is Status.PENDING and w.ranked() == LTR_RANKED
    searches = len(w.searched())
    _ltr(w, "off", [])
    w.rerank_errors = {LINKS: RuntimeError("the bundle is gone")}
    w.tick(MEASURE + timedelta(minutes=10))
    record = w.record()
    assert record.status is Status.DONE and record.ltr["official"] == LINKS
    assert w.ranked() == LTR_RANKED and w.metric.writes == 2
    assert len(w.searched()) == searches and w.reranks == [LINKS]


def test_saved_tops_of_other_keywords_or_another_index_are_made_again(ltr_world):
    w = ltr_world
    index, = w.stub.indices
    keywords = {kw: ["1"] for kw in TOP}
    for tops in (rankjob.Tops(index, {"formula": {"alpha": ["1"]}, LINKS: {"alpha": ["1"]}}, LINKS),
                 rankjob.Tops("isel-text-old", {"formula": keywords, LINKS: keywords}, LINKS)):
        rankjob.save_tops(w.cfg, G, tops)
        assert rankjob.read_tops(w.cfg, G) == tops
        (w.cfg.work_dir / "rank" / f"{G}.json").unlink(missing_ok=True)
        (w.cfg.work_dir / "rank" / f"{G}.snapshot.json").unlink(missing_ok=True)
        w.tick(MEASURE)
        assert w.record().status is Status.DONE and w.ranked() == LTR_RANKED
        assert rankjob.read_tops(w.cfg, G).index == index


def test_an_outage_keeps_the_formulas_ranking(ltr_world):
    # The node restarts during the re-ranking and answers 503 for a while after it. The
    # formula already ranked the batch, so no search of it can use up G's attempts.
    w = ltr_world
    w.rerank_errors = {LINKS: _no_answer()}
    w.tick(MEASURE)
    assert rankjob.read_tops(w.cfg, G).official is None and len(w.searched()) == len(TOP)
    w.stub.failed_shards = 1
    w.rerank_errors = dict.fromkeys((LINKS, HIST), textindex.TextIndexError("no shard", 503))
    for n in range(1, w.cfg.rank.max_attempts + 2):
        w.tick(MEASURE + timedelta(minutes=10 * n))
    assert (w.record().status, w.record().attempts) == (Status.PENDING, 0)
    w.tick(MEASURE + timedelta(hours=w.cfg.ltr.give_up_h))
    assert w.record().status is Status.DONE and w.ranked() == RANKED
    assert len(w.searched()) == len(TOP)


def test_a_bundle_that_kills_the_process_is_passed_over(ltr_world):
    w = ltr_world

    def killed():
        if w.reranks[-1] == LINKS:
            raise KeyboardInterrupt      # like an OOM kill: no `except Exception` sees it

    w.on_rerank = killed
    for n in range(w.cfg.rank.max_attempts):
        with pytest.raises(KeyboardInterrupt):
            w.tick(MEASURE + timedelta(minutes=10 * n))
        # An outage in between ends a re-ranking, so it is not counted as a death.
        w.on_rerank, w.rerank_errors = None, {LINKS: _no_answer()}
        if n + 1 < w.cfg.rank.max_attempts:
            w.tick(MEASURE + timedelta(minutes=10 * n + 5))
        assert rankjob.read_tops(w.cfg, G).unfinished == {LINKS: n + 1}
        w.on_rerank, w.rerank_errors = killed, {}
    w.tick(MEASURE + timedelta(hours=1))
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert record.ltr["official"] == HIST
    assert record.ltr["failed"] == {LINKS: "3 processes ended during its re-ranking"}


def _late_keyword(w, row_id, keyword):
    """Metric adds a measured head row of `keyword`, whose URL is on no list."""
    w.metric.rows[22] = [*w.metric.rows[22],
                         _row(row_id, keyword, ["head"], f"https://g.com/{row_id}", False, 7)]
    w.metric.is_ranked[row_id] = None
    for team in ("total", "a"):
        w.metric.coverage[f"metric_headset_{team}"][STAT_DATE["head"]]["total"] += 1


def test_the_snapshot_is_saved_only_after_the_re_ranking(ltr_world, monkeypatch):
    # A keyword arrives during the first re-ranking, and a row of it during the second.
    w = ltr_world
    monkeypatch.setitem(LTR_TOP, "delta", [])
    late = [lambda: _late_keyword(w, 7, "delta"), lambda: _late_keyword(w, 8, "delta")]

    def metric_changes():
        assert rankjob.read_snapshot(w.cfg, G) is None
        if late:
            late.pop(0)()

    w.on_rerank = metric_changes
    w.tick(MEASURE)
    assert w.record().status is Status.DONE and w.reranks == [LINKS, LINKS]
    assert w.ranked() == LTR_RANKED and w.metric.is_ranked[8] is False


def test_a_write_that_began_with_the_formula_keeps_it(ltr_world):
    w = ltr_world
    _ltr(w, "off", [])
    w.metric.crash_after_commit = True
    w.tick(MEASURE)
    assert w.record().status is Status.PENDING and w.ranked() == RANKED
    _ltr(w)
    w.tick(MEASURE + timedelta(minutes=10))
    assert w.record().status is Status.DONE and w.ranked() == RANKED and w.reranks == []


def test_a_re_ranking_without_every_keyword_is_a_failure(ltr_world):
    w = ltr_world
    ports = w.ports

    def short(clock):
        real = ports(clock)

        def rerank(bundle, rows):
            top, facts = real.rerank(bundle, rows)
            return ({"alpha": top["alpha"]} if bundle == LINKS else top), facts

        return dataclasses.replace(real, rerank=rerank)

    w.ports = short
    w.tick(MEASURE)
    assert w.record().ltr["official"] == HIST
    assert w.record().ltr["failed"] == {LINKS: f"RankError: {LINKS} ranked 1 of 3 keywords"}


def test_damaged_tops_stop_g_instead_of_ranking_it_again(ltr_world):
    w = ltr_world
    rankjob.tops_path(w.cfg, G).parent.mkdir(parents=True, exist_ok=True)
    rankjob.tops_path(w.cfg, G).write_bytes(b"PAR1")
    w.tick(MEASURE)
    assert w.record().attempts == 1 and w.reranks == [] and w.metric.writes == 0


def test_rows_that_metric_changes_during_the_re_ranking_are_read_again(ltr_world):
    # The snapshot must hold what Metric has now: an older one would refuse G for good.
    w = ltr_world

    def metric_finishes():
        w.metric.rows[22] = [*ROWS, _row(7, "beta", ["head"], "https://g.com/new", False, 7)]
        w.metric.is_ranked[7] = None
        for team in ("total", "a"):
            w.metric.coverage[f"metric_headset_{team}"][STAT_DATE["head"]]["total"] += 1

    w.on_rerank = metric_finishes
    w.tick(MEASURE)
    assert w.record().status is Status.DONE and w.ranked() == LTR_RANKED
    assert w.metric.is_ranked[7] is False


def test_a_keyword_back_after_a_bundle_ranked_without_it_is_ranked_again(ltr_world):
    # Before Metric's coverage rows, a bundle defers on a draft of every keyword, then
    # ranks while gamma's rows are gone. Gamma comes back: the saved tops miss it.
    w = ltr_world
    saved = w.metric.coverage
    w.metric.coverage = {t: {d: r for d, r in rows.items() if d < G}
                         for t, rows in saved.items()}
    w.links_error = LockBusy("a refresh step")
    w.tick(MEASURE)
    assert set(rankjob.read_tops(w.cfg, G).ranked[rankjob.FORMULA]) == set(TOP)
    w.links_error = None
    w.metric.rows[22] = [r for r in ROWS if r.keyword != "gamma"]
    w.tick(MEASURE + timedelta(minutes=10))
    assert set(rankjob.read_tops(w.cfg, G).ranked[LINKS]) == {"alpha", "beta"}
    w.metric.rows[22], w.metric.coverage = list(ROWS), saved
    w.tick(MEASURE + timedelta(minutes=20))
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert record.ltr["official"] == LINKS and w.ranked() == LTR_RANKED


def _manifest(w, run=LIVE.label, snapshot_at="2026-11-14T02:15:00+00:00"):
    atomic_write_json(w.cfg.work_dir / "full" / "selection" / f"run={run}" / "_MANIFEST.json",
                      {"snapshot_at": snapshot_at})


def test_the_re_ranking_saves_g_s_candidates_once_with_where_they_came_from(ltr_world):
    w = ltr_world
    _manifest(w)
    w.rerank_errors = {LINKS: RuntimeError("the bundle is gone")}
    w.tick(MEASURE)
    assert w.record().ltr["official"] == HIST and w.reranks == [LINKS, HIST]
    # One collection serves every bundle.
    batch = w.metric.batches[-1]
    assert w.collects == [(w.record().index, sorted(TOP), batch.created_at)]
    rows = ltr.read_rows(rankjob.ltr_rows_path(w.cfg, G))
    m = rows.meta
    assert (m["golden_day"], m["batch_id"], m["batch_created_at"]) == (
        G.isoformat(), 22, batch.created_at.isoformat())
    assert m["index_started_at"] == (BUILD + timedelta(minutes=5)).isoformat()
    assert (m["prior_run"], m["list_snapshot_at"]) == (LIVE.label, "2026-11-14T02:15:00+00:00")
    assert m["formula"] == {kw: rankjob.read_tops(w.cfg, G).ranked[rankjob.FORMULA][kw]
                            for kw in TOP}


def test_saved_candidates_are_not_collected_again(ltr_world):
    w = ltr_world

    def killed():
        w.on_rerank = None
        raise KeyboardInterrupt          # the process dies after the collection

    w.on_rerank = killed
    with pytest.raises(KeyboardInterrupt):
        w.tick(MEASURE)
    w.tick(MEASURE + timedelta(minutes=10))
    assert w.record().ltr["official"] == LINKS and len(w.collects) == 1


def test_an_unreadable_list_manifest_still_ranks_g(ltr_world):
    w = ltr_world
    path = w.cfg.work_dir / "full" / "selection" / f"run={LIVE.label}" / "_MANIFEST.json"
    path.parent.mkdir(parents=True)
    path.write_text("{not json")
    w.tick(MEASURE)
    assert w.record().status is Status.DONE and w.record().ltr["official"] == LINKS
    # The rows only teach no later bundle: `provenance` leaves them out.
    assert ltr.read_rows(rankjob.ltr_rows_path(w.cfg, G)).meta["list_snapshot_at"] is None


def test_a_dry_run_saves_no_candidates(ltr_world):
    w = ltr_world
    dry_run(w.cfg, w.ports(Clock(MEASURE)), Clock(MEASURE))
    assert len(w.collects) == 1 and not rankjob.ltr_rows_path(w.cfg, G).exists()


def _auto(w, **decision):
    w.cfg = replace(w.cfg, "ltr", auto=dataclasses.replace(w.cfg.ltr.auto, enabled=True))
    if decision:
        atomic_write_json(rankjob.ltr_decision_path(w.cfg, decision.pop("day", G)), {
            "golden_day": G.isoformat(), "adopted": True, "bundle": AUTO, "why": None,
            "trained_on": [20, 21], "trained_at": "2026-11-15T03:20:00+00:00", **decision})


def test_the_bundle_adopted_for_g_ranks_it_first(ltr_world):
    w = ltr_world
    _auto(w, trained_on=[21])
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [AUTO] and record.ltr["official"] == AUTO and w.ranked() == LTR_RANKED
    assert (record.ltr["auto"]["bundle"], record.ltr["auto"]["trained_on"]) == (AUTO, [21])


def test_an_adopted_bundle_ranks_g_as_soon_as_metric_has_measured(ltr_world):
    # Hours before G's deadline: the bundle ranks G then, and G's candidates are saved
    # for the next G's training.
    w = ltr_world
    _auto(w, trained_on=[21])
    saved = _unmeasured(w)
    assert w.tick(METRIC_DONE - timedelta(minutes=5))["decision"] == "idle"
    assert w.reranks == [] and not rankjob.ltr_rows_path(w.cfg, G).exists()
    w.metric.coverage = saved
    assert w.tick(METRIC_DONE)["decision"] == "measurewrite"
    record = w.record()
    assert record.written_at == METRIC_DONE and record.ltr["official"] == AUTO
    assert w.ranked() == LTR_RANKED and rankjob.ltr_rows_path(w.cfg, G).exists()


@pytest.mark.parametrize(("decision", "refused"), [
    ({"trained_on": [21, 22]}, "trained on batch 22, the one G measures"),
    ({"trained_at": "2026-11-16T00:00:00+00:00"}, "after G began"),
    ({"golden_day": "2026-11-01"}, "the decision is for 2026-11-01")])
def test_an_adopted_bundle_that_could_know_g_is_passed_over(ltr_world, decision, refused):
    w = ltr_world
    _auto(w, **decision)
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [LINKS] and record.ltr["official"] == LINKS
    assert refused in record.ltr["auto"]["refused"]


@pytest.mark.parametrize("damage", ["no trained_at", "not json"])
def test_a_decision_that_cannot_be_used_leaves_g_to_the_config_s_bundles(ltr_world, damage):
    w = ltr_world
    _auto(w, trained_on=[21])
    path = rankjob.ltr_decision_path(w.cfg, G)
    if damage == "not json":
        path.write_text('{"adopted": tr')
    else:
        path.write_text(path.read_text().replace('"trained_at"', '"trained"'))
    w.tick(MEASURE)
    record = w.record()
    assert (record.status, record.attempts) == (Status.DONE, 0)
    assert w.reranks == [LINKS] and record.ltr["official"] == LINKS
    assert record.ltr["auto"]["refused"].startswith("the decision cannot be used")


def test_without_an_adopted_bundle_g_uses_the_config_s(ltr_world):
    w = ltr_world
    _auto(w, adopted=False, bundle=None, why="1 usable batches")
    w.tick(MEASURE)
    assert w.reranks == [LINKS] and w.record().ltr["auto"]["why"] == "1 usable batches"
    assert "champion" not in w.record().ltr


CHAMP = "20261101-00000000cccc"     # the bundle adopted for the G before, 2026-11-01


def _champion(w, **decision):
    _auto(w, **{"day": date(2026, 11, 1), "golden_day": "2026-11-01", "bundle": CHAMP,
                "trained_on": [19, 20], "trained_at": "2026-10-31T03:20:00+00:00", **decision})


@pytest.mark.parametrize("own", [None, {"adopted": False, "bundle": None, "why": "lost"}])
def test_the_champion_ranks_g_when_g_s_training_adopted_nothing(ltr_world, own):
    w = ltr_world
    _champion(w)
    if own is not None:
        _auto(w, **own)
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [CHAMP] and record.ltr["official"] == CHAMP
    assert record.ltr["champion"] == {"bundle": CHAMP, "golden_day": "2026-11-01"}


def test_a_newer_adopted_bundle_replaces_the_champion_and_one_not_adopted_does_not(ltr_world):
    w = ltr_world
    _champion(w)
    _auto(w, day=date(2026, 11, 8), golden_day="2026-11-08", adopted=False, bundle=None)
    _auto(w, day=date(2026, 10, 16), golden_day="2026-10-16", bundle="20261016-00000000dddd",
          trained_at="2026-10-15T03:20:00+00:00")
    assert rankjob.champion(w.cfg, G, None) == (CHAMP, {"bundle": CHAMP,
                                                         "golden_day": "2026-11-01"})
    # A decision of G itself or later is never its champion.
    assert rankjob.champion(w.cfg, date(2026, 11, 1), None)[0] == "20261016-00000000dddd"


def test_g_s_own_bundle_comes_before_the_champion_and_f_after_it(ltr_world, alerts):
    w = ltr_world
    _champion(w)
    _auto(w, trained_on=[21])
    w.rerank_errors = {AUTO: ltr.LtrError("bundle 20261116-00000000aaaa is missing"),
                       CHAMP: ltr.LtrError("bundle 20261101-00000000cccc is missing")}
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [AUTO, CHAMP, LINKS] and record.ltr["official"] == LINKS
    assert set(record.ltr["failed"]) == {AUTO, CHAMP}
    assert alerts == [f"isel rank ltr: golden day {G} ended on {LINKS} "
                      f"(failed: {AUTO}, {CHAMP}, refused: none)"]


def test_a_champion_that_could_know_g_is_passed_over(ltr_world, alerts):
    w = ltr_world
    _champion(w, trained_on=[21, 22])
    w.tick(MEASURE)
    record = w.record()
    assert w.reranks == [LINKS] and record.ltr["official"] == LINKS
    assert "trained on batch 22" in record.ltr["champion"]["refused"]
    assert alerts == [f"isel rank ltr: golden day {G} ended on {LINKS} "
                      "(failed: none, refused: champion)"]


def test_without_ltr_auto_a_champion_takes_no_part(ltr_world):
    w = ltr_world
    _champion(w)
    w.cfg = replace(w.cfg, "ltr", auto=dataclasses.replace(w.cfg.ltr.auto, enabled=False))
    w.tick(MEASURE)
    assert w.reranks == [LINKS] and "champion" not in w.record().ltr


TRAIN = datetime(2026, 11, 30, 3, 0, tzinfo=UTC)          # NEXT_G-1 at ltr.auto.train_start


def test_the_next_g_is_trained_once_between_its_train_start_and_pull_time(ltr_world):
    w = ltr_world
    _auto(w)
    _done(w)
    assert rankjob.train_from(NEXT_G, w.cfg) == TRAIN
    assert w.tick(TRAIN - timedelta(minutes=1))["decision"] == "idle" and w.trains == []
    out = w.tick(TRAIN)
    assert (out["golden_day"], out["decision"]) == (NEXT_G.isoformat(), "trainltr")
    assert w.trains == [NEXT_G] and w.metric.reads == 0
    w.tick(TRAIN + timedelta(minutes=10))
    w.tick(NEXT_PULL)
    assert w.trains == [NEXT_G] and w.record(NEXT_G).attempts == 0


def test_a_new_g_after_its_pull_time_is_not_trained(ltr_world):
    w = ltr_world
    _auto(w)
    _done(w)
    w.tick(NEXT_PULL)
    assert w.trains == []


def test_a_training_error_uses_no_attempt_and_one_without_a_model_alerts(ltr_world, monkeypatch):
    w = ltr_world
    _auto(w)
    _done(w)
    alerts = []
    monkeypatch.setattr(rankjob, "alert", lambda *a, **k: alerts.append((a, k)))
    w.train_error = ConnectionResetError("disk")
    out = w.tick(TRAIN)
    assert out["why"].startswith("early tick deferred") and w.record(NEXT_G).attempts == 0
    w.train_error = None
    w.tick(TRAIN + timedelta(minutes=10))
    assert w.trains == [NEXT_G, NEXT_G]
    assert alerts[0][1] == {"why": "1 usable batches", "left_out": None}
    assert not rankjob.ltr_unfinished_path(w.cfg, NEXT_G).exists()


def test_a_training_that_leaves_out_a_batch_alerts_with_its_day(ltr_world, alerts):
    w = ltr_world
    _auto(w)
    _done(w)
    w.decision = {"adopted": True, "bundle": "20261201-00000000eeee", "batches": [
        {"golden_day": "2026-11-01", "used": False, "why": "its rows are off"},
        {"golden_day": "2026-11-16", "used": True}]}
    w.tick(TRAIN)
    assert alerts == [f"isel rank ltr-train: golden day {NEXT_G} ended with "
                      "20261201-00000000eeee (left_out: 2026-11-01)"]


def test_a_training_that_kills_its_process_is_given_up_after_max_attempts(ltr_world, alerts):
    w = ltr_world
    _auto(w)
    _done(w)
    n = w.cfg.rank.max_attempts
    w.train_error = KeyboardInterrupt()          # what the tick sees of a killed process
    for k in range(n):
        with pytest.raises(KeyboardInterrupt):
            w.tick(TRAIN + timedelta(minutes=10 * k))
    assert read_json(rankjob.ltr_unfinished_path(w.cfg, NEXT_G)) == {"began": n}
    out = w.tick(TRAIN + timedelta(minutes=10 * n))
    decision = read_json(rankjob.ltr_decision_path(w.cfg, NEXT_G))
    assert out["decision"] == "trainltr" and len(w.trains) == n
    assert (decision["adopted"], decision["bundle"], decision["why"]) == (
        False, None, f"{n} trainings of {NEXT_G} ended before they finished")
    assert not rankjob.ltr_unfinished_path(w.cfg, NEXT_G).exists()
    assert len(alerts) == 1 and "without a new model" in alerts[0]
    w.tick(TRAIN + timedelta(minutes=10 * (n + 1)))
    assert len(w.trains) == n and w.record(NEXT_G).attempts == 0


def test_dry_run_reports_the_training_of_the_next_g(ltr_world):
    w = ltr_world
    _auto(w)
    _done(w)
    out = dry_run(w.cfg, w.ports(Clock(TRAIN)), Clock(TRAIN))
    assert out["ltr_train"] == {"golden_day": NEXT_G.isoformat(), "from": TRAIN.isoformat(),
                                "due": True, "decision": None}
    assert w.trains == []


def test_a_record_from_before_ltr_loads(world):
    old = RankRecord(G).to_json()
    del old["ltr"]
    assert RankRecord.from_json(old) == RankRecord(G)


def test_dry_run_reports_both_rankings_and_saves_nothing(ltr_world):
    w = ltr_world
    out = dry_run(w.cfg, w.ports(Clock(MEASURE)), Clock(MEASURE))
    assert _head(out["measured"]) == 3 and out["shadow"]["head"]["ranked_num"] == 3
    assert out["ltr"]["compared"]["shadow"] == SHADOW
    assert out["ltr"]["tops"][LINKS]["gamma"] == [_doc_id("https://f.com/other")]
    assert set(out["ltr"]["tops"]) == {LINKS, rankjob.FORMULA}
    assert w.metric.writes == 0 and not (w.cfg.work_dir / "rank").exists()


def test_dry_run_does_not_wait_for_an_outage(ltr_world, alerts):
    w = ltr_world
    w.links_error = LockBusy("a refresh step")
    out = dry_run(w.cfg, w.ports(Clock(MEASURE)), Clock(MEASURE))
    assert out["would"] in ("pin", "rankbatch") and out["ltr"]["official"] == HIST
    assert "a refresh step held the work lock" in out["ltr"]["failed"][LINKS]
    assert alerts == []
