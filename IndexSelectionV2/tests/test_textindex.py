from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import ROOT, replace, small_cfg
from opensearch_fakes import OpenSearchStub

from isel.golden import GOLDEN_SCHEMA, golden_path
from isel.io import LockBusy, atomic_write_json, read_json, write_parquet_atomic
from isel.recrawl import TEXT_SCHEMA
from isel.textindex import (
    DOC_FIELDS,
    PRIOR_FIELD,
    PULL_RECORD,
    OpenSearch,
    TextIndexError,
    build,
    bulk_payloads,
    cap_hosts,
    evaluate_golden,
    latest_docs,
    msearch,
    pin,
    pins,
    query_body,
    search,
    unpin,
)
from isel.urlnorm import md5_number_lower

OLD = datetime(2026, 10, 1, tzinfo=UTC)
NEW = datetime(2026, 10, 20, tzinfo=UTC)
CHALLENGE_SHA1 = "c" * 40


def _row(doc_id: int, fetched_at: datetime = NEW, title: str | None = "t", body: str = "b",
         payload_sha1: str = "x"):
    return {"doc_id": doc_id, "batch_id": 1, "url": f"https://h{doc_id}.example/",
            "final_url": None, "fetched_at": fetched_at, "http_status": 200, "lang": "en",
            "title": title, "description": None, "body": body, "text_len": len(body),
            "payload_sha1": payload_sha1}


def _write(path: Path, rows: list[dict]) -> None:
    write_parquet_atomic(pa.Table.from_pylist(rows, schema=TEXT_SCHEMA), path)


@pytest.fixture
def stub():
    s = OpenSearchStub()
    yield s
    s.close()


@pytest.fixture
def cfg(tmp_path):
    c = small_cfg(tmp_path / "work")
    return replace(c, "text_index", settings_file=str(ROOT / "config/text_index/icu.json"),
                   lease_wait_s=1.0, backoff_s=0.0)


def _client(stub: OpenSearchStub, retries: int = 2) -> OpenSearch:
    return OpenSearch(stub.url, 5.0, retries, 0.0, sleep=lambda s: None)


def _lines(payload: bytes) -> list[dict]:
    return [json.loads(line) for line in payload.decode().splitlines()]


def test_bulk_payloads_split_by_bytes_and_keep_u64_ids():
    big_id = (1 << 64) - 1
    rows = [_row(big_id), _row(1), _row(2, body="x" * 300), _row(3)]
    batch = pa.RecordBatch.from_pylist(rows, schema=TEXT_SCHEMA)
    sizes = [len(p) for p in bulk_payloads([batch], 1, 1e9)]        # one document each
    cap = sizes[0] + sizes[1]
    payloads = list(bulk_payloads([batch], cap, 1e9))
    assert all(p.endswith(b"\n") for p in payloads)
    assert [len(p.splitlines()) for p in payloads] == [4, 2, 2]     # the long body alone
    assert len(payloads[0]) == cap and len(payloads[1]) > cap
    assert payloads[0].startswith(b'{"index":{"_id":"18446744073709551615"}}\n')
    doc = _lines(payloads[0])[1]
    assert set(doc) == {"doc_id", "url", "url_words", "lang", "title", "body"}  # no null field
    assert doc["doc_id"] == big_id


def test_bulk_payloads_spell_the_url_for_search_and_keep_it_as_stored():
    url = "https://xn--wgv71a119e.jp/wiki/%E6%9D%B1%E4%BA%AC"
    batch = pa.RecordBatch.from_pylist([{**_row(1), "url": url}], schema=TEXT_SCHEMA)
    doc = _lines(next(bulk_payloads([batch], 10**6, 1e9)))[1]
    assert doc["url"] == url                         # the host cap and the display read it
    assert doc["url_words"] == "https://\u65e5\u672c\u8a9e.jp/wiki/\u6771\u4eac"


def test_bulk_payloads_turn_the_rank_into_a_positive_prior():
    rows = [{**_row(1), "prior_rank": 0}, {**_row(2), "prior_rank": 9}, {**_row(3), "prior_rank": None}]
    schema = TEXT_SCHEMA.append(pa.field("prior_rank", pa.int64()))
    payload = next(bulk_payloads([pa.RecordBatch.from_pylist(rows, schema=schema)], 10**6, 100.0))
    docs = _lines(payload)[1::2]
    assert [d.get(PRIOR_FIELD) for d in docs] == [100.0, 10.0, None]
    assert PRIOR_FIELD not in docs[2]                # rank_feature rejects a null


def test_latest_docs_keeps_the_newest_row_of_each_doc(cfg, tmp_path):
    root = tmp_path / "text"
    _write(root / "fetch_date=20261001" / "job-1.parquet", [_row(1, OLD, "old"), _row(2, NEW, "a")])
    _write(root / "fetch_date=20261020" / "job-2.parquet", [_row(1, NEW, "new"), _row(2, NEW, "b")])
    _write(root / "fetch_date=20261021" / "job-3.parquet", [_row(3, NEW, "c")])
    (root / "fetch_date=20261021" / "job-3.parquet").rename(
        root / "fetch_date=20261021" / "job-3.parquet.tmp")
    from isel.io import open_duckdb

    con = open_duckdb(cfg, tmp_path / "tmp")
    texts, _, url_only, off_list, _, reader = latest_docs(con, root, 10)
    table = reader.read_all()
    assert (texts, url_only, off_list) == (2, 0, 0)
    assert table.column_names == ["doc_id", *DOC_FIELDS, "anchor", "prior_rank"]
    # doc 2 ties on fetched_at: the larger file name (job-2) wins.
    assert sorted(zip(table["doc_id"].to_pylist(), table["title"].to_pylist(),
                      strict=True)) == [(1, "new"), (2, "b")]


def test_latest_docs_lets_a_row_without_text_lose_to_any_row_with_text(cfg, tmp_path):
    from isel.io import open_duckdb

    root = tmp_path / "text"
    challenge = {"title": None, "body": ""}     # a WAF page that an older archive stored
    _write(root / "fetch_date=20261001" / "job-1.parquet", [
        _row(1, OLD, "real", "text"), _row(2, OLD, None, "only a body"), _row(3, OLD, **challenge)])
    _write(root / "fetch_date=20261020" / "job-2.parquet", [
        _row(1, NEW, **challenge), _row(2, NEW, **challenge), _row(3, NEW, **challenge)])
    *_, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), root, 10)
    table = reader.read_all().sort_by("doc_id")
    assert table["body"].to_pylist() == ["text", "only a body", ""]
    assert table["title"].to_pylist()[0] == "real"
    # With no text at all the doc stays: its URL's words can still find it.
    assert table["doc_id"].to_pylist()[2] == 3


def test_latest_docs_needs_text(cfg, tmp_path):
    from isel.io import open_duckdb

    with pytest.raises(TextIndexError, match="no text Parquet"):
        latest_docs(open_duckdb(cfg, tmp_path / "tmp"), tmp_path / "empty", 10)


def test_bulk_resends_on_429_and_raises_on_other_item_errors(stub):
    client = _client(stub)
    stub.indices["i"] = {"docs": {}, "body": None, "settings": {}}
    payload = b'{"index":{"_id":"1"}}\n{"url":"u"}\n{"index":{"_id":"2"}}\n{"url":"v"}\n'
    stub.bulk_http = [429]
    assert client.bulk("i", payload) == 2
    stub.item_status = [201, 429]
    assert client.bulk("i", payload) == 2
    assert len(stub.paths("POST")) == 4
    stub.item_status = [400]
    with pytest.raises(TextIndexError, match="forced"):
        client.bulk("i", payload)
    stub.bulk_http = [429, 429, 429]
    with pytest.raises(TextIndexError, match="HTTP 429"):
        client.bulk("i", payload)


def test_build_swaps_the_alias_in_one_call_and_keeps_one_previous(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2)])
    stub.indices["isel-text-v2-20261001t000000000000z"] = {"docs": {}, "body": None,
                                                           "settings": {}}
    client = _client(stub)
    times = [datetime(2026, 10, 23, h, tzinfo=UTC) for h in (1, 2, 3)]
    first, second, third = (build(cfg, client, root, now) for now in times)
    assert re.fullmatch(r"isel-text-\d{8}t\d{12}z", first["index"])
    assert first["docs"] == 2 and first["previous"] == []
    assert second["previous"] == [first["index"]] and second["deleted"] == []
    assert third["deleted"] == [first["index"]]
    assert stub.aliases["isel-text"] == {third["index"]}
    # The other alias's index is not one of our builds.
    assert set(stub.indices) == {second["index"], third["index"],
                                 "isel-text-v2-20261001t000000000000z"}
    swaps = [b for m, p, b in stub.requests if p == "/_aliases"]
    assert swaps[-1]["actions"] == [{"remove": {"index": second["index"], "alias": "isel-text"}},
                                    {"add": {"index": third["index"], "alias": "isel-text"}}]
    calls = [p for _, p, _ in stub.requests]
    merge = calls.index(f"/{third['index']}/_forcemerge?max_num_segments=1"
                        "&wait_for_completion=false")
    # A commit after the lease wait lets the merge drop the copies; searches then move to
    # the merged segment before writes are blocked and the alias moves.
    assert calls[merge - 1] == f"/{third['index']}/_flush?force=true"
    assert calls[merge + 1] == "/_tasks/node:1"
    assert calls[merge + 2] == f"/{third['index']}/_refresh"
    assert calls[merge + 4] == f"/{third['index']}/_settings"
    created = stub.indices[third["index"]]
    assert created["body"]["settings"]["number_of_replicas"] == 0
    assert created["body"]["settings"]["refresh_interval"] == "-1"
    assert created["settings"]["blocks.write"] is True
    manifest = json.loads((cfg.work_dir / "text_index" / "build"
                           / f"{third['index']}.json").read_text())
    assert manifest["rows"] == 2 and manifest["recovery_source_pruned"] is True
    # Sizes come from the live segments' files, not from the store.
    assert manifest["segment_bytes"] == 900 and manifest["bytes_per_doc"] == 450


def test_build_without_keep_prev_deletes_the_previous_index(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    cfg = replace(cfg, "text_index", keep_prev=False)
    client = _client(stub)
    first = build(cfg, client, root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    second = build(cfg, client, root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    assert second["deleted"] == [first["index"]]
    assert set(stub.indices) == {second["index"]}


def test_build_without_keep_prev_keeps_a_pinned_index(cfg, stub, tmp_path):
    # A rank job pinned G's index; the next G's build leaves it until G is written.
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    cfg = replace(cfg, "text_index", keep_prev=False)
    client = _client(stub)
    first = build(cfg, client, root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    assert pin(cfg, client, first["index"], {"golden_day": "2026-10-23"})
    second = build(cfg, client, root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    third = build(cfg, client, root, datetime(2026, 10, 23, 3, tzinfo=UTC))
    assert second["deleted"] == [] and third["deleted"] == [second["index"]]
    assert third["pinned"] == [first["index"]]
    assert set(stub.indices) == {first["index"], third["index"]}
    unpin(cfg, first["index"])
    fourth = build(cfg, client, root, datetime(2026, 10, 23, 4, tzinfo=UTC))
    assert fourth["deleted"] == [first["index"], third["index"]]


def test_a_gone_index_cannot_be_pinned(cfg, stub):
    assert not pin(cfg, _client(stub), "isel-text-20261023t010000000000z", {})
    assert pins(cfg) == {}


def test_build_drops_the_new_index_when_a_doc_is_missing(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2)])
    stub.count_offset = -1
    with pytest.raises(TextIndexError, match="holds 1 docs, expected 2"):
        build(cfg, _client(stub), root)
    assert stub.indices == {} and stub.aliases == {}
    assert "/_aliases" not in stub.paths("POST")


def test_build_drops_the_new_index_when_the_merge_fails(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    stub.merge_failed = 1
    with pytest.raises(TextIndexError, match=r"force merge of isel-text-\S+ failed"):
        build(cfg, _client(stub), root)
    assert stub.indices == {} and "/_aliases" not in stub.paths("POST")


def test_latest_docs_keeps_only_listed_docs_at_their_best_rank(cfg, tmp_path):
    from isel.io import open_duckdb

    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2), _row(3)])
    # A doc can be on the list twice: two URLs that share a canonical form.
    prior = pa.table({"doc_id": pa.array([1, 1, 2, 9], pa.uint64()),
                      "rank": pa.array([7, 5, 0, 3], pa.int64()),
                      "url": ["u", "v", "w", "x"]})
    write_parquet_atomic(prior, tmp_path / "list" / "run=r" / "index_shard=00.parquet")
    glob = str(tmp_path / "list" / "run=r" / "index_shard=*.parquet")
    texts, _, url_only, off_list, _, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"),
                                                       root, 10, glob)
    table = reader.read_all()
    assert (texts, url_only, off_list) == (2, 1, 1) and table.num_rows == 3
    got = dict(zip(table["doc_id"].to_pylist(), table["prior_rank"].to_pylist(), strict=True))
    assert got == {1: 5, 2: 0, 9: 3}
    # Without a prior every doc stays, with no rank.
    texts, _, url_only, off_list, _, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"),
                                                       root, 10)
    assert (texts, url_only, off_list, reader.read_all()["prior_rank"].null_count) == (3, 0, 0, 3)


def test_latest_docs_adds_url_only_docs_for_listed_docs_without_text(cfg, tmp_path):
    from isel.io import open_duckdb

    root = tmp_path / "text"
    waf = {"title": None, "body": ""}           # a challenge page: a text row with no text
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2, **waf), _row(3)])
    # Doc 5 is on the list twice, under two spellings of one page; doc 7 once. Neither has
    # a text row.
    prior = pa.table({"doc_id": pa.array([1, 2, 5, 5, 7], pa.uint64()),
                      "rank": pa.array([4, 6, 8, 3, 1], pa.int64()),
                      "url": ["https://h1.example/", "https://h2.example/",
                              "https://www.merriam-webster.com/dictionary/vinegary",
                              "https://merriam-webster.com/dictionary/vinegary",
                              "https://natalie.mu/music/news/1"]})
    write_parquet_atomic(prior, tmp_path / "list" / "s.parquet")
    texts, _, url_only, off_list, _, reader = latest_docs(
        open_duckdb(cfg, tmp_path / "tmp"), root, 10, str(tmp_path / "list" / "s.parquet"))
    rows = {r.pop("doc_id"): r for r in reader.read_all().to_pylist()}
    assert (texts, url_only, off_list) == (2, 2, 1)
    assert sorted(rows) == [1, 2, 5, 7]
    no_text = dict.fromkeys(("lang", "title", "description", "body", "anchor"))
    assert rows[5] == {"url": "https://merriam-webster.com/dictionary/vinegary",
                       **no_text, "prior_rank": 3}
    assert rows[7] == {"url": "https://natalie.mu/music/news/1", **no_text, "prior_rank": 1}
    # The challenge page's row stays the doc's document; the doc gets no second one.
    assert (rows[2]["body"], rows[2]["lang"], rows[2]["prior_rank"]) == ("", "en", 6)
    assert rows[1]["title"] == "t"


def _challenge_text(root: Path) -> None:
    """Docs 1 and 4 have a real page; doc 1's newer row and docs 2, 3 and 6 are one shared
    challenge page. Doc 4's page is short, as real pages can be."""
    page = {"title": "Client Challenge", "body": "Please enable JavaScript to proceed.",
            "payload_sha1": CHALLENGE_SHA1}
    _write(root / "a" / "job-1.parquet", [
        _row(1, OLD, "real", "text"), _row(2, OLD, **page), _row(4, OLD, "short", "hi")])
    _write(root / "a" / "job-2.parquet", [
        _row(1, NEW, **page), _row(2, NEW, **page), _row(3, NEW, **page), _row(6, NEW, **page)])


def test_latest_docs_keeps_a_challenge_doc_without_the_challenge_text(cfg, tmp_path):
    from isel.io import open_duckdb

    root = tmp_path / "text"
    _challenge_text(root)
    no_text = dict.fromkeys(("lang", "title", "description", "body", "anchor"))
    con = open_duckdb(cfg, tmp_path / "tmp")
    texts, challenges, url_only, off_list, _, reader = latest_docs(
        con, root, 10, challenge_sha1=[CHALLENGE_SHA1, "d" * 40])
    rows = {r.pop("doc_id"): r for r in reader.read_all().to_pylist()}
    assert (texts, challenges, url_only, off_list) == (5, 3, 0, 0)
    # The older real page beats the newer challenge page.
    assert (rows[1]["title"], rows[1]["body"], rows[1]["lang"]) == ("real", "text", "en")
    assert (rows[4]["title"], rows[4]["body"]) == ("short", "hi")
    for doc_id in (2, 3, 6):
        assert rows[doc_id] == {"url": f"https://h{doc_id}.example/", **no_text,
                                "prior_rank": None}

    # With a list, a challenge doc keeps its rank, and one off the list is not counted.
    prior = pa.table({"doc_id": pa.array([1, 2, 3, 4, 9], pa.uint64()),
                      "rank": pa.array([0, 1, 2, 3, 4], pa.int64()),
                      "url": [f"https://list.example/{n}" for n in (1, 2, 3, 4, 9)]})
    write_parquet_atomic(prior, tmp_path / "list" / "s.parquet")
    texts, challenges, url_only, off_list, _, reader = latest_docs(
        con, root, 10, str(tmp_path / "list" / "s.parquet"), [CHALLENGE_SHA1])
    rows = {r.pop("doc_id"): r for r in reader.read_all().to_pylist()}
    assert (texts, challenges, url_only, off_list) == (4, 2, 1, 1)
    assert sorted(rows) == [1, 2, 3, 4, 9]
    assert rows[2] == {"url": "https://h2.example/", **no_text, "prior_rank": 1}
    assert (rows[1]["title"], rows[1]["prior_rank"]) == ("real", 0)

    # With no hash configured the page is a text row like any other: the newest row wins.
    texts, challenges, url_only, off_list, _, reader = latest_docs(con, root, 10)
    rows = {r.pop("doc_id"): r for r in reader.read_all().to_pylist()}
    assert (texts, challenges, url_only, off_list) == (5, 0, 0, 0)
    assert [rows[n]["title"] for n in (1, 2, 4)] == ["Client Challenge", "Client Challenge",
                                                     "short"]
    assert (rows[2]["body"], rows[2]["lang"]) == ("Please enable JavaScript to proceed.", "en")


def test_build_counts_the_challenge_docs_and_leaves_their_text_out(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _challenge_text(root)
    prior = pa.table({"doc_id": pa.array([1, 2, 3, 4, 9], pa.uint64()),
                      "rank": pa.array([0, 1, 2, 3, 4], pa.int64()),
                      "url": [f"https://list.example/{n}" for n in (1, 2, 3, 4, 9)]})
    write_parquet_atomic(prior, tmp_path / "list" / "s.parquet")
    cfg = replace(cfg, "recrawl", challenge_sha1=[CHALLENGE_SHA1])
    out = build(replace(cfg, "text_index", prior_file=str(tmp_path / "list" / "s.parquet")),
                _client(stub), root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    assert (out["docs"], out["challenge_docs"], out["fallback_docs"],
            out["docs_off_list"]) == (5, 2, 1, 1)
    docs = stub.indices[out["index"]]["docs"]
    assert docs["2"] == {"doc_id": 2, "url": "https://h2.example/",
                         "url_words": "https://h2.example/", PRIOR_FIELD: 1e9 / 2}
    assert docs["1"]["title"] == "real"

    # Without a list every doc with a text row is indexed, the challenge docs by URL alone.
    out = build(cfg, _client(stub), root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    assert (out["docs"], out["challenge_docs"], out["fallback_docs"]) == (5, 3, 0)
    docs = stub.indices[out["index"]]["docs"]
    assert docs["6"] == {"doc_id": 6, "url": "https://h6.example/",
                         "url_words": "https://h6.example/"}
    assert docs["4"]["body"] == "hi"


def _crawlerdb_text(path: Path, rows: list[tuple[int, str | None, str | None]]) -> None:
    ids, titles, anchors = zip(*rows, strict=True)
    write_parquet_atomic(pa.table({"doc_id": pa.array(ids, pa.uint64()),
                                   "title": pa.array(titles, pa.string()),
                                   "anchor": pa.array(anchors, pa.string())}), path)


def _textless_docs(tmp_path: Path) -> tuple[Path, str]:
    """Doc 1 has a page. Docs 2 (challenge page), 3 (empty page) and 5, 7, 8 (no row) do not."""
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [
        _row(1, title="own", body="own text"), _row(3, title=None, body=""),
        _row(2, title="Client Challenge", body="Enable JavaScript.", payload_sha1=CHALLENGE_SHA1)])
    listed = [1, 2, 3, 5, 7, 8]
    write_parquet_atomic(pa.table({"doc_id": pa.array(listed, pa.uint64()),
                                   "rank": pa.array(range(len(listed)), pa.int64()),
                                   "url": [f"https://list.example/{n}" for n in listed]}),
                         tmp_path / "list" / "s.parquet")
    return root, str(tmp_path / "list" / "s.parquet")


def test_only_a_doc_without_text_takes_the_crawlerdb_title_and_anchor(cfg, tmp_path):
    from isel.io import open_duckdb

    root, prior = _textless_docs(tmp_path)
    _crawlerdb_text(tmp_path / "crawlerdb" / "part-00000.parquet", [
        (1, "crawlerdb title", "crawlerdb anchor"), (2, "Horoscope: Leo", "leo today"),
        (3, "VINEGARY Definition", None), (5, None, "tart"), (9, "off the list", "x")])
    *counts, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), root, 10, prior,
                                  [CHALLENGE_SHA1], tmp_path / "crawlerdb", 2)
    rows = {r["doc_id"]: (r["title"], r["body"], r["anchor"])
            for r in reader.read_all().to_pylist()}
    # texts, challenges, URL-only, off the list, with crawlerdb text.
    assert counts == [3, 1, 3, 0, 3]
    assert rows == {1: ("own", "own text", None), 2: ("Horoscope: Leo", None, "leo today"),
                    3: ("VINEGARY Definition", "", None), 5: (None, None, "tart"),
                    7: (None, None, None), 8: (None, None, None)}


def test_a_crawlerdb_title_shared_by_too_many_docs_is_dropped_and_the_anchor_kept(cfg, tmp_path):
    from isel.io import open_duckdb

    root, prior = _textless_docs(tmp_path)
    _crawlerdb_text(tmp_path / "crawlerdb" / "part-00000.parquet", [
        (2, "Just a moment...", "leo today"), (3, "Just a moment...", None),
        (5, "Just a moment...", "tart"), (7, "Vinegar", None), (8, "Vinegar", "sour")])
    *counts, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), root, 10, prior,
                                  [CHALLENGE_SHA1], tmp_path / "crawlerdb", 2)
    rows = {r["doc_id"]: (r["title"], r["anchor"]) for r in reader.read_all().to_pylist()}
    # Three docs carry the first title, one more than allowed; doc 3 is left with nothing.
    assert rows == {1: ("own", None), 2: (None, "leo today"), 3: (None, None),
                    5: (None, "tart"), 7: ("Vinegar", None), 8: ("Vinegar", "sour")}
    assert counts == [3, 1, 3, 0, 4]


def test_a_crawlerdb_anchor_shared_by_too_many_docs_is_dropped_and_the_title_kept(cfg, tmp_path):
    from isel.io import open_duckdb

    root, prior = _textless_docs(tmp_path)
    _crawlerdb_text(tmp_path / "crawlerdb" / "part-00000.parquet", [
        (2, "Horoscope: Leo", "Menu"), (3, None, "Menu"), (5, "Tart", "Menu"),
        (7, None, "sour"), (8, "Vinegar", "sour")])
    *counts, reader = latest_docs(open_duckdb(cfg, tmp_path / "tmp"), root, 10, prior,
                                  [CHALLENGE_SHA1], tmp_path / "crawlerdb", 2)
    rows = {r["doc_id"]: (r["title"], r["anchor"]) for r in reader.read_all().to_pylist()}
    # Three docs carry the first anchor, one more than allowed; doc 3 is left with nothing.
    assert rows == {1: ("own", None), 2: ("Horoscope: Leo", None), 3: (None, None),
                    5: ("Tart", None), 7: (None, "sour"), 8: ("Vinegar", "sour")}
    assert counts == [3, 1, 3, 0, 4]


def test_build_indexes_the_crawlerdb_text_and_counts_its_docs(cfg, stub, tmp_path):
    root, prior = _textless_docs(tmp_path)
    cfg = replace(replace(cfg, "recrawl", challenge_sha1=[CHALLENGE_SHA1]), "text_index",
                  prior_file=prior, crawlerdb_text_root=str(tmp_path / "crawlerdb"))
    # A root without files is the same as no root.
    empty = build(cfg, _client(stub), root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    bare = stub.indices[empty["index"]]["docs"]
    assert empty["crawlerdb_text_docs"] == 0 and empty["crawlerdb_text_run"] is None
    assert bare["5"] == {"doc_id": 5, "url": "https://list.example/5",
                         "url_words": "https://list.example/5", PRIOR_FIELD: 1e9 / 4}

    _crawlerdb_text(tmp_path / "crawlerdb" / "part-00000.parquet", [
        (1, "crawlerdb title", "crawlerdb anchor"), (2, "Horoscope: Leo", "leo today"),
        (5, None, "tart")])
    atomic_write_json(tmp_path / "crawlerdb" / PULL_RECORD,
                      {"prior_run": "run-1022", "started_at": "2026-10-22T15:00:00+00:00",
                       "docs_found": 3})
    out = build(cfg, _client(stub), root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    # The build names the pull it read, in its report and its record.
    assert out["crawlerdb_text_run"] == {"prior_run": "run-1022",
                                         "started_at": "2026-10-22T15:00:00+00:00"}
    assert read_json(cfg.work_dir / "text_index" / "build" / f"{out['index']}.json"
                     )["crawlerdb_text_run"] == out["crawlerdb_text_run"]
    assert (out["docs"], out["rows"], out["challenge_docs"], out["fallback_docs"],
            out["docs_off_list"], out["crawlerdb_text_docs"]) == (6, 6, 1, 3, 0, 2)
    docs = stub.indices[out["index"]]["docs"]
    assert docs["5"] == {**bare["5"], "anchor": "tart"}
    assert docs["2"] == {**bare["2"], "title": "Horoscope: Leo", "anchor": "leo today"}
    assert docs["1"] == bare["1"] and docs["7"] == bare["7"]
    assert out["text_bytes"] == empty["text_bytes"] + len("Horoscope: Leoleo todaytart")


def test_build_indexes_only_the_docs_on_the_list(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2)])
    vinegary = "https://www.merriam-webster.com/dictionary/vinegary"
    prior = pa.table({"doc_id": pa.array([1, 9], pa.uint64()), "rank": pa.array([0, 3], pa.int64()),
                      "url": ["https://h1.example/", vinegary]})
    write_parquet_atomic(prior, tmp_path / "list" / "s.parquet")
    with_prior = replace(cfg, "text_index", prior_file=str(tmp_path / "list" / "s.parquet"))
    out = build(with_prior, _client(stub), root)
    assert (out["prior_docs"], out["fallback_docs"], out["docs_off_list"]) == (2, 1, 1)
    assert (out["rows"], out["docs"], out["prior_run"]) == (2, 2, None)
    docs = stub.indices[out["index"]]["docs"]
    assert set(docs) == {"1", "9"} and PRIOR_FIELD in docs["1"]
    # The listed doc without text: its list URL and rank, nothing else.
    assert docs["9"] == {"doc_id": 9, "url": vinegary, "url_words": vinegary,
                         PRIOR_FIELD: 1e9 / 4}


def test_build_stops_when_no_doc_is_on_the_list(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    # A list that shares no doc with the text is the wrong list, though every listed doc
    # could get a document from its URL.
    prior = pa.table({"doc_id": pa.array([9], pa.uint64()), "rank": pa.array([0], pa.int64()),
                      "url": ["https://h9.example/"]})
    write_parquet_atomic(prior, tmp_path / "list" / "s.parquet")
    with pytest.raises(TextIndexError, match=r"no doc of .* is on the list"):
        build(replace(cfg, "text_index", prior_file=str(tmp_path / "list" / "s.parquet")),
              _client(stub), root)
    assert stub.indices == {}


def test_query_body_rescores_the_best_text_matches_with_the_prior(base_cfg):
    t = replace(base_cfg, "text_index", prior_score_mode="total", prior_boost=1.5,
                prior_scaling_factor=2.0, host_cap=2, fetch_k=50, prior_depth=1500,
                shards=8).text_index
    body = query_body(t, "a b")
    # Only the text query selects docs, and the prior reorders the best of them.
    assert body["query"]["multi_match"]["query"] == "a b"
    assert body["rescore"] == {"window_size": 188, "query": {"rescore_query": {"rank_feature": {
        "field": PRIOR_FIELD, "boost": 1.5, "log": {"scaling_factor": 2.0}}}}}
    assert body["size"] == 50 and body["_source"] == ["url"]
    # OpenSearch rejects `rescore` beside a sort on anything but the score.
    assert "sort" not in body


def test_query_body_multiplies_the_text_score_by_the_prior(base_cfg):
    t = replace(base_cfg, "text_index", prior_score_mode="multiply", prior_boost=0.193,
                prior_scaling_factor=1.0, host_cap=2, fetch_k=200, prior_depth=4500,
                shards=8).text_index
    body = query_body(t, "a b")
    assert body["query"]["multi_match"]["query"] == "a b"
    # The window is per shard; the constant 1 keeps a doc without a prior at its text score.
    assert body["rescore"] == {"window_size": 563, "query": {
        "score_mode": "multiply", "query_weight": 1.0, "rescore_query_weight": 1.0,
        "rescore_query": {"bool": {"should": [
            {"rank_feature": {"field": PRIOR_FIELD, "boost": 0.193, "log": {"scaling_factor": 1.0}}},
            {"constant_score": {"filter": {"match_all": {}}, "boost": 1.0}}]}}}}
    assert "sort" not in body


def test_search_orders_equal_scores_by_doc_id(cfg, stub):
    t = replace(cfg, "text_index", host_cap=0, k=3, prior_boost=1.0).text_index
    stub.indices["isel-text-x"] = {"docs": {str(i): {"url": f"https://{i}.com/"} for i in (9, 10, 11)},
                                   "body": {}, "settings": {}}
    stub.aliases["isel-text"] = {"isel-text-x"}
    stub.hits = {"q": ["11", "10", "9"]}
    stub.scores = {"11": 1.0, "10": 1.0, "9": 1.0}
    ids, _ = search(_client(stub), t, "q")
    # As numbers: as strings, "10" comes before "9".
    assert ids == ["9", "10", "11"]


def test_cap_hosts_fills_the_gaps_with_later_hits():
    def hit(i, url):
        return {"_id": str(i), "_source": {"url": url}}

    hits = [hit(1, "https://www.a.com/1"), hit(2, "https://a.com/2"), hit(3, "http://a.com/3"),
            hit(4, "https://b.com/"), hit(5, "https://sub.a.com/"), hit(6, "https://c.com/")]
    # `www.` is the same host; a subdomain is not.
    assert cap_hosts(hits, 2, 3) == ["1", "2", "4"]
    assert cap_hosts(hits, 2, 10) == ["1", "2", "4", "5", "6"]


def test_search_reads_more_hits_than_it_returns_when_it_caps_hosts(cfg, stub):
    t = replace(cfg, "text_index", host_cap=1, fetch_k=4, k=2, prior_boost=1.0).text_index
    stub.indices["isel-text-x"] = {"docs": {
        "1": {"url": "https://a.com/1"}, "2": {"url": "https://a.com/2"},
        "3": {"url": "https://b.com/"}, "4": {"url": "https://c.com/"}},
        "body": {}, "settings": {}}
    stub.aliases["isel-text"] = {"isel-text-x"}
    stub.hits = {"q": ["1", "2", "3", "4"]}
    ids, _ = search(_client(stub), t, "q")
    assert ids == ["1", "3"]


@pytest.mark.parametrize("query_type, key", [
    ("combined_fields", "combined_fields"), ("most_fields", "multi_match"),
    ("best_fields", "multi_match")])
def test_query_body(base_cfg, query_type, key):
    t = replace(base_cfg, "text_index", query_type=query_type, prior_boost=0.0, host_cap=0,
                fields=["title^2", "description", "body"]).text_index
    body = query_body(t, 'a "b" OR c:d')
    assert body["query"][key]["query"] == 'a "b" OR c:d'
    assert body["size"] == 10 and body["_source"] is False
    assert body["sort"] == [{"_score": "desc"}, {"doc_id": "asc"}]
    if key == "multi_match":
        assert body["query"][key]["type"] == query_type


def test_evaluate_golden_counts_pairs_by_doc_id(cfg, stub, tmp_path):
    urls = ["https://a.example/", "https://b.example/", "https://c.example/"]
    ids = [str(md5_number_lower(u)) for u in urls]
    golden = [
        {"batch_id": 20, "batch_created_at": NEW, "query_id": 1, "keyword": "alpha",
         "frequency": 1, "tags": ["head"], "rank": 1, "raw_url": urls[0],
         "canonical_url": urls[0], "host": "a.example"},
        {"batch_id": 20, "batch_created_at": NEW, "query_id": 1, "keyword": "alpha",
         "frequency": 1, "tags": ["head"], "rank": 2, "raw_url": urls[1],
         "canonical_url": urls[1], "host": "b.example"},
        {"batch_id": 20, "batch_created_at": NEW, "query_id": 2, "keyword": "beta",
         "frequency": 1, "tags": ["random"], "rank": 1, "raw_url": urls[2],
         "canonical_url": urls[2], "host": "c.example"},
    ]
    write_parquet_atomic(pa.Table.from_pylist(golden, schema=GOLDEN_SCHEMA),
                         golden_path(cfg.work_dir))
    spec = json.loads((ROOT / "config/text_index/icu.json").read_text())
    stub.indices["isel-text-x"] = {"docs": {ids[0]: {"url": urls[0]}, ids[1]: {"url": urls[1]}},
                                   "body": spec, "settings": {}}
    stub.aliases["isel-text"] = {"isel-text-x"}
    stub.hits = {"alpha": [ids[1], "999"], "beta": []}
    out = evaluate_golden(cfg, _client(stub), 20)
    saved = pq.read_table(next((cfg.work_dir / "text_index" / "eval").glob("*.queries.parquet")))
    by_query = {r["query_id"]: r for r in saved.to_pylist()}
    assert by_query[1]["present"] == 2 and by_query[1]["ranked"] == [ids[1]]
    assert by_query[2]["present"] == 0 and by_query[2]["ranked"] == []
    assert out["all"]["recall_given_present_ci95"][0] <= out["all"]["recall_given_present"]
    assert out["all"]["pairs"] == 3 and out["all"]["recall_pairs"] == pytest.approx(1 / 3)
    assert out["all"]["presence"] == pytest.approx(2 / 3)
    assert out["all"]["recall_given_present"] == pytest.approx(1 / 2)
    assert out["head"]["recall_pairs"] == pytest.approx(1 / 2)
    assert out["random"]["zero_hit_rate"] == 1.0
    assert out["index"] == ["isel-text-x"]


def test_bulk_resends_items_refused_with_503(stub):
    stub.indices["i"] = {"docs": {}, "body": None, "settings": {}}
    payload = b'{"index":{"_id":"1"}}\n{"url":"u"}\n'
    stub.item_status = [503]
    assert _client(stub).bulk("i", payload) == 1
    assert len(stub.paths("POST")) == 2


def test_lost_replies_to_idempotent_requests_are_resent(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2)])
    stub.drop = ["/_bulk", "/_tasks/", "/_count", "/_stats"]
    out = build(cfg, _client(stub), root)
    assert out["docs"] == 2 and stub.aliases["isel-text"] == {out["index"]}
    assert stub.drop == []


def test_a_lost_swap_reply_keeps_the_aliased_index(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    client = _client(stub)
    first = build(cfg, client, root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    stub.drop = ["/_aliases"]
    second = build(cfg, client, root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    assert stub.aliases["isel-text"] == {second["index"]}
    assert set(stub.indices) == {first["index"], second["index"]}


def test_a_refused_swap_drops_the_new_index(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    client = _client(stub)
    first = build(cfg, client, root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    stub.fail = ["/_aliases"]
    with pytest.raises(TextIndexError, match="HTTP 500"):
        build(cfg, client, root, datetime(2026, 10, 23, 2, tzinfo=UTC))
    assert stub.aliases["isel-text"] == {first["index"]} and set(stub.indices) == {first["index"]}


def test_build_stops_before_the_merge_when_the_leases_lag(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    stub.lease_lag = 1
    with pytest.raises(TextIndexError, match="retention leases"):
        build(replace(cfg, "text_index", lease_wait_s=0.05), _client(stub), root)
    assert stub.indices == {}
    assert not any("_forcemerge" in p for p in stub.paths("POST"))


def test_build_refuses_to_load_past_the_flood_stage(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1), _row(2)])
    stub.fs = {"total_in_bytes": 100_000, "available_in_bytes": 8_000}
    cfg = replace(cfg, "text_index", expected_bytes_per_doc=1_000)   # needs 4,000
    with pytest.raises(TextIndexError, match="flood stage"):
        build(cfg, _client(stub), root)
    assert stub.paths("PUT") == []


def test_build_refuses_a_merge_past_the_flood_stage(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    # The load needs 2 bytes, the merge as much as the store holds (1,000 in the stub).
    stub.fs = {"total_in_bytes": 100_000, "available_in_bytes": 5_900}
    cfg = replace(cfg, "text_index", expected_bytes_per_doc=1)
    with pytest.raises(TextIndexError, match=r"merging isel-text-\S+ needs 1000 bytes"):
        build(cfg, _client(stub), root)
    assert stub.indices == {}
    assert not any("_forcemerge" in p for p in stub.paths("POST"))


def test_every_merge_poll_refreshes(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    stub.merge_polls = 2
    out = build(cfg, _client(stub), root)
    calls = [p for _, p, _ in stub.requests]
    merge = next(n for n, p in enumerate(calls) if "_forcemerge" in p)
    assert calls[merge + 1:merge + 7] == ["/_tasks/node:1", f"/{out['index']}/_refresh"] * 3


def test_build_keeps_a_newer_index_another_build_is_loading(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    newer = "isel-text-20991231t000000000000z"
    stub.indices[newer] = {"docs": {}, "body": None, "settings": {}}
    out = build(replace(cfg, "text_index", keep_prev=False), _client(stub), root)
    assert set(stub.indices) == {out["index"], newer} and out["deleted"] == []


def test_build_drops_a_killed_build_before_it_loads(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    stray = "isel-text-20261001t000000000000z"
    stub.indices[stray] = {"docs": {}, "body": None, "settings": {}}
    out = build(cfg, _client(stub), root, datetime(2026, 10, 23, 1, tzinfo=UTC))
    calls = [(m, p) for m, p, _ in stub.requests]
    assert calls.index(("DELETE", f"/{stray}")) < calls.index(("PUT", f"/{out['index']}"))
    assert out["strays"] == [stray] and set(stub.indices) == {out["index"]}


def test_a_second_build_waits_for_no_lock(cfg, stub, tmp_path):
    import fcntl

    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    lock = cfg.work_dir / "text_index" / "build.lock"
    lock.parent.mkdir(parents=True)
    with lock.open("a") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        with pytest.raises(LockBusy):
            build(cfg, _client(stub), root)
    assert stub.paths("PUT") == []


def test_build_and_eval_reject_a_field_the_index_lacks(cfg, stub, tmp_path):
    root = tmp_path / "text"
    _write(root / "a" / "job-1.parquet", [_row(1)])
    bad = replace(cfg, "text_index", fields=["titel^2", "body"])
    with pytest.raises(TextIndexError, match="titel is not a text field"):
        build(bad, _client(stub), root)
    build(cfg, _client(stub), root)
    with pytest.raises(TextIndexError, match="titel is not a text field"):
        evaluate_golden(bad, _client(stub), 20)
    with pytest.raises(TextIndexError, match=r"url\.text is not a text field"):
        build(replace(cfg, "text_index", fields=["title", "url.text^2"]), _client(stub), root)
    with pytest.raises(TextIndexError, match="one analyzer"):
        build(replace(cfg, "text_index", query_type="combined_fields",
                      fields=["title", "url_words"]), _client(stub), root)


def test_eval_rejects_an_index_without_the_prior_field(cfg, stub):
    spec = json.loads((ROOT / "config/text_index/icu.json").read_text())
    del spec["mappings"]["properties"][PRIOR_FIELD]
    stub.indices["isel-text-x"] = {"docs": {}, "body": spec, "settings": {}}
    stub.aliases["isel-text"] = {"isel-text-x"}
    with pytest.raises(TextIndexError, match=f"{PRIOR_FIELD} is not a rank_feature"):
        evaluate_golden(replace(cfg, "text_index", prior_boost=1.0), _client(stub), 20)


def test_a_failed_shard_fails_the_eval(cfg, stub, tmp_path):
    url = "https://a.example/"
    golden = [{"batch_id": 20, "batch_created_at": NEW, "query_id": 1, "keyword": "alpha",
               "frequency": 1, "tags": ["head"], "rank": 1, "raw_url": url,
               "canonical_url": url, "host": "a.example"}]
    write_parquet_atomic(pa.Table.from_pylist(golden, schema=GOLDEN_SCHEMA),
                         golden_path(cfg.work_dir))
    spec = json.loads((ROOT / "config/text_index/icu.json").read_text())
    stub.indices["isel-text-x"] = {"docs": {str(md5_number_lower(url)): {}}, "body": spec,
                                   "settings": {}}
    stub.aliases["isel-text"] = {"isel-text-x"}
    stub.hits = {"alpha": [str(md5_number_lower(url))]}
    # A partial search would answer 200 with no hits, a recall of 0 and no error.
    stub.failed_shards = 1
    with pytest.raises(TextIndexError, match="HTTP 503"):
        evaluate_golden(cfg, _client(stub), 20)


# ---------------------------------------------------------------- msearch


def _two_searches(stub, retries=2):
    stub.indices["i"] = {"docs": {"1": {}, "2": {}}, "body": {}, "settings": {}}
    stub.hits = {"one": ["1"], "two": ["2"]}
    slept = []
    client = OpenSearch(stub.url, 5.0, retries, 1.0, sleep=slept.append)
    bodies = [{"query": {"match": {"query": text}}, "size": 5} for text in ("one", "two")]
    return client, bodies, slept


def test_msearch_sends_only_the_rejected_searches_again(stub):
    client, bodies, slept = _two_searches(stub)
    stub.msearch_status = [[200, 429], [503]]
    hits = msearch(client, "i", bodies)
    assert [[h["_id"] for h in found] for found in hits] == [["1"], ["2"]]
    sent = [len(body) // 2 for _, path, body in stub.requests if path.endswith("_msearch")]
    assert sent == [2, 1, 1] and slept == [1.0, 2.0]


@pytest.mark.parametrize(("statuses", "status"), [([[200, 400]], 400), ([[429], [429]], 429)])
def test_msearch_raises_the_status_of_a_search_that_stays_failed(stub, statuses, status):
    client, bodies, _ = _two_searches(stub, retries=1)
    stub.msearch_status = statuses
    with pytest.raises(TextIndexError, match="msearch on i: forced") as err:
        msearch(client, "i", bodies)
    assert err.value.status == status


def test_msearch_fails_a_search_with_a_failed_shard(stub):
    client, bodies, _ = _two_searches(stub, retries=0)
    stub.failed_shards = 1
    with pytest.raises(TextIndexError) as err:
        msearch(client, "i", bodies)
    assert err.value.status == 503
