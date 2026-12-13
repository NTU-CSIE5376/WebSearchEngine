"""Full-text index of the recrawl text in OpenSearch: build it, query it, measure it.

The input is the text Parquet that `recrawl-archive` writes (`TEXT_SCHEMA`), and only
the newest row of each doc is indexed. A build never touches the live index: it loads
a new physical index `{alias}-{utc id}`, checks the document count, merges it, blocks
writes, and only then moves the alias to it in one `_aliases` call. Searches see the
old index or the new one, never a half-built one, and a failed build leaves nothing.

`_id` is the doc id in decimal (`md5_number_lower` of the canonical URL, a u64), and ids
are only ever read from it, so they never pass through a float. A hit is matched to a
golden URL by `_id` alone: the list URL defines the doc, as in the indexed rate. With a
prior, only the docs on that list are indexed (`docs/RECRAWL.md` §13): a doc that left
the list leaves the index at the next build, and one that comes back on a later list
returns with the text fetched before. A listed doc with no text row, such as one on a
host that refuses every crawler, is indexed by its list URL alone, so the words of its
URL and its rank can still find it. So is a doc whose only page is a shared bot-challenge
page (`[recrawl] challenge_sha1`): the page's text says nothing about the doc. Such a doc
takes the title and anchor text crawlerdb holds for it, when `text-index-crawlerdb-text`
(`isel.crawlerdbtext`) has stored them under `crawlerdb_text_root`.
`prior_file = "live"` takes the manifest of the
live selection run, so a build after a swap uses the new list. The same number is also
an `unsigned_long` doc-values field that breaks score ties: Lucene otherwise orders equal
scores by load order, so two builds of the same text could return different top-k sets.

The node shares its disk with the crawler. The flood stage blocks writes but not a merge
that is already running, so a build checks the free space itself before it loads and
before it merges.
"""

from __future__ import annotations

import http.client
import json
import logging
import re
import time
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import UTC, datetime
from hashlib import sha256
from math import ceil
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import duckdb
import pyarrow as pa
import pyarrow.compute as pc

from isel.config import Config, TextIndexCfg
from isel.io import (
    atomic_write_json,
    code_version,
    file_lock,
    open_duckdb,
    read_json,
    sql_str,
    utc_id,
    write_parquet_atomic,
)
from isel.urlnorm import md5_number_lower, url_words

log = logging.getLogger(__name__)

RETRY_STATUS = (429, 503)
# A lost connection has no status. The request may have run, so only a request that can
# run twice is sent again.
RESEND_STATUS = (None, *RETRY_STATUS)
DOC_FIELDS = ("url", "lang", "title", "description", "body")
URL_WORDS_FIELD = "url_words"          # the decoded URL: searched, never returned
ANCHOR_FIELD = "anchor"                # crawlerdb's anchor text: searched, never returned
TEXT_FIELDS = ("title", "description", "body", ANCHOR_FIELD)
# The selection model's list rank as a static score, the `rank_feature` of the mapping.
PRIOR_FIELD = "sel_prior"
LIVE_PRIOR = "live"                    # prior_file value: the live run's manifest
# Bulk-load mode: nothing searches the new index before the swap, and the Parquet is
# the source of truth, so a lost translog only costs a rebuild.
BUILD_SETTINGS = {"number_of_replicas": 0, "refresh_interval": "-1",
                  "translog.durability": "async"}
# Back to the defaults, read-only from here on.
SERVE_SETTINGS = {"index": {"refresh_interval": None, "translog.durability": None,
                            "blocks.write": True}}


class TextIndexError(RuntimeError):
    """Raised when OpenSearch refuses a request or a build check fails."""

    def __init__(self, message: str, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class OpenSearch:
    """A JSON client of one OpenSearch node; requests that can run twice are resent."""

    def __init__(self, base_url: str, timeout_s: float, retries: int, backoff_s: float,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.url = base_url
        self.timeout_s = timeout_s
        self.retries = retries
        self.backoff_s = backoff_s
        self.sleep = sleep

    def call(self, method: str, path: str, body: Any = None, ndjson: bytes | None = None,
             resend: bool = False) -> Any:
        """Sends one request; returns the decoded reply. Raises TextIndexError on non-2xx.

        With `resend`, a 429, a 503 or a lost connection sends the request again after a
        backoff: only for requests that do no harm when they run twice.
        """
        for attempt in range(self.retries + 1 if resend else 1):
            try:
                return self._send(method, path, body, ndjson)
            except TextIndexError as exc:
                if not resend or exc.status not in RESEND_STATUS or attempt == self.retries:
                    raise
                self.sleep(self.backoff_s * 2 ** attempt)
        raise AssertionError("unreachable")

    def _send(self, method: str, path: str, body: Any, ndjson: bytes | None) -> Any:
        if ndjson is not None:
            data, ctype = ndjson, "application/x-ndjson"
        else:
            data = None if body is None else json.dumps(body).encode()
            ctype = "application/json"
        request = urllib.request.Request(f"{self.url}{path}", data=data, method=method,
                                         headers={"Content-Type": ctype})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = exc.read()[:500].decode("utf-8", "replace")
            raise TextIndexError(f"{method} {path}: HTTP {exc.code} {detail}", exc.code) from exc
        except (OSError, http.client.HTTPException) as exc:
            # Refused, reset, timed out or cut short: the node may have run it.
            raise TextIndexError(f"{method} {path}: {exc!r}") from exc
        return json.loads(raw) if raw else {}

    def bulk(self, index: str, payload: bytes) -> int:
        """Indexes one NDJSON payload; returns its document count.

        Every action is an `index` with an explicit `_id`, so resending the whole
        payload after a 429, a 503 or a lost reply only rewrites the same documents.
        """
        path = f"/{index}/_bulk?filter_path=errors,items.*.status,items.*.error"
        for attempt in range(self.retries + 1):
            last = attempt == self.retries
            try:
                reply = self.call("POST", path, ndjson=payload)
            except TextIndexError as exc:
                if exc.status not in RESEND_STATUS or last:
                    raise
                self.sleep(self.backoff_s * 2 ** attempt)
                continue
            items = [next(iter(item.values())) for item in reply.get("items", [])]
            if not reply.get("errors"):
                return len(items)
            failed = [i for i in items if i.get("status", 200) >= 300]
            other = next((i for i in failed if i.get("status") not in RETRY_STATUS), None)
            if other is not None:
                raise TextIndexError(f"bulk into {index}: {other.get('error')}", other["status"])
            if last:
                raise TextIndexError(f"bulk into {index}: still rejected after "
                                     f"{self.retries} resends", failed[0]["status"])
            self.sleep(self.backoff_s * 2 ** attempt)
        raise AssertionError("unreachable")


def bulk_payloads(batches: Iterable[pa.RecordBatch], max_bytes: int,
                  prior_scale: float) -> Iterator[bytes]:
    """NDJSON `_bulk` bodies of at most `max_bytes`; a larger document goes alone.

    A row's `prior_rank` becomes `prior_scale / (rank + 1)`: a `rank_feature` must be
    positive and larger must mean better. A row without a rank gets no such field.
    `url_words` is the row's URL with its escapes and IDN labels decoded. A row may carry
    an `anchor`.
    """
    parts: list[bytes] = []
    size = 0
    for batch in batches:
        for row in batch.to_pylist():
            doc = {"doc_id": row["doc_id"],
                   **{f: row[f] for f in DOC_FIELDS if row[f] is not None}}
            if row.get(ANCHOR_FIELD) is not None:
                doc[ANCHOR_FIELD] = row[ANCHOR_FIELD]
            if row["url"] is not None:
                doc[URL_WORDS_FIELD] = url_words(row["url"])
            rank = row.get("prior_rank")
            if rank is not None:
                doc[PRIOR_FIELD] = prior_scale / (rank + 1)
            line = (b'{"index":{"_id":"%d"}}\n' % row["doc_id"]
                    + json.dumps(doc, ensure_ascii=False).encode() + b"\n")
            if parts and size + len(line) > max_bytes:
                yield b"".join(parts)
                parts, size = [], 0
            parts.append(line)
            size += len(line)
    if parts:
        yield b"".join(parts)


def parquet_scan(glob: str) -> str:
    return f"read_parquet({sql_str(glob)}, hive_partitioning=false)"


# The docs whose document has no title, description or body, in the tables of `pick_docs`.
# Only these take crawlerdb text.
TEXTLESS = "SELECT doc_id FROM winner WHERE NOT win.text UNION ALL SELECT doc_id FROM url_only"
# Written by each crawlerdb text pull into its dataset (`isel.crawlerdbtext`).
PULL_RECORD = "_PULL.json"


def pick_docs(con: duckdb.DuckDBPyConnection, text_root: Path, prior_file: str = "",
              challenge_sha1: Sequence[str] = ()) -> tuple[int, int, int, int, str]:
    """Picks the docs to index into the temp tables `winner` and `url_only`.

    Returns (docs with a text row, the challenge docs among them, URL-only docs, docs off
    the list, the SQL source of the text rows).

    `winner` holds each doc's newest row under `text_root` as `win`: the row's `fetched_at`
    (`t`) and file (`f`), whether it has text (`text`) and whether it is a challenge page
    (`c`). The page bodies are not read, so they are never sorted. A row with text beats
    any row without it, such as an empty WAF page, which older archives stored; a doc with
    no text still gets a document, as its URL's words can find it. A tie on `fetched_at`
    goes to the larger file name. `*.parquet` skips `.parquet.tmp` files.

    A row whose `payload_sha1` is in `challenge_sha1` is a shared bot-challenge page: the
    same text under many URLs. It counts as a row without text, and a doc whose winner it
    is keeps its URL and rank but none of the page's text, like a URL-only doc.

    `prior_file` is a Parquet glob of the list's `doc_id`, `rank` and `url`. With it, only
    docs on the list are kept; the docs off it are counted. A listed doc with no text row
    gets a row in `url_only`: its list URL and rank. A doc can be on the list twice, under
    two URLs with one canonical form, so it takes its best rank, the URL listed at that
    rank, and one row.
    """
    if next(text_root.glob("**/*.parquet"), None) is None:
        raise TextIndexError(f"no text Parquet under {text_root}")
    files = (f"read_parquet({sql_str(str(text_root / '**' / '*.parquet'))}, "
             "filename=true, hive_partitioning=false)")
    challenge = "false"
    if challenge_sha1:
        hashes = ", ".join(sql_str(h) for h in challenge_sha1)
        challenge = f"coalesce(payload_sha1 IN ({hashes}), false)"
    # `c` comes last, so it never decides the winner.
    winners = f"""SELECT doc_id, max({{'text': NOT {challenge} AND (coalesce(text_len, 0) > 0
                                               OR title IS NOT NULL OR description IS NOT NULL),
                                       't': fetched_at, 'f': filename, 'c': {challenge}}}) AS win
                  FROM {files} GROUP BY doc_id"""
    listed = parquet_scan(prior_file)
    if prior_file:
        ranks = f"SELECT doc_id, min(rank) AS prior_rank FROM {listed} GROUP BY doc_id"
        source = f"""SELECT w.doc_id, w.win, r.prior_rank FROM ({winners}) w
                     LEFT JOIN ({ranks}) r ON w.doc_id = r.doc_id"""
    else:
        source = f"SELECT doc_id, win, NULL::BIGINT AS prior_rank FROM ({winners})"
    con.execute(f"CREATE OR REPLACE TEMP TABLE winner AS {source}")
    rows, ranked = con.execute("SELECT count(*), count(prior_rank) FROM winner").fetchone()
    con.execute("CREATE OR REPLACE TEMP TABLE url_only "
                "(doc_id UBIGINT, url VARCHAR, prior_rank BIGINT)")
    if prior_file:
        con.execute("DELETE FROM winner WHERE prior_rank IS NULL")
        # Only the docs without text keep their URL, so the list's 64M URLs are never
        # all held in memory.
        con.execute(f"""INSERT INTO url_only
            SELECT p.doc_id, arg_min(p.url, p.rank), min(p.rank)
            FROM {listed} p ANTI JOIN winner w ON p.doc_id = w.doc_id GROUP BY p.doc_id""")
    (url_only,) = con.execute("SELECT count(*) FROM url_only").fetchone()
    (challenges,) = con.execute("SELECT count(*) FROM winner WHERE win.c").fetchone()
    texts, off_list = (ranked, rows - ranked) if prior_file else (rows, 0)
    return int(texts), int(challenges), int(url_only), int(off_list), files


def build_lock_path(cfg: Config) -> Path:
    """The lock a build holds; a crawlerdb text pull holds it too (`isel.crawlerdbtext`)."""
    return cfg.work_dir / "text_index" / "build.lock"


def crawlerdb_text_old(root: Path) -> Path:
    """Where a crawlerdb text pull moves the dataset it replaces, until its new one is in."""
    return root.with_name(root.name + ".old")


def crawlerdb_text_dir(root: Path) -> Path:
    """The crawlerdb text dataset: `root`, or the old one if a pull died between renames."""
    old = crawlerdb_text_old(root)
    return old if not root.exists() and old.exists() else root


def read_pull_record(root: Path) -> dict[str, Any] | None:
    """The pull record (`PULL_RECORD`) of the dataset under `root`; None without one.

    A pull writes it into the dataset before the dataset takes its place, so it always
    describes the rows beside it: the live run whose list it read and when it started.
    """
    return read_json(crawlerdb_text_dir(root) / PULL_RECORD)


def _take_crawlerdb_text(con: duckdb.DuckDBPyConnection, root: Path | None,
                         max_docs: int) -> int:
    """Fills the temp table `crawlerdb_text` for the docs of `TEXTLESS`; returns its rows.

    A row is the title and anchor text a doc takes from the dataset under `root`. A title
    or an anchor on more than `max_docs` of these docs is dropped, each on its own. Such a
    title is a challenge or error page that the crawler stored ("Just a moment..."), and
    such an anchor is a navigation link ("Menu"): crawlerdb keeps only the first anchor.
    """
    found = "(SELECT NULL::UBIGINT AS doc_id, NULL AS title, NULL AS anchor WHERE false)"
    root = crawlerdb_text_dir(root) if root is not None else None
    if root is not None and next(root.glob("*.parquet"), None) is not None:
        found = parquet_scan(str(root / "*.parquet"))
    con.execute(f"""CREATE OR REPLACE TEMP TABLE crawlerdb_text AS
        WITH found AS MATERIALIZED (
            SELECT f.doc_id, f.title::VARCHAR AS title, f.anchor::VARCHAR AS anchor
            FROM {found} f SEMI JOIN ({TEXTLESS}) t ON f.doc_id = t.doc_id),
        kept AS (
            SELECT doc_id,
                   CASE WHEN count(*) OVER (PARTITION BY title) <= {int(max_docs)}
                        THEN title END AS title,
                   CASE WHEN count(*) OVER (PARTITION BY anchor) <= {int(max_docs)}
                        THEN anchor END AS anchor
            FROM found)
        SELECT * FROM kept WHERE title IS NOT NULL OR anchor IS NOT NULL""")
    (docs,) = con.execute("SELECT count(*) FROM crawlerdb_text").fetchone()
    return int(docs)


def latest_docs(con: duckdb.DuckDBPyConnection, text_root: Path, batch_rows: int,
                prior_file: str = "", challenge_sha1: Sequence[str] = (),
                crawlerdb_text_root: Path | None = None, crawlerdb_text_max_docs: int = 0,
                ) -> tuple[int, int, int, int, int, pa.RecordBatchReader]:
    """One row per doc to index, as `pick_docs` picks them.

    Returns (docs with a text row, the challenge docs among them, URL-only docs, docs off
    the list, docs with crawlerdb text, batches).

    A doc with a text row takes the fields of its winner, read in a second pass. A challenge
    doc keeps only the row's URL, and a URL-only doc has its list URL. A doc whose document
    would have no title, description or body takes the `title` and `anchor` that the
    dataset under `crawlerdb_text_root` holds for it. A doc with text of its own never does.
    """
    texts, challenges, url_only, off_list, files = pick_docs(con, text_root, prior_file,
                                                             challenge_sha1)
    crawlerdb_texts = _take_crawlerdb_text(con, crawlerdb_text_root, crawlerdb_text_max_docs)
    own = ", ".join("s.url" if f == "url" else f"CASE WHEN NOT w.win.c THEN s.{f} END AS {f}"
                    for f in DOC_FIELDS)
    bare = ", ".join(f if f == "url" else f"NULL AS {f}" for f in DOC_FIELDS)
    fields = ", ".join("coalesce(d.title, c.title) AS title" if f == "title" else f"d.{f}"
                       for f in DOC_FIELDS)
    reader = con.execute(f"""SELECT d.doc_id, {fields}, c.anchor AS {ANCHOR_FIELD}, d.prior_rank
        FROM (SELECT s.doc_id, {own}, w.prior_rank
              FROM {files} s JOIN winner w ON s.doc_id = w.doc_id
               AND s.fetched_at = w.win.t AND s.filename = w.win.f
              UNION ALL SELECT doc_id, {bare}, prior_rank FROM url_only) d
        LEFT JOIN crawlerdb_text c ON d.doc_id = c.doc_id""").to_arrow_reader(batch_rows)
    return texts, challenges, url_only, off_list, crawlerdb_texts, reader


def _text_bytes(batch: pa.RecordBatch) -> int:
    """UTF-8 bytes of the searchable text, the base of the size projection."""
    return sum(pc.sum(pc.binary_length(batch.column(f))).as_py() or 0 for f in TEXT_FIELDS)


def _load(client: OpenSearch, t: TextIndexCfg, index: str,
          batches: Iterable[pa.RecordBatch]) -> tuple[int, int]:
    """Bulk-loads `batches` with at most `bulk_workers` requests in flight."""
    text_bytes = 0

    def counted() -> Iterator[pa.RecordBatch]:
        nonlocal text_bytes
        for batch in batches:
            text_bytes += _text_bytes(batch)
            yield batch

    indexed = sent = 0
    started = time.monotonic()
    with ThreadPoolExecutor(t.bulk_workers) as pool:
        pending: set[Future[int]] = set()
        for payload in bulk_payloads(counted(), t.bulk_bytes, t.prior_scale):
            if len(pending) >= t.bulk_workers:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                indexed += sum(f.result() for f in done)
            pending.add(pool.submit(client.bulk, index, payload))
            sent += 1
            if sent % t.progress_every == 0:
                log.info("%s: %d docs indexed in %.0f s", index, indexed,
                         time.monotonic() - started)
        indexed += sum(f.result() for f in pending)
    return indexed, text_bytes


def _copies(client: OpenSearch, index: str) -> list[dict[str, Any]]:
    stats = client.call("GET", f"/{index}/_stats?level=shards", resend=True)
    return [c for shard in stats["indices"][index]["shards"].values() for c in shard]


def _wait_for_leases(client: OpenSearch, index: str, timeout_s: float) -> bool:
    """True once every retention lease is past the last operation; False after `timeout_s`.

    Until then the merge keeps a `_recovery_source` copy of each document, the
    excluded body included.
    """
    deadline = time.monotonic() + timeout_s
    while not all(lease["retaining_seq_no"] > c["seq_no"]["max_seq_no"]
                  for c in _copies(client, index) for lease in c["retention_leases"]["leases"]):
        if time.monotonic() > deadline:
            return False
        client.sleep(1.0)
    return True


def _history_released(client: OpenSearch, index: str) -> bool:
    """True if the last commit retains no operation, so the merge dropped every copy."""
    return all(int(c["commit"]["user_data"]["min_retained_seq_no"]) > c["seq_no"]["max_seq_no"]
               for c in _copies(client, index))


def _force_merge(client: OpenSearch, index: str, segments: int) -> None:
    """Merges as a task and polls it, so a long merge outlives no HTTP timeout.

    The merge only commits the new segments; searches keep the old ones open, and their
    files stay on disk, until a refresh. A shard without searches for 30 s skips the
    scheduled refreshes, so every poll refreshes: a merged shard frees its old files
    while the next one merges, instead of all shards at the end.
    """
    reply = client.call("POST", f"/{index}/_forcemerge?max_num_segments={segments}"
                                "&wait_for_completion=false")
    while True:
        task = client.call("GET", f"/_tasks/{reply['task']}", resend=True)
        client.call("POST", f"/{index}/_refresh", resend=True)
        if task.get("completed"):
            break
        client.sleep(1.0)
    if task.get("error") or task["response"]["_shards"]["failed"]:
        raise TextIndexError(f"force merge of {index} failed: "
                             f"{task.get('error') or task['response']}")


def _ensure_room(client: OpenSearch, t: TextIndexCfg, need: int, what: str) -> None:
    """Raises unless the node can write `need` more bytes and stay out of the flood stage.

    One node only. The flood stage blocks writes, but a merge that is running goes on and
    can fill the disk the node shares with the crawler.
    """
    reply = client.call("GET", "/_nodes/stats/fs?filter_path=nodes.*.fs.total", resend=True)
    fs = next(iter(reply["nodes"].values()))["fs"]["total"]
    floor = t.flood_free_ratio * fs["total_in_bytes"]
    if fs["available_in_bytes"] - need < floor:
        raise TextIndexError(f"{what} needs {need} bytes, but {fs['available_in_bytes']} "
                             f"are free and the flood stage keeps {floor:.0f}")


def _check_fields(properties: dict[str, Any], t: TextIndexCfg) -> None:
    """Raises unless every query field is a text field of the mapping.

    `multi_match` skips a field the index lacks, so a misspelt name would only lower
    recall; `combined_fields` also needs one analyzer for all its fields.
    """
    analyzers = {}
    for spec in t.fields:
        name = spec.partition("^")[0]
        field = properties.get(name, {})
        if field.get("type") != "text":
            raise TextIndexError(f"text_index.fields: {name} is not a text field of the index")
        analyzers[name] = field.get("analyzer", "default")
    if t.query_type == "combined_fields" and len(set(analyzers.values())) > 1:
        raise TextIndexError(f"combined_fields needs one analyzer, got {analyzers}")
    # A `rescore_query` on a field the index lacks matches nothing, so the prior would
    # quietly stop counting on an older index.
    if t.prior_boost > 0 and properties.get(PRIOR_FIELD, {}).get("type") != "rank_feature":
        raise TextIndexError(f"{PRIOR_FIELD} is not a rank_feature field of the index")


def _physical(alias: str) -> re.Pattern[str]:
    # Only this alias's own builds: "isel-text" must not match "isel-text-v2-...".
    return re.compile(re.escape(alias) + r"-\d{8}t\d{12}z")


def _builds(client: OpenSearch, alias: str) -> list[str]:
    """This alias's physical indices, oldest first: the names sort by their UTC id."""
    names = client.call("GET", f"/_cat/indices/{alias}-*?format=json&h=index", resend=True)
    return sorted(n["index"] for n in names if _physical(alias).fullmatch(n["index"]))


def _aliased(client: OpenSearch, alias: str) -> list[str]:
    try:
        return sorted(client.call("GET", f"/_alias/{alias}", resend=True))
    except TextIndexError as exc:
        if exc.status == 404:
            return []
        raise


def _drop(client: OpenSearch, index: str) -> None:
    try:
        client.call("DELETE", f"/{index}")
    except TextIndexError:
        log.exception("could not delete the failed index %s", index)


def _swap(client: OpenSearch, alias: str, index: str, previous: list[str]) -> None:
    """Moves `alias` from `previous` to `index` in one call.

    If the call fails, the alias shows what happened: if it names `index`, only the
    reply was lost; if not, the new index is dropped and the alias stays as it was.
    """
    try:
        client.call("POST", "/_aliases", {"actions": [
            *({"remove": {"index": i, "alias": alias}} for i in previous),
            {"add": {"index": index, "alias": alias}}]})
    except TextIndexError:
        if index in _aliased(client, alias):
            log.warning("%s moved to %s; only the reply was lost", alias, index)
            return
        _drop(client, index)
        raise


def _build_record(cfg: Config, name: str) -> dict[str, Any] | None:
    """The build record of physical index `name`, with its `started_at` (the UTC id)."""
    out = read_json(cfg.work_dir / "text_index" / "build" / f"{name}.json")
    if out is None:
        return None
    started = datetime.strptime(name[len(cfg.text_index.alias) + 1:].upper(),
                                "%Y%m%dT%H%M%S%fZ")
    return {**out, "started_at": started.replace(tzinfo=UTC)}


def alias_build(cfg: Config, client: OpenSearch) -> dict[str, Any] | None:
    """The build record of the alias's only index.

    None if the alias names no index or several, or the index has no build record.
    """
    t = cfg.text_index
    names = _aliased(client, t.alias)
    if len(names) != 1 or not _physical(t.alias).fullmatch(names[0]):
        return None
    return _build_record(cfg, names[0])


def build_records(cfg: Config, client: OpenSearch) -> list[dict[str, Any]]:
    """The build records of the alias's physical indices, oldest first.

    `keep_prev` leaves the previous build next to the aliased one; an index without a
    record (a killed build) is left out.
    """
    records = (_build_record(cfg, n) for n in _builds(client, cfg.text_index.alias))
    return [r for r in records if r is not None]


def _pin_dir(cfg: Config) -> Path:
    return cfg.work_dir / "text_index" / "pins"


def pins(cfg: Config) -> dict[str, dict[str, Any]]:
    """Physical index -> its pin: the indices a build must not delete."""
    out = {}
    for path in sorted(_pin_dir(cfg).glob("*.json")):
        data = read_json(path)
        if data is not None:
            out[path.stem] = data
    return out


def pin(cfg: Config, client: OpenSearch, index: str, holder: dict[str, Any]) -> bool:
    """Keeps `index` through later builds; False if it is already gone.

    It takes the build lock, so a build cannot delete the index between the check and
    the pin.
    """
    with file_lock(build_lock_path(cfg)):
        if index not in _builds(client, cfg.text_index.alias):
            return False
        atomic_write_json(_pin_dir(cfg) / f"{index}.json", holder)
    return True


def unpin(cfg: Config, index: str) -> None:
    (_pin_dir(cfg) / f"{index}.json").unlink(missing_ok=True)


def resolve_prior(cfg: Config) -> tuple[str, str | None]:
    """The prior's Parquet glob and its run label; `"live"` reads the live run's manifest.

    Raises:
        TextIndexError: If selectdb has no single live run.
        ManifestError: If that run's files fail their checksums.
    """
    prior = cfg.text_index.prior_file
    if prior != LIVE_PRIOR:
        return prior, None
    from isel.manifest import validate_run
    from isel.selectdb import connect

    conn = connect(cfg, cfg.selectdb.reader_dsn_env, read_only=True)
    try:
        rows = conn.execute("SELECT run_label FROM public.model_runs WHERE status = 'live'"
                            ).fetchall()
    finally:
        conn.close()
    if len(rows) != 1:
        raise TextIndexError(f"expected one live run, found {len(rows)}")
    ((label,),) = rows
    run_dir = cfg.work_dir / "full" / "selection" / f"run={label}"
    validate_run(run_dir)
    return str(run_dir / "manifest" / "*.parquet"), label


def build(cfg: Config, client: OpenSearch, text_root: Path,
          now: datetime | None = None) -> dict[str, Any]:
    """Builds a new index from `text_root` and makes it the alias's only index.

    Raises:
        LockBusy: If another build holds `text_index/build.lock`: a second build would
            delete the first one's index.
        TextIndexError: If a request fails, the disk lacks room, or the index does not
            hold every doc; the new index is then deleted and the alias is left as it was.
    """
    t = cfg.text_index
    spec_bytes = Path(t.settings_file).read_bytes()
    spec = json.loads(spec_bytes)
    _check_fields(spec["mappings"]["properties"], t)
    index = f"{t.alias}-{utc_id(now).lower()}"
    settings = {**spec.get("settings", {}), **BUILD_SETTINGS, "number_of_shards": t.shards}
    built = cfg.work_dir / "text_index" / "build"
    started = time.monotonic()
    prior_file, prior_run = resolve_prior(cfg)
    with file_lock(build_lock_path(cfg)):
        # Read under the lock a pull holds while it replaces the dataset: the same rows.
        pull = (read_pull_record(Path(t.crawlerdb_text_root))
                if t.crawlerdb_text_root else None)
        con = open_duckdb(cfg, cfg.work_dir / "text_index" / "tmp")
        try:
            texts, challenges, url_only, off_list, crawlerdb_texts, batches = latest_docs(
                con, text_root, t.read_batch_rows, prior_file, cfg.recrawl.challenge_sha1,
                Path(t.crawlerdb_text_root) if t.crawlerdb_text_root else None,
                t.crawlerdb_text_max_docs)
            if prior_file and not texts:
                raise TextIndexError(f"no doc of {text_root} is on the list of {prior_file}")
            rows = texts + url_only
            # A build killed before it could delete its index left it unaliased and
            # without a manifest; it would add to this build's disk peak.
            aliased = set(_aliased(client, t.alias))
            strays = [n for n in _builds(client, t.alias)
                      if n < index and n not in aliased and not (built / f"{n}.json").exists()]
            for name in strays:
                client.call("DELETE", f"/{name}")
            _ensure_room(client, t, 2 * rows * t.expected_bytes_per_doc, f"loading {rows} docs")
            client.call("PUT", f"/{index}", {**spec, "settings": settings})
            try:
                loading = time.monotonic()
                indexed, text_bytes = _load(client, t, index, batches)
                load_s = time.monotonic() - loading
                client.call("POST", f"/{index}/_refresh", resend=True)
                docs = client.call("GET", f"/{index}/_count", resend=True)["count"]
                if docs != rows:
                    raise TextIndexError(f"{index} holds {docs} docs, expected {rows}")
                client.call("POST", f"/{index}/_flush", resend=True)
                if not _wait_for_leases(client, index, t.lease_wait_s):
                    raise TextIndexError(f"the retention leases of {index} did not pass its "
                                         f"last operation in {t.lease_wait_s} s; a merge now "
                                         "would keep every document's recovery source")
                store = client.call("GET", f"/{index}/_stats/store", resend=True)
                _ensure_room(client, t,
                             store["indices"][index]["primaries"]["store"]["size_in_bytes"],
                             f"merging {index}")
                # The merge also keeps the copies at or above the last safe commit, and a
                # commit is safe only once the global checkpoint is persisted. The leases
                # passing means it moved, so a new commit is safe.
                client.call("POST", f"/{index}/_flush?force=true", resend=True)
                _force_merge(client, index, t.force_merge_segments)
                pruned = _history_released(client, index)
                client.call("PUT", f"/{index}/_settings", SERVE_SETTINGS)
                previous = _aliased(client, t.alias)
            except BaseException:
                _drop(client, index)
                raise
            _swap(client, t.alias, index, previous)
        finally:
            con.close()
        # Only older builds: a newer one may still be loading. A rank job's pin keeps G's
        # index until G is written.
        pinned = sorted(pins(cfg))
        keep = {index, *pinned, *(previous if t.keep_prev else ())}
        deleted = [n for n in _builds(client, t.alias) if n < index and n not in keep]
        for name in deleted:
            client.call("DELETE", f"/{name}")
        stats = client.call("GET", f"/{index}/_stats/store,segments"
                                   "?include_segment_file_sizes=true",
                            resend=True)["indices"][index]["primaries"]
        # The store can still hold the unmerged segments' files for a few seconds after
        # the merge; the live segments are the index itself.
        size = sum(f["size_in_bytes"] for f in stats["segments"]["file_sizes"].values())
        total_s = time.monotonic() - started
        out = {
            "index": index, "alias": t.alias, "text_root": str(text_root), "rows": rows,
            "indexed": indexed, "docs": docs, "text_bytes": text_bytes,
            "store_bytes": stats["store"]["size_in_bytes"], "segment_bytes": size,
            "bytes_per_doc": size / docs if docs else None,
            "bytes_per_text_byte": size / text_bytes if text_bytes else None,
            "segments": stats["segments"]["count"], "recovery_source_pruned": pruned,
            "load_s": round(load_s, 3), "total_s": round(total_s, 3),
            "docs_per_s_load": round(rows / load_s, 1) if load_s else None,
            "previous": previous, "deleted": deleted, "pinned": pinned, "strays": strays,
            "prior_file": prior_file, "prior_run": prior_run,
            "prior_docs": rows if prior_file else 0, "fallback_docs": url_only,
            "challenge_docs": challenges, "docs_off_list": off_list,
            "crawlerdb_text_docs": crawlerdb_texts,
            "crawlerdb_text_run": pull and {"prior_run": pull.get("prior_run"),
                                            "started_at": pull.get("started_at")},
            "settings_sha256": sha256(spec_bytes).hexdigest(), "config_sha256": cfg.sha256(),
            "code_version": code_version(),
        }
        atomic_write_json(built / f"{index}.json", out)
    return out


def query_body(t: TextIndexCfg, text: str) -> dict[str, Any]:
    """A search for `text` over `t.fields`; never `query_string`, so no query syntax.

    Equal scores are ordered by doc id, so the top k is the same after every build. The
    prior is a `rescore` of the best `t.prior_depth` text matches: over every match, it
    lets a popular page with a weak match replace a good match. `rescore` rules out the
    doc id sort, so `search` breaks those ties. `collapse` keeps one hit per host, while
    Google's top 10 often has two, so `search` also applies the host cap.

    With `prior_score_mode` "total" the prior adds `prior_boost × ln(scaling + S)` points;
    with "multiply" it scales the text score by `1 + prior_boost × ln(scaling + S)`, so its
    effect follows each query's BM25 scale. The constant 1 keeps a doc without a prior at
    its text score.
    """
    if t.query_type == "combined_fields":
        query = {"combined_fields": {"query": text, "fields": t.fields}}
    else:
        query = {"multi_match": {"query": text, "fields": t.fields, "type": t.query_type}}
    body: dict[str, Any] = {"query": query, "size": t.fetch_k if t.host_cap else t.k,
                            "_source": ["url"] if t.host_cap else False,
                            "track_total_hits": False}
    if t.prior_boost > 0:
        prior = {"rank_feature": {"field": PRIOR_FIELD, "boost": t.prior_boost,
                                  "log": {"scaling_factor": t.prior_scaling_factor}}}
        if t.prior_score_mode == "multiply":
            one = {"constant_score": {"filter": {"match_all": {}}, "boost": 1.0}}
            rescore = {"score_mode": "multiply", "query_weight": 1.0, "rescore_query_weight": 1.0,
                       "rescore_query": {"bool": {"should": [prior, one]}}}
        else:
            rescore = {"rescore_query": prior}
        body["rescore"] = {"window_size": ceil(t.prior_depth / t.shards),  # per shard
                           "query": rescore}
    else:
        body["sort"] = [{"_score": "desc"}, {"doc_id": "asc"}]
    return body


# A shard that fails a search fails it, instead of quietly returning fewer hits.
WHOLE = "allow_partial_search_results=false"


def cap_hosts(hits: list[dict[str, Any]], cap: int, k: int) -> list[str]:
    """The ids of the best `k` hits with at most `cap` per host; `www.` is the same host."""
    seen: Counter[str] = Counter()
    ids: list[str] = []
    for hit in hits:
        host = (urlsplit(hit["_source"]["url"]).hostname or "").removeprefix("www.")
        if seen[host] < cap:
            seen[host] += 1
            ids.append(hit["_id"])
            if len(ids) == k:
                break
    return ids


def search(client: OpenSearch, t: TextIndexCfg, text: str,
           index: str | None = None) -> tuple[list[str], float]:
    """The ids of the top `t.k` hits on `index` (default: the alias), and `took` in ms."""
    reply = client.call("POST", f"/{index or t.alias}/_search?{WHOLE}",
                        query_body(t, text), resend=True)
    hits = reply["hits"]["hits"]
    if t.prior_boost > 0:
        hits.sort(key=lambda h: (-h["_score"], int(h["_id"])))
    ids = cap_hosts(hits, t.host_cap, t.k) if t.host_cap else [h["_id"] for h in hits]
    return ids, float(reply["took"])


def msearch(client: OpenSearch, index: str,
            bodies: Sequence[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """The hits of each search in `bodies` on `index`, sent as one request.

    `_msearch` answers 200 and reports an error per search. Searches the node rejected
    (`RETRY_STATUS`) are sent again after a backoff, as `OpenSearch.call` does for a whole
    request; any other error raises, a failed shard included.
    """
    head = json.dumps({"allow_partial_search_results": False})
    hits: dict[int, list[dict[str, Any]]] = {}
    left = list(range(len(bodies)))
    for attempt in range(client.retries + 1):
        payload = "".join(f"{head}\n{json.dumps(bodies[n])}\n" for n in left).encode()
        reply = client.call("POST", f"/{index}/_msearch", ndjson=payload, resend=True)
        rejected = []
        for n, item in zip(left, reply["responses"], strict=True):
            if "error" not in item:
                hits[n] = item["hits"]["hits"]
            elif item["status"] in RETRY_STATUS and attempt < client.retries:
                rejected.append(n)
            else:
                raise TextIndexError(f"msearch on {index}: {str(item['error'])[:500]}",
                                     item["status"])
        if not rejected:
            return [hits[n] for n in range(len(bodies))]
        left = rejected
        client.sleep(client.backoff_s * 2 ** attempt)
    raise AssertionError("unreachable")


def present_ids(client: OpenSearch, alias: str, ids: list[str], chunk: int) -> set[str]:
    """The ids among `ids` that the index holds."""
    out: set[str] = set()
    for start in range(0, len(ids), chunk):
        part = ids[start:start + chunk]
        reply = client.call("POST", f"/{alias}/_search?{WHOLE}", {
            "query": {"ids": {"values": part}}, "size": len(part), "_source": False},
            resend=True)
        out.update(h["_id"] for h in reply["hits"]["hits"])
    return out


def evaluate_golden(cfg: Config, client: OpenSearch, batch_id: int,
                    now: datetime | None = None) -> dict[str, Any]:
    """Recall@k of one golden batch: each keyword's top k against its golden URLs."""
    from isel.golden import read_golden
    from isel.rankeval import run_eval

    t = cfg.text_index
    mapping = client.call("GET", f"/{t.alias}/_mapping", resend=True)
    _check_fields(next(iter(mapping.values()))["mappings"]["properties"], t)
    rows = read_golden(cfg.work_dir).filter(pc.field("batch_id") == batch_id).to_pylist()
    if not rows:
        raise TextIndexError(f"golden has no batch {batch_id}")
    judged: dict[int, set[str]] = {}
    keyword: dict[int, str] = {}
    tags: dict[str, set[int]] = {tag: set() for tag in cfg.golden.tags}
    for r in rows:
        judged.setdefault(r["query_id"], set()).add(str(md5_number_lower(r["canonical_url"])))
        keyword[r["query_id"]] = r["keyword"]
        for tag in r["tags"] or []:
            if tag in tags:
                tags[tag].add(r["query_id"])
    texts = sorted(set(keyword.values()))
    for text in texts[:t.warmup_queries]:
        search(client, t, text)
    replies = {text: search(client, t, text) for text in texts}
    ranked = {q: replies[keyword[q]][0] for q in judged}
    took = {q: replies[keyword[q]][1] for q in judged}
    every = sorted(set().union(*judged.values()))
    present = present_ids(client, t.alias, every, t.lookup_chunk)
    out = {"batch_id": batch_id, "alias": t.alias, "index": _aliased(client, t.alias),
           "k": t.k, "query_type": t.query_type, "fields": t.fields,
           "prior_score_mode": t.prior_score_mode, "prior_boost": t.prior_boost,
           "prior_depth": t.prior_depth, "host_cap": t.host_cap,
           **run_eval(judged, ranked, took, present, tags, t.k, cfg.eval.bootstrap_samples,
                      cfg.eval.bootstrap_seed)}
    run = utc_id(now)
    out_dir = cfg.work_dir / "text_index" / "eval"
    atomic_write_json(out_dir / f"{run}.json", out)
    write_parquet_atomic(pa.Table.from_pylist([
        {"query_id": q, "keyword": keyword[q], "judged": len(judged[q]),
         "present": len(judged[q] & present), "hits": len(ranked[q]),
         "found": len(judged[q] & set(ranked[q])), "took_ms": took[q], "ranked": ranked[q]}
        for q in sorted(judged)]), out_dir / f"{run}.queries.parquet")
    return out
