"""A learned re-ranking of the text index's best hits, for `isel rank`.

Data shape:

- `Recipe`: how a model's candidates and features are made. It belongs to the model, so
  it lives in the bundle and not in the config: a model is only right on the candidates
  and features it was trained on.
- `Candidate`: a page that one of the recipe's pools returned for a keyword, with its
  BM25 in each field.
- `Bundle` at `work/ltr/<day>-<sha12>/`: `meta.json` (the recipe, the features with their
  training mean and sd, the sha256 of the other files), `model-<n>.txt` and
  `history.parquet`. The name ends in the hash of `meta.json`, so a name in the config
  pins every byte of the bundle.

- `Rows` at `work/ltr/rows/<G>.parquet`: every keyword's candidates on G's pinned index,
  as G was ranked, with where they came from (`meta`). They are what `isel.ltrtrain`
  learns from, so a model is trained on exactly the candidates it ranks.

`collect` takes a whole batch's candidates once: each keyword's are the union of the
recipe's pools, and the crawl export gives their inlinks. `rerank` scores them with one
bundle. Their features come from the hits (`text_features`), from the hosts that Google
showed for past golden keywords (`History`) and from the inlink counts
(`link_features`). The models' scores are summed, and the host cap gives the top k.

Training calls the same feature functions (`matrix`) on saved rows, so a feature has one
definition. A batch whose features moved away from the training data is refused
(`check_drift`): a broken input gives wrong scores, not an exception.
"""

from __future__ import annotations

import json
import logging
import re
import time
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import lightgbm as lgb
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from sklearn.feature_extraction.text import TfidfVectorizer

from isel.config import Config, TextIndexCfg
from isel.io import (
    LockBusy,
    open_duckdb,
    read_json,
    sql_str,
    write_dir_atomic,
    write_parquet_atomic,
)
from isel.textindex import PRIOR_FIELD, OpenSearch, cap_hosts, msearch, query_body

log = logging.getLogger(__name__)

LTR_DIR = "ltr"                      # under work_dir: a directory per bundle, rows/, auto/
META, HISTORY = "meta.json", "history.parquet"
ANALYZER = "text"                    # of the index's title, as in config/text_index/icu.json
TITLE, BODY, URL_WORDS = "title", "body", "url_words"
NO_RANK = 11.0                       # mean rank of a host no past keyword showed: below 10

TEXT_FEATURES = (
    "bt", "bb", "bu",                # BM25 of title, body, URL words
    "tx", "fb",                      # best weighted field; the same scaled by the list rank
    "n_bt", "n_bb", "n_bu", "n_tx", "n_fb",     # the five above over the keyword's best
    "cov_t", "cov_u",                # share of the keyword's tokens in the title, the URL
    "ex_t", "st_t",                  # the title holds, starts with the whole keyword
    "len_t", "ratio_t", "ntok",      # title length, keyword length over it, tokens
    "lp",                            # ln(1 + sel_prior), the list rank
    "depth", "url_len", "has_q", "is_root", "digits",
    "same_script", "lang_share", "en",          # page language against keyword and top hits
)
HISTORY_FEATURES = ("h_all", "h_script", "h_hp", "h_pos", "h_knn", "h_knn_hp")
LINK_FEATURES = ("lnin", "lnext")
FEATURES = (*TEXT_FEATURES, *HISTORY_FEATURES, *LINK_FEATURES)

HISTORY_SCHEMA = pa.schema([
    ("query_id", pa.int64()), ("keyword", pa.string()), ("rank", pa.int32()),
    ("host", pa.string()), ("path", pa.string())])      # path: host/first path segment
ROWS_SCHEMA = pa.schema([
    ("keyword", pa.string()), ("id", pa.string()), ("url", pa.string()),
    ("title", pa.string()), ("lang", pa.string()), ("prior", pa.float64()),
    ("bm25", pa.list_(pa.float64())), ("first_pos", pa.int32()),
    ("inlinks", pa.int64()), ("inlinks_external", pa.int64())])   # null: no export


class LtrError(RuntimeError):
    """Raised when a bundle or its inputs cannot rank a batch."""


@dataclass(frozen=True)
class Pool:
    """One candidate query: the text query, rescored by the list rank."""

    prior_boost: float
    prior_depth: int


@dataclass(frozen=True)
class Recipe:
    fields: tuple[str, ...]          # `name^weight`, as text_index.fields
    minimum_should_match: str
    pools: tuple[Pool, ...]          # the first one also defines `fb` and `lang_share`
    pool_k: int                      # hits per pool
    host_cap: int                    # hits per host in the top k
    score_digits: int                # BM25 decimals kept
    title_chars: int                 # title characters read
    lang_top: int                    # first pool's hits that define `lang_share`
    history_batch: int               # last golden batch in the history
    ngrams: tuple[int, int]          # character n-grams that make two keywords similar
    neighbours: int                  # past keywords that vote, the most similar ones ...
    min_similarity: float            # ... from this cosine on
    script_pseudo: float             # pseudo keywords behind a host's rate in one script

    @classmethod
    def from_json(cls, d: Mapping[str, Any]) -> Recipe:
        return cls(**{**d, "fields": tuple(d["fields"]), "ngrams": tuple(d["ngrams"]),
                      "pools": tuple(Pool(**p) for p in d["pools"])})


def pools_of(recipe: Recipe) -> tuple[Any, ...]:
    """The parts of a recipe that make the candidates: recipes equal in them share rows."""
    return (recipe.fields, recipe.minimum_should_match, recipe.pools, recipe.pool_k,
            recipe.score_digits, recipe.title_chars)


@dataclass(frozen=True)
class Candidate:
    id: str                          # decimal u64 doc id; never a float
    url: str
    title: str
    lang: str
    prior: float                     # sel_prior
    bm25: tuple[float, ...]          # per recipe field, unweighted; 0 without a match
    first_pos: int | None            # position in the recipe's first pool


# ---------------------------------------------------------------- text features


def fold(text: str) -> str:
    """Lower case without accents, close to the index's `icu_folding`."""
    return "".join(ch for ch in unicodedata.normalize("NFKD", text).casefold()
                   if not unicodedata.combining(ch))


def script(text: str) -> str:
    """The script most letters of `text` use; any kana makes it Japanese."""
    seen: Counter[str] = Counter()
    for ch in text:
        if not ch.isalpha():
            continue
        name = unicodedata.name(ch, "")
        if name.startswith(("HIRAGANA", "KATAKANA")):
            return "kana"
        seen["han" if name.startswith("CJK") else name.split(" ")[0].lower()] += 1
    return max(seen, key=seen.__getitem__) if seen else "none"


def host_path(url: str) -> tuple[str, str]:
    """The host without `www.`, as `cap_hosts` groups it, and host/first path segment."""
    parts = urlsplit(url)
    host = (parts.hostname or "").removeprefix("www.")
    return host, f"{host}/{next((s for s in parts.path.split('/') if s), '')}"


def text_features(recipe: Recipe, keyword: str, tokens: Sequence[str],
                  cands: Sequence[Candidate]) -> np.ndarray:
    """One row of `TEXT_FEATURES` per candidate of one keyword."""
    specs = [f.partition("^") for f in recipe.fields]
    names = [name for name, _, _ in specs]
    bm25 = np.array([c.bm25 for c in cands], np.float64)
    lp = np.log1p(np.array([c.prior for c in cands], np.float64))
    best = (bm25 * [float(w or 1) for _, _, w in specs]).max(axis=1)
    scaled = best * (1 + recipe.pools[0].prior_boost * lp)
    title, body, url_words = (bm25[:, names.index(f)] for f in (TITLE, BODY, URL_WORDS))
    scores = [title, body, url_words, best, scaled]
    of_best = [s / max(s.max(), 1e-6) for s in scores]

    toks, kw, kw_script = [fold(t) for t in tokens], fold(keyword).strip(), script(keyword)
    langs = Counter(c.lang for c in cands
                    if c.first_pos is not None and c.first_pos < recipe.lang_top)
    rest = []
    for c, prior in zip(cands, lp, strict=True):
        page, url, parts = fold(c.title), fold(unquote(c.url)), urlsplit(c.url)
        depth = sum(bool(s) for s in parts.path.split("/"))
        rest.append((
            sum(t in page for t in toks) / max(len(toks), 1),
            sum(t in url for t in toks) / max(len(toks), 1),
            kw in page, page.startswith(kw), len(page), len(kw) / max(len(page), 1), len(toks),
            prior, depth, len(c.url), bool(parts.query), depth == 0,
            re.search(r"\d{5,}", parts.path) is not None,
            script(c.title) == kw_script, langs[c.lang] / recipe.lang_top, c.lang == "en"))
    return np.column_stack([*scores, *of_best, np.array(rest, np.float64)]).astype(np.float32)


# ---------------------------------------------------------------- history features


def history_rows(golden: pa.Table, last_batch: int) -> pa.Table:
    """`HISTORY_SCHEMA` rows of the golden batches up to `last_batch`."""
    rows = [r for r in golden.select(["batch_id", "query_id", "keyword", "rank",
                                      "canonical_url"]).to_pylist() if r["batch_id"] <= last_batch]
    places = [host_path(r["canonical_url"]) for r in rows]
    return pa.table({
        **{c: [r[c] for r in rows] for c in ("query_id", "keyword", "rank")},
        "host": [host for host, _ in places], "path": [path for _, path in places],
    }, schema=HISTORY_SCHEMA)


def history_before(golden: pa.Table, before: datetime) -> tuple[pa.Table, int]:
    """History rows of the golden batches created before `before`, and the newest of them.

    A batch's answers are known only once it is created: a history cut later holds them.
    """
    when = pa.scalar(before, golden.schema.field("batch_created_at").type)
    older = golden.filter(pc.less(golden["batch_created_at"], when))
    last = pc.max(older["batch_id"]).as_py() or 0
    return history_rows(older, last), last


class History:
    """The hosts and paths that Google showed for past golden keywords."""

    def __init__(self, recipe: Recipe, rows: pa.Table) -> None:
        self.recipe = recipe
        keywords: dict[int, str] = {}
        hosts: dict[int, dict[str, None]] = defaultdict(dict)     # ordered sets
        paths: dict[int, dict[str, None]] = defaultdict(dict)
        ranks: dict[str, list[int]] = defaultdict(list)
        for r in rows.to_pylist():
            keywords.setdefault(r["query_id"], r["keyword"])
            hosts[r["query_id"]][r["host"]] = None
            paths[r["query_id"]][r["path"]] = None
            ranks[r["host"]].append(r["rank"])
        self.hosts = [list(hosts[q]) for q in keywords]
        self.paths = [list(paths[q]) for q in keywords]
        self.mean_rank = {h: sum(v) / len(v) for h, v in ranks.items()}
        scripts = [script(kw) for kw in keywords.values()]
        self.scripts = Counter(scripts)
        self.host_count = Counter(h for hs in self.hosts for h in hs)
        self.path_count = Counter(p for ps in self.paths for p in ps)
        self.script_host = Counter((s, h) for s, hs in zip(scripts, self.hosts, strict=True)
                                   for h in hs)
        self.vectorizer = TfidfVectorizer(analyzer="char_wb", ngram_range=recipe.ngrams,
                                          sublinear_tf=True)
        self.past = self.vectorizer.fit_transform([fold(kw) for kw in keywords.values()]).T

    def _votes(self, keyword: str) -> tuple[dict[str, float], dict[str, float]]:
        """The similarity-weighted share of similar past keywords that showed a host, a path."""
        similar = (self.vectorizer.transform([fold(keyword)]) @ self.past).tocsr()
        # Equal similarities are ordered by past keyword, so the cut is the same everywhere.
        order = np.lexsort((similar.indices, -np.round(similar.data, 9)))
        hosts: dict[str, float] = defaultdict(float)
        paths: dict[str, float] = defaultdict(float)
        total = 1.0
        for n in order[:self.recipe.neighbours]:
            if similar.data[n] < self.recipe.min_similarity:
                break
            weight = similar.data[n] ** 2
            total += weight
            for h in self.hosts[similar.indices[n]]:
                hosts[h] += weight
            for p in self.paths[similar.indices[n]]:
                paths[p] += weight
        return ({h: v / total for h, v in hosts.items()},
                {p: v / total for p, v in paths.items()})

    def features(self, keyword: str, cands: Sequence[Candidate]) -> np.ndarray:
        """One row of `HISTORY_FEATURES` per candidate of one keyword."""
        pseudo, kw_script = self.recipe.script_pseudo, script(keyword)
        near_host, near_path = self._votes(keyword)
        out = []
        for host, path in (host_path(c.url) for c in cands):
            share = self.host_count[host] / len(self.hosts)
            in_script = ((self.script_host[kw_script, host] + pseudo * share)
                         / (self.scripts[kw_script] + pseudo))
            out.append((np.log1p(self.host_count[host]), np.log(in_script + 1e-6),
                        np.log1p(self.path_count[path]), self.mean_rank.get(host, NO_RANK),
                        near_host.get(host, 0.0), near_path.get(path, 0.0)))
        return np.array(out, np.float32)


# ---------------------------------------------------------------- link features


def read_links(cfg: Config, urls: Sequence[str]) -> tuple[dict[str, tuple[int, int]], str]:
    """(all, external) inlinks of `urls` in the crawl export, and the export's start time.

    It holds the work lock shared, because a refresh cycle starts by deleting the export.

    Raises:
        LtrError: If there is no finished export.
        LockBusy: If a refresh step holds the work lock.
    """
    from isel.refresh import work_lock

    export = cfg.work_dir / "full" / "export"
    with work_lock(cfg, exclusive=False):
        meta = read_json(export / "_meta.json") or {}
        if "finished_at" not in meta:
            raise LtrError(f"{export} holds no finished export")
        con = open_duckdb(cfg, cfg.work_dir / "duckdb_tmp")
        try:
            con.register("wanted_arrow", pa.table({"url": sorted(set(urls))}))
            con.execute("CREATE TEMP TABLE wanted AS SELECT url FROM wanted_arrow")
            files = sql_str(str(export / "shard=*" / "part-*.parquet"))
            # The export can hold a URL twice.
            rows = con.execute(
                "SELECT url, coalesce(max(inlink_count_approx), 0), "
                "coalesce(max(inlink_count_external), 0) "
                f"FROM read_parquet({files}, hive_partitioning = false) "
                "SEMI JOIN wanted USING (url) GROUP BY url").fetchall()
        finally:
            con.close()
    return {url: (every, external) for url, every, external in rows}, meta["started_at"]


def link_features(links: Mapping[str, tuple[int, int]], urls: Sequence[str]) -> np.ndarray:
    """One row of `LINK_FEATURES` per URL; a page the export lacks has no inlinks."""
    counts = np.array([links.get(u, (0, 0)) for u in urls], np.float64).reshape(-1, 2)
    return np.log1p(counts).astype(np.float32)


# ---------------------------------------------------------------- bundles


@dataclass(frozen=True)
class Bundle:
    name: str
    recipe: Recipe
    features: tuple[str, ...]        # the models' columns, in order
    mean: np.ndarray                 # of each feature over the training candidates
    sd: np.ndarray
    boosters: tuple[lgb.Booster, ...]
    history: History
    notes: dict[str, Any]            # how it was trained, e.g. `trained_on` batch ids


def _digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def save_bundle(root: Path, day: str, recipe: Recipe, features: Sequence[str], x: np.ndarray,
                boosters: Sequence[lgb.Booster], history: pa.Table,
                notes: Mapping[str, Any]) -> str:
    """Writes a bundle under `root`; returns its name. `x` is the training matrix."""
    sink = pa.BufferOutputStream()
    pq.write_table(history, sink, compression="zstd")
    files = {HISTORY: sink.getvalue().to_pybytes(),
             **{f"model-{n}.txt": b.model_to_string().encode() for n, b in enumerate(boosters)}}
    stats = x.astype(np.float64)
    meta = json.dumps({
        "recipe": asdict(recipe), "features": list(features),
        "mean": stats.mean(axis=0).tolist(), "sd": stats.std(axis=0).tolist(),
        "models": len(boosters), "files": {n: _digest(data) for n, data in files.items()},
        "notes": dict(notes)}, indent=2, sort_keys=True).encode()
    name = f"{day}-{_digest(meta)[:12]}"
    if (root / name).exists():           # the same training again: the same bytes
        load_bundle(root, name)
        return name
    write_dir_atomic(root / name, {**files, META: meta})
    return name


def load_bundle(root: Path, name: str) -> Bundle:
    """Reads and checks a bundle.

    Raises:
        LtrError: If a file is missing or is not the one the name pins.
    """
    def read(file: str) -> bytes:
        path = root / name / file
        if not path.is_file():
            raise LtrError(f"{path} is missing")
        return path.read_bytes()

    raw = read(META)
    if _digest(raw)[:12] != name.rpartition("-")[2]:
        raise LtrError(f"bundle {name}: {META} does not match the name")
    meta = json.loads(raw)
    files = {file: read(file) for file in meta["files"]}
    changed = sorted(f for f, data in files.items() if _digest(data) != meta["files"][f])
    if changed:
        raise LtrError(f"bundle {name}: {changed} do not match {META}")
    unknown = sorted(set(meta["features"]) - set(FEATURES))
    if unknown:
        raise LtrError(f"bundle {name}: this code has no features {unknown}")
    recipe = Recipe.from_json(meta["recipe"])
    return Bundle(
        name, recipe, tuple(meta["features"]), np.array(meta["mean"]), np.array(meta["sd"]),
        tuple(lgb.Booster(model_str=files[f"model-{n}.txt"].decode())
              for n in range(meta["models"])),
        History(recipe, pq.read_table(pa.BufferReader(files[HISTORY]))), meta["notes"])


def candidate_recipe(cfg: Config) -> Recipe:
    """The recipe the candidates are collected and learned by: the first readable bundle's.

    Every bundle of a batch must share its candidates (`rerank`), so one that cannot be
    read does not stop the others.

    Raises:
        LtrError: If no bundle of `ltr.bundles` can be read.
    """
    problems = []
    for name in cfg.ltr.bundles:
        try:
            return load_bundle(cfg.work_dir / LTR_DIR, name).recipe
        except Exception as exc:
            log.warning("bundle %s cannot give the recipe: %s", name, exc)
            problems.append(f"{name}: {type(exc).__name__}")
    raise LtrError(f"no bundle of ltr.bundles can be read ({'; '.join(problems)})")


# ---------------------------------------------------------------- ranking a batch


@dataclass(frozen=True)
class Rows:
    """Every keyword's candidates on one index: what a batch was ranked on.

    `links` is None without a finished export that started before the batch was created:
    a later one may know pages that the batch's answers led the crawler to.
    """

    recipe: Recipe
    index: str
    tokens: dict[str, list[str]]                  # every keyword, sorted -> its tokens
    cands: dict[str, list[Candidate]]             # keyword -> its candidates, by doc id
    links: dict[str, tuple[int, int]] | None      # url -> (all, external) inlinks
    meta: dict[str, Any] = field(default_factory=dict)    # where they came from

    def fits(self, index: str, keywords: Sequence[str]) -> bool:
        return self.index == index and set(keywords) <= set(self.tokens)

    def only(self, keywords: Sequence[str]) -> Rows:
        """These keywords' rows, in sorted order."""
        wanted = sorted(set(keywords))
        return replace(self, tokens={kw: self.tokens[kw] for kw in wanted},
                       cands={kw: self.cands[kw] for kw in wanted})


def save_rows(path: Path, rows: Rows) -> None:
    flat = [(kw, c) for kw, found in rows.cands.items() for c in found]

    def inlinks(n: int) -> list[int | None]:
        return [None if rows.links is None else rows.links.get(c.url, (0, 0))[n]
                for _, c in flat]

    table = pa.table({
        "keyword": [kw for kw, _ in flat], "id": [c.id for _, c in flat],
        "url": [c.url for _, c in flat], "title": [c.title for _, c in flat],
        "lang": [c.lang for _, c in flat], "prior": [c.prior for _, c in flat],
        "bm25": [list(c.bm25) for _, c in flat], "first_pos": [c.first_pos for _, c in flat],
        "inlinks": inlinks(0), "inlinks_external": inlinks(1)}, schema=ROWS_SCHEMA)
    head = {"recipe": asdict(rows.recipe), "index": rows.index, "tokens": rows.tokens,
            "links": rows.links is not None, "meta": rows.meta}
    write_parquet_atomic(table.replace_schema_metadata({"isel": json.dumps(head)}), path)


def read_rows(path: Path) -> Rows:
    table = pq.read_table(path)
    head = json.loads(table.schema.metadata[b"isel"])
    cands: dict[str, list[Candidate]] = {kw: [] for kw in head["tokens"]}
    links: dict[str, tuple[int, int]] | None = {} if head["links"] else None
    for r in table.to_pylist():
        cands[r["keyword"]].append(Candidate(r["id"], r["url"], r["title"], r["lang"],
                                             r["prior"], tuple(r["bm25"]), r["first_pos"]))
        if links is not None:
            links[r["url"]] = (r["inlinks"], r["inlinks_external"])
    return Rows(Recipe.from_json(head["recipe"]), head["index"], head["tokens"], cands, links,
                head["meta"])


def pool_body(t: TextIndexCfg, recipe: Recipe, pool: Pool, keyword: str) -> dict[str, Any]:
    body = query_body(replace(
        t, query_type="best_fields", fields=list(recipe.fields), fetch_k=recipe.pool_k,
        host_cap=recipe.host_cap, prior_score_mode="multiply", prior_boost=pool.prior_boost,
        prior_depth=pool.prior_depth), keyword)
    body["query"]["multi_match"]["minimum_should_match"] = recipe.minimum_should_match
    body["_source"] = ["url", "title", "lang", PRIOR_FIELD]
    return body


def candidates(client: OpenSearch, t: TextIndexCfg, recipe: Recipe, index: str,
               keyword: str) -> tuple[list[str], list[Candidate]]:
    """The keyword's tokens, and the union of its pools with each page's BM25 per field."""
    reply = client.call("POST", f"/{index}/_analyze", {"analyzer": ANALYZER, "text": keyword},
                        resend=True)
    tokens = [token["token"] for token in reply["tokens"]]
    pools = msearch(client, index, [pool_body(t, recipe, p, keyword) for p in recipe.pools])
    pages = {h["_id"]: h["_source"] for pool in pools for h in pool}
    if not pages:
        return tokens, []
    ids = sorted(pages)
    first = {h["_id"]: n for n, h in enumerate(pools[0])}
    fields = [f.partition("^")[0] for f in recipe.fields]
    per_field = [{h["_id"]: round(h["_score"], recipe.score_digits) for h in hits}
                 for hits in msearch(client, index, [{
                     "query": {"bool": {"must": [{"match": {f: keyword}}],
                                        "filter": [{"ids": {"values": ids}}]}},
                     "size": len(ids), "_source": False, "track_total_hits": False}
                     for f in fields])]
    return tokens, [Candidate(
        i, pages[i]["url"], (pages[i].get("title") or "")[:recipe.title_chars],
        pages[i].get("lang") or "", float(pages[i].get(PRIOR_FIELD) or 0),
        tuple(scores.get(i, 0.0) for scores in per_field), first.get(i)) for i in ids]


def collect(cfg: Config, client: OpenSearch, recipe: Recipe, index: str,
            keywords: Sequence[str], created_at: datetime, *, wait_for_links: bool) -> Rows:
    """Every keyword's candidates on `index`, with inlinks from an export older than the batch.

    `created_at` is the batch's creation. The inlinks are optional: without a finished
    export, with a later one, or with one that cannot be read, the rows have none, so only
    a bundle with link features cannot rank them. `meta["links_missing"]` says why. A
    refresh step that holds the work lock raises only while `wait_for_links`.

    Raises:
        LockBusy: If a refresh step holds the work lock while `wait_for_links`.
        TextIndexError: If a search fails.
    """
    started = time.monotonic()
    tokens: dict[str, list[str]] = {}
    cands: dict[str, list[Candidate]] = {}
    for kw in sorted(set(keywords)):
        tokens[kw], cands[kw] = candidates(client, cfg.text_index, recipe, index, kw)
    links, export, missing = None, None, None
    try:
        found, export = read_links(cfg, [c.url for found in cands.values() for c in found])
    except LockBusy:
        if wait_for_links:
            raise
        missing = "a refresh step held the work lock"
    except LtrError as exc:
        missing = str(exc)
    except Exception as exc:
        log.exception("%s: the export cannot be read", index)
        # The class only: the record keeps no exception text.
        missing = f"the export cannot be read ({type(exc).__name__})"
    else:
        if datetime.fromisoformat(export) < created_at:
            links = found
        else:
            missing = (f"the export started at {export}, after the batch was created at "
                       f"{created_at.isoformat()}")
    if missing is not None:
        log.warning("%s: candidates without inlinks: %s", index, missing)
    return Rows(recipe, index, tokens, cands, links,
                {"export_started_at": export, "links_missing": missing,
                 "collect_s": round(time.monotonic() - started)})


def matrix(rows: Rows, recipe: Recipe, history: History, features: Sequence[str]
           ) -> tuple[np.ndarray, list[list[tuple[str, str]]]]:
    """`features` of every candidate, keyword after keyword, and each keyword's (id, url).

    Raises:
        LtrError: If a link feature is asked of rows without inlinks.
    """
    pages = [[(c.id, c.url) for c in rows.cands[kw]] for kw in rows.tokens]
    blocks = [np.empty((0, len(TEXT_FEATURES) + len(HISTORY_FEATURES)), np.float32)]
    for kw, tokens in rows.tokens.items():
        if rows.cands[kw]:
            blocks.append(np.hstack([text_features(recipe, kw, tokens, rows.cands[kw]),
                                     history.features(kw, rows.cands[kw])]))
    x, names = np.vstack(blocks), (*TEXT_FEATURES, *HISTORY_FEATURES)
    if set(features) & set(LINK_FEATURES):
        if rows.links is None:
            why = rows.meta.get("links_missing") or "no export older than the batch"
            raise LtrError(f"the candidates on {rows.index} have no inlinks: {why}")
        urls = [url for found in pages for _, url in found]
        x, names = np.hstack([x, link_features(rows.links, urls)]), FEATURES
    return x[:, [names.index(f) for f in features]], pages


def predict(boosters: Sequence[lgb.Booster], x: np.ndarray, threads: int) -> np.ndarray:
    """The models' summed raw scores."""
    return np.sum([b.predict(x, raw_score=True, num_threads=threads) for b in boosters], axis=0)


def rank_pages(pages: Sequence[Sequence[tuple[str, str]]], scores: np.ndarray, host_cap: int,
               k: int) -> list[list[str]]:
    """Each keyword's top k doc ids: best score first, equal scores by doc id, host cap."""
    out, start = [], 0
    for found in pages:
        own = scores[start:start + len(found)]
        start += len(found)
        order = sorted(range(len(found)), key=lambda n: (-own[n], int(found[n][0])))
        out.append(cap_hosts([{"_id": found[n][0], "_source": {"url": found[n][1]}}
                              for n in order], host_cap, k))
    return out


def check_drift(features: Sequence[str], mean: np.ndarray, sd: np.ndarray,
                batch_mean: np.ndarray, limit: float) -> dict[str, Any]:
    """The feature whose batch mean moved most from the training `mean`, in `sd`s.

    Raises:
        LtrError: If it moved by more than `limit`.
    """
    moved = np.abs(batch_mean - mean) / np.maximum(sd, 1e-9)
    worst = int(moved.argmax())
    out = {"feature": features[worst], "sd": round(float(moved[worst]), 3)}
    if not moved[worst] <= limit:    # NaN fails too
        raise LtrError(f"{out['feature']} moved by {out['sd']} sd from the training data, "
                       f"more than ltr.max_drift {limit}")
    return out


def rerank(cfg: Config, name: str, rows: Rows) -> tuple[dict[str, list[str]], dict[str, Any]]:
    """Every keyword's top k doc ids by bundle `name`, and facts for the record.

    Raises:
        LtrError: If the bundle cannot rank these rows.
    """
    started = time.monotonic()
    bundle = load_bundle(cfg.work_dir / LTR_DIR, name)
    if pools_of(bundle.recipe) != pools_of(rows.recipe):
        raise LtrError(f"bundle {name} was trained on other candidates than the ones collected")
    x, pages = matrix(rows, bundle.recipe, bundle.history, bundle.features)
    if not len(x):
        raise LtrError(f"{rows.index} has no candidates for any of {len(rows.tokens)} keywords")
    facts: dict[str, Any] = {"candidates": len(x)}
    if set(bundle.features) & set(LINK_FEATURES):
        facts["export"] = rows.meta.get("export_started_at")
    facts["drift"] = check_drift(bundle.features, bundle.mean, bundle.sd,
                                 x.mean(axis=0, dtype=np.float64), cfg.ltr.max_drift)
    scores = predict(bundle.boosters, x, cfg.ltr.num_threads)
    tops = dict(zip(rows.tokens, rank_pages(pages, scores, bundle.recipe.host_cap,
                                            cfg.text_index.k), strict=True))
    facts["seconds"] = round(time.monotonic() - started)
    log.info("%s ranked %d keywords: %s", name, len(rows.tokens), facts)
    return tops, facts
