"""Trains the next golden day's re-ranking on the batches the rank job ranked: `isel ltr-train`.

Data shape:

- `ltr.Rows` at `work/ltr/rows/<G>.parquet` (`rankjob.ltr_rows`): a past G's candidates on
  G's pinned index, collected when G was ranked, and where they came from.
- `Labeled`: one past G's feature matrix, each candidate's label (its doc id is one of the
  keyword's golden URLs in the rank job's snapshot of G) and the formula's top k.
- The decision at `work/ltr/auto/<G>.json`: every past G used or left out and why, the
  walk-forward folds, the placebo, and the bundle if one was adopted for G.

No answer of a batch may reach the features of its own rows. A batch is used only if
`provenance` finds that:

1. its rows were collected on the index the rank job measured it on;
2. that index's build started before the batch was created;
3. the list the index holds was cut before the batch was created, so the selection model
   behind its list rank (`lp`, `fb`) never trained on the batch;
4. its inlinks, if any, come from an export that started before the batch was created.

Its history features count only golden batches created before it (`ltr.history_before`),
as the bundle that ranks G counts only the batches created before G. Rows collected when
G was ranked meet all four by construction; `isel ltr-backfill` is held to them too.

A batch must also be the one its record measured: the formula's top k saved with its
rows must give exactly the ranked counts the job wrote or recorded for the formula. The
training takes the `ltr.auto.max_batches` newest batches that pass, without inlinks. The
newest of them, the gate's test batch, is left out if its feature means sit more than
`ltr.max_drift` standard deviations off the others' candidates, the test its rows would
face as the input of a bundle trained on them (`_newest_off`).

The gate walks forward: each of the `ltr.auto.folds` newest batches is ranked by a model
trained on the batches before it. A model is adopted only if, on the newest fold, its rank
rate beats the formula's with a keyword-bootstrap 95 % interval above 0, the folds' mean
gain is not negative, and a model trained on labels shuffled within each keyword does not
beat the formula by the same test: if it did, the evaluation would be counting something
other than the model. If an earlier G adopted a bundle, the champion (`rankjob.champion`),
the newest fold's model must not lose to it on the newest batch by more than
`ltr.auto.max_loss` at the interval's lower end (`_baseline`). `ltr.bundles` take no part.
The settings are fixed in `ltr.auto`: nothing is tuned on a test batch.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from typing import Any

import lightgbm as lgb
import numpy as np

from isel import ltr
from isel.config import Config
from isel.evaluate import paired_bootstrap
from isel.golden import read_golden
from isel.io import atomic_write_json, read_json
from isel.rankjob import (
    FORMULA,
    LTR_ROWS_DIR,
    Evidence,
    GoldenRow,
    Ports,
    RankRecord,
    Snapshot,
    Status,
    _midnight,
    _reason,
    champion,
    count_ranks,
    ltr_decision_path,
    ltr_rows,
    ltr_rows_path,
    read_record,
    read_tops,
    snapshot_path,
    utcnow,
)
from isel.urlnorm import canonicalize, lookup_urls, md5_number_lower

log = logging.getLogger(__name__)

# No inlinks: a backfilled batch has no export older than it, and a bundle without them
# ranks when the export cannot be read. The selection model's list rank holds them.
FEATURES = (*ltr.TEXT_FEATURES, *ltr.HISTORY_FEATURES)


class Unusable(Exception):
    """A past G that the training must leave out; the message says why."""


@dataclass(frozen=True)
class Labeled:
    """One past G, ready to train on or to test on."""

    day: date
    batch_id: int
    created_at: datetime
    x: np.ndarray                              # `features` of every candidate
    y: np.ndarray                              # 1 for a golden URL's page
    pages: list[list[tuple[str, str]]]         # per keyword: (doc id, url) of each row of x
    keywords: list[str]
    formula: dict[str, list[str]]              # the text_index formula's top k
    golden: tuple[GoldenRow, ...]              # the snapshot's rows of a golden tag
    history_batch: int


def provenance(rows: ltr.Rows, index: str, batch_id: int, recipe: ltr.Recipe) -> list[str]:
    """Why the rows could hold an answer of their batch; empty if they cannot."""
    m = rows.meta
    out = []
    if rows.index != index:
        out.append(f"collected on {rows.index}, but the batch was measured on {index}")
    if m.get("batch_id") != batch_id:
        out.append(f"collected for batch {m.get('batch_id')}, but the snapshot is of {batch_id}")
    if ltr.pools_of(rows.recipe) != ltr.pools_of(recipe):
        out.append("collected by another recipe than the bundles'")
    if not m.get("batch_created_at"):
        return [*out, "the batch's creation time is unknown"]
    created = datetime.fromisoformat(m["batch_created_at"])
    for key, what in (("index_started_at", "the index build"),
                      ("list_snapshot_at", "the cut of the index's list")):
        at = m.get(key)
        if at is None or datetime.fromisoformat(at) >= created:
            out.append(f"{what} ({at}) is not before the batch ({created.isoformat()})")
    export = m.get("export_started_at")
    if rows.links is not None and (export is None
                                   or datetime.fromisoformat(export) >= created):
        out.append(f"the inlinks' export ({export}) is not before the batch")
    return out


def _golden_rows(cfg: Config, snapshot: Snapshot) -> tuple[GoldenRow, ...]:
    tags = set(cfg.golden.tags)
    return tuple(r for r in snapshot.rows if tags & set(r.tags))


def _ranked_nums(cfg: Config, golden: Sequence[GoldenRow], tops: Mapping[str, list[str]]
                 ) -> dict[str, dict[str, int]]:
    tags = [t for t in cfg.golden.tags if any(t in r.tags for r in golden)]
    ranking = count_ranks(golden, tops.__getitem__, tags, cfg.rank)
    return {tag: {team: c.ranked_num for team, c in tc.teams.items()}
            for tag, tc in ranking.tags.items()}


def _formula_counts(record: RankRecord) -> dict[str, Any]:
    """The per-tag counts the job wrote or recorded for G's formula top k."""
    facts = record.ltr or {}
    if facts.get("official", FORMULA) == FORMULA:
        return record.tags
    compared = facts.get("compared") or {}
    return (compared.get("tags") or {}) if compared.get("scorer") == FORMULA else {}


def labeled(cfg: Config, day: date, recipe: ltr.Recipe, golden_table: Any) -> Labeled:
    """A past G's training rows.

    Raises:
        Unusable: If G is not done, lacks a file or cannot read one, fails `provenance`,
            or its formula top k does not give the counts of its record.
    """
    try:
        record = read_record(cfg, day)
        saved = read_json(snapshot_path(cfg, day))
        snapshot, index = ((None, None) if saved is None
                           else (Snapshot.from_json(saved["snapshot"]), saved["index"]))
        rows = ltr.read_rows(ltr_rows_path(cfg, day))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise Unusable(f"its files cannot be read ({type(exc).__name__})") from exc
    if record.status is not Status.DONE:
        raise Unusable(f"its rank record is {record.status}")
    if snapshot is None:
        raise Unusable("it has no snapshot")
    problems = provenance(rows, index, snapshot.batch_id, recipe)
    golden = _golden_rows(cfg, snapshot)
    keywords = sorted({r.keyword for r in golden})
    formula = rows.meta.get("formula") or {}
    if not set(keywords) <= set(rows.tokens) or not set(keywords) <= set(formula):
        problems.append("its rows or the formula's ranking miss keywords of the snapshot")
    if problems:
        raise Unusable("; ".join(problems))
    formula = {kw: formula[kw] for kw in keywords}
    got = _ranked_nums(cfg, golden, formula)
    try:
        want = {tag: {team: t["ranked_num"] for team, t in entry["teams"].items()}
                for tag, entry in _formula_counts(record).items()}
    except (AttributeError, KeyError, TypeError) as exc:
        raise Unusable(f"its record's counts cannot be read ({type(exc).__name__})") from exc
    if got != want:
        raise Unusable(f"the formula's top k in its rows ranks {got}, its record {want}")
    created = datetime.fromisoformat(rows.meta["batch_created_at"])
    history, last = ltr.history_before(golden_table, created)
    rows = rows.only(keywords)
    x, pages = ltr.matrix(rows, recipe, ltr.History(recipe, history), FEATURES)
    ids: dict[str, set[str]] = {}
    for r in golden:
        ids.setdefault(r.keyword, set()).update(
            str(md5_number_lower(u)) for u in lookup_urls(canonicalize(r.url)))
    y = np.array([i in ids[kw] for kw, found in zip(keywords, pages, strict=True)
                  for i, _ in found], np.float32)
    return Labeled(day, snapshot.batch_id, created, x, y, pages, keywords, formula, golden,
                   last)


def _design(batches: Sequence[Labeled], label: Callable[[Labeled], np.ndarray]
            ) -> tuple[np.ndarray, np.ndarray, list[int]]:
    """Rows of the keywords with a golden page among their candidates, one group each."""
    xs, ys, groups = [], [], []
    for b in batches:
        y, keep, start = label(b), np.zeros(len(b.y), bool), 0
        for found in b.pages:
            end = start + len(found)
            if b.y[start:end].any():
                keep[start:end] = True
                groups.append(len(found))
            start = end
        xs.append(b.x[keep])
        ys.append(y[keep])
    return np.vstack(xs), np.concatenate(ys), groups


def _shuffled(seed: int) -> Callable[[Labeled], np.ndarray]:
    """Labels moved at random among each keyword's candidates: the placebo."""
    rng = np.random.default_rng(seed)

    def label(b: Labeled) -> np.ndarray:
        y, start = b.y.copy(), 0
        for found in b.pages:
            y[start:start + len(found)] = rng.permutation(y[start:start + len(found)])
            start += len(found)
        return y

    return label


def fit(cfg: Config, batches: Sequence[Labeled], seeds: int,
        label: Callable[[Labeled], np.ndarray] = lambda b: b.y) -> list[lgb.Booster]:
    """One model per seed on every batch's rows."""
    a = cfg.ltr.auto
    x, y, groups = _design(batches, label)
    params = {**a.params, "num_threads": cfg.ltr.num_threads}
    # A Dataset is bound to the first model's parameters: one per seed.
    return [lgb.train({**params, "seed": s}, lgb.Dataset(x, y, group=groups), a.trees)
            for s in range(seeds)]


def _rates(cfg: Config, b: Labeled, tops: Mapping[str, list[str]]
           ) -> tuple[dict[str, Any], set]:
    """Each tag's rank rate as the job writes it, and the canonical URLs ranked."""
    tags = [t for t in cfg.golden.tags if any(t in r.tags for r in b.golden)]
    ranking = count_ranks(b.golden, tops.__getitem__, tags, cfg.rank)
    rates = {}
    for tag, tc in ranking.tags.items():
        c = tc.teams[cfg.rank.total_team]
        rates[tag] = round(c.ranked_num / c.total, 5) if c.total else 0.0
    return rates, {canonicalize(r.url) for r in b.golden if ranking.ranked[r.id]}


def evaluate(cfg: Config, boosters: Sequence[lgb.Booster], b: Labeled,
             host_cap: int) -> dict[str, list[str]]:
    scores = ltr.predict(boosters, b.x, cfg.ltr.num_threads)
    return dict(zip(b.keywords, ltr.rank_pages(b.pages, scores, host_cap, cfg.text_index.k),
                    strict=True))


def _compare(cfg: Config, test: Labeled, base: Mapping[str, list[str]],
             model: Mapping[str, list[str]]) -> dict[str, Any]:
    """Each tag's rank rate of `base` and `model` on `test`, and model minus base.

    The gain counts ranked golden URLs; its 95 % interval resamples keywords.
    """
    base_rates, base_urls = _rates(cfg, test, base)
    model_rates, model_urls = _rates(cfg, test, model)
    queries: dict[str, set[str]] = {}
    for r in test.golden:
        queries.setdefault(r.keyword, set()).add(canonicalize(r.url))
    urls = set().union(*queries.values())
    lo, hi = paired_bootstrap(queries, base_urls, model_urls, cfg.ltr.auto.bootstrap, 0)
    return {"model": model_rates, "base": base_rates,
            "gain": round((len(model_urls) - len(base_urls)) / len(urls), 5),
            "interval": [round(lo, 5), round(hi, 5)]}


def _fold(cfg: Config, train: Sequence[Labeled], test: Labeled, host_cap: int,
          seeds: int, label: Callable[[Labeled], np.ndarray] = lambda b: b.y
          ) -> tuple[dict[str, Any], dict[str, list[str]]]:
    """A model of `train` against the formula on `test`, and the model's top k."""
    model = evaluate(cfg, fit(cfg, train, seeds, label), test, host_cap)
    c = _compare(cfg, test, test.formula, model)
    return {"train": [b.day.isoformat() for b in train], "test": test.day.isoformat(),
            "model": c["model"], "formula": c["base"], "gain": c["gain"],
            "interval": c["interval"]}, model


def _baseline(cfg: Config, golden_day: date, test: Labeled, model: Mapping[str, list[str]]
              ) -> dict[str, Any]:
    """`test` ranked by G's champion, what G would use without the model, against the model.

    Without a champion `bundle` is None and the gate skips the comparison. It is skipped
    too, with `skipped` saying why, if the champion's notes do not name the batches it
    learned from, `test`'s is one of them or its history does not end before `test`,
    which would favour it, or if it cannot rank `test`: then it could not rank G either.
    Only `test`'s rows are read again, so the other batches' candidates are not kept.
    """
    out: dict[str, Any] = {"bundle": None, "test": test.day.isoformat()}
    name, _ = champion(cfg, golden_day, None)
    if name is None:
        return out
    rows = ltr.read_rows(ltr_rows_path(cfg, test.day)).only(test.keywords)
    try:
        bundle = ltr.load_bundle(cfg.work_dir / ltr.LTR_DIR, name)
        trained_on = bundle.notes.get("trained_on")
        if not isinstance(trained_on, list):
            raise ltr.LtrError("its notes do not name the batches it learned from")
        if test.batch_id in trained_on or bundle.recipe.history_batch >= test.batch_id:
            raise ltr.LtrError(f"it learned from batch {test.batch_id}")
        tops, _ = ltr.rerank(cfg, name, rows)
    except Exception as exc:
        log.warning("champion %s is no baseline for %s: %s", name, test.day, exc)
        return {**out, "skipped": {name: _reason(exc)}}
    c = _compare(cfg, test, tops, model)
    return {**out, "bundle": name, "rates": c["base"], "gain": c["gain"],
            "interval": c["interval"]}


def gate(folds: Sequence[dict[str, Any]], placebo: dict[str, Any], held: dict[str, Any],
         max_loss: float) -> str | None:
    """Why the model may not be adopted; None if it may."""
    newest = folds[-1]
    if not newest["interval"][0] > 0:
        return (f"on {newest['test']} the gain over the formula is {newest['gain']}, "
                f"95 % interval {newest['interval']}: its lower end is not above 0")
    mean = sum(f["gain"] for f in folds) / len(folds)
    if mean < 0:
        return f"the folds' mean gain over the formula is {mean:.5f}"
    if placebo["interval"][0] > 0:
        return (f"a model of shuffled labels beats the formula on {placebo['test']}, 95 % "
                f"interval {placebo['interval']}: the evaluation is not sound")
    if held["bundle"] is not None and held["interval"][0] < -max_loss:
        return (f"on {held['test']} it gains {held['gain']} over the champion "
                f"{held['bundle']}, 95 % interval {held['interval']}: its lower end "
                f"is below -ltr.auto.max_loss {max_loss}")
    return None


def _newest_off(cfg: Config, batches: Sequence[Labeled]) -> str | None:
    """Why the newest batch's feature means sit off the other batches'; None if they do not.

    The reference is every candidate of the others, as a bundle's is every candidate it
    learned from (`ltr.check_drift`, `ltr.max_drift`), so the slow drift of the history
    features from batch to batch stays inside it. Only the newest is tested: the gate
    measures every model on it, and the bundle that ranks G learns from it last.
    """
    if len(batches) < 2:
        return None
    x = np.vstack([b.x for b in batches[:-1]])
    try:
        # float64 like `ltr.save_bundle`: float32 gives a constant feature an sd of 6e-8.
        ltr.check_drift(FEATURES, x.mean(axis=0, dtype=np.float64),
                        x.std(axis=0, dtype=np.float64),
                        batches[-1].x.mean(axis=0, dtype=np.float64), cfg.ltr.max_drift)
    except ltr.LtrError as exc:
        return f"its rows are off the older batches': {exc}"
    return None


def _train(cfg: Config, golden_day: date) -> dict[str, Any]:
    a = cfg.ltr.auto
    root = cfg.work_dir / ltr.LTR_DIR
    recipe = ltr.candidate_recipe(cfg)
    golden_table = read_golden(cfg.work_dir)
    batches: list[Labeled] = []
    seen: list[dict[str, Any]] = []
    older: list[str] = []
    newer_of: dict[int, date] = {}
    # Newest first: the window holds the newest batches that pass, and older rows stay unread.
    for path in sorted((cfg.work_dir / LTR_ROWS_DIR).glob("*.parquet"), reverse=True):
        try:
            day = date.fromisoformat(path.stem)
        except ValueError:
            log.warning("%s is no golden day's rows; left out", path)
            continue
        if day >= golden_day:
            continue
        if len(batches) == a.max_batches:
            older.insert(0, day.isoformat())
            continue
        try:
            b = labeled(cfg, day, recipe, golden_table)
            if b.batch_id in newer_of:
                raise Unusable(f"batch {b.batch_id} is {newer_of[b.batch_id]}'s too")
        except Unusable as exc:
            seen.insert(0, {"golden_day": day.isoformat(), "used": False, "why": str(exc)})
            continue
        newer_of[b.batch_id] = day
        batches.insert(0, b)
        seen.insert(0, {"golden_day": day.isoformat(), "used": True, "batch_id": b.batch_id,
                        "keywords": len(b.keywords), "candidates": len(b.y),
                        "golden_candidates": int(b.y.sum()), "history_batch": b.history_batch})
    off = _newest_off(cfg, batches)
    if off is not None:
        newest_day = batches.pop().day.isoformat()
        next(e for e in seen if e["golden_day"] == newest_day).update(used=False, why=off)
    out: dict[str, Any] = {"batches": seen, **({"older": older} if older else {})}
    if len(batches) < 2:
        return {**out, "why": f"{len(batches)} usable batches; the gate needs 2"}
    newest = batches[-1]
    earlier = {kw for b in batches[:-1] for kw in b.keywords}
    out["repeated_keywords"] = sum(kw in earlier for kw in newest.keywords)
    out["folds"], model = [], {}
    for k in range(max(1, len(batches) - a.folds), len(batches)):
        fold, model = _fold(cfg, batches[:k], batches[k], recipe.host_cap, a.seeds)
        out["folds"].append(fold)
    out["placebo"], _ = _fold(cfg, batches[:-1], newest, recipe.host_cap, 1, _shuffled(0))
    out["champion"] = _baseline(cfg, golden_day, newest, model)
    why = gate(out["folds"], out["placebo"], out["champion"], a.max_loss)
    if why is not None:
        return {**out, "why": why}
    boosters = fit(cfg, batches, a.seeds)
    history, last = ltr.history_before(golden_table, _midnight(golden_day))
    # The drift reference is every candidate, like the ones the bundle will rank.
    name = ltr.save_bundle(
        root, golden_day.strftime("%Y%m%d"), replace(recipe, history_batch=last), FEATURES,
        np.vstack([b.x for b in batches]), boosters, history, {
            "kind": "auto", "golden_day": golden_day.isoformat(), "params": a.params,
            "trees": a.trees, "trained_on": [b.batch_id for b in batches],
            "days": [b.day.isoformat() for b in batches],
            "versions": {"lightgbm": lgb.__version__, "numpy": np.__version__}})
    return {**out, "adopted": True, "bundle": name, "why": None, "history_batch": last,
            "trained_on": [b.batch_id for b in batches]}


def train_next(cfg: Config, golden_day: date,
               clock: Callable[[], datetime] = utcnow) -> dict[str, Any]:
    """Trains, gates and maybe adopts G's bundle; writes and returns the decision.

    An error is written as a decision too, so the job does not retry it at every tick:
    delete the decision to train again.
    """
    started = clock()
    decision: dict[str, Any] = {"golden_day": golden_day.isoformat(), "adopted": False,
                                "bundle": None, "trained_on": [],
                                "started_at": started.isoformat()}
    try:
        decision.update(_train(cfg, golden_day))
    except Exception as exc:
        log.exception("ltr training of %s failed", golden_day)
        # `why` goes into the alert, which holds no exception text: that is in `error`.
        decision.update(why=f"the training failed: {type(exc).__name__}", error=_reason(exc))
    decision["trained_at"] = clock().isoformat()
    decision["seconds"] = round((clock() - started).total_seconds())
    atomic_write_json(ltr_decision_path(cfg, golden_day), decision)
    log.info("ltr training of %s: adopted %s, %s", golden_day, decision["adopted"],
             decision["why"] or decision["bundle"])
    return decision


def backfill(cfg: Config, ports: Ports, golden_day: date,
             clock: Callable[[], datetime] = utcnow) -> dict[str, Any]:
    """Collects a done G's rows on the index it was measured on, if `provenance` allows.

    For a G ranked before the job saved rows. The formula's top k comes from G's tops if
    it has them, else from new searches of that index, which give the same top k.

    Raises:
        Unusable: If G is not done, its rows exist, or they would fail `provenance`.
    """
    if ltr_rows_path(cfg, golden_day).exists():
        raise Unusable(f"{ltr_rows_path(cfg, golden_day)} exists")
    if read_record(cfg, golden_day).status is not Status.DONE:
        raise Unusable(f"the rank record of {golden_day} is not done")
    saved = read_json(snapshot_path(cfg, golden_day))
    if saved is None:
        raise Unusable(f"{golden_day} has no snapshot")
    snapshot, index = Snapshot.from_json(saved["snapshot"]), saved["index"]
    batch = ports.metric.batch_before(_midnight(golden_day + timedelta(days=1)))
    if batch is None or batch.id != snapshot.batch_id:
        raise Unusable(f"metricdb's batch of {golden_day} is not the snapshot's "
                       f"{snapshot.batch_id}")
    keywords = sorted({r.keyword for r in _golden_rows(cfg, snapshot)})
    tops = read_tops(cfg, golden_day)
    if tops is not None and tops.index == index and set(keywords) <= set(tops.ranked[FORMULA]):
        formula = {kw: tops.ranked[FORMULA][kw] for kw in keywords}
    else:
        formula = {kw: ports.search(index, kw) for kw in keywords}
    ev = Evidence(batch, snapshot.rows, {}, None, tuple(ports.builds()), pin=index)
    rows = ltr_rows(cfg, golden_day, ev, ports, index, formula, clock, wait_for_links=True,
                    dry=True)
    recipe = ltr.candidate_recipe(cfg)
    problems = provenance(rows, index, snapshot.batch_id, recipe)
    if problems:
        raise Unusable("; ".join(problems))
    ltr.save_rows(ltr_rows_path(cfg, golden_day), rows)
    return {"golden_day": golden_day.isoformat(), "index": index,
            "keywords": len(rows.tokens), "candidates": sum(map(len, rows.cands.values())),
            "inlinks": rows.links is not None,
            **{k: rows.meta.get(k) for k in ("batch_created_at", "index_started_at",
                                             "list_snapshot_at", "export_started_at")}}
