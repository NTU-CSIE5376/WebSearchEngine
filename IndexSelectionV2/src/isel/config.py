"""Strict TOML configuration.

Every tunable lives in the config file. Loading fails on unknown keys, missing
keys, wrong types and inconsistent values, so a typo cannot silently fall back
to a default. Several files can be layered; later files override earlier ones.
"""

from __future__ import annotations

import dataclasses
import hashlib
import itertools
import json
import re
import tomllib
import types
import typing
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class ConfigError(ValueError):
    """Raised when a config file is invalid."""


@dataclass(frozen=True)
class RunCfg:
    work_dir: str
    app_name: str


@dataclass(frozen=True)
class GuardCfg:
    month_days: list[int]
    month_window: list[str]
    hourly_window: list[int]
    max_io_waiters: int
    probes: int
    probe_interval_s: float
    probe_ttl_s: float
    pause_s: float
    timeout_cap_s: int


@dataclass(frozen=True)
class CrawlerDbCfg:
    dsn_env: str
    connect_timeout_s: int
    num_shards: int
    url_table_fmt: str
    split_table: str
    io_wait_types: list[str]
    session: dict[str, str]


@dataclass(frozen=True)
class MetricDbCfg:
    dsn_env: str
    connect_timeout_s: int
    session: dict[str, str]


@dataclass(frozen=True)
class RoutingCfg:
    tldextract_offline: bool
    overrides: dict[str, int]


@dataclass(frozen=True)
class PullCfg:
    min_interval_s: float
    shards: list[int]


@dataclass(frozen=True)
class GoldenCfg:
    lead_h: float
    tags: list[str]
    exclude_batches: list[int]


@dataclass(frozen=True)
class FeaturesCfg:
    half_life_days: float
    eb_pseudo_hits: float
    url_len_cap: int
    path_markers: list[str]
    ext_classes: dict[str, int]
    date_regex: str
    sets: dict[str, list[str]]


@dataclass(frozen=True)
class DatasetCfg:
    neg_rate: float
    neg_salt: str
    first_label_batch: int


@dataclass(frozen=True)
class ModelCfg:
    feature_set: str
    num_boost_round: int
    early_stopping_rounds: int
    refit_on_all: bool
    params: dict[str, int | float | str | bool]
    logreg_c: float
    logreg_max_iter: int

    @property
    def num_threads(self) -> int:
        """LightGBM threads for training and prediction."""
        return int(self.params["num_threads"])


@dataclass(frozen=True)
class EvalCfg:
    test_batches: list[int]
    k_values: list[int]
    k_headline: int
    fractions: list[float]
    gain_curve_k: list[int]
    bootstrap_samples: int
    bootstrap_seed: int
    baselines: list[str]
    v2_formula: dict[str, float]
    importance_top_n: int


@dataclass(frozen=True)
class ManifestCfg:
    schema_version: int
    index_shards: int
    reason_top_n: int
    canonical_workers: int
    canonical_batch_rows: int


@dataclass(frozen=True)
class DuckDbCfg:
    threads: int
    memory_limit: str
    max_temp_directory_size: str


@dataclass(frozen=True)
class FullCfg:
    hash_chunks: int
    chunks_per_file: int
    chunk_retries: int
    min_free_gb: float
    tau_margin: float
    parse_threads: int
    connections: int
    max_mb_s: float
    sample_percent: float
    sample_salt: str
    agg_share: float
    agg_salt: str
    kept_share_max_z: float


@dataclass(frozen=True)
class SelectDbCfg:
    admin_dsn_env: str
    reader_dsn_env: str
    reader_role: str
    reader_password_env: str
    forbidden_ports: list[int]
    connect_timeout_s: int
    keepalives_idle_s: int
    keepalives_interval_s: int
    keepalives_count: int
    copy_block_bytes: int
    maintenance_work_mem: str
    swap_lock_timeout: str
    swap_retry_attempts: int
    swap_retry_backoff_s: float
    keep_prev: bool
    max_db_bytes: int
    est_bytes_per_row: int
    verify_chunk: int


@dataclass(frozen=True)
class ScheduleCfg:
    swap_freeze_days: list[int]
    swap_freeze_window: list[str]


@dataclass(frozen=True)
class RefreshCfg:
    """`isel refresh`: one cycle per golden day, a `schedule.swap_freeze_days` day."""

    start_days_before: int
    start_time: str
    start_grace_min: int
    swap_margin_min: int
    sync_budget_min: int
    max_attempts: int
    poll_s: float
    kill_grace_s: float


@dataclass(frozen=True)
class RankCfg:
    """`isel rank`: the index built on G-1 evening, G's rank rate on G (`guard.month_days`)."""

    pull_start: str
    build_start: str
    build_latest: str
    prepull: bool
    prepull_after_h: float
    poll_s: float
    max_attempts: int
    writer_dsn_env: str
    coverage_table_fmt: str
    total_team: str
    teams: dict[str, list[int]]
    session: dict[str, str]


@dataclass(frozen=True)
class DeltaCfg:
    """`isel delta`: pages fetched after the live snapshot, added to the live list on G-1."""

    mode: str                    # DELTA_MODES: what `isel delta --loop` does on G-1
    day_offset: int
    scan_start: str
    publish_by: str
    connections: int
    max_admit: int
    poll_s: float
    max_attempts: int


@dataclass(frozen=True)
class NotifyCfg:
    webhook_env: str
    timeout_s: float


@dataclass(frozen=True)
class RecrawlCfg:
    api_url: str
    api_timeout_s: float
    result_root: str
    text_root: str
    log_root: str
    job_size: int
    host_docs_per_job: int
    max_jobs_inflight: int
    plan_max_jobs: int
    plan_interval_s: float
    api_backoff_s: float
    claim_timeout_s: int
    status_poll_s: int
    result_ttl_days: int
    max_resend: int
    sweep_rows: int
    revisit: bool
    stale_days: int
    retry_base_s: int
    retry_max_s: int
    max_attempts: int
    refusal_reasons: list[str]
    refusal_max_attempts: int
    robots_retry_days: int
    host_pause_max_s: int
    archive_interval_s: float
    archive_workers: int
    min_free_gb: int
    max_body_chars: int
    sync_chunk_rows: int
    real_text_min_chars: int
    challenge_sha1: list[str]
    report_rate_days: int
    report_period_days: int
    report_top_hosts: int


@dataclass(frozen=True)
class TextIndexCfg:
    url: str
    timeout_s: float
    alias: str
    settings_file: str
    shards: int
    query_type: str
    fields: list[str]
    k: int
    read_batch_rows: int
    bulk_bytes: int
    bulk_workers: int
    retries: int
    backoff_s: float
    lease_wait_s: float
    force_merge_segments: int
    keep_prev: bool
    lookup_chunk: int
    warmup_queries: int
    flood_free_ratio: float
    expected_bytes_per_doc: int
    progress_every: int
    fetch_k: int
    host_cap: int
    prior_file: str
    prior_scale: float
    prior_scaling_factor: float
    prior_score_mode: str
    prior_boost: float
    prior_depth: int
    crawlerdb_text_root: str
    crawlerdb_text_max_docs: int
    crawlerdb_text_chunk: int
    crawlerdb_anchor_chars: int
    crawlerdb_text_file_rows: int
    crawlerdb_text_max_minutes: float
    crawlerdb_text_min_interval_s: float
    crawlerdb_text_statement_timeout_s: int


@dataclass(frozen=True)
class LtrAutoCfg:
    """`isel ltr-train`: a bundle for the next G, from the batches the job ranked."""

    enabled: bool                # the rank job trains before each G
    features: str                # LTR_AUTO_FEATURES
    train_days_before: int       # it trains from G minus this many days ...
    train_start: str             # ... at this time, until G-1's rank.pull_start
    min_batches: int             # usable batches before a model may be adopted
    folds: int                   # newest batches each tested once on the ones before
    seeds: int                   # models per bundle, summed
    trees: int
    bootstrap: int               # keyword resamples of the gate's interval
    min_gain_over_bundle: float  # over ltr.bundles on the newest batch, in rank rate
    params: dict[str, int | float | str | bool]    # passed to lightgbm.train as-is


@dataclass(frozen=True)
class LtrCfg:
    """The learned re-ranking in `isel rank` (`isel.ltr`)."""

    mode: str                    # LTR_MODES: which ranking G's rank rate is written from
    bundles: list[str]
    give_up_h: float
    max_drift: float
    num_threads: int
    auto: LtrAutoCfg


@dataclass(frozen=True)
class Config:
    run: RunCfg
    guard: GuardCfg
    crawlerdb: CrawlerDbCfg
    metricdb: MetricDbCfg
    routing: RoutingCfg
    pull: PullCfg
    golden: GoldenCfg
    features: FeaturesCfg
    dataset: DatasetCfg
    model: ModelCfg
    eval: EvalCfg
    manifest: ManifestCfg
    duckdb: DuckDbCfg
    full: FullCfg
    selectdb: SelectDbCfg
    schedule: ScheduleCfg
    refresh: RefreshCfg
    rank: RankCfg
    delta: DeltaCfg
    notify: NotifyCfg
    recrawl: RecrawlCfg
    text_index: TextIndexCfg
    ltr: LtrCfg

    @property
    def work_dir(self) -> Path:
        return Path(self.run.work_dir)

    def sha256(self) -> str:
        """Returns a stable digest of the effective config, for run auditing."""
        payload = json.dumps(dataclasses.asdict(self), sort_keys=True, default=str)
        return hashlib.sha256(payload.encode()).hexdigest()


_SCALARS = (int, float, str, bool)
KNOWN_BASELINES = (
    "random", "inlinks", "ext", "domain_prior", "logreg", "v1_features",
    "url_score", "v2_baseline_v1", "later_unlabeled",
)
# LightGBM 4.7 aliases of num_threads; predict would not see a thread count set this way.
LGBM_THREAD_ALIASES = ("n_jobs", "nthread", "nthreads", "num_thread")
# crawlerdb session settings that fix the CSV text the full export parses: other
# values fail the parse, or round url_score (extra_float_digits < 1).
CSV_SESSION = {"datestyle": "ISO", "extra_float_digits": "1", "client_encoding": "UTF8"}
QUERY_TYPES = ("combined_fields", "most_fields", "best_fields")
PRIOR_SCORE_MODES = ("total", "multiply")
# off: the loop idles; dry_run: it writes a run under work/delta only; publish: it swaps.
DELTA_MODES = ("off", "dry_run", "publish")
LTR_MODES = ("off", "shadow", "on")
LTR_AUTO_FEATURES = ("hist", "links")    # without, with the export's inlinks
LTR_BUNDLE_RE = re.compile(r"\d{8}-[0-9a-f]{12}")
# OpenSearch index names are lowercase; the physical indices add "-<utc id>".
INDEX_ALIAS_RE = re.compile(r"[a-z0-9][a-z0-9_-]*")


# yb_hash_code() returns a uint16, so a YugabyteDB shard table spans [0, 65536).
YB_HASH_SPACE = 65536



def _deep_merge(base: dict[str, Any], over: Mapping[str, Any]) -> dict[str, Any]:
    out = dict(base)
    for key, value in over.items():
        if isinstance(value, Mapping) and isinstance(out.get(key), Mapping):
            out[key] = _deep_merge(dict(out[key]), value)
        else:
            out[key] = value
    return out


def _check_scalar(tp: type, value: Any, where: str) -> Any:
    if tp is float and isinstance(value, int) and not isinstance(value, bool):
        return float(value)
    if tp is int and isinstance(value, bool):
        raise ConfigError(f"{where}: expected int, got bool")
    if not isinstance(value, tp):
        raise ConfigError(f"{where}: expected {tp.__name__}, got {type(value).__name__}")
    return value


def _convert(tp: Any, value: Any, where: str) -> Any:
    origin = typing.get_origin(tp)
    if dataclasses.is_dataclass(tp):
        return _build(tp, value, where)
    if origin is list:
        (item_tp,) = typing.get_args(tp)
        if not isinstance(value, Sequence) or isinstance(value, str):
            raise ConfigError(f"{where}: expected a list")
        return [_convert(item_tp, v, f"{where}[{i}]") for i, v in enumerate(value)]
    if origin is dict:
        key_tp, val_tp = typing.get_args(tp)
        if not isinstance(value, Mapping):
            raise ConfigError(f"{where}: expected a table")
        return {
            _check_scalar(key_tp, k, f"{where} key"): _convert(val_tp, v, f"{where}.{k}")
            for k, v in value.items()
        }
    if origin in (typing.Union, types.UnionType):
        for option in typing.get_args(tp):
            if option is int and isinstance(value, bool):
                continue
            if option is int and isinstance(value, float):
                continue
            try:
                return _check_scalar(option, value, where)
            except ConfigError:
                continue
        raise ConfigError(f"{where}: expected one of {typing.get_args(tp)}")
    # Session GUC values may be written as TOML numbers for readability.
    if tp is str and isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    if tp in _SCALARS:
        return _check_scalar(tp, value, where)
    raise ConfigError(f"{where}: unsupported type {tp}")


def _build(cls: type, data: Any, where: str) -> Any:
    if not isinstance(data, Mapping):
        raise ConfigError(f"{where}: expected a table")
    hints = typing.get_type_hints(cls)
    names = {f.name for f in dataclasses.fields(cls)}
    unknown = sorted(set(data) - names)
    missing = sorted(names - set(data))
    if unknown:
        raise ConfigError(f"{where}: unknown keys {unknown}")
    if missing:
        raise ConfigError(f"{where}: missing keys {missing}")
    kwargs = {n: _convert(hints[n], data[n], f"{where}.{n}" if where else n) for n in names}
    return cls(**kwargs)


def hhmm_minutes(text: str) -> int:
    """Parses `HH:MM` (00:00-24:00) into minutes after midnight.

    Raises:
        ConfigError: If `text` is not a valid time of day.
    """
    hours, sep, minutes = text.partition(":")
    if not (sep and hours.isdigit() and minutes.isdigit() and len(minutes) == 2):
        raise ConfigError(f"expected HH:MM, got {text!r}")
    value = int(hours) * 60 + int(minutes)
    if int(minutes) >= 60 or value > 24 * 60:
        raise ConfigError(f"expected HH:MM, got {text!r}")
    return value


def hourly_open_s(g: GuardCfg) -> int:
    """Seconds per hour outside the hourly forbidden window."""
    return (60 - (g.hourly_window[1] - g.hourly_window[0]) % 60) * 60


def timeout_seconds(session: Mapping[str, str]) -> int:
    """The session `statement_timeout`, written as whole seconds such as `'120s'`.

    Raises:
        ConfigError: If the value is missing or not whole seconds.
    """
    value = session.get("statement_timeout", "")
    if not (value.endswith("s") and value[:-1].isdigit() and int(value[:-1]) > 0):
        raise ConfigError(f"statement_timeout must be whole seconds such as '120s', got {value!r}")
    return int(value[:-1])


def _validate_guard(g: GuardCfg, need: Any) -> None:
    need(len(g.month_window) == 2, "guard.month_window must be [start, end]")
    start, end = (hhmm_minutes(v) for v in g.month_window)
    need(start < end, "guard.month_window must not wrap past midnight")
    need(all(1 <= d <= 31 for d in g.month_days), "guard.month_days must be 1-31")
    need(len(g.hourly_window) == 2 and all(0 <= m < 60 for m in g.hourly_window),
         "guard.hourly_window must be [start_minute, end_minute]")
    need(0 < g.timeout_cap_s < hourly_open_s(g),
         "guard.timeout_cap_s must be > 0 and below the hourly open gap")
    need(g.max_io_waiters >= 0, "guard.max_io_waiters must be >= 0")
    need(g.probes >= 1, "guard.probes must be >= 1")
    need(min(g.probe_interval_s, g.probe_ttl_s) >= 0 and g.pause_s > 0,
         "guard intervals must be >= 0 and pause_s > 0")


def _validate_session(name: str, session: Mapping[str, str], g: GuardCfg, need: Any) -> None:
    need(session.get("default_transaction_read_only") == "on",
         f"{name}.session.default_transaction_read_only must be 'on'")
    # The client-side SQL gate lexes strings with standard (non-backslash) quoting.
    need(session.get("standard_conforming_strings") == "on",
         f"{name}.session.standard_conforming_strings must be 'on'")
    need(timeout_seconds(session) <= g.timeout_cap_s,
         f"{name}.session.statement_timeout must not exceed guard.timeout_cap_s")


def _validate(cfg: Config) -> None:
    def need(ok: bool, message: str) -> None:
        if not ok:
            raise ConfigError(message)

    need(cfg.crawlerdb.num_shards > 0, "crawlerdb.num_shards must be > 0")
    need(bool(cfg.crawlerdb.io_wait_types), "crawlerdb.io_wait_types must not be empty")
    _validate_guard(cfg.guard, need)
    _validate_session("crawlerdb", cfg.crawlerdb.session, cfg.guard, need)
    _validate_session("metricdb", cfg.metricdb.session, cfg.guard, need)
    need(all(0 <= s < cfg.crawlerdb.num_shards for s in cfg.routing.overrides.values()),
         "routing.overrides must map to valid shards")
    need(cfg.pull.min_interval_s >= 0, "pull.min_interval_s must be >= 0")
    need(all(0 <= s < cfg.crawlerdb.num_shards for s in cfg.pull.shards),
         "pull.shards must be valid shard ids")
    need(cfg.golden.lead_h >= 0, "golden.lead_h must be >= 0")
    need(bool(cfg.golden.tags), "golden.tags must not be empty")
    need(cfg.features.half_life_days > 0, "features.half_life_days must be > 0")
    need(cfg.features.eb_pseudo_hits > 0, "features.eb_pseudo_hits must be > 0")
    need(cfg.features.url_len_cap > 0, "features.url_len_cap must be > 0")
    need(bool(cfg.features.sets), "features.sets must not be empty")
    need(all(v > 0 for v in cfg.features.ext_classes.values()),
         "features.ext_classes values must be > 0 (0 means no extension)")
    need(0 < cfg.dataset.neg_rate <= 1, "dataset.neg_rate must be in (0, 1]")
    need(cfg.model.feature_set in cfg.features.sets, "model.feature_set must name a features set")
    need(cfg.model.num_boost_round > 0, "model.num_boost_round must be > 0")
    need(cfg.model.early_stopping_rounds > 0, "model.early_stopping_rounds must be > 0")
    need(cfg.model.logreg_c > 0, "model.logreg_c must be > 0")
    need(cfg.model.params.get("objective") == "binary", "model.params.objective must be 'binary'")
    threads = cfg.model.params.get("num_threads")
    need(isinstance(threads, int) and not isinstance(threads, bool) and threads > 0,
         "model.params.num_threads must be an integer > 0")
    aliases = sorted(set(cfg.model.params) & set(LGBM_THREAD_ALIASES))
    need(not aliases, f"model.params must set num_threads, not its aliases {aliases}")
    need(bool(cfg.eval.test_batches), "eval.test_batches must not be empty")
    need(cfg.eval.k_headline in cfg.eval.k_values, "eval.k_headline must be in eval.k_values")
    need(all(k > 0 for k in cfg.eval.k_values + cfg.eval.gain_curve_k), "K values must be > 0")
    need(all(0 < f <= 1 for f in cfg.eval.fractions), "eval.fractions must be in (0, 1]")
    need(cfg.eval.bootstrap_samples > 0, "eval.bootstrap_samples must be > 0")
    need(cfg.eval.importance_top_n >= 0, "eval.importance_top_n must be >= 0")
    unknown = sorted(set(cfg.eval.baselines) - set(KNOWN_BASELINES))
    need(not unknown, f"eval.baselines has unknown names {unknown}")
    v2_keys = {"inlinks_cap", "ext_cap", "prior_cap", "w_inlinks", "w_ext", "w_url", "w_prior"}
    need(set(cfg.eval.v2_formula) == v2_keys, f"eval.v2_formula must have keys {sorted(v2_keys)}")
    need(cfg.manifest.index_shards > 0, "manifest.index_shards must be > 0")
    need(cfg.manifest.reason_top_n >= 0, "manifest.reason_top_n must be >= 0")
    need(min(cfg.manifest.canonical_workers, cfg.manifest.canonical_batch_rows) > 0,
         "manifest.canonical_workers and manifest.canonical_batch_rows must be > 0")
    need(cfg.duckdb.threads > 0, "duckdb.threads must be > 0")
    _validate_full(cfg, need)
    _validate_selectdb(cfg, need)
    _validate_refresh(cfg, need)
    _validate_rank(cfg, need)
    _validate_delta(cfg, need)
    need(cfg.notify.timeout_s > 0, "notify.timeout_s must be > 0")
    _validate_recrawl(cfg, need)
    _validate_text_index(cfg, need)
    _validate_ltr(cfg, need)


def _validate_recrawl(cfg: Config, need: Any) -> None:
    r = cfg.recrawl
    need(r.api_url.startswith(("http://", "https://")) and not r.api_url.endswith("/"),
         "recrawl.api_url must be an http(s) URL without a trailing slash")
    need(len({r.result_root, r.text_root, r.log_root}) == 3,
         "recrawl.result_root, text_root and log_root must differ")
    need(min(r.job_size, r.host_docs_per_job, r.max_jobs_inflight, r.plan_max_jobs,
             r.claim_timeout_s, r.sweep_rows,
             r.stale_days, r.retry_base_s, r.max_attempts, r.robots_retry_days,
             r.host_pause_max_s, r.sync_chunk_rows, r.max_body_chars, r.archive_workers) > 0,
         "recrawl sizes, counts and intervals must be > 0")
    need(r.job_size <= 10000, "recrawl.job_size must be <= 10000, the API's max_urls")
    need(r.max_jobs_inflight <= 64,
         "recrawl.max_jobs_inflight must be <= 64, the jobs a crawler process admits")
    need(r.host_docs_per_job <= r.job_size, "recrawl.host_docs_per_job must be <= job_size")
    need(r.max_resend >= 0, "recrawl.max_resend must be >= 0")
    need(min(r.plan_interval_s, r.archive_interval_s, r.api_timeout_s,
             r.api_backoff_s) > 0,
         "recrawl.plan_interval_s, archive_interval_s, api_timeout_s and "
         "api_backoff_s must be > 0")
    need(r.claim_timeout_s > r.api_timeout_s,
         "recrawl.claim_timeout_s must be > api_timeout_s, or a slow reply looks lost")
    need(1 <= r.result_ttl_days <= 60,
         "recrawl.result_ttl_days must be 1 to 60, the API's ttl_days range")
    need(0 <= r.status_poll_s < r.result_ttl_days * 86400,
         "recrawl.status_poll_s must be >= 0 (every plan cycle) and shorter than "
         "result_ttl_days")
    need(r.retry_base_s <= r.retry_max_s, "recrawl.retry_base_s must be <= retry_max_s")
    need(1 <= r.refusal_max_attempts <= r.max_attempts,
         "recrawl.refusal_max_attempts must be 1 to max_attempts")
    need(all(re.fullmatch(r"http_\d{3}", x) for x in r.refusal_reasons),
         "recrawl.refusal_reasons must be fail reasons like http_403")
    need(r.min_free_gb >= 0, "recrawl.min_free_gb must be >= 0")
    need(r.real_text_min_chars >= 0, "recrawl.real_text_min_chars must be >= 0")
    need(r.report_rate_days >= 1 and r.report_period_days >= 1,
         "recrawl.report_rate_days and report_period_days must be >= 1")
    need(r.report_top_hosts >= 0, "recrawl.report_top_hosts must be >= 0")
    need(all(re.fullmatch(r"[0-9a-f]{40}", h) for h in r.challenge_sha1),
         "recrawl.challenge_sha1 must be 40-char lowercase hex SHA-1s")


def _field_weight(spec: str) -> float | None:
    """The weight of a `name^weight` field spec (1.0 without `^`); None if malformed."""
    name, sep, weight = spec.partition("^")
    if not name or (sep and not weight):
        return None
    try:
        return float(weight) if sep else 1.0
    except ValueError:
        return None


def _validate_text_index(cfg: Config, need: Any) -> None:
    t = cfg.text_index
    need(t.url.startswith(("http://", "https://")) and not t.url.endswith("/"),
         "text_index.url must be an http(s) URL without a trailing slash")
    need(INDEX_ALIAS_RE.fullmatch(t.alias) is not None,
         "text_index.alias must be lowercase letters, digits, '_' or '-'")
    need(bool(t.settings_file), "text_index.settings_file must be set")
    need(t.query_type in QUERY_TYPES, f"text_index.query_type must be one of {QUERY_TYPES}")
    weights = [_field_weight(f) for f in t.fields]
    need(bool(weights) and all(w is not None and w > 0 for w in weights),
         "text_index.fields must be non-empty `name` or `name^weight` with weight > 0")
    # Lucene's CombinedFieldQuery rejects weights below 1.
    need(t.query_type != "combined_fields" or all(w >= 1 for w in weights),
         "text_index.fields weights must be >= 1 with combined_fields")
    need(min(t.timeout_s, t.lease_wait_s) > 0,
         "text_index.timeout_s and lease_wait_s must be > 0")
    need(min(t.shards, t.k, t.read_batch_rows, t.bulk_bytes, t.bulk_workers,
             t.force_merge_segments, t.lookup_chunk, t.expected_bytes_per_doc,
             t.progress_every) > 0,
         "text_index sizes and counts must be > 0")
    need(0 < t.flood_free_ratio < 1, "text_index.flood_free_ratio must be in (0, 1)")
    need(min(t.retries, t.backoff_s, t.warmup_queries) >= 0,
         "text_index.retries, backoff_s and warmup_queries must be >= 0")
    need(t.fetch_k >= t.k, "text_index.fetch_k must be >= k")
    need(t.host_cap >= 0, "text_index.host_cap must be >= 0")
    need(t.prior_boost >= 0, "text_index.prior_boost must be >= 0")
    need(t.prior_score_mode in PRIOR_SCORE_MODES,
         f"text_index.prior_score_mode must be one of {PRIOR_SCORE_MODES}")
    need(t.prior_depth >= t.fetch_k, "text_index.prior_depth must be >= fetch_k")
    need(min(t.prior_scale, t.prior_scaling_factor) > 0,
         "text_index.prior_scale and prior_scaling_factor must be > 0")
    need(min(t.crawlerdb_text_max_docs, t.crawlerdb_text_chunk, t.crawlerdb_anchor_chars,
             t.crawlerdb_text_file_rows) > 0,
         "text_index crawlerdb sizes and counts must be > 0")
    need(t.crawlerdb_text_max_minutes >= 0,
         "text_index.crawlerdb_text_max_minutes must be >= 0")
    need(t.crawlerdb_text_min_interval_s >= 0,
         "text_index.crawlerdb_text_min_interval_s must be >= 0")
    need(0 < t.crawlerdb_text_statement_timeout_s <= cfg.guard.timeout_cap_s,
         "text_index.crawlerdb_text_statement_timeout_s must be > 0 and at most "
         "guard.timeout_cap_s")


def _validate_ltr(cfg: Config, need: Any) -> None:
    r = cfg.ltr
    need(r.mode in LTR_MODES, f"ltr.mode must be one of {LTR_MODES}")
    need(r.mode == "off" or bool(r.bundles), "ltr.bundles must not be empty unless ltr.mode is off")
    need(all(LTR_BUNDLE_RE.fullmatch(b) for b in r.bundles)
         and len(set(r.bundles)) == len(r.bundles),
         "ltr.bundles must be distinct names like 20261213-0123456789ab")
    need(r.give_up_h >= 0, "ltr.give_up_h must be >= 0")
    need(r.max_drift > 0, "ltr.max_drift must be > 0")
    need(r.num_threads > 0, "ltr.num_threads must be > 0")
    a = r.auto
    need(not a.enabled or r.mode != "off",
         "ltr.auto.enabled needs ltr.mode shadow or on: only a re-ranking collects the rows")
    need(a.features in LTR_AUTO_FEATURES, f"ltr.auto.features must be one of {LTR_AUTO_FEATURES}")
    need(a.train_days_before >= 1, "ltr.auto.train_days_before must be >= 1")
    train_from = a.train_days_before * 24 * 60 - hhmm_minutes(a.train_start)
    need(train_from > 24 * 60 - hhmm_minutes(cfg.rank.pull_start),
         "ltr.auto must train before G-1's rank.pull_start")
    need(a.min_batches >= 2, "ltr.auto.min_batches must be >= 2: the gate tests on one of them")
    need(min(a.folds, a.seeds, a.trees) >= 1, "ltr.auto.folds, seeds and trees must be >= 1")
    need(a.bootstrap >= 100, "ltr.auto.bootstrap must be >= 100")
    need(-1 < a.min_gain_over_bundle < 1, "ltr.auto.min_gain_over_bundle must be in (-1, 1)")
    need(a.params.get("objective") == "lambdarank", "ltr.auto.params.objective must be lambdarank")
    need(not set(a.params) & {"num_threads", "seed", *LGBM_THREAD_ALIASES},
         "ltr.auto.params must not set threads or the seed: ltr.num_threads and the seeds do")


def _validate_full(cfg: Config, need: Any) -> None:
    f = cfg.full
    need(f.chunks_per_file > 0, "full.chunks_per_file must be > 0")
    need(f.hash_chunks > 0 and YB_HASH_SPACE % f.hash_chunks == 0,
         f"full.hash_chunks must be > 0 and divide {YB_HASH_SPACE}")
    need(f.chunk_retries >= 0, "full.chunk_retries must be >= 0")
    need(f.min_free_gb >= 0, "full.min_free_gb must be >= 0")
    need(f.parse_threads > 0, "full.parse_threads must be > 0")
    need(f.connections > 0 and f.max_mb_s > 0,
         "full.connections and full.max_mb_s must be > 0")
    need(all(cfg.crawlerdb.session.get(k) == v for k, v in CSV_SESSION.items()),
         f"crawlerdb.session must set {CSV_SESSION} for the CSV text the full export parses")
    need(0 < f.sample_percent <= 100
         and abs(f.sample_percent * 1e4 - round(f.sample_percent * 1e4)) < 1e-9,
         "full.sample_percent must be in (0, 100] with at most 4 decimals")
    need(bool(f.sample_salt) and f.sample_salt != cfg.dataset.neg_salt,
         "full.sample_salt must be set and differ from dataset.neg_salt")
    need(0 < f.agg_share < 1, "full.agg_share must be in (0, 1)")
    need(bool(f.agg_salt) and f.agg_salt not in (f.sample_salt, cfg.dataset.neg_salt),
         "full.agg_salt must be set and differ from full.sample_salt and dataset.neg_salt")
    need(f.tau_margin >= 0, "full.tau_margin must be >= 0")
    need(f.kept_share_max_z >= 0, "full.kept_share_max_z must be >= 0")


def _validate_selectdb(cfg: Config, need: Any) -> None:
    s = cfg.selectdb
    need(len({s.admin_dsn_env, s.reader_dsn_env, cfg.crawlerdb.dsn_env,
              cfg.metricdb.dsn_env, cfg.rank.writer_dsn_env}) == 5,
         "selectdb DSN env vars must differ from each other, from the read-only DBs and "
         "from rank.writer_dsn_env")
    need(bool(s.forbidden_ports), "selectdb.forbidden_ports must not be empty")
    need(min(s.copy_block_bytes, s.swap_retry_attempts, s.max_db_bytes, s.est_bytes_per_row,
             s.verify_chunk, s.connect_timeout_s, s.keepalives_idle_s,
             s.keepalives_interval_s, s.keepalives_count) > 0,
         "selectdb sizes, counts and timeouts must be > 0")
    need(s.swap_retry_backoff_s >= 0, "selectdb.swap_retry_backoff_s must be >= 0")
    w = cfg.schedule.swap_freeze_window
    need(len(w) == 2 and hhmm_minutes(w[0]) < hhmm_minutes(w[1]),
         "schedule.swap_freeze_window must be [start, end] within one day")
    need(all(1 <= d <= 31 for d in cfg.schedule.swap_freeze_days),
         "schedule.swap_freeze_days must be 1-31")


def _validate_refresh(cfg: Config, need: Any) -> None:
    # Imported here: isel.schedule imports this module for hhmm_minutes.
    from isel.schedule import min_gap_days

    r, s, db = cfg.refresh, cfg.schedule, cfg.selectdb
    need(bool(s.swap_freeze_days),
         "schedule.swap_freeze_days must not be empty: they are refresh's golden days")
    need(r.start_days_before >= 1,
         "refresh.start_days_before must be >= 1: crawlerdb is closed on a golden day "
         "until guard.month_window ends")
    start = hhmm_minutes(r.start_time)
    need(start < 24 * 60, "refresh.start_time must be before 24:00")
    need(r.swap_margin_min * 60 > db.swap_retry_attempts * db.swap_retry_backoff_s,
         "refresh.swap_margin_min must exceed selectdb.swap_retry_attempts x "
         "swap_retry_backoff_s, or a retried swap runs into the freeze")
    freeze_start, freeze_end = (hhmm_minutes(v) for v in s.swap_freeze_window)
    swap_by = r.start_days_before * 24 * 60 + freeze_start - r.swap_margin_min - start
    need(swap_by > 0, "refresh.swap_margin_min leaves no time between the cycle start and swap_by")
    need(0 < r.start_grace_min < swap_by,
         "refresh.start_grace_min must be > 0 and end before swap_by")
    need(0 < r.sync_budget_min < 24 * 60, "refresh.sync_budget_min must be 1 to 1439")
    # A cycle runs until the next one starts. On the shortest gap between golden days it
    # must still hold its whole freeze and sync_budget_min after it, or a sync that waited
    # for the freeze could never run.
    gap = min_gap_days(s.swap_freeze_days)
    need((gap - r.start_days_before) * 24 * 60 + start - freeze_end >= r.sync_budget_min,
         f"refresh.start_days_before is too large for the {gap}-day gap between "
         "schedule.swap_freeze_days: the next cycle would start before this one can sync")
    need(r.max_attempts >= 1, "refresh.max_attempts must be >= 1")
    need(r.poll_s > 0, "refresh.poll_s must be > 0")
    need(r.kill_grace_s >= 0, "refresh.kill_grace_s must be >= 0")


def _validate_rank(cfg: Config, need: Any) -> None:
    r = cfg.rank
    need(hhmm_minutes(r.pull_start) <= hhmm_minutes(r.build_start)
         <= hhmm_minutes(r.build_latest) < 24 * 60,
         "rank.pull_start, rank.build_start and rank.build_latest must be in order "
         "within G-1")
    # The job ranks every batch day; a refresh cycle's golden day is one of them.
    need(set(cfg.schedule.swap_freeze_days) <= set(cfg.guard.month_days),
         "guard.month_days must hold every schedule.swap_freeze_days day")
    # The job pulls and builds G's index of the live list from G-1's pull_start, so the
    # cycle must have swapped by then; minutes from G's midnight.
    swap_by = hhmm_minutes(cfg.schedule.swap_freeze_window[0]) - cfg.refresh.swap_margin_min
    need(swap_by <= hhmm_minutes(r.pull_start) - 24 * 60,
         "refresh.swap_margin_min must put swap_by at or before rank.pull_start on G-1, "
         "or G's index holds a list that is not the one measured")
    need(r.poll_s > 0, "rank.poll_s must be > 0")
    need(r.prepull_after_h >= 0, "rank.prepull_after_h must be >= 0")
    need(r.max_attempts >= 1, "rank.max_attempts must be >= 1")
    need(all(f"{{{k}}}" in r.coverage_table_fmt for k in ("tag", "team")),
         "rank.coverage_table_fmt must hold {tag} and {team}")
    need(bool(r.teams) and r.total_team not in r.teams,
         "rank.teams must not be empty or name rank.total_team")
    spans = sorted(r.teams.values())
    need(all(len(s) == 2 and 0 <= s[0] <= s[1] < cfg.crawlerdb.num_shards for s in spans),
         "rank.teams must map to [first, last] shard ranges")
    need(all(a[1] < b[0] for a, b in itertools.pairwise(spans)),
         "rank.teams shard ranges must not overlap")
    need(timeout_seconds(r.session) <= cfg.guard.timeout_cap_s,
         "rank.session.statement_timeout must not exceed guard.timeout_cap_s")


def _validate_delta(cfg: Config, need: Any) -> None:
    d = cfg.delta
    need(d.day_offset >= 1, "delta.day_offset must be >= 1")
    need(hhmm_minutes(d.scan_start) < hhmm_minutes(d.publish_by) < 24 * 60,
         "delta.scan_start must come before delta.publish_by within the day")
    # On G-1 the rank job pulls crawlerdb text for the live list from rank.pull_start.
    need(d.day_offset > 1 or hhmm_minutes(d.publish_by) <= hhmm_minutes(cfg.rank.pull_start),
         "delta.publish_by must not be after rank.pull_start on G-1")
    need(d.connections >= 1, "delta.connections must be >= 1")
    need(0 < d.max_admit <= cfg.eval.k_headline,
         "delta.max_admit must be in (0, eval.k_headline]")
    need(d.mode in DELTA_MODES, f"delta.mode must be one of {DELTA_MODES}")
    need(d.poll_s > 0 and d.max_attempts >= 1,
         "delta.poll_s must be > 0 and delta.max_attempts >= 1")


def load_config(paths: Sequence[str | Path]) -> Config:
    """Loads and validates one or more TOML files; later files override earlier ones.

    Args:
        paths: Config files in override order.

    Returns:
        The validated, frozen config.

    Raises:
        ConfigError: If any file is missing keys, has unknown keys or bad values.
    """
    if not paths:
        raise ConfigError("at least one --config file is required")
    merged: dict[str, Any] = {}
    for path in paths:
        with open(path, "rb") as fh:
            merged = _deep_merge(merged, tomllib.load(fh))
    cfg = _build(Config, merged, "")
    _validate(cfg)
    return cfg
