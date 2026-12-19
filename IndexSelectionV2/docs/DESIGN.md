# IndexSelectionV2 design

- Code: `src/isel/`. Each section names its modules.
- Parameters: `config/isel.toml`. Nothing tunable is hard-coded.
- Results: [`BENCHMARK.md`](BENCHMARK.md).

## 1. Goals and non-goals

**Goals**

- Every two weeks, pick K = 64,000,000 of the ~1.66 billion crawled URLs so that the
  next golden batch's `indexed_rate` is as high as possible.
- Do it unattended. The `refresh` service builds, publishes and swaps a new list before
  every golden day, and the recrawl frontier follows it (§11).
- Keep the method explainable, the evaluation free of leaks, and every number
  reproducible.
- Publish the list where the official metric reads it, with the metric's own query.

**Non-goals**

- No automatic rollback (§11). The text index is rebuilt automatically only by the
  rank job, on the evening before each golden day (`docs/TEXT_INDEX.md`, "The rank job").
- No writes to crawlerdb, the v1 selectdb (`:5444`) or `/data/ipc`. metricdb takes one
  write: the rank job sets the rank fields of each golden batch as the role `isel_rank`.
  The recrawl's results are deleted only through the crawler's API.
- No page fetching of our own and no index building yet. The recrawl asks the crawler
  to fetch the list and keeps the extracted text; the index is only planned.

## 2. Configuration (`config.py`)

- `load_config` reads one or more TOML files; later files override earlier ones.
- It fails on unknown keys, missing keys, wrong types and inconsistent values, so a
  typo never falls back to a default.
- `Config.sha256()` is a digest of the effective config. Models, runs and selectdb rows
  record it.
- DSNs never live in the config. The config names environment variables; each one may
  instead point to a secret file through `<NAME>_FILE`.

## 3. URL rules (`urlnorm.py`)

- `canonicalize` is the crawler's `w3lib.canonicalize_url`. If a URL cannot be parsed,
  it is returned unchanged.
- `DomainKeyer` gives the crawler's shard key: a host from the crawler's split list, or
  else the eTLD+1 (`tldextract` 5.1.1, offline).
- `ShardRouter` maps a key to one of 256 shards with the crawler's MD5 rule and its
  `domain_overrides` (`[routing.overrides]`).
- `md5_number_lower(text)` is the low 64 bits of MD5. It is the URL hash for sampling,
  tie breaks and `doc_id`.

## 4. Production safety (`pg.py`, `pull.py`)

| Risk | Control |
|---|---|
| Writing crawlerdb (the role can write) | Every session sets `default_transaction_read_only = on`. On top of that, `assert_read_only_sql` lexes each statement like PostgreSQL and allows one read statement only. `COPY` must be `COPY (SELECT ...) TO STDOUT`. Functions that change server state or run SQL text (`set_config`, `pg_terminate_backend`, advisory locks, `lo_*`, `query_to_xml`, ...) are refused. |
| Long statements | `statement_timeout` defaults to 120 s and never exceeds `guard.timeout_cap_s`. A shard that hits a timeout is retried on the next run. |
| Server temp files | No server-side sort or aggregate, `work_mem = 16MB`, no parallel workers. YugabyteDB's `crawler` role is no superuser and may not set `temp_file_limit`. |
| Reading while the metric works | `ReadGuard` runs before every statement. A statement may not reach into the 1st and 16th 00:00–16:00 UTC or any hour's :58–:10, even at its full timeout. It pauses while more than `guard.max_io_waiters` other sessions wait on IO (median of 3 probes). A caller's deadline bounds both waits: the guard raises `ReadDeadline` rather than admit a statement that could end past it. |
| Read load | `pull-full` reads one `yb_hash_code(url)` range per `COPY`, `full.hash_chunks` ranges per shard table (§4.1). All sessions share one budget of `full.max_mb_s` CSV bytes per second, to be set from a one-shard run on the cluster. |
| Leaking credentials | DSNs come only from env variables or secret files (`pg.require_env`) and go straight to psycopg: no record, manifest or row holds one, and config holds only the variable names. An exception message is the one way a DSN could reach a file, so the rank job records only the exception class when its message `looks_like_credential`, and refresh records the class alone. Golden keywords and URLs are written as they are: "victoria secret" is data. |
| The rank job on a golden day | Its metricdb reads and write keep only the hourly window (`metricdb_guard`): on G it waits for Metric by reading the coverage rows, and ranks the batch once every golden tag is measured. |

**Full export.** `pull-full` opens `full.connections` sessions. Each takes whole shards
from a shared queue and writes `full/export/shard=NNN/part-<lo>-<hi>.parquet`. Output is
`FORMAT CSV`, parsed by pyarrow. The session settings `datestyle`, `extra_float_digits`
and `client_encoding` fix the CSV text, and the config check refuses other values. The
run is resumable: a rerun reads only the missing files.

**S0.** S0 is the start of `pull-full`. The sample, the positives and the scored rows
all come from this one export, so they describe one crawl state.

**Golden.** `pull-golden` copies metricdb's batches, queries and URLs to
`golden/golden.parquet`. Each row keeps the raw URL and its canonical spelling.

### 4.1 crawlerdb on YugabyteDB

crawlerdb moved from PostgreSQL 16 on Host1 to YugabyteDB 2026.1.2 (YSQL, PG15 based;
tservers on .2, .3 and .4, RF 3) at the cutover of 2026-10-30, about 18:00 UTC. Host1's
`:5432` has not changed since, so isel reads only YugabyteDB. metricdb (Host1 `:5433`)
and our selectdb (Host1 `:5445`) did not move. `ISEL_CRAWLERDB_DSN` lists every tserver
with `load_balance_hosts=random` (libpq 16 or later; psycopg's binary wheel ships libpq
18), and `full.connections` opens one session per tserver.

- **Key space.** A shard table is hash-sharded on `url`: `yb_hash_code(url)` spans
  `[0, 65536)`. Each COPY reads one of `full.hash_chunks` equal ranges, an `Index Cond`
  on the primary key, so only the tablets holding the range are asked.
- **Why equal hash ranges.** Ranges cut at tablet boundaries (`yb_tablet_metadata`) would
  save a second tablet per chunk, but tablets split while data grows, so the ranges of
  a resumed export would move. Keyset pages on `url` sort every tablet, because the key
  is hashed.
- **Rate and timeout.** The size of a range is not known before the read, so its CSV
  bytes are charged to `full.max_mb_s` after it. Every COPY runs under
  `guard.timeout_cap_s` (900 s).
- **Read restarts.** A COPY under concurrent writes can fail with SQLSTATE 40001 once
  its output passes `ysql_output_buffer_size`; YSQL does not retry it then. A follower
  read (`yb_read_from_followers`, 30 s back) uses a read time older than any clock skew,
  so it does not restart. Any 40001 still rereads that chunk up to `full.chunk_retries`
  times; after that the shard resumes on the next run like a timeout.
- **One snapshot for the whole export** is not taken. `yb_read_time` and
  `pg_export_snapshot` work only inside the history retention (900 s by default), and
  raising it to hours keeps more MVCC versions under the crawler's writes. `as_of`
  filters the pool.
- **Load guard.** The read windows stay: the metric reads crawlerdb wherever it lives.
  `guard.max_io_waiters` counts `crawlerdb.io_wait_types` in the local node's
  `pg_stat_activity`; the YugabyteDB wait types are still to be measured.
- **No write or frozen counters.** YugabyteDB has no `pg_stat_io`, no PostgreSQL WAL, and
  counts `n_tup_*` per node, so `_meta.json` records only rows and seconds per shard.
- **Layout.** `_meta.json` records `hash_chunks` and `chunks_per_file`; a resumed run
  with other values, or an export directory from the old PostgreSQL path, is refused.

**Checked locally** (`pytest -m yugabyte`, image `yugabytedb/yugabyte:2026.1.2.0-b137`):
every crawlerdb session setting is accepted; the server refuses writes; a hash range
plans as `Index Scan using <table>_pkey` with `Index Cond: yb_hash_code(url) >= ... AND
< ...` and `last_fetch_ok IS NOT NULL` as a `Storage Filter` (on 200,000 rows, 1/8 of the
hash space scanned 25,080 rows); the export equals psycopg's decoding of the same rows.
Follower reads hide rows written in the last 30 s.

**To check on the course cluster before the first full read** (needs a read-only role;
the YugabyteDB `crawler` role could not log in on 2026-10-31, WebSearchEngine #21):

| Check | How | If it fails |
|---|---|---|
| `url` is the HASH primary key of every `url_state_current_NNN` | `\d url_state_current_000` | every hash range becomes a full scan; split on the real key instead |
| A hash range is pushed down | `EXPLAIN` of one `full_sql` range shows `Index Cond` on `yb_hash_code(url)` | as above |
| `shard_split_subdomain` and the 17 columns exist | `pull-dims`, then `pull-full --dry-run` | follow the cluster's schema |
| One range ends well inside 900 s | `pull-full --shards 0`; read the per-file MB/s in the log | raise `full.hash_chunks` |
| Followers serve the COPY; the crawl does not slow | tservers' read metrics; Loki `request.end` rate during the shard | lower `full.max_mb_s` |
| Wait types to count | `pg_stat_activity` during the metric's hourly scan | set `crawlerdb.io_wait_types` |

Set `full.max_mb_s` from the one-shard run. Do not read while tablet counts still grow
(split compactions), nor in the golden windows (`guard.month_days`).

## 5. Point in time and features (`features.py`, `derive.py`, `dataset.py`)

**Point in time**

- Batch b has `as_of_b = min(created_b − lead_h, S0)`, with `lead_h` = 30 h.
- The candidate pool is `pool_b = {rows with last_fetch_ok < as_of_b}`. The crawler
  fetches a URL once, so this rebuilds the crawl state before the batch.
- Golden-derived features for batch b use only batches created before b and no later
  than `as_of_b`. Older batches weigh `0.5 ^ (age_days / half_life_days)`.

**Sample**

- `derive-sample` keeps an export row when
  `md5_number_lower(url:shard:salt) mod 10⁶ < p × 10⁶`, with p = `full.sample_percent`
  (2 %). Each row's membership is independent of its neighbours.
- `TABLESAMPLE SYSTEM` is not used. It takes whole heap pages, and rows on one page
  usually share a domain: adjacent rows share `domain_id` 32.6 % of the time, against
  0.012 % at random.
- A second salted hash splits the sample into halves of `full.agg_share` (0.5):
  - the **aggregate half** only feeds domain statistics;
  - the **pool half** gives negatives, the evaluation pool, τ and the scoring checks.
- `derive-positives` takes every export row whose URL equals a golden raw or canonical
  spelling, from every shard.

**Features.** The model reads only columns registered in `FEATURES`. A feature set that
names a column in `FORBIDDEN` (`source`, `url_score`, `should_crawl`, `*_90d`, ...)
stops at `resolve_set`.

| Group | Examples | Leak risk |
|---|---|---|
| URL shape | `url_len`, `path_depth`, `has_query`, `ext_class`, `sub_www` | none |
| Fetch facts | `title_len`, `robots_bits`, `is_redirect`, `fetch_age_days` | none |
| Link counts | `log_inlinks`, `log_ext`, `rel_inlinks`, `rel_ext` | inlinks grow after the batch |
| URL history | `hist_decayed`, `hist_head`, `hist_days_since` | batches before `as_of` only |
| Domain | `lift_tld`, `lift_dkey`, `lift_host`, `lift_hp`, `dem_dkey`, `log_size_dkey` | batches and pool before `as_of` only |

**Domain rates (empirical Bayes).** Levels from fine to coarse: `hp` (host + first path
segment), `host`, `dkey` (the shard key), `tld`, global. Each level shrinks toward the
next coarser one:

```
r_tld  = (g_tld  + a) / (e_tld  + a / r_global)
r_dkey = (g_dkey + a) / (e_dkey + a / r_tld)
...
lift_x = ln(r_x / r_global)
```

`e` is the estimated crawled pages, `g` the crawled golden pages, `a` =
`features.eb_pseudo_hits`. A key with no data equals its parent, so small domains never
get extreme values.

**Membership invariant.** A row's features must not depend on whether the row is in the
sample.

- Domain statistics come from the aggregate half only.
- Every other row adds itself to its domain's counts (`own = 1`).
- Training rows never come from the aggregate half.
- `tests/test_membership.py` checks that one page gets identical features inside and
  outside the aggregate half, and that training rows share group values whatever their
  label.

**Exact sums.** Cross-row float sums are taken as `DECIMAL(38, 18)`. DuckDB adds DOUBLE in
no fixed order, and LightGBM bins 0 apart from ±4·10⁻¹⁶, so DOUBLE sums would train a
different model on every run.

## 6. Model and evaluation (`model.py`, `backtest.py`, `evaluate.py`)

**Training data for batch b**

- Positives: rows of `pool_b` whose URL equals a golden(b) spelling.
- Negatives: other pool-half sample rows in `pool_b`, sampled at `dataset.neg_rate`.
- Head and random positives get equal total weight.
- The model estimates P(url ∈ golden(b) | features at `as_of_b`).

**Training**

- The train frame is sorted by (url, shard), because LightGBM bagging samples by row
  position.
- Early stopping looks only at the last official training batch. With
  `refit_on_all = true`, the model is refit on all training batches with the best
  round count.
- A test batch never takes part in tuning.

**Recall at K.** The sample rate is p, so population rank K sits near sample rank
round(K · p). A golden row at or above that boundary counts as selected. With p = 1 this
is the exact top K.

**Rates**

- `indexed_exact_rate`: raw-string match. It is the backtest headline, kept comparable
  with earlier runs.
- `indexed_canonical_rate`: the raw or the canonical spelling is listed.
- `crawled_*_rate`: the share that was crawled by `as_of`, an upper bound.

**Confidence intervals.** A bootstrap resamples queries. A URL in c queries weighs 1/c
in each. Each scorer is compared with the reference model as a paired difference.

**Adoption rule (fixed in advance).** Tune on batch t − 1 and report on t. Adopt a
change only when its paired 95 % CI against the strongest baseline is above 0.

**Baselines:** `random`, `inlinks`, `ext`, `domain_prior`, `logreg`, `v1_features`
(the v1 feature set retrained), and, in forward evaluation only, `url_score` and the
V2 rule formula.

**Frozen model.** `train` writes `models/<id>/` with the model, its SHA-256 and a
`sample_fingerprint` (method, percent, salt, export start). `forward-eval` and
`score-full` refuse a model whose fingerprint differs from the current sample.

## 7. Output contract (`manifest.py`)

```
selection/run=<id>/
  manifest/index_shard=NN.parquet   # one row per URL
  deltas/added.parquet              # doc_ids not in the parent run
  deltas/removed.parquet            # parent doc_ids no longer selected
  _MANIFEST.json                    # written last: parent, rows, sha256 per file
```

| Column | Meaning |
|---|---|
| `doc_id` | low 64 bits of MD5 of the canonical URL; stable across runs |
| `url` | the spelling the metric matches (the crawler's spelling) |
| `canonical_url` | `canonicalize(url)`; spellings of one page share a `doc_id` |
| `host`, `domain_id`, `crawl_shard` | where the crawler keeps the page |
| `index_shard` | `doc_id mod index_shards`, for a future indexer |
| `score`, `rank`, `reason` | model score, rank (score desc, URL hash asc), top feature contributions |

- Every file is written as `.tmp`, fsynced, then renamed (`io.py`).
- `validate-manifest` checks each file's sha256 and row count. `publish` runs it first.

## 8. Full scoring and exact top K (`score.py`)

**τ.** The pool-half sample gives a score floor τ at sample rank
round(K · p · (1 + `tau_margin`)). `score-full` keeps only rows with score ≥ τ, so it
writes about 147M rows instead of 1.66B.

**Checks.** `score-full` stops, and `select-full` refuses its output, when:

- a sample row scores differently in the full pass than in the sample pass;
- the kept share differs from the sample's estimate by more than `kept_share_max_z` SDs;
- the model's sample fingerprint differs from the current sample.

**Selection.** `select-full` takes the exact top K distinct URLs, ties broken by URL
hash. A URL found in two shards keeps its best score. The result is a manifest run under
`full/selection/`.

**Resume.** `score-full` writes one file per shard and skips finished shards on a rerun.

## 9. selectdb contract (`schema.py`, `selectdb.py`, `publish.py`)

The schema lives only in `schema.py` (SQLAlchemy Core). Alembic revisions in
`migrations/versions/` apply it. `migrate-selectdb` applies them in one transaction and
then runs `alembic check` against `schema.py`; any difference rolls the whole run back.

| Table | Columns and constraints |
|---|---|
| `public.selected_urls_current` | `url` PK, `score`, `first_seen` (NULL), `run_id` FK `ON DELETE RESTRICT`, `selected_at`; the v1 columns |
| `public.model_runs` | the v1 columns, plus `status` (loading, validated, live, retired, abandoned, rolled_back; at most one live), `activated_at`, `config_sha256`, `code_version` |
| `recrawl.host`, `recrawl.doc`, `recrawl.job`, `recrawl.batch_seq` | the recrawl frontier (revision 0003): one row per hostname, per doc and per job sent to the crawler API. See [`RECRAWL.md`](RECRAWL.md) |

**How the metric reads it.** `SELECT url FROM public.selected_urls_current WHERE url =
ANY(:urls)`, 10,000 URLs at a time, as the hard-coded `select` role. Since
WebSearchEngine #7, the metric canonicalizes each golden URL and looks up only that key.

**Load (transaction 1).** `publish` validates the manifest, then creates
`selected_urls_r<id>` `LIKE selected_urls_current`, runs `COPY FREEZE`, adds the PK and
FK, runs `ANALYZE`, and checks that the row count equals K. Readers cannot see the new
table yet. `publish` refuses a database that is not at the newest revision.

**Swap (transaction 2).** Within `lock_timeout` 5 s, `swap` renames current to prev and
the new table to current, constraints included. A reader waits milliseconds and never
sees half a list. Swaps are refused on the 1st and 16th, 00:00–16:00 UTC, because
Metric's course runner reads the list from its first phase (00:05) to its measurement.

**Rollback.** `rollback` exchanges current and prev.

**Write guard.** Every write goes through `selectdb.connect`. It refuses ports 5432,
5433 and 5444, and any database that holds `url_state_current_000` or `metric_url`.

**Reader role.** `migrate-selectdb` creates the `select` role with the password the
metric hard-codes. The role can only `SELECT` from `public`; it has no access to the
`recrawl` schema.

**Self-check.** `verify-live --batch <b>` sends the metric's query as `select`.
`indexed_metric_rate` equals the metric's `indexed_rate`: canonical golden URLs found ÷
distinct canonical golden URLs.

**First run on the live :5445.** That database predates Alembic. The first
`migrate-selectdb` needs `--stamp-baseline`: it records revision 0001, then applies
0002 and 0003. Review the DDL with `--sql` first. Revision 0002 changes the list's FK from
`CASCADE` to `RESTRICT`, so a deleted run can no longer take its list with it.

## 10. Deployment (`Dockerfile`, `deploy/`)

| Part | Host | Why |
|---|---|---|
| isel jobs (`deploy/compose.compute.yaml`) | Host2 | free RAM and disk; reads crawlerdb on the YugabyteDB tservers (.2, .3, .4) and Host1's metricdb over the LAN |
| selectdb `:5445` (`deploy/compose.selectdb.yaml`) | Host1 | data on the root NVMe, not on crawlerdb's `/data` |

**Image**

- Stages: `uv` → `builder` (`uv sync --locked --no-dev`) → `test` (pytest with
  `--network=none`) → `runtime`.
- Base images are pinned by digest. `libgomp1` is installed for LightGBM.
- `USER 1014:1015` matches the host account, so files in the work dir belong to it.
- `--build-arg GIT_SHA=<sha>` becomes `ISEL_CODE_VERSION`; models, runs and
  `model_runs.code_version` record it.

**Compose**

| Setting | Reason |
|---|---|
| `profiles: [job]`, used with `run --rm` | one container per command; `up` starts nothing |
| except `recrawl-plan`, `recrawl-archive` (`profiles: [recrawl]`) | long-running loops with `restart: unless-stopped`, one instance each (advisory lock). `recrawl-plan` uses `network_mode: host` to reach the crawler API on `127.0.0.1:4000`; both mount `/data/manual_bulk_crawls/results` read-only and `/data/isel` writable |
| and `refresh` (`profiles: [refresh]`) | the refresh loop (§11) with `restart: unless-stopped`. It extends `isel`: the same bridge network, secrets, `/work` and limits as the jobs it replaces. It runs one step process at a time. `OPENBLAS_NUM_THREADS=1`, because the parent loads numpy and idles for days |
| and `rank` (`profiles: [rank]`) | the rank loop (`docs/TEXT_INDEX.md`) with `restart: unless-stopped`. It extends `text-index` and adds the secret `metricdb_rank_dsn`, the DSN of the metricdb role `isel_rank` |
| `read_only: true`, `tmpfs: /tmp` | only `/work` is writable |
| secrets as `<NAME>_FILE` | DSNs never appear in `docker inspect`, env or logs |
| `mem_limit` 128g, `cpus` 32 | DuckDB 96 GB and LightGBM 32 threads fit below the limit |
| `pids_limit` 512 | counts threads, not only processes. A function sent to a process pool must live in a module that does not load DuckDB: a spawn worker imports that module, and DuckDB 1.4–1.5 starts one thread per CPU on import. It broke the recrawl archive on 2026-11-02 (`docs/RECRAWL.md` §10), and on 2026-12-06 `select-full`'s 16 workers (33 threads each) failed the cycle of Dec 8. Tests check the imports of both pools |
| `cpu_shares: 256`, `oom_score_adj: 1000` | the crawler wins any contention; we are killed first |
| `network_mode: bridge` | jobs only connect out to Host1 |

The env file `~/isel/compose.env` (not in the repo) sets `ISEL_PROJECT`, `ISEL_IMAGE`,
`ISEL_WORK_DIR` and `ISEL_SECRETS`, and optionally `ISEL_ALERT_WEBHOOK_FILE` (§11, Alerts).

## 11. Runbook

Each step below needs the owner's approval. `pull-full` also needs the TA's approval.

```bash
# Mac: ship one commit of this directory; the server needs no repo access
SHA=$(git rev-parse --short HEAD)
git archive --format=tar "$SHA:IndexSelectionV2" | ssh ntu-sa2 "mkdir -p ~/isel/src-$SHA && tar -x -C ~/isel/src-$SHA"
# Host2, in ~/isel/src-$SHA
D="docker compose --env-file $HOME/isel/compose.env -f deploy/compose.compute.yaml"
GIT_SHA=$SHA $D build --build-arg GIT_SHA=$SHA isel
J="$D run --rm isel"
$J check-config
$J pull-golden
$J pull-dims
$J pull-full --dry-run                 # catalog only: chunks, tservers, free disk
$J pull-full --shards 0                # first time on the cluster: the §4.1 checks
$J pull-full                           # rerun until shards_missing = 0
$J derive-sample
$J derive-positives
$J build-dataset
$J backtest --feature-sets full --baselines random,v1_features,domain_prior
$J train                               # freeze before the batch's as_of
$J score-full --model-dir /work/models/<id>
$J select-full
$J migrate-selectdb --sql --stamp-baseline   # review the DDL
$J migrate-selectdb --stamp-baseline         # first run on the pre-Alembic :5445 only
$J publish --run-dir /work/full/selection/run=<id>
$J recrawl-sync --dry-run --run <id>   # what the swap keeps, adds and drops; writes nothing
$J swap --db-run-id <n>
$J verify-live --batch <b>
# recrawl (docs/RECRAWL.md §11), against the crawler API as Host2 runs it
$J recrawl-sync                        # after a manual swap; refused in the freeze window
$D run --rm text-index text-index-build   # after a manual sync: index the new list's docs
$D run --rm rank rank --dry-run        # what the rank job would write; builds and writes nothing
$D --profile rank up -d rank           # index on G-1, G's rank rate on G, every golden day
$J recrawl-plan --dry-run              # per-host capacity report; sends nothing
$D --profile recrawl up -d recrawl-archive recrawl-plan
$D --profile recrawl stop recrawl-plan # stops sending new jobs at once
```

**Recovery**

- A bad list: stop `refresh`, then run `$J rollback` and `$J recrawl-sync` (below).
- The metric back on v1: the TA sets `--select_db_url` back to `:5444`.
- After an interruption, `pull-full` and `score-full` resume, and `swap` and
  `recrawl-sync` are safe to rerun.
- `derive-sample` refuses a finished sample, and `derive-positives` refuses files
  without `_meta.json`. Move the directory away first.
- `publish` loads in one transaction. A second `publish` of a run that loaded fails on
  `run_label`.
- `refresh` handles all of these cases from the evidence on disk.

### Automatic refresh

`$D --profile refresh up -d refresh` starts a loop that makes a new list live before
every golden day G (a `schedule.swap_freeze_days` day). Run `check-config` on the image
first. The service needs the TA's standing approval: it reads crawlerdb (`pull-full`)
and metricdb (`pull-golden`) once per golden day.

Each G owns one cycle (`isel/schedule.py`, `[refresh]` in the config):

| Time (UTC) | What happens |
|---|---|
| `start_at` = G−2, 02:15 | clear the old export; pull golden and dims; export crawlerdb |
| until `swap_by` = G−1 15:00 | derive the sample and positives, train, score, select; publish; swap |
| after the swap | verify; `recrawl-sync`, which starts only with 2 h left before the 00:00 freeze or after the freeze ends; delete every selection run but live and prev |
| `ends_at` = the next G−2, 02:15 | the next cycle starts |

The steps after the swap run even after `swap_by`. The live run belongs to the cycle
when its `model_runs.cutoff_datetime` is at or after `start_at`.

- **No progress file.** Before each step, `refresh` reads the evidence: the stamps in
  `_meta.json`, `meta.json` and `_MANIFEST.json`, and the `model_runs` rows. A killed
  step is planned again and starts from what it left.
- **One step process.** Each step runs in its own spawned process and process group.
  However the step ends, by returning, by dying or at its deadline, what is left of the
  group gets SIGTERM, then SIGKILL, before the outcome is written. A step process still
  alive gets up to `refresh.kill_grace_s` between the two. A step process killed by the
  OOM killer thus takes its pool workers with it at once.
  `docker compose stop refresh` ends the group the same way.
- **What a cycle checks.** A step is done only when its evidence holds. Every export
  shard finished. The sample, positives, model and scores carry the stamps of this
  export. The selection run has K rows and a `_MANIFEST.json`. `publish` verifies the
  manifest's checksums and loads exactly K unique URLs. The live row is this cycle's
  run, `verify` reads exactly one live row, and the sync loaded the live run's id. A
  step that returns without its evidence counts as a failure.
- **No model judgment.** A cycle does not compare the new list with the live one, so a
  new model may replace most of the old list. `verify` records the metric rate per tag,
  and the live and prev runs stay in the work dir until the next cleanup. Quality
  thresholds, if any, belong to a separate evaluation.
- **The first start.** The service acts on the cycle that owns the moment it
  starts. Before that cycle's `clear_by` (`start_at` + `refresh.start_grace_min`, 12 h),
  the cycle begins at once: it deletes the old export and reads crawlerdb. Later, it ends
  `skipped_late` and keeps the old export, because a new one would not be ready by
  `swap_by`. Work begins at the next `start_at`. A restart after the old export is gone
  goes on until `swap_by`.
- **The first swap** is followed by a cleanup that deletes every selection run but live
  and prev.
- **The text index** is built by the `rank` service on G-1, which then writes G's rank
  rate (`docs/TEXT_INDEX.md`, "The rank job"). Refresh does not build it.
- **The swap deadline.** `swap_by` is G−1 15:00 (`refresh.swap_margin_min` 540), when
  the rank job starts on G's list: it pulls that list's text and builds its index on
  G−1, so a later swap would leave G with no index of the measured list. A cycle that
  misses it ends `skipped_late` and G keeps the previous list. The config check refuses
  a `swap_margin_min` or `swap_freeze_window` that puts `swap_by` after
  `rank.pull_start`.
- **Changing the golden days.** Metric's course runner (`Metric/deploy/course/
  run_golden.py`, `DATES`) decides the days and times. Here the days are
  `guard.month_days` and `schedule.swap_freeze_days`; a test in `tests/
  test_course_schedule.py` checks that the two agree. Times need no change as long as
  `run_golden.py --preview` accepts them (Taipei 08:00–23:00, G 00:00–15:00 UTC): the
  rank job waits for Metric's rows, and the freeze and the rank deadline end at
  16:00 UTC. A schedule that measures later, such as the default crontab's head set at
  18:00, needs `guard.month_window` and `schedule.swap_freeze_window` to end after it.
  Build the image and recreate `refresh`, `delta` and `rank` before the new G−2 02:15,
  and not while a cycle sits between its `start_at` and `clear_by`.
- **Free disk.** The export stops before a file when `work_dir` has less than
  `full.min_free_gb` (150 GB) free. Its clear frees the old export first, so the disk
  needs about 150 GB plus the growth of the new export, and the score's DuckDB spill
  (`duckdb.max_temp_directory_size`) goes to the same disk. Check `df` before a cycle.

`$J refresh --status` prints the cycle, its outcome, the evidence, each step's state and
the next decision. It writes nothing and holds no lock; `work_lock` says who holds
it: `free`, `commands` or `refresh`. The outcome of each cycle is
`work_dir/refresh/outcomes/<G>.json`:

| Status | Meaning |
|---|---|
| `running` | the cycle has work left |
| `done` | the new list is live, verified and synced; old selection runs are gone |
| `skipped_late` | `swap_by` passed before the swap, or the cycle had not cleared the old export by `clear_by`; the old list stays live |
| `withdrawn` | someone rolled back, abandoned or replaced this cycle's run |
| `failed` | a step failed `max_attempts` times, or the cycle ended unfinished |

An error stores the step and the exception class only. The message is in the log
(`$D logs refresh`).

A step that raises counts one failure toward `max_attempts`. Three cases do not count,
and the step runs again on the next tick, until its deadline:

- Any step lost or could not open a database connection: crawlerdb, metricdb or
  selectdb. Every such step is safe to rerun, and the export resumes file by file.
  A refusal that a retry repeats does count: a wrong password, a missing privilege,
  or a setting the role may not change (`isel.pg.connection_lost`).
- The export still misses shards.
- The swap timed out on its lock.

**Retry a cycle.** A finished cycle never acts again. To retry a `failed` cycle, delete
or rename its outcome file `work_dir/refresh/outcomes/<G>.json` before `swap_by`. The
next tick plans from the evidence: the export, sample, model, scores and selection run
on disk are kept. Refresh reads only `<YYYY-MM-DD>.json` names there, so a renamed copy
such as `<G>.failed.json` stays as a record.

**Alerts (`notify.py`).** A final record never acts again, so someone has to see it while
there is time. The service sends one Discord message, after it saved the record, when:

| Service | Final state that sends a message |
|---|---|
| refresh | `failed`, `skipped_late`, `withdrawn` |
| delta | `refused`, `failed` |
| rank | `refused`, `failed` |

A message names the service, the golden day, the state and, for refresh, the step and the
exception class. It never holds an exception's text, which can hold a DSN: read that in the
service's log. A webhook that fails is logged (`alert not sent`) and changes nothing else.
It is not sent again.

Rank also says that G `still waits`, once for each reason, with the job's own reason
text: before G's deadline (`measure_from`) for a reason that would refuse G, which a
tick by hand may still fix, and from it while Metric has not measured all of G.

Delta is the second alarm for a list that did not go live. It runs in its own container,
and at `delta.scan_start` on G-1 it refuses a live list from another cycle. That includes a
refresh that is still building: check `refresh --status` before you act. It sends nothing
while `delta.mode` is `off`.

To turn alerts on, write the webhook URL to a file that only the isel user can read, set
`ISEL_ALERT_WEBHOOK_FILE` to its path in `~/isel/compose.env`, and run `up -d
--force-recreate` for each service between its steps. A plain `up -d` keeps the old
container when only a secret's path changed. Then check both ends:

```bash
$D exec refresh isel --config /app/config/isel.toml notify-test     # the running container
$D exec delta isel --config /app/config/isel.toml notify-test
$D exec rank isel --config /app/config/isel.toml notify-test
```

Without the variable the services start and send nothing.

After a message from refresh:

1. Read the cause: `$D logs refresh`, and `$D run --rm refresh refresh --status`.
2. Fix it, then retry the cycle (above) before `swap_by`. An unfixed cause uses up
   `refresh.max_attempts` again.
3. After `swap_by` the old list is the one measured on G.

**The work lock.** A refresh tick holds `work_dir/refresh/lock` exclusively while it
observes and runs a step. Every command that reads or writes what refresh rebuilds, or
uses `duckdb_tmp`, holds it shared: `pull-*`, `derive-*`, `validate-routing`,
`build-dataset`, `backtest`, `train`, `forward-eval`, `select-sample`, `score-full`,
`select-full`, `migrate-selectdb`, `publish`, `swap`, `rollback` and `recrawl-sync`.
These commands still run beside each other. Beside a refresh step they exit with code 3,
and refresh skips its ticks while they run. `check-config`, `report`, `verify-live`,
`validate-manifest`, the recrawl loops, `text-index-build` and `text-index-eval` never
take the lock. `text-index-crawlerdb-text`, by hand or in the rank job, holds it shared
only while it reads `dims/split_hosts.parquet`, not during its crawlerdb lookups; beside
a refresh step it fails with `LockBusy`.

**Roll back by hand.**

```bash
$D --profile refresh stop refresh      # ends the running step's process group
$J rollback
$J recrawl-sync                        # the frontier follows the restored list
$D --profile refresh up -d refresh     # a cycle whose run was rolled back ends `withdrawn`
```

A finished cycle never acts again. After a manual swap or rollback, run
`recrawl-sync` by hand.

## 12. Delta lane (`delta.py`)

A refresh cuts its list from an export that is two to four days old on the golden day
G. Pages first fetched after that export cannot be on the list. On G=12-01 they held
1.8 / 2.8 pt of indexCov (random / head). `isel delta` adds the best of them to the live
list on G-1, before the rank job reads it.

```
isel delta --dry-run [--since ISO]     # scan, score, derive under work/delta; no selectdb
isel delta --publish                   # also load, swap and recrawl-sync, inside [delta]
```

The steps:

1. **Scan.** `pull_full` reads every crawlerdb row with `last_fetch_ok >= since` into
   `work/delta/run=<live>/scan=<UTC day>/export`. `since` is the live run's
   `snapshot_at`, the export's `started_at`. The scan uses `delta.connections` sessions, the read guard and the byte
   rate of `pull-full`, and resumes. A failed shard is recorded and left out. It holds
   no lock.
2. **Score.** The live cycle's FeatureStore (`next_batch`) and the live model
   (`frozen_model`) score each row in frame mode `delta`. That mode differs from `score`
   in one point: it keeps rows fetched at or after the target batch's `as_of` (the
   snapshot), at `fetch_age_days` 0. Every other feature is the one the same row gets
   in the export, so the delta scores and the live list's scores are on one scale. The
   lane refuses a work dir whose snapshot or target batch differs from the live run's.
   Rows below the live list's `boundary_score` cannot enter it and are dropped.
3. **Derive.** The live manifest rows and the kept rows merge. A URL in both keeps its
   higher score; a tie keeps the live row. The top K in `RANK_ORDER` become a new run,
   written by `write_run` with the live run as parent, so `deltas/` lists what changed.
   `_MANIFEST.json` copies the live run's facts (`scope`, `k`, `model_dir`, `snapshot_at`,
   `target_batch`, …) and adds `derived_from`, `delta_since`, `delta_rows`, `admitted`
   and `pushed_out`. `admitted` always equals `pushed_out`.
4. **Publish.** `load_selection`, `swap`, then `recrawl-sync`. The derived run's
   `model_runs.cutoff_datetime` is the live run's, so the cycle does not change.

**Refusals.** Every run needs one live run that is a select-full run of the cycle that
owns now, and is not itself derived. `--publish` also needs all of these:

- `delta.mode` is "publish";
- today is G − `delta.day_offset`, G the next `guard.month_days` day;
- the time is from `delta.scan_start` to before `delta.publish_by` (09:10–14:30 UTC);
  the publish rechecks the time after the load and drops the loaded table when late;
- the swap freeze and the guard's month window are not active;
- selectdb holds no loaded run that was never swapped in, because a load drops such
  tables;
- `admitted` is at most `delta.max_admit`.

**With the refresh.** `delta` holds the shared work lock for the score, derive and
publish steps. A refresh never takes a run with `derived_from` as its own selection
(`refresh._model_run`). After the swap, the cycle's FOLLOW steps verify and sync the
new live run, and the cleanup keeps it (live) and the cycle's run (prev, for a
rollback). CLEAR deletes `work/delta` with the export.

**With the rank job.** The rank job pulls crawlerdb text for the live list from
`rank.pull_start` (15:00) on G-1, so the config refuses a `publish_by` after it when
`day_offset` is 1. The pull and the build then use the derived list
(`docs/TEXT_INDEX.md`). While `delta.mode` is not "off", the rank job's pre-pull leaves
crawlerdb to the lane's scan from `delta.scan_start` to `delta.publish_by` on its day.

**Cost.** The 12-03 measurement: a full scan of the four tables is 7.9 session-hours,
about 2.6 h with 3 sessions. The 12-01 backtest estimated +1.0 / +1.9 pt indexCov and
+0.3 / +0.4 pt RankCov from a swap before 15:00.

**Scans.** A scan goes to `work/delta/run=<live>/scan=<UTC day>`: a rerun the same day
resumes it, a run on a later day scans again, because an older scan misses the pages
fetched since. The derived run stays in the scan's `selection` until every check passes;
only then it moves to `full/selection` and loads. A run refused after that moves to the
scan's `rejected`, so no later select-full takes it as its parent.

**The service.** `isel delta --loop` (compose service `delta`, profile `delta`) ticks
every `delta.poll_s` and runs the lane once per golden day G, on G − `delta.day_offset`
from `delta.scan_start`, as `delta.mode` says:

| `delta.mode` | What the loop does on G-1 |
|---|---|
| `off` (base config) | nothing |
| `dry_run` | scans, scores and writes the derived run under the scan; no database |
| `publish` | also loads, swaps and syncs the recrawl, before `delta.publish_by` |

Its record of G is `work/delta_state/<G>.json` (outside `work/delta`, which a refresh
CLEAR deletes); `isel delta --status` prints them. A run that ends is `done`, a refusal
is `refused`; neither runs again for G. A busy work lock or a lost connection defers to
the next tick, which resumes the scan; any other error counts an attempt, `failed` at
`delta.max_attempts`. A record still pending at `delta.publish_by` is `failed` and the
live list stays. If the live run is already a delta run, the record is `done`.
