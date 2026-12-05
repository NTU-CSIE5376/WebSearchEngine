# Recrawl design

- Code (implemented, tested, not deployed): `src/isel/recrawl.py`, `src/isel/extract.py`,
  `src/isel/schema.py`. Parameters: `[recrawl]` in `config/isel.toml`.
- Crawler side: the manual bulk crawl API of
  [WebCrawler PR #84](https://github.com/NTU-CSIE5376/WebCrawler/pull/84) at `cc96500`,
  used as is. Its HTTP API and result files are the same as at `bd40191`; the later
  commits change only how each crawler dispatches API requests (§4). That dispatch
  answers both problems of
  [WebCrawler#85](https://github.com/NTU-CSIE5376/WebCrawler/issues/85), and opens two
  new risks (§11).
- Run decision (2026-11-02): isel calls the API as Host2 runs it, under `manual_first`,
  and does not wait for the follow-up of §4. isel sets no rate; the crawler's
  AutoThrottle paces every host. Its sizes are the server's limits: `job_size` 10,000
  (the API's `max_urls`) and `max_jobs_inflight` 64 (the jobs a process admits). §11
  measures the normal crawl, and a stop rule ends the run.

## 1. Why recrawl

- An inverted index needs page text. The crawler keeps HTML only in
  `/data/ipc/crawl_result`, and a root cron on Host2 deletes those files after 8 hours.
- crawlerdb keeps only `content_hash`, `content_length` and `title`. The crawler never
  re-fetches a page: nothing sets `should_crawl` back to TRUE.
- 55 % of the 128M list was last fetched before June 2026.

## 2. Rule

| Rule | Value |
|---|---|
| Unit | the full hostname; `en.wikipedia.org` and `zh.wikipedia.org` count separately |
| Crawler limit | the production crawler runs AutoThrottle (target concurrency 2, delay 0.25–10 s, 16 per hostname). API and normal requests for a hostname share one downloader slot, so the recrawl adds no second rate |
| Recrawl rate | isel sets no rate. A host has at most one batch of up to `host_docs_per_job` (240) docs not yet done at the crawler; its next batch goes out in a new job once all of them have results, even while the old job waits for other hosts (§7) |
| Crawler pacing | the crawler sends a host's docs at its AutoThrottle slot rate, as it does normal URLs, with at most the slot concurrency (16) of them outstanding (§4) |
| Audit | the normal crawl of each process stays at 80 % of its baseline or more (§11). Per hostname the slot is the bound, and isel cannot raise it. The earlier per-host checks (a 10-minute rate of at most normal + 0.22 req/s, at most 67 requests in 60 s) assumed an isel interval and are dropped |
| robots.txt | always honoured |

`domain_qps.json` (default delay 5 s) applies only when `CRAWLER_USE_AUTOTHROTTLE` is
off. Every production process sets it on in `supervisord.conf`.

## 3. Capacity

The list is 64M (`eval.k_headline`), as TY Huang asked on 2026-10-27. Figures are for
the batch-20 list.

- The top 64M are 64,000,005 URLs on 1,204,079 hostnames. 14 days need 52.9 req/s,
  9.4 % of the crawler's ~560 req/s since 2026-10-29.
- isel assumes no rate. `select-full` takes the top 64M by score with no per-hostname
  cap, and the crawler's pace decides how far the recrawl gets on each host. A host's
  cycle is its job's lifetime, the status poll, the archive and the next plan.
- Until 2026-11-01 isel sized the list at 0.208 req/s per hostname (4.8 s): at most
  13.44 × 86,400 / 4.8 = 241,920 URLs each, which cut 23 hostnames. It also held each
  host for `docs × 4.8 s` from the claim. Both are gone: the crawler cannot be read
  ahead of the crawl (the API returns no slot delay or latency, and crawlerdb keeps
  none), and latency would give only the slot's ceiling, about 2 / latency at
  AutoThrottle's target 2.0, not what the share and the normal crawl leave.
- `recrawl-plan --dry-run` reports progress from `fetched_at` instead: docs left, docs
  fetched in the last day, and the days left at that pace, for the list and for its
  largest host.
- `fetched` overstates progress: it counts every 2xx HTML. In the 24 h to 2026-11-08,
  20.5 % of 934,909 fetched docs were AWS WAF 202 challenge pages. 453,326 fetched docs
  on 7,595 hosts were one shared "Client Challenge" page: status 200 with
  `text_len = 211`, so a length test alone counts it as real.
- So the report also gives two counts over on-list docs, next to `states`. `real_text`
  is the fetched docs with status 200, at least `real_text_min_chars` (200) of body
  text, and a `payload_sha1` not in `challenge_sha1`. `waf_202` is the fetched 202s.
- These docs stay `fetched`, on the list and in the index. On the dev half of golden
  batches 20 and 21, 202 docs still hit at 0.533 and 0.426, through URL terms and list
  rank. The text index also reads `challenge_sha1`: a doc whose page is one of these
  hashes is indexed by its URL and rank, without the page's text (§13). Their outcome,
  retry and host
  handling do not change: PR #29 removed the blanket 202/403 host block, because host
  probing starved healthy URLs.
- Round 6 (2026-11-01, `index-selection` experiment 2026-10-29, with that isel wait):
  two capped hosts got 0.196–0.202 req/s (13.8–14.5 days). One whose simulated slot is
  0.33 req/s got 0.159–0.171 (16.4–17.6 days), held back by its slot. Host2's capped
  hostnames have slots of 0.54–1.39 req/s. Recrawl used its whole 20 % share (7.6 req/s
  per process against 3.78 needed) and normal kept 91 %.
- In that run the share, not the isel wait, bounded the recrawl: job lifetime p50 was
  959 s against the 1,152 s wait. The wait held only the last capped hosts, once the
  share had room. Without it such a host is estimated at 0.35–0.8 req/s: 240 docs in a
  cycle of 240 ÷ (slot × 0.71) + ~60 s. That is an estimate; round 8 measures it.
- `www.espn.com`, the largest, has 638,981 URLs: 14 days need 0.53 req/s. Below that,
  its lowest-ranked URLs are fetched after the 14 days, not dropped.
- Batch-20 golden coverage (the official `indexed_rate`):

  | List | head | random |
  |---|---|---|
  | 128M | 24.75 % | 23.06 % |
  | 64M, no cap | 23.69 % | 21.99 % |
  | 64M, 241,920 per hostname | 23.58 % | 21.85 % |

- The cap's cost and gain, if every listed URL is fetched: no cap holds 8 more head
  golden URLs (23.69 against 23.58 %). Without a cap, the 23 largest hosts' tails may
  still be unfetched at a golden batch; the cap would have swapped them for URLs that
  are. No cap is better while fewer than 8 head golden URLs sit unfetched in those
  tails. The `largest_left` days in the report show it.
- Each of the 20 largest hostnames with normal traffic has at least 0.34 req/s of slot
  rate left. Per process, the recrawl needs 2.75–3.96 req/s, 8–12 % of the process's
  ~33 req/s.

## 4. Architecture: the crawler's job API

- Recrawl is not a second crawler. isel hands URL lists to the production crawler's job
  API, and the crawler fetches them with its normal spider and downloader. Each crawler
  process (PR #84 `docs/03` §3.7):
  - keeps API requests in a second scheduler queue. The crawler env
    `MANUAL_BULK_CRAWL_SCHEDULING_POLICY` picks between the queues: `manual_first` (the
    default as merged) dispatches API requests before normal ones, `balanced` alternates,
    and `normal_first` does the reverse. Jobs carry no policy.
  - admits up to 64 jobs (`MANUAL_BULK_CRAWL_MAX_ACTIVE_JOBS`) in submission order and
    groups their URLs by hostname. A host's URLs keep submission order, by job and index.
  - holds at most the host's slot concurrency of API requests per host (16 in
    production), and at most `CONCURRENT_REQUESTS` in all (256; 384 on the canary
    process 07). Requests that wait for a host's delay count.
  - feeds first the host with the longest estimated remaining time: its URLs left ÷ its
    estimated QPS.
- PR #84 was merged on 2026-10-29 (`5485bcd`) with the rules above. Host2 runs it since
  2026-10-29 17:29Z (`39e1363`): the `api` container listens on `127.0.0.1:4000`, and the
  policy env is unset, so `manual_first` applies. The image rebuild also moved Scrapy to
  2.19.0 (`requirements.txt` pins only `>=2.13`).
- On 2026-11-02 Host2 runs upstream `a289368`. Its API, IPC and crawler code for manual
  jobs is the same as `cc96500`. The API has 4 workers and `max_urls` 10000. Other teams
  also send jobs to it (about 100 on 2026-10-30), and they share each process's 64
  active jobs.
- Each process runs its normal crawl near its 256 slots (process 03: 215–234 in flight,
  109–121 of them waiting for a delay). Under `manual_first`, each outstanding API
  request takes a slot from the normal crawl, so §11 ramps up slowly.
- A follow-up fixes the starvation that §11 describes: WebCrawler PR #106 (open, not
  deployed; isel does not wait for it), branch
  `pr84-weighted-dispatch` (`6d23789`, tests in `f5a7b93`; a per-host interval added in
  `e1ae98d` and `f24189c` was dropped in `498a195`). It changes three rules and adds logs:
  - `weighted`, the new default policy: while both queues have requests, API requests get
    `MANUAL_BULK_CRAWL_SHARE_PERCENT` (1–99, default 50) of the dispatches. A queue with
    nothing to send gives its turns away and does not bank them.
  - a host holds at most `ceil(latency / delay)` + `MANUAL_BULK_CRAWL_HOST_HEADROOM`
    (default 1) API requests. AutoThrottle keeps the delay at least latency /
    `TARGET_CONCURRENCY`, so the cap follows the target: 3 at Host2's 2.0, 5 at 4.0.
    Few of them wait for the delay.
  - the priority stays #84's longest remaining time. A wait term (`6d23789`) was
    dropped (`018a0da`): it only moved first sends from mid and big hosts to small ones,
    with the same job lifetime and rates; a host at its cap leaves the queue, so small
    hosts get the free slots anyway (round 7).
  - no per-host interval. A fixed interval (4.8 s, `e1ae98d`) was dropped after review
    (`498a195`): it capped fast hosts below what their slot allows. A batch now goes out
    at the slot's rate, so a host's busiest minute can reach that rate (`www.espn.com`'s
    slot is about 83 a minute). Redirect hops and retries stay on the original slot, so
    they take its time: at 0.378 extra requests per doc (`www.cnnbrasil.com.br` on the
    normal crawl) that host's doc rate is 1 / 1.378 of its request rate.
  - `request.start`, `request.end` and `request.fail` carry `source` (`normal` or
    `manual`). The heartbeat adds `dequeued_normal`, `dequeued_manual`, `manual_active`
    and `manual_save_ms`.
- Politeness stays with the crawler: AutoThrottle and robots.txt. isel adds no rate of
  its own. It decides only which docs a host's next batch carries, and pauses a host
  after a 429 or 503.
- isel never writes crawlerdb, `/data/ipc` or `/data/manual_bulk_crawls`. It reads
  results read-only and deletes them only through the API.

```
selection run ──recrawl-sync──► selectdb recrawl.{host,doc}
                                   │ recrawl-plan (loop)
                                   ▼
  POST 127.0.0.1:4000/v1/manual-bulk-crawls {"urls": [...], "ttl_days": 3} -> job_id
                                   ▼
  /data/manual_bulk_crawls/pending/{job_id}.json + pending/crawler_NN/{job_id}.json
                                   │ each crawler takes its part, FIFO
                                   ▼
  /data/manual_bulk_crawls/results/{job_id}/request.json
  /data/manual_bulk_crawls/results/{job_id}/crawler_NN/{NNNNN.json,NNNNN.html,progress.json}
          │ recrawl-plan: GET until completed, DELETE once applied
          │ recrawl-archive (loop, read-only, completed jobs only)
          ▼
  /data/isel/text/fetch_date=YYYYMMDD/job-<batch_id>.parquet   (text, permanent)
  /data/isel/log/YYYYMMDD/job-<batch_id>.jsonl.gz              (per-URL results, permanent)
```

- The API routes each URL to the crawler that owns its domain. At POST time it creates
  `results/{job_id}/`, `request.json` and one empty partition per crawler, so a directory
  does not mean the job is done.
- Each crawler writes only its own partition and sets `completed_at` in its
  `progress.json` when its part is done. Only the API's `GET` decides that the job is
  `completed`: every partition must be done. There is no `status.json` on disk (PR #84
  `docs/03` §3.7).
- `request.json` lists the URLs as the API canonicalized and deduplicated them, in the
  order sent, and `crawler_ids`, the crawler of each URL. Result N is
  `crawler_{crawler_ids[N]:02d}/NNNNN.json`, with its HTML in the same partition. The
  API's download route resolves files the same way.
- A job expires `ttl_days` after the POST. Past that, the crawler drops it, `GET` answers
  404, and the API's hourly GC deletes its files.

## 5. Frontier schema (`schema.py`, revisions `0003_recrawl` and `0004_recrawl_host_pacing`)

| Table | One row per | Main columns |
|---|---|---|
| `recrawl.host` | hostname (a back queue) | `host_id` (low 63 bits of `md5_number_lower(host)`), `host`, `best_rank` (min of its due docs' rank, plus `REVISIT_RANK` = 2^40 for a doc fetched before), `next_at` (end of a 429/503 pause, or its next due doc), `batch_id` (the job of its batch not yet done), `throttle_streak` (batches in a row with a 429/503 and no page) |
| `recrawl.doc` | `doc_id` (signed BIGINT) | `url` (canonical), `host_id`, `rank`, `model_run_id`, `state`, `due_at`, `attempts`, `batch_id`, fetch fields, `text_file`, `text_len`, `lang` |
| `recrawl.job` | job sent to the API | `batch_id`, `job_id`, `doc_ids` (in the order sent), `state`, timestamps, `deleted_at`, `records`, `error` |
| `recrawl.batch_seq` | (sequence) | source of `batch_id` |

- Doc `state` is `pending`, `dispatched`, `fetched`, `failed` or `gone`; `pending` and
  `failed` docs are due after `due_at`. A doc is live while `rank IS NOT NULL`. Sync
  writes only `rank` and `model_run_id`; archive writes only fetch fields.
- Job `state`:

| State | Meaning | Its docs |
|---|---|---|
| `claimed` | committed; the POST has no clear answer yet | `dispatched` |
| `submitted` | the API returned a `job_id` | `dispatched` |
| `completed` | the API's `GET` reported it done; `completed_at` is the API's value | `dispatched` |
| `error` | the results break the contract (e.g. a new order); the planner halts | `dispatched` |
| `applied` | results applied; `deleted_at` is set once the API deleted them | — |
| `lost` | no results will come: refused, no reply, or unknown to the API (TTL passed) | back to `pending` |

- A job's only deadline is `result_ttl_days` (3), sent as `ttl_days`. The server stops
  an expired job; isel has no timeout of its own.
- Partial indexes: `host_ready (best_rank)` and `host_queued (batch_id)` split hosts by
  batch at the crawler; `doc_due_first (host_id, rank)` and `doc_due_revisit (host_id, rank)`
  cover due live docs never fetched and fetched before; `doc_inflight (batch_id)`
  covers `dispatched`; `doc_stale (due_at)` covers live `fetched` docs; `job_open
  (state)` and `job_undeleted (batch_id)` cover jobs still to watch or delete.
- A query on one host's due docs must name its tier (`fetched_at IS NULL` or `IS NOT
  NULL`), or it matches neither `doc_due_*` index and scans all of `doc` (25 GB on
  Host1). `_due_tiers` writes the two subqueries; `best_rank`, the idle-host wake-up and
  sync use it.
- `0004` recomputes `best_rank` of the hosts with a revisit due (found through
  `doc_due_revisit`), and its downgrade sets them back to `min(rank)`. Other hosts keep
  their value, which both revisions compute the same way.
- Every frontier transaction takes one advisory lock, so sync, plan and archive never
  interleave or deadlock. An instance lock keeps each command to one copy.

## 6. `recrawl-sync`

The `refresh` service runs it after each automatic swap, outside the swap freeze window
(`docs/DESIGN.md` §11). `isel delta --publish`, or the `delta` service in mode `publish`, runs it after its own swap on G-1
(`docs/DESIGN.md` §12); the docs it pushed out get `rank = NULL` and its new docs start
`pending`. Run it by hand after a manual swap or a rollback; it refuses to run
in the swap freeze window. It reads the live
run's manifest (one row per `doc_id`, its best rank) and upserts `host` and `doc`, one
transaction per 1M rows. Docs that left the list get `rank = NULL`, `best_rank` is
recomputed, and hosts of new or re-ranked docs lose their backoff `next_at`.

- **A new list keeps what was fetched.** `doc_id` is the canonical URL's hash, so a page
  keeps its row across runs. The upsert writes only `rank` and `model_run_id`: a fetched
  doc keeps its state, fetch time and text file, and a failed one its `attempts` and
  `due_at`. A doc off the list keeps its row too, and comes back as it left. With
  `revisit` off, a new list sends only its new docs and the kept docs not yet fetched.
  The text Parquet is permanent, so the text index has the kept text (§13).
- **`recrawl-sync --dry-run [--run LABEL]`** reports what a sync of a run (by default the
  live one) would change, and writes nothing. Run it after `publish`, before `swap`.
  It streams `recrawl.doc` out with one `COPY` (no sort) and joins it with the run's
  manifest in DuckDB. Totals: docs `new` to the frontier, `kept` (`kept_fetched`,
  `kept_real` as in §3, `kept_waiting`, `kept_left`), live docs `dropped`, and `left`,
  the docs still to send this period: new plus `kept_left`. A kept `failed` doc whose
  `due_at` falls after `report_period_days` (a refusal or robots wait of `stale_days`)
  is `kept_waiting`, not left. Per host, most `left` first (`report_top_hosts`): its pace,
  the results per day in the last `report_rate_days` of `log_root`, the share of status
  200 among them, and `days_left` = `left` over that pace. A host above
  `report_period_days` (one list period) is flagged; one with no recent result has no
  pace.
- Measured on Host2 on 2026-11-13, before any list swap: 70 % of the 2.80M docs left on
  hosts with 1,000 or more were on hosts that served no page (403, 405), only AWS WAF 202
  challenges (`www.espn.com`), or 200s without text (`www.youtube.com`). A host's pace
  is its crawler slot: one batch of 240 at a time, 380–890 s each at p50, then about 30 s
  to the next. Keeping fetched docs cannot help a host that serves no page.

## 7. `recrawl-plan`

A loop, every 30 s. No HTTP call runs inside a transaction: jobs are claimed and
committed, then sent.

1. **Recover.** A `claimed` job older than `claim_timeout_s` (600 s) is `lost` and its
   docs return to `pending`. Docs and hosts held by a job that is no longer open are
   released. With `revisit` on, up to `sweep_rows` (100,000) `fetched` docs past
   `due_at` return to `pending`. `revisit` is off since 2026-11-08: the crawler serves
   API requests first (`manual_first`), so each revisit goes before a normal-crawl
   request, and presence, which the normal crawl drives, loses more pairs than stale
   text can (§11). `due_at` is still set, so turning it on resumes revisits by due date,
   behind first fetches (step 6). Turning it off stops only the sweep: a revisit already
   `pending` or `failed` still goes out behind its host's first fetches. A 0.2 % sample
   of the live `recrawl.doc` on 11-08 found none.
2. **Poll.** Each `submitted`, `completed` or `error` job gets a `GET` at most every
   `status_poll_s` (15 s); 128 jobs (64 at the crawler, 64 completed) make about 8.5
   requests a second.
   - `completed` while the job is `submitted`: mark it `completed` with the API's
     `completed_at`.
   - `completed` but no results directory: the job stays `submitted`; report
     `config_error` (wrong mount) and claim nothing.
   - 404: `lost`, docs back to `pending`. This covers an expired job, an `error` job left
     unfixed past its TTL, and a `completed` job the archive did not apply in time.
   - `pending` or `running`: record `checked_at`.
   - An answer that cannot be used (5xx, a bad body): report `api_error` and skip only
     this job, so one broken job cannot hold back the others.
   - No connection: report `api_error` and end the round, so a dead API costs one
     timeout.
3. **Drain.** For each `submitted` or `completed` job, a host that still points at it is
   freed once every one of its docs there has a result file. `request.json`'s
   `crawler_ids` locate the files, as the archive does; one `scandir` per partition
   lists them. The docs stay `dispatched` until the archive applies the job. A host
   with a 429 or 503 among those results is freed too, and gets its pause in the same
   transaction, so the pause lands before its next batch. The apply then leaves it
   alone, since the job no longer holds it. Until 11-08 such a host stayed held until
   the whole job was applied: in the 24 h to 11-08 01:49Z it finished its own docs in
   a median 5.6 min, then waited a median 45.3 min for the job (#31). A job whose
   `request.json` is missing or shorter than the docs sent (dropped duplicates) is left
   to the apply.
4. **Delete.** Every `applied` job without `deleted_at` gets a `DELETE`. 204 or 404 sets
   `deleted_at`; anything else reports `api_error` and is tried next cycle. This runs even
   while the planner is halted.
5. **Stop** claiming if a job is in `error`, if a completed job's results are not
   mounted, during the `api_backoff_s` (300 s) pause, if `max_jobs_inflight` (64) jobs are
   at the crawler (`claimed` + `submitted`), if as many `completed` jobs wait for the
   archive (`archive_lag`), or if less than `min_free_gb` (800 GB) is free under
   `text_root`.
6. **Claim.** Ready hosts (no batch at the crawler, `next_at` passed) by `best_rank`. Each gives up to
   `host_docs_per_job` (240) due docs: those never fetched by rank, then revisits by rank.
   `best_rank` adds 2^40 to a revisit's rank, so a host with a first fetch due goes
   before any host with only revisits. A doc never fetched has no text, so it can never
   hit; a revisit only refreshes text. At about 0.97M docs a day a round of 57M
   revisits takes 59 days, longer than `stale_days`, so without this order revisits of
   good ranks would hold back first fetches of worse ones. Jobs hold up to `job_size` (10,000) URLs,
   at most `plan_max_jobs` (8) per cycle. A job lists one host's docs after another; the
   crawler regroups them by host anyway. Docs become `dispatched`, each host gets
   `batch_id`, its `next_at` stays as it is, and the claim commits. The host is ready
   again once that batch is drained, or its job is applied or lost.
7. **Send** each job and record the answer. URLs go out percent-encoded (`wire_url`):
   path, query and fragment escape what RFC 3986 does not allow there, such as `[`, `]`
   and `|`, which the API's `validators.url` rejects; existing `%XX` escapes, scheme and
   host stay as they are. A doc keeps its stored URL, its `doc_id` and its text rows' `url`.

| Response | Verdict |
|---|---|
| 200 with a `job_id` | `submitted` |
| 400 "Invalid HTTP(S) URL at index N" | the API rejects doc N even encoded: it becomes `gone` (`invalid_url`); the rest is sent again, at most `max_resend` (20) times |
| other 400, 415, 500, 503 | nothing accepted: `lost`, docs released; pause `api_backoff_s`; unsent jobs released |
| no reply, or 200 without a usable `job_id` | unknown: the job stays `claimed` until the claim timeout; unsent jobs released |

An unknown job may have been accepted. isel never learns its `job_id`, so the TTL
removes its results. Its docs go out again after the claim timeout; if the crawler took
the first job too, the crawler's per-host cap still spans both. `--dry-run` only prints
the progress report (§3).

## 8. `recrawl-archive`

A loop, every 15 s. It never changes `result_root`. A spawn pool of `archive_workers`
(8) processes does each job's file work; the main process applies results in order.

1. Take each `completed` or `error` job whose `result_root/{job_id}` exists. The archive
   never calls the API.
2. Read `request.json` (`urls` and `crawler_ids`, one crawler per URL) and, for every
   listed position N, `NNNNN.json` in partition `crawler_{crawler_ids[N]:02d}`. Check
   each record: required keys and types, `url` equal to `request.json`'s N-th URL,
   `html_file` only `NNNNN.html`, timestamps with a UTC offset. `status_code` is checked
   for type only (integer or null): the crawler passes on whatever integer the site sent
   (781 and 901 were seen), so a value is never a breach. A status outside 100–999 is
   stored as NULL `http_status`; its number stays in `fail_reason` (`http_<n>`).
3. Map results to docs (`map_results`):
   - Same length: result i is doc i. If a URL differs and equals another sent URL, the
     order changed: a contract breach. Canonicalization alone is fine (PR #84's w3lib
     2.3.1 turns `%25C3%25A9` into `%C3%A9`, so strings cannot be used).
   - Shorter (the API dropped duplicates): pair only identical strings. An unmatched doc
     is retried (`unmatched`); alone in its next job, it pairs by position.
4. A contract breach marks the job `error` and writes nothing; the planner halts until a
   fix lets a later cycle apply it. An `OSError` (permission, EIO, directory gone)
   changes nothing, and the job is retried next cycle.
5. For each 2xx HTML result, Resiliparse extracts the title, `<meta name=description>`,
   the main-content body (full text if all boilerplate; at most 200,000 chars) and the
   language, from the raw bytes or their `<meta charset>`.
6. Write one zstd Parquet per job under `text_root` and a gzipped copy of the per-URL
   results under `log_root`. Each log line has its `crawler_id` from `request.json`, so
   §11 can count the API requests of each process. Both files are dated by the job's
   `completed_at`, so a rerun
   overwrites the same files. Then apply in one transaction, marking the job `applied`
   last:

| Result | New state | Next attempt |
|---|---|---|
| 2xx HTML, challenge pages included (§3) | `fetched`; `text_file`, `text_len`, `lang`, `payload_sha1` set | after `stale_days` (30) |
| 2xx non-HTML, 404, 410 | `gone` | never |
| `IgnoreRequest` (robots.txt) | `failed` | after `robots_retry_days` (30) |
| 429, 503 | `failed`, `attempts` unchanged; host paused `retry_base_s` (10 min), or `retry_base_s · 2^throttle_streak` up to `host_pause_max_s` (6 h) when its batch had no 200 page | when the host's pause ends |
| 401, 402, 403 (`refusal_reasons`) | `failed`, `attempts + 1` | as below, but `stale_days` after `refusal_max_attempts` (2) |
| other failure, `unmatched`, extraction failure | `failed`, `attempts + 1` | `retry_base_s · 2^attempts`, cap 24 h; `stale_days` after `max_attempts` (5) |

- A 2xx applies whenever it is newer than the stored fetch. A failure applies only while
  the doc still waits on this job. A doc of the job with no result is retried
  (`no_result`).
- A 429 or 503 is about the host, not the doc, so it uses none of the doc's attempts.
  The host's pause depends on its own results in the batch:

  | Its results in the batch | Pause | `throttle_streak` |
  |---|---|---|
  | a 429 or 503 and no 200 page | `retry_base_s · 2^throttle_streak`, cap `host_pause_max_s` | + 1 until the pause reaches the cap |
  | a 429 or 503 and a 200 page | `retry_base_s` | 0 |
  | no 429 or 503 | none | 0 |

  A host that answers only 429 (or 429 and 202 challenges) waits 10, 20, 40 min, ... up
  to 6 h between batches; a host that still serves pages keeps the 10-min pause. This
  is the existing 429/503 pause made to grow, not a host block: a host with no 429 or
  503 is never paused (#29). Replayed on Host2's batches of 11-05 to 11-08: 3,496 host
  batches had a 429 and pages. Growing on any 429 would have made the 115 hosts with
  one take 70,919 h for the same batches, against 2,067 h with a fixed 10-min pause.
  The 207 spells with
  no page need the growth: a fixed 10-min pause would send 1.56M requests into them,
  against 0.21M with a 6-h cap and 0.16M with 24 h, which re-finds a recovered host
  later (4,270 vs 5,194 docs lost to the delay).
- On 11-06 to 11-07, 0.18 % of the docs whose first failure was a 403 were fetched
  later, against 57.9 % after a 429 (#32), so a refusal gets 2 attempts, not 5.

**Text Parquet.** `doc_id` (uint64, as in the manifest), `batch_id`, `url`, `final_url`,
`fetched_at`, `http_status`, `lang`, `title`, `description`, `body`, `text_len`,
`payload_sha1`. `recrawl.doc` stores the same `doc_id` as a signed BIGINT.

## 9. Storage

| Data | Size | Location | Kept |
|---|---|---|---|
| Pending job files | one manifest per open job, plus one marker per crawler in it | Host2 `/data/manual_bulk_crawls/pending` | a marker until its crawler finishes; the manifest until DELETE or the TTL |
| Raw HTML + per-URL JSON | 128M pages are 5–6 TB even gzipped; ≤ ~1.28M pages at once (64 jobs at the crawler, 64 waiting for the archive), about 256 GB at the normal crawl's ~200 KB per page | Host2 `/data/manual_bulk_crawls/results` | deleted by isel once applied; the 3-day TTL removes the rest |
| Text Parquet | ~0.35–0.4 TB per copy of the list; each `stale_days` cycle adds one until compaction exists (§13) | Host2 `/data/isel/text` | permanent |
| Gzipped per-URL results | ~8 GB | Host2 `/data/isel/log` | permanent; selectdb has no backup |
| `recrawl` schema | ~37 GB (not measured) | Host1 selectdb `:5445` | resident |

- Host2 `/data` has about 2 TB free while the crawler runs, so raw HTML cannot be kept.
  The text estimate uses Common Crawl WET (~2.8 KiB per page).
- Extraction, measured on 9 real pages of 590 KB on average: 6.5 ms per page per
  process, so 8 workers handle about 45.6M pages a day.

## 10. Deployment (`deploy/compose.compute.yaml`)

- `recrawl-plan`: `network_mode: host`, because the API listens on `127.0.0.1:4000`
  only; the API has no auth, so no token. It also sends the DELETEs. 2 CPUs, 4 GB.
- `recrawl-archive`: 8 CPUs for `archive_workers`, 8 GB.
- Threads: `pids_limit` 512 counts threads, and libraries size their pools by the host's
  144 cores, not by `cpus`. Each archive worker is a spawn process that imports
  `isel.cli` and `isel.recrawl`, so neither may import DuckDB at module level: DuckDB
  1.4–1.5 starts one thread per core on `import duckdb` (fixed in 2.0). On 2026-11-02
  that gave 208 threads per process, and 9 processes broke the pool 39 times in 40
  minutes. `OPENBLAS_NUM_THREADS=1` caps the numpy that pyarrow loads. A test checks the
  worker imports.
- Dead connections: a selectdb connection can die on one end only. On 2026-11-02 Host1
  reset the planner's connection while sending a large `_drain` result (11:48 and
  17:30); the second time the reset never reached Host2, and `recrawl-plan` waited in
  `poll()` for 16 minutes until restarted by hand. `selectdb.connect` sets TCP keepalive
  on both ends (`[selectdb] keepalives_*`): the client finds a dead server in 60 s and
  exits for `restart: unless-stopped`; the server drops a dead client in 60 s, which
  frees its instance lock for the restarted loop. libpq's own default keeps the OS
  idle time of 2 h. `tcp_user_timeout` is left at the OS default (about 15 min of
  retransmits) so a long publish `COPY` survives a server that stalls for a minute.
- Both: profile `recrawl`, `restart: unless-stopped`, `/data/manual_bulk_crawls/results`
  read-only, `/data/isel` read-write. Run `mkdir -p /data/isel` as the isel user before
  `up`, or Docker creates it as root.
- `tests/recrawl_fakes.py` holds a stub of the API and a fake crawler that write
  per-crawler partitions like PR #84; the integration tests run the whole loop against
  them. A separate local run against PR #84's own FastAPI app, with its pinned
  requirements (w3lib 2.3.1), and its partition writer at `cc96500`, with two crawlers,
  also passed. It covered a URL the API refused by index, a job that only one crawler
  had finished, which was not applied, and the `DELETE` after the apply.

## 11. Rollout

A **Hard Stop** phase needs the owner's approval before it starts. The R3 audit checks
Loki against the audit row of §2.

| Phase | Content | Precondition |
|---|---|---|
| R0 | schema, sync, plan, archive, extraction, tests, local end-to-end runs (done) | this repository only |
| R1 (Hard Stop) | check `:5445` is at 0002, migrate to 0003; `recrawl-sync` on the live run; `recrawl-plan --dry-run` | the 64M list is live; Host1 has space for the schema |
| R2 | measure each process's normal `request.end` rate over the 24 h before R3: the baseline | crawler running |
| R3 (Hard Stop) | start both loops at the server's limits (`job_size` 10,000, `max_jobs_inflight` 64); watch for 24 h | R2 |
| R4 | the full list, then only new, due and unfinished pages each period | R3 without a stop |

Measured during R3:

- Normal crawl per process: `sum by (worker_id) (count_over_time({event="request.end"}
  [10m]))` in Loki, minus the API requests of that process in the same window (the
  lines of `log_root` with its `crawler_id`, by `fetched_at`). Host2's crawler logs have
  no `source` field; that comes only with the follow-up of §4.
- Slots: `inflight`, `slot_queue` and `scheduler_size` of `spider.heartbeat`, per worker.
- Recrawl: pages fetched per hour, job lifetime (`submitted_at` to `completed_at`),
  `archive_lag`, and the rate of the 20 largest hosts.
- Politeness: the share of 429 and 503, and robots.txt refusals.
- Disk: `/data/manual_bulk_crawls/results`, `/data/isel` and free space on `/data`.

Stop rule. If one of these is true, run `stop recrawl-plan`. The archive goes on, and
the TTL removes what is left.

- The normal crawl of one process is below 80 % of its baseline for 30 minutes.
- The 429 and 503 share is more than twice that of the normal crawl in the same window.
- Host2 `/data` has less than 1.5 TB free.
- Another team's job stays `pending` behind ours for more than 1 hour.

To remove the recrawl: `git revert`, then `alembic downgrade 0002`, which drops the
`recrawl` schema. The text Parquet is not touched.

Known risks:

- **A stopped crawler.** A job's URLs span many crawlers, so nearly every job waits for
  it. Once 64 jobs are open, the planner claims nothing. If the crawler is back within
  the TTL, the jobs complete. If not, they become `lost`, and the results the other
  partitions already fetched are dropped with them.
- **Slots held by waiting requests (fix proposed, not adopted).** As merged, a host may
  hold 16 API requests, but AutoThrottle starts one per delay, so most of them wait. 16
  such hosts fill a process's 256. In a local simulation of one process with production
  settings, 88 % of the slots waited and API requests ran at 6.1 req/s. The per-host cap
  of §4 cut the waiting share to 13 % and raised API requests to 28.3 req/s.
- **Normal crawl starvation (fix proposed, not adopted; R3 measures it).** Under `manual_first`, a
  process dispatches a normal request only when no API request waits in its scheduler.
  In the simulation the normal crawl fell to 1 % of its rate; under `balanced` it fell
  to 13 %, because waiting API requests held the slots. On PR #84 the TA asked that
  neither side starve. With the follow-up at a share of 50, the normal crawl kept 56 %
  and API requests got 50.0 % of the dispatches. The simulation and its numbers are in
  index-selection `docs/experiments/2026-10-29-pr84-starvation.md`.
- **One batch per host at the crawler, not one job.** A PR #84 job is `completed` only
  when all of its URLs are done, and the crawler serves a host's URLs across jobs in
  submission order. Until 2026-11-02 a host stayed in its job until the job was
  applied, so it waited for the slowest host of that job. In round 7 (index-selection
  `results/summary_round7.md`) jobs lived 1,177 s at p50; small hosts then waited 470 s
  and mid hosts 238 s after their own docs were done. That capped every host at about
  240 ÷ (job lifetime + ~60 s), 0.19 req/s.
- That cap matters for this list. In process 03 the 0.9 % of hosts with more than 240
  docs hold 95 % of the URLs, and 92 % of the URLs lie past their host's first 240. At
  0.19 req/s, 22 of the 30 largest hosts would miss 14 days, with 2.2M URLs late, and
  `www.espn.com` would take 38 days. At its own slot rate of 0.5 req/s it takes 15 days.
- So a host is freed as soon as its batch is done (§7 Drain): it may sit in several
  open jobs, and the crawler still holds at most one unfinished batch of it. Job
  lifetimes do not grow. Each host's idle time per batch is about one plan interval
  (30 s). R3 measures what is left: per host, the time from its last `fetched_at` in a
  job to the `claimed_at` of its next job.
- **Next steps after R3.** If the normal crawl starves: the `balanced` policy (a crawler
  env the TA sets) or the follow-up of §4, both on the server side. If a fast host
  still idles between batches: a batch sized by its measured rate. If the rate is below
  the 52.9 req/s that 64M in 14 days needs: a larger `host_docs_per_job`.

## 12. Rejected alternatives

| Alternative | Reason |
|---|---|
| `crawl-requests` for recrawl | ~128,000 calls, each writing crawlerdb; HTML deleted after 8 h; nothing to track |
| Map results by URL string | the API canonicalizes URLs, so strings miss docs; map by position and check the order |
| A threshold on rewritten URLs to detect a new order | one host fills 240 of 10,000 URLs (2.4 %), so a fully rewritten host trips a low threshold; an exact check is used |
| Read each partition's `progress.json` to decide completion | a copy of the API's `job_status`; PR #84 says only the API decides, the format changed twice in one week, and it would miss the API's expiry check |
| Download results over HTTP | ~20,000 GETs per 10,000-URL job, ~60 MB/s through FastAPI at full rate, and the archive would need the API; isel sits next to the files |
| Scan `crawler_*` directories for result files | they also hold `.json.tmp` and `progress.json`, and crawler ids above 99 have 3 digits; `crawler_ids` in `request.json` locates each file, as the API's download route does |
| Count `completed` jobs in `max_jobs_inflight` | they no longer hold the crawler, so the archive's delay would slow dispatch; a separate cap of the same size is used |
| Our own job timeout plus `DELETE` to cancel | two deadlines to keep in step; the server's TTL already stops a job and answers 404 |
| Apply late results of a `lost` job | after the TTL the server drops them, so none arrive; the code is simpler without it |
| The default 14-day TTL | unapplied results would stay 14 days on `/data`; 3 days covers a job under FIFO, and a longer archive outage only costs a refetch |
| Wait for a whole wave of jobs before the next | the slowest host holds the wave |
| Permanent raw HTML | 5–6 TB against ~2 TB free; the index needs only text |
| A per-host wait between a host's jobs (`docs × min_gap_s`) | a second fixed rate on top of the crawler's slot; the batch at the crawler already holds a host back |
| A host in up to N open jobs, 240 docs each | the crawler serves a host's batches one after another, so a slow host in N jobs makes each of them live about N times longer; a fast host then gets N batches per N-times-longer job, the same rate. Only the ~60 s between jobs is saved |
| A host held until its job is applied | it waits for the slowest host of its job: 0.19 req/s per host in round 7, 38 days for `www.espn.com` (§11) |
| A per-hostname list cap from an assumed rate (241,920 at 4.8 s) | the rate is the crawler's to decide and is unknown before the crawl; it saves at most the tails of 23 hosts and costs 8 head golden URLs if they finish |
| `download_latency` or slot delay from the API to size the cap | latency gives only the slot's ceiling (about 2 / latency), not the share and normal traffic; `fetched_at` already shows the pace that results |

## 13. Inverted index

`text-index-build` and `text-index-eval` build and measure it locally; the design, the
engine choice and the trial are in [`TEXT_INDEX.md`](TEXT_INDEX.md).

- Source: the text Parquet only (`**/*.parquet`; skip `.parquet.tmp`). Per doc, keep the
  latest `fetched_at`.
- Engine: OpenSearch with ICU analysis. Quickwit ranked lower on Japanese, Hindi and
  Bengali in the trial, and Typesense keeps the whole index in RAM: about 1.1–1.65 TB for
  128M pages of body text.

| Field | Use |
|---|---|
| `_id` | the doc id; a hit matches a golden URL only by it. A golden URL that redirects is on the list under its own URL, so it still matches |
| `doc_id` | the same id as doc values only; it breaks score ties, so every build returns the same top 10 |
| `url` | displayed; its words are searchable as `url_words`, the URL with its escapes and IDN labels decoded |
| `title`, `description`, `body` | full text, one ICU analyzer; `best_fields` scores a doc by its best field, `url_words` included. The body has no positions (`index_options: freqs`): the query never uses them, and they were 45 % of the index |
| `anchor` | crawlerdb's first anchor text of a doc without text; searched, not stored in `_source` |
| `lang` | stored; the trial measured what per-language analyzers would add |

- **Live docs only.** With `prior_file = "live"` (Host2), a build indexes only docs in
  the live run's manifest. A dropped doc leaves the next build, so a golden URL no
  longer listed cannot count as ranked. A kept doc keeps its text, under the new rank;
  one that comes back on a later list returns with the text fetched before. The build
  reports `docs_off_list`.
- **Docs without text.** With a prior, a listed doc with no text row (not yet fetched,
  `failed`, `gone`) is indexed by its URL alone: the URL listed at its best rank,
  searchable as `url_words`, and that rank as its prior. A doc with any text row, even an
  empty WAF page, keeps that row. On Host2 on 2026-11-14, about 9M listed docs had no
  document. 44 % of the 2.36M docs still pending sat on hosts that refuse every
  non-browser client (Cloudflare challenges, AWS WAF CAPTCHA), so they will never get
  text. Such docs still hit: the WAF 202 docs, with no title and no body, hit at 0.533
  and 0.426 on the dev halves of golden batches 20 and 21, through URL terms and list
  rank. The build reports these docs as `fallback_docs`; `prior_docs` counts them too.
- **Shared challenge pages.** A fetched doc whose newest page is a shared bot-challenge
  page (`challenge_sha1`, §3) is indexed the same way: its URL and rank, no text. An
  older real page of the doc is used instead when there is one. Before, 453,326 docs
  carried the same "Client Challenge" title and body. The build reports them as
  `challenge_docs`. The effect on the golden hit rate is not measured yet.

Not built yet, for Host2 after WebCrawler#84 is deployed:

- **Compact the text Parquet.** `recrawl-archive` appends one row per fetch and never
  drops the older rows, so every `stale_days` cycle adds about one more copy of the
  text (0.22–0.4 TB at 128M). Needed before the first cycle ends, 30 days after the
  recrawl starts; the text index build reads only each doc's newest row.
- **Words of percent-escaped URLs: built, not measured.** Most CJK and Indic URLs are
  percent escaped, and the old `url.text` dropped the escapes, so those URLs gave no
  words. The build now indexes the decoded URL as `url_words` (`docs/TEXT_INDEX.md`).
  Host2 needs a rebuild to get the field. The gain on a golden batch is not measured
  yet.
- **Crawlerdb text for docs without text: built, not measured.** A doc without text
  takes crawlerdb's title and first anchor text beside its URL. The TA approved
  read-only access. `text-index-crawlerdb-text` reads both by primary key for exactly
  these docs, so the full export is unchanged. The next build joins them
  (`docs/TEXT_INDEX.md`, "Crawlerdb text" and the runbook under "Still open"). Run the
  command, then rebuild. An earlier script read 3.5M docs in 23 minutes; 81 % had a
  title and 94 % an anchor. The command has not run on Host2, and the gain on a golden
  batch is not measured.
- **Recall@10 in the metric.** The official metric hard-codes `ranked_num` to 0;
  `TypesenseRankMeasure` is a stub. `text-index-eval` measures it offline the same way;
  the official metric needs a `RankMeasure` PR.
