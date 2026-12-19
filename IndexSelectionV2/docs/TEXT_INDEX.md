# Text index

The text index makes the selected list searchable, so the metric's `ranked_rate`
(Recall@10 on golden keywords) can stop being 0. This page records the engine choice,
the design, and the local trial that backs both.

Status: engine decided (OpenSearch, see [Decision](#decision)); built and measured
locally on 2026-10-23. The query and a URL field were then tuned on golden batch 20's
own pages ([Golden batch 20 with its own pages](#golden-batch-20-with-its-own-pages)).
A review the same evening indexed the body without positions, fixed the build's disk peak
and its failure handling, added the Host2 services, and measured batch 20 as the official
metric would count it ([Golden batch 20 as the official metric counts
it](#golden-batch-20-as-the-official-metric-counts-it)). On 2026-11-07 the index was built
on Host2 from the list's recrawl text, 52M docs, and the ranking was reworked for that size
([Golden batches 20 and 21 on 52M docs](#golden-batches-20-and-21-on-52m-docs)). The official
metric does not search this index; [the rank job](#the-rank-job) writes its rank rate.

## Commands

| Command | Does |
|---|---|
| `text-index-build [--text-root DIR]` | loads the newest text of each doc, and the URL of each listed doc without text, into a new index `isel-text-<utc id>`, checks the count, merges it, blocks writes, then moves the alias `isel-text` to it in one call |
| `text-index-crawlerdb-text [--text-root DIR]` | reads crawlerdb's title and anchor text of the listed docs without text into `crawlerdb_text_root`, with its pull record `_PULL.json`, for the next build; read-only on crawlerdb. The rank job runs it before each G-1 build; by hand it is a repair |
| `text-index-eval --batch N` | searches each golden keyword of batch N on the alias and reports Recall@10 against its golden URLs |
| `rank --loop \| --once \| --dry-run [--golden-day G]` | the rank job below: on G-1 pulls crawlerdb text for the live list and builds the index from it; on G writes a shadow count, then G's rank rate into metricdb |
| `ltr-train --golden-day G` | trains, gates and maybe adopts G's re-ranking bundle now, as the rank job does before G with `ltr.auto`; writes `work/ltr/auto/<G>.json` |
| `ltr-backfill --golden-day G` | saves a done G's candidates on the index it was measured on, for `ltr-train`, if they cannot hold G's answers; for a G ranked before the job saved them |

Local engine: `OS_HEAP=3g docker compose -f deploy/compose.opensearch.yaml up -d --build`.

## Design

- **Input.** The text Parquet that `recrawl-archive` writes (`TEXT_SCHEMA`). A first
  DuckDB pass picks each doc's newest row without the bodies, so 128M page bodies are
  never sorted; a second pass reads only the winners. A row with text beats any row
  without it: about 620,000 rows hold an empty WAF page from before revision `0004`. Such
  a doc stays in the index, where the words of its URL can find it.
- **Challenge pages.** A row whose `payload_sha1` is in `[recrawl] challenge_sha1` is a
  shared bot-challenge page: one text under many URLs. On Host2 on 2026-11-08, 453,326
  fetched docs on 7,595 hosts held the same "Client Challenge" page. Such a row counts
  as a row without text, so an older real page of the same doc wins. A doc whose winner
  is a challenge row is still indexed, with its URL and its prior but no `lang`, `title`,
  `description` or `body`. The build reports these docs as `challenge_docs`. They are
  not part of `fallback_docs`: `docs` minus both is the docs indexed from a text row of
  their own. Only the hash decides. A short real page keeps its text, and so does a new
  challenge page whose hash is not in the list yet. An empty list turns the rule off.
  The effect on the golden hit rate is not measured yet.
- **Crawlerdb text.** A listed doc can have no text of its own: it was never fetched, the
  host refused us, or its only page is a challenge page. Its document then has no
  `title`, `description` or `body`. The normal crawler often read such a page before,
  and crawlerdb keeps its title and the first anchor text that linked to it.
  `text-index-crawlerdb-text` picks these docs with the build's own rule (`pick_docs`)
  and needs a list (`prior_file`). It asks crawlerdb for the list URL of each doc, best
  rank first, and writes `doc_id`, `title` and `anchor` to Parquet under
  `crawlerdb_text_root`. One row per doc that has a title or an anchor; the anchor is cut
  to `crawlerdb_anchor_chars`.
  - A run is incremental. The dataset's rows of the docs it wants are kept, whatever list
    they were pulled for, in `reused.parquet`; only the wanted docs without a row are
    asked (`docs_to_ask`). A `doc_id` is fixed by the canonical URL, so rows carry over
    from one list to the next, such as from a full list to the delta lane's derived run.
    The rows of docs that left the list or got text of their own go. A doc crawlerdb
    had nothing for has no row, so the next run of another list asks it again. A run
    that stops early writes those docs to `unfound/ids.parquet` in the dataset, and the
    next run of the same list skips them (`docs_skipped`), so resumed runs never ask a
    doc twice and always reach the end. A kept row is never refreshed: to pull every doc
    again, delete the dataset root.
  - Every statement is `SELECT url, title, anchor_text FROM url_state_current_NNN WHERE
    url = ANY(%s)` with at most `crawlerdb_text_chunk` URLs: one primary-key read of one
    shard table. It goes through the read-only gate, the pacer
    (`crawlerdb_text_min_interval_s`) and the read guard, on one connection with the
    `[crawlerdb.session]` settings, except `statement_timeout`: each lookup runs under
    `crawlerdb_text_statement_timeout_s` (30 s), so the guard admits lookups until about
    :57:30 instead of :56 at the session's 120 s. A URL is asked in each of its candidate
    shards; `urls_sent` against `docs_asked` shows how often. Such a doc counts as asked,
    and can go to `unfound/`, only once its lookups in every candidate shard were sent.
    Nothing is written to
    crawlerdb. On 2026-12-04 a lookup of 2,000 URLs took 0.13-0.49 s (median about
    0.26 s) on the course cluster, alone or three at once, so at a 0.5 s interval the
    pacer, not the cluster, sets the pace.
  - A run writes its files beside the dataset and puts them in its place at the end, by
    two renames: the dataset becomes `<root>.old`, the new files become `<root>`, and
    `.old` is deleted. A build that finds only `.old`, after a run died between the two
    renames, reads it; the next run moves it back first. A failed run leaves the old
    dataset. A run holds the build lock
    (`text_index/build.lock`), so it never runs beside a build or another run: the later
    one fails with `LockBusy`. It holds the work lock shared while it reads
    `dims/split_hosts.parquet`, which a refresh step rewrites, and not during the
    lookups, so a refresh step waits for it only that long.
  - A run writes its report into the new dataset as `_PULL.json` before the renames, so
    the record always describes the rows beside it: `prior_run` (the live run whose list
    it read), `started_at`, `finished_at`, the counts, `complete` and `stop_reason`. A
    build reads it
    under the build lock and records it as `crawlerdb_text_run`. A dataset without one,
    such as one pulled before records, belongs to no run.
  - The lookups end by `crawlerdb_text_max_minutes` after the first one, which comes
    after the local pick of the docs, or by a caller's earlier deadline (`until`, the
    rank job's `rank.build_start`). The deadline goes into the read guard: it sends a
    lookup only if the lookup ends by then at its full statement timeout, and it raises
    `ReadDeadline` instead of sleeping through a closed window or pausing on IO load past
    it. A lookup cut by its statement timeout or a lost connection ends them too. The
    rows found so far are kept, and the report says `complete` false with the
    `stop_reason` (`deadline`, `statement_timeout` or `connection_lost`), so a run never
    sleeps through a golden day or into the rank build and the next run asks only the
    rest. A run stopped before its first lookup leaves the old dataset: by the read
    windows with `ReadWindowClosed`, otherwise with the error. `host2.toml` sets 150
    minutes; 0 means no limit. The report counts the docs wanted, reused, to ask, asked
    and found, those with a title and with an anchor, the queries and URLs sent, the
    seconds of the lookups, of the pacer and guard waits (`admit_seconds`) and of the
    run.
  - The build joins the dataset onto the docs without text and fills `title` and the
    field `anchor`. A doc with text of its own never takes crawlerdb text. A title or
    an anchor on more than `crawlerdb_text_max_docs` of these docs is dropped, each on its
    own. Such a title is a challenge or error page the crawler stored, such as "Just a
    moment...". Such an anchor is a navigation link, such as "Menu": crawlerdb keeps only
    the first anchor of a page. The build reports `crawlerdb_text_docs`, the docs that took a title or an
    anchor. They are still counted in `fallback_docs`, `challenge_docs` or the text
    docs, as before. With `crawlerdb_text_root` unset or empty the build is as before
    and the count is 0.
  - `anchor` uses the `text` analyzer and is left out of `_source`: nothing reads it
    back. The query searches it with weight 1. The weight and the title limit of 100 are
    not tuned, and the gain on a golden batch is not measured.
- **Document.** `_id` is the doc id in decimal. `url` and `lang` are stored; `title`,
  `description` and `body` are full text, and `body` is left out of `_source`. The body
  is indexed without positions (`index_options: freqs`): BM25 needs only term counts,
  and positions were 45 % of the index. The URL's words are searchable as `url_words`.
  The build fills it with `url_words(url)` (`urlnorm.py`): the stored URL with its
  percent escapes decoded as UTF-8 and its `xn--` host labels decoded to Unicode. So
  `/wiki/%E6%9D%B1%E4%BA%AC` gives the word `東京`. `url` itself is unchanged, and
  `url_words` is left out of `_source`. Until 2026-11-15 the field was `url.text`, a
  sub-field of the stored URL: escapes gave no words, and an IDN host gave punycode.
  The numbers below that name `url.text` were measured on that field.
  `doc_id` holds the same id as doc values only, for sorting. `sel_prior` is a
  `rank_feature`, `prior_scale / (rank + 1)`, from the doc's rank in the selection manifest
  (`prior_file`). With a prior, only the docs on that list are indexed. A listed doc with
  no text row gets a document of its list URL and rank alone, so `url_words` and the prior
  can still find it (`fallback_docs` in the build report). A build fails when no doc with
  text is on the list. `prior_file = "live"` reads the live run's label from selectdb and
  checks its manifest (`validate_run`), so a swap needs only a rebuild. The `refresh`
  service does not rebuild the index: once its `recrawl-sync` is done (`refresh --status`),
  run `text-index-build` by hand.
  `config/text_index/icu.json` holds the settings and mappings.
- **Analysis.** One analyzer for every text field and language: `icu_tokenizer` (Unicode
  word breaks with dictionaries for CJK and Thai) and `icu_folding` (case, accents,
  width). A keyword's language is unknown, so per-language analyzers would need routing;
  the trial measures what they would add. `url_words` uses the same two steps after a
  character filter turns each run of characters that are not letters, digits or marks
  into one space.
- **Query.** `best_fields` over `title^2`, `description`, `body`, `url_words^2` and
  `anchor`: a doc
  scores by its best-matching field. The type and weights were chosen on half of golden
  batch 20's keywords and confirmed on the other half ([Tuning on batch
  20](#tuning-on-batch-20)); the URL weight came later, on 51M docs. The keyword is never
  parsed as query syntax. A `rescore` then applies the prior to the best `prior_depth` matches:
  with `prior_score_mode = "multiply"` it scales BM25 by `1 + prior_boost × ln(1 + sel_prior)`,
  with `"total"` it adds `prior_boost × ln(1 + sel_prior)`. The client reads `fetch_k` hits and
  keeps the best `k`
  with at most `host_cap` per host, without `www.`.
  Equal scores are ordered by doc id: Lucene would order them by internal doc id, which
  concurrent loading assigns differently in every build. Anserini fixed the same problem
  the same way ([Lin and Yang, SIGIR 2019](https://arxiv.org/abs/1807.05798)). `rescore`
  rules out a sort on `doc_id`, so the client breaks these ties on the hits it reads.
  With the prior off, the query sorts on `doc_id` as before.
- **Build.** A new index per build, in bulk-load mode (no replica, no refresh, async
  translog).
  - One build runs at a time: it holds a lock file in the work dir. It first deletes
    indices that killed builds left, and checks that the disk can take twice the
    expected index and stay out of the flood stage.
  - `_bulk` requests of 8 MiB, two in flight, resent whole on 429, 503 or a lost reply.
    Reads are resent the same way; requests that must not run twice (create, delete,
    alias move, merge) are not.
  - After the load: refresh, check that the index holds every doc, flush, wait until the
    retention leases pass the last operation (or stop), check the disk again for one
    more copy of the index, commit again, force merge to one segment and check the merge
    task. Every poll of the task refreshes, so each merged shard frees its old segments
    at once. Then restore refresh and durability, and block writes.
  - One `_aliases` call moves the alias. If its reply is lost, the alias shows whether it
    moved. A failure before the move deletes the new index and leaves the alias as it
    was. With `keep_prev`, the previous index stays for rollback; older ones are
    deleted, and newer ones (another build's) never.
- **Eval.** For each golden keyword, the top 10 ids are compared with the doc ids of its
  golden URLs. `recall_pairs` counts (keyword, URL) pairs, as the metric's old rank
  code did, with never-crawled URLs in the denominator; `recall_unique` counts distinct
  URLs, as the coverage tables do. Both have a 95 % interval that resamples keywords; in
  the distinct-URL one, a URL golden for c keywords weighs 1/c in each. `presence` is
  the share of golden pairs whose page is in the index, the ceiling of both. With a
  prior, every listed page is in the index, with text or by its URL alone.

## The rank job

`isel rank --loop` (the `rank` service) fills in `ranked_num` and `ranked_rate` for each
golden day G, every `guard.month_days` day: Metric creates a batch on each one, with or
without a new list. The index is ready before the batch appears, so G's counts exist the
same day.

- **When.** On G-1 from `rank.pull_start` (15:00 UTC) the job pulls crawlerdb text
  (`text-index-crawlerdb-text`) unless the dataset's pull record says it holds all of the
  live list (`prior_run` is the live run and `complete`). From
  `rank.build_start` (17:30) it builds the index from the recrawl text of the live list,
  unless the newest build already holds that list and started in this window. No build
  starts after `rank.build_latest` (23:00). G pins a build that started before G and
  ranks only once Metric has measured the batch, so a 64M build (about 4.3 h) may end
  after midnight. The window holds a second build: one after a build that failed or
  was killed with its container, and one after a swap that landed during the first
  build. A second build from 23:00 ends around 03:20. Before G it reads no metricdb.
  On G every tick (`rank.poll_s`, 5 min) reads G's coverage rows, and nothing else,
  until each golden tag has its row in every team's table: Metric commits a tag's flags
  and its rows together, so the batch is measured, and the job ranks it at once (Dec 15:
  Metric 07:51, so about 08:05 with the re-ranking instead of 16:24). The end of G's
  guard window (`guard.month_window`, `measure_from`) is Metric's deadline. Before it a
  batch that is not complete, not created on G or not consistent waits, and a scheduled
  tick refuses nothing: any other refusal below waits too and warns once through
  `[notify]`, so a tick by hand can still build a missed index. From the deadline every
  check below is final, a batch of fewer tags (Dec 8 had head only) is ranked, and a
  scheduled tick that still waits for Metric warns once. A tick by hand
  (`--golden-day`) waits for Metric before the deadline too, so it cannot refuse G
  before G's batch exists. The deadline assumes Metric's course runner, whose batch
  ends on G's Taipei day; a schedule that measures after 16:00 UTC (the default
  crontab's head set at 18:00) needs `guard.month_window` to end after it, or G is
  ranked with the tags measured by 16:00. The job works on G until the next G's
  `rank.pull_start`, or until G's record is final.
- **The pre-pull.** Once G's record is final, a scheduled tick works on the next G's
  record (`rank.prepull`). Until that G-1's `rank.pull_start` it only pulls: on a day
  that is not a `guard.month_days` day, when the dataset does not hold all of the live
  list and the live run has been active `rank.prepull_after_h` (6 h), so the recrawl has
  given text to part of a new list first. A pre-pull ends by the next G-1's
  `rank.pull_start`, reads no metricdb and records its outcome in the next G's `pull`.
  While `delta.mode` is not "off", none runs on the lane's day from `delta.scan_start`
  to `delta.publish_by`, and one that starts before ends at `delta.scan_start`: the
  lane's scan, a dry run's too, reads crawlerdb alone. A list swapped in on G-2, as in
  December, still pre-pulls on G-1 morning.
  These ticks read only the live run and the dataset's pull record, and an error in
  them is logged and never counts an attempt, so days of pre-pull ticks cannot fail
  the next G. A pre-pull that raises is recorded as `prepull_failed`: the next one of
  the same list waits `rank.prepull_after_h`, and G-1's pull runs all the same.
  G-1 then asks only for what changed since: the docs a later swap added, such as the
  delta lane's derived run swapped in on G-1, and the docs crawlerdb had nothing for.
- **The pull.** At a swap the docs new on the list have no rows; the pull keeps the rows
  of docs still wanted and asks only for the rest. On 12-01 a pull from scratch wanted
  31.9M docs and asked 72 % of them in its 150 minutes (11,545 lookups, 0.74 s each with
  the hourly windows), so a full list cannot be pulled on G-1 alone; the pre-pull does
  it days before. A pull stops at `rank.build_start`, its last lookup included, keeps
  what it found and is due again at the next tick until it is `complete`. The text only
  adds words to docs without text, so a build on an older dataset is still right, and
  the pull never stops it:
  - a held work or build lock, a lost connection or the read windows defer to the next
    tick, without an attempt, until `rank.build_start`;
  - any other error on G-1 is recorded in the record's `pull` as `failed`, without an
    attempt, and is not tried again for the same list of G;
  - a build on a dataset of another list, with no pull of the live list, records `pull`
    as `skipped` with the reason; a pull of the live list that stopped early keeps its
    `done` record with `complete` false.
  A swap before `rank.build_start` changes the live run, so the job pulls again. A G
  that reads the list of the previous G, which the dataset already holds, does not
  pull. Refresh swaps by G-1 15:00 (`refresh.swap_margin_min`), so the pull and the
  build see G's final list. The delta lane (`docs/DESIGN.md` §12) swaps on
  G-1 before `rank.pull_start`, so the pull and the build use its list, with the pages
  first fetched after the snapshot.
  `--golden-day` never pulls.
- **Which index.** From G's midnight the job pins G's index: the newest build of the
  live list that started before G. The pin is a file, `work/text_index/pins/<index>.json`,
  written under the build lock after checking that the index exists. Every build keeps
  pinned indices whatever `text_index.keep_prev` says, so the next G's build, or one by
  hand, leaves G's index on the node; Host2 keeps `keep_prev = false`. At the next G's
  build G's index is the one the alias serves, so the build peak stays as it is; the
  pin only keeps the index past the swap, one index (0.07–0.13 TB) until G is written.
  The build's free-space check still stops a build that would cross the flood stage.
  The pin goes when G is `done` or `refused`; a `failed` G keeps it for a rerun by
  hand. Every search of G
  goes to the pinned physical index, never the alias, so a build that moves the alias
  mid-run changes nothing. A day without a new list, such as one whose refresh cycle
  ended `skipped_late`, gets a new build of the same list, which holds the text the
  recrawl fetched since the last one.
- **Shadow.** Before it ranks, the job counts G's batch itself and keeps the
  counts in the record: indexed as Metric reads it (a lookup URL in
  `selected_urls_current`), ranked on G's index. Shards are unknown then, so only the
  total. It writes nothing to metricdb.
- **The learned re-ranking** (`isel.ltr`, `[ltr]`; off in the base config, on in
  `config/text_index/host2.toml`). With `ltr.mode = "on"`, a step before the shadow ranks
  the whole batch twice: by the `text_index` formula, as above, and by the first bundle
  that works. Both top 10s go into one file, `work/rank/<G>.tops.parquet`, with the
  scorer that is official: that bundle, or the formula if none worked. The shadow counts
  and the write read that file, and the record's `ltr` holds the other scorer's counts,
  so every G measures both.
  - *Candidates*: the union of two searches of 200 hits that share the formula's fields
    and ask for 75 % of the words of a keyword of three or more. One scales BM25 by the
    list rank over the best 4,500, the other, with a larger weight, over the best 80,000.
    At 8 shards that is 10,000 per shard, OpenSearch's limit; fewer shards answer 400.
  - *Features*: BM25 per field, words in title and URL, list rank, URL shape, language;
    the hosts and paths Google showed for golden keywords up to batch 21; the page's
    inlinks in `work/full/export`, read under the shared work lock.
  - *A bundle* is a directory of `work/ltr`: the models, the history and `meta.json`,
    which holds the candidate and feature settings and each file's sha256. Its name ends
    in the hash of `meta.json`, so the config pins every byte. Put the bundle without
    the link features second: it needs no export.
  - *Failures*: a missing or changed file, an HTTP error, or a feature whose mean moved
    more than `ltr.max_drift` training standard deviations passes the whole batch to the
    next bundle, and at last to the formula. The reasons are in `ltr.failed`, no
    attempt is used, and an alert names the bundles that failed and the scorer that
    ranked G. The candidates follow the recipe of the first bundle of `ltr.bundles` that
    can be read, so a damaged bundle stops only itself. The inlinks are optional: with no finished export, a later one, or
    one that cannot be read, only the bundles with link features fail. A node that does
    not answer, a 429 or 503, or a refresh step that holds the work lock defers G
    instead, until `ltr.give_up_h` after G's `measure_from`; after it the candidates go
    without inlinks. The formula's ranking is saved first, as a
    draft, so a deferred G does not search it again. The draft also counts the processes
    that died in a bundle (an OOM kill, a recreated container); after
    `rank.max_attempts` of them the bundle is passed over. A node that never answers
    again leaves G pending, as it does without the re-ranking.
  - *Time*: the step takes minutes, so the job reads metricdb, the list and the index
    again after it, and only then saves the snapshot. Do not swap or roll back the list
    before G's record is `done`: the job would refuse G.
  - *Once the file names its official scorer*, G keeps it: a changed config, a deleted
    bundle or a crash after the commit gives the same numbers without a search. A G whose
    write began without the file keeps the formula. To rank a G again, delete its
    `.tops.parquet` and `.snapshot.json` before its record is final. A damaged file uses
    an attempt. Saved tops fit G only if every scorer in them ranked every keyword of
    G's rows: a keyword whose rows were gone while a bundle ranked is ranked again.
  - *Fixed with the bundles*: a bundle's candidates read `text_index.prior_scaling_factor`
    and `text_index.shards` from the config, and its list rank feature the index's
    `sel_prior` (`prior_scale`). Change none of them while `ltr.mode` is "on".
  - *Switching it on* (`config/text_index/host2.toml`, from Dec 15 on):
    1. Copy each bundle directory of `ltr.bundles` into `work/ltr`, readable by the
       service's user (1014:1015 on Host2). A bundle that is missing or unreadable when
       G is ranked shows in the record's `ltr.failed` and in an alert. The Dec 15 bundles learned
       from Dec 1 and Dec 8: never rank those two days again with them.
    2. Build the image and recreate only the rank service, before G-1's `rank.pull_start`
       (15:00). The config is baked into the image and read at start. Restarting it from
       then until the build ends stops the pull or the build; refresh need not restart,
       and from G-2 02:15 a restart of refresh would stop the cycle that makes G's list.
    3. After the write, the record's `ltr` names the bundle that ranked G (`official`),
       the bundles that failed and why (`failed`), and the formula's counts
       (`compared`). `rank --dry-run` re-ranks only a G with no snapshot yet; it reads
       metricdb under the hourly window only.
    4. To switch it off for G, set `mode = "off"` and `ltr.auto.enabled = false`, and
       recreate rank again. That is enough before Metric measures G. Once
       `<G>.tops.parquet` names its official
       scorer, the job keeps it whatever the config says: also delete that file, but
       only while `<G>.snapshot.json` does not exist. A snapshot means the write began,
       and it must keep its ranking.
- **A new bundle before each G** (`isel.ltrtrain`, `[ltr.auto]`; on in
  `config/text_index/host2.toml`). While
  the re-ranking runs, the job saves G's candidates once, in `work/ltr/rows/<G>.parquet`:
  every keyword's pages on G's pinned index with their BM25, list rank and inlinks, the
  formula's top 10, and when the batch was created, the index built and its list cut.
  All bundles of G score these rows, and a process that died after the collection reads
  them again. Rows that cannot be saved still rank G: the record's `ltr.rows_unsaved`
  names the error, and no later bundle learns from G. On G-1 from `ltr.auto.train_start`
  until `rank.pull_start`, a tick trains G's bundle on the rows of the done Gs before it,
  and writes the decision to `work/ltr/auto/<G>.json`. G then tries, in order:

  1. the bundle adopted for G (the record's `ltr.auto` says which one and why);
  2. the champion: the bundle the newest decision before G adopted (the record's
     `ltr.champion`);
  3. `ltr.bundles`, the F bundles: a fallback only, never compared in the gate;
  4. the formula.
  - *No answer of a batch in its own training rows.* Each refresh trains the list on
    every golden batch created before its snapshot, so a batch's golden URLs rise in the
    list rank of every later list. A batch's rows are used only if the decision can show:

    | Leak | Rule |
    |---|---|
    | list rank (`lp`, `fb`) | collected on the index the job measured the batch on, whose list was cut before the batch was created |
    | title and body | that index's build started before the batch was created |
    | inlinks | from an export that started before the batch was created; else none |
    | golden history | only batches created before the batch (`ltr.history_before`) |
    | tuning | settings fixed in `ltr.auto`; the test batch only gates |

    Rows the job saved while it ranked G meet all of them; the training checks them
    again and leaves out a batch that fails, with the reason. A batch two golden days
    measured counts once. The bundle for G holds the history of the batches created
    before G, and it is refused for a G whose batch it learned from or that began before
    it was trained. So is a champion.
  - *Each batch must be the one its record measured.* The formula's top 10 saved with
    its rows must give exactly the ranked counts in its record: `tags` if the formula
    was official, else `ltr.compared.tags`. That catches rows of another index or a
    backfill that searched differently. The training takes the `ltr.auto.max_batches`
    newest batches that pass (`older` lists the rest) and never reads the older rows.
    The newest of them, the gate's test batch, is left out if a feature mean sits more
    than `ltr.max_drift` standard deviations off the other batches' candidates: the
    test its rows would face as the input of a bundle trained on them. A reference of
    every candidate, like a bundle's, takes in the slow drift of the history features
    from batch to batch. Of two batches, a newest one off the other leaves one, and
    nothing is adopted.
  - *The gate.* Each of the `ltr.auto.folds` newest batches is ranked by a model trained
    on the batches before it, with the rank job's own counting. A bundle is adopted only
    if the newest fold beats the formula with a keyword-bootstrap 95 % interval above 0,
    the folds' mean gain is not negative, and a model of labels shuffled within each
    keyword does not beat the formula by the same test. If there is a champion, the
    newest fold's model must also not lose to it on the newest batch by more than
    `ltr.auto.max_loss` at the interval's lower end (the decision's `champion`). At the
    half width of 950 keywords, 0.29 points, a model as good as the champion passes 9
    times in 10, one 0.5 points worse 1 time in 40. Without a champion that test is
    skipped, as it is, with the reason in `champion.skipped`, for one whose notes do not
    name the batches it learned from, that learned from the newest batch, or that cannot
    rank it. `ltr.bundles` take no part. Then the bundle is trained on every usable
    batch, and its drift reference is every candidate of them, like the ones it ranks.
    Fewer than two usable batches adopt nothing.
  - *Failures* adopt nothing: G uses the champion, `ltr.bundles` and the formula as
    before, and an alert says why. A training that leaves out a batch alerts with the
    batch's golden day even when it adopts a bundle. An error is written as the decision, so no tick retries it: `why`
    names its class, `error` its message. Delete the decision, or run `ltr-train`, to
    train again. A training uses no attempt of G. A training whose process dies leaves
    `work/ltr/auto/<G>.unfinished.json`; after `rank.max_attempts` of them the job writes
    a decision that adopts nothing instead of training again at every tick. Delete both
    files to train again. A decision or champion the job refuses for G alerts too. A
    batch whose files cannot be read is left out with the reason, and a decision that
    cannot be read leaves G to the next bundle. To retire an adopted bundle, delete
    `work/ltr/<bundle>`: it fails when it ranks, with an alert, and the next one ranks
    G. To stop the training alone, set `ltr.auto.enabled = false`: G is ranked by
    `ltr.bundles` again and no champion is used.
  - *Inlinks.* The training uses none. Each refresh cycle deletes the export, so a
    backfill rarely finds one from before its batch, and the list rank already holds
    the selection model's inlink features. The rows keep them for the F bundle with
    link features.
  - *First batches.* Only a G whose pinned index still exists can be backfilled
    (`isel ltr-backfill --golden-day G`). Dec 1's was deleted, and every later index was
    built after Dec 1 was created, so Dec 1 cannot be used. Host2 keeps no previous
    index (`keep_prev = false`), so Dec 15's build deletes Dec 8's
    (`isel-text-20261207t173855567372z`) unless a pin file without `golden_day` holds
    it: delete that pin once Dec 8 is backfilled. Dec 15 is ranked by code that saves no
    rows. Backfill both before Dec 31 03:00 UTC, Jan 1's `train_from`: the first
    training, for Jan 1, then tests a model of Dec 8 on Dec 15; with no champion it is
    adopted if it beats the formula. A training that finds fewer than two batches writes
    a decision that adopts nothing, so F ranks Jan 1. Dec 15 must still be backfilled
    before the Dec 31 17:30 build deletes its index, or Jan 16 trains on Dec 8 and Jan 1
    only. Do not change `ltr.auto` after reading a decision: that tunes it on the test
    batch.
  - *Switching it on.* The base config has `ltr.mode = "off"`, so tests and other hosts
    run without it. `config/text_index/host2.toml`, which only the text-index and rank
    services pass, sets `[ltr] mode = "on"`, `bundles` to F and `[ltr.auto] enabled =
    true`; the settings hold for every golden day. Backfill the first batches before
    G-1's `ltr.auto.train_start`.
- **Snapshot.** Metric records no measurement id: a strategy rerun deletes a keyword's
  `metric_url` rows and inserts new ones (new ids, flags false, `shard_id` NULL), and a
  re-measure rewrites the flags in place. So before it ranks, the job needs:
  - a coverage row of G in every table of the batch's tags;
  - no golden row with a NULL `shard_id`: every row was measured after it was inserted
    (until then it waits);
  - every row's counts exactly equal to the coverage rows' `total` and `indexed_num`;
  - every row's `is_indexed` equal to the live list's answer for its lookup URLs, so
    Metric measured this list. Metric and isel pin the same w3lib (#52), so they
    spell each golden URL alike;
  - the live run equal to the pinned index's `prior_run`.

  It then saves `work/rank/<G>.snapshot.json` (the batch rows, the coverage rows, the
  live run, the index and their sha256) and ranks the snapshot's rows. Every later tick
  compares what it reads with the snapshot and refuses G on any difference.
- **What it writes.** Only `metric_url.is_ranked` of the batch and the ranked fields of
  G's coverage rows, in one transaction, as the metricdb role `isel_rank`. The
  transaction first locks the batch rows (`FOR UPDATE OF u`) and the coverage rows and
  compares them with the snapshot; on any difference it writes nothing, uses an attempt,
  and the next tick refuses. A strategy rerun waits on the lock, and `lock_timeout`
  (`rank.session`) keeps the job from holding Metric up. A row is ranked if its URL, or
  its srsltid-free form, is in the top 10 and Metric counted it indexed. Per tag and
  team it counts distinct canonical URLs, as Metric does. Disc/Crawl/Index are never
  measured again: the crawler injects golden URLs after G.
- **The role.** As a superuser in metricdb (`tests/test_integration_pg.py` runs these
  grants):

  ```sql
  CREATE ROLE isel_rank LOGIN PASSWORD '...';
  GRANT USAGE ON SCHEMA public TO isel_rank;
  GRANT SELECT (id, query_id, url, is_indexed, shard_id), UPDATE (is_ranked)
      ON metric_url TO isel_rank;
  GRANT SELECT (id, batch_id, keyword, tags) ON metric_queries TO isel_rank;
  -- each of metric_{random,head}set_{total,a,b}:
  GRANT SELECT (stat_date, total, indexed_num), UPDATE (ranked_num, ranked_rate)
      ON metric_headset_total TO isel_rank;
  ```

  A column UPDATE grant is what `FOR UPDATE` needs; the role cannot change any other
  field.
- **Which rows.** A coverage table has no batch id. G's row is the one dated from G to
  the day before the next golden day: Metric measures only the newest batch, so a row in
  that span is G's. The batch is the newest one created before G+1, and it must be
  created on G. Only the tags it has rows of count (Dec 8 is head only). Each batch is
  measured once, after its last phase: the December runner's head phase reinserts the
  rows of keywords it shares with random, so random's row must be measured after it
  too, or it waits. Metric's `measure_golden.py` (its course crontab) does this, both
  tags together, before G's `measure_from`.
- **Refusals.** The job writes nothing, and records why, if the batch is missing, older
  than G or has no golden rows; if the live run was activated after G's freeze start;
  if no index of the live list was built before G; if a table holds several rows in the
  span; if a count or a row's `is_indexed` differs as above; or if the rows changed
  since the snapshot. Before G's `measure_from` a scheduled tick refuses nothing. A
  check that Metric may still change waits: a batch older than G, a count or an
  `is_indexed` that differs. Any other reason waits and warns once, so a tick by hand
  can still build a missed index or rank over a later activation; at `measure_from` it
  refuses. A tick by hand refuses at once. `ranked_rate` divides by the row's `total`.
  Until Metric writes a row the job waits.
- **Outages.** A lost database connection, an OpenSearch node that does not answer, a
  manual `text-index-build` holding the build lock, or a 404 from the pinned index
  defers to the next tick. While the pinned index is missing the job waits; it never
  falls back to another build. Any other error, an HTTP error reply included, counts an
  attempt; after `rank.max_attempts` the record is `failed`.
- **Config.** `isel rank` stops at once unless `text_index.prior_file = "live"`, as
  `config/text_index/host2.toml` sets it. The job owns the alias: on each G-1 it
  replaces whatever index the alias holds, a manual experiment's included; build an
  experiment under another `text_index.alias`. The golden days are
  `guard.month_days`; DESIGN §11 says how to change them.
- **State.** `work/rank/<G>.json` holds `pending`, `done`, `refused` or `failed`, the
  shadow counts, the written counts, the snapshot's sha256 and G-1's `pull` (`run`,
  `status`, the reason or the counts); `<G>.snapshot.json` the
  snapshot; `<G>.ranked.parquet` each row's flags; `<G>.tops.parquet`, with the
  re-ranking, both top 10s. Every step can run again after a
  crash and gives the same values. A G that stays `pending` keeps its pin; delete the
  pin file by hand to let a build drop the index.
- `--dry-run` prints what a tick would do, every refusal reason, the coverage rows still
  missing, the rows not yet measured and those whose `is_indexed` disagrees with the
  list, plus both counts on G's index (its pin, or the one it would pin); it builds,
  pins, pulls and writes nothing; `crawlerdb_text` says whose list the dataset holds and
  whether a tick would pull. `--golden-day G` runs G at any time and over a later
  activation, and builds if G has no index of the live list (a missed build, by hand).

## Decision rule (written before the NanoMIRACL runs, 2026-10-23 05:40 UTC)

OpenSearch is chosen if Q, S and M all hold; otherwise Quickwit v0.9.3.

- **Q, quality.** The one primary comparison is OpenSearch with `config/text_index/icu.json`
  (OS-ICU) against Quickwit with the `chinese_compatible` tokenizer (QW-CC), on
  NanoMIRACL nDCG@10. The languages are weighted by the scripts of batch 20's golden
  keywords: en 0.745, zh 0.092, ja 0.055, de 0.029, fr 0.029, es 0.029, hi 0.020,
  bn 0.002 (Tamil, Arabic, Cyrillic and Thai keywords, 1.3 %, have no NanoMIRACL
  split). Q holds if the 95 % interval of weighted nDCG@10(OS-ICU) − nDCG@10(QW-CC)
  has a lower bound ≥ −0.02. The interval comes from a paired bootstrap that resamples
  queries within each language, 10,000 draws.
- **S, size.** OpenSearch's projected size for 128M documents fits Host2's budget B,
  computed on the decision day: free space on `/data` before the hourly prune, minus
  0.4 TB of text Parquet, minus the recrawl's HTML staging, minus 10 % headroom.
  Indexing the body without positions ranks the same, so it may be used to pass S.
- **M, memory.** Host2 can give OpenSearch a 16–31 GB heap.

Other variants (per-language analyzers, `cjk_bigram`, folding settings) are
exploratory. One is adopted only if it gains on its target languages and loses on none.

## Results

### Quality: NanoMIRACL

- **Data.** `hakari-bench/NanoMIRACL` at revision `ea97b8c`: per language 200 MIRACL dev
  questions and 10,000 Wikipedia passages (all judged positives, hard negatives, random
  filler). The passage text starts with its article title, so it is indexed as `body`.
  The data is not committed; its card defers to MIRACL's license (Apache-2.0).
- **Gate.** `rankeval.ndcg_at_k` on the split's own BM25 run reproduces the published
  nDCG@10 of all 8 languages to 6 decimals, so the metric code matches theirs.
- **Runs.** One index per variant and language, built by `textindex.build` and searched
  by `textindex.search` (OpenSearch 3.9.0), or by Quickwit 0.9.3 with `sort_by: _score`
  and the question split into quoted terms joined by OR. The runs predate the `doc_id`
  tie-break and the build fixes in [Found on the way](#found-on-the-way); `icu` rerun
  with the final code scores the same on 1,598 of 1,600 questions.

nDCG@10:

| Variant | en | zh | ja | de | fr | es | hi | bn | weighted | macro | weighted R@10 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| OS `standard` (Lucene default) | 0.640 | 0.519 | 0.711 | 0.483 | 0.432 | 0.640 | 0.530 | 0.544 | 0.620 | 0.562 | 0.870 |
| **OS `icu` (chosen)** | 0.640 | 0.487 | 0.686 | 0.481 | 0.452 | 0.654 | 0.554 | 0.560 | **0.617** | 0.564 | 0.869 |
| OS `icu`, no folding of Indic | 0.640 | 0.487 | 0.686 | 0.481 | 0.452 | 0.654 | 0.533 | 0.544 | 0.617 | 0.560 | 0.868 |
| OS `icu` + `cjk_bigram` | 0.640 | 0.471 | 0.648 | 0.481 | 0.452 | 0.654 | 0.554 | 0.560 | 0.614 | 0.558 | 0.864 |
| OS per-language analyzer | 0.681 | 0.470 | 0.648 | 0.534 | 0.486 | 0.697 | 0.591 | 0.613 | 0.649 | 0.590 | 0.914 |
| **QW `chinese_compatible`** | 0.645 | 0.519 | 0.426 | 0.471 | 0.443 | 0.639 | 0.517 | 0.534 | **0.607** | 0.524 | 0.853 |
| QW `default` | 0.645 | 0.000 | 0.017 | 0.471 | 0.443 | 0.639 | 0.528 | 0.534 | 0.537 | 0.410 | 0.750 |
| Published BM25 (bm25s, tokenizer per language) | 0.677 | 0.402 | 0.660 | 0.517 | 0.466 | 0.686 | 0.304 | 0.503 | | | |

- **Primary comparison: Q holds.** Weighted nDCG@10 of OS-ICU minus QW-CC is +0.010,
  95 % interval [+0.001, +0.017]. Per language: ja +0.260 [0.202, 0.319], hi +0.037,
  bn +0.026, es +0.016 favor OpenSearch; zh −0.032 [−0.064, −0.001] favors Quickwit;
  en, de and fr are within noise.
- **Japanese decides it.** Quickwit's `chinese_compatible` splits Han characters one by
  one but keeps a run of kana as one token up to the next Han character, so
  `オリンピックの` is a single term that a query for `オリンピック` never matches. Its
  `default` tokenizer keeps whole CJK runs and finds nothing in zh and ja.
- **Per-language analyzers would add +0.031** [+0.012, +0.051], from stemming in en, de,
  fr, es, hi and bn; they lose on ja (−0.038). English alone has weight 0.745, so an
  English-stemmed subfield next to the ICU fields is the next thing to try.
- **Not adopted.** `cjk_bigram` loses on ja and zh. Keeping Indic marks unfolded loses on
  hi (−0.021) and bn (−0.016). Folding drops the virama (`प्रधान` is indexed as
  `परधान`); on this data that helps more than it hurts. `standard` ties overall
  (−0.003, interval spans 0) but loses on fr, es, hi and bn.
- **Weights.** The weights came from a script count that put 34 Telugu, Malayalam,
  Kannada, Gujarati and Greek keywords under Latin, so de, fr and es got 165 keywords
  instead of 131. With the corrected count the primary difference is still +0.010,
  95 % interval [+0.001, +0.017], so Q holds either way.
- **Zero hits and latency.** No OpenSearch variant left a question without hits. All
  engines answer in 1–3 ms at the median on 10,000 passages, which says nothing about
  128M documents.

### Size and speed: 50k crawled pages

TB is 10^12 bytes; `df -h` on Host2 prints TiB.

- **Corpus.** 36 crawl_result files from Host2, two or three per crawler and 70 min to
  6 h old, streamed read-only on 2026-10-23 between 05:30 and 06:04 UTC. All 36 matched
  the server's sha256. Of 48,536 records, 4,108 were not `ok`; the rest gave 44,428
  rows and 44,028 docs, as 400 URLs were fetched twice.
- **Text per doc.** Mean 4,114 bytes, median 2,061, p90 8,460, p99 36,990. 97.5 % of the
  pages have a title and 70 % a description; 0.07 % reach the 200,000-character cap.
  Languages: en 41 %, ja 9.6 %, zh 8.2 %, de 6.3 %, fr 6.3 %, undetected 4.3 %, pt 3.1 %,
  es 2.4 %. The text Parquet takes 1,729 bytes per row.
- **Index size.** One segment per index, measured from the live segments' files. Every
  variant but the last dropped the recovery source.

| Variant | Docs | Bytes/doc | Per text byte | 128M docs |
|---|---|---|---|---|
| **body `freqs`, with `url.text`: the settings now** | 44,028 | 1,003 | 0.244 | **0.13 TB** |
| `icu` with `url.text`, body with positions | 44,028 | 1,840 | 0.447 | 0.24 TB |
| `icu` before `url.text`, the settings of the decision | 44,028 | 1,791 | 0.435 | 0.23 TB |
| `icu`, every 4th file | 10,270 | 1,841 | 0.479 | |
| `icu`, every 2nd file | 21,978 | 1,860 | 0.453 | |
| body without positions (`index_options: freqs`) | 44,028 | 953 | 0.232 | 0.12 TB |
| `zstd` instead of `best_compression` | 44,028 | 1,796 | 0.437 | 0.23 TB |
| body kept in `_source` | 44,028 | 3,232 | 0.786 | 0.41 TB |
| no wait for the leases | 44,028 | 3,263 | 0.793 | 0.42 TB |

- **Projection.** 128M × T × r, with T = max(4,114 sample, 2,867 WET) = 4,114 bytes, gives
  0.23 TB for `icu`, the same as bytes per doc × 128M. Bytes per text byte fall as the
  sample grows (0.479, 0.453, 0.435), so this is an upper estimate.
- **Positions** are 47 % of the index. Without them, all 1,948 batch-20 keywords return
  the same top-10 ids and scores (`c50k_freqs_rank.py`); only phrase queries need them.
  The body has been indexed without them since the 10-23 review, after the same check
  with the tuned query on the 54k golden index (`freqs_check.py`): same top-10 ids and
  scores for all 1,948 keywords, at 1,072 bytes per doc against 2,165. NanoMIRACL scores
  the same on all 1,600 questions (`nm_freqs_check.py`). The first such build after a
  restart of the local Docker VM kept every id but moved the scores of 955 keywords
  slightly and was 0.13 % larger; three later builds matched exactly
  (`freqs_scores.py`), and the cause was not found.
- **`url.text`** adds 55 bytes per doc (+3.1 %), measured again with and without it on
  the same 44,028 docs (1,785 → 1,840).
- **Other settings.** `zstd` gains nothing over `best_compression`. Keeping the body in
  `_source` adds 80 %, and skipping the lease wait adds 82 %. `doc_id` adds 8 bytes per
  doc.
- **Speed.** The Mac loads 3,000–6,000 docs/s (Docker, 3 GB heap, two bulk requests in
  flight). A 44k build takes 32–64 s, mostly the lease wait. At 4,800 docs/s one node
  would need about 7.4 h for 128M docs. Host2 was not measured.

### S and the shared disk

- **B = 0.82 TB** = 0.9 × (1.32 − 0.40 − 0.014):
  - Free space before the hourly prune: the lowest `fs_avail` before a prune in
    `/data/ipc/logs/prune_crawl_result.log` from 2026-10-22 07:00 to 2026-10-23
    06:00 UTC, 1.2 TiB (1.32 TB).
  - Text Parquet: 0.4 TB, as in `RECRAWL.md`. This sample's Parquet would take 0.22 TB.
  - HTML staging: at most ~288k pages at once, about 0.014 TB.
- **S holds**: `icu` needs 0.23 TB, and 0.24 TB with `url.text`; the body without
  positions now needs 0.13 TB.
- **A rebuild needs more than one index**, which the rule did not cover. A build holds
  the serving index, the new index as loaded, and the merged copy that the force merge
  writes. The loaded index may still carry the recovery source: 0.19 TB at 128M as an
  upper bound, as at 44k docs. Over a load of hours the leases advance and natural
  merges drop most of it, which gives the lower bound.
- **Until the 10-23 review, the merge held a whole extra copy.** Each merged shard kept
  its old segments until the one refresh at the end, so the peak was three indices, and
  the table here first missed the merged copy. Now every poll of the merge refreshes,
  and Host2 merges one shard at a time, so the merge adds one shard (1/8 of the index).

| TB at 128M docs, no `keep_prev` | One index | First build | Rebuild before the review | Rebuild now |
|---|---|---|---|---|
| **body `freqs`, with `url.text`: the settings now** | 0.13 | 0.14–0.33 | 0.38–0.57 | **0.27–0.46** |
| `icu` with `url.text`, body with positions | 0.24 | 0.27–0.45 | 0.71–0.90 | 0.50–0.69 |

`keep_prev` adds one more index to every column but the first.

- **Host2 on 10-23 at 15:00 UTC** (read-only):
  - `/data` holds 7.62 TB, is 77 % used and has 1.73 TB free; ext4 also keeps 0.38 TB
    for root.
  - 5.42 TB of it is the crawler's last 8 hours in `/data/ipc/crawl_result`: 2.48 TB of
    crawl results and 2.94 TB of router output for the ingestor. The hourly prune
    deletes about 0.66 TB.
  - Free space before the prune since the crawler restarted on 10-20: 1.1–1.3 TiB from
    10-20 to 10-22, 1.3–1.6 TiB on 10-23. After the flood stage, the text and the
    staging, that leaves 0.41 TB for the index on the worst day and 0.63 TB at 10-23's
    low.
  - 380 GB of 811 GB memory available, swap 7.5 of 8 GB used, 144 cores,
    `vm.max_map_count` 1,048,576. Docker's root is on `/` with 367 GiB free, so the
    index needs a bind mount on `/data`.
- **The flood stage is the hard limit.** It applies to a single node and counts the
  crawler's files on `/data`. No build fits with `keep_prev`. The body without positions
  fits even on the worst day unless more than 0.14 TB of recovery source survives the
  load; `icu` with positions fits only at 10-23's level. The flood stage blocks writes
  but not a merge that is running, so the build checks the free space itself before it
  loads and before it merges, and stops instead of crossing it. The serving index stays
  readable either way.

### Golden batch 20 on the crawl sample

- **Presence.** The 44k pages hold 3 of the 15,328 golden pairs (0.02 %, all random).
  None of the 3 is in its keyword's top 10, so Recall@10 is 0. This is expected for
  pages not chosen from the list; the run checks the pipeline, zero hits and latency.
- **Zero hits.** 5.1 % of the 1,948 keywords get no hit (head 2.4 %, random 7.6 %):

| Script | Keywords | No hit |
|---|---|---|
| ASCII | 1,433 | 3.8 % |
| Han | 177 | 1.1 % |
| Latin with diacritics | 131 | 3.8 % |
| Kana | 106 | 7.5 % |
| Devanagari | 38 | 13 % |
| Tamil | 20 | 35 % |
| Telugu | 14 | 71 % |
| Malayalam | 10 | 40 % |
| Kannada | 6 | 50 % |
| Bengali, Gujarati, Arabic, Cyrillic, Greek, Thai | 13 | 1 of 13 |

- The misses gather in South Indian scripts, which the sample barely covers: of 44,428
  rows, 197 are Tamil, 51 Telugu, 54 Malayalam and 44 Kannada. Every missed keyword
  checked is analyzed into whole words, for example `帝国ホテル` → `帝国ホテル`,
  `tubarões` → `tubaroes`, and `సునీల్ గవాస్కర్` → two tokens.
- **Latency.** p50 1 ms and p95 2 ms on 44k docs, with the `doc_id` sort.

### Golden batch 20 with its own pages

The crawl sample holds almost no golden page, so it cannot rank one. Here the golden
pages themselves are fetched and indexed among the crawl pages.

- **Fetch.** A Mac fetched each of batch 20's 14,822 golden URLs once on 2026-10-23,
  08:01–10:01 UTC (`golden_fetch.py`). It sent at most one request per host every 5 s
  (0.2 qps, robots.txt included, as the recrawl rule), obeyed robots.txt, made no
  retries, and named the course in its User-Agent. A 2xx HTML page became one
  `TEXT_SCHEMA` row through `isel.extract`. Its `url` and `doc_id` come from the golden
  canonical URL, so a hit matches as in `text-index-eval`.

| Outcome | URLs |
|---|---|
| fetched | 10,345 |
| disallowed by robots.txt | 3,628: facebook 737, instagram 694, x 304, reddit 262, imdb 216, … |
| HTTP error | 547, of them 403: 322 |
| network or TLS error | 264 |
| not HTML | 38 |

- **Pages.** Median text 2,196 characters; 2,263 pages have fewer than 200. YouTube's
  1,150 pages are script shells with the title and description only (median 49).
- **Index.** The 10,345 pages plus the 44,028 crawl pages, 54,370 docs. A golden page
  competes with every other page, the golden pages of other keywords included.
- **Metric.** Recall given present: found pairs / pairs whose page is in the index. The
  fetched pages cover 10,702 of the 15,328 pairs (69.8 %; head 70.1 %, random 69.6 %).
  The official pairs recall is this recall × that coverage.

First runs (`golden_eval.py`), with the settings before tuning unless the row says
otherwise. The interval is a paired bootstrap over keywords against the first row,
10,000 draws:

| Variant | Docs | Recall given present | head | random | nDCG@10 | Δ |
|---|---|---|---|---|---|---|
| `icu`, `combined_fields` (before tuning) | 54,370 | **0.769** | 0.734 | 0.801 | 0.609 | |
| no crawl pages | 10,345 | 0.806 | 0.774 | 0.836 | 0.642 | +0.037 [+0.032, +0.043] |
| every 4th crawl file | 20,614 | 0.798 | 0.764 | 0.830 | 0.634 | +0.028 [+0.024, +0.033] |
| every 2nd crawl file | 32,320 | 0.785 | 0.750 | 0.817 | 0.623 | +0.016 [+0.013, +0.019] |
| `standard` analyzer | 54,370 | 0.755 | 0.720 | 0.788 | 0.600 | −0.014 [−0.018, −0.010] |
| `most_fields` | 54,370 | 0.780 | 0.750 | 0.808 | 0.624 | +0.011 [+0.004, +0.018] |
| `most_fields`, English subfields on all three fields | 54,370 | 0.785 | 0.758 | 0.811 | 0.628 | +0.016 [+0.009, +0.023] |

- **Size of the index.** Recall falls by 0.8 points over the first doubling of the docs
  and by about 2 points per doubling after it. The absolute numbers hold for 54k docs,
  not for 128M.
- **ICU** beats `standard` here as well.
- **English subfields** on the body make the index 1.88 times as large (3,977 bytes per
  doc against 2,115), out of reach of the disk budget.
- **Where `icu` misses.** By text length: 0.834 at 2,000 characters or more, 0.594
  under 200. Of the top-10 slots, 43.8 % hold a golden page of the keyword, 23.8 % a
  golden page of another keyword, and 32.4 % a crawl page. Typical misses: a long page
  that repeats one keyword word (`champions league` → a club page on ESPN, not
  uefa.com), a video page with no text, and Google results that are not the only right
  answer (`oregon school shooting` → the Wikipedia article of that name).

#### Tuning on batch 20

The rule was written at 10:26 UTC, before any split numbers (`tune_rule.md`):

- **Split.** A keyword is in `test` if `int(sha256(keyword), 16)` is odd, else in `dev`
  (988 and 960 query ids with a present pair; head and random ids of one keyword stay
  together).
- **Selection on dev only.** Query types and title weights; then index candidates, each
  with the best query: light stemming (`kstem`, `porter_stem`) in the analyzer,
  English-stemmed `title` and `description` subfields, and the URL's words. An index
  candidate may add at most 10 % bytes per doc.
- **One comparison on test.** The final settings minus those before tuning. They are
  adopted if the 95 % interval (paired bootstrap over keywords, 10,000 draws) is above
  0 and no keyword script group has its interval entirely below 0.
- **Deviation.** `best_fields` with title weights 1 and 3 were added after the dev
  numbers showed that the title weight matters. The test half was not read until the
  final choice.

Recall given present (`tune_report.py`; Δ on all keywords is descriptive):

| Index | Query | Size | dev | test | all | Δ all |
|---|---|---|---|---|---|---|
| `icu` | `combined_fields`, `title^2` (before tuning) | | 0.777 | 0.761 | 0.769 | |
| `icu` | `combined_fields`, `title^3` | | 0.783 | 0.767 | 0.775 | +0.006 |
| `icu` | `most_fields`, `title` | | 0.769 | 0.751 | 0.760 | −0.009 |
| `icu` | `most_fields`, `title^2` | | 0.787 | 0.773 | 0.780 | +0.011 |
| `icu` | `most_fields`, `title^3` | | 0.796 | 0.783 | 0.790 | +0.021 |
| `icu` | `most_fields`, `title^2`, `description^0.5` | | 0.794 | 0.782 | 0.788 | +0.019 |
| `icu` | `best_fields`, `title` | | 0.746 | 0.730 | 0.738 | −0.031 |
| `icu` | **`best_fields`, `title^2`** | | **0.803** | 0.800 | 0.802 | +0.032 |
| `icu` | `best_fields`, `title^3` | | 0.797 | 0.792 | 0.794 | +0.025 |
| `kstem` | `best_fields`, `title^2` | −1.7 % | 0.803 | 0.802 | 0.802 | +0.033 |
| `porter_stem` | `best_fields`, `title^2` | −2.9 % | 0.803 | 0.798 | 0.800 | +0.031 |
| English `title`, `description` subfields | `best_fields`, `title^2`, `title.en^2`, `description.en` | +5.7 % | 0.803 | 0.801 | 0.802 | +0.033 |
| **URL words** | **`best_fields`, `title^2`, `url.text`** | **+2.3 %** | **0.815** | **0.811** | **0.813** | **+0.044** |

- **Dev.** `best_fields` with `title^2` wins the query step (+0.026 [+0.017, +0.036]
  over the query before tuning). With it, stemming changes nothing (−0.001), so the
  analyzer stays as NanoMIRACL chose it. The URL words add +0.011 [+0.008, +0.014] on
  top, at 2.3 % more bytes per doc on these pages.
- **Test: adopted.** +0.050 [+0.040, +0.061]. Per script: ASCII +0.058, Han +0.042,
  Latin with diacritics +0.039, kana +0.018 [−0.009, +0.051], others +0.008
  [0, +0.021]; no interval lies below 0.
- **All keywords**, through `text-index-build` and `text-index-eval` with the new
  config: recall given present 0.769 → 0.813 (head 0.734 → 0.787, random 0.801 →
  0.836), pairs recall 0.537 → 0.568, nDCG@10 0.609 → 0.647. Zero hits stay at 1 of
  1,948 keywords, latency at p50 1 ms and p95 2 ms.
- **Why it works.** `best_fields` scores a doc by its best field, so a page whose title
  states the keyword beats a long page that repeats one of its words. News and sports
  URLs carry the slug (`dodgers-brewers`, `bills-vs-rams-highlights-week-5`), and
  navigational keywords match the host (`uefa.com`). Most CJK and Indic URLs are percent
  escaped and give no words, so Han, kana and the other scripts gain from the query
  type alone.
- **Pair changes.** 782 pairs entered the top 10 and 313 left it (`tune_breakdown.py`):

| Group | Pairs | Before | After |
|---|---|---|---|
| text ≥ 2,000 characters | 5,556 | 0.834 | 0.863 |
| text 200–2,000 | 2,826 | 0.785 | 0.824 |
| text < 200 | 2,320 | 0.594 | 0.680 |
| en.wikipedia.org | 883 | 0.818 | 0.881 |
| www.youtube.com | 1,178 | 0.701 | 0.739 |
| other hosts | 8,641 | 0.773 | 0.816 |

- **Limits.** One batch chose and confirmed the settings, on disjoint keywords. The index
  has 54k docs, not 128M. Sites that disallow robots are not measured. Google also
  ranks by links and clicks, which a text index does not have. The batch was taken on
  2026-10-16 and its pages were fetched seven days later.

### Golden batch 20 as the official metric counts it

The official coverage table counts distinct golden URLs per tag. A URL is indexed when
it is on our list (`selected_urls_current`), and `ranked_rate` is hard-coded to 0. This
run measures what the ranked rate would be, through the product build and search
(`golden_official.py`), with the settings now (body `freqs`).

- **Flags.** Batch 20's `is_crawled` and `is_indexed`, as the official run of 10-18 wrote
  them into `metric_url`, read once and read-only (`golden_flags.py`). They reproduce
  its numbers: head 7,329 URLs with 1,814 indexed (24.75 %), random 8,031 with 1,852
  (23.06 %). Every indexed URL is also crawled.
- **Index.** Only the on-list golden pages that the Mac fetched (3,137 docs), plus 0,
  10k, 22k or 44k crawl pages. A page that is not on the list would not be in the
  production index, so it is left out here, unlike the tuning runs.
- **Counting.** Per tag: N golden URLs, I of them on the list, F on the list with a page
  in the index, and H in the top 10 of at least one of the tag's keywords. Only on-list
  ids count, so H/N, the ranked rate, can never pass I/N, the indexed rate. Intervals
  resample keywords, 10,000 draws; a URL golden for c keywords weighs 1/c in each. The
  query was chosen on the dev half of the keywords, so the test half is the headline.

Test half, 44k crawl pages:

| Tag | N | Crawled | On the list (I/N) | With a page (F/I) | Top 10 of those (H/F) | **Ranked rate H/N** |
|---|---|---|---|---|---|---|
| head | 3,636 | 27.9 % | 965 (26.5 %) | 90.2 % | 79.4 % | **0.190** [0.173, 0.207] |
| random | 3,974 | 25.5 % | 924 (23.3 %) | 88.9 % | 85.0 % | **0.176** [0.160, 0.191] |

- **All keywords**, descriptive since the dev half chose the query: head 0.182 [0.171,
  0.193] = 0.248 × 0.897 × 0.819, random 0.175 [0.164, 0.186] = 0.231 × 0.895 × 0.849.
  `text-index-eval` on the same index gives the same distinct-URL recall (0.1819 and
  0.1752), so no off-list golden page reached a top 10. 2.0 % of the keywords get no
  hit, as the index holds fewer golden pages.
- **What limits it.** Three quarters of the golden URLs are not on the list: that ceiling
  belongs to the selection, not to the index. Of the on-list URLs, about 10 % had no
  page, mostly robots.txt for the Mac's user agent and 403s; the crawler fetched all of
  them once, so the recrawl may get some. Of the on-list pages in the index, 79–85 %
  reach the top 10.
- **The tuned query** raises the test-half ranked rate over `combined_fields` before
  tuning: head 0.175 → 0.190 (+0.009 to +0.022), random 0.167 → 0.176 (+0.004 to
  +0.013).
- **Size of the index.** On the test half, H/F falls from 0.853 with no crawl pages to
  0.794 with 44k for head, and from 0.890 to 0.850 for random (paired, −0.079 to −0.040
  and −0.057 to −0.026): about 1.5 points per doubling from 10k on. 128M is about 11
  more doublings, and its pages are chosen to look like golden pages. So these rates
  are upper bounds, and this run gives no number for 128M.
- **The first weeks.** Until the recrawl has fetched the list, fewer on-list pages have
  text, so F/I and the ranked rate start lower.

### Golden batches 20 and 21 on 52M docs

The first full build, on 2026-11-06, held 51,213,540 docs of recrawl text. Recall given
present (H/F) was 0.150 on batch 20, far under what the small indexes showed: 1.5 points per
doubling from 44k docs would have left about 0.65. The ranking was reworked under a rule
written before any variant ran (`rule.md`).

H/F uses one fixed denominator: the pairs present in the 51.2M index. The other rows are
each index's own. Intervals resample keyword texts, 10,000 draws.

| | Batch 20, before | Batch 20, after | Batch 21, before | Batch 21, after |
|---|---|---|---|---|
| Docs | 51,213,540 | 52,044,958 | 51,213,540 | 52,044,958 |
| Presence (pairs) | 18.3 % | 18.4 % | 6.8 % | 6.9 % |
| **H/F, fixed pairs** | **0.150** | **0.415** | **0.157** | **0.384** |
| H/F, head | 0.119 | 0.392 | 0.135 | 0.396 |
| H/F, random | 0.176 | 0.436 | 0.182 | 0.371 |
| Pairs recall | 2.73 % | 7.61 % | 1.07 % | 2.65 % |
| Distinct-URL recall | 2.82 % | 7.68 % | 1.07 % | 2.61 % |
| nDCG@10 | 0.031 | 0.094 | 0.012 | 0.036 |
| Latency p50, p95 | 23, 59 ms | 58, 116 ms | 22, 62 ms | 59, 125 ms |

- **Batch 21's data.** 9,041 of its 15,008 official pairs are
  `https://www.google.com/goto?url=<token>`, at Google ranks 4 and below; batches 8, 9, 18,
  19 and 20 have none. Those pairs can never be present, so H/F holds, but batch 21 labels
  only Google's top 3. Without them its pairs recall is 2.7 % before and 6.7 % after.
- **Not the text.** An index of only batch 20's present golden pages, with the same recrawl
  text and query, gives H/F 0.833 (0.864 on pages with text).
- **Competition.** The golden pages are there but rank low. Recall given present at depth
  10, 100, 200, 500, 1,000 and 1,500 is 0.150, 0.398, 0.459, 0.529, 0.591 and 0.617. BM25's
  top 10 has 5.97 hosts and a median list rank of 25.8M; a keyword's golden pages have 7.17
  hosts per 7.87 URLs and a median list rank of 0.45M. In 68.7 % of the keywords one host has
  over 2 of the top 10, and in 10.6 % of the golden lists.
- **Query shape and BM25 change little.** Of 18 shapes and a bundle on batches 18, 19 and 20
  dev, `url.text^2` (+0.005, SE 0.002) is the simplest within 1 SE of the best (+0.007).
  `most_fields` loses 0.040. Lower `b` loses 0.018 to 0.042, so BM25 stays at its defaults.
- **The list rank is the signal.** Of 33 candidates re-ranking the top 1,500 offline on batch
  20 and 21 dev (base 0.174), the best is 0.420. `BM25 + 4 × (8 − log10(rank + 1))` with at
  most 2 hits per host is 0.418, the smallest weight within 1 SE. The host cap alone gives
  0.179, and that prior without the cap 0.405. Batches up to 19 trained the selection model
  and feed its history features, so they do not judge it; 20 and 21 came after its
  features' snapshot.

**The online form matters.** The first rebuild put the prior in a `should` clause, so it
acted on every match. That missed the rule's check, online within 0.01 of offline:

| H/F | 20 dev | 20 test | 21 dev | 21 test |
|---|---|---|---|---|
| Before | 0.166 | 0.133 | 0.169 | 0.143 |
| Offline, top 1,500 | 0.429 | 0.400 | 0.389 | 0.381 |
| `rank_feature` in `should`, every match | 0.372 | 0.354 | 0.356 | 0.341 |
| **`rescore`, top 1,500** | **0.430** | **0.400** | **0.386** | **0.383** |

On dev, 39 to 44 % of that form's top 10 came from outside BM25's top 1,500, with a median
list rank near 400: popular pages with a weak text match. All 141 lost hits shared a top
10 with such a page, against 43 hits gained from outside. Short lists (2 of 1,042 queries)
and docs new since 51.2M (21 of 10,409) do not explain the gap. `rescore` needs no rebuild.

**Adoption rule, on the test half, against the query before this work:**

| | Batch 20 | Batch 21 |
|---|---|---|
| All pairs (98.3 % interval) | +0.267 [+0.233, +0.302] | +0.240 [+0.188, +0.292] |
| Golden in no earlier batch | 0.146 → 0.358, [+0.181, +0.244] | 0.157 → 0.343, [+0.138, +0.232] |
| ASCII | 0.112 → 0.410, [+0.265, +0.331] | 0.144 → 0.402, [+0.209, +0.308] |
| Han | 0.247 → 0.427, [+0.100, +0.257] | 0.278 → 0.500, [+0.053, +0.429] |
| Latin with diacritics | 0.178 → 0.446, [+0.172, +0.370] | 0.111 → 0.370, [+0.120, +0.400] |
| Kana | 0.139 → 0.228, [+0.016, +0.156] | 0.097 → 0.161, [0, +0.167] |
| Other scripts | 0.333 → 0.282, [−0.125, 0] | 0.091 → 0.182, [0, +0.300] |

The rule asks for a lower bound above 0 on batch 20, and for no interval entirely below 0.
It holds. The other scripts of batch 20 pass only because the upper bound is exactly 0, on
39 pairs.

**Where the other pairs stop** (batch 20 and 21 dev, 1,946 pairs, H/F 0.417):

| Pair | Share |
|---|---|
| In the top 10 | 41.7 % |
| In BM25's top 1,500, scored too low | 27.1 % |
| Outside BM25's top 1,500 | 29.6 % |
| Removed by the host cap | 1.6 % |

| List rank | Pairs | In the top 1,500 | H/F, BM25 only | H/F, now |
|---|---|---|---|---|
| under 0.1M | 681 | 60.9 % | 0.109 | 0.564 |
| 0.1–1M | 441 | 73.7 % | 0.186 | 0.558 |
| 1–5M | 324 | 72.2 % | 0.216 | 0.321 |
| 5–10M | 153 | 76.5 % | 0.235 | 0.229 |
| 10–20M | 139 | 71.2 % | 0.209 | 0.122 |
| 20M or more | 208 | 85.1 % | 0.231 | 0.125 |

- **Re-ranking stops at about 0.68.** That is the share inside the top 1,500: 0.691 on batch
  20 and 0.670 on batch 21. Without competition, H/F is 0.833.
- **The pages the model trusts most are the ones BM25 drops most.** 65.8 % of the pairs outside
  the top 1,500 have a list rank under 1M, so 19.5 % of all pairs are such pages. Most of them
  do not hold the keyword: 36 % hold only some of its tokens and 27 % none, as with another
  language (`turquia`, `wiki/Turkey`) or a broader page (`india vs west indies`, `wiki/India`).
  22.5 % hold it all in the title or URL (`arsenal`, `wiki/Arsenal_F.C.`), and 14 % in the
  body or description. 20 % have no text. These classes approximate the analyzer, and a whole
  CJK keyword must occur as written. A deeper window gains little: 3,000 and 6,000 candidates give 0.431
  and 0.427 on batch 20, and 0.406 and 0.402 on batch 21. The `should` form did not either:
  it gained 43 of them and lost 141 others.
- **The query shape was chosen for the wrong stage.** The shape family scored BM25's top 10, but
  with a `rescore` the first stage only has to reach the top 1,500: `url.text^2` adds 0.008 at 10
  and 0.074 at 1,500. Clauses for all tokens in the title or URL were never measured that way.
  They could reach at most 6.2 % of the pairs, and about 4.6 % if those convert like the
  same pages inside the top 1,500. New competitors would lower that.
- **Inside the top 1,500, better weights have little left.** 430 of the 527 pairs scored too
  low beat a top-10 doc on BM25, and lose to its list rank. The best weight per keyword, which no
  query can know, gives 0.472 against 0.418.
- **A learned re-ranker on the same signals did not win.** LightGBM `lambdarank` with 14
  features, 5 folds by keyword, gives 0.423 on batch 20 and 0.386 on batch 21, against 0.429 and
  0.389 (−0.006 [−0.022, +0.010] and −0.004 [−0.026, +0.020]). This was one exploratory
  configuration, without per-field BM25 or anchor text. List rank, model score and BM25
  position took 60 % of the gain; title and URL coverage took 6 %. With per-field BM25,
  the hosts of past golden keywords and wider candidates it did win in December: see
  "Decision", 2026-12-10.

- **Build.** 52,044,958 docs in 3.4 h: 2.6 h of load at 5,486 docs/s, the rest merge. 43.6 GB,
  837 bytes per doc, against about 824 for the 51.2M index. All docs have a rank. With both
  indices kept, `/data` stayed above 2,663 GiB free.
- **Limits.**
  - Batch 20 test was read by the 10-23 tuning and the descriptive tables, and both test
    halves were read twice here, offline and for the online check. Nothing was chosen from
    the second read. Batch 22 (created 11-16), if it holds no `goto` URLs, is the clean read.
  - The gain falls where the model is sure: 27 % of the present URLs were golden in an
    earlier batch. See the table above for who gains and who loses by list rank.
  - The weight fits this size. BM25 scores are small on a small index, so on 2,653 golden
    pages the same weight gives 0.650 against 0.833 without it. Tune again for another size.
  - The scores come from one selection run. A new run needs a rebuild, which takes its
    ranks through `prior_file = "live"`. A retrained model on batches 20 or 21 voids
    them as out-of-sample data.
  - A window of 375 per shard scored 0.431 and 0.406 on dev, against 0.430 and 0.386. It
    was read after the check failed and is not the frozen depth, so it was not adopted.
  - The recrawl's `fetched` count grew by about 95,000 per 2 hours during the rebuild,
    against 110,000 to 134,000 before. The planner sent the same number of jobs and Host2's
    CPU was over 70 % idle, so the cause is open.

### Second round on dev, 2026-11-08

The ranking above, R0, was the simplest of three candidates that dev could not tell apart. A
second rule (`rank-r2/rule.md`), written before any candidate was scored, asked whether a
scheme from the literature beats it. Only the dev halves of batches 20 and 21 were read
(1,021 keywords, 1,946 pairs, the same fixed present set); the test halves were not read
again. Deltas are against R0 with a paired bootstrap over keyword texts, 10,000 draws.

| Family, 107 candidates | Best against R0 |
|---|---|
| Sigmoid or saturation of the rank, as `rank_feature` sigmoid ([Craswell et al., SIGIR 2005](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/craswell_sigir05.pdf)) | +0.001 |
| Log with a floor at rank 1M or 10M | −0.011 |
| BM25 over its top-10 mean per query ([Long and Suel, VLDB 2003](https://research.engineering.nyu.edu/~suel/papers/order.pdf)); z-scores per query | +0.002; −0.003 |
| Reciprocal rank fusion of BM25 and list rank ([Cormack et al., SIGIR 2009](https://plg.uwaterloo.ca/~gvcormac/cormacksigir09-rrf.pdf)) | −0.045 |
| The sum, windows 375 to 10,000 | −0.029 at 375, +0.009 at 4,500, −0.002 at 10,000 |
| **BM25 × (1 + 4 (g + 1) / 9)**, g = 8 − log10(rank + 1), window 1,500 | +0.008 (SE 0.004) |
| The same, window 4,500 | **+0.017** (SE 0.005) |
| The same at 1,500, plus the 50 docs of highest prior with every token in the title or URL | +0.018 (SE 0.005) |

The scale beats the sum because BM25's scale changes by query while the sum adds the same
points to every query: the best weight per keyword gave 0.472 against 0.418 above.

| Window | Sum (R0's score) | Scale | Scale plus the 50 strong matches |
|---|---|---|---|
| 1,500 | 0.4178 | 0.4255 | 0.4358 |
| 2,000 | 0.4203 | 0.4291 | 0.4353 |
| 3,000 | 0.4250 | 0.4332 | 0.4358 |
| 4,500 | 0.4265 | 0.4347 | 0.4363 |
| 6,000 | 0.4209 | 0.4342 | 0.4363 |
| 10,000 | 0.4157 | 0.4347 | 0.4358 |

- **The sum peaks at 4,500 and falls after it.** A deeper window lets in more popular pages
  with a weak match, and a fixed bonus lifts them into the top 10. The scale holds them to
  their own low text score, so it rises to 4,500 and holds to 10,000.
- **The 50 strong matches and a deeper window find the same pages.** Together they add
  nothing, so the second request is not worth it.
- **Online, on the live alias, 8 shards, window N / 8 per shard:** the scale at 4,500 gives
  0.4342 (offline 0.4347), and with the strong matches 0.4347. The sum at 1,500 gives 0.4173.
  The server's `took` p50 is 52 ms for the scale at 4,500, 53 ms for the scale at 1,500 and
  50 ms for the sum at 1,500.
- **Who gains.** Against R0, no list-rank bin, script or token count is lower:

  | List rank | Pairs | R0 | Scale, 4,500 |
  |---|---|---|---|
  | under 0.1M | 681 | 0.564 | 0.579 |
  | 0.1–1M | 441 | 0.562 | 0.569 |
  | 1–5M | 324 | 0.321 | 0.327 |
  | 5–10M | 153 | 0.222 | 0.268 |
  | 10–20M | 139 | 0.130 | 0.158 |
  | 20M or more | 208 | 0.120 | 0.154 |

  Kana (115 pairs, 0.365) and the other scripts (81 pairs, 0.173) do not change. Against BM25
  alone, pages at list rank 20M or more still lose: 0.231 before any prior.
- **Limits.** 107 candidates read on the same dev pairs bias the best upward by about 2 to
  3 SE. +0.017 clears the simultaneous half-width of its own family, the 18 window candidates
  (0.012), but that family was read after the other two, so it is not claimed across all 107.
  Batch 22 (created 11-16) is its first clean read, and one batch detects about +0.03.

## Decision

**OpenSearch 3.9.0 with `config/text_index/icu.json`.** Q, S and M hold:

- **Q.** +0.010, 95 % interval [+0.001, +0.017], above −0.02. It is the same with the
  corrected weights, and with the final build code: 1,598 of 1,600 NanoMIRACL questions
  score the same, and the other two moved by a tie.
- **S.** 0.23 TB ≤ B = 0.82 TB; 0.24 TB with the later `url.text`.
- **M.** Host2 had 231 GiB of memory available on 2026-10-23 06:06 UTC, so a 16–31 GB heap
  fits. Swap was full (7 of 7 GiB), available memory was 268 GB on 10-22, and new DB
  benchmark containers were running.

The rule did not cover rebuilds on the shared disk. They add two conditions for Host2:
no `keep_prev`, and a build peak measured before the first full build (next section).

**Query, after the engine: `best_fields` over `title^2`, `description`, `body` and
`url.text`.** It passed the tuning rule on the test half of batch 20, +0.050 [+0.040,
+0.061] in recall given present over `combined_fields`. The text analyzer did not
change, so the NanoMIRACL result stands.

**Body without positions, after the 10-23 review.** It returns the same top 10 with
the tuned query and on NanoMIRACL, and it halves the index to 0.13 TB at 128M. With
the merge fix, a rebuild then fits Host2's `/data` even on the worst day since the
crawler restarted, unless much recovery source survives the load.

**Ranking on 52M docs, 2026-11-07: `url.text^2`, the list rank as a `rescore` of the top
1,500, and at most 2 hits per host.** It passed the rule on both test halves: +0.267
[+0.233, +0.302] on batch 20 and +0.240 [+0.188, +0.292] on batch 21, in H/F over the
query before it. Online stayed within 0.004 of the offline value on both halves of both
batches.

**Ranking, 2026-11-08: the list rank scales BM25 over the best 4,500.** `prior_score_mode =
"multiply"`, `prior_boost = 0.19302` (4 / 9 / ln 10), `prior_depth = 4500`. On dev it gives
+0.017 over the 11-07 ranking, offline and online. It was chosen on dev only, before batch 22
exists. Batch 22 is read once: the ranking stays if the 95 % interval of its gain over the
11-07 ranking is above 0, and else goes back to `"total"`, 1.7372 and 1,500, with no rebuild.

**A learned re-ranking, 2026-12-10: built, off until it is switched on.** LightGBM
`lambdarank` over the candidates and features of "The rank job": 31 leaves, 500 trees,
learning rate 0.05, truncation 100, six seeds summed, at most 3 hits per host. Official
RankCov, in percent of the batch's distinct golden URLs, on the Dec 8 index; the interval
resamples keywords:

| Batch | Formula | Re-ranking | Gain | Without link features |
|---|---|---|---|---|
| Dec 1, 5 folds by keyword, two seeds | 11.41 | 15.22 | +3.81 [+3.42, +4.19] | 14.91 |
| Dec 8 head, trained on Dec 1 | 10.94 | 14.53 | +3.59 [+3.05, +4.14] | 14.22 |

- The settings were chosen on the Dec 1 folds. Earlier experiments had read Dec 8, so its
  gain may be slightly high. Dec 15 is the first clean read.
- The history is frozen at batch 21. With batches 22 and 23 added, Dec 8 does not change
  (0.00 [−0.12, +0.12]). Keywords that repeat word for word give 0.43 points of Dec 8.
- No gain: phrase queries (0.00), the host's link totals (−0.01), the formula's own hits as
  a third pool (0.00), BM25 of anchor and description as features of their own (−0.05).
- A bundle fits the index it was trained on. On a 1.59M-page index the list rank feature
  moved 0.97 standard deviations, and `ltr.max_drift` refused both bundles, so G kept
  the formula. Such a refusal shows only in the record's `ltr.failed`.
- `ltr.max_drift` is 0.75. Dec 8's index rebuilt on the 12-06 list had no recrawl after
  the swap yet, and body BM25 (`n_bb`) moved 0.65 there. An input read as zeros moved a
  feature by 0.99 or more (`url_words`). A zero BM25 of anchor or description moves
  nothing that any limit could catch.

## Found on the way

- Quickwit sorts hits by document id unless the query asks for `sort_by: _score`.
- Quickwit's official image still has no `multilang` tokenizer in 0.9.3 (`unknown
  tokenizer`), and its `raw` tokenizer drops tokens over 255 bytes, so long URLs cannot
  be looked up there.
- OpenSearch keeps a `_recovery_source` copy of each document, the excluded body
  included, and a merge drops it only below `min(retention leases, last safe commit)`
  (`SoftDeletesPolicy`). The leases sync about every 30 s, and a commit is safe only
  once the global checkpoint is persisted. So a build waits for the leases, commits
  again, then merges; `recovery_source_pruned` in the manifest reads the bound from the
  last commit. Without the wait the 50k index is 1.8 times as large.
- A force merge only commits the merged segment. Searches keep the old segments, and
  their files, until a refresh, and a shard without searches for 30 s skips the
  scheduled refreshes. The first 50k build measured 223 MB in 3 segments for a 78 MB
  index, so the build now refreshes after the merge.
- Right after the merge, the store can still hold the unmerged segments' files for a
  few seconds: one build read 170 MB for an index of 79 MB on disk. The manifest takes
  the sizes from the live segments' files and keeps the store reading as `store_bytes`.
- Lucene orders equal scores by internal doc id, which concurrent loading assigns
  differently in every build. In the 50k index, 310 of the 1,948 batch-20 keywords
  tie at rank 10, and two builds of the same text disagreed on the top-10 set for
  about 10 % of the keywords. With the `doc_id` tie-break they agree on all of them.
- The flood-stage watermark (95 % of the disk) also applies to a single-node cluster.
  The low and high watermarks do not move shards there by default
  (`cluster.routing.allocation.disk.watermark.enable_for_single_data_node`), but past the
  high watermark (90 %) the node still sets `cluster.blocks.create_index`, as seen on a
  local node on 2026-11-04. A new index then fails, and so does the first force merge of a
  fresh node, which cannot create `.tasks` to store its result: the poll gets a 404 (`task
  isn't running and hasn't stored its results`). The build then drops its index and leaves
  the alias as it was. On Host2 that means less than 0.76 TB free. Past the
  flood stage, every index on the node gets `read_only_allow_delete`, writes fail with
  HTTP 429, and the cluster gets `cluster.blocks.create_index`. In a local test with
  byte-valued watermarks set above the free space, the read-only block came within
  10 s. The create-index block was still set 90 s after the watermarks were reset and
  gone at the next check, less than a minute later.
- OpenSearch has `combined_fields` since 3.2; it needs one analyzer across the fields
  and field weights of at least 1. So it cannot search `url_words`, whose analyzer
  differs.
- In a `pattern_replace` filter, `%[0-9A-F]{2}|[^\p{L}\p{N}]+` leaves hex fragments:
  after a `/`, the second branch also takes the `%` of the next escape, so `/%E0` keeps
  `E0`. The filter no longer handles escapes: the build decodes them before the
  analyzer sees the URL. A query is not decoded, so a keyword that holds an escape
  gives hex fragments. Golden batches 7 to 20 hold no such keyword.
- A force merge commits shard by shard, but each shard's old segments stay on disk until
  a refresh, and the build refreshed only when the whole task had ended. So a rebuild
  held three indices, not two. OpenSearch also merges several shards at once (the
  `force_merge` pool has 1/8 of the cores, 18 threads on Host2). The build now refreshes
  at every poll, and the Host2 node sets `thread_pool.force_merge.size: 1`.
- The flood stage blocks writes, not a merge that is running: OpenSearch checks the
  block only when the merge is requested. A merge that starts below the flood stage can
  then fill the disk, under the crawler too. Hence the build's own checks.
- urllib raises `RemoteDisconnected`, `IncompleteRead` and timeouts as they are, not as
  `HTTPError`. The client turned only `HTTPError` into a `TextIndexError`, so one lost
  reply among the ~68k bulk requests of a full build would have deleted its index.
- `rescore` fails beside a sort on anything but `_score`, and its `window_size` is per
  shard: 188 on 8 shards is the top 1,504. `rank_feature` has `saturation`, `log` and
  `sigmoid`, and no linear function. Its `log` is `ln(scaling_factor + S)`, so a boost of
  `4 / ln(10)` is 4 points of score per factor of 10 in rank.
- `collapse` needs a keyword or numeric field with doc values, fails beside `rescore`, and
  keeps one hit per host. That would lose about 9 % of the golden pages, as Google's top 10
  often has two from one host, so the cap runs in the client.

## Before Host2

The Host2 pieces are in the repo. Steps 1 to 4 ran on 2026-11-06, and step 5 on
2026-11-07 ([Golden batches 20 and 21 on 52M docs](#golden-batches-20-and-21-on-52m-docs)):
- `deploy/compose.compute.yaml`: the `opensearch` service (profile `search`) and the
  `text-index` job service;
- `config/text_index/host2.toml`: `settings_file` under `/app` (the image runs in
  `/work`), 8 shards, no `keep_prev`, a small DuckDB, and `prior_file = "live"`. The
  `text-index` service passes it after `container.toml`.
- Hard limits, since Host2's CPU is rarely full and `cpu_shares` then does nothing: the node
  has `OS_CPUS` (16) CPUs and `OS_MEM` (64g) of memory, with an `OS_HEAP` (31g) heap, and the
  `text-index` job has 4 CPUs and 24 GB. A stage runs with smaller values. No I/O limit is
  set: the NVMe scheduler is `none`, so a weight does nothing, and `io.max` on the shared
  ext4 journal could stall the fsyncs of YugabyteDB. `bulk_workers` bounds the writes.

Steps:
1. Recompute the disk room on the day. Take the lowest free space before a prune over
   the last days in `/data/ipc/logs/prune_crawl_result.log`. Subtract the flood stage
   (5 % of 7.62 TB), the text Parquet and the staging.
2. As the isel user: `mkdir -p /data/isel && mkdir -m 2770 /data/isel/opensearch`. The
   node's user (uid 1000) joins the isel group (`group_add`), so it can write there; the
   files it makes belong to uid 1000, so the isel user removes them through a container.
   `host2_smoke.sh` checked this setup on the local Docker VM.
3. `docker compose ... --profile search up -d opensearch`. Check
   `curl 127.0.0.1:9200/_cluster/health`, and check that `_nodes` reports
   `mlockall: true`: swap is full on Host2.
4. Once the recrawl has text, build in stages and record the peak disk use and the load on
   Host2 at each: about 100k docs, about 1M, then one `fetch_date` partition. A smaller
   stage is a directory of hard links to job files, mounted with `docker compose run -v`.
   `--text-root` takes one directory. Then build all of it.
5. Run `text-index-eval --batch N` on the next golden batch: batch 20 alone chose the
   query.

Choices and limits:
- **No security plugin.** Like the crawler API, the node listens on 127.0.0.1 only. Any
  Host2 user can reach it. A lost index is rebuilt from the Parquet, in hours.
- **Default flood stage.** The crawler runs as root and can also use ext4's 5 % root
  reserve. When OpenSearch stops at 95 %, the crawler still has about 0.77 TB, a little
  more than the hour of output between two prunes.
- **8 shards**: 0.13 TB in shards of about 16 GB, inside the 10–30 GiB range that [AWS
  suggests](https://docs.aws.amazon.com/opensearch-service/latest/developerguide/bp-sharding.html)
  when search latency matters.
- **Still open** (`docs/RECRAWL.md` §13):
  - compact the text Parquet, before its first 30-day cycle ends;
  - the gain of crawlerdb's title and anchor text on a tuned query. One trial ran on Host2
    on 2026-11-15, on a node of its own beside the live one, with the 11-02 list. The
    lookup asked for 11,513,281 docs and found 10,761,962 in 5,891 queries and 4,245 s of
    lookups, one 14-minute closed window included. The build indexed 63,999,416 docs, of
    them 8,848,626 URL-only, 459,295 challenge docs and 10,326,671 with crawlerdb text,
    in 4.3 h and 48.2 GB. Against the 11-07 index, with the same query, Recall@10 rose on
    batch 20 from 0.0800 to 0.0916 (1,227 to 1,404 pairs) and on batch 21 without `goto`
    from 0.0664 to 0.0783. H/F fell from 0.4348 to 0.3978. Of the 177 new pairs on batch
    20, 118 are pages fetched after 11-07, which any rebuild gets; the `anchor` field adds
    1 pair. Runbook:
    1. Deploy the code. `text-index-eval` then stops on the old index, which has no
       `anchor` field, until the rebuild. So deploy, look up and rebuild in one step.
    2. `docker compose ... run --rm text-index text-index-crawlerdb-text`, only when the
       rank job could not pull (its record's `pull`). It needs
       `dims/split_hosts.parquet` (`pull-dims`) and the crawlerdb DSN. `host2.toml`
       puts the dataset in `/work/text_index/crawlerdb_text`.
    3. `docker compose ... run --rm text-index text-index-build`, and check
       `crawlerdb_text_docs` in its report.

    Expected load: the command sends one statement at most once per
    `crawlerdb_text_min_interval_s` (0.5 s), and the read guard holds it during the closed read
    windows. The 11-15 trial above took 71 minutes of lookups;
  - the gain of the decoded URL words (`url_words`) on a golden batch. It is not
    measured yet. In batch 20, 888 of 15,328 pairs have a URL with a non-ASCII escape
    and 4 have an IDN host: these are the pairs that can gain, not the gain. The index
    size with the new field is not measured either. Both need a rebuild. Deploy the
    code and rebuild in one step: a search on an older index skips `url_words`, so it
    loses the URL's words until the rebuild;
  - one read of batch 22 (created 11-16), if it holds no `goto` URLs, with the node restarted.

## Reproduction

Scripts (sha256 prefix), kept outside the repo:

| Script | sha256 | Does |
|---|---|---|
| `crawl_to_text.py` | `17cd2f0e7f38f22d` | one crawl_result jsonl from stdin → `TEXT_SCHEMA` Parquet, hashing the stream |
| `pull_50k.sh` | `36662f2953a8733e` | `ssh ntu-sa2 'cat F'` per file into the converter; compares with the server's `sha256sum` |
| `nm_prepare.py` | `f024cd9cc3023bf8` | NanoMIRACL → `TEXT_SCHEMA` and judgments; the metric gate |
| `nm_os.py` | `4d4f57dd6e00a6c2` | OpenSearch variants through `textindex.build` and `search` |
| `nm_qw.py` | `226ec4ef1cda6fe8` | Quickwit variants, scored with `rankeval` |
| `nm_analyze.py` | `f282fb61cf606967` | tables and the stratified paired bootstrap |
| `nm_sensitivity.py` | `d53f96d10464a1ac` | the primary comparison with the corrected weights |
| `c50k_build.py` | `8d55a35a94da29ea` | size and speed variants through `textindex.build` |
| `c50k_stats.py` | `9035ebe4cceea83c` | text bytes per doc, fields and languages of the indexed docs |
| `c50k_project.py` | `25e888db0fbba035` | the 128M projection, budget B and the disk footprint |
| `c50k_freqs_rank.py` | `bcc5ef143d9bd9fd` | top-10 agreement of the `freqs` variant and of a rebuild with the live index |
| `golden_scripts.py` | `bff12e47735bcfb7` | zero hits and latency of a golden eval by keyword script |
| `golden_fetch.py` | `d451da13f1b710a0` | one polite fetch of each golden URL → `TEXT_SCHEMA` Parquet and a log line per URL |
| `golden_eval.py` | `5cc95f0ab685c09e` | the first golden runs through `textindex.build` and `evaluate_golden` |
| `golden_analyze.py` | `2745b5285af58aaf` | paired bootstrap of the first runs; misses of `icu` by length, host and tag |
| `tune_rule.md` | `0e2fd42b0df30b59` | the tuning rule, written before the split numbers |
| `golden_tune.py` | `708fe18a0a34c538` | index and query candidates; one build per index, many queries |
| `tune_report.py` | `5cf3b3f4d6182cd4` | recall given present on dev, test or all, with paired bootstrap per script |
| `tune_breakdown.py` | `6fd4c7b0e19f20da` | pairs that entered or left the top 10, by length, host and tag |
| `freqs_check.py` | `4af8cc26ffd4f44f` | top-10 ids and scores of a body-`freqs` build and of a rebuild against the live index, with the tuned query |
| `nm_freqs_check.py` | `d988badb77fcfaed` | NanoMIRACL with body `freqs`, question by question against the recorded `icu` run |
| `freqs_scores.py` | `f96f2dc0de45a73a` | score differences of another body-`freqs` build; its `scores_compared` field is unused |
| `freqs_scores2.py` | `b83154732b3da96e` | the same at 10 and 11 hits |
| `golden_flags.py` | `4c194f64dfb7c616` | batch 20's official `is_crawled` and `is_indexed` flags, read once from metricdb |
| `golden_official.py` | `92a6f07cf46d3320` | batch 20 as the official metric counts it: on-list pages, four background sizes, paired bootstrap |
| `host2_smoke.sh` | `d9ad011c446507fa` | the Host2 node's settings and data directory permissions on the local Docker VM |
| `rule.md` | `ea789f1b9b920018` | the rule of the 52M work, written before any variant ran, with its deviations |
| `rk_common.py` | `ca7a8c3013364c50` | shared config, golden batches, splits, the fixed present set and the bootstrap |
| `rk_dump.py` | `44b8a2698055c645` | top 1,500 of one query shape for every golden keyword |
| `rk_depth.py` | `a6437a88b91370e7` | recall at depth, ties at rank 10, hosts and list ranks of a top 10; its golden ranks lean deep, see `rk_golden_rank.py` |
| `rk_ctrl.py` | `2183fb11e97ce16c` | the index of only batch 20's present golden pages |
| `rk_shape.py` | `e4b22baae0cc8567` | the query shape family and the bundle |
| `rk_bm25.py` | `02699587e88f52d4` | k1 and b by closing, updating and opening the index |
| `rk_rerank.py` | `8e47640bf9a6bd1a` | the prior and host cap family offline, and the test read |
| `rk_probe.py` | `e3f6426bbfeaa44e` | dev H/F of one candidate by new URLs, tag and script; its list rank bins are wrong, see `rk_miss.py` |
| `rk_online.py` | `5de0e2884b7c8e8c` | a rebuilt index against the baseline and the offline values |
| `rk_gap.py` | `5fc91ba415e33f6e` | what separates the online and the offline top 10 |
| `rk_rescore.py` | `5a6e43bc4e4dfea8` | the prior as a `rescore`, by window, on dev |
| `rk_gate.py` | `ef99be3cc8bcc633` | the adoption rule on the test half of a rebuilt index |
| `rk_miss.py` | `e61d7325f461a344` | where the missing pairs stop, and H/F by true list rank, on dev |
| `rk_ltr.py` | `fd02066d0d9d5039` | a learned re-ranker over the same top 1,500, on dev |
| `rk_golden_rank.py` | `ac37e03a13ef8408` | the true list rank of every present golden doc |
| `rk_outside.py` | `dac908cb5c74fef1` | where a keyword's tokens occur in the pages outside the top 1,500, on dev |
| `rank-r2/rule.md` | `8c73111cfe9d7cc6` | the rule of the second round, with its deviations and the frozen batch 22 read |
| `rk_r2.py` | `308c37b2a5283553` | the 85 transform, scale, normalization and fusion candidates offline, on dev |
| `rk_dump_firstm.py` | `db77bbc1ef6bd58e` | the strong matches of highest prior and their BM25, for dev keywords |
| `rk_online_r2.py` | `4c5cdff9fcd7cbc0` | the sum and the scale online at 1,500, on dev |
| `rk_online_firstm.py` | `4536d0ccad4b5af3` | the scale with the strong matches online, on dev |
| `rk_dump_deep.py` | `8f60850e97504f2e` | top 10,000 of the query for dev keywords |
| `rk_deep.py` | `d1d9dc36c01e95a0` | the sum, the scale and the strong matches at windows 1,500 to 10,000, on dev |
| `rk_online_deep.py` | `39c615abda7778f5` | the scale at deeper windows online, with latency, on dev |
| `rk_deep_groups.py` | `9b7e99ecedb34320` | H/F by list rank, script and tokens for the sum at 1,500 and the scale at 4,500 |
| `pool.py` | `204b106ae0065e3d` | the candidates and per-field BM25 of every Dec 1 and Dec 8 keyword, from the Dec 8 index |
| `ltr_data.py` | `e366e6a2f26eb915` | these candidates as `isel.ltr` features, checked against the study's own feature code |
| `ltr_train.py` | `92734361a41caa2c` | the folds, the Dec 8 read and the bundles of the learned re-ranking |
| `e2e/cases.py` | `7893e159c496f063` | `isel rank` against recorded production answers and a real 8-shard node, failures included |
