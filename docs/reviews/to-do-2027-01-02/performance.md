# To do: performance

Speed, IO and memory, and the measurements still to make.

13 entries, most urgent first: Rob's "high priority", then the source's
priority 1, 2, 3, then unset. Made on 2027-01-02 from the reviews, audits,
plans and questions that were in `docs/` (see `../README.md`), each checked
against `main` at PR #755.

Each entry:

- **Ids**: every id the item had (`SEC12`, `BUG27`, `M22`, `AR7`, `IS11`,
  `DS3`, `CP-9`, `DUP-3.2`, ...) and where it came from. Code comments and
  commits refer to these ids.
- **Status**: approved by Rob and not done, awaiting Rob's decision (the
  decision and the recommendation), or an open question.
- **Priority**, and what it needs first.
- Then everything needed to do it: what the code does now (`file:line` as
  of 2027-01-02, with the symbol), what to do, the tests, the risk.

No item is implemented without Rob's approval. When one is done, the PR
that does it moves the entry to `../done/` as a short record (what and
which PR), and deletes it here.

### PERF-4.8. merge-refs `claim_member`: no query per cluster

- **Ids:** `PERF-4.8` (outstanding)
- **Status:** Not yet proposed to Rob (a proposal; not approved). Needs a build server for the before-and-after comparison; do it last (the phase is 8-27 minutes).
- **Priority:** unset
- **Source says it needs:** a build server for the comparison.

- **From:** performance-backlog.md §4.8
- **Kind:** fix
- **Status on 2026-12-25:** partly done. The existence queries are chunked and the answers
  kept by YUID (`ClusterClaims`, `process/merger.py:33-110`, `CHUNK = 100`,
  `CACHE_SIZE = 20000`). The better option, no query at all, is not done.
- **Now:** the references pass asks for every reference
  (`process/phases/merge.py:349-350`,
  `with timer.stage("claim_member"): (_, claim_src) = claim_member(equivs, key=yuid)`),
  which looks for each internal member in its recordcache. It was 62% of a
  27-minute merge-refs on databox_dev (2026-12-16) and 69% of 8 minutes on
  production.
- **To do:** `ReferenceManager.write_done_refs`
  (`process/reference_manager.py:157`), the one process that already
  resolves each reference's YUID, also works out which internal source, if
  any, owns the cluster (the same rule: the smallest internal member that is
  in its recordcache, batched per source with `identifier = ANY(...)`), and
  writes it as a fourth field of `reference_uris.txt` (now `dist|yuid|uri`).
  `merge_slice`'s references loop reads the field and skips the lookup;
  `iter_done_refs`/`_split_done_ref` parse it, and a file without the field
  fails loudly, as a file without the YUID does now. The loops in
  `process/phases/` are not otherwise edited (CLAUDE.md): the change there
  is the one call. The set of records the references pass builds must be
  identical: compare the merged recordcache's keys and a sample of records
  from a `lux merge` before and after on a build server.
  `docs/modules.md` (merge, reference manager) and `docs/data-files.md`
  (the file's format) change with it. Do it last: the phase is 8-27 minutes.
- **Size:** a day or two.

### PERF-4.3. `reidentify`: one walk of the record, not two

- **Ids:** `PERF-4.3` (outstanding)
- **Status:** Not yet proposed to Rob. First read `reidentify.collect` and `reidentify.walk` in a current build's timing report: worth doing only if they are a large share of merge's cpu.
- **Priority:** unset
- **Source says it needs:** timing figures from a build; a build server for the comparison.

- **From:** performance-backlog.md §4.3, step 3 (steps 1 and 2 are in the
  Done table)
- **Kind:** measurement, then fix
- **Status on 2026-12-25:** partly done. Step 1, the instrumentation, is in (#533:
  `reidentify.collect`, `.lookup`, `.walk`, `.miss`,
  `process/reidentifier.py:136-191`, `:355`). Step 2 (a larger idmap memory
  cache) and the unprepared `get_multi` no longer matter for merge: its
  lookups are the snapshot's, microseconds each.
- **Now:** `Reidentifier._collect_keys` (`process/reidentifier.py:109`)
  walks the whole record to collect the keys to look up, then
  `process_entity` (`:194`, under `_reidentify`, `:350`) walks it again to
  rewrite them; `_node_keys` (`:79`) "MUST stay in step with
  process_entity" (`:85`), and a counter at `:16` exists to catch the two
  drifting apart.
- **To do:** first read `reidentify.collect` against `reidentify.walk` in a
  current build's timing report: both are client cpu, and merge is disk
  bound, so this pays only if together they are a large share of merge's
  cpu-hours. If so: have the first walk keep, for each node it visits, the
  keys it computed (a list in visit order, or a dict by `id(node)`), and
  have the second walk read them instead of recomputing; or make one walk
  that yields nodes and is driven twice. This is merge logic: the change
  must leave every rewritten record identical. Check by running merge over a
  fixed set of records before and after and comparing the merged records
  byte for byte (`tests/test_merge_batch.py` style stubs for the unit
  level; `lux merge --recid` on a build server for real ones).
- **Size:** a day, most of it the comparison.

### PERF-3.8. Autovacuum storage parameters on the idmap tables

- **Ids:** `PERF-3.8` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision. An operator runs the `ALTER` on each server.
- **Priority:** low (the source: "fix (low priority)")
- **Source says it needs:** nothing; the `ALTER` is run by an operator on each server.

- **From:** performance-backlog.md §3.8 ("still worth adding"; §3.10 made it
  "much less urgent"); original §4.12 second half
- **Kind:** fix (low priority)
- **Status on 2026-12-25:** not started
- **Now:** "The table carries no storage parameters, and autovacuum's
  default 20% scale factor means a 50M-row map needs ~10M dead tuples before
  it fires" (`storage/idmap/postgres.py:1373-1376`). Identify vacuums both
  tables itself when it ends (`IdMap.optimize`, `:1370`), and no longer
  rewrites unchanged rows, so the dead tuples of a normal build are few. The
  cases left: an update (`lux update`) or `lux pg-maintain --expire-yuids`
  between builds, and the first `member_presence` run (27M dead tuples on
  production, 2026-12-19).
- **To do:** set, on `<table>` and `<table>_yuid`,
  `autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000,
  autovacuum_vacuum_cost_delay = 0`: in the `CREATE TABLE` (as `REF_STORAGE`
  is for the reference queues, `storage/idmap/postgres.py:1612-1664`) and,
  for the tables that exist, as an `ALTER TABLE` that `lux pg-tune --sql`
  prints (it already prints the reference queues' when they lack them,
  `storage/postgres/pg_tune.py:672-689`: extend that method). Test beside
  `tests/test_idmap_vacuum.py` and the pg-tune tests. Table names and
  columns do not change.
- **Size:** small (20 lines and tests).

### PERF-3.14. The snapshot's encode pass on more than one core

- **Ids:** `PERF-3.14` (outstanding)
- **Status:** Not yet proposed to Rob; optional. First a look at the `snapshot` step in a current production `lux timing-report`.
- **Priority:** unset
- **Source says it needs:** a look at the `snapshot` step in a current production `lux timing-report` first.

- **From:** performance-backlog.md §3.14 ("parallel over the dump it would
  take the build to about 7 minutes, if it is ever worth it")
- **Kind:** feature (optional)
- **Status on 2026-12-25:** not started
- **Now:** `IdmapSnapshot.build` (`storage/idmap/snapshot.py:477`) dumps,
  encodes in one Python process (`_dump`, `:518`; 349 s of 12m21s on
  databox_dev, and the snapshot took 19 minutes of production's identify on
  2026-12-19), sorts (`_sort`) and writes (`_write`).
- **To do:** split the dump by line ranges, encode the parts in a process
  pool to hex part files, and let `_sort` merge them (it sorts the hex lines
  anyway). The file must be byte-identical to the one-process build: a test
  that builds both from the same dump and compares, beside the existing
  snapshot tests. Only worth it if a build's `snapshot` step is still more
  than a few minutes after the idmap is cleaned.
- **Size:** a day.

### PERF-2.2. `lux pg-tune` sizes `shared_buffers` for a merge that no longer reads Postgres

- **Ids:** `PERF-2.2` (outstanding)
- **Status:** Awaiting Rob's decision: (a) keep 1.75x the idmap, or (b) the 25% floor with the 1.75x rule under a `--live-idmap` flag of `lux pg-tune`; ideally one production merge timed at each setting.
- **Priority:** unset
- **Source says it needs:** a decision from Rob; ideally one production merge timed at each setting (merge's `read` and `write_merged` stages, iowait, major faults).

- **From:** performance-backlog.md §2.2 (and §3.14, which changed its premise)
- **Kind:** decision, then fix
- **Status on 2026-12-25:** not started
- **Now:** `PgTune` sizes `shared_buffers` to 1.75x the measured idmap
  because "Merge is read-bound on the idmap: at 25% it ran at 12.2% iowait
  with 58.9% of active statements in IO/DataFileRead"
  (`storage/postgres/pg_tune.py:420-475`), and its SQL prints a `REINDEX` and
  a `pg_prewarm` "at the start of merge" (`pg_tune.py:696-730`). Since #530
  merge, write-refs and portal read the idmap's LMDB snapshot, held in
  memory (#540), and Postgres' idmap is read by merge only with
  `lux merge --live-idmap` (`docs/rebuild.md:310-328`). So the rule gives
  the idmap up to half the machine's RAM in `shared_buffers` (32 GB of 72 on
  production) during the phase that also needs 4.5-11 GB locked for the
  snapshot and the page cache for the record caches it streams.
- **To do:** decide what `shared_buffers` should be sized from now. The
  phases that still read the idmap in Postgres are identify (`assign_bulk`,
  `record_presence`, the snapshot's dump: sequential) and updates
  (`lux update`). Options: (a) keep 1.75x idmap (safe for `--live-idmap` and
  updates, costs page cache in merge); (b) back to the 25% floor, with the
  1.75x rule only under a `--live-idmap` flag of `lux pg-tune`. Then change
  `PgTune.shared_buffers` and its `why` text, the prewarm advice in
  `PgTune.sql` (`pg_tune.py:696-730`), the module docstring
  (`pg_tune.py:36-40`), `docs/idmap-migration.md:163-174` and
  `docs/performance-backlog.md` §2.2's last paragraphs; tests in
  `tests/test_pg_tune*.py` pin the present numbers and change with it.
- **Size:** half a day of code and docs after the decision.

### PERF-5.4. Sampling a record cache by time sorts the whole table

- **Ids:** `PERF-5.4` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision beyond Rob's preference between (a) and (b), if any.
- **Priority:** unset
- **Source says it needs:** nothing (Rob's preference between a and b, if any).

- **From:** performance-backlog.md §5, last bullet (`TIME_INDEX`: "if a new
  caller starts reading `insert_time` in an order on another cache it will
  seq-scan silently"). Testing it found such a caller.
- **Kind:** fix
- **Status on 2026-12-25:** not started
- **Now:** `TIME_INDEX = False` on `PooledCache`
  (`storage/cache/postgres.py:205`), `True` only on `DataCache` (`:1326`).
  `PooledCache.iter_keys_since` (`:712-717`) runs
  `SELECT {key} FROM {name} WHERE record_time >= %s ORDER BY insert_time DESC`,
  and `AbstractCache.sample(since=...)` (`storage/cache/abstract.py:305-306`)
  calls it for any cache: `lux show --since` (`cli/show.py:190`) and the web
  UI's record sample (`web/api/records.py:168`). On a record cache or the
  merged cache (44M rows, no index on either column) that is a full scan and
  a sort to return a handful of keys. `latest()` is only asked of data
  caches (harvesters, uploaders, `artifacts/cache.py:219`), as the document
  said.
- **To do:** decide between (a) `sample` does not need an order: give it a
  query without `ORDER BY` (still a scan for the `record_time` filter, but it
  stops at `n` rows), keeping `iter_keys_since`'s order for its other
  callers (check there are none: `git grep iter_keys_since`); (b) refuse
  `since` on a cache without `TIME_INDEX`, saying so. Test in
  `tests/` with the filesystem cache and a stub cursor asserting the SQL.
  Not build logic: only `lux show` and the web UI call it.
- **Size:** small.

### DEV-14. The `graph`, `dict` and `array` containers read a whole file in every worker; Postgres is the OOM killer's victim

- **Ids:** `DEV-14` (outstanding)
- **Status:** Awaiting Rob: is one 10 GB worker acceptable (then only part 2, the systemd drop-in, and the assessment's DS2a, recommended yes, awaiting Rob), or is streaming wanted. Part 2 needs sudo on databox_dev; the drop-in is UNVERIFIED.
- **Priority:** unset
- **Source says it needs:** Rob: is one 10 GB worker acceptable (then only part 2 and DS2a), or is streaming wanted; sudo on the box.

- **From:** devbox-install-2026-12-14.md, summary #14 (and #6, the same
  event), "22:28", and "Still to do" item 1.
- **Kind:** fix (two parts: the loader; the box)
- **Status on 2026-12-25:** partly done. pipeline-configs #58 gave pleiades' places
  entry `"slice": "files"` (one worker reads the file) and #59 disabled
  pleiades "until its loader streams the graph" (Rob); `pleiades.json` is
  still `"disabled": true`. The loader does not stream. The systemd
  drop-in on the box: UNVERIFIED.
- **Now:** `lux_pipeline/process/base/loader.py:531-554`: `iterate_dict`,
  `iterate_array` and `iterate_graph` each do `data = json.load(fh)`;
  pleiades' 1.87 GB file is about 10 GB parsed. On databox_dev
  `postgresql@16-main` has `OOMPolicy=stop`, so one killed backend stops
  the server.
- **To do:**
  1. Loader: stream the three containers (an incremental parser such as
     `ijson` over `file_opener`'s handle, yielding each member; `_add_total`
     then cannot know the count up front, so the bar is indeterminate or
     counts as it goes). Tests in `tests/test_loader_dsl.py`: the same
     members in the same order as today for each container, and a
     many-member file read without holding it whole. `docs/loader-dsl.md`
     Troubleshooting ("A worker runs out of memory: `array`, `dict`,
     `graph` or `xmls` parse the whole file") changes. A new dependency
     goes in `pyproject.toml`.
  2. The box (sudo): a drop-in for `postgresql@16-main` with
     `OOMPolicy=continue` and `OOMScoreAdjust=-900`.
  3. The assessment's DS2a (the assessment's issues, "Pleiades: enable the
     places") removes `"disabled": true` without streaming, relying on
     `"slice": "files"`: one worker, about 10 GB. Say which is meant.
- **Size:** loader medium; drop-in minutes.

### DEV-21. `"slice": "files"` gives each worker every Nth file up front

- **Ids:** `DEV-21` (outstanding)
- **Status:** Awaiting Rob: worth it or not (an idea).
- **Priority:** unset
- **Source says it needs:** Rob: worth it or not.

- **From:** devbox-install-2026-12-14.md, summary #21.
- **Kind:** feature (an idea)
- **Status on 2026-12-25:** not started.
- **Now:** `lux_pipeline/process/base/loader.py:365-369` `_take_file`:
  "idx % self.max_slice == self.my_slice". Files of unequal size leave
  most workers idle at the end (wikimedia's last two workers ran alone for
  about 45 minutes).
- **To do:** if wanted: hand the next file to whichever worker is free (a
  shared claim, a file per claim, in the run directory), keeping "every
  record is processed by exactly one worker" and `--my-worker` (a slice
  run alone must still know its files, so the static rule stays for it).
  A cheaper version: order the files by size and deal them largest first.
- **Size:** medium (the claim), small (dealing by size).

### PERF-2.1. Statement-level measurements of a current build

- **Ids:** `PERF-2.1` (outstanding)
- **Status:** Needs a build on a server with `pg_stat_statements` loaded (a restart). UNVERIFIED whether it has been collected. Making it a repeatable sampler would be a proposal for Rob.
- **Priority:** unset
- **Source says it needs:** a build on databox_dev or production; `pg_stat_statements` loaded (a server restart).

- **From:** performance-backlog.md §2.1, "Collect during the next run"
- **Kind:** measurement
- **Status on 2026-12-25:** partly done. Answered since: `synchronous_commit` is `off` on
  the server (§5, 2026-09-06); `all_refs` dead tuples during reconcile (0.2%
  dead, 181 autovacuums: the cursor snapshots do not overlap the queue's
  draining); the python/postgres cpu split and iowait are in every timing
  file now (`HostCpu`, `process/utils/host.py`, `docs/modules.md:384`); the
  `acquire.*` sub-stages are in every report. Not known to have been
  collected: `pg_stat_statements` ranked by `total_exec_time` and by
  `calls`, and sampled `pg_stat_activity` wait events, for a build on the
  current code. UNVERIFIED: needs the build server; no file in the repo
  holds such a sample later than the one §2.1/§2.2 quote.
- **Now:** `lux pg-tune` recommends the settings that make it possible
  (`storage/postgres/pg_tune.py:572-586`: `pg_stat_statements`,
  `track_io_timing`, `log_lock_waits`, `log_autovacuum_min_duration`); nothing
  collects or keeps the result.
- **To do:** on a build server with those settings on:
  `SELECT pg_stat_statements_reset()` before each phase; at the end of the
  phase save the top 30 by `total_exec_time` and by `calls`; sample
  `pg_stat_activity` (state, `wait_event_type`, `wait_event`, query prefix)
  every 10 s through reconcile and reconcile-refs. Put the result in the
  build's run directory. The earlier sample found `LWLock/WALWriteLock` at
  40.9% of active backend time and `COMMIT` at 51.5% of running statements
  before the write connection went to autocommit: the question is what leads
  now. No code change is required; if it is to be repeatable, it is a
  sampler the driver starts beside `HostCpu`, written to the run directory
  (ask Rob where it fits first).
- **Size:** an hour beside a build; a day if made a component.

### PERF-4.5. Reference claim: confirm the fix on a build; the tail and the probes

- **Ids:** `PERF-4.5` (outstanding)
- **Status:** Waiting on timing reports from builds after 2026-12-20 (UNVERIFIED whether one has been read for the `claim` stage). The small fixes need no decision if the reports call for them.
- **Priority:** unset
- **Source says it needs:** timing reports from builds run after 2026-12-20.

- **From:** performance-backlog.md §4.5
- **Kind:** measurement (then small fixes if it says so)
- **Status on 2026-12-25:** partly done. Done: the claim goes through a `(dist, uri)`
  index from where the process's last claim ended (#544,
  `ReferenceMap.popitems`, `storage/idmap/postgres.py:1919`; the index is
  made by `prepare_queue`, `:1747`); claims mark rows `claimed` instead of
  deleting them and `done_refs` is written a claim at a time (#545,
  `mark_done` `:2025`, `finish_claims` `:2004`), which also replaced the
  per-reference `did_ref` round trip; the queue is counted at most every 2 s
  (`process/reference_manager.py:62-65`, `:266-300`). `REF_STORAGE` on
  tables that existed before it: `lux pg-tune --sql` prints the `ALTER` when
  a table lacks it (`storage/postgres/pg_tune.py:672-689`). Not done: the
  three tuning suggestions and the look at the collector's probes.
  UNVERIFIED: whether a full build since #544/#545 has been read for the
  `claim` stage (they were measured on a local 1M-reference benchmark:
  claims 547 s to 53 s).
- **Now:** `self.ref_batch = 50` (`process/reference_manager.py:53`);
  `_claim_size` returns
  `max(1, min(self.ref_batch, remaining // self.ref_workers))` (`:300`), so
  the floor is still 1 when fewer references than workers are waiting.
- **To do:** in the next production and databox_dev timing reports read
  reconcile-refs' `claim` stage (it was 39% and 43% of the phase on
  2026-12-19; it also counts `_wait_for_refs`' idle sleeps) and the new
  `requeued_shorter` count. If `claim` is still large: (1) a floor of 8-16
  in `_claim_size` instead of 1; (2) a larger `ref_batch`; both change only
  how many references a worker holds, and `_wait_for_refs` (`:302`) must
  still stop one worker inheriting the whole tail. Separately: the refs
  phase made 4.0 recordcache probes (`acquire.cache_hit`) per reference;
  see whether `Collector.collect` asks sources it could rule out from the
  URI's namespace first.
- **Size:** reading the reports: an hour. Each fix: a few lines and a test in
  `tests/` beside the reference manager's.

### PERF-4.9. More workers on production

- **Ids:** `PERF-4.9` (outstanding)
- **Status:** Needs one production build at 32 workers (UNVERIFIED whether tried). A per-phase worker setting, if merge wants fewer, is Rob's decision.
- **Priority:** unset
- **Source says it needs:** the production build server.

- **From:** performance-backlog.md §4.9 (and §4.13, now obsolete)
- **Kind:** measurement
- **Status on 2026-12-25:** partly done. The count is one setting now, `LUX_MAX_WORKERS`
  ("Default: the cores less three", `env.template:70-71`), read by every
  parallel phase, so the 21 shell-script sites of §4.13 are gone with the
  scripts. Production still ran 24 workers on 36 cpus on 2026-12-19.
  UNVERIFIED: whether 32 has been tried since the run-3 experiment, whose
  result the document never recorded.
- **Now:** measured at 24 workers during reconcile: 23.6 of 36 cores busy,
  1.5% iowait, no lock waits, 0.98 cores a worker (0.53 python, 0.45
  postgres) (`docs/performance-backlog.md` §2.1). Projection: 32 workers
  87% busy, 36 saturated.
- **To do:** one production build with `LUX_MAX_WORKERS=32` and compare
  `lux timing-report --compare` with the last 24-worker build. Expect
  reconcile and reconcile-refs to gain (round-trip bound); merge and export
  are disk bound and may not. Before: `max_connections` at least 3 a worker
  plus the drivers' (`lux pg-tune --workers 32`). Watch, in the order they
  would break: lock waits (`log_lock_waits`: reconcile's workers upsert the
  same external records), `IO/DataFileRead` share, and the memory the
  mlocked snapshot and indexes need beside 32 workers. Do not go past 32
  without measuring it. If merge wants fewer workers than reconcile, that
  is a per-phase worker setting (`lux build` already passes
  `--max-workers` to steps): a decision for Rob.
- **Size:** one build.

### PERF-3.4. Batched writes for the loaders

- **Ids:** `PERF-3.4` (outstanding)
- **Status:** Not yet proposed to Rob; needs a load timed twice on databox_dev.
- **Priority:** unset
- **Source says it needs:** a load on a machine with the dumps (databox_dev).

- **From:** performance-backlog.md §3.4, last paragraph ("can opt in one
  argument at a time once merge's numbers are in")
- **Kind:** measurement, then fix
- **Status on 2026-12-25:** not started. Merge uses it (`process/phases/merge.py:150`,
  `defer_commits(every=500, batch=25)`); export no longer writes a cache
  (#525), so only the loaders are left.
- **Now:** `process/base/loader.py:1302` and `:1357`,
  `cache.defer_commits(every=1000)`: deferred, one statement a record.
- **To do:** time one large load (`lux load --source <one>`) as it is; pass
  `batch=25` at both sites; time it again. Batching is only safe where the
  writers' keys are disjoint (`PooledCache.defer_commits` docstring,
  `storage/cache/postgres.py:230-279`): check that a sliced load's workers
  write disjoint identifiers before turning it on for them. Keep it if the
  load is faster; `tests/test_batched_writes.py` already pins the batch
  semantics.
- **Size:** two lines and two timed loads.

### AIA-O4. Is a full pull fast enough at millions of rows?

- **Ids:** `AIA-O4` (outstanding)
- **Status:** Needs chai's database with a large task; measured only at 79,791 rows.
- **Priority:** unset
- **Source says it needs:** chai's database with a large task.

- **From:** ai-artifacts.md "Still open" 4.
- **Kind:** measurement
- **Status on 2026-12-25:** measured only at 79,791 rows (1.9 s, a local chai database).
- **To do:** time a full pull of the first task with millions of rows
  against chai's real Postgres; if it is too slow, the agreed fallback is a
  Parquet export to S3 (decided item 3).
- **Size:** minutes.
