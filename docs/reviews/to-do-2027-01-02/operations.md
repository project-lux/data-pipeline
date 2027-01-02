# To do: operations

Checks and changes on the servers and in AWS, outside the repository.

15 entries, most urgent first: Rob's "high priority", then the source's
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

### SEC-OPS. Operational security checks outside the repository

- **Ids:** the "Operational, outside the repository" table (assessment security), serving `SEC1`, `SEC3`, `SEC6`, `SEC9`, `SEC36`, `SEC37`, `SEC40`
- **Status:** Not PRs: each is a check someone with access makes once. None recorded as done. The production build server cannot be reached from the agents' machine; databox_dev checks need a person or an agent allowed there. Rob was asked for the production checks (questions on SEC36, SEC37, SEC40).
- **Priority:** unset
- **Source says it needs:** access to the build servers and the AWS accounts.

| What | Why |
|---|---|
| Bucket policy: only the production role writes `wikidata/prod/` and the idmap backup prefix | SEC1, SEC3: the code checks are the second line |
| IMDSv2 required, hop limit 1, on the build servers | SEC6 (its decision 3: it removes the worst target whatever the code does) |
| `ss -ltnp` for `qlever-server`; the security group on its port | SEC9 |
| `rsync --version` on both build servers against CVE-2024-12084..12088, 12747 | SEC40 |
| `pip-audit` in `~/ENV3` on the build servers | the local OSV check (2026-12-25: 364 packages, advisories for 21, none on a code path the pipeline uses) found nothing on a used code path; the servers' environment was not checked |
| `ray` extra to `>=2.57` at the next bump | advisories in `ray.data` readers, which the pipeline does not use |
| `ls -l ~/.lux/` on both servers (and `<data_dir>/{token.json,credentials.json,google_sheet_id.txt}`, `$LUX_GOOGLE_SERVICE_ACCOUNT`, `~/.lux/*.env`) | SEC36, SEC37 before they refuse. databox_dev: none of the three `data_dir` files exists and `~/.lux/google-token.json` is 0600 (checked 2026-12-26); production not checked. Since #737, the Google files must be in `~/.lux` at 0600 or Sheets reads fail |

### SUB-1. `idmap_sam` was meant to be a subsidiary of `idmap` and runs as a plain map

- **Ids:** `SUB-1` (outstanding)
- **Status:** Deferred by Rob (2026-12-09: the build server was not set up for `idmap_sam` then). Awaiting his go-ahead for the checks on the build server, then for a fresh subsidiary. UNVERIFIED: the build server cannot be seen from the repository.
- **Priority:** unset
- **Source says it needs:** Rob; the build server.

- **From:** not in subsidiary-idmap.md; the item is from 2026-12-09
  (deferred by Rob: the build server was not set up for `idmap_sam` then).
- **Kind:** measurement, then a fix on the build server
- **Status on 2026-12-25:** not started. UNVERIFIED: the build server cannot be asked
  from here.
- **Now:** as found on 2026-12-09: the live database had no
  `idmap_sam_origin` / `idmap_sam_changes` tables, which a subsidiary
  creates every time it opens, so `idmap_sam` has been a plain
  `storage.idmap.postgres.IdMap` from a record on the server (not in
  pipeline-configs). Before PR #393 (2026-11-12) a plain map with no
  `tableName` wrote into the `idmap` tables, so the master may hold sandbox
  records.
- **To do:** the checks first, on the build server:
  1. `lux config show idmap_sam --effective` (class, `masterMap`,
     `tableName`, which file).
  2. Sample its YUIDs against the master:
     `SELECT count(*) FILTER (WHERE m.uri IS NULL) only_in_sam, count(*)
     FILTER (WHERE m.yuid = s.yuid) same_yuid, count(*) FILTER (WHERE m.yuid
     <> s.yuid) different_yuid FROM (SELECT uri, yuid FROM idmap_sam
     TABLESAMPLE SYSTEM (0.1)) s LEFT JOIN idmap m USING (uri);`
  3. Do not convert in place: a subsidiary trusts its local rows and
     absorbs a master class on first lookup, which can move URIs that
     already have a local YUID. The likely fix is a fresh subsidiary with a
     new `tableName` by a local override (`storeClass:
     storage.idmap.subsidiary.IdMap`, `masterMap: idmap`); its first
     identify copies the master in (about 10 minutes of `fetch_prior` last
     time).
  Never delete a YUID while doing it.
- **Size:** the checks minutes; the fix a build's identify.

### IDM-1. The old Redis `redirects` database (db 7): find its owner before the instance goes

- **Ids:** `IDM-1` (outstanding)
- **Status:** Awaiting Rob: whose the old Redis `redirects` database (db 7) is, before the Redis instance is shut down. UNVERIFIED whether the instance still exists.
- **Priority:** unset
- **Source says it needs:** Rob; the build server.

- **From:** idmap-migration.md "What is left in Redis" (section removed).
- **Kind:** decision
- **Status on 2026-12-25:** UNVERIFIED: whether the Redis instance still exists on the
  build server cannot be checked from here.
- **Now:** no pipeline code reads or writes Redis (it is in `old/redis/`;
  the `redirects` and `record_refs` records were removed from the samples
  in PR #399). The note was that db 7 held about 7,000 old-YUID to new-YUID
  pairs "that look like retired-URI redirects for the public site", never
  read by this repository.
- **To do:** before the Redis instance is shut down or its data deleted,
  dump db 7 and ask whoever runs the public site's redirects whether it is
  theirs. If redirects are to live in the idmap, that is the assessment's
  IS4a / IS4b (the assessment's issues).
- **Size:** minutes.

### PERF-3.13. Leftover tables from removed caches

- **Ids:** `PERF-3.13` (outstanding)
- **Status:** Awaiting Rob: drop production's leftover tables by hand, or add a `lux pg-maintain` option. Production UNVERIFIED (needs the server).
- **Priority:** unset
- **Source says it needs:** production access; Rob's say on whether a command is wanted.

- **From:** performance-backlog.md §3.13 ("Drop the old table by hand") and
  §4.6 ("the tables are left for an operator to drop")
- **Kind:** decision (operator task or a command)
- **Status on 2026-12-25:** partly done. databox_dev's were dropped by hand with SQL
  (~347 GB, 2026-12-18). UNVERIFIED for production: needs the server.
- **Now:** nothing in the code names `marklogic_merged_record_cache`,
  `marklogic_data_cache`, `marklogic_rewritten_record_cache`,
  `*_rewritten_record_cache` or the `*_reconciled_record_cache` tables
  (removed in #525-#527), and `lux pg-maintain` has no option that lists or
  drops tables no configured store owns (`cli/pg_maintain.py`).
- **To do:** on production, list the tables no store is configured for
  (`\dt+` against the caches `lux config` shows) and drop them. If this
  should be repeatable, it is an option of `lux pg-maintain` that reports
  (and with a flag drops) tables in the database that no configured cache,
  map or store names: it must never touch an idmap table (`idmap`,
  `idmap_yuid`, a subsidiary's) or anything it cannot attribute.
- **Size:** minutes by hand; half a day as a `pg-maintain` option with tests.

### TODO-14. Fixes-sheet rows whose source is `lux` are never applied

- **Ids:** `TODO-14` (outstanding)
- **Status:** Needs someone with access to the curators' sheet (Rob or a curator). UNVERIFIED: the sheet cannot be read from the repository.
- **Priority:** unset
- **Source says it needs:** sheet access (Rob or a curator)

- **From:** `docs/to-do.txt` E.14 ("Three sheet rows (99-101) have source lux ... it should be merged")
- **Kind:** fix (data: the curators' sheet)
- **Status on 2026-12-25:** UNVERIFIED: the sheet cannot be read from here (no network). In code, a row naming a source that is not configured is left out when `record_fixes` is compiled and reported: `artifacts/stores/record_fixes.py:209-213` `"problem": f"source {row['source']} is not configured"`, so the rows are now visible in `lux artifact`'s left-out list rather than silent.
- **Now:** the merged record's source name is `merged` (the merged mapper applies the store's rows keyed by it, `record_fixes.py:12`); `lux` is no source.
- **To do:** `lux artifact --type record_fixes` (or the web Artifacts page) on a machine with the sheet: read the left-out rows. If rows 99-101 (or wherever they are now) still say `lux`, change the Source cell to `merged` in the sheet; remake `google_sheets` and `record_fixes`; confirm the rows are counted.
- **Size:** minutes

### DUP-4.1. Loader DSL: the full-size load comparisons

- **Ids:** `DUP-4.1` (outstanding)
- **Status:** Approved by Rob (2026-12-23: every configured source loads through the DSL); the comparisons are not done: `day9.log` (ORCID, a Wikidata sample) not read; the full Wikidata and VIAF loads not compared. STRUCT-D1 waits on the first half. UNVERIFIED from the repository.
- **Priority:** unset
- **Source says it needs:** databox_dev (ssh), then a build server with the full dumps. STRUCT-D1 waits on the first half of this.

- **From:** `docs/duplication-2026-12-23.md` 4.1 ("Still to do on a build
  server: the full-size loads compared with the last ones").
- **Kind:** measurement
- **Status on 2026-12-25:** partly done. The code is done: GeoNames, LC, ORCID, VIAF and
  Wikidata load through the DSL (#650-#655), and `Loader.load`, the
  `get_identifier_*` and `filter_line` hooks, `start_progress`,
  `reads_own_files`, `dump_type`, `uses_dsl`, `YulLoader.load` and the load
  manager's three-way dispatch are gone (#656; all landed on main by #657).
  `GnLoader` no longer builds Linked Art itself: `post_process_other`
  (`sources/geonames/loader.py:132-139`) calls
  `GnMapper.place_from_columns`. Compared on databox_dev so far: GeoNames,
  old loader (`b4a498f6`, with `LOADCMP_LEGACY=1`) against the DSL:
  **identical on 13.5M records** (the DSL about 35% slower per slice).
- **Now:** on databox_dev, `~/lux/restore-test/day9.sh` (log `day9.log`)
  also ran ORCID (the shards) and a 1M-entity Wikidata sample, old against
  DSL, 12 slices each into files (`loadcmp2.py`, `cmpload.py`; checkouts
  `code-old`, `code-main`); **those two results have not been read.** Not
  compared at all: the full Wikidata dump and VIAF (neither dump is on
  databox_dev), LC, and the `reconcile_id` index rows the loads write; the
  Wikidata load has not been timed. The DSL counts lines from one, so which
  worker gets which line differs from the old loops: compare the union of
  the slices, not slice by slice.
- **To do:** read `day9.log` for ORCID and Wikidata and record the result
  here. Then, on a build server with the dumps: a full Wikidata load and a
  VIAF load compared with the last build's datacache (keys and a sample of
  records) and `reconcile_id` rows, and the Wikidata load timed. The
  loaders of the unconfigured sources that keep a `load()` nothing calls go
  with DUP-2.2.
- **Size:** an hour to read; a day of machine time for the full loads.

### DUP-4.3. Mapper helpers: the before-and-after comparison

- **Ids:** `DUP-4.3` (outstanding)
- **Status:** Approved by Rob (done at Rob's request); the before-and-after mapping comparison is UNVERIFIED (not named in #658-#661's commits).
- **Priority:** unset
- **Source says it needs:** databox_dev.

- **From:** `docs/duplication-2026-12-23.md` 4.3 ("Check: map a sample of
  every touched source before and after and compare the records; then a
  build").
- **Kind:** measurement
- **Status on 2026-12-25:** the code is done: `Mapper.time_span` and `Mapper.dated_event`
  (`process/base/mapper.py:463, 482`; #658), `WdMapper.time_span`
  (`sources/wikidata/mapper.py:100`), `Mapper.parse_xml` with `XML_ROOT`
  (`:237`; #659), `UnitMapper` (`sources/yale/unit_mapper.py`; #660),
  `LcMapper.graph_root` (`sources/lc/mapper.py:127`; #661). Dropped by Rob
  (2026-12-23): the `JsonLdMapper` base, the SKOS label helper, the list
  idiom. **UNVERIFIED: whether the list's check was run for #658-#661.**
  Their commit messages name no comparison, and it could not be asked of
  databox_dev from here. The E2 comparison (identical on 27 sources) was
  main against `struct-E2`, both after these PRs, so it does not cover them.
- **Now:** left as they are, each for a reason: spans made of two dates
  (DNB's and VIAF's active periods, Wikidata's start and end time); bne;
  isni and japan (`sources/japan/mapper.py:74` has its own `time_span`);
  the unconfigured sources (DUP-2.2) and the JSON-LD `BnfMapper` (DUP-2.4).
  The assessment notes `sources/ror/mapper.py` was not reached (its M18),
  and M6 cites the dropped label helper.
- **To do:** on databox_dev, map the same sample of LC, DNB, BnF, VIAF,
  Wikidata and the four Yale units with the code before #658 (the
  `code-old` checkout there is `b4a498f6`, which is before them) and with
  main, using the E2 comparison script (`mapcmp2.py`: transform +
  `post_mapping`, 5,000-key samples), and compare. If a build since
  2026-12-23 has been compared with the one before (build churn), say so
  and close this instead.
- **Size:** an hour or two of machine time.

### INCS-7a. The churn measurement: does an unchanged record hash the same across two full builds?

- **Ids:** `INCS-7a` (outstanding)
- **Status:** Approved by Rob (2026-12-21), not done: needs two consecutive full databox_dev builds that both include #636. UNVERIFIED whether the spike files are still on the box. Then Rob decides (a) or (b).
- **Priority:** unset
- **Source says it needs:** databox_dev, two full builds with #636; UNVERIFIED: whether the spike files are still on the box.

- **From:** incremental-update-spec.md "Step 7", "7a, the churn
  measurement"; incremental.md "Order of work" item 6.
- **Kind:** measurement, then a decision
- **Status on 2026-12-25:** partly done. The baseline was hashed on databox_dev
  (`~/lux/spike/churn/build-2026-12-21.tsv`, 44,213,626 records;
  `hash_export.py`, `run.sh`: blake2b-128 of each exported record's `json`
  with sorted keys, `uuid<TAB>type<TAB>hash`). A first comparison of the
  builds of 21 and 22 December found 1.8M of 44.2M records differing only
  in the order of `equivalent`; PR #636 (`Reidentifier._cap_equivs` sorts
  always) and #637 fixed that. No comparison has been made between two
  builds that both have #636.
- **Now:** nothing records which merged records a full build changed; the
  export phase writes no per-record hash.
- **To do:** after two consecutive full builds on databox_dev that both
  include #636: `~/lux/spike/churn/run.sh build-<date>` for each, merge-join
  the two files on uuid, count created / deleted / changed, diff a sample
  of the changed ones and name each source of churn (build tokens, labels
  chosen differently, ordering). Then decide: (a) if unchanged records hash
  the same, the export phase writes `uuid<TAB>hash` of each record's
  exported `json` (sorted keys, without `admin.conversion-date` and the
  rest of the envelope) beside the JSONL, the build driver sorts and
  merge-joins it against the previous build's file, and the build's
  Creates / Updates / Deletes go into the stream (about 1.8 GB a build for
  45M records, minutes); (b) if most records differ for reasons that cannot
  be removed, a build publishes one full-refresh activity and only updates
  publish real activities. Write the result into `docs/update.md`.
- **Size:** the measurement an hour of machine time a build; (a) about 150
  lines in the export phase and the build driver.

### WS-M1. Count the warnings by pattern on the build server

- **Ids:** `WS-M1` (outstanding)
- **Status:** Needs databox_dev or the build server; no decision. Its table orders WS-4 to WS-9.
- **Priority:** unset
- **Source says it needs:** databox_dev or the build server

- **From:** `docs/warning-survey-2026-12-15.md`, "Counting them on the build server"
- **Kind:** measurement
- **Status on 2026-12-25:** not started (the survey had only databox_dev's load runs: 34 runs, 1,595 warning lines; databox_dev has had full builds since 2026-12-16, so it can be run there now)
- **Now:** WS-4 to WS-9 are ranked from reading the code, not from counts.
- **To do:** on a machine with build runs, in `<log_dir>`:
  ```
  cat build-*/reconcile/w*.log build-*/merge/w*.log build-*/export/w*.log 2>/dev/null \
    | grep -E " (WARNING|ERROR|CRITICAL) " \
    | sed -E 's/^[0-9:]+ +//; s/[0-9]+/N/g' | cut -c1-100 \
    | sort | uniq -c | sort -rn | head -60
  ```
  (stand-alone runs are `reconcile-*/w*.log` and so on). Take one build's directory, not all. Put the table in the PR that implements the first of WS-4..WS-9 and reorder them by count.
- **Size:** 10 minutes

### TODO-3b. How long harvesting pmc, getty_museum and yuag from the start of their streams takes

- **Ids:** `TODO-3b` (outstanding)
- **Status:** Needs databox_dev and the sources' activity streams. UNVERIFIED: no timing recorded.
- **Priority:** unset
- **Source says it needs:** databox_dev; the sources' activity streams reachable

- **From:** `docs/to-do.txt` A.3, second bullet
- **Kind:** measurement
- **Status on 2026-12-25:** not started. UNVERIFIED: no timing of a from-scratch harvest is recorded in `docs/`; on databox_dev the internal sources were loaded from exports already on disk, and their records name files "nobody downloads" (DEV-4).
- **Now:** `docs/install.md:309-312`: "every other source is loaded from its own dump (below) or harvested (`lux harvest`, rebuild.md 1.4)", with no time given.
- **To do:** on databox_dev, into a throwaway datacache (a local override naming another table), run `lux harvest --source pmc` (then `getty_museum`, `yuag`) with an empty cache; record wall time and record counts from the run directory; add a line per source to `docs/install.md` section 4.
- **Size:** hours of wall time, no code

### TODO-3c. The full ORCID download and split, and the wikimedia rsync, have never been run on a fresh machine

- **Ids:** `TODO-3c` (outstanding)
- **Status:** Needs databox_dev (57 GB and the Commons dump of disk). UNVERIFIED.
- **Priority:** unset
- **Source says it needs:** databox_dev (57 GB and the commons dump of disk)

- **From:** `docs/to-do.txt` A.3, third bullet
- **Kind:** measurement
- **Status on 2026-12-25:** UNVERIFIED: the install log of 2026-12-14 recorded an orcid load and a wikimedia load on databox_dev (DEV-14, DEV-21), which implies both files were fetched there, but did not say whether by `lux download` (figshare + `OrcidLoader.split`; rsync from dumps.wikimedia.your.org) or copied.
- **Now:** `sources/orcid/` downloader and `OrcidLoader.split` (PR #407), `process/network/rsync.py` (PR #409): unit-tested only.
- **To do:** on databox_dev read the run records: `ls <log_dir> | grep download`, then each `run.json` for `--source orcid` and `--source wikimedia`. If absent, run `lux download --source orcid` and `--source wikimedia` into a scratch `dumps_dir` and record time, size and any failure. Note the result in `docs/install.md` section 4.
- **Size:** a look; hours if it has to run

### DEV-S4. The Postgres settings that need a restart on databox_dev

- **Ids:** `DEV-S4` (outstanding)
- **Status:** Optional (Rob); needs databox_dev and sudo. UNVERIFIED.
- **Priority:** unset
- **Source says it needs:** databox_dev, sudo.

- **From:** devbox-install-2026-12-14.md "Still to do" item 4 (and the
  testinstall warning at 18:05).
- **Kind:** measurement (operations)
- **Status on 2026-12-25:** UNVERIFIED: the box cannot be asked from here. On 2026-12-15
  `lux testinstall` warned that `shared_preload_libraries` and
  `pg_stat_statements.*` were not as `lux pg-tune` recommends.
- **To do:** `lux testinstall` on the box; if it still warns, `lux pg-tune
  --sql DIR` and run the three scripts with a restart (sudo).
- **Size:** minutes.

### ARTDOC-8. Unread files left in the build server's `data_dir`

- **Ids:** `ARTDOC-8` (outstanding)
- **Status:** Awaiting Rob; needs the build servers. UNVERIFIED.
- **Priority:** unset
- **Source says it needs:** the build servers; Rob.

- **From:** docs/artifacts.md, "The other files" table, last row ("delete, or archive outside `data_dir`", kept).
- **Kind:** cleanup, on the build server
- **Status on 2026-12-25:** UNVERIFIED: needs a look at the build server's `data_dir`; nothing in the repository can show it.
- **Now:** the table lists `all_aats.csv`, `all_ulans.csv`, `works-wiki-recon-old.csv`, `place-cycle-fixes.jsonl`, `results.jsonl.copy`, `populate-timestamps.txt` as read by no pipeline code; and the files other rows say are "no longer read" (`parenthetical_places.json`, `stupid_table.json`, `lib_okay_parts.json`, `macs.nt`, the `differentFrom/*.csv`, the `data_dir` copies of `yul-wiki-recon.csv` and `unidentified_people_ulan.csv`, `<source>_cycle_breaks.json`).
- **To do:** on each build machine, archive these outside `data_dir` (do not delete hand-made data without a backup: `lib_enhance_places.json` and `matches-llm.csv` are LLM runs that cannot be made again cheaply). `lux testinstall`'s "no old index files" check already covers the old LMDBs.
- **Size:** small.

### Q36. databox_dev has no `ils` AWS profile

- **Ids:** `Q36` (questions-for-rob, 2026-12/2027-01)
- **Status:** Open question to Rob (Q36): add the `ils` profile on databox_dev? No recommendation given.
- **Priority:** unset
- **Source says it needs:** access to databox_dev and the YUL S3 credentials.

The `ils` source record in pipeline-configs names `"profile": "ils"` for its S3 download, and a record's `profile` wins over `LUX_AWS_PROFILE` (`process/network/s3.py`, `spec.get("profile") or self.profile`). databox_dev has no `ils` profile in its AWS configuration, so `lux download --source ils` fails there ("no such profile"), with or without SEC2 (#712). Either add the profile to `~/.aws` on databox_dev, or (a code or config change) let a local override drop the record's `profile` on that machine.

### DEV-RC26. The 2026-12-26 reconcile-run leftovers on databox_dev

- **Ids:** handover status of questions-for-rob (2026-12/2027-01), after Q59
- **Status:** Open question to Rob: delete them? ("All of it can be deleted on your word.")
- **Priority:** unset
- **Source says it needs:** access to databox_dev.

The reconcile runs of 2026-12-26 (the measurements behind Q55-Q59) left on databox_dev: an idmap backup in `~/lux/restore-test/rc26/idmap` (the idmap fingerprint is identical to before the runs), assertion copies in `~/lux/restore-test/rc26/a/` (the full run: 62.9M lines), and worktrees in `~/lux/restore-test/rc26/code-*`. The reference queues were cleared and refilled by the full run, as a build does; ROR's recordcache was re-mapped on main last. Nothing is left in `temp/`. Keep the idmap backup until the next build has run; the rest can go.
