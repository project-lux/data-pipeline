# Done: the reviews before 2026-12-25

Completed items from the reviews before 2026-12-25 (comment audit `CA-`, code problems `CP-`, duplication `DUP-`, structure `STRUCT-`, performance `PERF-`, determinism `DET-`, ...), as collected in `outstanding.md`: 58 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### STRUCT-A1. `WorkFiles`: one class for the phases' scratch files

- **Ids:** `STRUCT-A1` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #690 (merged 2026-12-24)

The phases' scratch-file names and their reading and writing became one class, `WorkFiles`, which an update's `WorkDir` extends.

### STRUCT-A2a. The life of a run as methods of `Runs`, `Run` and `RunRecord`

- **Ids:** `STRUCT-A2a` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #692 (merged 2026-12-24)

The run-lifecycle helpers that lived in `cli/` (`default_prefix`, `free_prefix`, `refuse_while_building`, `finish_unfinished`, the run record's constructors, the driver log) became methods in `progress.py` and `log.py`. Its second half, `DetachedRun`, is STRUCT-A2b (to do).

### STRUCT-A3. `EnvFile`: one reader of an installation's `.env`

- **Ids:** `STRUCT-A3` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #693 (merged 2026-12-25)

The `.env` readers became one class, `EnvFile`, in `lux_pipeline/environment.py`.

### STRUCT-B1. `AssertionLog`: a reconcile slice's assertion log, split from `IdentityResolver`

- **Ids:** `STRUCT-B1` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #699 (merged 2026-12-25)

A reconcile slice's sameAs assertion log was split out of `IdentityResolver` into its own class.

### STRUCT-B2. `IdmapSnapshot`: the idmap snapshot as one class

- **Ids:** `STRUCT-B2` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #691 (merged 2026-12-24)

Building, finding and opening the idmap's LMDB snapshot became one class, `IdmapSnapshot` (`storage/idmap/snapshot.py`).

### STRUCT-C1. `PortalTagger`: the portal step as one class

- **Ids:** `STRUCT-C1` (outstanding: structure review 2026-12-24, merged tasks); also part of `DUP-3.11` (`snapshot_held` gone)
- **Done:** PR #694 (merged 2026-12-25)

The portal step became one class, `PortalTagger` (`process/phases/portal.py`), which asks `IdmapSnapshot.usable_path` in place of the old `snapshot_held`. Its option (b), a `PortalManager` with visible workers, is in DUP-3.11 bullet 5 (to do).

### STRUCT-D2. Sniffer classes

- **Ids:** `STRUCT-D2` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #695 (merged 2026-12-25)

`process/utils/sniff.py` became `Content`, `StreamSniffer` and container sniffer classes. The LMDB part of `DirectorySniffer` was left for DUP-3.12 bullet 4 (to do).

### STRUCT-E1. Member mixins for artifact generators

- **Ids:** `STRUCT-E1` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #696 (merged 2026-12-25)

`GivesTables`, `GivesJudgments` and `GivesPairs`: what an artifact generator gives to a store, as mixins.

### STRUCT-E2. Store appliers

- **Ids:** `STRUCT-E2` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #697 (merged 2026-12-25)

Fixes and judgments are applied by their store readers; the mapping comparison on databox_dev was identical on 27 sources.

### STRUCT-F1. `CommandSpec` and `Option`

- **Ids:** `STRUCT-F1` (outstanding: structure review 2026-12-24, merged tasks)
- **Done:** PR #700 (merged 2026-12-25)

A command and its options became objects (`CommandSpec`, `Option`).

### DUP-1.1. The subsidiary idmap uses the parent's `get`

- **Ids:** `DUP-1.1` (outstanding: duplication list 2026-12-23, "besides 1.1, done" in DUP-3.12)
- **Done:** PR #649 (merged 2026-12-23)

The subsidiary idmap's copy of the lookup was replaced by the parent map's `get`.

### DUP-1.2. One set of file-name tables for the loader and the sniffer

- **Ids:** `DUP-1.2` (duplication list 2026-12-23)
- **Done:** PR #662 (merged 2026-12-23)

The loader and the sniffer read one set of file-name tables.

### DUP-1.5, DUP-2.5. Phase 2 of a harvest stores records as the rest of a harvest does

- **Ids:** `DUP-1.5`, `DUP-2.5` (duplication list 2026-12-23)
- **Done:** PR #663 (merged 2026-12-23)

A harvest's phase 2 stores records through the same path as the rest of the harvest.

### DUP-1.6. One `primary_name`

- **Ids:** `DUP-1.6` (duplication list 2026-12-23)
- **Done:** PR #674 (merged 2026-12-23)

The periods artifact and the place rules share one `primary_name`.

### DUP-1.10. One `MAX_KEY_BYTES`

- **Ids:** `DUP-1.10` (duplication list 2026-12-23)
- **Done:** PR #665 (merged 2026-12-23)

One `MAX_KEY_BYTES`, the LMDB store's.

### DUP-2.1. The QLever mapper is `mapper.py`

- **Ids:** `DUP-2.1` (duplication list 2026-12-23)
- **Done:** PR #664 (merged 2026-12-23)

The QLever mapper's duplicate module was folded into `sources/lux/qlever/mapper.py`.

### DUP-2.3. The reference manager's uncalled methods

- **Ids:** `DUP-2.3` (duplication list 2026-12-23)
- **Done:** PR #666 (merged 2026-12-23)

Uncalled methods of the reference manager were removed.

### DUP-2.7. The caches' unused methods

- **Ids:** `DUP-2.7` (duplication list 2026-12-23)
- **Done:** PR #667 (merged 2026-12-23)

Unused cache methods were removed.

### DUP-2.8. `load_export2` is `load_export`

- **Ids:** `DUP-2.8` (duplication list 2026-12-23)
- **Done:** PR #668 (merged 2026-12-23)

The two export loaders became one, `load_export`. (Its missing-file fault is DEV-5, to do.)

### DUP-3.1. One atomic write

- **Ids:** `DUP-3.1` (duplication list 2026-12-23)
- **Done:** PR #669 (merged 2026-12-23)

`Replacing`, `write_json` and `write_private`: one way to write a file atomically.

### DUP-3.5. One way to open a maybe-compressed file

- **Ids:** `DUP-3.5` (duplication list 2026-12-23)
- **Done:** PR #673 (merged 2026-12-23)

One opener for a file that may be compressed.

### DUP-1.4, DUP-1.7, DUP-1.8, DUP-2.9, DUP-2.10, DUP-2.12. The duplication list's small items of 2026-12-24

- **Ids:** `DUP-1.4`, `DUP-1.7`, `DUP-1.8`, `DUP-2.9`, `DUP-2.10`, `DUP-2.12` (duplication list 2026-12-23)
- **Done:** PRs #680, #681, #682, #683, #684, #685 (all merged 2026-12-24)

One rewrite rule (`PooledCache.bloat`), the timing views' shared constants, `extra_args` removed, `SheetImport.fetch` given its directory, the LC harvester removed, and `ClusterClaims.pref_order` as the one base-record order. Which PR is which id is not recorded (the working notes list the six ids and the six PRs together).

### DUP-3.2 (base). Transfers move to `process/network/`

- **Ids:** `DUP-3.2` (duplication list 2026-12-23; the base the HTTP client was to build on)
- **Done:** PR #640 (merged 2026-12-23)
- **Remaining:** the HTTP and SPARQL clients themselves (DUP-3.2, DUP-3.3, to do: #641 and #642 merged only into stacked branches and never reached `main`).

The transfers moved to `process/network/`, a module per protocol.

### CA. The comment audit of 2026-12-08: every correction not listed as to-do

- **Ids:** `CA-0.*`, `CA-1.*`, `CA-2.*`, `CA-3.*` (comment-audit-2026-12-08.md) other than the to-do entries (CA-1.5, CA-1.26, CA-2.38, CA-2.47, CA-2.49, CA-2.50, CA-2.52, CA-2.54, CA-2.79, CA-2.82, CA-2.90, CA-2.98, CA-2.132, CA-2.144, CA-2.145, CA-2.158) and CA-0.14 (declined)
- **Done:** PRs #486, #487, #488, #489, #490, #491 (merged 2026-12-09) and #495 (merged 2026-12-11)

The audit's wrong, misleading and noisy comments and docstrings were corrected; outstanding.md (2026-12-25) kept only what was left.

### CP. The code-problems list of 2026-12-09: rows not listed as to-do

- **Ids:** `CP-*` (code-problems-2026-12-09.md) other than the entries of this list; e.g. `CP-12` (MDS's row, no longer holds) and `CP-13` (FAST "never returns the record", no longer holds; see CA-2.144)
- **Done:** before 2026-12-25 (the PR that made outstanding.md lists each with its evidence; that list is not on `main`)

The rows outstanding.md did not carry were done or obsolete when it was written (301 rows of all the sorted documents were done and 55 obsolete).

### INCS-1 to INCS-6. `lux update`, steps 1 to 6 of the incremental-update specification

- **Ids:** `INCS-1` to `INCS-6` (incremental-update-spec.md, removed)
- **Done:** PRs #559, #560, #561 (merged 2026-12-21), #563, #565, #568, #571, #572 (merged 2026-12-21), #624 (merged 2026-12-23), #633 (merged 2026-12-24)

The reference graph, and `lux update`'s changes, reconcile, identify, merge, cascade and export steps, each a class; `docs/update.md` describes them. Step 7 is INCS-7 (to do).

### PERF-4.8 (part). merge-refs `claim_member`: chunked existence queries

- **Ids:** `PERF-4.8` (outstanding)
- **Done:** PR #597 (merged 2026-12-22)
- **Remaining:** no query at all (the owner worked out in `write_done_refs`): PERF-4.8, to do.

`ClusterClaims` (`process/merger.py`) asks which internal members exist in chunks (`CHUNK = 100`) and keeps the answers by YUID (`CACHE_SIZE = 20000`), in place of a query per cluster.

### PERF-4.3 (part). `reidentify`: instrumentation

- **Ids:** `PERF-4.3` (outstanding; steps 1 and 2)
- **Done:** PR #533 (merged 2026-12-18); step 2 made moot by the idmap snapshot (#530)
- **Remaining:** step 3, one walk of the record: PERF-4.3, to do.

`reidentify.collect`, `.lookup`, `.walk` and `.miss` are timed stages; merge's lookups go to the in-memory snapshot, so a larger idmap cache no longer matters.

### BCR-1 / DET-1 / PERF-4.5 (part). References claimed nearest first, once each; shorter distances re-queued

- **Ids:** `BCR-1`, `DET-1`, `PERF-4.5` (outstanding)
- **Done:** PR #544 (merged 2026-12-20), PR #545 (merged 2026-12-20)
- **Remaining:** whether order can still change the set of references (BCR-1 / DET-1); the claim-size tuning and the collector's probes (PERF-4.5): to do.

Claims go through a `(dist, uri)` index from where the process's last claim ended (`ReferenceMap.popitems`), a done reference found again nearer is re-queued (`requeued_shorter`), and claimed rows are marked until done so none is claimed twice; `done_refs` is written a claim at a time, replacing the per-reference `did_ref` round trip.

### DUP-3.11 (part). An update's work files, the strict member lookup, `is_token`

- **Ids:** `DUP-3.11` (outstanding)
- **Done:** PR #633 (merged 2026-12-24), PR #690 (merged 2026-12-24), PR #694 (merged 2026-12-25), PR #603 (merged 2026-12-22)
- **Remaining:** bullets 1 to 5 (the run label, `RecordPhaseManager`, `TaskManager` helpers, `live_members`, the portal): to do.

`UpdateWork` exists as `process/update/work.py` `WorkDir(WorkFiles)` (the file names, `read` / `write`, `merge_list`, `deleted_clusters`, `label`); `CHANGES_FILE` left `reconcile_task.py`; the strict chunked lookup is `UpdateStep.yuids_of` / `members_of`; `snapshot_held` is gone; `AbstractIdmap.is_token` exists.

### DUP-3.9 (part). Component, settings, record-kind and index tables; one typed-key rule

- **Ids:** `DUP-3.9` (outstanding)
- **Done:** PRs #643, #645, #646, #647 (merged 2026-12-23); `AbstractIdmap._typed_key` with PR #603 (merged 2026-12-22) and #704 (merged 2026-12-25)
- **Remaining:** the internal-namespace tuple, the record-class table, the identifier-kind helper, `should_merge`, `RELATIONS`: DUP-3.9, to do.

`config_schema.COMPONENTS`, `SETTINGS` (with `Config.settle_settings`), `RECORDS` and the index table; the "is this key typed" rule is one `AbstractIdmap._typed_key`, called by the Postgres, filesystem and subsidiary maps.

### CA-2.79 (part). `process/merger.py`: commented prints and a stale FIXME

- **Ids:** `CA-2.79` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the dead try/except after `except: raise` (CA-2.79 / CP-20, to do).

The commented prints and the stale FIXME in `merger.py` were removed.

### CA-2.47 / CA-2.54 (part). Module docstrings of the phase files

- **Ids:** `CA-2.47`, `CA-2.54` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the comment lines inside the verbatim loops (CP-38, to do).

The module docstrings of `phases/reconcile.py`, `merge.py` and `identify.py` and `select_sources`' docstring name `ReconcileManager`, `MergeManager`, `lux identify` and the `lux` options instead of the retired scripts.

### CA-1.4 / CP-29 (part). `IdentityResolver`'s in-memory methods say they are references

- **Ids:** `CA-1.4`, `CP-29` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** keep them in the tests or delete them (DUP-2.6 / CP-29, to do).

`fetch_prior` and `apply_assignments` say "In-memory reference for the streaming path; not called by the pipeline."

### PERF-3.13 (part). databox_dev's leftover cache tables dropped

- **Ids:** `PERF-3.13` (outstanding)
- **Done:** by hand with SQL on databox_dev, 2026-12-18 (about 347 GB); no PR
- **Remaining:** production's tables, and whether `lux pg-maintain` should do it (PERF-3.13, to do).

The tables of the caches removed in #525-#527 were dropped on databox_dev.

### CA-1.26 / CP-11 / CP-14 / CP-15 / CP-16 (part). Dormant source modules marked "Not configured"

- **Ids:** `CA-1.26`, `CP-11`, `CP-14`, `CP-15`, `CP-16`, `CA-2.144`, `CA-2.158` (arches part) (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** two modules unmarked (CA-1.26); delete or fix each package (DUP-2.2, CP-11, CP-14, CP-15, CP-16); FAST's marks give a false reason (CA-2.144): to do.

A module docstring of artic, ashmol, mds, ethan, snac, nomisma (fetcher), homosaurus, yale/arches, isni, fast and the JSON-LD `BnfMapper` says "Not configured" (and "not runnable" where it cannot run).

### CA-2.132 (part). `wikidata/mapper.py`: commented rows, prints and stale notes

- **Ids:** `CA-2.132` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the `if 0:` block (CA-2.132 / CP-32, to do).

76 lines went: the commented PREF_MAP rows, the precision print, the language list, the "Don't show residences" block, the gender print and the transform header notes.

### CA-2.158 (part). Library and IPCH mapper leftovers

- **Ids:** `CA-2.158` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** yuag's `if False:` block (CA-2.158 / CP-33, to do).

`yale/library/mapper.py`'s "SBX testing" block and `yale/ipch/mapper.py`'s "Do any messing around here" were removed.

### CA-2.90 (part). `process/base/mapper.py`'s vague FIXMEs

- **Ids:** `CA-2.90` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the unreachable "fix_links killed record" log (CA-2.90 / CP-23, to do).

The FIXMEs at the top of the base mapper were removed.

### CA-2.98 (part). Commented-out blocks in the acquirer, index loader and reconciler

- **Ids:** `CA-2.98` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the `get_keys_like` stub (CA-2.98 / CP-25, to do).

The commented-out blocks in `process/base/acquirer.py`, `index_loader.py` and `reconciler.py` were removed.

### CA-2.82 (part). The collector's and `mapper_utils`' prints and banner

- **Ids:** `CA-2.82` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** `xpath_ops.py`'s `__main__` demonstration (CA-2.82 / CP-31, to do).

The collector's commented prints and `mapper_utils`' "ABANDON ALL HOPE" banner and prints were removed.

### CA-1.5 (part). `Mapper.extract_index_data`'s docstring

- **Ids:** `CA-1.5` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** the docstring is stale again, and the hook is dead (CA-1.5 / IN1, to do).

The audit's sentence was written into the docstring.

### CA-2.145 (part). LC and ORCID mapper prints and changelogs

- **Ids:** `CA-2.145` (outstanding)
- **Done:** PR #495 (merged 2026-12-11); `lc/harvester.py` deleted by PR #684 (merged 2026-12-24)
- **Remaining:** one question comment in `lc/mapper.py` (CA-2.145, to do).

The commented prints, the "Three separate bugs" changelog, `lc/loader.py`'s `# idt =`, and `orcid/mapper.py`'s changelog and `# return make_datetime` were removed.

### DEV-14 (part). Pleiades: one worker reads the places graph; pleiades disabled

- **Ids:** `DEV-14` (outstanding)
- **Done:** pipeline-configs #58 and #59 (merged 2026-12-15)
- **Remaining:** streaming the `graph` / `dict` / `array` containers, or accepting one 10 GB worker; the Postgres OOM drop-in on databox_dev (DEV-14, to do).

pleiades' places entry got `"slice": "files"` (one worker reads the file), and pleiades was disabled "until its loader streams the graph" (Rob).

### TODO-1 (part). `ils_ycba_links` and `periods_by_name` made by the pipeline; `llm_matches` became `ai_links`

- **Ids:** `TODO-1` (outstanding)
- **Done:** PR #476 (merged 2026-12-07), PR #473 (merged 2026-12-04); `ai_links` with pipeline-configs #62 (merged 2026-12-16)
- **Remaining:** what an outside installation with no chai access does about `ai_links` (TODO-1, to do).

`ils_ycba_links` is a download (`TableDownload`), `periods_by_name` is generated from the ils and lcsh datacaches, and `llm_matches` became `ai_links`, read from chai-engine's Postgres or a JSONL dump; no artifact record copies a hand-made `data_dir` file.

### TODO-2 (part). An export of the curators' sheet can be read instead of the sheet

- **Ids:** `TODO-2` (outstanding)
- **Done:** PR #506 (merged 2026-12-14)
- **Remaining:** whether a build may run with neither credentials nor an export (TODO-2, to do).

`lux artifact --type google_sheets --read <workbook.xlsx or directory of CSVs>` installs an export; the build's artifacts phase then carries on with that copy when it cannot fetch the sheet.

### AIA-B3 (part). The `ClassOverride` processor

- **Ids:** `AIA-B3`, `ARTDOC-5` (class-judgments part) (outstanding)
- **Done:** PR #523 (merged 2026-12-16)
- **Remaining:** the pipeline-configs record, when chai has the task (AIA-B3, to do).

`artifacts/ai_classes.py` `ClassOverride` turns `class_override` values into entity judgments, a member of `entity_judgments`.

### DF-5. Files that exist only because someone made them: the disaster-recovery gap

- **Ids:** `DF-5` (outstanding)
- **Done:** the artifacts work, PRs #412 (merged 2026-11-18) to #484 (merged 2026-12-08), among them #434 (merged 2026-12-02); `lux testinstall`'s artifact check
- **Remaining:** `yuid_personname.lmdb` (ARTDOC-7) and `lib_enhance_places.json` (ARTDOC-6), to do; the credentials (`~/.lux/google-token.json` or a service account key, the chai connection string, the Wikidata bot password) are made by hand by design.

Of the about 17 hand-made files of 2026-11-18, every one a build reads is now generated, downloaded, a sheet tab or package data (pipeline-configs' only `from` copies are `package:` paths), and `lux testinstall` reports an unmade artifact.

### WS-2 (part). Mapping warnings as `maps` events

- **Ids:** `WS-2` (outstanding); also `WS-1` and `WS-3` (the warning survey's other two built candidates, `identity` and `exports`)
- **Done:** PR #518 (merged 2026-12-15)
- **Remaining:** `sources/yale/library/mapper.py`'s "Failed to remove" warning (WS-2, to do).

The event kinds `identity`, `maps` and `exports` were built, and every other row of the survey's `maps` table is an `event("maps", ...)`.

### DUP-3.8 (part). Run-lifecycle helpers in `progress.py`; `cli/_services.py` gone

- **Ids:** `DUP-3.8` (outstanding)
- **Done:** PR #692 (merged 2026-12-24), PR #702 (merged 2026-12-25)
- **Remaining:** the detached run (STRUCT-A2b), the web's fake `Namespace`s and `cli` imports, the web streaming, artifact rows, the smaller repeats (DUP-3.8, to do).

`refuse_while_building`, `finish_file`, `free_prefix` and the rest are methods in `progress.py`; `PostgresStorage.connection_settings` / `cache_defaults` are read through `storage/postgres/server.py` `PostgresServer` by `lux initialize`, `lux testinstall` and the web dashboard.

### DUP-3.7 (part). Command facts as handler attributes

- **Ids:** `DUP-3.7` (outstanding)
- **Done:** PR #698 (merged 2026-12-25)
- **Remaining:** four repeats (the summary-or-fail block, `--type` splitting, y/N prompts, Rich tables): DUP-3.7, to do.

`group` + `position`, `runnable`, `confirms`, `hidden`, `needs_installation`, `guarded` (the base adds `--force` and the build guard), `read_configs()`, `help.global_options()` from the parser, and `runner.PHASES` from the handlers' `group`.

### CA-2.38 (part). Retired script names in most `cli/` usage texts

- **Ids:** `CA-2.38` (outstanding)
- **Done:** PR #495 (merged 2026-12-11)
- **Remaining:** `cli/export.py`'s "Replaces ..." paragraph, and Rob's word on the same kind of line in other modules (CA-2.38, to do).

`identify.py`, `merge.py`'s `--all` wording, `reconcile.py`, `viz.py`, `backup.py`, `_background.py` and `initialize.py` no longer name retired scripts or item numbers at the audited places.

### TODO-15 (part). `manage-data.py`, the `run-*.py` scripts and the shell wrappers deleted

- **Ids:** `TODO-15` (outstanding; to-do.txt E.15, "Item 33")
- **Done:** PR #494 (merged 2026-12-09)
- **Remaining:** `checkDataUpdates.py`, `fix-place-cycles.py` (+ `place-cycle-fixes.json`), `populate-timestamps.py`, `requirements.txt` (TODO-15, to do).

The scripts `lux` replaced were deleted.

### DUP-4.1 (part). Every configured source loads through the loader DSL; GeoNames compared

- **Ids:** `DUP-4.1` (outstanding)
- **Done:** PRs #650, #651, #652, #653, #654, #655, #656 (landed on `main` by #657, merged 2026-12-23); GeoNames compared on databox_dev: identical on 13.5M records
- **Remaining:** read `day9.log` (ORCID, a Wikidata sample); the full Wikidata and VIAF loads compared and timed (DUP-4.1, to do).

GeoNames, LC, ORCID, VIAF and Wikidata load through the DSL; `Loader.load`, the `get_identifier_*` and `filter_line` hooks, `start_progress`, `reads_own_files`, `dump_type`, `uses_dsl`, `YulLoader.load` and the three-way dispatch are gone; `GnLoader` calls `GnMapper.place_from_columns`.

### DUP-4.3 (part). Mapper helpers

- **Ids:** `DUP-4.3` (outstanding)
- **Done:** PRs #658, #659, #660, #661 (merged 2026-12-23)
- **Remaining:** the before-and-after mapping comparison (DUP-4.3, to do).

`Mapper.time_span` and `Mapper.dated_event`, `WdMapper.time_span`, `Mapper.parse_xml` with `XML_ROOT`, `UnitMapper` for the Yale units, `LcMapper.graph_root`. Dropped by Rob (2026-12-23): the `JsonLdMapper` base, the SKOS label helper, the list idiom.

### INCS-7a (part). The equivalent-order churn fixed; the baseline hashed

- **Ids:** `INCS-7a` (outstanding)
- **Done:** PR #636 (merged 2026-12-23), PR #637 (merged 2026-12-23); baseline hashed on databox_dev (`~/lux/spike/churn/build-2026-12-21.tsv`, 44,213,626 records)
- **Remaining:** the comparison of two builds that both have #636, and the decision it informs (INCS-7a, to do).

1.8M of 44.2M records differed between builds only in the order of `equivalent`; `Reidentifier._cap_equivs` now always sorts, and an update keeps the base record in its merged record's equivalents.

### PERF-2.1 (part). Host and Postgres cpu in every timing file; settings answered

- **Ids:** `PERF-2.1` (outstanding)
- **Done:** PR #345 (merged 2026-11-02) and later timing work (#533, merged 2026-12-18)
- **Remaining:** `pg_stat_statements` and sampled `pg_stat_activity` for a build on the current code (PERF-2.1, to do).

The python/postgres cpu split and iowait (`HostCpu`, `process/utils/host.py`) and the `acquire.*` sub-stages are in every timing report; `synchronous_commit` is `off` on the server; `all_refs` dead tuples during reconcile were measured (0.2%).

### PERF-4.9 / PERF-4.13 (part). The worker count is one setting

- **Ids:** `PERF-4.9`, `PERF-4.13` (outstanding; §4.13 obsolete)
- **Done:** PR #441 (merged 2026-12-02); the shell scripts deleted by PR #494 (merged 2026-12-09)
- **Remaining:** a production build at 32 workers (PERF-4.9, to do).

`LUX_MAX_WORKERS` ("Default: the cores less three") is read by every parallel phase; the 21 shell-script sites are gone with the scripts.

### DUP-3.2. One HTTP client

- **Ids:** `DUP-3.2` (outstanding)
- **Done:** PR #756 (merged 2027-01-02): #641 and #642 ported onto main

`HttpClient` and `SparqlClient` in `process/network/`: one session, timeout, retry and User-Agent for every HTTP and SPARQL call. `Fetcher`, `HarvestProtocol`, `WikidataApi`, `QleverClient` and the artifact generators ask through them. SEC6's retry waits moved into the client. #641 and #642 had been merged on 2026-12-23 into their stacked base branches only, and #657 missed them. The security items meant to land with it are still to do, each now a change in the client: SEC14, SEC18, SEC19, SEC20, and SEC38's fetcher sites.
