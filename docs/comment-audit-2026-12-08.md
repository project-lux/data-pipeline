# Comment and docstring audit: `lux_pipeline/` (2026-12-08)

Scope: every `.py` file under `lux_pipeline/` (267 files, about 66k lines), plus the web templates' prose. `tests/`, `scripts/` and `manage-data.py` were not audited.

Method: eight read-only auditors each covered one slice. They checked each claim against the code, argparse, configuration keys, tests and pipeline-configs. Anything marked **[verified]** I then re-read in the code myself.

Statuses: **Wrong** (stale or contradicts the code), **Misleading** (true in part, but could push an agent the wrong way), **Noisy** (adds nothing). Accurate comments are not listed; the slices found about 1,400 of them, and the rationale comments are in good shape: the verbatim loops, determinism, presence/`missing_since`, the deadlock and deferral notes, and the post_mapping order.

---

## 0. Code bugs the audit found

These need code fixes. Fixing the comment alone would hide them.

| Where | Bug | Impact |
|---|---|---|
| `cli/clear.py:78`, `cli/restore.py:150` **[verified]** | The `--force` guard tests the literal name `"idmap"`. The configured idmap is `cfgs.idmap_name` (`idmap_sam` on the build server). | `lux clear --map idmap_sam` empties the live identity map without asking. |
| `cli/pg_tune.py:46` **[verified]** | Reads `map_stores["idmap"]`, not `cfgs.idmap_name`. | `shared_buffers` is sized from the wrong table. |
| `storage/idmap/postgres.py:1143` **[verified]** | `COVERING_YUID_INDEX = "idmap_yuid_uri_idx"`, but tables create `{table}_yuid_uri_idx` (L223). | On `idmap_sam`, `ensure_covering_indexes` checks the wrong name. If an `idmap_yuid_uri_idx` exists on another table, the create is skipped and `{table}_yuid_idx` can be dropped. Check the live database. |
| `storage/pg_tune.py:1055-1056` | The no-database fallback index names include `{tbl}_yuid_idx`. | A wrong index name in the report. |
| `process/merger.py:411` **[verified]** | `merge_person` calls `merge_actor(rec, merge, skip, msource)`; the signature is `(rec, merge, msource, skip)` (L362). `merge_group` (L421) is right. | Person merges get `skip` and `msource` swapped. |
| `process/base/mapper.py:162-193` **[verified]** | The `else:` that belongs to the century-range `if` sets `dates = content`, overwriting the comma and single-century results. | Only "Nth century - Mth century" dates survive the parse. |
| `process/reconciler.py:43` **[verified]** | `self.configs` should be `self.config`. | AttributeError whenever `global_reconciler` is None. |
| `records.py:95-111` **[verified]** | `_split` claims to match `Config.split_uri`, but it has no `match_at_start` check and recurses into another source's wrapped URI. | `lux show` and the web records page resolve URIs the pipeline refuses. This is the security-motivated rule. |
| `sources/lc/mapper.py:306,331` and `lc/index_loader.py:72,104` **[verified]** | `sawwd` is never set True, so `if sawwd == False or len(eqs) < 4` is always true. | Every non-BnF closeMatch is added as an equivalent. Relevant to the closeMatch crawl. |
| `sources/wikidata/reconciler.py:50-52`, `sources/oclc/reconciler.py:72-74` **[verified]** | The `elif "wikidata.org/"` pairs with `if key in id_index`, not with the namespace test. | `truth` is never set, so the conflict-check branches never run. |
| `sources/oclc/loader.py:28,48` **[verified]** | Opened `"rt"`, then `l.decode("utf-8")` is called on a `str`. | `ViafLoader.load()` fails on its first line. |
| `sources/oclc/loader.py:64` | DNB/BnF are skipped "processed via @nsid above", but this loader has no @nsid handling. | `viaf_equivs` has no `dnb:`/`bnf:` keys, which `ViafReconciler` looks up. |
| `sources/lc/loader.py:192-200` | Exact external authorities are written as `madsrdf:hasCloseExternalAuthority`. | Exact and close become indistinguishable downstream. |
| `sources/lux/final/mapper.py:246-256` **[verified]** | `self.llm_label_person_names` is never set; a bare `except` hides the AttributeError. | The label fallback always yields `{}`; `label_personname.lmdb` is written but never opened. |
| `sources/wikidata/base.py:40,77,84,110` | Mismatches between `NAMESPACE_PREFIXES`, `PREF_MAP` and `EQUIVALENT_URIS`: `lcmp`/`lcpm`, the NSF path, and ringgold with no P3500. | Those three lookups never hit. |
| `sources/getty/mapper.py:152` | Rejects any year `> 2025`. | 2026 dates are dropped. |
| `sources/fast/loader.py:85` | The "skip deleted" `continue` is inside the inner loop. | Deleted records are stored. FAST is unconfigured. |
| `sources/pleiades/mapper.py:212` | `transform` calls a missing `parse_concept`. | Pleiades place-type records cannot be mapped (a known gap). |
| `process/utils/mapper_utils.py:45` | Typo `"dissoved_by"`. | Group dissolution timespans are never validated. |
| `sources/snac/mapper.py:81`, `gbif/fetcher.py:19`, `geonames/fetcher.py:9`, `dnb/mapper.py:143` | `birth`/`death` instead of `born`/`died`; an undefined `rec`; `allow_network` is never read; `occ = occ` is a no-op. | Small, mostly in dormant sources. Not verified. |
| `process/update_manager.py:25` | `pending_deletes.jsonl` has no consumer: `run-process-deletes.py` is gone. | Harvest deletes accumulate unprocessed. |
| `web/api/config.py:28-33` | `GROUPS` has no `artifact` or `rule` group. | Valid records show under "Unreadable or unknown" on `/config`. |

---

## 1. Misleading guidance (highest risk for an agent)

- **`artifacts/pairs.py:302-308`** **[verified]**: the `NtPairs` example maps `skos#closeMatch` to sameAs, the setting behind the 2026-12-07 crawl.
  - Replace with: `"relations": {"http://www.w3.org/2004/02/skos/core#exactMatch": "sameAs"}}`
  - Add: `Only exactMatch: closeMatch is not transitive, and as sameAs it chains unrelated records into one cluster.`
- **`process/reference_manager.py:497-507` `manage_identifiers`**: an uncalled method that writes the idmap. Its comment invites calling it after reconcile, which would break identify's determinism.
  - Add `"""Superseded by the assertion log + identify; not called. Reconcile must not write the idmap."""`, or delete the method.
- **`process/reidentifier.py:76-78, 284-288`**: says "the idmap is read-only outside run-identify.py". That is false: `UpdateManager.process_change` deletes members (update_manager.py:109).
  - → `Only sound because nothing writes the idmap during merge (identify writes it; harvest deletes in UpdateManager.process_change remove members). Do not reuse the batch in a phase that mints.`
- **`process/identity_resolver.py:531-537`**: `apply_assignments` and `fetch_prior` are described as live, with a Redis layout; nothing calls them.
  - → `In-memory reference for _apply_stream; not called by the pipeline.`
- **`process/base/mapper.py:240-247` and `process/base/loader.py:978-980`**: the `extract_index_data` TSVs are said to be read by the index loader. Nothing reads them, and no mapper implements the hook.
  - → `Nothing reads these files yet; wikidata/viaf still write their own equivs CSVs.`
- **`process/base/mapper.py:136-141`, `sources/lux/marklogic/mapper.py:19-21`, `sources/lux/qlever/mapper2.py:178`**: `make_export_filename` is called only by tests; `export.py` names its own files.
  - → `Not called by the export phase; kept for tests.`, or remove all three.
- **`sources/getty/fetcher.py:15-16`**: says replaced ids are "not asked for here", but `fetch` still follows `dcterms:isReplacedBy` (L33-62).
  - → `References to replaced ids are renamed at mapping time by the getty_replacement_uris judgments; the isReplacedBy fallback below still follows a replacement for an id fetch() is asked for.`
  - `CLAUDE.md` says the same wrong thing.
- **`sources/lux/qlever/mapper.py`** (whole module): a second `QleverMapper` that nothing imports; `export.py` uses `mapper2`.
  - Add the docstring `Superseded by mapper2.QleverMapper; not imported anywhere`, or delete the module.
- **`sources/wikimedia/fetcher.py:7`** **[verified]**: `# Just allow it always…` sits above `self.enabled = False`.
  - → `# Disabled: the commonswiki dump (WmLoader) is the only licence source`
- **`sources/lux/final/mapper.py:848-849`**: claims a cycle check that is commented out.
  - → `# A Place's only parent is dropped unless that parent has an external authority equivalent (WOF, GeoNames, Wikidata, Getty, LoC, VIAF); no cycle check here`
- **`sources/yale/ycba/mapper.py:25`** **[verified]**: the comment is copied from L17 and describes the opposite direction.
  - → `# Prevent merging YCBA object/work records into Wikidata records`
- **`sources/yale/library/downloader.py:1-4`**: `get_urls` returning `[]` also swallows the `s3`/`rsync`/`input_files` keys.
  - Append: `It also discards any s3/rsync/input_files keys: to have lux download sync the dump, drop downloaderClass and give the source an "s3" entry.`
- **`cli/artifact.py:18-19`, `cli/testinstall.py:229-231`, `config_schema.py:208-209`**: say "lux build refuses to start on an error". With the artifacts phase, it refuses only on errors that remaking cannot mend (`cannot_make`).
  - → `lux build remakes stale ones in its artifacts phase and refuses to start only on an error making cannot mend`
- **`runtime.py:216-218`**: "the only place that touches handlers". `_handler.ensure_driver_log`, `_task_manager.make_file_handler` and `log.send_timing_to` also attach handlers.
  - → `Replaces the console handler only; driver.log, each worker's file and the timing file are attached elsewhere.`
- **`web/__init__.py:5-7`**: "nothing of substance is implemented here". `runner.py`, `security.py` and `api/runs.py` hold real logic.
  - → `...what is the web's own is the runner (web/runner.py), the request checks (web/security.py) and presentation.`
- **`config_store.py:213-215`**: says the store's `json_schema` "overrides" the catalogue schema. It adds to it (L251-254).
  - → `checks against the catalogue's JSON Schema, plus the store's own json_schema when it names one`
- **`storage/idmap/postgres.py:673-678`**: justifies the estimated `__len__` by `Mapper.__init__`, which no longer calls it. An agent might "fix" it back to an exact count.
  - → `Callers want a truthiness test or a rough size (testinstall, initialize, counts); an exact count of ~97M rows is a 7.5s scan, the catalog estimate 3ms.`
- **`storage/idmap/postgres.py:1511-1513`**: says the reference maps have their own pool. They share the idmap's connection unless `synchronous_commit` needs turning off (`_refs_connection`, L183-190).
- **`storage/idmap/postgres.py:1826-1830`**: "autovacuum never analyses it". `REF_STORAGE` sets `autovacuum_analyze_scale_factor = 0.05`.
  - → `reltuples is no use here: only as fresh as the last ANALYZE, and this queue fills and drains within a phase.`
- **`storage/idmap/lmdb.py:378-381`**: says MDB_APPEND "corrupts rather than raising". It returns False instead (tested; `distribution.py:352` relies on that).
  - → `MDB_APPEND refuses (put returns False) any key not above the highest, so it suits only a load into an empty store; update() writes into populated ones.`
- **`storage/idmap/subsidiary.py:205-208`**: the `copyUpdateToken` docstring predates `missing_since`. `docs/subsidiary-idmap.md:39` repeats it.
  - → `register a copied YUID under this build's token when the master says it is current (default true): one has_update_token_multi call per hydrated batch; missing_since is not copied, so a hydrated YUID always reads as current here.`
- **`storage/idmap/subsidiary.py:704-705`**: the refusal message says "holds only what has diverged". It holds every hydrated class.
- **`storage/cache/abstract.py:10-13`**: "on any backend". `RedisDataCache` doesn't inherit `AbstractCache`.
  - → `...on any backend built on AbstractCache (PooledCache, FsCache; the unused RedisDataCache is not).`
- **`cli/identify.py:10-11`**: "Run it from the directory reconcile ran in". The assertions are in `temp_dir`; only `identity_conflicts.jsonl` goes to the cwd.
  - → `It reads the assertions under temp_dir, so it may run from any directory; refused conflicts go to identity_conflicts.jsonl in the current directory.`
- **Unrunnable modules with confident docstrings.** These are `japan/loader.py` (`requests` not imported), `yale/arches/harvester.py` (defines nothing), `artic/*` (personal paths run at import), `storage/marklogic/ml_lexer.py` (undefined names, imported by nothing), `getty/harvester.py` `GettyHarvester2`, FAST and the JSON-LD `BnfMapper`.
  - Mark each `Not configured; not runnable`, or delete it.
- **Dormant sources** with no live configuration: artic, japan, mds, ashmol, ethan, snac, nomisma, homosaurus, arches, isni and fast. None says so. Add one line to each module docstring.

---

## 2. Per-file findings

### Core (`lux_pipeline/*.py`)
- `config_schema.py:17-18` | Wrong | points at the deleted `refactor_docs/42` | `# What Config.handle_config_record accepts.`
- `config_schema.py:127` | Wrong | the `web` key is `planned=True` "item W06", so the config page shows a "planned" badge | `_k("dict", "lux serve settings (host, port); --host/--port win.")` (drop `planned`)
- `config_schema.py:185-186` | Wrong | the `datacacheClass` default for config is ConfigCache, not FsCache (config.py:1147) | `default="lux_pipeline.config_store.ConfigCache"`
- `config_schema.py:102-104` | Wrong | the OAuth token is in `~/.lux`, not `data_dir` | `...instead of the OAuth token in ~/.lux...`
- `config_schema.py:138,140,143` | Wrong | `connect`, `change_types` and `export_path` are never read from a record | `unused=True`, `"Not read."`
- `config_schema.py:61-64` | Misleading | "problems logged as warnings": `lux config` and the web refuse errors | `the pipeline's own writes log problems; lux config and the web UI refuse errors`
- `config_schema.py:9-12` | Noisy | "the build machine's copies" were retired 2026-12-01 | `Written from the live configuration (pipeline-configs)...`
- `records.py:22` | Wrong | `refactor_docs/42` | `Keys, as the pipeline writes them:`
- `records.py:95-97` | Wrong | see §0 | fix the code, or say it differs from `split_uri`
- `runtime.py:178-179` | Wrong | "exactly as the run-*.py scripts do" | `instantiate=True also calls get_idmap(), cache_globals() and instantiate_all() (what every worker needs).`
- `config.py:578` | Wrong | `"base" (today's name)`: live is `system` | `# Machine-specific settings live in a "system" record, else (older installations) "base".`
- `config.py:501-504, 682-683` | Wrong | `caches` called "today's shape": live uses `default` records | `a legacy "caches" record when no default record exists`
- `config.py:647-649` | Wrong | "postgres, redis and the controlling process" | drop `redis`
- `config.py:1037-1040, 1356-1359` | Noisy | commented prints; a no-op `try/except: raise` | [REMOVE]
- `config.py:131, 522, 713` | Noisy | "(item 34/35)" | drop
- `config.py:1058` (error text) | Wrong | "No idmap set in config/base.json" | `No idmap: set idmap_name in the system record or LUX_IDMAP_NAME`
- `progress.py:18-21, 31, 592-593` | Wrong | `*_parallel.sh` loop / shell wrapper | `one lux --my-worker slice per process`
- `progress.py:400` | Noisy | `latest_prefix` "most recently updated build" (any run) | `The prefix of the run whose worker status file was updated last under log_dir, or None.`

### `rules/`: no findings.

### `web/`
- `web/__init__.py:1` | Wrong | `(webui_docs/)` | `The LUX pipeline's web UI, served by lux serve (docs/web.md).`
- `web/api/maintenance.py:5-7` | Wrong | "W10's launcher will run them" | `The actions that change tables are lux pg-maintain runs, started from its command form (the page links each); nothing here writes.`
- `web/api/dashboard.py:27` | Wrong | "(and run-all.sh)" | drop
- `web/app.py:7-8` | Noisy | "Later items add their area here" | `A new area adds one line here.`

### `cli/`
- `clear.py:8,48,55`, `restore.py:4,14`, `pg_tune.py:41-45,71` | Misleading | promise the configured idmap; see §0 | fix the code
- `clear.py:38-39`, `counts.py:13-15`, `list.py:35-37` | Noisy | an orphaned `source_indexes` comment in three places | [REMOVE]
- `load.py:14-16, 48-49` | Wrong | `--file-type` precedence is given, then sniffed, then configured (loader.py:1101-1124) | `(otherwise one guessed from the content, else the configured file's)`
- `_handler.py:11-13` | Wrong | "Items 06 and 07... until a command overrides make_manager" | `CommandHandler is for the phase commands: it resolves the sources, builds the command's manager (make_manager) and runs it under an engine with the console view watching.`
- `_handler.py:340, 387` | Wrong | "item 07", "not ported yet" | `Every worker command overrides this.` / remove the fallback
- `_handler.py:147-150` | Wrong | legacy runs "cannot be seen" | `Only lux runs write status files...`
- `_view.py:3` | Wrong | "the only place the pipeline touches Rich" (six modules import it) | `BuildView is the console view of a run (Rich); nothing under process/ or storage/ imports Rich.`
- `_view.py:8` | Wrong | `*_parallel.sh` loop | `by a shell loop of lux --my-worker slices`
- `build.py:20` | Wrong | sheets "load its same/different pairs" | `sheets     lux sheets: make the google_sheets artifact and the stores compiled from it`
- `testinstall.py:6-17` | Wrong | the artifacts check is last, not pg-tune; WARN is left out | see the replacement in the cli report
- `interactive.py:7-8` | Wrong | `ref_mgr` "reads getty_replacement_uris.json" | `...built on first call because it opens the reference maps`
- `entry.py:53`, `help.py:24` | Wrong | `--max-workers` default "max_workers in the base config" | `default: LUX_MAX_WORKERS or the system record's max_workers, else cpus - 3`
- `validate.py:23-24, 49` | Wrong | `--strict` also exits 1 on unvalidatable records | `exits 1 when any record is invalid or has no schema`
- `config.py:33-35` | Wrong | omits `revert` from the actions that refuse | add `revert`
- `timing_report.py:10,12,40-41`, `_timing_view.py:4-5` | Wrong | "the root timing-report.py" | `plain text, for logs and diffs`
- `identify.py:6`, `merge.py:39-40`, `reconcile.py:46-47`, `export.py:3,5-7`, `viz.py:17`, `backup.py:4`, `_background.py:17-18`, `initialize.py:36-37` | Noisy | retired script names and item numbers in usage text | drop the script column or the item number

### `artifacts/`
- `pairs.py:302-308` | Misleading | closeMatch example; see §1
- `pairs.py:4-5` | Wrong | header skip: it is skipped when *neither* cell is a URI | `a first line neither of whose first two cells is a URI (a header) skipped`
- `pairs.py:11-14` | Misleading | "copies the file" reads as SparqlPairs | `Making a PairFile copies the file...`
- `sheets.py:20-22` | Wrong | credentials "stay in data_dir" | `read as the service account LUX_GOOGLE_SERVICE_ACCOUNT names, else ~/.lux/google-credentials.json / google-token.json (old data_dir copies only when ~/.lux has none)`
- `stores.py:16-18` | Wrong | the judgment shape leaves out `via` | add `"via": [URIs a chain passed through]`
- `periods.py:3` | Wrong | docs/artifacts.md has no "Periods" section | `(docs/artifacts.md, "Record rules")`
- `places.py:129-131` | Misleading | example `sources` are missing lcsh and wikidata | `["ils", "lcnaf", "lcsh", "wikidata"]`
- `cache.py:71-73` | Noisy | comment above `LMDB_SUFFIX` describes `LMDB_SUBDIR` | move it

### `process/phases/`, `process/tasks/`
- `phases/reconcile.py:7-8,12-13,318-319,403-404`, `phases/merge.py:8-10`, `phases/export.py:10-12`, `phases/identify.py:10-11,36` | Wrong | "the legacy script calls these", "run-identify.py" | name `ReconcileManager` / `MergeManager` / `ExportManager` / `lux identify`
- `phases/{reconcile:203-205, merge:211-212, export:88-89}` | Wrong | `*_is_done` flags "the shell orchestration waits for" | `...that the retired shell orchestration waited for; nothing in lux reads it.`
- `phases/merge.py:321-323` | Misleading | "the insert_time guard above": no such guard is left | `(an insert_time comparison used to decide this, a race between slices): only the lexicographically smallest...`
- `phases/merge.py:442` | Wrong | "equivs is a redis set" | `# equivs is a set; sort so...`
- `phases/merge.py:237` | Noisy | "enable AAT memory cache": it is the idmap's | `# merge only reads the idmap, so its memory cache stays accurate`
- `phases/merge.py:481,483` | Noisy | commented-out code | [REMOVE]
- `phases/export.py:56-58` | Wrong | LUX_EXPORT_GZIP is read by ExportManager now | `# the default; ExportManager reads LUX_EXPORT_GZIP over it`
- `phases/reconcile.py:35,41,44,288-290` | Noisy | script flags; "run-merge sets it" | `lux reconcile --source all` / `merge_batch.prefetched sets it`
- `tasks/_task_manager.py:112-118` | Wrong | "Legacy code still prints its progress" | see the replacement in the tasks report
- `tasks/_task_manager.py:335-336` | Wrong | NullEngine "run by a shell loop" | `One worker, this process: --my-worker i --max-workers N, tests, debugging.`
- `tasks/merge_task.py:26` | Wrong | post-build-portal.py | `tagging the portals is lux portal (lux build's portal phase)`
- `tasks/export_task.py:316-321` | Noisy | `clear_stale` doesn't mention removing `<store>.runs/` | add it
- `tasks/harvest_task.py:18`, `tasks/load_task.py:8-9`, `tasks/{reconcile:26-27, download:4, index_load:9}` | Noisy | `harvest_parallel.sh`, "main's", item numbers | drop

### `process/*.py`, `process/utils/`
- `identity_resolver.py:14, 25-26, 102-104, 199-209, 578-580, 1103-1105` | Wrong | run-identify / run-reconcile / "redis idmap" / timing-report.py | name `phases/identify`, `reconcile_slice`, `assign_bulk`, `lux timing-report`; add the presence step
- `identity_resolver.py:119-126` | Misleading | the class "docstring" is placed after the attributes and describes only the writer | move it to the top; describe both roles
- `identity_resolver.py:304-306` | Wrong | "pass prefix_in": there is no such parameter | `Diff keys are shortened with self.prefix_in to meet the curie-form nodes.`
- `identity_resolver.py:632-634` | Wrong | "nine of these" (12) | `a dozen`
- `reidentifier.py:133-135` | Wrong | the memory IdMap has `get_multi` | `# filesystem IdMap, test stubs`
- `reidentifier.py:268-271` | Wrong | "run-identify refuses" | `identify (IdentityResolver._build_clusters) refuses ... identity_conflicts.jsonl in the working directory`
- `reidentifier.py:328-330` | Misleading | "only process aat": the globals too | `# AAT ids and the configured globals (preserve_equivalents) keep their external URI`
- `reidentifier.py:17-22, 242-243` | Noisy | duplicates `_cap_equivs`; a dated question | shorten / [REMOVE]
- `update_manager.py:25` | Wrong | see §0 | `No command calls this today; entries accumulate until something does.`
- `update_manager.py:158-162, 187-188` | Wrong | "run-integrated", "item 16" | `# not implemented: changed records are not rebuilt here` / drop
- `reference_manager.py:65-66, 339, 354-357, 475` | Wrong | Redis-specific wording | "the reference store" / `in at most four round trips (one paired lookup, one merge, one delete)`
- `reference_manager.py:200-201` | Wrong | "run-merge reports it" | `merge_slice warns about it`
- `reference_manager.py:228` (error) | Wrong | `manage-data.py --write-refs` | `` regenerate it with `lux write-refs` (manage-data.py --write-refs) `` (a test matches `--write-refs`)
- `sheets.py:38,44,69,285-286,527,562-564` | Wrong | "three files/tabs": there are five | `The five files (SHEET_FILES)...`; list all five CSVs
- `sheets.py:122` | Misleading | "and load it" contradicts L27 | `...and write its tabs as files.`
- `sheets.py:398` | Wrong | `credentials.json` | `the OAuth client (oauth_paths)`
- `merge_batch.py:3, 25-26` | Wrong | run-merge.py | `merge_slice` / `make_claim_member`
- `merger.py:152-153` | Wrong | "redis set" | `the idmap's member set (unordered on every backend)`
- `merger.py:966` | Wrong | "every ids = [...] above": `merge_actor` still uses lists | qualify
- `merger.py:179-187, 253, 261, 285, 740, 814, 1134-1136, 1150-1153` | Noisy | dead try/except, prints, a stale FIXME | [REMOVE]
- `reconciler.py:72, 83, 163-169` | Noisy | "uhhh... huh????", a repr dump | `# optional (reconcile_filter_internal_equivs, unset in every config)` / [REMOVE]
- `collector.py:259` | Wrong | FIXME "do we ever do this" | `# uniquePerRecord: set by no live config (only the old japan samples)`
- `collector.py:90,108,236`, `utils/mapper_utils.py:23-24,114,118`, `utils/xpath_ops.py:263-268` | Noisy | prints, "ABANDON ALL HOPE", a dead `__main__` | [REMOVE]
- `utils/judgments.py:6-7` | Wrong | `apply` runs after `trash_different_from`, through `apply_judgments` | `Mapper.apply_judgments (in post_mapping, after fix_links and trash_different_from, before the rules and fixes) calls apply`
- `utils/timing_report.py:7-8, 37` | Wrong | root timing-report.py, run-all.sh | drop
- `utils/timing_report.py:26-28` | Noisy | misplaced comment | move it
- `utils/timing.py:1, 116, 153` | Wrong | "build scripts", "root script" | `Phase timing for the long-running pipeline phases.` / `outside a run (no --prefix)`
- `utils/mapper_utils.py:269` | Misleading | "8- or 6-digit": only 8 here | `(6-digit: below)`
- `utils/sniff.py:172-174` | Wrong | leaves out `("dirs", None)` | add it

### `process/base/`, `storage/cache/`, `storage/marklogic/`
- `base/mapper.py:162-193` | see §0
- `base/mapper.py:21, 32-34, 366-367` | Noisy | vague FIXMEs, an unreachable log | [REMOVE]
- `base/loader.py:92-95` | Wrong | `load_export()` is unused; `filter_line` only for wikidata | `...load_export2() for lux load --type export...; load_export() is unused.`
- `base/loader.py:9-27, 630` | Wrong | the container list leaves out `graph` | add `graph  a JSON-LD document; each item of its top-level @graph array is a member`
- `base/loader.py:1276, 908-910, 1097` | Noisy | "main's loader, kept verbatim" | `# --- legacy: loaders with their own load()`
- `base/harvester.py:34-35` | Wrong | default is `latest()` = max insert_time | `(default: the datacache's newest insert_time, latest())`
- `base/harvester.py:301` | Misleading | `# infinite loop` is on the wrong branch | move it to the `else` as `# a page whose prev is itself: stop rather than loop forever`
- `base/harvester.py:26-27, 51-54, 489, 450, 9, 16-17` | Wrong/Noisy | harvest_parallel.sh, run-harvest.py, "on main", items | `lux harvest --pages`, `UpdateManager`, `# Old name, still used by sources/getty/harvester.py`
- `base/acquirer.py:38-40` | Wrong | run-reconcile | `reconcile_slice (process/phases/reconcile.py)`
- `base/acquirer.py:20, 174`, `base/index_loader.py:233`, `base/reconciler.py:160-170` | Noisy | dead code | [REMOVE] (and the `get_keys_like` stub)
- `base/downloader.py:4, 19`, `base/index_loader.py:13` | Noisy | item numbers | name the modules
- `cache/postgres.py:1477-1478` | Wrong | `iter_records_type` has no ORDER BY | `what iter_keys_type_slice() / iter_keys_slice_mem() sort on`
- `cache/postgres.py:158-161, 347-350, 773-777` | Wrong | run-reconcile / run-merge | `process/phases/reconcile.py`, `phases/merge.make_claim_member`, `merge_batch, reconcile_slice`
- `cache/postgres.py:574, 656, 734-750, 1116, 1154` | Noisy | dead `list()` body, prints | [REMOVE]
- `cache/abstract.py:22-23` | Wrong | the maintenance list leaves out `identifier_to_text` | add it
- `cache/filesystem.py:107-108` | Misleading | `delete` doesn't validate | `write / write_text / create, which refuse a record with errors (...), and delete`
- `cache/redis.py:84-87, 107` | Misleading | "matching PooledCache"; the `scan` comment sits above `scan_iter` | `# no-op stand-ins...; unused` / [REMOVE]
- `marklogic/ml_lexer.py` | Misleading | unimportable, imported by nothing | delete

### `storage/`, `storage/idmap/`
- `idmap/postgres.py:1238` | Wrong | "the end of run-identify.py, the one writer" | `the end of lux identify (process/phases/identify.vacuum_idmap) -- the one writer -- and lux pg-maintain --vacuum`
- `idmap/postgres.py:1066-1070` | Wrong | `manage-data.py --delete` doesn't exist | see the replacement in the storage report
- `idmap/postgres.py:1348, 1504, 1837` | Wrong | refactor_docs/09, run-reconcile, manage-data --counts | drop / `process/phases/reconcile.py` / `lux counts`
- `idmap/postgres.py:3-4` | Misleading | Redis presented as the reference | `The live identity map. Began as a drop-in for storage.idmap.redis.IdMap (legacy, unused); now has get_cluster, dump_members, dump_registry/record_presence, expire_yuids, backup.`
- `idmap/postgres.py:88-90, 1233-1234, 1263` | Wrong | Redis host/port; `idmap_yuid_idx` and a hard-coded `idmap` | `{table}_...`
- `pg_tune.py:21-25, 558, 1129-1133` | Wrong | run-identify.py; queues "created and dropped" | `lux identify`; `emptied at the start of a build and refilled within it`
- `idmap/subsidiary.py:22-23, 161`, `backup.py:26`, `idmap/redis.py:162-164` | Wrong | migrate-idmap.py | `scripts/migrate-idmap.py`
- `idmap/subsidiary.py:1088` | Noisy | "Print": it logs | `Log what this map has taken...`
- `backup.py:4-5` | Wrong | signature | `backup(store, kind, name, dest_dir)`
- `backup.py:20` | Wrong | registry row leaves out `missing_since` | `{"yuid", "token", "minted"[, "missing_since"]}`
- `idmap/redis.py:153-157` | Wrong | "values are bytes": `decode_responses=True` | `# Legacy: no live configuration keeps a map in Redis.`
- `idmap/redis.py:29-44, 88, 196, 200, 355, 936, 982` | Noisy | str/bytes notes over commented code; the `scan` comment | [REMOVE]
- `distribution.py:55-58` | Wrong (minor) | the 8 kB default is 128 kB on 3.14 | `Python's default buffer (8 kB before 3.14, 128 kB after)`
- `idmap/memory.py:237-239` | Misleading | the glob claim: `**kw` is ignored | `# every key; **kw accepted and ignored`
- `idmap/filesystem.py:107-108` | Noisy | changelog | [REMOVE]

### Sources: wikidata, lc, fast, getty, bnf, orcid, oclc
- `lc/mapper.py:299,331`, `lc/index_loader.py:72,104` | Misleading | see §0 (`sawwd`) | `# close matches (all but bnf.fr) are always added: sawwd is never set` (and note the two copies)
- `wikidata/reconciler.py:50-52`, `oclc/reconciler.py:72-74` | Misleading | see §0
- `oclc/loader.py:64` | Wrong | see §0
- `lc/loader.py:5-6, 192` | Misleading | exact links are written as close | `...all as madsrdf:hasCloseExternalAuthority`
- `lc/loader.py:151` | Wrong | the FIXME is done | [REMOVE]
- `wikidata/base.py:9-15` | Misleading | "keep the two in step": they aren't | fix the data, or list the mismatches
- `wikidata/base.py:90-92` | Misleading | the commented P305/P1149/P402 are active | `# PREF_MAP properties with no namespace here (values are not URIs): ...`
- `wikidata/index_loader.py:17` | Wrong | "load-csv-map way", "diffs" | `# Load the sames WdLoader wrote to temp_dir/wd_equivs_<slice>.csv into the equivalents index`
- `wikidata/loader.py:44-45` | Wrong | `fetch_dump` | [REMOVE]
- `wikidata/mapper.py:601-602` | Wrong | the FIXME about P27 is done | `# nat_map covers the common P27 countries; others would need P1549 demonyms`
- `wikidata/mapper.py:51-58, 82-84, 296-301, 456-505, 520-522, 980-990, 1156-1158` | Noisy | dead blocks and stale notes | [REMOVE] (keep one-line rationales)
- `getty/mapper.py:16` | Wrong | `None = drop` | [REMOVE]
- `getty/harvester.py:40-64` | Noisy | dead `GettyHarvester2` | delete
- `getty/fetcher.py:8-9, 45`, `getty/reconciler.py:6, 29-33`, `getty/mapper.py:311` | Noisy | [REMOVE] / shorten
- `bnf/mapper.py:6-13` | Wrong | the doc block contradicts both mappers | `# BnfXmlMapper: names from skos:prefLabel/altLabel (foaf:name / rdfs:label only when none); equivalents from skos:exactMatch AND skos:closeMatch; not used: ...`
- `bnf/mapper.py:336` | Misleading | the whole `BnfMapper` is unused | mark it at L302, or delete it
- `bnf/loader.py:7` | Wrong | `dumpFileType` | `(each input_files entry's "type")`
- `bnf/fetcher.py:37,92,112`, `oclc/fetcher.py:20,49,68` | Noisy | `FIXME: log` above a logger call | [REMOVE]
- `orcid/mapper.py:275` | Misleading | "latest": all employers | `# Employment: member_of every employer with an http org id (dates ignored)`
- `orcid/loader.py:187` | Wrong | 46GB → 57GB
- `orcid/loader.py:71-74` | Misleading | fundings are kept but not mapped | say so
- `orcid/loader.py:131`, `oclc/downloader.py:4` | Wrong | split-orcid.py / sample_config | `scripts/...` / `pipeline-configs subs/sources_cache/viaf.json`
- `fast/loader.py:13,16-21,51,55-57,79`, `fast/mapper.py:11-17,99,696` | Wrong | see §0; attributes and Raises sections are wrong; transform returns None | mark FAST as unfinished, or delete it
- `lc/mapper.py:625..1013, 832-845, 913`, `lc/loader.py:185`, `lc/harvester.py:87`, `orcid/mapper.py:51-55,104` | Noisy | prints and changelogs | [REMOVE] / shorten

### Sources: the rest
- `wikimedia/fetcher.py:7` | Wrong | see §1
- `wikimedia/mapper.py:11-16, 63-66`, `wikimedia/loader.py:19-21, 27-28` | Wrong/Noisy | API records "the fetcher stores" (it's disabled); the second include glob is missing
- `pleiades/loader.py:9-11`, `pleiades/mapper.py:1,10,13-16` | Misleading | see §0 | `NOTE: PleiadesMapper.transform does not map these yet`
- `yale/library/downloader.py:1-4` | Misleading | see §1
- `lux/marklogic/mapper.py:19-21, 251, 817` | Wrong/Noisy | `make_export_filename`; "TEMPORARY FIX" with no reason; "top 20" (it's 18)
- `lux/qlever/mapper2.py:17-20, 178, 337-339, 802`; `lux/qlever/mapper.py` | Wrong/Misleading | see §1; the misplaced module docstring
- `lux/final/mapper.py:130-131, 246, 848-849, 862-872, 889-914, 55, 294, 761` | Misleading/Noisy | see §0 and §1
- `lux/final/reconciler.py:23-26` | Noisy | GlobalIndexLoader history | `# opened on first use, so processes that build the merged source but never reconcile do not hold the LMDB open`
- `ror/downloader.py:6, 16-19`, `ror/mapper.py:10, 14-15` | Wrong | item 29, sample_config, "v2 API" | see the replacements in the sources report
- `ethan/loader.py:14` | Wrong | "should never get called": `load()` calls it | `# the identifier: the id with the Virginia images namespace removed`
- `yale/ycba/mapper.py:25, 47-48, 20, 28, 44` | Wrong/Noisy | see §1
- `yale/ypm/mapper.py:97-98` | Wrong | POINT is kept too | `# YPM's valid geometries are WKT POLYGON or POINT; anything else is dropped`
- `yale/yuag/mapper.py:103-136`, `yale/library/mapper.py:129-131`, `yale/arches/*`, `yale/ipch/mapper.py:18` | Noisy | dead blocks | [REMOVE]
- `isni/downloader.py:23-37` | Misleading | the Cloudflare block isn't mentioned | append the note
- `japan/loader.py:3-6`, `japan/mapper.py:14-15, 230-231` | Misleading/Wrong | unrunnable; "previous name" should be "later name"
- `artic/tester.py:1-3`, `artic/exhrequests.py`, `artic/mapper.py:57` | Wrong/Noisy | run-full.py; personal paths | delete, or mark
- `wof/mapper.py:23-37, 111, 221, 266` | Noisy/Misleading | a pasted 2022 traceback; the rounding claim | [REMOVE] / `# a degenerate (zero-width) box is dropped`
- `geonames/mapper.py:24, 29, 34, 44, 55` | Misleading/Noisy | `# a Place GnLoader built from allCountries (already Linked Art): pass it through`
- `dnb/mapper.py:216-227, 382-391, 403` | Noisy/Misleading | dead code; the `{"list"}` shape also comes from the fetcher
- `wikipedia/mapper.py:1-2`, `wikipedia/loader.py:3-4` | Misleading | nothing reads it | `loaded but nothing reads them yet`
- nomisma, snac, gbif, mds, ashmol | Noisy | prints and commented code | [REMOVE]

---

## 3. Where CLAUDE.md contradicts the code

- The artifacts row says "no ... Getty fetcher ... redirects any more". `GettyFetcher.fetch` still follows `isReplacedBy`.
- `bnf_links` is said to cover "GND, LC, Wikidata, BNE, GeoNames, ORCID". The live `include` is wikidata, geonames and orcid exactMatch only.
- `_view.py` is called "the only Rich user", with viz as "a second". `_timing_view`, `list`, `counts` and `interactive` import Rich too.
- The timing row names "the root `timing-report.py`"; the `phases/export.py` row says "the wrappers pass the old nt path" (only `manage-data.py --nt` does).
- "Files the phases hand each other live under `temp_dir`, never the working directory": `identity_conflicts.jsonl` is written to the cwd.
- `pg_tune --idmap-table` defaults to the map's name when there is no `tableName`, and it reads the map named `idmap`.
- The web row's list of areas leaves out `actions`.
