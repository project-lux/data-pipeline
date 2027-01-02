# Duplicate functionality to merge (2026-12-23)

An assessment of `lux_pipeline/` for the same job done in more than one place,
and the class that should own each. It is a work list: one PR per item, each
straight against `main`, ticked off here (`**[done #nnn]**`) in the PR that
does it.

Six readers covered the package by area (storage, sources, process base and
utils, phases/tasks/update, CLI and web, artifacts and config). Items marked
**[checked]** were looked at again in the code afterwards; the rest are as
reported, and each PR starts by confirming its item. Paths are relative to
`lux_pipeline/`; line numbers are from `main` at `93091954` (after #638) and
will move. Line savings are estimates.

Not assessed, by decision: `old/`, `process/phases/export.py` and
`sources/lux/marklogic/` (MarkLogic is being dropped), `yuid_personname` and
`LlmNameIndexLoader`, the loops in `process/phases/` and `with
timer.stage(...)` blocks (not edited), very long mapper functions as such.

The rules in `CLAUDE.md` apply to every item: no behaviour change to
reconcile, identify, merge or export logic unless that is the change; store
class paths, backup formats and manifest file names do not change; no old
path is kept working.

## Order of work

1. Section 1: the drifted copy that is a bug (1.1), then the others.
2. Section 2: remove unused code, once Rob says which goes to `old/` and
   which is deleted.
3. Section 3, the rows marked risk "none" or "low", starting with 3.1 to 3.3.
4. Section 4: loaders, reconcilers and mappers, only when a databox_dev
   build (or load) can compare their output before and after.

## Who does each item

Which model writes each item, and which need a review by the stronger one.
The line drawn: **Fable writes** where a new base class has to be designed
across code that every record passes through; **Fable reviews** where the
change is mechanical but a slip would alter records, ordering, or something
destructive; the rest is covered by the tests. For section 4 the model
matters less than the check: none of it merges until a databox_dev load or
build has compared the output, whoever writes it.

### Fable writes

| Item | Why |
|---|---|
| 3.2, 3.3 HTTP and SPARQL clients | The base `Fetcher` is split into hooks that five sources' fallbacks must fit, keeping Wikidata's rate limiting and the transfer resume. |
| 3.9 the component table on `Config` | Every source is built through it; construction order and the fetcher's networkmap must come out the same. |
| 4.1 legacy loaders onto the DSL | Needs a new hook for index rows, and the Wikidata and VIAF loads can only be compared at full size. |
| 4.3 mapper helpers | About 25 call sites each keep a slightly different guard: the helper's design and the before-and-after comparison of mapped records are the real work. |
| 3.11 the portal part only | After Rob answers whether it should use the reference graph. |

### Opus writes, Fable reviews

| Item | Why it is reviewed |
|---|---|
| 1.1 the subsidiary idmap `get` | Small, but it changes what identify and merge are handed. |
| 1.3 VIAF tables; 1.4 `pref_order`; 1.5 with 2.5, the harvest's second store path | Reconcile lookups; merge set-up; the `record_time` stored changes. |
| 1.9 the cache subclasses | Backups name their class paths. |
| 3.4 source selection | The copies disagree on what "all" means. |
| 3.6 store-target commands | `clear` and `restore` are destructive, and have the idmap `--force` rule. |
| 3.8 detached runs only | Process handling differs subtly between the CLI and the web. |
| 3.9 namespace and class tables only | The reidentifier and merger must get the same tuples in the same order. |
| 3.11 the reconcile and merge manager base; `UpdateWork` | Source order decides processing order; an update must build the same record as a build. |
| 3.12 the cache iterators; the shared VACUUM and `clear` | Every phase reads through the first; the second truncates tables. |
| 4.2 the reconcilers | A verbatim move of reconcile logic, with tests pinning both written first. |
| 4.4 the update export | Output must be byte-identical. |

### Opus writes, no review beyond the tests

- Section 1: 1.2, 1.7, 1.8, 1.10; and 1.6 once Rob has said which
  `primary_name` is right.
- Section 2: everything except 2.5, once Rob has decided between deleting
  and `old/`.
- 3.1 atomic writes; 3.5 opening files by compression.
- 3.7 command metadata.
- 3.8: moving library logic out of `cli/`, the web streaming helper, the
  artifact rows.
- 3.9: the settings table and the record-kind registry (configuration
  loading only; `lux config check` covers them).
- 3.10 artifacts, apart from the sheets question, which waits for Rob.
- 3.11: the small `TaskManager` helpers.
- 3.12: reading the distribution store through its class; the shared sort
  helper.

## 1. Copies that have drifted

| # | What | Where | Fix |
|---|---|---|---|
| 1.1 | **[done]** The subsidiary idmap's `get` is a copy of the main idmap's from before #637: it returns and caches the same set object, which merge then changes. Not live today (`idmap_sam` runs as a plain map; see `docs/subsidiary-idmap.md`). | `storage/idmap/subsidiary.py:584-600` against `storage/idmap/postgres.py:346-365` | The parent's `get` calls a `_resolve(key, ikey)` hook (default `_db_get`) that the subsidiary overrides to hydrate on a miss. One `get`. |
| 1.2 | **[done]** (`process/utils/io.py`: `COMPRESSION_SUFFIXES`, `JSON_EXTENSIONS`, `LINES_EXTENSIONS`, `strip_compression`, `is_ignored_name`; no name starting with a dot is a record, Rob 2026-12-23.) The loader and the sniffer each have their own tables of compression suffixes, JSON extensions and OS-metadata rules, so the sniffer can place a file the loader then skips, or the reverse. | `process/base/loader.py:147, 167, 168, 188` (`COMPRESSION_SUFFIXES`, `JSON_EXTENSIONS`, `NAME_COMPRESSIONS`, `is_os_metadata`); `process/utils/sniff.py:59-63, 424-432, 498-502` | One module of name tables used by both (with 3.5). |
| 1.3 | **[checked: three tables]** VIAF's code tables are in three places. The reconciler's `viaf_prefixes` is unused. Reported, not checked: the loader indexes NDL as `japan` but the reconciler's `ext_hash` has no NDL namespace. | `sources/oclc/loader.py:9-19` (`INDEX_PREFIXES`), `sources/oclc/mapper.py:32-42`, `sources/oclc/reconciler.py:11-23` | One table on the source (the mapper's, with the index prefix beside each namespace); delete the reconciler's copy; decide the NDL entry. |
| 1.4 | **[done]** (`ClusterClaims.pref_order`, set up once and read by `merge_slice` and `plan_merge`; `external_base` says its base is advisory.) **[checked]** The update plan's base record: `pref_order` repeats the expression in the merge phase's set-up, and `external_base` restates the protected loop's choice with fewer conditions (the loop also requires the record to fetch, reidentify and stay in the cluster). Effect: `to_merge.txt` and the `no_base` warning can name a different record from the one built. | `process/update/merge.py:71-93`; `process/phases/merge.py:117-118` (set-up), `360-396` (the loop: do not edit) | `pref_order` as one property beside `ClusterClaims` in `merger.py`, read by both; `external_base`'s docstring says the plan's base is advisory. |
| 1.5 | **[done]** (`HarvestChanges.apply` in `process/base/harvester.py`; phase 2 stores the listed time as `record_time` and respects `harvest_overwrite`.) Phase 2 of a harvest stores records by a second path (`storage[ident] = itjs` and `log_change`), not `process_change`: no `record_time`, no `harvest_overwrite`. A known open item. | `process/base/harvester.py:698-706` | With 2.5: one change applier the harvester owns; phase 2 goes through it. Changes the `record_time` stored: say so in the PR. |
| 1.6 | **[done]** (one `primary_name` in `process/utils/mapper_utils.py`, the periods artifact's behaviour, Rob 2026-12-23: a blank primary name falls back to the next name, then the label; typeless names are accepted.) `primary_name` had two versions. The place rules' one accepts a name with no type and strips; no comment says the difference is deliberate. It feeds `periods_by_name` keys. | `artifacts/periods.py:51-66`; `artifacts/rules/places.py:22-38` | Ask Rob which is right before unifying. |
| 1.7 | **[done]** (`PooledCache.bloat` returns `rewrite`, `dead_share` and `no_statistics`; `REWRITE_FREE` / `REWRITE_DEAD` on the class; `bloat_line` and the page read them.) **[checked]** The table-rewrite rule (`free > 30 or dead > live * 0.3`) is in the cache and again in the web maintenance page. The same today. | `storage/cache/postgres.py:1290-1300`; `web/api/maintenance.py:77-84` | `bloat()` returns `rewrite` and its notes; the page reads them. |
| 1.8 | **[done]** (`timing_report.cpu_grade`, `PhaseSummary.overrun_text`, `PhaseComparison.LOWER_IS_BETTER` / `SIGNIFICANT` / `better`; 2%, Rob 2026-12-23; cpu % higher is better in both views now.) Timing view constants: CPU thresholds 80/50 and `LOWER_IS_BETTER` in both views, with different "significant" cut-offs (2% in the CLI, 1% on the web); the overrun sentence three times. | `cli/_timing_view.py:35, 151, 341`; `web/api/timing.py:26, 43, 78`; `process/utils/timing_report.py:433` | The constants and the sentence live in `timing_report.py`. Pick one cut-off. |
| 1.9 | The four named caches exist in both back ends and disagree: merged is `record2_cache` on files and `merged_record_cache` on Postgres. pipeline-configs names only `filesystem.FsCache` and `postgres.MergedRecordCache`. | `storage/cache/filesystem.py:453-476`; `storage/cache/postgres.py:1392-1439` | Drop the four filesystem subclasses (tests only); the Postgres ones keep their class paths, set by class attributes read in one base `__init__`. |
| 1.10 | **[done]** (`storage/lmdb/base.py`'s 500, read by both loaders: a key of 499 or 500 bytes is kept now.) `MAX_KEY_BYTES` is 499 in two modules and 500 in a third (which explains why not 511). | `artifacts/indexes.py:56`; `process/base/index_loader.py:32`; `storage/lmdb/base.py:61` | One constant in `storage/lmdb/base.py`. |

## 2. Code nothing uses

Rob decides for each: delete, or move to `old/`. Three of the source packages
(nomisma, snac, homosaurus) are also on the list of unconfigured fetchers to
ask about before deleting.

| # | What | Lines | Evidence |
|---|---|---|---|
| 2.1 | **[done]** (the old module deleted, `mapper2.py` is `mapper.py`.) **[checked]** `sources/lux/qlever/mapper.py`. Then rename `mapper2.py` to `mapper.py` (imports in `process/phases/export.py:59`, `process/update/export.py:91`, tests). | 734 | Docstring: "Superseded by mapper2.QleverMapper; not imported anywhere". No importer. |
| 2.2 | **[checked]** Source packages with no record in pipeline-configs: artic (520), fast (836), nomisma (291), snac (210), homosaurus (71), mds (172), ashmol (135), ethan (38); also `sources/yale/arches` (17, reported). | 2,290 | No class path in `../pipeline-configs`; only fast and snac have a test file. `NullMapper` is defined twice (ethan, mds). **Not isni**: unconfigured but recent, its config is pending. |
| 2.3 | **[done]** (deleted; the requeue test calls `resolve_refs`.) **[checked]** `ReferenceManager.manage_identifiers` (`process/reference_manager.py:574-776`) and `pop_done_ref` (`:391`); `add_ref` (`:503`) is called by one test only. | ~210 | No caller outside `old/`. |
| 2.4 | `BnfMapper`, the JSON-LD one (`sources/bnf/mapper.py:300-586`). | ~290 | Unconfigured (the XML mapper is the live one); its `guess_type` reads an undefined name. |
| 2.5 | **[done]** (with 1.5: `process/update_manager.py` is gone.) `UpdateManager.harvest_all`, `harvest_single`, `harvest`, `harvest_from_list`, `get_record_list`, `harvest_pages` (`process/update_manager.py:76-119`) and the pass-through properties kept for them (`process/base/harvester.py:491-526`). What remains (`process_change`, `log_change`, counts) is a change applier the harvester owns; rename it, since it is not part of `process/update/`. | ~70 | `harvest_task.py:182-187` calls the harvester directly. |
| 2.6 | `IdentityResolver`'s in-memory path: `cluster` (430-467), `assign` (508-535), `fetch_prior` (543-554), `apply_assignments` (557-584). | ~150 | Called only by tests, and the test that compares it with the streaming path (`test_stream_partition_matches_reference`) is the skipped one. Move it into the tests as the reference, or delete it with that test. |
| 2.7 | **[done]** (deleted, with `FsCache.iter_records_since`; `iter_keys_type_slice` kept for `experiments/extract_people.py`.) **[checked]** Postgres cache methods `iter_keys_slice_mem`, `iter_records_since`, `get_like`, `list` (raises on its first line), `start_bulk`/`set_bulk`/`end_bulk` (`storage/cache/postgres.py`, and their mentions in `cache/abstract.py`). `iter_keys_type_slice` is called only by tests and `experiments/extract_people.py`. | ~100 | No caller in `lux_pipeline/`, only `tests/test_cache_abstract.py`. |
| 2.8 | **[done]** (deleted in #656; `load_export2` renamed `load_export`.) `Loader.load_export` (`process/base/loader.py:1466-1498`). | ~30 | No caller; `load_export2` is the one used. |
| 2.9 | **[done]** (deleted, and `WorkerHandler.__init__`, which only set it.) **[checked]** `extra_args` on the handlers (`cli/_handler.py:355` and nine commands). | ~10 | Assigned, never read. |
| 2.10 | **[done]** (deleted: no LC record harvests.) `LCProtocol`/`LCHarvester` (`sources/lc/harvester.py`). Its `fetch_page` (21-47) copies `ASProtocol.fetch_page`'s page-cache check (`process/base/harvester.py:272-293`) with the time key changed. | ~60 | **[checked]** Referenced only by `tests/test_harvester_protocols.py`. If kept, `ASProtocol` needs a `page_time_key` hook instead. |
| 2.11 | `getty.ReplacementUris`, `getty.SparqlUriJudgments`, `copied.TableFile`. | ? | No record in pipeline-configs names them; `artifacts/getty.py:45-47` says Getty's endpoint no longer has the data the first two ask for. Tests still use them. Ask Rob whether they wait for Getty's return. |
| 2.12 | **[done]** (`fetch(out_dir, keep=None)`: the directory is required.) `process/sheets.py:291`: `fetch(out_dir=None)` still defaults to `data_dir`, which only tests use. | few | `SheetArtifact` always passes `out_dir`. |

## 3. One job, several copies: no or low risk to a build

### 3.1 Atomic write (tmp file, then `os.replace`)

**[done]** (`process/utils/io.py`: `Replacing`, `write_json`, `write_private`; the `.part` downloads, ISNI and ORCID too; `storage/lmdb/base.py`'s `LmdbWriter` keeps its own.)

About 17 copies of 4 to 6 lines, with three tmp naming schemes (`.tmp`,
`.<pid>.tmp`, `.tmp-<pid>`); those without a pid are unsafe with two writers,
and most leave the tmp file behind on failure.

- Copies: `config.py:488-491`; `progress.py:209-215, 331-337`
  (`_write_json_atomic`); `artifacts/cache.py:850-854`; `cli/build.py:478-480`;
  `cli/completion.py:268-270`; `storage/cache/filesystem.py:288-291, 396-399`;
  `storage/idmap/filesystem.py:40-43`; `storage/lmdb/index.py:172-176`;
  `storage/lmdb/runs.py:160-170`; `process/backup.py:191-195`;
  `process/reference_manager.py:164-167`; `process/update/changes.py:47-54`
  (`write_json`); `process/update/merge.py:242-247` (`_write_lines`);
  `process/utils/timing.py:289-291, 521-524`; the writer class
  `process/update/export.py:137-162` (`_Replacing`); the `.part` form in
  `process/base/transfers.py:340-351, 380-388`,
  `sources/isni/downloader.py:123-151`, `sources/orcid/loader.py:210-254`.
- Owner: `process/utils/io.py`: `replacing(path, mode, gz=False)`, a context
  manager (pid-named tmp, rename on success, remove on failure), and
  `write_json(path, data, **dumps)`. `_Replacing` is that class already.
- Also here: the owner-only (0600) file writer, three times:
  `environment.py` (`EnvFile.write`), `storage/qlever/base.py:67-77`,
  `process/sheets.py:489-500`.
- Risk: none if each caller keeps its `dumps` arguments. About 60 lines.

### 3.2 HTTP access

**[checked]** 13 files call `requests.get/post/Session` directly.

- Copies: `process/base/fetcher.py:19-20, 61` (session, timeout 5, no
  User-Agent, no retry); `process/base/harvester.py:97-98, 120-132, 197-200`
  (no timeout, no User-Agent; errors become `{}`);
  `sources/japan/harvester.py:40-48`; `sources/wikidata/api.py:37-77`
  (User-Agent, rate limit, Retry-After, doubling backoff);
  `process/base/downloader.py:181-190` and `transfers.py:358, 394-401,
  424-457`; bare `requests.get` with no timeout or User-Agent in
  `sources/dnb/fetcher.py:29`, `sources/fast/mapper.py`
  (`get_wikidata_qid`, moved from `process/utils/mapper_utils.py`: BUG45), `sources/artic/mapper.py:128`, `cli/initialize.py:386`.
- Deliberate differences to keep: Wikidata's rate limit and Retry-After;
  `HttpTransfer`'s resume by byte range; `WmFetcher`'s browser User-Agent
  (`sources/wikimedia/fetcher.py:10`).
- Owner: one `HttpClient` class in `process/base/` owning the session,
  `USER_AGENT` (in `downloader.py` today, imported by two sources), a default
  timeout and `ask(attempts, pause, retry_after)`. `Fetcher`,
  `HarvestProtocol`, `BaseDownloader.fetch_webpage` use it; `WikidataApi`
  subclasses it for the turn-taking.
- With it, the base `Fetcher.fetch` request/status/networkmap block
  (`fetcher.py:60-87`), rewritten in `sources/oclc/fetcher.py:8-70`,
  `bnf/fetcher.py:6-44` and as fallbacks in `getty/fetcher.py:25-52` and
  `dnb/fetcher.py:16-40`, splits into `request(url)`, `read_response(resp)`
  and `fallback(identifier)` hooks. `sources/lc/fetcher.py:60-92` has three
  `post_process` bodies that differ only in a path segment: one class
  attribute. The Who's On First chunk-of-3 URL is built twice
  (`sources/wof/fetcher.py:36-46`, `sources/wikidata/base.py:142-153`).
- Risk: fetch and harvest only; timeouts and the User-Agent change for
  `Fetcher` and the feed walk. About 150 lines.

### 3.3 SPARQL

- Copies: `artifacts/base.py:203-220` (`sparql_json`) and `244-260`
  (`sparql_tsv`), the same retry loop twice **[checked: both exist]**;
  `storage/qlever/base.py:79-122` (`SparqlClient`: POST, `QleverError`, no
  retry). The artifact functions are imported by
  `sources/wikidata/uploader.py:18` and `harvester.py:24`, so they are not
  artifact code.
- Owner: one `SparqlClient` on 3.2's class (JSON, TSV to a file, update;
  retry policy and error class as settings), outside `artifacts/`. The Getty
  endpoint constant is at `artifacts/getty.py:48` and `languages.py:48`.
- Risk: none. About 40 lines.

### 3.4 Which sources does a name select

About eight copies, which disagree on what "all" means (internal + external
in `_handler` and `prepare_all`; all three groups in `_targets` and `list`).

- Copies: `cli/_handler.py:318-337` (`resolve_sources`);
  `cli/_targets.py:20-40`; `cli/list.py:84-103` (reports unknown names, does
  not raise or strip); `records.py:73-77` (`group_of`, which is
  `Config.source_group`, `config.py:1277`);
  `artifacts/stores/record_fixes.py:154` (`known_source`);
  `process/tasks/_task_manager.py:259-270`; `cli/build.py:491-496`;
  `cli/artifact.py:202-205`; and, not to edit, `process/phases/reconcile.py:70`
  and `merge.py:61`.
- Owner: `Config.select_sources(which, all_groups=...)` returning
  `(group, cfg)` pairs, beside `source_group`/`source_config`.
- Risk: low; pin what "all" means per command with tests first. About 70 lines.

### 3.5 Opening and counting files by compression

**[done]** (`process/utils/io.py`: `open_compressed`, `open_maybe_compressed`, one `count_lines`, `count_file_lines`, `wanted` / `matches_any`; the download `Decompressor` and the sniffer's streamed `z` peek stay apart, as does `artifacts/pairs.py`'s per-glob `include` count.)

- Copies: three gz/bz2/z switches (`process/base/loader.py:536-560`
  `file_opener`; `process/utils/sniff.py:137-169`;
  `process/base/transfers.py:255-286` `Decompressor`, streaming and
  multi-stream on purpose). `gzip.open if ...endswith(".gz") else open` in
  `artifacts/base.py:322-323`, `artifacts/pairs.py:243`, `artifacts/ai.py:217`,
  `sources/wikidata/loader.py:62`. Line counting: `process/utils/io.py:16-33`
  and `43-49`, `loader.py:562-576` (same body plus a guard, with its own
  `COUNT_LINES_BELOW` at `:151` repeating `io.py:7`),
  `artifacts/base.py:326-333`.
- Owner: `io.open_maybe_compressed(path, mode)` and one `count_lines`; the
  name tables of 1.2 in the same module.
- Also: include/exclude globs three times (`process/base/uploader.py:350-361`,
  `transfers.py:684-696`, `loader.py:436-442`; `fnmatch` against
  `fnmatchcase`): one `wanted(rel, include, exclude)` on `Transfer`.
- Risk: load only. About 65 lines.

### 3.6 Store-target commands

- Copies: `--cache/--map/--index` declared in `cli/counts.py:36-43`,
  `clear.py:46-55`, `backup.py:95-100`; resolvers in `counts.py:49-81`,
  `clear.py:61-90`, `backup.py:118-135`, `pg_maintain.py:146-170`;
  `restore.py:107-124` (`open_target`) is the inverse of backup's
  `cache_targets/map_targets/index_targets` (66-92); `list.py:128-145`
  (`index_rows`) is a near copy of `_targets.indexes` (72-79). The cache-type
  tuple is in `counts.py:12`, `backup.py:38`, `pg_maintain.py:93`,
  `completion.py:47`, `show.py:36`.
- Differences to keep: defaults (clear: recordcache only; restore selects
  from a manifest) and the idmap `--force` rule (`clear.py:80`,
  `restore.py:148`).
- Owner: backup's `Target` (kind, name, labels, open) moves to
  `cli/_targets.py` with a `TargetsHandler(BaseHandler)`: `add_target_args`,
  `resolve_targets`, per-command defaults.
- Risk: none (manifest names unchanged). About 100 lines.

### 3.7 Command metadata

Facts about a command are in parallel tables keyed by its name.

- Copies: `cli/_introspect.py:37-93` (`GROUPS`, `NOT_RUNNABLE`, `CONFIRM`,
  `_unless`) and `:379` (`HIDDEN`); `_handler.py:129` (`DRIVER_COMMANDS`);
  `_entry.py:30` (`NO_CONFIG_COMMANDS`); `web/runner.py:45-46` (`PHASES`,
  `FORBIDDEN`); `completion.py:79` (`VALUES`); `help.py:17-31`
  (`GLOBAL_OPTIONS`, typed by hand from `_entry.build_parser` 38-66).
  `LUX_BACKGROUND_CHILD` is defined in `_entry.py:28` and `_background.py:34`.
- Repeats in the commands: `--force` plus
  `refuse_while_building(cfgs, "<name>", args.force)` in 13 commands and three
  more times in `web/routers/config.py:85, 114, 150`;
  `self.configs or runtime.get_configs(instantiate=False)` 15 times; harvest,
  download and upload end with the same "summary; if failed raise" block;
  `cli/artifact.py` validates `--type` names four times (190-195, 237-243,
  256-263, 315-321); y/N prompts in `clear.py:94` and `initialize.py:267`;
  Rich `Table(box.ROUNDED, ...)` six times in `list.py` and `counts.py`,
  which also bypass `_view.make_console`.
- Owner: class attributes on the handler, as `needs_configs`, `uses_prefix`
  and `own_record` already are: `group`, `runnable`, `confirm` with
  `confirm_unless(values)`, `guarded` (the base adds `--force` and calls the
  guard), and a `read_configs()` method. `GLOBAL_OPTIONS` is generated from
  the parser. **[done #698]** as `group` + `position` (the catalogue's order
  within a group), `runnable`, `confirms` (`confirm` was taken: the y/N
  prompt of clear and config) with `confirm_unless` / `confirm_reason`,
  `hidden` (update's `--step`, and `--work-dir` on update, reconcile and
  merge), `needs_installation` (`NO_CONFIG_COMMANDS`: all three already had
  `needs_configs = False`; the list only decided `--background` without a
  configuration), `guarded` on identify, metatypes, write-refs, new-token,
  portal and backup (the base adds `--force` unless the command has its
  own); `read_configs()`; `help.global_options()` from the parser;
  `LUX_BACKGROUND_CHILD` only in `_background.py`; `runner.PHASES` from the
  handlers' `group`. Still explicit calls of the guard, which runs there
  after other checks or on some paths only: restore, pg-maintain, config,
  artifact (two), upload, refgraph (`refgraph build`), build, update; and
  `web/routers/config.py`'s three (the web form). Left as they are:
  `DRIVER_COMMANDS` / `NOT_BUILDS` (`progress.py` reads run records by
  command name and imports no `cli`), `runner.FORBIDDEN` (the flags the
  runner sets itself: its policy, like `_introspect.HIDDEN`), and
  `completion.VALUES` (keyed by option, with `"*"` rows for every command;
  F1's `Option.completion_value`). Not done: the summary-then-raise block in
  harvest, download and upload, `cli/artifact.py`'s `--type` checks, the
  y/N prompts, the Rich tables.
- Risk: none. About 120 lines.

### 3.8 Starting a detached run, and library logic that lives in `cli/`

- Detached run, two implementations: `cli/_background.py:51-67, 88-128`;
  `web/runner.py:77-97, 126-146, 261-276`. Differences to keep: the web sets
  the working directory and `LUX_BASEPATH`, drops `PARENT_RUN` and reaps in a
  thread; background waits 15 s and marks the record provisional.
  `web/routers/artifacts.py:19-28` and `routers/commands.py:70-80` both do
  start, record, redirect. Owner: one `DetachedRun` class (argv, env, record,
  finish), with the run-lifecycle helpers (`refuse_while_building`,
  `finish_file`, `start_detached`, `free_prefix`) in `progress.py` beside
  `Run`/`RunRecord`. **[done #692]** for the helpers but `start_detached`,
  which goes with the `DetachedRun`.
- The web builds `CommandHandler`s with a fake `argparse.Namespace`
  (`web/api/counts.py:32-34`, `maintenance.py:56-61`, `health.py:41`) and
  imports `cli.counts`, `cli.list.source_rows`, `cli.show.subsidiary_text`,
  `cli.pg_tune.pipeline_settings`, `cli._services`; `records.py:711`
  (library) imports `cli.viz.graph_data`. Results: counts has two data shapes
  (`cli/counts.py:221-259`; `web/api/counts.py:42-86`); record lookup is
  prepared twice (`cli/show.py:166-178, 214-215, 109`;
  `web/api/records.py:43-57, 125-129, 101`). Owner: counts on 3.6's `Target`;
  replay and journey text on `records.Journey`.
- Web streaming: `web/api/counts.py:93-122` and `maintenance.py:103-129` are
  the same generator; `sse()` is defined four times **[checked]**
  (`runs.py:350`, `counts.py:89`, `health.py:70`, `maintenance.py:93`).
  Owner: `AppState.stream(name, iterator)` and one `sse`.
- Artifact rows: `cli/_artifact_listing.py:46-111` (`Row`),
  `web/api/artifacts.py:65-87` (calls `cannot_make` per row although the
  status already carries `blocked`), `cli/list.py:113-125`. Owner: `Row`
  moves to `artifacts/`.
- Smaller: `cli/_services.postgres_settings` (18-31) re-derives
  `PostgresStorage.connection_settings` (`storage/postgres/base.py:316`), and
  `_services.py:56-97` has two copies of "try the configured db, then
  postgres"; `cache_defaults` (`base.py:309`) is re-derived in
  `cli/pg_tune.py:49-50` and, without the `caches` fallback, in
  `web/api/dashboard.py:23`, `cli/initialize.py:237, 285`,
  `cli/testinstall.py:159`; the worker log format string is in
  `_handler.py:237` and `_task_manager.py:80`, parsed in `web/api/runs.py:42`
  and `cli/_view.py:61`; `pipeline_process_status.txt` in `cli/build.py:509`
  and `dashboard.py:15`; `run_summary` in `dashboard.py:40` and `runs.py:208`;
  the `--from/--to` index arithmetic in `cli/build.py:328-331` and
  `update.py:156-160` (belongs on `StepsHandler`).
- Risk: low; imports move. About 200 lines.

### 3.9 Building a source's components; settings and record kinds

- **[done #643]** Components: `Config.instantiate` was eleven blocks of
  `importObject(cfg.get("xClass", default))` then `cfg["x"] = cls(cfg)`, with
  default class paths restated in `artifacts/cache.py` (the datacache),
  `class_fix_identifier`, `artifacts/download.py` and `config_schema.py`. Now
  one table, `config_schema.COMPONENTS`, that `instantiate` loops over, with
  `Config.component_path`, `component_class` and `build_component`; the
  schema reads its defaults from it. Three places first listed here were not
  copies: `records.instantiate_source` (a build-once guard),
  `artifacts/indexes.py` (no default, on purpose) and `cli/initialize.py`
  (the idmap's store class: a map, not a source component).
- **[done]** (`config_schema.SETTINGS`, `Config.settle_settings`; the
  catalogue's help text still says each default in words.)
  Machine directories: `ENV_SETTINGS` (`config.py:242`), eleven "unset:
  default; relative: under base_dir" blocks (`config.py:632-693`),
  `SystemCheck.DEFAULTED_DIRS` (`config_checks.py:122`), `config_schema.BASE`
  (`config_schema.py:69-110`). Owner: one table of settings (key, variable,
  default function, is a path) driving all four.
- **[done]** (`config_schema.RECORDS`, a `RecordType` each: where `Config`
  files it, whether it can be disabled, whether it names tables. `KEYS` and
  `CHECKS` stay tables by type beside what they hold: the catalogues are
  defined below the table and `config_checks` imports the schema; a test
  checks they cover the table.)
  Record kinds: the `handle_config_record` chain (`config.py:786-817`), the
  `forget` list (`:841`), `DISABLEABLE` (`:336`), `RECORD_TYPES`/`KEYS`
  (`config_schema.py:19, 406`), `CHECKS` (`config_checks.py:595`): a new kind
  edits five places. Owner: one registry `{type: (Config attribute, keys,
  check class, disableable)}`.
- Namespace and class tables: the internal-namespace tuple is built six times
  (`process/reference_manager.py:68-73, 813-815`, `merger.py:64`,
  `reidentifier.py:28-40`, `storage/idmap/snapshot.py:148`,
  `process/reconciler.py:95`): `Config.internal_namespaces`. The sixteen
  classes: `ok_record_types` (config), `RECORD_CLASSES`
  (`artifacts/ai_classes.py:28`), `PREFIX_BY_TYPE`
  (`sources/lux/qlever/mapper.py:31`), `SCHEMA_FILES`/`SCHEMA_ALIASES`
  (`process/validator.py:15-28`). "3… is AAT, Q… is Wikidata, http is a URI":
  `config.py:1158-1175`, `reidentifier.py:44-52`, `phases/reconcile.py:51-56`.
  `RecordMerger.should_merge` (`merger.py:1287-1301`) hand-rolls
  `Config.source_config`. `RELATIONS` is at `artifacts/ai_links.py:25` and
  `stores/pairs.py:26`. The "is this key typed" rule is written four times
  (`storage/idmap/abstract.py:205`, `postgres.py:337, 478`,
  `snapshot.py:487`): `_typed_key(..., yuid_ok=True)`.
- Risk: configuration loading only, apart from the reidentifier and merger
  reads, which must return the same tuples in the same order.

### 3.10 Artifacts

- Compiled stores: `generate` and the "leave out a bad row" protocol are
  written once per store: `artifacts/stores/pairs.py:97-176`,
  `record_fixes.py:188-277`, `rule_tables.py:48-118`,
  `entity_judgments.py:116-182` (60 to 90 lines each). Differences to keep:
  `EntityJudgments` raises on a bad judgment; `Pairs` logs only the first
  `LOGGED_BAD`. Owner: `CompiledStore` (`stores/base.py:150`) owns `generate`
  as a template (a subclass gives `compile()`: entries, extra dbs, counts,
  summary) plus `leave_out(member, origin, problem)` and `finish_bad(good)`;
  `artifacts/ai.py:448` (`_leave_out`) can share it. About 90 lines.
- Generators: `getty.DistinguishedFrom` (`artifacts/getty.py:182-253`) is
  `pairs.SparqlPairs` (`pairs.py:122-221`) again and can subclass it through
  `query_for`, keeping its strictness (a non-URI row is an error; direction
  kept). The `{file: thing}` check is written four times (`getty.py:204-210`,
  `pairs.py:156-161`, `wikidata.py:72-77`, `copied.py:279-284`);
  `record_problems` then raise opens `generate` in seven places; the
  `made_from[...]["note"]` block is in six. Owner: a `generate` wrapper on
  `ArtifactGenerator` and a `per_file_problems(record, key, what)` helper.
- Reading datacaches and copied files: "source not in the record's sources"
  plus `artifacts_cache.datacache(source)` (`places.py:190-194`,
  `periods.py:139-142`, `ndl.py:47-51`): `ArtifactGenerator.datacache(key)`.
  Files by suffix role (`places.py:155-188`, `periods.py:122-137`); JSON
  table to rows (`places.py:387-396`, `periods.py:239-245`,
  `copied.py:371-378`); the top node of `@graph` (`places.py:86-98`,
  `periods.py:85-97`); `LanguageTypes.aat_path/changed/record_problems`
  (`languages.py:97-118, 142-153`) repeat `CopiedFile`
  (`copied.py:124-158`).
- Sheets: rows are canonicalised and checked in `process/sheets.py:148-167,
  183-227` and again by `Pairs.compile` and `EntityJudgments.compile`;
  `FIX_FIELDS` is at `process/sheets.py:69` and `record_fixes.py:33`. Making
  the stores the only checker changes which rows land in `left_out` and the
  CSV content: ask Rob first.
- Risk: none to the build; store formats unchanged.

### 3.11 An update's work directory; the task managers

- `UpdateWork`: file-name constants and `read_json(...) if exists else
  default` are spread over `process/update/changes.py:43-60`,
  `identify.py:30-50`, `merge.py:50, 192-197`, `cascade.py:71-73, 161-183,
  310-323`, `export.py:97, 236-237`, `cli/update.py:203-248, 322-325`.
  **[checked]** `CHANGES_FILE` is defined in `tasks/reconcile_task.py:111`
  and `update/changes.py:43`, with a second reader at `reconcile_task.py:114`.
  The run label `%Y-%m-%d-%H%M%S` is at `changes.py:62`,
  `tasks/export_task.py:74-90`, `cli/_handler.py:53`, `cli/backup.py:141`.
  "Clusters a deleted member left" is the same expression at
  `update/merge.py:162-166` and `cascade.py:200-205`; the strict chunked
  lookup at `merge.py:155-160`, `cascade.py:113-118`, `changes.py:127-128`.
  Owner: one `UpdateWork` class (directory, label, typed accessors, 3.1's
  write) handed to every step. Best done after #633. About 120 lines.
- `ReconcileManager` and `MergeManager`: `tasks/reconcile_task.py:147-220`
  and `merge_task.py:91-165` share `recid` parsing, the single worker for a
  list, `unsliced`, `maybe_add`, the errors, `work_dir` handling and
  `recids_by_source[name][n::self.max_workers]`. Owner: a
  `RecordPhaseManager(TaskManager)` base. The `select_sources` functions in
  `phases/reconcile.py:33-89` and `merge.py:42-73` are set-up, not the loops,
  and share name validation and order. Risk: source order decides processing
  order and must be kept exactly. About 90 lines.
- `TaskManager` helpers: "append if not there" in seven managers (the base
  `maybe_add`, `_task_manager.py:254`, does not de-duplicate);
  `self.sources[n::self.max_workers]` in four; capping workers to
  `len(self.sources)` in four; `summary()` summing count dicts in three;
  "unsliced when one worker" rebuilt in export, validate and refetch. Owner:
  `add_source`, `my_share(n, items)`, `cap_workers`, `sum_results(keys)`.
  About 60 lines.
- Members of a YUID without update tokens, written five times
  (`process/identity_resolver.py:86, 1372, 1573`, `update/merge.py:57-68`,
  `records.py:422`): `AbstractIdmap.live_members(yuids)`. Identify logic: the
  helper only.
- Portal: `tag_portal` runs its own `ProcessPoolExecutor`
  (`phases/portal.py:185`), so its workers have no log, status or run files;
  `tasks/index_task.py:135-142` has another. Three walkers find "the ids a
  record references" (`reference_manager.py:511-542, 817-828`,
  `phases/portal.py:77-96`; `SKIP_KEYS` equals `SKIP_PROPS`); `snapshot_held`
  (`portal.py:225-240`) repeats `MergeManager.prepare_snapshot`
  (`merge_task.py:214-245`) **[done #694]** (gone: `PortalTagger.run` asks
  `IdmapSnapshot.usable_path`). Portal's hop walk is the reachability the
  reference graph already answers: an architect's question before any code.

### 3.12 Storage

- Postgres cache iterators: one loop written ten times
  (`storage/cache/postgres.py:684-827`), differing in column list, WHERE,
  ORDER BY, cursor size and whether `_read_barrier()` is called (the since
  and type ones do not; no comment says why). The type filter is built three
  times (779, 800, 820) with the concept list as a literal, repeating
  `CONCEPT_TYPES` (`cache/abstract.py:53`); the `mySlice >= maxSlice` check
  appears seven times. Owner: `PooledCache._stream(columns, where, params,
  order, size, keys_only)` and `_type_predicate(t)`. `FsCache`'s three
  `iter_records*` (`filesystem.py:418, 428, 448`) are `get()` over the key
  iterator and can be `AbstractCache` defaults. Risk: every phase reads
  through these; SQL text stays identical, and adding the barrier where it
  is missing is a separate change. About 80 lines.
- VACUUM, `clear`, table statistics per store: `idmap/postgres.py:1214,
  1230, 1330-1395, 1433, 2156, 2278`; `idmap/subsidiary.py:1145, 1152-1166`;
  `cache/postgres.py:1050, 1175, 1209-1236, 1238`. `ReferenceMap` and
  `NetworkOperationMap` also repeat `__init__`, `clear`, `backup_tables`,
  `iter_keys`, `_export_state`, `delete`, `has_item` (`idmap/postgres.py:1688,
  2113-2160` against `2217-2283`). Owner: on `PostgresStorage`, `_tables()`
  (default `backup_tables()`), `clear()`, `table_stats()`, `optimize()` with a
  hook for the autocommit connection; a single-table map base for the two
  maps. Maintenance only. About 80 lines.
- Subsidiary idmap, besides 1.1: `remint` (764-798) repeats `mint`'s two
  INSERTs (`postgres.py:594-606`); `_local_yuids` (572) is half of
  `get_multi`'s SQL (`postgres.py:492`); "delete a YUID with no members" is
  at `postgres.py:613, 1118, 1172, 1179` (`_delete_empty` exists).
- The distribution store is read without its class:
  `process/base/loader.py:498-530` and `process/utils/sniff.py:522-548` call
  `lmdb.open` directly **[checked]**, although `docs/modules.md` says only
  `storage/lmdb/distribution.py` opens such a file. Owner:
  `DistributionStore.items_with_prefix(prefix, raw=True)` and `count_prefix`.
  About 35 lines.
- External sort: `storage/idmap/snapshot.py:239-247` repeats
  `process/identity_resolver.py:174-177, 668` (`LUX_SORT_BUFFER`,
  `LUX_SORT_PARALLEL`, `LC_ALL=C`). One helper in `process/utils/`.

## 4. One job, several copies: needs a build or load to compare

### 4.1 Legacy `load()` loaders beside the loader DSL

- **[done]** GeoNames, LC, ORCID, VIAF and Wikidata are loaded by the DSL
  (`tabtext`, `index_entries`, a record's own time: #650-#655), and
  `Loader.load`, the `get_identifier_*` and `filter_line` hooks,
  `start_progress`, `reads_own_files`, `dump_type`, `uses_dsl`,
  `YulLoader.load` and the load manager's three-way dispatch are gone
  (#656). The loaders of the sources with no configuration record (section
  2) keep a `load()` nothing calls. Still to do on a build server: the
  full-size loads compared with the last ones.
- Copies: `process/base/loader.py:1381-1438` (`Loader.load`);
  `sources/wikidata/loader.py:44-140`; `sources/oclc/loader.py:51-121`;
  `sources/orcid/loader.py:136-181, 261-303`;
  `sources/geonames/loader.py:108-162`; the three-way dispatch in
  `process/tasks/load_task.py:131-151`. Each opens by compression, slices with
  `x % maxSlice - slicen`, defers commits, reports progress and checkpoints
  per record, which `Loader.process` (`loader.py:1302`) already does.
- Owner: each becomes a DSL format step (as `BnfLoader`, `DnbLoader`,
  `PleiadesLoader` and `WmLoader` are), with index rows written from a
  `post_store_record` hook; then `Loader.load`, `get_identifier_raw/json`,
  `filter_line` and the dispatch go.
- Also: `GnLoader` builds Linked Art itself
  (`sources/geonames/loader.py:140-158`), repeating `GnMapper`
  (`geonames/mapper.py:103-131`), which passes loader records through
  (`:33-38`).
- Check: the datacache content must be identical; the Wikidata, VIAF and
  ORCID loads are full size and need a build server. About 250 to 300 lines.

### 4.2 Reconcilers

- **[checked]** `WdReconciler.reconcile` (`sources/wikidata/reconciler.py:15-103`)
  and `ViafReconciler.reconcile` (`sources/oclc/reconciler.py:34-136`) are
  one method: they differ in the truth marker (`wikidata.org/` against
  `/viaf/`), in log wording, and in Wikidata alone dropping `viaf:` and
  `geonames:` votes. Owner: a vote reconciler in
  `process/base/reconciler.py` with `truth_marker`, `ext_hash` and
  `distrusted_prefixes = ()` class attributes. About 90 lines.
- `should_reconcile`, four copies (`sources/lc/reconciler.py:5-28, 31-51`;
  `sources/getty/reconciler.py:39-63, 66-83`), differing in the type list and
  a URI prefix. Owner: `reconcile_types` and `already_prefix` class
  attributes on `LmdbReconciler`. About 60 lines.
- This is reconcile logic: a verbatim move, with tests pinning both
  reconcilers before it, and a reconcile run compared after it.

### 4.3 Mappers

- **[done]** for LC, DNB, BnF (the XML mapper), VIAF and Wikidata:
  `Mapper.time_span` and `Mapper.dated_event`, `WdMapper.time_span` for
  Wikidata's dates. Left as they are, each for a reason: spans made of two
  dates (DNB's and VIAF's active periods, Wikidata's start and end time);
  bne (always makes the birth, and names the death by another field); isni
  and japan (their helpers read dates their own way); the unconfigured
  sources (2.2) and the JSON-LD `BnfMapper` (2.4).
  A dated event from a date string (try `make_datetime`, then Birth, Death,
  Formation or Dissolution with a TimeSpan and display name) at about 25
  sites: `sources/lc/mapper.py:619-630, 696-707, 920-931, 949-960`;
  `dnb/mapper.py:33-43, 67-77, 106-116, 187-196, 206-215`;
  `bnf/mapper.py:81-121`; `oclc/mapper.py:221-268`;
  `wikidata/mapper.py:474-486, 504-514, 568-578, 608-618, 822-829, 905+`;
  `bne/mapper.py:173-204`; private helpers already in snac, isni
  (`isni/mapper.py:83-98`), japan (`japan/mapper.py:74-95`), fast, artic.
  Differences to keep per site: the guard (`if b` against `if b and e`),
  whether a display name is added, Wikidata's precision. Owner:
  `Mapper.dated_event(top, prop, cls, text, display=..., require_end=False)`
  and `Mapper.time_span(text)` on `process/base/mapper.py`. About 200 lines.
- **[done]** for `LcMapper.graph_root`, which the mapper's `transform` and
  the index loader's `acquire_record` both call. **The rest is dropped**
  (Rob, 2026-12-23): the SKOS label blocks are not the same code, the
  second `reconstitute` goes with 2.4, and the list idiom saves a line a
  site. No `JsonLdMapper`.
  JSON-LD plumbing: `if type(x) != list: x = [x]` about 70 times (lc, bnf,
  dnb, bne, getty, ...), while `isni/mapper.py:35-66` has `as_list`,
  `literals`, `uris` privately; SKOS labels to names
  (`bne/mapper.py:33-67`, `bnf/mapper.py:370-395`, `lc/mapper.py:203-252`,
  japan's `add_name`); `reconstitute` (`lc/mapper.py:315-333`,
  `bnf/mapper.py:305-321`); `LCIndexLoader.acquire_record`
  (`sources/lc/index_loader.py:10-46`) copies `LcMapper.transform`'s preamble
  (`lc/mapper.py:131-161`). Owner: a `JsonLdMapper(Mapper)` base;
  `LcMapper.graph_root(record)` called by both. About 150 lines.
- **[done]** (`sources/yale/unit_mapper.py`: `UnitMapper`, with
  `ACCESSION_TYPES`, `is_collection_item`, `mark_collection_item` and
  `drop_without`.) Yale units: "Collection Item" classification in four mappers
  (`sources/yale/yuag/mapper.py:134-152`, `ypm:109-128`, `ycba:83-101`,
  `library:150-183`), differing in which AAT ids count; "drop entries lacking
  id/content" loops throughout. Owner: a `UnitMapper(Mapper)` with
  `mark_collection_item(data, accession_types)` and `drop_without(items,
  key)`. About 70 lines.
- **[done]** (`Mapper.parse_xml`, with the root XPath in the mapper's
  `XML_ROOT`.) `parse_xml` in `bnf/mapper.py:36` and `oclc/mapper.py:119` is the same 12
  lines apart from the root XPath.
- Check: map a sample of every touched source before and after and compare
  the records; then a build.

### 4.4 Update export against build export

`process/update/export.py:201-226` (`marklogic_line`, `discovery_lines`)
restates the per-record steps of `process/phases/export.py` (185-197,
241-246, 287-303), with small drift: the event key (`uuid_of(yuid)` against
`row_key(rec)`), and the update always hands the mapper a deep copy. The
MarkLogic half waits for MarkLogic to go; the QLever half is `NtFile.lines`
made callable without a file. Output must be byte-identical.

## Looked at and not duplicated

So they are not investigated again:

- An update's merge and reconcile: the same `merge_slice` and
  `reconcile_slice` as a build.
- Backup, restore and portable copies: written once (`Backup`,
  `PostgresStorage`, `PortableCopy`).
- `ConnectionPool` (caches) and `shared_connection` (maps): two mechanisms,
  the difference documented in both.
- Downloader, transfers, acquirer: which files, how they move, cache-fetch-map.
- `artifacts/stores/pairs.py` and `artifacts/pairs.py`; `artifacts/indexes.py`
  and `storage/lmdb/index.py`; `artifacts/cache.py` and `storage/cache/`.
- `sources/lux/final/mapper.py` and the QLever mapper: different jobs.
- `fix_identifier` overrides; the three Wikidata tables in
  `sources/wikidata/base.py`; the Yale `ArchiveJsonLoader` subclasses; the
  thin downloader subclasses.
- Run listing and state (CLI watch, `BuildView`, web runs all read
  `progress.Run/Runs/LogTailer`); timing numbers (both views render
  `timing_report`); config display and writes (`config_store.ConfigRecords`).
- `cli/upload.py` against `backup.py`/`restore.py`: different abstractions.
- `in_batches`: used everywhere (about 45 call sites).
- `Reidentifier._node_keys` against `process_entity`: a deliberate mirror,
  commented; `reidentifier.py:322`'s inline `split("##qua")`: deliberate,
  measured.
- No configuration key is read with two different defaults; only the class
  paths of 3.9 are repeated.

Not read in full, so no claim is made about them: `cli/initialize.py`,
`testinstall.py`, `interactive.py`, `web/app.py`, `web/security.py`,
`process/collector.py`, `validator.py`, `process/base/mapper.py`,
`process/utils/period_spans.py`, `marc.py`, `xpath_ops.py`,
`storage/postgres/pg_tune.py`, and the insides of `RecordMerger.merge_*`.
