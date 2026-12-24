# Structure tasks (2026-12-24): for implementing agents

**No task starts until Rob has approved it.** The proposals, their reasons and
the decisions Rob must make are in `docs/structure-2026-12-24.md`; the numbers
here are the same. A task that "waits on" a decision is not started until that
decision is recorded in the review document.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against `main`.
  **Never stack PRs.** Where a task depends on another, wait until that one is
  merged, then branch from `main`.
- Read `CLAUDE.md` and the task's `docs/modules.md` sections first. Line
  numbers below are from `main` at `2ac5f9e2`; find the symbols by name.
- **Confirm the item before changing anything**: run the greps the task gives
  and compare with what it says. If the code has moved on, stop and report.
- These are moves. No behaviour change to reconcile, identify, merge or export
  logic. Method bodies move verbatim unless the task says otherwise.
- Never edit a `with timer.stage(...)` block. The loops in `process/phases/`
  are not edited. Where a task names a set-up line in a phase file, that line
  and nothing else in the file changes.
- No shim: when a function becomes a method, the function is deleted and every
  caller (package, tests, docs) changes in the same PR. Check with
  `grep -rnw <old name> lux_pipeline tests docs` that nothing is left.
- Store class paths, backup formats and manifest file names do not change. No
  task below renames a class a configuration record names; confirm with
  `grep -rn '<ClassName>' ../pipeline-configs/subs ../pipeline-configs/system`
  and say so in the PR ("pipeline-configs: no change").
- A component's `__init__` opens no files. Library code never prints. Every
  record is processed by exactly one worker.
- A base class change is marked **BASE CLASS** and needs Rob's approval of
  that proposal specifically.
- Tests: write the new tests first, then run `python -m pytest tests/ -q`
  (Python `/Users/rs2668/Development/ENV/bin/python`). Build tests on
  `tests/webui_fixtures.py`, never on `docs/sample_config` or pipeline-configs.
- Docs: correct each `docs/modules.md` section the change makes wrong, in the
  same PR; tick the item in `docs/structure-2026-12-24.md`
  (`**[done #nnn]**`), and in `docs/duplication-2026-12-23.md` where the task
  says it closes part of an item there.
- The PR body says what changed, the test counts, what was not verified, and
  the pipeline-configs note.

## Dependencies at a glance

| Task | After | Waits on decision |
|---|---|---|
| A1 | none | A1 (name and home) |
| A2a | none | A2 (home; method or attribute) |
| A2b | A2a merged | A2 |
| A3 | none | A3 (home) |
| B1 | A1 merged | B1 (the set-up line; module) |
| B2 | none | B2 (supported; the set-up line) |
| C1 | B2 merged | C1 (a, b or c) |
| C2 | the MarkLogic export removed | C2 |
| C3 | none | C3 (base class) |
| D1 | the #650-#656 full-size loads compared | D1 (base class; when) |
| D2 | none | none |
| E1 | dup list 3.10's generator bullet, if it is being done | E1 |
| E2 | none | E2 (base class) |
| E3 | none | E3 (`write_slice`) |
| F1 | dup list 3.7 merged | F1 (order) |
| F2 | none | F2 |
| G1 | none | none |

A1, A2a, A3, B2, D2, E1, E2, G1 touch disjoint files and can run in parallel.

---

## A1. `WorkFiles`

**Files and symbols.**
- New: `lux_pipeline/process/work_files.py`.
- `process/reference_manager.py`: `METATYPES_SLICE`, `REFERENCES_FILE`,
  `_temp_dir`, `metatypes_path`, `metatypes_pattern`, `references_path`
  (`:22-52`); `ReferenceManager.__init__`, `write_metatypes`,
  `merge_metatypes`, `write_done_refs`, `iter_done_refs`.
- `process/identity_resolver.py`: `assertions_pattern` (`:68`); the file name
  in `IdentityResolver.__init__` (`:210-216`); `_writer` (`:255-258`);
  `resolve_identity` (`:1211`); `_incremental_files` (`:1363`).
- `process/update/work.py`: `WorkDir.ASSERTIONS`, `assertion_files`.
- Callers: `process/phases/reconcile.py:25, 163` (`write_refs`, not a loop);
  `process/tasks/reconcile_task.py:60, 66, 293-297`;
  `process/tasks/merge_task.py:58, 171, 196`; `process/update/merge.py:39, 92`;
  `cli/metatypes.py:20, 36`; `cli/write_refs.py:23, 53`.

**Target.**

```python
class WorkFiles:
    """The directory reconcile, identify and merge hand files to each other
    in, and every name in it: a build's is temp_dir, an update's P/work."""
    ASSERTIONS = "assertions-{}.tsv"
    METATYPES = "metatypes-{}.json"
    REFERENCES = "reference_uris.txt"

    def __init__(self, path): ...
    @classmethod
    def for_run(cls, cfgs, work_dir=None): ...   # work_dir or cfgs.temp_dir
    def file(self, name): ...
    def made(self): ...                 # os.makedirs(self.path, exist_ok=True); returns self.path
    @staticmethod
    def slice_tag(my_slice): ...        # my_slice if my_slice > -1 else "single"
    def assertions(self, my_slice=-1): ...
    def assertions_pattern(self): ...   # glob.escape(self.path) + "assertions-*.tsv"
    def assertion_files(self): ...      # sorted(glob.glob(...))
    def metatypes(self, my_slice=-1): ...       # creates the directory
    def metatypes_pattern(self): ...            # creates the directory
    def references(self): ...                   # creates the directory
```

`class WorkDir(WorkFiles)` in `process/update/work.py`: keeps `NAME`,
`RUN_PREFIX`, its own file constants, `of(prefix)`, `read`, `write`,
`merge_list` and the rest; loses `ASSERTIONS` and `assertion_files` (inherited;
its `ASSERTIONS` was the glob, so check every reader of `WorkDir.ASSERTIONS`).

**Steps.**
1. Tests first (`tests/test_work_files.py`): each name for a sliced and an
   unsliced run, for `temp_dir` and for a given directory; `metatypes()`,
   `metatypes_pattern()` and `references()` create the directory,
   `assertions()` and `assertions_pattern()` do not; a path with glob
   characters is escaped in the patterns.
2. Write `WorkFiles`. Make `WorkDir` a subclass.
3. `ReferenceManager.__init__`: keep the `work_dir=None` parameter and the
   `work_dir` attribute; add `self.files = WorkFiles.for_run(configs,
   work_dir)`. Replace the four function calls in its methods.
4. `IdentityResolver.__init__`: the same; `self.filename =
   self.files.assertions(my_slice)`. `_writer` keeps "create the directory
   only when `work_dir` was given". `resolve_identity` reads
   `WorkFiles.for_run(self.configs).assertion_files()` (**`temp_dir` always**,
   as now, even when the resolver has a `work_dir`). `_incremental_files`
   reads `self.files.assertion_files()`.
5. `write_refs` (`phases/reconcile.py:163`): return
   `ref_mgr.files.references()` when no `work_dir` is given, else the given
   directory's; the result must equal today's for all four combinations of
   `ref_mgr` and `work_dir`. Nothing else in the file changes.
6. Change the remaining callers. Delete the five functions and the two
   constants. No shim.

**Must stay identical.** Every path string; which calls create the directory;
`reconcile_slice`, `merge_slice`, `ReferenceManager` and `IdentityResolver`
signatures.

**Tests that change.** None should need to (they name files, not the
functions; `grep -rn 'metatypes_path\|references_path\|assertions_pattern'
tests` was empty at `2ac5f9e2`). Run in particular `test_update_*.py`,
`test_merge_task.py`, `test_reference_queue_batching.py`,
`test_cli_small_commands.py`, `test_assertion_log_lifecycle.py`.

**Docs.** `docs/modules.md`: "`cli/update.py`, `process/update/`" (the
sentence listing what takes `work_dir=None`), "`cli/identify.py`, ...,
`write_refs.py`", "`process/tasks/reconcile_task.py`", "`process/tasks/merge_task.py`".
`docs/codebase.md`: add `work_files` to the `process/` list.

**Verify.** Tests only; no full-size run needed (paths).

---

## A2a. `Runs`, `Run`, `RunRecord` methods

Closes the "run-lifecycle helpers" part of dup list 3.8.

**Files and symbols.** `cli/_handler.py:37-325` (see the table in the review
document); `progress.py` `Run`, `RunRecord`, `Runs`; `log.py`.

**Target (in `progress.py`).**

```python
DRIVER_COMMANDS = ("build", "update")
NOT_BUILDS = ("download",)
DOWNLOAD = "download"
RUN_EXTRA_ENV = "LUX_RUN_EXTRA"

class Runs:
    @classmethod
    def of(cls, cfgs): ...                      # Runs(getattr(cfgs, "log_dir", None))
    def default_prefix(self, command): ...      # "<log_dir or .>/<command or task>-<timestamp>"
    def free_prefix(self, command, taken=()): ...
    def refuse_while_building(self, command, force=False, window=RUNNING_WINDOW, now=None): ...
    def refuse_while_downloading(self, sources, command, force=False): ...

class Run:
    def finish_unfinished(self, exit, error=None): ...   # finish_file

class RunRecord:
    @staticmethod
    def exit_code(exc): ...
    @staticmethod
    def extra_from_env(): ...                   # run_extra
    @classmethod
    def for_command(cls, prefix, args, **fields): ...    # argv as typed, parent, extra
    def finish_from(self, exc=None): ...        # finish_record; never raises
```

In `log.py`: `send_driver_log_to(prefix, log_level="INFO")` (today's
`ensure_driver_log` and `driver_log_handler`). `log.py` may import `Run` from
`progress.py` (which imports only `process/utils/io`); check there is no
cycle. `command_argv(args)` becomes part of `RunRecord.for_command`.
`last_lines` / `last_line` move to `process/utils/io.py`.

`lux_argv` and `start_detached` stay in `cli/_handler.py` for A2b.

**Steps.**
1. Tests first: move the existing tests of these functions
   (`grep -rlw 'refuse_while_building\|free_prefix\|finish_file\|default_prefix\|ensure_driver_log\|run_extra' tests`,
   about twelve files) to call the methods. Add one for
   `RunRecord.for_command` and `finish_from` (success, an exception, an
   interrupt, `SystemExit(0)`).
2. Move the bodies verbatim. `refuse_while_building`'s body does not change
   except `runs = self`.
3. `finish_record(record, exc, prefix)` re-reads the worker count from
   `prefix`: `finish_from` takes it from `self.data["prefix"]`. Callers that
   passed `record=None` guard it themselves.
4. Change the callers: `cli/_entry.py`, `_background.py`, `_steps.py`,
   `update.py`, `build.py`, `artifact.py`, `load.py`, the commands
   that call `refuse_while_building`, `web/runner.py`, `web/api/config.py`,
   `web/routers/config.py`, `runtime.py:215` (a docstring). The count of
   commands is fourteen at `2ac5f9e2`; grep for the current list.
   `CommandHandler.start_record` (`_handler.py:401-429`) and
   `_entry.start_record` build their record with `RunRecord.for_command`.
5. Delete the functions. `web/` must no longer import `cli._handler` for
   these (`grep -rn 'cli._handler' lux_pipeline/web`).

**Must stay identical.** Every message `refuse_while_building` raises or
logs; the fields of `run.json`; exit codes.

**Docs.** `docs/modules.md`: "`progress.py`", "`cli/_entry.py`,
`_handler.py`, `help.py`", "A run's directory", "`cli/update.py`,
`process/update/`" (it names `_handler.refuse_while_building` and
`DRIVER_COMMANDS`), "`web/`, `cli/serve.py`" (`_handler.run_extra`,
`_handler.NOT_BUILDS`). `docs/web.md`, `docs/rebuild.md`: grep for the names.

**Verify.** Tests. By hand on a development machine with
`LUX_BASEPATH=../pipeline-configs/system`: `lux build --dry-run`, and `lux
identify --help`. Not verifiable locally: a real build refusing a second
command; say so.

## A2b. `DetachedRun`

After A2a is merged. This is dup list 3.8's "detached run" bullet; that list
marks it **Opus writes, Fable reviews**.

**Files.** `cli/_background.py:51-128`; `web/runner.py:77-97, 126-146,
261-277`; `cli/_handler.py` `lux_argv`, `start_detached`; `cli/_steps.py`
(`lux_argv` only).

**Target (in `progress.py`).**

```python
class DetachedRun:
    """One `lux` command started as a process of its own."""
    def __init__(self, prefix, command, shown, *, python=None, cwd=None, extra=None,
                 keep_parent=True, provisional=False): ...
    @staticmethod
    def lux_argv(python=None): ...
    def env(self, stdout, **more): ...
    def start(self, tail, stdout=None): ...     # Popen in its own session; writes the record
    def finish(self, code, error=None): ...     # Run(prefix).finish_unfinished
```

**Differences to keep as arguments, not unify.** The web sets the working
directory and `LUX_BASEPATH`, drops `LUX_PARENT_RUN`, writes the record before
the start and reaps in a thread. `--background` keeps the parent, writes a
provisional record after the start (so it has the pid), sets
`LUX_BACKGROUND_CHILD`, and waits 15 s. One `--my-worker` slice writes no
record.

**Tests.** `tests/test_cli_background.py`, `test_web_commands.py`,
`test_web_runs.py`, `test_web_security.py` must pass unchanged in meaning.

**Docs.** `docs/modules.md` "`web/`, `cli/serve.py`" and the `--background`
text in "`cli/_entry.py`, ...". `docs/cli.md` if it names `_background`.

**Verify.** By hand: `lux -b list`, and a command started from `lux serve`.

---

## A3. One `EnvFile`

**Files.** `runtime.py:33-125`; `cli/_env_file.py`; `cli/initialize.py:107`;
`cli/testinstall.py:129`; `cli/_entry.py:150`.

**Target.** `lux_pipeline/env_file.py` (or as Rob decides) with `EnvFile` and
`EnvHome` moved from `cli/_env_file.py`, and on `EnvFile`:

```python
PREFIX = "LUX_"
def problem(self): ...            # dotenv_problem
@property
def values(self): ...             # read_dotenv, with its warn_once
@classmethod
def named(cls, value): ...        # resolve_env; FileNotFoundError as now
@classmethod
def found(cls): ...               # [EnvFile] of ./.env then ~/.lux/.env that exist
def use(self, replace=True): ...  # today's EnvFile.use
```

`runtime.get_basepath` and `runtime.use_env` keep their names and docstrings
and call these. `EnvFile.basepath` reads `self.values.get("LUX_BASEPATH", "")`
(check `tests/test_cli_initialize.py` for a file `dotenv_values` reads
differently from the hand parse; if one exists, keep the hand parse and say
so). `cli/_env_file.py` is deleted.

**Must stay identical.** The order of precedence; which files are refused and
the warning texts; that only `LUX_` variables are read; `LUX_ENV_FILE`.

**Tests.** `tests/test_env_settings.py`, `test_cli_entry.py`,
`test_cli_initialize.py`. Add: `EnvFile.problem()` for another user's file
and a group-writable one.

**Docs.** `docs/modules.md` "`runtime.py`"; `docs/install.md` if it names the
functions.

---

## B1. `AssertionLog`

After A1 is merged. Waits on B1's decisions.

**Files and symbols.** `process/identity_resolver.py`:
`IdentityResolver.__init__` (`:162-218`), `shorten`, `expand`, `_writer`,
`write_record`, `_refuse`, `close`, `_presort`, `_sort_env` (`:221-331`), the
class attributes `refused`, `refused_example` and the comments at `:139-160`.
`process/phases/reconcile.py:243`. `process/update/identify.py:69`,
`process/phases/identify.py:29` (resolvers: unchanged calls).

**Target.**

```python
class AssertionLog:
    """One reconcile slice's append-only log of sameAs assertions ..."""
    refused = 0
    refused_example = None

    def __init__(self, configs, idmap, my_slice=-1, work_dir=None): ...   # opens nothing
    def shorten(self, uri): ...
    def write_record(self, rec): ...
    def close(self): ...
    # private: _writer, _refuse, _presort
```

`IdentityResolver.__init__(self, configs, idmap, work_dir=None, files=None)`:
no `my_slice`, `max_slice`, `filename` or `fh`. `shorten`, `expand` and
`_sort_env` are needed by both: put them on one small base in the module
(`class _ShortUris` with `shorten`, `expand`, `sort_env`, taking the idmap's
`prefix_map_in` / `prefix_map_out`) that both classes extend. Do not copy
them.

**Steps.**
1. Tests first: in `tests/test_assertion_log_lifecycle.py`,
   `test_identify_sorts.py`, `test_identity_streaming.py`, `test_identity.py`,
   `test_untrusted_input.py`, `test_update_identify.py`, change each
   construction that is a writer (a slice number, or `write_record` / `close`
   called on it) to `AssertionLog`. Add: an `IdentityResolver` has no
   `write_record`; constructing either creates no file.
2. Move the methods verbatim. `write_record`'s body does not change by a
   character.
3. `process/phases/reconcile.py:243`: `assertion_log = AssertionLog(cfgs,
   idmap, my_slice, **in_work_dir)` and the import. **Nothing else in that
   file.** The loops' `assertion_log.write_record(rec2)` and
   `assertion_log.close()` are untouched.
4. Remove the comments that explain the double role (`:139-142`, the first
   paragraph of the class docstring, `:1205-1208`); keep `_writer`'s history
   in `AssertionLog._writer`.

**Must stay byte-identical.** The assertion files (lines, order, the presort),
and `resolve_identity`'s and `apply_incremental`'s results.

**Not in this task.** `cluster`, `assign`, `fetch_prior`, `apply_assignments`
(dup list 2.6); any change to `resolve_identity` or `apply_incremental`.

**Docs.** `docs/modules.md`: "`process/phases/reconcile.py`",
"`process/phases/identify.py`", "`cli/update.py`, `process/update/`".
`docs/codebase.md`: the `identity_resolver` line.

**Verify.** Tests, including `LUX_TEST_RAY=0`. **Needs databox_dev**: one
`lux reconcile` then `lux identify` of a small source set before and after,
with the `assertions-*.tsv` files compared (`cmp`) and identify's stats equal.
Say in the PR if that was not run.

---

## B2. `IdmapSnapshot`

**Files and symbols.** `storage/idmap/snapshot.py`: `snapshot_path`,
`supported`, `discard`, `_sort`, `_lines`, `_clusters`, `build`, `read_meta`,
`problem`, `reader`. Callers: `process/tasks/merge_task.py:227-244`;
`process/tasks/reconcile_task.py:391`; `process/phases/merge.py:114` (set-up
line); `process/phases/portal.py:118, 225-240`; `process/phases/identify.py:56-68`;
`cli/counts.py:166-180`; `cli/write_refs.py:51`;
`sources/wikidata/uploader.py:370-374`; `storage/idmap/postgres.py:316-319`.

**Target.**

```python
class IdmapSnapshot:
    """The read-only snapshot of an identity map: where it is, whether it
    answers for the map as it is now, making it, reading it."""
    def __init__(self, cfgs, idmap, map_name=None): ...   # opens nothing
    @property
    def path(self): ...            # <indexes_dir>/idmap/<map name>.lmdb
    @property
    def supported(self): ...       # as Rob decides (review, B2)
    def meta(self): ...            # read_meta
    def problem(self): ...
    def discard(self): ...
    def build(self, work_dir=None): ...
    def ensure(self): ...          # "live" | "current" | "made" | "failed"; logs as merge does
    def usable_path(self): ...     # path when problem() is None, else None; never raises
    def reader(self, what="", quiet=False): ...
    # private: _dump(td), _sort(td), _write(td)   (build's three parts)
```

`Codec`, `SnapshotFile`, `SnapshotIdMap`, `ReadOnlyIdMapError` and the
constants are unchanged. `_sort`, `_lines`, `_clusters` become private methods
or stay private functions used by `build` only.

**Steps.**
1. Tests first: change `tests/test_idmap_snapshot.py`, `test_wikidata_ids.py`,
   `test_pinned.py`, `test_cli_small_commands.py` to the class. Add `ensure()`
   for each of its four results and `usable_path()` for a missing, a stale and
   a current snapshot.
2. Move the bodies. `build` keeps its order of work, its temp directory
   (`work_dir or cfgs.temp_dir`), its meta and its log lines.
3. `MergeManager.prepare_snapshot` keeps its own `"live"` / `"skipped"`
   branches and calls `ensure()` for the rest; its log messages stay.
   `identify.make_snapshot` calls `build()` in its own try (its message
   differs from merge's: keep it).
4. `process/phases/merge.py:114`: `idmap = IdmapSnapshot(cfgs,
   idmap).reader("merge")`. That line only.
5. `PostgresIdMap._members_changing`: `IdmapSnapshot(self.configs, self,
   name).discard()`.
6. Delete the module functions.

**Must stay identical.** The file's path, format, meta keys and every log
line; `reader` falling back to the live map with the same message.

**Docs.** `docs/modules.md` "`storage/idmap/snapshot.py`",
"`process/tasks/merge_task.py`, `cli/merge.py`", "`process/phases/identify.py`",
"`sources/wikidata/uploader.py`".

**Verify.** Tests. On databox_dev (owed, not blocking): `lux counts --map`
shows the snapshot line as before.

---

## C1. `PortalTagger`

After B2 is merged. Waits on C1's decision; this task is option (a).

**Files.** `process/phases/portal.py` (all of it); `cli/portal.py`;
`sources/lux/qlever/mapper.py:19` and `sources/lux/marklogic/mapper.py:13`
(the import of `portal_tags` only; the MarkLogic mapper is otherwise not
touched).

**Target.**

```python
class PortalTagger:
    KEY = "portal"
    MAX_DISTANCE = 4
    SKIP_KEYS = ("equivalent", "access_point", "conforms_to")

    def __init__(self, cfgs, workers=None): ...
    @classmethod
    def sources(cls, cfgs): ...        # portal_sources
    @classmethod
    def tags(cls, cfgs): ...           # portal_tags
    def run(self, sources=None): ...   # tag_portal -> (reached, tagged)
    def distances(self, source): ...   # portal_distances
    def roots(self, source, my_slice=-1, max_slice=-1, batch=1000): ...
    @classmethod
    def walk(cls, node, distance, distances, added, top=False): ...
    def parallel(self, fn, slices, *extra): ...
```

The three worker entry points (`source_roots`, `process_recids`,
`set_portal`) stay module-level functions, since a spawned process imports
them by name; each builds `PortalTagger(runtime.get_configs())` and calls a
method. `snapshot_held` is replaced by `IdmapSnapshot(cfgs,
cfgs.get_idmap()).usable_path()` in a try, as now.

**Must stay identical.** Which records are tagged and with what; the worker
count default; the log lines.

**Tests.** `tests/test_sheets_portal.py`, `test_pinned.py`.

**Docs.** `docs/modules.md` "`process/phases/portal.py`, `cli/portal.py`".

**Verify.** Tests. **Needs databox_dev** for a real check: `lux portal` after
a build, with the count of tagged records equal to the build's last.

---

## C2. `ExportFile`

Not before the MarkLogic export (`export_slice`) is removed, unless Rob
decides otherwise.

**Files.** `process/phases/export.py`: `EXTENSIONS`, `export_stem`,
`export_path`, `stale_patterns`, `_open`, `_line`, `TripleFile` and its two
subclasses, `export_used`, `export_cache_slice`.
`process/tasks/export_task.py:260-325, 374-399`.

**Target.**

```python
class ExportFile:
    def __init__(self, out_dir, stem, fmt, gz=True, gzip_level=GZIP_LEVEL,
                 my_slice=-1, max_slice=-1): ...
    @staticmethod
    def stem(source, cache, mapper=None, used=False): ...
    @property
    def path(self): ...
    def stale_patterns(self): ...
    def __enter__(self): ...
    def __exit__(self, *exc): ...      # closes; removes the file when nothing was written
    def write(self, key, text): ...    # the jsonl or tabjson line
```

`TripleFile(ExportFile)` keeps `lines(rec)` and its counts.

**Must stay byte-identical.** Every file name and every line written;
`export_triples_slice`'s loop and its `timer.stage` blocks are not edited.

**Tests.** `tests/test_export_*.py`. **Docs.** "`process/phases/export.py`",
"`process/tasks/export_task.py`, `cli/export.py`".

---

## C3. Index checks on `LazyIndexes` **BASE CLASS**

**Files.** `process/base/reconciler.py:352-426`; `process/reconciler.py:32`;
`process/tasks/reconcile_task.py:58-59, 81-100, 218-225`; `artifacts/cache.py`.

**Target.**
- `ArtifactCache.unusable(name)` (today's `index_unusable(cache, name)`).
- `LazyIndexes.configured_indexes(cfgs)` (classmethod; `reconciler_indexes`).
- `LazyIndexes.skip_unusable(cache, artifacts)`: returns `[(source, which,
  artifact)]` for this reconciler. `process/reconciler.py` loops over its
  reconcilers and calls it on each that is a `LazyIndexes`.
- `ReconcileManager.unusable_indexes()` (the one caller of the function).

**Must stay identical.** Which indexes are skipped or refused, and the
messages. No existing method of `LazyIndexes` changes.

**Tests.** `tests/test_index_artifacts.py`. **Docs.**
"`process/tasks/reconcile_task.py`, `cli/reconcile.py`", "`artifacts/indexes.py`, ...".

---

## D1. `InputEntry` and `IdentifierRule` **BASE CLASS**

Waits on D1's decisions and on the databox_dev comparison of the #650-#656
loads.

**Files.** `process/base/loader.py`: `IDENTIFIER_SOURCES`,
`IDENTIFIER_STEPS`, `DEFAULT_IDENTIFIER_FORM`, `_OUTSIDE`; `Loader`
`extract_identifier`, `name_identifier`, `shape_identifier`, `_skip_outside`,
`entry_identifier`, `configured_identifier`, `configured_entries`,
`configured_type`, `entry_include`, `configured_include`, `configured_slice`,
`entry_slice`, `override_file`, `prepare`, `_load_files`, `tab_prefix`,
`file_level`, `included`.

**Target.**

```python
class IdentifierRule:
    def __init__(self, source, fields, form, namespace=""): ...
    @classmethod
    def parse(cls, value, spec, who, namespace): ...   # entry_identifier; None for today's rule
    def of_record(self, data): ...    # the fields in order, shaped; _OUTSIDE; None
    def of_name(self, name): ...      # None when the rule reads the record
    def shape(self, value): ...       # shape_identifier

class InputEntry:
    def __init__(self, path, spec, slice="records", include=None, identifier=None): ...
    @classmethod
    def parse(cls, entry, loader): ...           # one input_files entry
    @classmethod
    def configured(cls, loader, load_type): ...  # the config's one entry, or None
    @property
    def file_level(self): ...
```

`Loader.my_files` is a list of `InputEntry`; `self._identifier_rule` an
`IdentifierRule` or None. `Loader.extract_identifier(data)`,
`make_identifier(value)`, `prepare(...)`, `make_json`, the `iterate_*`
methods and `should_*` hooks **keep their names, signatures and meaning**:
about fifteen source loaders override them (`grep -rn 'def extract_identifier\|def
make_identifier\|def prepare' lux_pipeline/sources`).

**Steps.**
1. Confirm nothing outside `loader.py` calls `entry_*` / `configured_*`
   (`grep -rn 'configured_\(entries\|type\|include\|slice\|identifier\)\|entry_\(identifier\|include\|slice\)' lux_pipeline tests | grep -v process/base/loader.py`;
   empty at `2ac5f9e2`), and find every reader of `my_files` and of an
   `info[...]` key (`sources/geonames`, `orcid`, `yale/library` override
   `prepare`).
2. Tests first: unit tests of `IdentifierRule.parse` for every error message
   in `entry_identifier` (word for word), and of `of_record` / `of_name` /
   `shape`.
3. Move the code. Each `ValueError` text is unchanged.
4. Sources that read `info["path"]` or set `my_files` change to the class.

**Must stay identical.** The identifier every record is stored under; which
records are skipped as outside the namespace and the warning; the slicing; all
error messages.

**Tests.** `tests/test_loader_dsl.py`, `test_loader_dsl_hooks.py`,
`test_loader_file_slicing.py`, `test_load_task.py`,
`test_load_nothing_configured.py`, and each source's loader test.

**Docs.** `docs/modules.md` (grep `input_files`), `docs/loader-dsl.md` where
it names a method, `docs/codebase.md` "The loader's input_files grammar".

**Verify.** **Needs databox_dev**: `lux load` of one source of each shape
(a Yale unit, `ils` sliced by file, wikidata, an LMDB or tabjson export) with
`--max-records`, datacache keys compared before and after.

---

## D2. `Sniffer` classes

**Files.** `process/utils/sniff.py` only. Importers
(`process/base/loader.py:136`, `cli/guess_dump_type.py:23`) keep calling
`sniff_spec` and `discover_input_files`, which keep their signatures and
return `Sniffed` as now.

**Target.**

```python
@dataclass
class Content:                      # replaces the ctx dict and the (opener, comp, size) triple
    name: str
    opener: object
    size: int = -1
    comp: str | None = None
    def read(self, limit): ...      # _read(opener, limit, comp)
    @property
    def sample(self): ...           # SAMPLE_BYTES, read once
    @property
    def text(self): ...

class StreamSniffer:
    def __init__(self, found, content, nested=False): ...
    def sniff(self): ...            # _sniff_stream
    def array(self): ...            # _sniff_array
    def object(self): ...           # _sniff_object
    def xml(self): ...              # _sniff_xml

class MembersSniffer:               # zip, tar, directory, lmdb
    def __init__(self, found): ...
    def zip(self, opener): ...
    def tar(self, opener, comp): ...
    def directory(self, path): ...
    def lmdb(self, path): ...
    def combine(self, container, members): ...
    def note_ignored(self, ignored): ...
```

`MAGIC`, `TEXT_RULES`, `MEMBER_EXTENSIONS` and the size constants stay
module-level tables. `CONTENT_RULES` maps the first character to a method
name. The small predicates on a line (`_is_ntriples`, `_tabjson_line`,
`_is_delimited`, `_parse_object`, `_first_value`, `_non_blank_lines`) may stay
functions: they take a string and hold no state. `sniff_magic`,
`sniff_compression` and `sniff_container` are imported by tests and the
loader: keep them.

If dup list 3.12's "distribution store read without its class" is done first,
`lmdb()` calls `DistributionStore`; otherwise leave its body as it is.

**Tests.** `tests/test_sniff.py` must pass with only two edits (it calls
`sniff._listing` and `sniff._wanted_member`; `tests/test_file_names.py` too).
`tests/test_cli_guess_dump_type.py`, `test_marc_loader.py`.

**Must stay identical.** The spec, reason, notes and evidence for every case
in `test_sniff.py`.

**Docs.** `docs/modules.md`: grep `sniff`. `docs/loader-dsl.md` if it names a
function.

---

## E1. Member mixins

**Files.** `artifacts/copied.py:205-365`; `artifacts/pairs.py:74-125,
124-230, 286-375`; `artifacts/getty.py:135-180`; `artifacts/wikidata.py:41-77`;
`artifacts/periods.py:47, 235`.

**Target.**

```python
# copied.py
class GivesTables:
    required_keys = ("tables",)
    @classmethod
    def table_problems(cls, record): ...     # table_record_problems
    def check_tables(self): ...
    def table_rows(self, files): ...         # tables_rows(self, files)
    @staticmethod
    def count_rows(path): ...

class GivesJudgments:
    @classmethod
    def judgment_problems(cls, record): ...  # judgment_record_problems
    def judgments(self, files): ...          # uri_judgments(self.name, self.config["judgment"], files)

# pairs.py
class GivesPairs:
    @classmethod
    def relation_problems(cls, record): ...
    def which(self, rel=None): ...           # relation_which
    def pairs(self, files): ...              # file_pairs
```

`class TableFile(GivesTables, CopiedFile)`, `class TableDownload(GivesTables,
Download)`, `class UriJudgments(GivesJudgments, CopiedFile)`, the Getty
judgments generator, `class PairFile(GivesPairs, CopiedFile)`, `SparqlPairs`,
`NtPairs`, the Wikidata pairs generators. Each class's `record_problems`
keeps the **same problems in the same order** as today (they differ:
`TableFile` drops the `files:` problem its base already reports, `:321-322`).
`uri_lines`, `csv_pairs`, `table_file_rows`, `nt_triples`, `tar_triples` stay
functions (parsing).

**Class names do not change.** Confirm with
`grep -rhn 'Class' ../pipeline-configs/subs/artifacts_cache | sort -u`.

**Tests.** `tests/test_copied.py`, `test_rules.py`, and the artifact tests
that import these functions (`grep -rn 'tables_rows\|uri_judgments\|file_pairs\|relation_which' tests`).
Add: `lux config check`'s problems for a tables record with a wrong file, a
missing table and an extra table, compared with today's text.

**Docs.** `docs/modules.md` "`artifacts/`, `cli/artifact.py`";
`docs/artifacts.md` where it names a function.

---

## E2. Store appliers **BASE CLASS**

**Files.** `artifacts/stores/entity_judgments.py:194-405`;
`artifacts/stores/record_fixes.py:279-344`; `artifacts/stores/pairs.py:230`;
`process/base/mapper.py:360-460`; `records.py:563-600`; `cli/show.py:83-104`;
`web/api/records.py:97-100`.

**Target.**

```python
# entity_judgments.py
class Judging:
    """One record's judgments being applied."""
    def __init__(self, data, found): ...     # counts start at zero
    @staticmethod
    def ids(data): ...                       # record_ids
    def apply(self): ...                     # None when dropped, else the counts
    def retype(self, new): ...
    def nested(self, node): ...

class JudgmentStore(StoreReader):
    def apply(self, data): ...               # (counts or None, found)
    @staticmethod
    def describe(entry): ...

# record_fixes.py
class FixesStore(StoreReader):
    def apply(self, source, identifier, data, resolve=None): ...   # (data or None, rows)
    @staticmethod
    def describe(row): ...

# pairs.py
class PairsStore(StoreReader):
    @staticmethod
    def describe(pair): ...
```

`class_properties` and its cache become a classmethod of `Judging` with the
cache a class attribute. `class_applies` a static method. `Mapper.apply_judgments`,
`apply_record_fixes` keep their signatures, docstrings, order in
`post_mapping` and **their debug log lines**; only the calls inside change.

**Must stay identical.** The mapped record for every input. The function
bodies move verbatim.

**Tests.** `grep -rln 'entity_judgments\|record_fixes' tests`; change the
calls only. `tests/test_show_judgments_rules.py` for `describe`.

**Docs.** `docs/modules.md` "`artifacts/`, `cli/artifact.py`",
"`records.py`, `cli/show.py`"; `docs/artifacts.md` ("Entity judgments",
"Record fixes") where it names `apply`.

**Verify.** Tests. **Needs databox_dev**: map a sample of each internal
source before and after (`lux show <uri> --mapped` or a `--max-records`
reconcile into a scratch recordcache) and compare.

---

## E3. `IndexOf`

**Files.** `artifacts/indexes.py:59-90, 151-183, 204-225, 285-288, 324`;
`process/tasks/index_task.py:37-38, 79-84, 121-123, 142`;
`config_checks.py:284-287`; `artifacts/cache.py:687-691`;
`process/base/index_loader.py`.

**Target.**

```python
class IndexOf:
    def __init__(self, cfgs, source, index): ...
    @staticmethod
    def fed_by_load(cfg, index): ...     # load_fed, for config_checks (no cfgs there)
    @property
    def load_fed(self): ...
    def row_sets(self): ...              # load_rows
    def latest_rows(self): ...           # latest_load_rows
    def loader_class(self): ...          # ArtifactError as now
    def loader(self): ...                # source_loader
    @staticmethod
    def runs_dir(tmp): ...
```

`IndexLoader.write_slice(dirs, worker, workers, progress)` (**BASE CLASS**, if
approved; else it stays a function).

**Tests.** `tests/test_index_rows.py`, `test_index_artifacts.py`,
`test_loader_dsl_hooks.py`, `test_wikidata_loader.py`, `test_config_records.py`.
**Docs.** "`artifacts/indexes.py`, `process/tasks/index_task.py`, ...".

---

## F1. `CommandSpec` and `Option`

After dup list 3.7 is merged (unless Rob reverses the order).

**Files.** `cli/_introspect.py` (all); `cli/completion.py:119-210`;
`web/api/commands.py`; `web/routers/commands.py`; `web/runner.py:108-125`;
`web/templates/commands/*.html`; `cli/help.py`.

**Target.**

```python
@dataclass(frozen=True)
class Option:
    dest: str; flags: list; positional: bool; kind: str; type_name: str | None
    help: str | None; default: object; choices: list | None; required: bool
    nargs: object; const: object; repeat: bool; is_global: bool; flag_value: bool | None = None
    @classmethod
    def of(cls, action, parser, is_global): ...
    @property
    def name(self): ...               # option_name
    def coerce(self, value): ...
    def is_unset(self, value): ...
    def as_dict(self): ...            # the JSON of today, key "global" included

@dataclass(frozen=True)
class CommandSpec:
    name: str; module: str; doc: str; summary: str; group: str
    runs_workers: bool; needs_configs: bool; runnable: bool; confirms: str | None
    options: tuple
    @classmethod
    def of(cls, name): ...            # command_spec
    @classmethod
    def listed(cls, name): ...        # listed_command_spec: ValueError for an unlisted name
    @classmethod
    def all(cls): ...
    def argv(self, values): ...       # argv_from_values
    def values(self, argv): ...       # values_from_argv
    def confirm_reason(self, values): ...
    def shown_options(self): ...      # minus HIDDEN
    def as_dict(self): ...
```

In `completion.py`, `value_of`, `value_count` and `offered` take an `Option`
(they may stay there: the `VALUES` table is completion's own).

**Steps.** Tests first (`tests/test_cli_introspect.py`,
`test_cli_completion.py`, `test_web_commands.py`, `test_cli_background.py`,
`test_web_artifacts.py`, `test_cli_update.py`, `test_uploads.py`,
`test_refgraph.py`, `test_cli_config.py`, `test_idmap_report.py`: change
`spec["x"]` to `spec.x`). Check every template that reads `spec` or an
option: Jinja reads attributes of an object, but `o["dest"]` written with
brackets in a template must become `o.dest`. `/api/commands` and
`/api/commands/<name>` return `as_dict()`: add a test that the JSON equals
today's for two commands.

**Must stay identical.** The JSON of the two API routes; the generated bash
completion script (compare `lux completion` output before and after); the
security rule that a name from the web goes through `listed` only.

**Docs.** `docs/modules.md` "`cli/_introspect.py`", "`cli/_entry.py`, ...,
`help.py`" (completion), "`web/`, `cli/serve.py`"; `docs/web.md`.

---

## F2. `RunView`

Waits on F2's decision.

**Files.** `web/api/runs.py`; `web/routers/runs.py`; `web/api/dashboard.py:40`
(`run_summary`, dup list 3.8); `cli/_view.py:61`; `cli/_handler.py`
(`driver_log_handler`'s format, or `log.py` after A2a);
`process/tasks/_task_manager.py:80`.

**Target.** In `progress.py`:

```python
class LogLine:
    FORMAT = "%(asctime)s %(levelname)-8s %(message)s"
    DATEFMT = "%H:%M:%S"
    LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
    @classmethod
    def formatter(cls): ...
    @classmethod
    def parse(cls, worker, line, last=None): ...   # web/api/runs.parse_line
```

In `web/api/runs.py`:

```python
class RunView:
    def __init__(self, state, prefix, now=None): ...
    @classmethod
    def at(cls, state, rel): ...        # full_prefix: every 404 as now
    @staticmethod
    def rel(state, prefix): ...         # rel_prefix
    @staticmethod
    def link(state, prefix): ...
    def data(self, children=True): ...  # run_data
    def summary(self): ...              # run_summary
    def worker_rows(self): ...
    def all_row(self, rows): ...
    def phases(self): ...
    def current(self): ...
    def log(self, worker=None, before=None, limit=LOG_LINES, level=None, phase=None): ...
    def stdout(self, limit=LOG_LINES): ...
    def timing(self, worker, limit=LOG_LINES): ...
```

The routes, `run_events`, `tail`, `parse_offsets` and `sse` stay functions.

**Must stay identical.** Every route's JSON; `full_prefix`'s refusals
(`tests/test_web_security.py`); the log line format on disk.

**Tests.** `tests/test_web_runs.py`, `web_client.py`, `test_web_security.py`.
**Docs.** "`web/`, `cli/serve.py`", "`progress.py`", `docs/web.md`.

---

## G1. `KeyFormat`

**Files.** `storage/lmdb/distribution.py:83-122, 143-215, 218-295, 297-343`;
`process/phases/export.py:487-505` (`export_lmdb_runs`: passes the name
through; not a timed loop, but change only the argument it hands on, if at
all); `process/tasks/export_task.py` (`lmdb_keys`).

**Target.**

```python
class KeyFormat:
    name = None
    @staticmethod
    def named(name): ...               # ValueError as make_key raises now
    def make(self, source, identifier): ...
    def decode(self, key): ...
    def split(self, block): ...
    def join(self, keys): ...

class UuidKeys(KeyFormat): name = "uuid"
class TextKeys(KeyFormat): name = "text"
```

`StoreRunWriter`, `_IndexBlocks`, `build_store` and `DistributionStore` accept
the name (as now) and resolve it once with `KeyFormat.named`. `uuid_key` stays
importable if anything outside uses it (`grep -rnw uuid_key lux_pipeline tests`).

**Must stay byte-identical.** Keys, index blocks, the store's meta
(`key_format` is still the name). Store class paths and the manifest are not
touched.

**Tests.** `tests/test_distribution.py`, `test_export_task.py`,
`test_export_installation.py`. **Docs.** "`storage/lmdb/distribution.py`".
