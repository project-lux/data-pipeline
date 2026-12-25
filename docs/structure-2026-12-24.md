# Code structure: functions that should be classes (2026-12-24)

Proposals only. Nothing here is implemented, and nothing starts until Rob has
approved it. The tasks for implementing agents are in
`docs/structure-2026-12-24-tasks.md`, with the same numbers.

**Approved (2026-12-24).** Rob approved A1, A2, B1 and B2 with the
recommended answer to each of their decisions: `WorkFiles` in
`process/work_files.py` with `WorkDir` its subclass; the run classes stay in
`progress.py`, `refuse_while_building` a method of `Runs`; the one set-up line
each in `phases/reconcile.py` and `phases/merge.py`; `AssertionLog` in
`identity_resolver.py`, after A1; "can have a snapshot" stays a type check
inside `IdmapSnapshot` (no base class change). Rob also approved A3, with
the module named `lux_pipeline/environment.py` rather than `env_file.py`.
Rob approved C1 with option (a): `PortalTagger(cfgs, workers=None)` in
`process/phases/portal.py`, no base class change, not a `TaskManager`.
Rob approved D2 as proposed: same module, same two entry points
(`sniff_spec`, `discover_input_files`) with the same results, `MAGIC`,
`TEXT_RULES` and the constants left as module-level tables, the LMDB part
moved unchanged (3.12 covers changing it). Rob approved E1 with mixins
(`GivesTables` and `GivesJudgments` in `artifacts/copied.py`, `GivesPairs` in
`artifacts/pairs.py`), not behaviour on `ArtifactGenerator`; done before dup
item 3.10's generator bullet, which is still undecided. Rob also approved E2,
including its change to `Mapper`: the bodies of `apply_judgments` and
`apply_record_fixes` change, not their signatures, docstrings, order in
`post_mapping` or debug log lines. The rest wait.

Paths are relative to `lux_pipeline/`. Line numbers are from `main` at
`2ac5f9e2` (after #687) and will move.

## Summary

**What was measured.** Every module of the package (303 files, 76,600 lines):
the module-level functions in each, the calls between them, the parameters
they share, the largest classes and the longest functions. The package has 922
module-level functions. Then the worst modules were read in full, with their
call sites, tests and `docs/modules.md` sections.

**Left out, as asked.** The sources with no record in pipeline-configs
`subs/sources_cache` (artic, ashmol, ethan, fast, homosaurus, isni, mds,
nomisma, snac), VIAF (`sources/oclc`), `old/`, the MarkLogic export
(`sources/lux/marklogic`, `export_slice`), `yuid_personname` and its loader.

**Main findings.**

1. The same few pieces of state are handed from function to function in a
   small number of places, and each is a class not yet written:
   - a scratch directory (`configs, work_dir=None`): five path functions in
     two modules, and the fallback to `temp_dir` written ten times (A1);
   - a run's prefix (`cfgs, command` or `prefix`): seventeen functions in
     `cli/_handler.py` that are really methods of `Run`, `Runs` and
     `RunRecord`, which already exist in `progress.py` (A2);
   - the idmap snapshot (`cfgs, idmap, path`): seven functions, with the
     sequence "supported? path, problem? build" repeated by five callers (B2);
   - a command's spec and its options, as dicts, through three modules (F1);
   - the sniffer's `found`, `opener`, `comp` and a `ctx` dict, through thirty
     functions (D2).
2. Two classes do more than one job. `IdentityResolver` is both a reconcile
   worker's assertion log and identify's resolver: its own docstring says "Two
   roles", and three comments explain what must not happen in `__init__`
   because of it (B1). `Loader` holds the walk of a dump and also the parsing
   of an `input_files` entry, which travels as a dict (D1).
3. In `artifacts/`, what several generator classes share is done by module
   functions that take the generator as their first argument
   (`check_tables(generator)`, `tables_rows(generator, files)`): mixins not
   yet written (E1). The three stores applied as a record is mapped have three
   different shapes (E2).
4. The portal step is fifteen functions with a process pool of their own (C1).
5. Much of what the measurement first flags is already on yesterday's list
   (`docs/duplication-2026-12-23.md`): 3.4 source selection, 3.6 store
   targets, 3.7 command metadata, 3.8 detached runs and library logic in
   `cli/`, 3.10 artifacts, 3.11 task managers, 3.12 storage. Those are not
   proposed again. Where a proposal here overlaps one, it says so.

**Count.** 16 proposals: 4 at priority 1, 6 at priority 2, 6 at priority 3.

Priority is the benefit to someone reading or maintaining the code, set
against risk and size. Risk sizes: S (a day, covered by tests), M (several
modules, or needs care with a protected area), L (needs a full-size run to
check).

| # | Proposal | Priority | Risk | Base class | Config |
|---|---|---|---|---|---|
| A1 | `WorkFiles`: one class for a build's or update's scratch files | 1 | S | no | no |
| A2 | The life of a run as methods of `Run`, `Runs`, `RunRecord` | 1 | M | no | no |
| A3 | One `EnvFile` | 3 | S | no | no |
| B1 | `AssertionLog` split from `IdentityResolver` | 1 | M | no | no |
| B2 | `IdmapSnapshot` | 1 | S | optional | no |
| C1 | `PortalTagger` | 2 | S | no (option b: yes) | no |
| C2 | `ExportFile` for the record and triple files | 3 | S | no | no |
| C3 | Index checks as methods of `LazyIndexes` | 3 | S | **yes** | no |
| D1 | `InputEntry` and `IdentifierRule` out of `Loader` | 2 | M | **yes** | no |
| D2 | `Sniffer` classes | 2 | S | no | no |
| E1 | Member mixins for artifact generators | 2 | S | no | no |
| E2 | Fixes and judgments applied by their store readers | 2 | M | **yes** | no |
| E3 | A source index's rows and loader as one class | 3 | S | no | no |
| F1 | `CommandSpec` and `Option` | 2 | M | no | no |
| F2 | `RunView` for the web's runs area | 3 | S | no | no |
| G1 | `KeyFormat` for the distribution store | 3 | S | no | no |

No proposal renames a config key or a class path that a record names, so none
needs a pipeline-configs companion PR. Each task says how to confirm that.

---

## A. A run and its files

### A1. `WorkFiles`: one class for a build's or update's scratch files (priority 1) **[PR #690]**

**Now.** Reconcile, identify and merge hand three kinds of file to each
other: `assertions-<n>.tsv`, `metatypes-<n>.json` and `reference_uris.txt`. A
build keeps them in `temp_dir`; an update keeps them in `P/work`. Their names
are built by module functions that each take `(configs, work_dir=None)`:

- `process/reference_manager.py:26-52`: `_temp_dir`, `metatypes_path`,
  `metatypes_pattern`, `references_path`;
- `process/identity_resolver.py:68-73`: `assertions_pattern`, and the file
  name again inline at `:210-216`.

The pair `work_dir or configs.temp_dir` is then threaded through
`ReferenceManager`, `IdentityResolver`, `write_refs`
(`process/phases/reconcile.py:145-163`), `ReconcileManager`
(`process/tasks/reconcile_task.py:293-297`), `MergeManager`
(`merge_task.py:171, 196`), `MergeStep` (`process/update/merge.py:92`),
`cli/metatypes.py:36` and `cli/write_refs.py:53`. The update's `WorkDir`
(`process/update/work.py`) names its own files as constants and has
`assertion_files()` (`:66`), which repeats `assertions_pattern`. So the
"where do the phase files live" rule is in two modules of functions and one
class, and `"assertions-*.tsv"` is written three times.

**Proposed.** `process/work_files.py`, class `WorkFiles(path)`: the directory
the phases' files are in, and every name in it.

- `WorkFiles.for_run(cfgs, work_dir=None)`: the update's directory when
  given, else `cfgs.temp_dir`. The one place the fallback is written.
- `assertions(my_slice=-1)`, `assertions_pattern()`, `assertion_files()`,
  `metatypes(my_slice=-1)`, `metatypes_pattern()`, `references()`.
- `WorkDir` (`process/update/work.py`) becomes a subclass: it adds the
  update's own files and loses its copy of the assertion names.
- `ReferenceManager` and `IdentityResolver` keep their `work_dir=` parameter
  (the phase functions pass it, in set-up lines that are not touched) and hold
  `self.files = WorkFiles.for_run(configs, work_dir)`.
- The five module functions go. No shim.

**Benefit.** One class answers "which files does a build or an update leave
between its phases, and where". #633 did this for the update's half; this
finishes it for the build's.

**Risk: S.** Paths only. Two behaviours must be kept exactly: the metatypes
and references paths create the directory when asked (`_temp_dir`), the
assertions pattern does not; and a build's `resolve_identity` reads only
`temp_dir` (`identity_resolver.py:1211`) even when the resolver was given a
`work_dir`.

**Touches.** No base class, no configuration. `process/phases/*.py` are not
edited: their calls keep their signatures.

**Decision.** The name and home. Recommended: `WorkFiles` in
`process/work_files.py`, `WorkDir` its subclass. Alternatives: move `WorkDir`
itself up to `process/` and give a build one (one class, but a build then
carries the update's file names); or a property on `Config`
(`cfgs.work_files`), which cannot express the update's directory.

### A2. The life of a run as methods of `Run`, `Runs`, `RunRecord` (priority 1) **[A2a: PR #692]**

This is the first bullet of duplication item 3.8, given a shape. It is listed
here because it is the largest "functions that are methods" case in the
package. Do it as 3.8, not as well as 3.8.

**Now.** `progress.py` has the classes for a run: `Run` (a prefix and its
paths), `RunRecord` (`run.json`) and `Runs` (the runs under `log_dir`). But
what happens to a run is seventeen module functions in `cli/_handler.py:37-325`,
each taking `prefix`, or `(cfgs, command)` only to reach `cfgs.log_dir`:

| Function (`cli/_handler.py`) | Is really |
|---|---|
| `default_prefix(cfgs, command)`, `free_prefix(cfgs, command, taken)` | `Runs`: a new run's prefix |
| `refuse_while_building(cfgs, command, force, ...)` (62 lines), `refuse_while_downloading` | `Runs`: what is running now |
| `finish_file(prefix, exit, error)` | `Run`: finish the record on disk |
| `finish_record(record, exc, prefix)`, `exit_code(exc)` | `RunRecord`: finish from an exception |
| `run_extra()`, `lux_argv()`, `start_detached(argv, out, env, cwd)`, `last_lines`, `last_line` | starting a child `lux` (3.8's `DetachedRun`) |
| `driver_log_handler(prefix, level)`, `ensure_driver_log(prefix, level)` | where the driver's log goes |

The same life is then assembled four times from these pieces:
`cli/_entry.py:192-275` (`run`, `start_record`), `CommandHandler.start_record`
(`_handler.py:401-429`), `cli/_background.py:88-128` and `web/runner.py:126-146,
261-277`. Because the functions live in `cli/`, the web UI and `runtime.py`
import the CLI for library logic: `web/runner.py:37`, `web/api/config.py:24`,
`web/routers/config.py:12`, and seventeen modules import
`refuse_while_building` (fourteen commands, three in `web/`).

**Proposed.** All in `progress.py`, beside the classes (CLAUDE.md: "a run is
a directory ... its paths are named in `progress.py`").

- `Runs.of(cfgs)`; `Runs.default_prefix(command)`, `Runs.free_prefix(command,
  taken=())`; `Runs.refuse_while_building(command, force=False, window=...,
  now=None)`; `Runs.refuse_while_downloading(sources, command, force=False)`.
  `DRIVER_COMMANDS`, `NOT_BUILDS` and `DOWNLOAD` move with them.
- `Run.finish_unfinished(exit, error=None)` (today's `finish_file`).
- `RunRecord.finish_from(exc=None)` with `RunRecord.exit_code(exc)`.
- `RunRecord.for_command(prefix, args, **more)`: the record the entry point,
  the worker commands and the steps handlers each build by hand today (argv
  as typed, parent from `LUX_PARENT_RUN`, `run_extra()`).
- `DetachedRun` (3.8): `argv`, `env`, `start()`, `finish(code)`; used by
  `_background.start` and `web/runner.Runner.start`. Their differences stay
  as arguments (working directory, `LUX_BASEPATH`, provisional record,
  reaping).
- The driver's log: `log.send_driver_log_to(prefix, level)`, beside
  `send_timing_to` and `send_events_to`, which it already calls.
- `cli/_handler.py` keeps `BaseHandler`, `CommandHandler` and the two
  `--profile` helpers, and is about 200 lines shorter.

**Benefit.** One place to read how a run starts, is guarded and ends. The web
stops importing `cli/` for it. `_entry.run` (115 lines) loses its
record-keeping tail.

**Risk: M.** About 25 call sites change by name, nine test files name these
functions, and process handling differs between the CLI and the web (the dup
list marks 3.8's detached part for review). Recommended as **two PRs**: (a)
the `Runs`/`Run`/`RunRecord` methods, mechanical; (b) `DetachedRun`.

**Touches.** No base class, no configuration.

**Decisions.**
1. Home. Recommended: `progress.py`, as the docs say today. Alternative: a new
   `runs.py` for `Run`, `RunRecord`, `Runs`, `LogTailer`, `DetachedRun`,
   leaving `progress.py` the progress protocol (it is 695 lines and would pass
   900); that renames imports in about 40 modules.
2. `refuse_while_building` as a method of `Runs` (recommended), or 3.7's
   `guarded` attribute on the handler doing the call for every command (then
   the calls in the fourteen commands disappear; the web's stay). The
   two fit together: do A2(a) first, 3.7 then calls the method.

### A3. One `EnvFile` (priority 3) **[done #693]**

**Now.** An installation's `.env` is read in two places that do not share
code. `runtime.py:33-125` has functions on a path: `dotenv_paths`,
`find_dotenvs`, `dotenv_problem(path)`, `read_dotenv(path)`,
`resolve_env(value)`, `use_env(value)`. `cli/_env_file.py:18-106` has the
class `EnvFile(path)` for `lux initialize`, with its own `values` (the same
filter as `read_dotenv`, without the warning), its own hand parse of
`LUX_BASEPATH` (`basepath`, `:50-58`) and its own `use()` (clear the machine
variables, set this file's: half of `use_env`). The ownership check that makes
a `.env` safe to read (`dotenv_problem`) is only on the function side.

**Proposed.** `EnvFile` and `EnvHome` move out of `cli/` to
`lux_pipeline/env_file.py` (the library may not import the CLI). `EnvFile`
gains `problem()`, `values` (with the warning), `EnvFile.named(value)`
(`resolve_env`) and `EnvFile.found()` (`find_dotenvs`). `runtime.get_basepath`
and `runtime.use_env` call them. `basepath` reads `values`.

**Benefit.** One reader of a `.env`, and the safety check travels with it.

**Risk: S**, but this is security-relevant code (PR #421, #461): the checks
and their order must not change. `tests/test_env_settings.py`,
`test_cli_entry.py`, `test_cli_initialize.py`.

**Decision.** Home of the class: `lux_pipeline/env_file.py` (recommended) or
inside `runtime.py` (keeps the bootstrap in one file, at 400 lines).

---

## B. Identity

### B1. `AssertionLog` split from `IdentityResolver` (priority 1) **[done #699]**

**Now.** `process/identity_resolver.py:128` `IdentityResolver` is 1,468 lines
and 49 methods. Its docstring starts "Two roles":

1. Each reconcile worker builds one as its append-only log of assertions:
   `__init__`'s slice and file name (`:162-218`), `_writer`, `write_record`,
   `_refuse`, `close`, `_presort` (`:237-325`). About 110 lines.
2. Identify builds one, with no slice, to resolve every slice's logs
   (`resolve_identity`), and an update builds one for `apply_incremental`.

The two roles share only `shorten` and the sort environment. The cost of
keeping them in one class is written in the code: `_writer`'s docstring
(`:238-254`) records the build where identify truncated its own input because
`__init__` opened the log; `_timer` is a class attribute "that has to be
harmless" in a writer (`:139-142`); `resolve_identity` builds its timer late
because "reconcile_slice constructs this class purely as an assertion writer"
(`:1205-1208`). `process/phases/reconcile.py:243` already names its instance
`assertion_log`.

**Proposed.** In the same module, `AssertionLog(configs, idmap, my_slice=-1,
work_dir=None)` with `write_record(rec)`, `close()`, `shorten(uri)` and the
private helpers, moved verbatim. `IdentityResolver` loses those methods and
its `my_slice` / `max_slice` parameters; it keeps `shorten` / `expand` for its
own use (or reads them from one small shared base: the task says which). The
class-level comments about the writer go.

`reconcile_slice` changes one set-up line (`:243`, outside every
`timer.stage` block and outside the loops): `assertion_log =
AssertionLog(...)`. The loops call only `assertion_log.write_record(rec2)`
and `.close()`, which keep their names.

**Benefit.** A reader of reconcile sees a 110-line log class. A reader of
identify no longer has to keep "this may be a writer" in mind. The bug class
described in `_writer` cannot recur: a resolver has no file to open.

**Risk: M.** It is identify and reconcile code, so the move is verbatim and
the file's bytes must be identical: `tests/test_assertion_log_lifecycle.py`,
`test_identify_sorts.py`, `test_identity_streaming.py`,
`test_phase_reconcile_slice.py`, `test_update_identify.py` pin it; about
ten test constructions of `IdentityResolver` as a writer change to
`AssertionLog`.

**Touches.** No base class, no configuration. One set-up line in
`process/phases/reconcile.py`, none of its loops or timed blocks.

**Decisions.**
1. Approve the edit to that one set-up line in `phases/reconcile.py`.
2. `AssertionLog` in `identity_resolver.py` (recommended: the line format is
   the resolver's input) or its own module `process/assertion_log.py`.
3. Order with A1: A1 first (then the log takes its file name from
   `WorkFiles`), or either order (recommended: A1 first, it is smaller).

Not part of this: the resolver's in-memory path (dup list 2.6, waiting on
Rob's delete-or-keep answer) and the 150 to 200-line `resolve_identity` and
`apply_incremental`, which are identify logic and are left alone.

### B2. `IdmapSnapshot` (priority 1) **[PR #691]**

**Now.** `storage/idmap/snapshot.py` has good classes for the file's content
(`Codec`, `SnapshotFile`, `SnapshotIdMap`) and seven module functions for the
snapshot as a thing: `snapshot_path(cfgs, map_name)`, `supported(idmap)`,
`discard(path)`, `build(cfgs, idmap, path, work_dir)` (87 lines),
`read_meta(path)`, `problem(cfgs, idmap, path)`, `reader(cfgs, idmap, what,
quiet)`. Every one takes some of `(cfgs, idmap, path)`. The callers then write
the same sequence themselves:

- `process/tasks/merge_task.py:227-244`: supported? path, problem? build;
- `process/phases/portal.py:225-240` (`snapshot_held`): supported? path,
  problem?;
- `sources/wikidata/uploader.py:370-374`: problem? build, path, open;
- `cli/counts.py:172-180`: supported? problem? path, read_meta;
- `process/phases/identify.py:56-68`: build, with its own error handling,
  the same as merge's.

(The dup list notes the portal and merge copies under 3.11.)

**Proposed.** In the same module, `IdmapSnapshot(cfgs, idmap, map_name=None)`:

- `path`, `supported`, `meta()`, `problem()`, `discard()`;
- `build(work_dir=None)`;
- `ensure(log=...)`: build when `problem()` says so; returns `"current"`,
  `"made"`, `"failed"` or `"live"`: what merge, identify and the Wikidata
  uploader each write by hand;
- `usable_path()`: the path to hold in memory, or None (portal, merge);
- `reader(what="", quiet=False)`: a `SnapshotIdMap`, or the live map.

`build`'s body becomes three methods (dump and encode, sort, write), each
shorter than a screen. `Codec`, `SnapshotFile` and `SnapshotIdMap` are not
changed. `PostgresIdMap._members_changing` (`storage/idmap/postgres.py:316-319`)
calls `IdmapSnapshot(self.configs, self, name).discard()`.

**Benefit.** Five callers lose their copies of the sequence. One object to
look at for "is there a snapshot, is it current, make it, read it".

**Risk: S.** The file format, its path and its meta do not change.
`tests/test_idmap_snapshot.py` (about 30 calls of the functions),
`test_wikidata_ids.py`, `test_pinned.py`, `test_cli_small_commands.py`.

**Touches.** One set-up line in `process/phases/merge.py:114`
(`snapshot.reader(cfgs, idmap, "merge")`), outside the loop. No
configuration.

**Decision.** How "this map can have a snapshot" is said. Today:
`supported(idmap)` is `type(idmap) is IdMap`, a type check from outside.
Recommended: keep that check inside `IdmapSnapshot.supported` (no base class
change). Alternative: a class attribute `has_snapshot` on `AbstractIdmap`
(False) and the Postgres `IdMap` (True; the subsidiary map sets it False
again): cleaner, but **a base class change**.

---

## C. Phases

### C1. `PortalTagger` (priority 2) **[done #694]**

**Now.** `process/phases/portal.py` is fifteen module functions ("post-build-
portal.py's body as functions", its docstring says). They pass `cfgs`,
`source`, `workers` and three dicts (`distances`, `added`, `tags`) between
them. It runs its own `ProcessPoolExecutor` (`_parallel`, `:185`), so its
workers have no log, status file or run record; the workers reach the
configuration through two module functions (`_configs`, `_merged`).
`portal_sources` and `portal_tags` (a configuration read) live in this phase
module and are imported from there by the QLever and MarkLogic mappers
(`sources/lux/qlever/mapper.py:19`). The dup list (3.11) notes the pool, the
third copy of "the ids a record references", and asks whether the walk should
be a reference-graph query.

**Proposed.** One class in the same module, `PortalTagger(cfgs, workers=None)`:

- `PortalTagger.sources(cfgs)` and `PortalTagger.tags(cfgs)` (classmethods;
  the mappers import these);
- `run(sources=None)` (today's `tag_portal`), `distances(source)`,
  `roots(source)`, `walk(node, distance, ...)`, `set_tags(tagged)`;
- the pool as one method, `parallel(fn, slices, *extra)`; the three worker
  entry points stay module-level (a spawned process needs an importable
  callable) and each calls a method;
- `snapshot_held` goes (B2's `usable_path()`).

**Benefit.** State in one object; the step reads top to bottom.

**Risk: S** for this shape. No behaviour change; `tests/test_sheets_portal.py`,
`test_pinned.py`.

**Decision.** Which of three.
- (a) `PortalTagger` as above (recommended now): small, no base class.
- (b) A `PortalManager(TaskManager)` with `lux portal` a `CommandHandler`,
  which is what "spreads work over the workers" means in `docs/codebase.md`.
  Its workers would get logs and status files. But the step has three parallel
  passes with driver work between them, and `TaskManager.process` runs one:
  **a base class change** (a manager that runs its workers more than once).
  Recommended as the follow-up if Rob wants the portal's workers visible.
- (c) Wait for the answer to 3.11's question (the walk as reference-graph
  reachability), which would replace most of this module.

### C2. `ExportFile` for the record and triple files (priority 3)

**Now.** `process/phases/export.py` has `TripleFile` (a class: path, open,
write, counts) for the N-Triples files, and module functions for the other
files: `export_stem`, `export_path(out_dir, stem, fmt, gz, my_slice,
max_slice)`, `stale_patterns(out_dir, stem, fmt)`, `_open(fn, gz,
gzip_level)`, `_line(fmt, key, text)`. `export_cache_slice` (`:508-555`) and
`export_used` (`:394-446`) each write "open, write lines, remove the file when
empty, log". `out_dir`, `fmt`, `gz`, `gzip_level` travel together through
five functions and `ExportManager` (`process/tasks/export_task.py:280-325`).

**Proposed.** `ExportFile(out_dir, stem, fmt, gz, gzip_level, my_slice=-1,
max_slice=-1)`: `path`, `stale_patterns()`, a context manager that removes an
empty file, `write(key, text)`. `TripleFile` extends it. `ExportManager.outputs`
returns `ExportFile`s.

**Risk: S.** File names and bytes unchanged (`tests/test_export_*.py`).

**Decision.** When. `export_slice` (the MarkLogic loop, not to be edited)
calls `export_path` and `_open` in its body. Recommended: **wait until the
MarkLogic export is dropped**, then do this in the same PR that removes
`export_slice`. Alternative: do it now and keep `export_path` and `_open` as
they are for that one caller (leaves two ways to name a file for a few
months).

### C3. Index checks as methods of `LazyIndexes` (priority 3)

**Now.** `process/base/reconciler.py:357-426` has four module functions:
`index_unusable(cache, name)`, `reconciler_indexes(cfgs)`,
`unusable_indexes(cfgs)`, `skip_unusable_indexes(reconcilers, cfgs)`. The
last reaches into each reconciler's private state from outside
(`r._ensure_index_state()`, `r._index_paths`, `r._indexes[which] = None`,
`_UNOPENED`).

**Proposed.** `LazyIndexes.skip_unusable(cache, artifacts)` does that to
itself and returns what it skipped; `LazyIndexes.configured_indexes(cfgs)`
(classmethod) is `reconciler_indexes`. `index_unusable` is a question about an
artifact and moves to `ArtifactCache.unusable(name)`. `unusable_indexes(cfgs)`
becomes a method of `ReconcileManager`, its one caller.

**Risk: S.** Reconcile set-up, not reconcile logic.
`tests/test_index_artifacts.py`.

**Touches.** **A base class**: `LazyIndexes` is the base of the sources'
reconcilers (it gains two methods; no existing method changes).

---

## D. Loading

### D1. `InputEntry` and `IdentifierRule` out of `Loader` (priority 2)

**Now.** `process/base/loader.py` `Loader` is 1,152 lines and 71 methods. It
does two jobs: walking a dump (containers, formats, storing), and working out
what one `input_files` entry means. The second is about 240 lines
(`:771-895`, `:1082-1195`) in this pattern:

- `entry_identifier(entry, spec)`, `entry_include(entry)`,
  `entry_slice(entry)`: check and expand one key of an entry dict;
- `configured_identifier(load_type, spec)`, `configured_include(load_type)`,
  `configured_slice(load_type)`, `configured_type(load_type)`: the same, "for
  the config's one entry";
- the result travels as a dict, `info = {"path", "fmt", "slice", "include",
  "identifier"}`, built in two places (`:1168-1177`, `:1238-1252`) and read in
  the walk (`:1294-1305`);
- the identifier rule is a second dict, `{"from", "fields", "form"}`, read
  through `self._identifier_rule` by `extract_identifier`, `name_identifier`,
  `shape_identifier`, `_skip_outside` and `tab_prefix`.

**Proposed.** Two small classes in `loader.py`:

- `IdentifierRule(source, fields, form, namespace)`:
  `IdentifierRule.parse(value, spec, loader_name, namespace)` is today's
  `entry_identifier`; `from_record(data)`, `from_name(name)`, `shape(value)`.
- `InputEntry(path, spec, slice, include, identifier)`:
  `InputEntry.parse(entry, loader)` and `InputEntry.override(path, path_type,
  ...)`; `file_level`.

`Loader.my_files` becomes a list of `InputEntry`. The methods sources override
(`extract_identifier`, `make_identifier`, `prepare`, `make_json`, the
`iterate_*` containers) keep their names and signatures; the base versions
delegate to the rule. Nothing outside `loader.py` calls the `entry_*` or
`configured_*` methods (checked).

**Benefit.** `Loader` loses about 240 lines and its least readable part. The
rule that keys a record can be read, and tested, without building a loader.

**Risk: M.** Every source loads through this. The error messages are part of
`lux config check`'s output and must stay word for word.
`tests/test_loader_dsl.py`, `test_loader_dsl_hooks.py`,
`test_loader_file_slicing.py`, `test_load_task.py` and the per-source loader
tests cover it well.

**Touches.** **A base class** (`Loader`): internal methods move to two helper
classes; no overridden method changes. No configuration.

**Decisions.**
1. Approve the base class change.
2. When. The full-size loads of #650-#656 are still to be compared on
   databox_dev (dup list 4.1). Recommended: after that comparison, so two
   changes to the loader are not checked by one run.

### D2. `Sniffer` classes (priority 2) **[done #695]**

**Now.** `process/utils/sniff.py` has the most module functions in the
package: 30, with 63 calls between them. They pass the same things down the
chain: `found` (the `Sniffed` result, mutated in place by seven functions),
`opener` (five), `comp`, `nested`, and a `ctx` dict built at `:386-388` with
keys `text`, `sample`, `size`, `name`, `notes`, `keys`, `whole`, read by
`_sniff_array`, `_sniff_object` and `_sniff_xml`. It also opens an LMDB store
by hand (`:515-543`; dup list 3.12 covers that part).

**Proposed.** Same module, same two entry points (`sniff_spec`,
`discover_input_files`), three classes:

- `Content` (replaces `ctx`): one stream's `name`, `opener`, `size`, `comp`,
  `sample`, `text`; `read(limit)`, `whole(limit)`; the `notes` and `keys` it
  collects.
- `StreamSniffer(found, content, nested)`: `sniff()`, with `array()`,
  `object()`, `xml()` as methods (the `CONTENT_RULES` table maps a first
  character to a method name).
- `ArchiveSniffer` / `DirectorySniffer`: zip, tar, directory and LMDB, each
  ending in the shared `combine(container, members)`.

`MAGIC`, `TEXT_RULES` and the constants stay tables at module level: they are
data.

**Benefit.** The call chain stops threading five arguments; the module can be
read as "one stream" then "several members".

**Risk: S.** Nothing writes; `tests/test_sniff.py` covers the specs given for
each shape. Two tests name private functions (`sniff._listing`,
`sniff._wanted_member`).

**Touches.** None.

---

## E. Artifacts

### E1. Member mixins for artifact generators (priority 2) **[done #696]**

**Now.** A generator can be a member of a compiled store in one of three
ways: it gives tables, judgments or pairs. Generators with different bases
give the same kind (`TableFile(CopiedFile)` and `TableDownload(Download)`;
`UriJudgments(CopiedFile)` and Getty's; `PairFile`, `SparqlPairs`, `NtPairs`
and the periods artifact). What they share is done by module functions that
take the generator, or its name and one config value, as arguments:

- `artifacts/copied.py:263-305`: `table_record_problems(record)`,
  `check_tables(generator)`, `tables_rows(generator, files)`,
  `count_table_rows(path)`; then `TableFile` and `TableDownload` each define
  `record_problems`, `check`, `rows`, `table_rows` as one-line calls to them
  (`:317-331`, `:343-364`);
- `artifacts/copied.py:229-260`: `judgment_record_problems(record)`,
  `uri_judgments(name, judgment, files)`, called from `UriJudgments` and
  `artifacts/getty.py:144, 179`;
- `artifacts/pairs.py:99-121`: `relation_which(name, rel)`,
  `relation_problems(record)`, `file_pairs(which, files)`, called from
  `PairFile`, `SparqlPairs`, `NtPairs`, `artifacts/wikidata.py:59` and
  `artifacts/periods.py:235`.

**Proposed.** Three mixins, each beside its file reader:

- `GivesTables` (`copied.py`): `record_problems`, `check`, `table_rows(files)`,
  `count_rows(path)`. `class TableFile(GivesTables, CopiedFile)`,
  `class TableDownload(GivesTables, Download)`.
- `GivesJudgments` (`copied.py`): `record_problems`, `check`,
  `judgments(files)`.
- `GivesPairs` (`pairs.py`): `record_problems`, `which()`, `pairs(files)`.

The file readers that are plain parsing (`uri_lines`, `csv_pairs`,
`table_file_rows`) stay functions. Class names, and so the class paths the
artifact records name, do not change.

**Benefit.** "What must a generator do to give tables to the rule tables
store" has one answer, a class, in place of four functions and eight one-line
methods.

**Risk: S.** `tests/test_copied.py`, `test_rules.py` and the artifact tests.
`record_problems` is a classmethod chain (`super()`); the order of problems
reported is part of `lux config check`'s output and must be kept.

**Touches.** Not `ArtifactGenerator` itself. No configuration. Overlaps dup
list 3.10 ("generators": the `{file: thing}` check and `per_file_problems`);
do 3.10's generator bullet in the same PR or after it, not before.

**Decision.** Mixins (recommended) or putting the three behaviours on
`ArtifactGenerator` behind its existing hooks (`judgments`, `table_rows`,
`pairs`, `artifacts/base.py:130-154`), which would be **a base class change**
and gives every generator methods most do not use.

### E2. Fixes and judgments applied by their store readers (priority 2) **[done #697]**

**Now.** Three compiled stores change a record as it is mapped
(`process/base/mapper.py:360-460`). Each has a reader class, but only one
applies itself:

- rules: `TableStore.apply(rules, data)`, a method
  (`artifacts/stores/rule_tables.py:136`);
- fixes: `FixesStore.rows_for(...)`, then the module function
  `record_fixes.apply(data, rows, resolve)` (`record_fixes.py:328`);
- judgments: `store.get_many(entity_judgments.record_ids(data))`, then the
  module function `entity_judgments.apply(data, found)`
  (`entity_judgments.py:350`), which is the top of eight module functions
  (`class_properties`, `class_applies`, `_walk_ids`, `record_ids`, `retype`,
  `_apply_nested`, `apply`, `describe`) passing `data`, `found` and a `counts`
  dict between them, with a module-level cache (`_class_properties`).

Each store module also has a module-level `describe(entry)`, called as
`record_fixes.describe`, `pairs.describe`, `entity_judgments.describe` from
`cli/show.py` and `web/api/records.py`.

**Proposed.**

- `JudgmentStore.apply(data)`: reads the record's ids in one transaction and
  applies them; returns the counts, None for a dropped record, and the
  judgment that dropped it. The walk becomes a small class in the same module,
  `Judging(data, found)`, holding the counts: `apply()`, `retype(new)`,
  `nested(node)`, `ids()`.
- `FixesStore.apply(source, identifier, data, resolve=None)`: `rows_for` and
  the apply loop; returns the rows applied, or None with the row that dropped
  the record.
- `describe` becomes a static method of each reader (`FixesStore.describe`,
  `PairsStore.describe`, `JudgmentStore.describe`).
- `Mapper.apply_record_fixes`, `apply_judgments` and `apply_rules` then have
  the same four-line shape.

**Benefit.** One pattern for "a store applied at mapping", so the next store
has something to follow. The judgments code stops passing three dicts down a
recursion.

**Risk: M.** This runs on every mapped record. It is mapping, not reconcile,
identify, merge or export logic, but the result must be identical: the move
is verbatim, and the existing tests of each `apply` (grep the tests for
`entity_judgments` and `record_fixes`) must pass with only the call changed.

**Touches.** **A base class**: three methods of `Mapper`
(`process/base/mapper.py`) change their bodies, not their signatures. No
configuration.

**Decision.** Approve the change to `Mapper`.

### E3. A source index's rows and loader as one class (priority 3)

**Now.** `artifacts/indexes.py` has eight module functions around the two
classes `SourceIndex` and `IndexFile`: `load_rows(cfgs, source, index)`,
`source_loader_class(cfg)`, `load_fed(cfg, index)`, `latest_load_rows(cfgs,
source, index)`, `loader_class(cfg)`, `source_loader(cfgs, source)`,
`runs_dir(tmp)`, `write_slice(ldr, dirs, worker, workers, progress)`. Both
classes then define `source`, `index` and `rows()` as calls to them
(`:204-225`, `:285-288`), and `IndexManager` (`process/tasks/index_task.py:79-123`)
and `config_checks.py:284` call them directly.

**Proposed.** `IndexOf(cfgs, source, index)` in the same module: `load_fed`,
`row_sets()`, `latest_rows()`, `loader_class()`, `loader()`. `SourceIndex`
and `IndexFile` hold one; `IndexManager` builds one per plan. `write_slice`
becomes `IndexLoader.write_slice(dirs, worker, workers, progress)`, a method
of the loader it is always called on.

**Risk: S.** `tests/test_index_rows.py`, `test_index_artifacts.py`,
`test_loader_dsl_hooks.py`. `write_slice` on `IndexLoader` is a **base class**
addition; leave it a function if Rob prefers.

---

## F. CLI and web

### F1. `CommandSpec` and `Option` (priority 2) **[done #700]**

**Now.** `cli/_introspect.py` (20 module functions) turns a command's parser
into a dict, `command_spec(name)`, whose `options` are dicts with thirteen
keys (`:134-158`). Those dicts are then passed through functions in three
modules:

- `_introspect.py`: `coerce(option, value)`, `option_name(option)`,
  `_is_unset(option, value)`, `argv_from_values(spec, values)`,
  `values_from_argv(spec, argv)`, `confirm_reason(spec, values)`,
  `confirm_needed(spec, values)`;
- `cli/completion.py`: `value_of(command, option)`, `value_count(option)`,
  `offered(option)`, `script(specs)`;
- `web/api/commands.py`: `shown(spec)`, `form_values(spec, form)`,
  `command_line(spec, values)`, `preview(spec, values)`; `web/runner.py:115-120`
  reads `spec["runnable"]`, `spec["confirms"]`, `o["dest"]`.

The facts about a command come from parallel tables keyed by its name
(`GROUPS`, `NOT_RUNNABLE`, `CONFIRM`, `HIDDEN`), which is dup list 3.7.

**Proposed.** In `_introspect.py`, two dataclasses:

- `Option`: the thirteen fields; `Option.of(action, parser, is_global)`;
  `name`, `coerce(value)`, `is_unset(value)`, `argv(value)`;
  `completion_value(command)` and `value_count` (from `completion.py`).
- `CommandSpec`: `name`, `module`, `doc`, `summary`, `group`, `runs_workers`,
  `needs_configs`, `runnable`, `confirms`, `options`; `CommandSpec.of(name)`,
  `CommandSpec.listed(name)`, `CommandSpec.all()`; `argv(values)`,
  `values(argv)`, `confirm_reason(values)`, `shown_options()`; `as_dict()`
  for `/api/commands/<name>`, whose JSON must not change.

The Jinja templates read `spec.name`, `spec.summary` and so on, which works
for an object as for a dict; the task checks every template.

**Benefit.** Three modules stop knowing the key names of two dicts. A new
fact about an option is one field, with its behaviour beside it.

**Risk: M.** Many small call sites; `tests/test_cli_introspect.py`,
`test_cli_completion.py`, `test_web_commands.py`, `test_cli_background.py`
and five others read the dicts by key.

**Decision.** Order with 3.7. Recommended: 3.7 first (the tables become
handler attributes), then F1 reads those attributes in `CommandSpec.of`.
Alternative: F1 first, reading the tables; 3.7 then changes one method.

### F2. `RunView` for the web's runs area (priority 3)

**Now.** `web/api/runs.py` is 28 module functions; twelve take `state`, seven
take `prefix`, and the run-page functions pass `(run, now)` and `rows` between
them (`worker_rows`, `all_row`, `phase_strip`, `current_link`, `run_data`,
`:93-205`). `log_dir(state)`, `rel_prefix(state, prefix)` and
`full_prefix(state, rel)` are the same question about `state`. The log-line
format is parsed here (`LOG_RE`, `parse_line`, `:42, 234`) and again in
`cli/_view.py:61`; it is written in `_handler.py:279` and
`_task_manager.py:80` (dup list 3.8, "smaller").

**Proposed.** `RunView(state, prefix, now=None)` in the same module: `data()`,
`worker_rows()`, `all_row()`, `phases()`, `current()`, `log(...)`, `stdout()`,
`timing(worker)`; `RunView.at(state, rel)` (the 404 rules of `full_prefix`);
`RunView.link(state, prefix)`. The line format and its parser move to
`progress.py` as `LogLine` (format string, `parse`), used by the four places
above. Routes stay module-level functions (FastAPI).

**Risk: S.** `tests/test_web_runs.py`, `test_web_security.py`
(`full_prefix`'s refusals must stay exactly as they are).

**Decision.** The web's areas are "data functions" by the W06 design, and
most are thin (`dashboard`, `health`, `graph`). Is a class in an area wanted
at all? Recommended: yes, for `runs` only, where the functions share `(state,
prefix, now)`; the other areas stay as they are. Alternative: only move
`LogLine` to `progress.py` and leave the area alone.

---

## G. Storage

### G1. `KeyFormat` for the distribution store (priority 3)

**Now.** `storage/lmdb/distribution.py:88-122`: `uuid_key`, `text_key`,
`make_key(key_format, source, identifier)`, `decode_key(key_format, key)`,
`split_block(key_format, block)`. Each switches on the string `key_format`,
which is also passed to `StoreRunWriter`, `_IndexBlocks`, `build_store` and
`export_lmdb_runs`.

**Proposed.** `KeyFormat` with two subclasses, `UuidKeys` and `TextKeys`:
`make(source, identifier)`, `decode(key)`, `split(block)`, `join(keys)`;
`KeyFormat.named("uuid" | "text")`. The store's meta still records the name.

**Risk: S.** Bytes unchanged; `tests/test_distribution.py`. Small benefit;
listed because it is cheap and removes three switches.

---

## Recommended order

1. **A1** `WorkFiles`. Small, and B1 builds on it.
2. **B2** `IdmapSnapshot`. Small, independent, removes five copies.
3. **B1** `AssertionLog`. After A1.
4. **A2(a)** the `Runs` / `Run` / `RunRecord` methods; then 3.7 (dup list);
   then **A2(b)** `DetachedRun` and **F1** `CommandSpec`.
5. **E1** member mixins, with or after 3.10's generator bullet; **E2** store
   appliers.
6. **D2** `Sniffer`. Any time; touches nothing else.
7. **C1** `PortalTagger`, once Rob has chosen (a), (b) or (c).
8. **D1** `InputEntry`, after the full-size loads of #650-#656 are compared.
9. The priority 3 items as convenient: **A3**, **C3**, **E3**, **F2**, **G1**.
   **C2** when the MarkLogic export goes.

A1, B2, D2, E1, G1 and A3 touch disjoint files and can be done in parallel.

## Every decision, in one list

| # | Decision | Recommended |
|---|---|---|
| A1 | Name and home of the scratch-files class | `WorkFiles` in `process/work_files.py`; `WorkDir` subclasses it |
| A2 | Home of the run classes | stay in `progress.py` |
| A2 | `refuse_while_building`: method of `Runs`, or 3.7's `guarded` attribute | method first; 3.7 then calls it |
| A3 | Home of `EnvFile` | `lux_pipeline/environment.py` (approved) |
| B1 | Edit one set-up line of `phases/reconcile.py` (`:243`) | yes |
| B1 | `AssertionLog` in `identity_resolver.py` or its own module | same module |
| B2 | "Can have a snapshot": type check in the class, or `has_snapshot` on `AbstractIdmap` (base class) | type check in the class |
| B2 | Edit one set-up line of `phases/merge.py` (`:114`) | yes |
| C1 | (a) `PortalTagger`, (b) `PortalManager` with a multi-pass `TaskManager` (base class), (c) wait for the reference-graph answer | (a) now |
| C2 | Now, or with the removal of the MarkLogic export | with the removal |
| C3 | Two new methods on `LazyIndexes` (base class) | yes |
| D1 | Change `Loader`'s internals (base class) | yes |
| D1 | Before or after the full-size load comparison | after |
| E1 | Mixins, or behaviour on `ArtifactGenerator` (base class) | mixins |
| E2 | Change the bodies of three `Mapper` methods (base class) | yes |
| E3 | `write_slice` as a method of `IndexLoader` (base class) or left a function | method |
| F1 | Before or after 3.7 | after |
| F2 | A class in a web area at all | yes, `runs` only |

## Looked at and not proposed

- **`Config` (865 lines, 43 methods).** It holds the records, builds the
  components and also does the URI work (`make_qua`, `split_uri`,
  `canonicalize`, `fix_identifier`, `:523-728`). The URI half could be a class
  of its own, but those methods are called at about 75 places in 29 modules,
  five of them in the protected phase files, and a delegating method left on
  `Config` would be a shim. Not worth it now.
- **`ArtifactCache` (829 lines, 55 methods).** Large but one subject (an
  artifact's record, manifest entry, staleness and making). Staleness
  (`:457-640`) could be split out later; no state is handed around today.
- **`PostgresIdMap` (1,473 lines), `PooledCache` (1,124).** Dup list 3.12
  covers their repeated iterators, VACUUM and `clear`. Nothing structural to
  add.
- **`IdentityResolver.resolve_identity` and `apply_incremental`** (150 and 200
  lines), and its 25 `*_path` attributes set twice. Identify logic: left alone
  beyond B1.
- **Long mapper and merge methods**: `QleverMapper.transform` (512 lines),
  `Cleaner.process_names` (486), `LcnafMapper.process_rwo` (358),
  `RecordMerger.merge_common` (268), `mapper_utils._make_datetime` (309),
  `WdMapper.guess_type` (175), `Collector.collect` (171). Each is merge or
  export logic, or runs on every record; `QleverMapper.transform` binds its
  namespaces to locals on purpose (`:268-271`). Splitting them risks output
  for no change in behaviour, and the dup list already set "very long mapper
  functions as such" aside.
- **`cli/_timing_view.py` (17 functions), `web/api/timing.py`.** Renderers of
  one `PhaseSummary`; they share no mutable state. Dup list 1.8 already moved
  their constants.
- **`log.py` (17 functions).** A module API over process-wide handlers, in
  the style of `logging`; a class would be a singleton.
- **`process/utils/mapper_utils.py`, `period_spans.py`, `xpath_ops.py`,
  `sources/wikimedia/wikitext.py`.** Pure functions on a value or a text;
  `docs/codebase.md` names `mapper_utils` as the mappers' utilities.
  `xpath_ops` passes `what` (the record) through eleven functions and could be
  a class; small gain, and record fixes depend on it.
- **`cli/counts.py`, `list.py`, `_targets.py`, `web/api/counts.py`.** Dup
  list 3.6 and 3.8 (`Target`, `TargetsHandler`).
- **`ReconcileManager` / `MergeManager`, the `TaskManager` helpers.** Dup
  list 3.11.
- **The SPARQL functions in `artifacts/base.py:187-320`.** Dup list 3.3.
- **`_task_manager.py`'s seven module functions.** Worker entry points and
  log set-up that a spawned process must import by name.
- **Module functions in the configured sources.** Few (four at most in a
  module) and local: `sources/lc/loader.py`, `japan/loader.py`,
  `geonames/loader.py`.
- **The other web areas.** Thin, and functions by design (see F2).
- **`storage/postgres/pg_tune.py`.** Already classes (`Tuning` and five
  others); its ten functions are byte formatting and two disk probes.

## Not read in full

So no claim is made about them: `cli/initialize.py` (795 lines; its fourteen
module functions pass `cfgs`, `local` and `assume`, and may hide a class),
`cli/interactive.py`, `cli/testinstall.py`, `web/app.py`, `process/sheets.py`,
`artifacts/ai.py` (its five functions at `:813-863` take `configs`),
`artifacts/places.py`, `periods.py`, `languages.py`,
`storage/postgres/pg_tune.py`, and the insides of the mappers.

The assessment of 2026-12-25 (`docs/reviews/assessment-2026-12-25/`, index in its
`README.md`) takes up most of these, the insides of the mappers and the long
merge methods left alone above among them.
