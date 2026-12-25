# Architecture and infrastructure structure tasks (2026-12-25): for implementing agents

**No task starts until Rob has approved it.** The proposals, their reasons
and the decisions (D1 to D9) are in `architecture.md`; the ids here are the
same. A task that "waits on" a decision is not started until that decision
is recorded.

## Approved 2026-12-25: no task here

State on 2026-12-25: **STO-2 merged (PR #701)**, **CLI-1 merged (PR
#702)**, **ART-1 merged (PR #703)**, **INF-1 merged (PR #704)**.

| Finding | Option taken |
|---|---|
| INF-1 | One PR: `isinstance(store, PostgresStorage)` for `pg_maintain`; `is_empty` and `master_name` on the bases; no `count`; identify's and backup's probes left with a comment |
| ART-1 | `Artifact` in `artifacts/artifact.py` |
| CLI-1 | `Installation` in `cli/initialize.py`; `PostgresServer` in `storage/postgres/server.py` |
| STO-2 | `_run` falls back to plain SQL (bugs fragment) |

A task "after INF-1" (or ART-1, CLI-1, STO-2) branches from `main` once
that PR is merged, and its first step is to read that PR's diff: whatever
it already did is struck from the task, and the PR body says so.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against
  `main`. **Never stack PRs.** Where a task is "after" another, wait until
  that one is merged, then branch from `main`.
- Read `CLAUDE.md` and the task's `docs/modules.md` sections first. Line
  numbers are from `main` at f3e9c633 and have moved: find symbols by name.
- **Confirm the item before changing anything**: run the greps the task
  gives and compare with what it says. If the code has moved on, stop and
  report.
- A **move** changes no behaviour: method bodies move verbatim. A **fix**
  changes exactly what it says. A **tests** task changes nothing under
  `lux_pipeline/`.
- Never edit a `with timer.stage(...)` block. The loops in `process/phases/`
  are not edited. No task here names a line in a phase file; if one seems
  to need it, stop and report.
- No shim: when a function becomes a method, the function is deleted and
  every caller (package, tests, docs) changes in the same PR. Check with
  `grep -rnw <old name> lux_pipeline tests docs`.
- Store class paths, backup formats and manifest file names do not change.
  Confirm with `grep -rn '<ClassName>' ../pipeline-configs/subs
  ../pipeline-configs/system` and say so in the PR.
- A component's `__init__` opens no files. Library code never prints. Every
  record is processed by exactly one worker. YUIDs are never deleted
  outside `lux pg-maintain --expire-yuids`.
- A base class change is marked **BASE CLASS** and needs Rob's approval of
  that proposal specifically.
- Tests: write the new tests first, then `python -m pytest tests/ -q`
  (`/Users/rs2668/Development/ENV/bin/python`; in a worktree set
  `PYTHONPATH` to it). Build tests on `tests/webui_fixtures.py`, never on
  `docs/sample_config` or pipeline-configs. Once AR3 is merged,
  `tests/test_build_chain.py` must pass unchanged for every **move**.
- Docs: correct each `docs/modules.md` section the change makes wrong, in
  the same PR.
- The PR body says what changed, the test counts, what was not verified,
  and the pipeline-configs note.
- An item whose recommendation is "don't" or "not now" has a task entry
  that says what would be done if Rob decides otherwise. It is not started
  on the strength of this document.

## Dependencies at a glance

| Task | After | Waits on |
|---|---|---|
| AR1 | none | AR1's decision |
| AR2 | none | D6 |
| AR3 | AR1, AR2 | D6 |
| AR4 | AR3 | D6 |
| AR5a | AR3; ART-1 (both edit `config.py`) | D1, D2 |
| AR5b | AR5a | D1 |
| AR6a | AR3 | base class |
| AR6b | none | none |
| AR6c | AR6a, AR6b, AR7, IN9 | D9 |
| AR7 | AR6a, INF-1 | order against DUP-3.11 |
| AR8 | INF-1, IN2 | D3 |
| AR9 | none | D7 |
| AR10 | none | none |
| AR11 | none | D5 |
| AR12 | AR2 | none |
| AR13 | AR4 | `--samples` for part 4 only |
| AR14 | ART-1 | AR14 |
| AR15, AR17 | not started | "don't" |
| AR16, AR18 | not started | "not now" |
| AR19 | no task | lands in DUP-4.4 / STRUCT-C2 |
| IN1 | none | IN1 |
| IN2 | INF-1, STO-2 | D3 |
| IN3, IN4, IN5, IN6, IN7 | INF-1 | none |
| IN8 | IN2 to IN7, IN42 to IN45 | none |
| IN9, IN10, IN11 | ART-1 | IN10's |
| IN12 | IN11 | none |
| IN13 | ART-1 | base class |
| IN14 | none | none |
| IN15 | ART-1 | none |
| IN16 | none | none |
| IN17 | none | IN17's |
| IN18 | ART-1, IN15 | none |
| IN19 | none | none |
| IN20 | AR5b | D4 |
| IN21 | AR9 | IN21's |
| IN22 | AR5a, IN20, IN21, IN23 | none |
| IN23 | CLI-1, AR5a | none |
| IN24 | AR9 | none |
| IN25 | IN13 | base class |
| IN26 | none | IN26's check |
| IN27 | none | none |
| IN28 | CLI-1 | none |
| IN29 | IN28; DUP-3.6 | IN29's |
| IN30 | none | name |
| IN31 | none | none |
| IN32 | INF-1, IN41 | none |
| IN33 | no task | lands in DUP-3.7 |
| IN34 | no task | lands in DUP-3.6 / DUP-3.8 |
| IN35 | INF-1, AR5a | base class |
| IN36 | IN35 | rule text |
| IN37 | IN23 | the two fixes |
| IN38 | no task | lands in STRUCT-A2b (or the security fragment) |
| IN39 | none | optional |
| IN40 | none | IN40's |
| IN41 | STO-2, INF-1 | none |
| IN42 | STO-2, IN2, IN41 | none |
| IN43 | IN42 | none |
| IN44 | DUP-3.12's iterators, IN42 | base class |
| IN45 | IN44 | none |
| IN46 | not started | "not yet" |
| IN47 | no task | lands in STRUCT-G1 |
| IN48 | IN44 | none |
| IN49 | IN1 | IN49's |
| IN50 | IN49 | none |
| IN51, IN54 | the ashmol / mds decision | that decision |
| IN52 | IN50 | base class |
| IN53 | IN52 | base class |
| IN55 | none | none |
| IN56 to IN60 | not started | "don't" |

Files shared between tasks are listed in `architecture.md`, "Order, and what
must be sequenced". Two tasks in one row of that table are never open
together.

---

## AR1. Filesystem `IdMap`: identify's write path (addition) **BASE CLASS**

**After.** None.

**Files and symbols.** `storage/idmap/filesystem.py`: `FsMap` (`set`,
`_persist`, `_load`), `IdMap` (`mint`, `has_update_token`,
`add_update_token`). `storage/idmap/memory.py`: `assign_bulk`,
`delete_empty_yuids` (the contract to match). `storage/idmap/abstract.py`:
`AbstractIdmap.assign_bulk`. `tests/test_idmap_abstract.py` (`MAPS`, the
allowed-list).

**Confirm first.**
- `grep -n "def assign_bulk\|def delete_empty_yuids" lux_pipeline/storage/idmap/*.py`:
  `assign_bulk` in abstract, memory, postgres, subsidiary;
  `delete_empty_yuids` in memory and postgres only.
- `grep -n "delete_empty_yuids" lux_pipeline/process/identity_resolver.py`:
  one unguarded call.
- Read `filesystem.IdMap.mint`: `data[key] = yuid`, `data[yuid] = [key]`.

**Steps.**
1. Tests first (`tests/test_idmap_abstract.py`, or a new
   `tests/test_idmap_filesystem.py`): for the same `items` (a new cluster;
   a member moved from another YUID with `prior` given; an unchanged
   member), the filesystem map and the memory map return equal stats, and
   afterwards `get(member)` and `get_cluster(member)` agree between them. A
   second `IdMap` built on the same file reads what the first wrote.
   `delete_empty_yuids` removes a YUID whose list holds only a token and
   leaves one with a member; returns the count.
2. `AbstractIdmap.delete_empty_yuids(self, yuids)`: raises
   `NotImplementedError`, beside `assign_bulk`.
3. `filesystem.IdMap.assign_bulk(items)`: for each `(yuid, members,
   prior)`: make `data[yuid]` if absent; for each member, remove it from
   its prior YUID's list when that differs, set `data[member] = yuid`,
   append to `data[yuid]` if not there. The update token in a YUID's list
   is kept as `add_update_token` keeps it. One `_persist()` at the end. Use
   the key forms this class's `mint` and `get` use, not memory's.
4. `delete_empty_yuids`: memory's rule, one `_persist()`.
5. Class docstring: what it is for; no locking, one writer at a time.

**Must stay identical.** Nothing reads this class in a build. The memory
and Postgres maps are not touched. Check: the full suite.

**Docs.** `docs/modules.md` `storage/idmap/abstract.py` section.

**Not verifiable locally.** Nothing.

**Size.** About 50 lines and 80 of tests. Half a day.

## AR2. Fixture installation for a chain (tests)

**After.** None. Parallel with AR1.

**Files and symbols.** `tests/webui_fixtures.py`: `SOURCES`,
`installation_records`, `make_installation`, `make_configs`.
`tests/test_webui_fixtures.py`. Patterns to copy:
`tests/test_index_artifacts.py:50-55` (an `indexes` block,
`indexLoaderClass`, `LmdbReconciler`); `tests/test_index_rows.py:70-80`
(adding a loader to a record); `tests/test_update_export.py:42-97` (a
results record and globals); `tests/test_pairs.py` (a pairs record).

**Confirm first.**
- `grep -n "loaderClass\|input_files\|reconcilerClass" tests/webui_fixtures.py`: nothing.
- `grep -n "wikimedia" lux_pipeline/sources/lux/final/mapper.py`: line 23
  reads `self.configs.external["wikimedia"]`.
- `Mapper.transform` in `process/base/mapper.py` returns the record.

**Steps.**
1. Add to `SOURCES`: `tiny_a`, `tiny_b` (internal, `mapperClass`
   `lux_pipeline.process.base.mapper.Mapper`, namespaces under
   `https://example.org/`), `tiny_auth` and `wikimedia` (external, base
   mapper). `DEFAULT_SOURCES` unchanged.
2. `CHAIN_SOURCES` and `CHAIN_EXTRA` (an `extra` for `make_installation`):
   `input_files` for the three loaded sources (one `jsonl.gz` each under
   `dumps_dir`; the entry's shape from `docs/loader-dsl.md` and
   `tests/test_loader_dsl.py`); `tiny_auth` with `indexes`, an index loader
   and `LmdbReconciler`; `merged` with `Cleaner` and `GlobalReconciler`; a
   `pairs` artifact record; an `artifacts_dir`; the globals.
3. `chain_records()`: `{source: [records]}` for the cases in
   `architecture.md` AR3's second table.
4. `write_dumps(cfgs, records_by_source)`.
5. `tests/test_webui_fixtures.py`: the chain installation builds with
   `make_configs(tmp_path, instantiate=True, sources=CHAIN_SOURCES,
   extra=CHAIN_EXTRA)`; `results["merged"]["mapper"]` is a `Cleaner`;
   `write_dumps` writes three files the loader's `prepare` finds.

The globals list is found by running: build, call the merged mapper on one
record, add each `KeyError`'s name. Record the final list in a comment.

**Must stay identical.** Every existing test.

**Docs.** The module docstring of `tests/webui_fixtures.py`.

**Not verifiable locally.** Nothing.

**Size.** About 150 lines. Half a day to a day (the globals).

## AR3. The build chain test (tests)

**After.** AR1, AR2 merged.

**Files and symbols.** New `tests/test_build_chain.py`. Read first, in
full: `tests/test_update_patterns.py` (`Instance`, `Instance.lux`,
`Instance.build`, the `Queue` stand-in), `tests/test_export_installation.py`,
`tests/memory_refs.py`.

**Confirm first.**
- `grep -rn "Cleaner(" tests/`: nothing.
- `grep -n "PassThrough\|NoDiffs" tests/test_update_patterns.py`: the stubs
  this test does not use.

**Steps.**
1. A module-scoped fixture (`tmp_path_factory`, a `pytest.MonkeyPatch()`
   made by hand): `make_installation` with AR2's sources and extra;
   `LUX_BASEPATH` set; `runtime._cfgs` reset; `write_dumps`; the two queues
   replaced as `test_update_patterns.py:117-120` does;
   `reference_idle_timeout` and `reference_idle_poll` 0. The configured
   filesystem idmap is **not** replaced.
2. Run, each through `cli._entry.run([...])` with `--engine null
   --max-workers 1 --no-ui` and its own `--prefix`, asserting exit 0:
   `load` per source; `artifact --source tiny_auth`; `artifact --stale`;
   `reconcile --source all` (with its tail); `merge --source all
   --live-idmap`; `portal`; `export`; `export --type nt`; `export --format
   lmdb`. Take each command's exact options from `docs/cli.md`.
3. One test function per row of `architecture.md` AR3's two tables, reading
   what the fixture left (caches through a fresh `make_configs` on the same
   root; assertion and distance files through `WorkFiles` and the names in
   `progress.py`, never built by hand).
4. Write assertions against the first green run; then freeze them. Where
   the first run shows behaviour that looks wrong, do not fix it and do not
   assert it: report it in the PR.
5. Module docstring: what is real, what is stubbed, what is not covered.

**Must stay identical.** Tests only. The module runs in under 10 s: report
`--durations=10`.

**Docs.** Remove TODO-8 from `docs/reviews/outstanding.md`, saying in the PR what the
test does not cover.

**Not verifiable locally.** Nothing; this is the local check.

**Size.** About 300 lines. A day.

## AR4. One real child step (tests)

**After.** AR3 merged.

**Files and symbols.** `tests/test_build_chain.py`. `cli/_steps.py`:
`StepsHandler.run_step`, `step_env`. `cli/_handler.py`: `lux_argv`.
`tests/conftest.py`: `_uploads_ready`, `_no_machine_settings`.

**Confirm first.** `grep -n "run_step" tests/*.py`: every hit stubs or
replaces it.

**Steps.**
1. One test after the fixture: `lux build --from export --to export
   --engine null --max-workers 1 --no-ui` through `entry.run`, `run_step`
   real. Check what `_no_machine_settings` leaves in `os.environ`
   (`LUX_BASEPATH`; in a worktree, `PYTHONPATH`, since the child runs
   `python -P`).
2. Assert: exit 0; the build's `run.json` lists the export step; the
   step's own `run.json` names the build's prefix as its parent; the export
   file exists and holds the first cluster's record.
3. If the child needs anything that lives only in the parent (the queue
   stand-ins), report and stop: export should not read the queues.

**Must stay identical.** Tests only.

**Docs.** The module docstring.

**Not verifiable locally.** Nothing.

**Size.** About 40 lines. Two hours.

## AR5a. `Source(dict)` (move)

**After.** AR3 and ART-1 merged. Waits on D1, D2.

**Files and symbols.** `config.py`: `handle_config_record` (the `filed`
branch), `instantiate`, `instantiate_all`, `build_component`,
`give_networkmap`, `source_config`. `records.py`: `instantiate_source`.
`web/state.py`: `AppState.build_all`. `cli/testinstall.py`:
`check_components` (or where CLI-1 left it). `cli/show.py` (three calls).
`artifacts/indexes.py` (one). `sources/wikidata/uploader.py` (one).
`process/tasks/_task_manager.py`: `_run_worker`.

**Confirm first.**
- `grep -rn "\.instantiate(\|instantiate_source(" lux_pipeline tests --include=*.py | grep -v "def "`:
  config 3, records 1, show 3, testinstall 1, indexes 1, wikidata/uploader
  1, web/state 1; tests: `test_config_components` 1, `test_config_records`
  3, `test_marklogic_no_cache` 1, `test_records` 3,
  `test_show_judgments_rules` 1.
- `grep -rnE "\.(internal|external|results)\[[^]]+\] = " tests`: 12 lines
  in 7 files.
- `grep -n "type(.*) is dict\|is not dict" lux_pipeline/config.py lux_pipeline/config_store.py lux_pipeline/artifacts/record.py`:
  read each; note any a `Source` can reach.

**Steps.**
1. Tests first (`tests/test_config_components.py`): a filed source is a
   `Source` and a `dict`; `build()` twice returns the same component
   objects; `built`; `group`; `json.dumps` of an unbuilt `Source` equals
   that of its record; a failing component raises as `instantiate` did,
   with the same log line.
2. `class Source(dict)`: `__init__(self, record, configs=None,
   group=None)`; `name` property; `build()` = `instantiate`'s body from the
   path resolution to the component loop, verbatim, guarded by `built`;
   still sets `self["all_configs"]`.
3. `handle_config_record` files `Source(rec, configs=self, group=typ)` for
   the three source types.
4. Delete `Config.instantiate` and `records.instantiate_source`; change
   every caller to `cfgs.source_config(name).build()` (check what
   `source_config` returns for a results record; if it does not cover
   results, the caller reads `cfgs.results[name]`). `instantiate_all`: three
   loops of `.build()` in today's order.
5. `AppState.build_all` and `check_components`: loops of `build()`, keeping
   the lock and the carry-on-past-a-failure.
6. The 12 test lines file a `Source`.
7. A debug log line in `_run_worker` with the seconds `instantiate_all`
   took (D2); not inside any `timer.stage`.

**Must stay identical.** The components built, their order, the exceptions.
`tests/test_build_chain.py` and `tests/test_update_patterns.py` unchanged
and green. `git diff --stat main -- lux_pipeline/process/phases` is empty.

**Docs.** `docs/modules.md` `config.py` ("A source's components") and
`records.py` sections; `docs/codebase.md` "Where new code goes" (a row for
`Source`).

**Not verifiable locally.** `LUX_BASEPATH=../pipeline-configs/system lux
config check` locally; on databox_dev `lux testinstall`, `lux counts`, and
the `instantiate_all` seconds from one worker's log.

**Size.** About 150 lines over 11 files. 4 to 6 hours.

## AR5b. `Config.global_reconciler` (move) **BASE CLASS**

**After.** AR5a merged.

**Files and symbols.** `config.py`. `process/base/mapper.py`:
`Mapper.__init__`, `trash_different_from`. `process/reconciler.py`:
`Reconciler.__init__`, `reconcile`, `diff_origin`. `process/collector.py`:
`Collector.__init__`, `collect`.

**Confirm first.**
- `grep -rn "global_reconciler" lux_pipeline --include=*.py`: 13 lines in
  the three files; none in `sources/`.
- `grep -rn "global_reconciler" tests`: 13 lines in 6 files
  (`test_pairs.py` 7).

**Steps.**
1. Test first: on the fixture installation after `instantiate_all`, every
   mapper's `global_reconciler` is `cfgs.results["merged"]["reconciler"]`.
2. `Config.global_reconciler`: `return self.results["merged"].get("reconciler")`.
3. In each of the three classes: remove the assignment in `__init__` and
   the two-line lazy block; add a read-only property `global_reconciler`
   returning the `Config`'s (`Reconciler` holds it as `self.config`). No
   other line of `reconcile`, `collect` or `trash_different_from` changes.
4. The six test files set `cfgs.results["merged"]["reconciler"]` where they
   assigned to an instance; a stub `cfgs` gains a `global_reconciler`
   attribute.

**Must stay identical.** Reconcile output. Local: the chain test (its
different-from case runs `trash_different_from` and the collector).
databox_dev: `lux reconcile --source ycba --no-finish`, assertion files
within main's run-to-run spread (about 30 lines in 166k).

**Docs.** `docs/modules.md` `config.py` section.

**Not verifiable locally.** The ycba comparison.

**Size.** About 30 lines. Two hours.

## AR6a. `TaskManager.check` and `run_workers` (move) **BASE CLASS**

**After.** AR3 merged.

**Files and symbols.** `process/tasks/_task_manager.py`:
`TaskManager.process`. The managers that override `process`:
`reconcile_task.py`, `merge_task.py`, `export_task.py`, `refetch_task.py`,
`validate_task.py`, and any other the grep finds.

**Confirm first.**
- `grep -n "super().process(" lux_pipeline/process/tasks/*.py`: every site.
- `grep -n "self.check()" lux_pipeline/process/tasks/*.py`: reconcile 2,
  merge 2, export 1, refetch 1, validate 1.
- Read each overriding `process`: `self.check()` comes before
  `clear_stale`, `release_claims`, `new_update_token`, `prepare_snapshot`.
  **This order must not change.**

**Steps.**
1. Tests first (`tests/test_task_engines.py`): a manager with no `check`
   runs; a manager whose `check` raises starts no worker; for
   `ReconcileManager` and `MergeManager`, a raising `check` leaves the
   previous run's files in place and mints no token (patch `clear_stale`
   and `new_update_token` to record calls).
2. `TaskManager.check(self)`: `pass`, docstring "raise `ValueError` before
   any worker starts".
3. Rename the body of `TaskManager.process` to `run_workers(engine, prefix,
   view)`; `process` becomes `self.check(); return self.run_workers(engine,
   prefix, view)`.
4. In each overriding `process`, replace `super().process(` with
   `self.run_workers(`. Nothing else in those methods changes.

**Must stay identical.** The order of statements in every manager's
`process`: its diff is one identifier per `super().process` call. The chain
test and `tests/test_update_patterns.py` green.

**Docs.** `docs/modules.md` `process/tasks/_task_manager.py` section.

**Not verifiable locally.** Nothing (Ray with `LUX_TEST_RAY` set).

**Size.** About 25 lines. Two hours.

## AR6b. `BUILD_PHASES` in `progress.py` (move)

**After.** None.

**Files and symbols.** `progress.py` (beside `DRIVER_COMMANDS`).
`cli/build.py`: `PHASES`. `process/base/uploader.py`: `BUILD_PHASES`,
`UPLOAD_AFTER`. `process/utils/timing_report.py`: `PHASE_ORDER`.
`tests/test_idmap_backup.py:293`.

**Confirm first.** `grep -rn "BUILD_PHASES\|PHASE_ORDER\|build\.PHASES\|import PHASES" lux_pipeline tests --include=*.py`
and read each. Read `build.CommandHandler.steps` for the sub-step names a
run directory can have.

**Steps.**
1. Test first: `timing_report.PHASE_ORDER` contains every name
   `build.CommandHandler.steps` can produce, in build order; a report with
   an `artifacts` and an `export-lmdb` run orders them in place.
2. `progress.BUILD_PHASES`; delete `uploader.BUILD_PHASES` and change its
   readers; `cli/build.PHASES = BUILD_PHASES`.
3. `PHASE_ORDER`: the pre-build names (`download`, `harvest`, `load`),
   then each build phase followed by its sub-steps. Drop names no step has
   (`sheets`, `export-merged`, ...): old flat runs are not read (#396). Say
   so in the PR.
4. The pinning test becomes a test that there is one tuple.

**Must stay identical.** `lux build`'s plan and `lux upload`'s `after`
values (`tests/test_cli_build.py`, `test_idmap_backup.py`,
`test_uploads.py`).

**Docs.** `docs/modules.md` `progress.py`, `cli/build.py`, uploader
sections.

**Not verifiable locally.** `lux timing-report` over a real build's runs on
databox_dev (order only).

**Size.** About 30 lines. Two hours.

## AR6c. `ready()`, `lux build --check`, testinstall (addition) **BASE CLASS**

**After.** AR6a, AR6b, AR7, IN9 merged. Waits on D9.

**Files and symbols.** `cli/_handler.py`: `BaseHandler`, `CommandHandler`
(`make_manager`, how `process` prepares sources). `cli/build.py`:
`CommandHandler.process`, `steps`; the artifact and mapped-version checks
(on `ArtifactCache` after IN9). `cli/update.py`: `check_ready`.
`cli/_entry.py`: `resolve_command`. `cli/testinstall.py`
(`InstallationChecks` if IN28 merged). `tests/command_specs.json` (a new
option appears).

**Confirm first.** Read `CommandHandler.process` for the exact sequence
from parsed args to `manager.process(...)`; `ready` repeats it up to
`manager.check()` and no further.

**Steps.**
1. Tests first: on the fixture installation with no `reference_uris.txt`,
   `lux build --check` prints merge's row and exits 1; after the chain
   (AR3's fixture) it exits 0; `--check` writes no run record, starts no
   worker, clears nothing (`clear_stale` patched to fail the test if
   called); `lux testinstall`'s new check reports the same rows.
2. `BaseHandler.ready(self, args)`: `[]`.
3. `CommandHandler.ready`: build the manager, prepare the sources, call
   `manager.check()` in a `try`; a `ValueError` is one `("error", text)`
   row.
4. `build.CommandHandler.ready`: for each selected phase, resolve its
   handler through `_entry.resolve_command`, parse the argv `steps()` gives
   it, call its `ready`; add the artifact and mapped-version checks as
   rows. `update`'s the same with `check_ready`.
5. `--check` on `lux build`: print the rows under each step, exit 1 on any
   error row. `--dry-run` is not changed.
6. `cli/testinstall.py`: one check, "ready to build".

**Must stay identical.** `lux build --dry-run`'s output
(`tests/test_cli_build.py::test_dry_run_runs_nothing`,
`test_a_dry_run_writes_no_record`). A build without `--check`.

**Docs.** `docs/cli.md` (`lux build`), `docs/rebuild.md`, `docs/modules.md`
`_handler`, `build`, testinstall sections; remove TODO-6 from
`docs/reviews/outstanding.md`.

**Not verifiable locally.** `lux build --check` on databox_dev.

**Size.** About 120 lines. A day.

## AR7. Update-mode managers as subclasses (move)

**After.** AR6a and INF-1 merged. This task is the one implemented for
the structure fragment's P18 as well (its duplicate).

**Files and symbols.** `process/tasks/reconcile_task.py`:
`ReconcileManager` (`__init__`, `maybe_add`, `check`, `_distributed`,
`why_not_finish`, `clear_stale`, `clear_reference_queues`, `process`),
`changed_records`. `process/tasks/merge_task.py`: `MergeManager`
(`__init__`, `maybe_add`, `check`, `check_work_dir`, `plan`,
`prepare_snapshot`, `_distributed`, `_update_worker`, `process`).
`cli/reconcile.py`, `cli/merge.py`: `make_manager`.

**Confirm first.**
- `grep -n "work_dir" lux_pipeline/process/tasks/reconcile_task.py`: tests
  at seven places.
- The same for `merge_task.py`: five tests, and `check_work_dir`, `plan`,
  `_update_worker`.
- `grep -rn "ReconcileManager(\|MergeManager(" lux_pipeline tests`: the
  construction sites.

**Steps.**
1. Tests first: `cli/reconcile.make_manager` returns an
   `UpdateReconcileManager` with `--work-dir` and a `ReconcileManager`
   without; the same for merge. The parent classes' source no longer
   contains `work_dir` (`inspect.getsource`).
2. `UpdateReconcileManager(ReconcileManager)` in `reconcile_task.py`: each
   `if self.work_dir is not None:` branch's body becomes the subclass's
   override of that method, calling `super()` where the branch fell
   through to shared code. `process` is the update branch of today's
   `process`, verbatim.
3. `UpdateMergeManager(MergeManager)` the same; `check` is
   `check_work_dir`'s body; `_distributed` is `_update_worker`'s body;
   `prepare_snapshot` returns `"live"`; `plan` moves whole.
4. The parents lose the branches and the `work_dir = None` attribute. The
   update's second `self.check()` after `plan` stays, in the subclass.
5. `make_manager` in both CLI modules chooses by `args.work_dir`.
6. Tests that built a manager with `work_dir` build the subclass.

**Must stay identical.** For both modes: the sources selected and their
order, each worker's share, the driver's sequence of calls. Local:
`tests/test_update_patterns.py` (15 datasets with an oracle rebuild),
`test_update_merge.py`, `test_update_reconcile.py`, `test_reconcile_task.py`,
`test_merge_task.py`, the chain test. No file under `process/phases/`
changes.

**Docs.** `docs/modules.md` `reconcile_task`, `merge_task`, `cli/update.py`
sections; `docs/update.md` where it names the managers;
`docs/reviews/outstanding.md` DUP-3.11 (a note: update mode is now a
subclass).

**Not verifiable locally.** `lux update` end to end on databox_dev (the
#633 test).

**Size.** About 200 lines moved, 60 removed. Half a day to a day.

## AR8. `SnapshotIdMap` is an `AbstractIdmap` (addition) **BASE CLASS**

**After.** INF-1 and IN2 merged. Waits on D3.

**Files and symbols.** `storage/idmap/snapshot.py`: `SnapshotIdMap`,
`ReadOnlyIdMapError`, `_refuse`. `storage/idmap/memory.py`: `mint`.
`process/reference_manager.py` (the comment naming Redis).
`tests/test_idmap_abstract.py`: `MAPS`.

**Confirm first.** `grep -n "^class SnapshotIdMap" lux_pipeline/storage/idmap/snapshot.py`
(no base). List `AbstractIdmap`'s and `AbstractMap`'s public methods and
mark which `SnapshotIdMap` defines, which it refuses, which it would
inherit.

**Steps.**
1. Tests first: the snapshot in the conformance test for reads
   (`get`, `get_multi`, `get_cluster`, `has_item`, `iter_keys`, `__len__`);
   every write method raises `ReadOnlyIdMapError`, the inherited ones
   included (`update`, `mint`, `assign_bulk`, `clear`, `delete`).
2. `class SnapshotIdMap(AbstractIdmap)`; do not call a base `__init__` that
   opens anything; `iter_keys` and `__len__` over the snapshot file.
3. `memory.IdMap.mint(key, slug="", typ="")`.
4. The Redis comment in `reference_manager.py` rewritten.

**Must stay identical.** Every value a snapshot answers
(`tests/test_idmap_snapshot.py`, `test_pinned.py`). `IdmapSnapshot.supported`
keeps its exact-type test.

**Docs.** `docs/modules.md` `storage/idmap/snapshot.py`,
`storage/idmap/abstract.py`.

**Not verifiable locally.** A merge reading the real snapshot: the next
databox_dev build's merge (no separate run).

**Size.** About 40 lines. Three hours.

## AR9. Config keys: catalogue, warn, census (addition)

**After.** None. Waits on D7.

**Files and symbols.** `config_schema.py`: `SOURCE`, `BASE`, `MAP`,
`COMPONENTS`. `config_checks.py`: `RecordCheck.unknown_key_problems`,
`SourceCheck`. `storage/idmap/subsidiary.py`, `cli/_targets.py`
(`master`). `process/base/harvester.py` docstring table.

**Confirm first.**
- For each key in `architecture.md` AR9: `grep -c '<key>' lux_pipeline/config_schema.py`
  is 0 (`download_verify_ssl` 1, artifacts only).
- `grep -rn '"master"' ../pipeline-configs/subs ../pipeline-configs/system`:
  no map record uses it. If one does, stop and report.
- `grep -rn "testerClass\|\"tester\"" lux_pipeline ../pipeline-configs`.

**Steps.**
1. `tests/test_config_census.py` first: collect string-literal keys read
   from a source's `config` in `process/base/*.py` and the configured
   sources (by AST); each is in the catalogue for sources or in an
   `ALLOWED` dict with a reason; every catalogued key not marked `unused`
   or `planned` has a reader or is in a second allow-list. It fails on main
   for the keys named.
2. Catalogue the keys with the code's defaults. Do not add `forceReload` or
   `hasDifferentFrom` (allow-list them with the reason).
3. `SourceCheck`: warnings from `unknown_key_problems` over the catalogue's
   source keys plus `optional_keys` of the record's classes where defined.
   Test: a source record with `fetch_heders` warns; the fixture
   installation's records do not.
4. Remove the `master` alias (both sites), `testerClass` and
   `Component("tester")`.
5. The harvester docstring points at the catalogue in place of its table.

**Must stay identical.** How any record is loaded or built.

**Docs.** `docs/modules.md` config section; `docs/install.md` if it names
`master`.

**Not verifiable locally.** `LUX_BASEPATH=../pipeline-configs/system lux
config check` must show 0 warnings: run it and paste the count. Companion
pipeline-configs PR: drop `subconfigs` from `system.json`.

**Size.** About 150 lines over 4 files. Half a day.

## AR10. The run record keeps every failed worker (addition)

**After.** None.

**Files and symbols.** `progress.py`: `RunRecord.finish_from`, `finish`.
`process/tasks/_task_manager.py`: `WorkerFailed`.

**Confirm first.** `grep -n "failures" lux_pipeline/progress.py`: nothing.

**Steps.** Test first (`tests/test_run_files.py`): a record finished from a
`WorkerFailed([(2, ValueError("x")), (5, KeyError("y"))])` holds `error` as
today and `failures == [{"worker": 2, "error": "ValueError: x"}, {"worker":
5, "error": "KeyError: 'y'"}]`; any other exception writes no `failures`
key. Then the lines in `finish_from` / `finish`.

**Must stay identical.** Every existing key of `run.json`.

**Docs.** `docs/modules.md` "A run's directory".

**Not verifiable locally.** Nothing.

**Size.** About 15 lines. One hour.

## AR11. `lux_pipeline/__init__.py` (fix)

**After.** None. Waits on D5.

**Files and symbols.** New `lux_pipeline/__init__.py`. `pyproject.toml`.
`CLAUDE.md`, `docs/codebase.md`.

**Confirm first.** `find lux_pipeline -name __init__.py -not -path '*/old/*'`:
six, none at the top. `grep -n "namespaces" pyproject.toml`.

**Steps.** Test first: `import lux_pipeline; assert lux_pipeline.__file__`.
Add the empty file. Check `pip install -e .` in a scratch venv finds the
same packages (`namespaces = true` may stay). CLAUDE.md's first paragraph
and `docs/codebase.md` lose "namespace package: no `__init__.py`".

**Must stay identical.** Every import; `python -P -m
lux_pipeline.cli._entry help`.

**Docs.** As above.

**Not verifiable locally.** On databox_dev after the pull: `python -c
"import lux_pipeline; print(lux_pipeline.__file__)"` and `lux help`.

**Size.** One file, two doc sentences. Thirty minutes.

## AR12. `Cleaner` unit tests (tests)

**After.** AR2 merged.

**Files and symbols.** New `tests/test_cleaner.py`.
`sources/lux/final/mapper.py`: `Cleaner.transform` and what it calls. Read
`bugs.md` BUG1, BUG5, BUG19 and BUG37 first (the items that edit
`Cleaner`).

**Confirm first.** `grep -rn "Cleaner(" tests/`: nothing.

**Steps.** On AR2's chain installation, the merged mapper. A table of
`(name, before, after)` for: a Person's names (primary, alternate, sort;
per language); `equivalent` rewritten; a metatype classification; an image
from `wikimedia`; a record with nothing to clean. `after` is what the code
returns today. Where a bug item will change it, a comment names the item.

**Must stay identical.** Tests only.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** About 200 lines. Half a day.

## AR13. Tests: README, markers, the two skips (tests)

**After.** AR4 merged. Part 4 (`sample_config`) waits on Rob's answer and
is not started; it is the same decision as SAMPLE-1 in
`docs/reviews/outstanding.md`, which lists what each reader needs.

**Files and symbols.** New `tests/README.md`. `pyproject.toml`.
`tests/test_identity_streaming.py::test_stream_partition_matches_reference`.
`tests/test_web_runs.py::test_a_builds_stream_passes_to_the_next_step`.

**Confirm first.** `grep -n "tool.pytest" pyproject.toml`: nothing.
`grep -rn "pytest.mark.skip(" tests`: the two.

**Steps.**
1. `tests/README.md` (asked for by this item, not a proactive doc).
2. `[tool.pytest.ini_options]` with `markers = ["slow", "web", "engine"]`;
   mark the mp engine tests, the `LiveServer` tests and AR4. No `addopts`
   deselecting anything.
3. The streaming test: one hour to revive; else delete it and the CLAUDE.md
   sentence.
4. The web runs test: wait for the first `status` event, then write the
   child run, then assert the next `status` names it. Run it 50 times in a
   shell loop before unskipping.

**Must stay identical.** `python -m pytest tests/ -q` still runs every
test.

**Docs.** CLAUDE.md "Environment and testing" (the two skips).

**Not verifiable locally.** Nothing.

**Size.** Half a day.

## AR14. What a build's artifact check covers (docs)

**After.** ART-1 merged.

**Files and symbols.** `docs/artifacts.md` (where `lux build`'s check is
described). `cli/build.py`: `check_artifacts` (read only).

**Confirm first.** `check_artifacts` reads `status()` for every configured
artifact and raises on any error level.

**Steps.** One sentence in `docs/artifacts.md`: a build checks every
enabled artifact, whether or not its phases read it; a disabled artifact is
not checked. No code.

If Rob chooses option (a) instead: a `reads` class attribute (tuple of
artifact names or kinds) on the handlers that read artifacts;
`build_problems` takes the union for the selected phases; tests for an
upload-only artifact at the error level not refusing a build.

**Must stay identical.** Everything.

**Docs.** As above.

**Not verifiable locally.** Nothing.

**Size.** One sentence. Ten minutes.

## AR15. A `Phase` registry: not to be done

**After.** Not started: the recommendation is "don't". AR6 answers the
same need.

**If Rob decides otherwise.** Files: a new `process/phases/registry.py`;
`cli/build.py`, `progress.py`, `timing_report.py`, `web/api/commands.py`.
Confirm first: `docs/modules.md` `cli/_entry.py` section's "never tables
keyed by its name", which the change would have to rewrite. Steps: one
`Phase` dataclass per build phase; `PHASES` derived; the four readers
changed. Must stay identical: the build's plan. Docs: `docs/modules.md`,
`docs/rebuild.md`. Size: a day.

## AR16. `AbstractReferenceQueue`: not now **BASE CLASS**

**After.** Not started. Write it with a second queue implementation.

**If Rob decides otherwise.** Files: `storage/idmap/abstract.py`,
`storage/idmap/postgres.py` (`ReferenceMap`), `process/reference_manager.py`,
`process/tasks/reconcile_task.py` (`release_claims`), `cli/write_refs.py`,
`tests/memory_refs.py`, `tests/test_update_patterns.py` (`Queue`). Confirm
first: `grep -n "getattr(.*\(prepare_queue\|marks_claims\|mark_done\|queue_length\|get_multi_pair\|release_claims\)" lux_pipeline -r`.
Steps: tests first (a conformance test over `ReferenceMap` on a fake
connection and the in-memory queue); the abstract with the eleven methods;
the six probes become calls. Must stay identical: the order references are
popped in (`tests/test_reference_queue_claim.py`); reconcile assertion
files on ycba within main's spread. Docs: `docs/modules.md`
`storage/idmap/abstract.py`. Size: about 40 lines and tests; half a day.

## AR17. Build a source's components on first use: not to be done

**After.** Not started. Reconsider only if AR5a's timing line shows more
than a few seconds a worker.

**If Rob decides otherwise.** Files: `config.py` (`Source`),
`runtime.py`, `process/tasks/_task_manager.py`. Confirm first: the measured
seconds. Steps: tests first (a worker that reads one source builds one);
`Source.__getitem__` building on a miss for component names;
`instantiate_all` kept for `lux testinstall`. Must stay identical: records;
but when a failure surfaces changes, which is the reason not to. Size: a
day, plus a databox_dev build.

## AR18. `all_configs` as an attribute only: not now

**After.** Not started. After AR5a has been in a build.

**If Rob decides otherwise.** Files: every reader of `all_configs` (49
lines: `grep -rn "all_configs" lux_pipeline --include=*.py`), `config.py`
(`merge_configs`, `instantiate_map`, `instantiate_config`),
`config_store.py:25-26`, `artifacts/record.py:89`,
`artifacts/download.py:113`. Steps: tests first; components read
`config.configs` (a `Source` attribute; caches are built from a merged
plain dict, so they need the `Config` passed another way: design question,
ask Rob); `build()` stops setting the key. Must stay identical:
`mapcmp2.py` on all sources; `ArtifactRecord.sha256` of every record
(manifest staleness must not flip). Size: two days.

## AR19. The update's export through the build's code: no task here

Lands in DUP-4.4 and STRUCT-C2 (`docs/reviews/outstanding.md`). When that task is written, add the
drift this review confirmed as a test: the event key for a row with no
`yuid` (`process/update/export.py:314` against `process/phases/export.py:185`).

---
## IN1. Remove the dead TSV "index data" files (fix) **BASE CLASS**

**After.** None.

**Files and symbols.** `process/base/loader.py`: `open_temp_files`,
`close_temp_files`, `temp_file_handles`, the block in `post_store_record`,
the two calls. `process/base/mapper.py`: `extract_index_data`.

**Confirm first.**
- `grep -rn "extract_index_data\|temp_file_handles\|open_temp_files" lux_pipeline ../pipeline-configs`:
  one definition, one caller, no override.
- `grep -rn "_labels_\|_equivs_\|_diffs_" lux_pipeline --include=*.py`:
  nothing reads the files.

**Steps.** Remove the tests that assert the feature
(`tests/test_loader_dsl.py:407-427`'s cases;
`tests/test_ml_mapper_perf_fixes.py:151, 153`; `test_qlever_mapper.py:265`)
and add one: a load of a source with a `reconcile_label` index leaves no
`*.tsv` in `temp_dir`. Then remove the code.

**Must stay identical.** The datacache and index rows a load writes.
Local: `tests/test_loader_dsl*.py`, `test_index_rows.py`, the chain test's
load step. databox_dev: `loadcmp2.py` + `cmpload.py` on one source with
indexes (ulan): identical records, `record_time` and index rows.

**Docs.** `docs/modules.md` loader text; `docs/loader-dsl.md` if it names
the files.

**Not verifiable locally.** The ulan comparison.

**Size.** About 45 lines removed. One hour.

## IN2. `strict` on `get_multi`; `strict.py` goes (fix) **BASE CLASS**

**After.** INF-1 and STO-2 merged. Waits on D3.

**Files and symbols.** `storage/idmap/strict.py`.
`storage/idmap/abstract.py`: `AbstractIdmap.get_multi`.
`storage/idmap/snapshot.py`: `SnapshotIdMap.get_multi`, `_lookup`, its live
fallback. Callers: `process/identity_resolver.py` (seven),
`process/update/base.py` (two), `storage/idmap/subsidiary.py` (one).
`tests/test_idmap_strict.py`, `tests/test_update_cascade.py:316`,
`test_update_merge.py:220` (they patch `base.strict_get_multi`).

**Confirm first.**
- Read INF-1's merged diff for `get_multi` and `strict`.
- `grep -rn "strict_get_multi\|supports_strict" lux_pipeline tests`.
- `grep -rn "def get_multi" lux_pipeline tests`: every definition; each
  gains `strict=False` or already takes `**kw`.

**Steps.**
1. Tests first: `SnapshotIdMap.get_multi(keys, strict=True)` raises when
   its live fallback's query fails (a fake live map); a memory map accepts
   `strict=True` and answers as without.
2. The abstract signature; `SnapshotIdMap.get_multi` takes `strict` and
   passes it to the fallback.
3. The ten calls become `idmap.get_multi(keys, strict=True)`; the two
   tests patch the map's method.
4. Delete `strict.py` and the probe cases; rewrite `abstract.py`'s
   docstring line about `strict`.

**Must stay identical.** Identify's incremental path and the update's
lookups on Postgres: the same method, the same argument. Local:
`tests/test_update_patterns.py`, `test_update_identify.py`,
`test_idmap_snapshot.py`, `test_pinned.py`. databox_dev: `day8.sh`
(identify on fixed assertion files, idmap backed up and restored): stats
and conflict events equal, fingerprint equal. **What changes:** a strict
lookup on a snapshot raises where it answered None.

**Docs.** `docs/modules.md` `storage/idmap/abstract.py`,
`storage/idmap/snapshot.py`.

**Not verifiable locally.** `day8.sh`.

**Size.** About 50 lines removed, 20 added. Half a day.

## IN3. `portable.py` calls what `AbstractCache` defines (move)

**After.** INF-1 merged.

**Files and symbols.** `storage/portable.py`: `PortableCache`,
`PortableMap`, `PortableIdMap` (`supports`). `storage/idmap/abstract.py`,
`postgres.py`, `memory.py` (`portable_registry`, if not there).

**Confirm first.** Read INF-1's diff of `storage/portable.py`.
`grep -n "hasattr(\|getattr(\|inspect.signature" lux_pipeline/storage/portable.py`:
what is left of the seven. For the `set` probe: read every concrete cache's
`set` signature and confirm each accepts the keywords passed.

**Steps.** Tests first: `tests/test_backup.py` round trips for the
filesystem cache, filesystem map, memory idmap and LMDB unchanged and
green; one new case that a store missing `checkpoint` (not an
`AbstractCache`) now raises. Then the plain calls;
`AbstractIdmap.portable_registry`.

**Must stay identical.** Every portable backup file, byte for byte, for
the stores in `tests/test_backup.py` and `test_cli_backup.py`.

**Docs.** `docs/modules.md` "`storage/postgres/base.py`,
`storage/portable.py`".

**Not verifiable locally.** A portable backup and restore of one Postgres
cache on databox_dev's throwaway copy (`~/lux/restore-test`).

**Size.** About 25 lines. One hour.

## IN4. The subsidiary's Redis-era probes and fallbacks (move)

**After.** INF-1 merged.

**Files and symbols.** `storage/idmap/subsidiary.py`: `__init__` (the
master probes), the two fallbacks in `get_multi` and `get_cluster`,
`has_update_token_multi`'s probe; the module docstring.
`docs/subsidiary-idmap.md`.

**Confirm first.** Read INF-1's diff of the file.
`grep -n "hasattr(self.master\|getattr(self.master" lux_pipeline/storage/idmap/subsidiary.py`;
`grep -n -i "redis" lux_pipeline/storage/idmap/subsidiary.py docs/subsidiary-idmap.md`.

**Steps.** Tests first: delete the tests of a master without `get_multi`
or `get_cluster` (no `AbstractIdmap` is one); keep the memory-master tests.
Remove the probes and fallbacks; call the master's methods. Rewrite the
docstring and the four doc lines for Postgres and memory masters.

**Must stay identical.** `tests/test_idmap_subsidiary.py` for Postgres and
memory masters.

**Docs.** `docs/subsidiary-idmap.md`.

**Not verifiable locally.** Nothing a build runs (`idmap_sam` is a plain
map).

**Size.** About 30 lines. One hour.

## IN5. The loader's `hasattr` on its datacache (move)

**After.** INF-1 merged; IN1 merged (it removes the fifth guard).

**Files and symbols.** `process/base/loader.py`: the guards on
`checkpoint`, `defer_commits`, `resume_commits`, `flush` in
`post_store_record` and `process`. The loader tests' datacache doubles.

**Confirm first.** Read INF-1's diff of `loader.py`.
`grep -n "hasattr(self.out_cache\|hasattr(self.datacache" lux_pipeline/process/base/loader.py`.
`grep -rn "out_cache = {}\|datacache\": {}\|= dict()" tests/test_loader*.py tests/test_load_task.py`:
the plain-dict doubles.

**Steps.** Tests first: the doubles become a small `AbstractCache`
subclass over a dict (one helper in the test module) or `FsCache` over
`tmp_path`. Then drop the guards.

**Must stay identical.** Loads. Local: `tests/test_loader_dsl*.py`,
`test_loader_file_slicing.py`, the chain test. databox_dev: `loadcmp2.py`
on one source.

**Docs.** None.

**Not verifiable locally.** The load comparison.

**Size.** Four lines and the test doubles. Thirty minutes to an hour.

## IN6. Fifteen dead guards in `cli/` (move)

**After.** INF-1 merged.

**Files and symbols.** `cli/counts.py`, `testinstall.py`, `clear.py`,
`restore.py`, `upload.py`, `artifact.py`, `_handler.py`, `pg_maintain.py`,
`_entry.py` (the reads of `BaseHandler` attributes).

**Confirm first.** Read INF-1's diff of each file. Read
`tests/test_cli_entry.py` in full: does it stub handlers that are not
`BaseHandler` subclasses? `grep -n "getattr(hdlr\|getattr(handler" lux_pipeline/cli/_entry.py`.
For each remaining site in `struct-infra-cli.md`'s CLI-8 table, confirm the
attribute or method is defined on the base class named.

**Steps.** Tests first: any stub handler in `tests/test_cli_entry.py`
becomes a `BaseHandler` subclass. Then each guard becomes a plain read or
call.

**Must stay identical.** `lux help`, every command's `--help`, and
dispatch (`tests/test_cli_entry.py`, `test_cli_small_commands.py`,
`test_cli_introspect.py` against `tests/command_specs.json`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** About 20 lines in 9 files. Two hours.

## IN7. "Empty?" and "subsidiary?" asked of the store (move)

**After.** INF-1 merged.

**Files and symbols.** `cli/restore.py` (the emptiness test before a
restore), `cli/write_refs.py` (`queue_length` probe), `cli/counts.py` (the
subsidiary test), `cli/idmap_report.py`, `records.py`
(`Journey.standing`).

**Confirm first.** Read INF-1's diff: `is_empty` and `master_name` exist on
the bases, and which of these sites it already changed.
`grep -rn "hasattr(.*\"standing\"\|\"env\"\|\"iter_divergence\"\|queue_length" lux_pipeline/cli lux_pipeline/records.py`.

**Steps.** Tests first: `lux restore` refuses a non-empty filesystem
cache, LMDB index and map with the same message as today
(`tests/test_cli_backup.py`); `lux counts` marks a subsidiary map as today.
Then the remaining probes become `store.is_empty()` and `idmap.master_name
is not None`. `cli/counts.py`'s cheap-count rule is not touched.

**Must stay identical.** `lux restore`'s refusals and `--force`; `lux
counts` and `lux idmap-report` output.

**Docs.** `docs/modules.md` "`cli/backup.py`, `restore.py`" if it
describes the test.

**Not verifiable locally.** `lux counts`, `lux idmap-report` on
databox_dev.

**Size.** About 15 lines. One to two hours.

## IN8. Real stores over a fake connection; nine guards go (move)

**After.** IN2 to IN7 and IN42 to IN45 merged (the last of the storage
items).

**Files and symbols.** `storage/idmap/postgres.py`,
`storage/cache/postgres.py` (the guards for attributes `__init__` sets).
The twelve test files that call `object.__new__` or `Class.__new__`.
`tests/test_idmap_get_cluster.py` (the `FakeCursor` pattern).

**Confirm first.** `grep -rln "__new__(" tests` (12);
`grep -n "getattr(self, \"_\|hasattr(self, " lux_pipeline/storage/idmap/postgres.py lux_pipeline/storage/cache/postgres.py`.

**Steps.** A fixture module `tests/pg_fakes.py`: `fake_idmap(**config)`,
`fake_cache(**config)`, `fake_refs()` building real instances through
`__init__` with `psycopg2.connect` and the pool faked. Convert the twelve
files (commit 1; suite green with the guards still in). Remove the guards
(commit 2).

**Must stay identical.** No SQL text. The 19 Postgres-stubbing test
modules.

**Docs.** `tests/README.md` (if AR13 merged): one line on the fixture.

**Not verifiable locally.** Nothing.

**Size.** Half a day.

## IN9. The build's artifact checks on `ArtifactCache` and `Runs` (move)

**After.** ART-1 merged.

**Files and symbols.** `cli/build.py`: `made_by_phases`, `check_artifacts`,
`artifact_versions`, `MAPPING_STORES`, `previous_build`, `mapping_changes`,
`check_mapped_versions`, `full_clear`. `artifacts/cache.py`,
`artifacts/artifact.py`. `artifacts/stores/base.py`: `content_digest`.
`progress.py`: `Runs`.

**Confirm first.** Read ART-1's diff: did it move any of these already?
`grep -rn "build\.\(check_artifacts\|artifact_versions\|previous_build\|mapping_changes\|made_by_phases\|MAPPING_STORES\)" tests lux_pipeline`.

**Steps.** Tests first: the cases in `tests/test_artifact_levels.py` and
`test_cli_build.py` that import these from `cli.build` call the new
methods. Then `ArtifactCache.build_problems(made_here=(),
skip_indexes=False)`, `made_by_phase()`, `versions(content_for=())`,
`mapping_changes(before, now)`; `MAPPING_STORES` in
`artifacts/stores/base.py`; `Runs.previous_build(exclude=None)`. The
handler keeps logging, the `ValueError`, `--force`, `full_clear` and
`check_mapped_versions`' message.

**Must stay identical.** What a build refuses and the text it logs
(`tests/test_cli_build.py:407-540`, `test_artifact_levels.py`).

**Docs.** `docs/modules.md` `cli/build.py`, `artifacts/`, `progress.py`.

**Not verifiable locally.** `lux build --dry-run` on databox_dev.

**Size.** About 150 lines moved. Three to four hours.

## IN10. `artifact_path` and `index_path` on `Artifact` (move)

**After.** ART-1 merged. Not beside AR5a, IN20 (same file).

**Files and symbols.** `config.py`: `artifact_path`, `index_path`.
`artifacts/artifact.py`. Callers: `process/base/reconciler.py` (two),
`process/tasks/reconcile_task.py`, `cli/list.py`, `cli/_targets.py`,
`artifacts/stores/base.py`.

**Confirm first.** `grep -rn "artifact_path(\|index_path(" lux_pipeline tests | wc -l`
(7 package callers, 26 test calls). Read ART-1's diff for either method.

**Steps.** Tests first: the 26 test calls go through
`cfgs.artifacts_cache.artifact(name, check_sources=False).read_path(file)`
/ `.index_path(warn)`, asserting the same paths and the same three
warnings. Then move the bodies verbatim; delete the `Config` methods;
change the callers.

**Must stay identical.** The path returned for an artifact file that is
made, not made (the `<data_dir>` fallback), and without a record (the
legacy file); each warning's text.

**Docs.** `docs/modules.md` `config.py`, `artifacts/`; `docs/artifacts.md`
where it names `Config.artifact_path`.

**Not verifiable locally.** `lux reconcile --recid` of one record on
databox_dev (the reconcilers open their indexes through this).

**Size.** About 60 lines moved. Two hours.

## IN11. One artifact row; no second walk in the web (move)

**After.** ART-1 merged. Closes DUP-3.8's artifact-rows bullet.

**Files and symbols.** `cli/_artifact_listing.py`: `Row`. `cli/list.py`:
`artifact_rows`. `web/api/artifacts.py`: `stores_of`, `readers_of`,
`artifacts_data`, `artifact_data`. New `artifacts/listing.py`.

**Confirm first.** `grep -n "cannot_make" lux_pipeline/web/api/artifacts.py`;
`grep -rn "blocked" lux_pipeline/artifacts/*.py`. Read ART-1's diff of
`status_row`.

**Steps.** Test first (`tests/test_web_artifacts.py`): the artifacts page
calls `cannot_make_steps` no more than `status()` does (count calls); the
endpoints' JSON saved from main and compared. Then `Row` to
`artifacts/listing.py`; `compiled_into` / `readers` from one pass; the web
reads the row's `blocked`.

**Must stay identical.** The JSON of the web's artifact endpoints; `lux
artifact` and `lux list` text.

**Docs.** `docs/modules.md` artifacts and web sections; remove bullet 4 of
DUP-3.8 from `docs/reviews/outstanding.md`.

**Not verifiable locally.** Nothing.

**Size.** About 100 lines. Three hours.

## IN12. `Making` for `lux artifact` (move)

**After.** IN11 merged.

**Files and symbols.** `cli/artifact.py`: the class-attribute sentinels,
`mendable`, the `--type` validation, `Result`, `Summary`.

**Confirm first.** `grep -n "getattr(self, " lux_pipeline/cli/artifact.py`;
list the attributes set to `()` at class level.

**Steps.** Tests first: `tests/test_artifact_view.py` and
`test_artifacts.py`'s `lux artifact` cases unchanged; one unit test of
`Making.mendable()`. Then `Making(cache, force=False, params=None)` with
`results`, `left`, `unmendable`, `mendable()`, `make_all`, `from_files`,
`indexes`, `summary`; the handler builds one per run.

**Must stay identical.** `lux artifact`'s output and exit status.

**Docs.** `docs/modules.md` "`artifacts/`, `cli/artifact.py`".

**Not verifiable locally.** Nothing.

**Size.** About 80 lines. Two to three hours.

## IN13. `made_from` and `md5s` declared on `ArtifactGenerator` (move) **BASE CLASS**

**After.** ART-1 merged.

**Files and symbols.** `artifacts/base.py`: `ArtifactGenerator.__init__`.
The four subclass `__init__`s that set the two attributes. `make` (on
`Artifact` after ART-1).

**Confirm first.** `grep -rn "made_from\b\|md5s\b" lux_pipeline/artifacts | grep -n "getattr\|__init__\|self\.\(made_from\|md5s\) ="`.

**Steps.** Test first: a generator that sets neither still makes, and its
manifest entry is as today. Then the two attributes on the base; the
subclass `__init__`s that only set them go; `make` reads them plainly.

**Must stay identical.** Manifest entries (`from`, `md5`) for every
generator in the artifact tests.

**Docs.** `docs/artifacts.md` where it lists what a generator may set.

**Not verifiable locally.** Nothing.

**Size.** About 20 lines. One hour.

## IN14. `Download.record_problems` (move)

**After.** None. Not beside AR9, IN25 (`config_checks.py`).

**Files and symbols.** `artifacts/download.py`: `download_problems`,
`Download`. `artifacts/pairs.py` (`NtPairs`), the table download generator.
`config_checks.py` (its import and call).

**Confirm first.** `grep -rn "download_problems" lux_pipeline tests`.

**Steps.** Test first: `lux config check` on fixture records with a bad
download key; save main's output. Then the body moves to
`Download.record_problems`; subclasses call `super()`; the import goes.

**Must stay identical.** The problems reported. The heading one appears
under may change: show before and after in the PR.

**Docs.** None.

**Not verifiable locally.** `lux config check` on pipeline-configs.

**Size.** About 15 lines. One hour.

## IN15. `AiResults` uses the configuration's `ArtifactCache` (move)

**After.** ART-1 merged.

**Files and symbols.** `artifacts/ai.py`: `AiResults.previous`,
`blocker_steps`.

**Confirm first.** `grep -n "ArtifactCache(" lux_pipeline/artifacts/ai.py`:
two.

**Steps.** Both become `self.configs.artifacts_cache` (with ART-1,
`.artifact(self.name)`). `tests/test_artifact_ai.py` unchanged.

**Must stay identical.** The AI store and its manifest entry.

**Docs.** None.

**Not verifiable locally.** Nothing (the local Postgres `chai` test
database, never the RDS).

**Size.** Two lines. Fifteen minutes.

## IN16. `package_path` out of `copied.py` (move)

**After.** None.

**Files and symbols.** `artifacts/copied.py`: `package_path`, `PACKAGE`.
`artifacts/pairs.py` (the re-export). `artifacts/getty.py:57` (comment).
`process/utils/objects.py`. `tests/test_pairs.py:467`.

**Confirm first.** `grep -rn "package_path\|PACKAGE\b" lux_pipeline tests`.

**Steps.** Move the function and constant; change every importer; remove
the re-export and the comment.

**Must stay identical.** The paths resolved for `package:` files
(`tests/test_copied.py`, `test_pairs.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes.

## IN17. `SheetReader`; the generator owns the tabs (move)

**After.** None. Waits on IN17's decision.

**Files and symbols.** `process/sheets.py`: `SheetImport`,
`GoogleSheetImport`, `XlsxSheetImport`, `CsvSheetImport`, `SHEET_FILES`,
`EMPTY`, `PLACES_TABLE`, `FIX_FIELDS`. `artifacts/sheets.py`:
`SheetArtifact`, `TAB_FILES`. `artifacts/stores/record_fixes.py`:
`FIX_FIELDS`. New `process/network/google.py`.

**Confirm first.** `grep -n "^class \|    def " lux_pipeline/process/sheets.py`;
`grep -rn "SheetImport\|FIX_FIELDS\|SHEET_FILES\|TAB_FILES" lux_pipeline tests`.

**Steps.** Test first: for `tests/sheet_fixtures.py`'s sheet, the five
files `SheetArtifact.generate` writes are saved from main and compared
byte for byte after. Then: readers stay in `process/sheets.py` (renamed
`SheetReader` and subclasses; `sheet_reader(cfgs, path)`); parsers, `keep`,
`write_pairs`, `fetch`'s body and the constants to `SheetArtifact`;
`self.bad` becomes `self.left_out`; `FIX_FIELDS` once;
`GoogleCredentials(cfgs)` with `service_account_path`, `oauth_paths`,
`write_secret`, `credentials()`, `service_account(key)`.
`tests/test_sheets_portal.py`'s `Memory(SheetImport)` becomes a
`SheetReader` handed to a `SheetArtifact`.

**Must stay identical.** The five files; the `left_out` rows. Which
checker wins (DUP-3.10) is not changed.

**Docs.** `docs/modules.md` "`process/sheets.py`, `artifacts/sheets.py`",
`process/network/`; `docs/artifacts.md` item 4.

**Not verifiable locally.** A real Google sheet: `lux artifact
google_sheets` on databox_dev, files equal to the previous make.

**Size.** About 330 moved. Most of a day.

## IN18. `AiResults`: `LeftOut`, `how()`, the tail functions (move)

**After.** ART-1 and IN15 merged.

**Files and symbols.** `artifacts/ai.py`: `AiResults.generate`,
`full_pull`, `update`, `_leave_out`; `ai_store`, `describe`,
`ai_artifacts`, `values_for`, `at_confidence`, `min_confidence_problems`;
`AiStore`, `AiProcessor`. `artifacts/ai_links.py`, `ai_classes.py`.
`records.py` (`Journey.ai_values`), `cli/show.py`.

**Confirm first.** `grep -rn "ai_store\|values_for\|ai_artifacts\|at_confidence\|min_confidence_problems" lux_pipeline tests`.

**Steps.** Tests first: `AiResults.how(previous_meta)` for each of the six
conditions (table-driven); `LeftOut.meta()` writes the same two keys as
today's `state`. Then the classes and classmethods of `architecture.md` IN18;
the four module functions deleted and their callers changed.

**Must stay identical.** The store file and its meta for
`tests/test_artifact_ai.py`'s fixtures.

**Docs.** `docs/modules.md` "`artifacts/ai.py`..."; `docs/ai-artifacts.md`
if it names `at_confidence`.

**Not verifiable locally.** A pull from the real CHAI database (the local
Postgres `chai` database is the test, never the RDS).

**Size.** About 150 lines. Half a day.

## IN19. `ParentResolver` (move)

**After.** None.

**Files and symbols.** `artifacts/places.py`: `resolver`, `generate`.

**Confirm first.** `grep -n "        def \|return resolve" lux_pipeline/artifacts/places.py`:
five inner functions, one return of three.

**Steps.** Test first: `tests/test_place_parentheticals.py` unchanged and
green; add one that the label indexes are closed after an exception inside
the `with`. Then `ParentResolver(generator)`: `__init__` opens nothing;
`__enter__` / `__exit__`; `find`, `wikidata_tgns`, `resolve` (memoised in
`self.done`), `split` static; `generate` uses `with self.resolver() as
resolve:`.

**Must stay identical.** The `place_parentheticals` table for the fixture.

**Docs.** One phrase in `docs/modules.md`'s rules section.

**Not verifiable locally.** `lux artifact place_parentheticals` on
databox_dev: file md5 equal to the previous make from the same inputs.

**Size.** About 100 lines, one file. Two to three hours.

## IN20. `Uris`, inherited by `Config` (move) **BASE CLASS**

**After.** AR5b merged. Waits on D4. May be two PRs: (a) the class, (b)
the test stubs.

**Files and symbols.** `config.py`: `match_at_start`, `MATCH_PREFIX`,
`CONTROL_CHARS`, the 14 methods from `is_qua` to `_canonicalize`,
`_match_pairs`, `_canon_cache`, `_class_fixers`. New `lux_pipeline/uris.py`.
`process/utils/uricache.py` (stays).

**Confirm first.**
- `grep -n "    def is_qua\|    def _canonicalize" lux_pipeline/config.py`:
  the range.
- `grep -rn "build_match_index\|_match_pairs\|_canon_cache\|_class_fixers" lux_pipeline tests`.
- `grep -rln "def make_qua\|def split_qua\|def split_uri\|def is_qua" tests`:
  29 files.

**Steps.**
1. New `tests/test_uris.py` first: the split / canonicalize / qua cases
   moved from `tests/test_config_store.py`, run against `Uris.of(...)`;
   `make_qua` folds a parent type; `rebuild()` picks up a changed `matches`
   and clears the canonical cache.
2. `uris.py`: `class Uris` with `__init__` (the three pieces of state),
   the methods verbatim, `rebuild()`, `Uris.of(...)`, which sets the
   attributes the methods read (`internal`, `external`, `results`,
   `ok_record_types`, `parent_record_types`, `other_external_matches`,
   `external_uri_rewrites`, `component_path`).
3. `class Config(Uris)`; `Uris.__init__(self)` in `Config.__init__`;
   `global_keys` stays on `Config`.
4. `build_match_index` → `rebuild` at every caller; the hand reset in
   `tests/test_config_store.py:167-169` becomes `c.rebuild()`.
5. (Part b) In each of the 29 files the stub configuration inherits `Uris`
   or holds one, and its hand-written methods go. Five files at a time.
   Where a test's expected keys change, list it in the PR with the old and
   new key; do not change production code.

**Must stay identical.** Every URI split and canonical form.
`git diff --stat main -- lux_pipeline/process/phases` empty. Local:
`tests/test_config_store.py`, `test_untrusted_input.py`, the chain test.
databox_dev: `mapcmp2.py` on all sources (identical files); `lux reconcile
--source ycba --no-finish` within main's spread.

**Docs.** `docs/modules.md` `config.py` (the URI paragraph moves to a new
`uris.py` section); `docs/codebase.md` code layout;
`docs/reviews/outstanding.md`, STRUCT-NOTES, "Looked at and not proposed"
(`Config`: superseded).

**Not verifiable locally.** The two databox_dev comparisons.

**Size.** About 230 lines moved; 29 test files. A day in all.

## IN21. Base-record keys as `Config` attributes (move)

**After.** AR9 merged.

**Files and symbols.** `config.py`: `Config`, `process_base`.
`config_schema.py`: `BASE`. The seven call sites in `architecture.md` IN21.

**Confirm first.** For each of the seven, the catalogue's `default` equals
the call site's. If one differs, stop and report (do not pick one).

**Steps.** Test first: a `Config` whose base record omits each of the seven
keys has the catalogue default as the attribute. Then class attributes
from `config_schema.BASE`; the seven sites read `cfgs.key`. Test stubs that
relied on `getattr`'s default gain the attribute.

**Must stay identical.** The seven values at run time.

**Docs.** `docs/modules.md` `config.py`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines, 10 files. Two hours.

## IN22. `Config.__init__` in three named steps (move)

**After.** AR5a, IN20, IN21, IN23 merged (last of the `config.py` moves).

**Files and symbols.** `config.py`: `Config.__init__`.

**Confirm first.** Read `__init__` whole; mark where the base record is
found, where the sub-config loop starts, where the `caches` default is
settled.

**Steps.** `read_base(configcache)`, `read_stores(configcache)`,
`settle_caches()`; `__init__` keeps the attribute block and the bootstrap
store and calls the three in order. Invert `if configcache: pass else:`.
Bodies verbatim.

**Must stay identical.** Everything `Config` holds after construction.
Local: `tests/test_config*.py`, `test_local_config.py`,
`test_subconfig_stores.py`, `test_env_settings.py`;
`LUX_BASEPATH=../pipeline-configs/system lux config check`.

**Docs.** `docs/modules.md` `config.py` ("how the configuration is read").

**Not verifiable locally.** Nothing beyond the config check.

**Size.** About 70 lines moved. One hour.

## IN23. Schema defaults and tables read, not restated (move)

**After.** CLI-1 and AR5a merged.

**Files and symbols.** `config_schema.py` (new `DEFAULT_MAP_STORE`,
`RECORD_SOURCE_TYPES`). `config.py`: `instantiate_map`,
`instantiate_config`, `CONFIG_CACHE_CLASS`, the path resolution in
`Source.build`. `cli/initialize.py`, `cli/testinstall.py` (`DIR_KEYS`).
`web/api/config.py`: `resolve_path`.

**Confirm first.** Read CLI-1's diff for `DIR_KEYS`.
`grep -rn "storage.idmap.postgres.IdMap\|CONFIG_CACHE_CLASS\|(\"internal\", \"external\")\|DIR_KEYS" lux_pipeline`.

**Steps.** Test first: the default map and config-cache classes built with
no class key are the catalogue's; `Config.resolve_path(cfg, key)` equals
what `build()` writes for a relative and an absolute path. Then the
constants and the extraction; the web calls `Config.resolve_path`.

**Must stay identical.** Every default class and resolved path.
`LUX_BASEPATH=../pipeline-configs/system lux config check`: no change.

**Docs.** `docs/modules.md` config sections.

**Not verifiable locally.** Nothing beyond the config check.

**Size.** About 25 lines, 6 files. Two hours.

## IN24. `TEMPLATES` built from `required` (move)

**After.** AR9 merged.

**Files and symbols.** `config_schema.py`: `TEMPLATES`, `template`,
`keys_for`.

**Confirm first.** For each type, list `TEMPLATES[type]`'s keys and the
type's required keys: every required key is in the template today.

**Steps.** Test first: `template(type)` for every type equals today's
(saved from main). Then build the required part from `keys_for(type)`;
`TEMPLATES` keeps extras only.

**Must stay identical.** `lux config new`'s record and the web's
new-record form (`tests/test_cli_config.py`, `test_web_config.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes.

## IN25. `config_checks`: one `filed(kind)`; generator attributes (move) **BASE CLASS**

**After.** IN13 merged (same base class). Not beside AR9, IN14.

**Files and symbols.** `config_checks.py`: `RecordCheck`, the nine
`getattr(self.cfgs, kind, None) or {}`, the reads of `compiles` and
`extra_keys`, `downloads`. `artifacts/base.py`: `ArtifactGenerator`.

**Confirm first.** `grep -n "getattr(self.cfgs\|getattr(cls, \"compiles\"\|\"extra_keys\"" lux_pipeline/config_checks.py`.

**Steps.** Test first: `lux config check` output on the fixture
installation and with `cfgs=None` (`SourceCheck(None, rec)`) saved from
main. Then `RecordCheck.filed(kind)`; `ArtifactGenerator.compiles = None`,
`extra_keys = None`; plain reads.

**Must stay identical.** Every problem `lux config check` reports
(`tests/test_cli_config.py`, `test_artifacts.py`, `test_pairs.py`,
`test_rules.py`, `test_index_artifacts.py`).

**Docs.** `docs/artifacts.md` where it lists a generator's class
attributes.

**Not verifiable locally.** `lux config check` on pipeline-configs.

**Size.** About 20 lines. One hour.

## IN26. `ConfigCache.get` reads each file once (fix)

**After.** None. Waits on its check.

**Files and symbols.** `config_store.py`: `ConfigCache.get`.
`storage/cache/filesystem.py`: `FsCache.get`, `_read_file`, `read`.

**Confirm first.** `grep -rn "filesystem.DataCache\|FsCache" ../pipeline-configs`:
list any directory a configured filesystem data cache reads and check it
for non-JSON files. If one exists, stop and report.

**Steps.** Tests first: `FsCache.get` on a non-JSON file raises
`RecordError` with the path; `ConfigCache.get` on a bad record gives the
message it gives today, with one read (count `open` calls). Then the
change; the override goes.

**Must stay identical.** `lux config check`'s message for a malformed
record file. **What changes:** a filesystem data cache raises on a
non-JSON file where it answered None.

**Docs.** `docs/modules.md` `config_store.py` section.

**Not verifiable locally.** Nothing.

**Size.** One hour.

## IN27. `runtime.use_env` through `EnvFile.use` (move)

**After.** None.

**Files and symbols.** `runtime.py`: `use_env`, `machine_variables`.
`environment.py`: `EnvFile.use`.

**Confirm first.** Read the two side by side; write down, in the PR, each
step of both in order (pop, read, check owner and mode, set).

**Steps.** Tests first: `tests/test_runtime.py` and `test_env_settings.py`
unchanged; one new case per difference found between the two
implementations. Then `EnvFile.use(everything=False)`; `use_env` calls it;
`machine_variables` deleted.

**Must stay identical.** The order pop-then-set; the ownership and mode
refusals; `.env` precedence.

**Docs.** `docs/modules.md` `runtime.py`, `environment.py`.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes to an hour.

## IN28. `InstallationChecks` (move)

**After.** CLI-1 merged.

**Files and symbols.** `cli/testinstall.py`: `CommandHandler`
(`run_checks`, the `check_*` methods, `check_pg_tune`).
`web/api/maintenance.py`: `tune_data`. `storage/postgres/server.py`
(`PostgresServer`, from CLI-1).

**Confirm first.** Read CLI-1's diff of `cli/testinstall.py`.
`grep -n "    def check_\|def run_checks" lux_pipeline/cli/testinstall.py`.

**Steps.** Tests first: `tests/test_testinstall_checks.py` builds
`InstallationChecks(...)` with keywords; `lux testinstall` output saved
from main and compared. Then `InstallationChecks(cfgs=None, workers=0,
spawn=True, pg_tune=True, on_result=None)` with `run(out=None,
stop_on_fail=True)` holding the `check_*` methods; the handler's `process`
builds one from `args`; `check_pg_tune` and `tune_data` share one function.

**Must stay identical.** `lux testinstall` output and exit status.

**Docs.** `docs/modules.md` "`cli/counts.py`, `testinstall.py`, `list.py`".

**Not verifiable locally.** `lux testinstall` on databox_dev.

**Size.** About 80 lines. Three to four hours.

## IN29. No fake `Namespace` in the web (move)

**After.** IN28 merged; DUP-3.6 for the counts and maintenance half.

**Files and symbols.** `web/api/health.py` (`run_health`),
`web/api/counts.py`, `web/api/maintenance.py`. `cli/counts.py`,
`cli/pg_maintain.py` (the resolvers).

**Confirm first.** `grep -n "Namespace" lux_pipeline/web/api/*.py`: three.
Whether DUP-3.6 (`TargetsHandler`) has merged.

**Steps.** Tests first: the health stream's rows equal today's; the counts
and maintenance endpoints' JSON saved and compared;
`grep -rn "argparse" lux_pipeline/web/api` is empty afterwards (a test).
`run_health` builds `InstallationChecks` with keywords. Counts and
maintenance call `TargetsHandler.resolve_targets(values)` if DUP-3.6 merged;
otherwise the interim functions `counts.sources_for`, `counts.index_targets`,
`pg_maintain.cache_tables`, which the handlers also call.

**Must stay identical.** The three areas' responses;
`tests/test_web_security.py`'s 400-before-stream rule.

**Docs.** `docs/web.md`; remove bullet 2 of DUP-3.8 (the fake `Namespace`)
from `docs/reviews/outstanding.md`, or the half of it this closes.

**Not verifiable locally.** Nothing.

**Size.** About 60 lines. Three hours.

## IN30. `Uploads` (move)

**After.** None.

**Files and symbols.** `cli/upload.py`: `reads_build`, `upload_names`,
`check_upload`, `build_check`. `process/base/uploader.py`:
`uploader_class`, `make_uploader`, `idmap_backups`, `backup_reminder`.
`cli/_steps.py`, `cli/update.py`: `uploads_after`. Callers:
`cli/restore.py`, `cli/pg_maintain.py`, `process/tasks/upload_task.py`
(not read by the reviewers: read it).

**Confirm first.** `grep -rn "make_uploader\|idmap_backups\|backup_reminder\|uploader_class\|build_check\|check_upload\|uploads_after" lux_pipeline tests`.

**Steps.** Tests first: `tests/test_uploads.py` and `test_idmap_backup.py`
call `Uploads(cfgs)`; `after(step)` equals all three present readers for
the fixture's records. Then the class with the methods of `architecture.md`
IN30; the eight functions deleted; `UploadCheck` replaces the 4-tuple;
`list_lines`, `check_lines`, `summary_line` stay in the handler.

**Must stay identical.** The build's refusal without an idmap backup and
its `--force` (`tests/test_idmap_backup.py`); `lux upload --list` and
`--check` text.

**Docs.** `docs/modules.md` uploader section.

**Not verifiable locally.** `lux upload --build-check` on databox_dev.

**Size.** About 120 lines, 6 modules. Three hours.

## IN31. `ReferenceGraph.update_problems` (move)

**After.** None.

**Files and symbols.** `cli/update.py`: `QLEVER_MISSING`, `check_ready`.
`storage/qlever/refgraph.py`: `ReferenceGraph.check`, `available`.

**Confirm first.** `grep -rn "QLEVER_MISSING\|is not on PATH" lux_pipeline tests`.

**Steps.** Test first (`tests/test_refgraph.py`): with `qlever` absent
from PATH and a server that answers, `update_problems()` is empty; absent
and not answering, it names both. Then the method; `check_ready` calls it;
the constant goes.

**Must stay identical.** When `lux update` refuses, and the text
(`tests/test_cli_update.py`).

**Docs.** `docs/modules.md` refgraph section.

**Not verifiable locally.** `lux update --dry-run` on databox_dev.

**Size.** About 20 lines. One hour.

## IN32. `pg_maintain`: expiry scope, token date, formatters (move)

**After.** INF-1 and IN41 merged.

**Files and symbols.** `cli/pg_maintain.py`: `expiry_scope`, `token_date`,
`_elapsed`, the `keep_missing` read. `storage/idmap/postgres.py`: `IdMap`.
`storage/idmap/abstract.py`. `process/utils/timing_report.py`:
`fmt_duration`.

**Confirm first.** Read INF-1's diff of `cli/pg_maintain.py` (it may have
moved `token_date`). Compare `_elapsed` and `fmt_duration` on 0, 59, 60,
3599, 3600, 90000 seconds: equal or not.

**Steps.** Tests first: `PostgresIdMap.expiry_scope(namespaces)` returns
the dict the CLI function returns for the same record and arguments;
`AbstractIdmap.token_date` on the four cases
`tests/test_cli_pg_maintain.py` pins. Then the moves. `_elapsed` is
replaced only if the comparison showed equal output; otherwise it stays,
and the PR says so.

**Must stay identical.** The scope passed to expiry; `lux pg-maintain`'s
text.

**Docs.** `docs/modules.md` `cli/pg_maintain.py`.

**Not verifiable locally.** `lux pg-maintain --expire-yuids --dry-run` on
databox_dev: breakdown equal to main's.

**Size.** About 60 lines. Two hours.

## IN33. The web server does not import Rich: lands in DUP-3.7

No separate task. When DUP-3.7's Rich-tables item is written, add:
`cli/list.py`'s four `*_rows` functions are data and leave the module;
`web/api/config.py` imports `source_rows` from its new home; a test that
importing `lux_pipeline.web.app` does not import `rich`
(`sys.modules` after a fresh subprocess import).

**If done alone.** Files: `cli/list.py`, `web/api/config.py`,
`config_store.py` (`ConfigRecords.source_rows`). Confirm first:
`grep -rn "from lux_pipeline.cli.list" lux_pipeline/web`. Must stay
identical: `lux list` text and the web config index. Size: two hours.

## IN34. The web's counts do not import `cli/counts.py`: lands in DUP-3.6 / DUP-3.8

No separate task. When DUP-3.6's `Target` is written, add: the eight
functions `web/api/counts.py:48-61` imports from `cli/counts.py` (one
private, `_fmt`) are the list of what `Target` must offer; both modules
then read `Target`.

**If done alone.** Not recommended: it would move the functions twice.

## IN35. `records.py`: `Ref` methods, `sample`, `identity_graph` (move) **BASE CLASS**

**After.** INF-1 and AR5a merged.

**Files and symbols.** `records.py`: `Ref`, `group_of`, `resolve`,
`record_types`, `record_keys`, `sample`, `validate`, `identity_graph`.
`cli/viz.py`: `graph_data`, `enable_debug`. `process/reconciler.py`:
`Reconciler` (`debug`, `debug_graph`). `storage/cache/abstract.py`,
`storage/cache/postgres.py`.

**Confirm first.** `grep -n "from lux_pipeline.cli" lux_pipeline/records.py`;
`grep -rn "records\.\(resolve\|record_keys\|record_types\|sample\|group_of\)" lux_pipeline tests`.
Read INF-1's diff of `records.py`.

**Steps.** Tests first: `AbstractCache.sample` on a filesystem cache
returns what `records.sample` returns today; the Postgres override ends
its iteration (fake connection: `rollback` called once); `lux viz`'s graph
data for the fixture saved and compared. Then `Ref.resolve` (classmethod),
`Ref.record_keys`, `Ref.types`; `AbstractCache.sample(n, typ=None,
since=None)`; the replay into `records.identity_graph`;
`Reconciler.enable_debug(store=False)`; `group_of` replaced by
`Config.source_group` if DUP-3.4 left it.

**Must stay identical.** `lux show`, `lux viz` and the web record page's
output. `Reconciler.reconcile` is not edited (only a method added).

**Docs.** `docs/modules.md` "`records.py`, `cli/show.py`", `cli/viz.py`,
`storage/cache/abstract.py`.

**Not verifiable locally.** `lux show <uri>` and a sample on databox_dev's
Postgres caches.

**Size.** About 150 lines moved. Half a day.

## IN36. The record lookup written once (move, one fix)

**After.** IN35 merged. Closes DUP-3.8's "replay and journey text" bullet.

**Files and symbols.** `records.py`: `Journey`. `cli/show.py`: `prepare`,
`subsidiary_text`, `change_text`, `summary_lines`, `SAMPLE_CACHES`, the
stage-row switch, the validation loop. `web/api/records.py`: `_build_for`,
`stage_row`, the text at `:97-103`.

**Confirm first.** `grep -n "from lux_pipeline.cli\|show\." lux_pipeline/web/api/records.py`.
Diff the rule text built in `cli/show.py:83-110` against
`web/api/records.py:97-103`: write both in the PR.

**Steps.** Tests first: `lux show` text for the fixture's seeded records
captured from main and compared; the web record page's JSON captured, with
the one expected difference (the rule text). Then `Journey.needed_sources()`,
`rows_of(stage)`, `validate(stage)`, `subsidiary_text`, `change_text`, the
per-store text lines; `SAMPLE_CACHES` beside `sample`. `web/api/records.py`
imports nothing from `cli.show`; `stage_row` asks the journey for one
stage.

**Must stay identical.** `lux show`'s text. **What changes:** the web's
rule text becomes `lux show`'s.

**Docs.** `docs/modules.md` "`records.py`, `cli/show.py`", web section.

**Not verifiable locally.** Nothing.

**Size.** About 120 lines. Three to four hours.

## IN37. The web's config area: one `ConfigRecords` a request (move, two fixes)

**After.** IN23 merged.

**Files and symbols.** `web/api/config.py`, `web/routers/config.py`.
`config_store.py`: `ConfigRecords.rows`, new `parse_json`.
`cli/config.py`: `CommandHandler.parse`, `show_derived`, `do_check`.

**Confirm first.** `grep -c "ConfigRecords(" lux_pipeline/web/api/config.py lux_pipeline/web/routers/config.py`
(14 in all).

**Steps.** Tests first: a request to the config index builds one
`ConfigRecords` (count constructions); the record page for a derived index
key returns 200 with the derived record; a record with a local-override
problem shows it. Then `rows()` carries `data`; `parse_json(text) ->
(data, error)` used by both; one `ConfigRecords` per request;
`resolve_path` calls `Config.resolve_path`.

**Must stay identical.** Every other config page;
`tests/test_web_security.py` (writes through `actions.record`).

**Docs.** `docs/web.md` config area.

**Not verifiable locally.** Nothing.

**Size.** About 50 lines. Two to three hours.

## IN38. `Runner`: one child environment, one refusal: lands in STRUCT-A2b

No separate task: a duplicate of SEC4 and SEC26 (see `README.md`, the
duplicates register). In SEC4's `Runner.check_tail` PR and SEC26's PR, or,
if neither is approved, in STRUCT-A2b's `DetachedRun` PR:
`Runner.dry_run` calls `self.env(None)` in place of rebuilding the
environment; one `refuse_forbidden(tail)` serves both sites. Test: the
child environment of a dry run equals that of a run, and holds no
`LUX_WEB_TOKEN`.

## IN39. Server state on `AppState` (move)

**After.** None. Optional.

**Files and symbols.** `web/app.py`: `create_app`, `FLASH_LIMIT`.
`web/state.py`: `AppState`. `tests/test_web_app.py`.

**Confirm first.** `grep -n "app.state\.\(csrf\|version\|flashes\|nav\|templates\|runner\)" lux_pipeline/web -r`;
which tests patch which.

**Steps.** Tests first: `AppState.flash()` / `take_flash()` hold at most
`FLASH_LIMIT`. Then `csrf`, `version`, `flashes`, `nav` on `AppState`;
`templates` and `runner` stay on `app.state`.

**Must stay identical.** CSRF checks (`tests/test_web_security.py`); every
page.

**Docs.** `docs/web.md`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines. One hour.

## IN40. `lux build --dry-run` from the web is not an action (docs)

**After.** None.

**Files and symbols.** `docs/web.md` (the Actions paragraph).
`web/api/commands.py`, `web/routers/commands.py` (read only).

**Confirm first.** The two dry-run routes do not call `actions.record`;
every other start or write route does (the table in
`struct-infra-web.md`).

**Steps.** One sentence in `docs/web.md`: a dry run changes nothing and is
not recorded. A test in `tests/test_web_security.py` that pins it (the
dry-run route writes no action) so the exception is deliberate.

**Must stay identical.** Everything.

**Size.** Twenty minutes. If Rob prefers recording: one `actions.record`
call in each route and a test.

## IN41. `YuidExpiry` (move)

**After.** STO-2 and INF-1 merged.

**Files and symbols.** `storage/idmap/postgres.py`: `_changes_members`,
`expiry_token`, `missing_member_summary`, `missing_summary`,
`expiry_report`, `expiry_prefixes`, `_like_any`, `_expiry_filters`,
`expire_yuids`, `_delete_empty`. `cli/pg_maintain.py` (the callers).

**Confirm first.** `grep -rn "expire_yuids\|expiry_report\|_expiry_filters" lux_pipeline tests`:
only `pg_maintain` and tests call them. Before changing anything, save the
SQL and parameters each method executes against a fake cursor (a script in
the scratchpad), with and without `only` / `keep`.

**Steps.** Tests first: the saved SQL and parameters are equal after the
change for `report()`, `count()` and `run()`; `run()` discards the snapshot
(`_members_changing` called), `count()` does not. Then `YuidExpiry` and
`IdMap.expiry(cutoff, only=(), keep=())`; the decorator's special case
removed; `cli/pg_maintain.py` calls the class.

**Must stay identical.** Every statement `--expire-yuids` and its dry run
execute, byte for byte, and their order. The assertions of
`tests/test_idmap_expire_scope.py`, `test_idmap_presence.py`,
`test_idmap_member_presence.py`, `test_cli_pg_maintain.py` unchanged.

**Docs.** `docs/modules.md` `cli/pg_maintain.py`.

**Not verifiable locally.** `lux pg-maintain --expire-yuids --dry-run` on
databox_dev: the breakdown equal to main's. Never the real expiry as a
test.

**Size.** About 330 lines moved. Half a day.

## IN42. The subsidiary idmap's copies (move)

**After.** STO-2, IN2, IN41 merged.

**Files and symbols.** `storage/idmap/postgres.py`: `_prepare`,
`PREPARED`, `_statement_names`, `mint`, `_absorb_many`, `get_multi`,
`clear`, `optimize`. `storage/idmap/subsidiary.py`: the seven copied
bodies (table with both line ranges in `struct-infra-storage.md`, STO-3).

**Confirm first.** `grep -n "ON CONFLICT (yuid) DO NOTHING" lux_pipeline/storage/idmap/*.py`:
four and two. Read both ranges of each copy. Save the parent map's SQL
against a fake cursor for `mint`, `set`, `assign_bulk`, `get_multi`
before changing anything.

**Steps.** One helper per commit, the suite green after each: (a)
`_prepare` formats `self.PREPARED`; the subsidiary extends the table. (b)
`_register(ivalues, token=None)`. (c) `_any(sql, keys, chunk)`. (e)
`clear` / `optimize` through DUP-3.12's `_tables()` if it exists, else
leave. (f) the subsidiary's `_before_write`. After each, the saved SQL is
equal.

**Must stay identical.** The plain map's SQL text and parameters.
`tests/test_idmap_subsidiary.py`, `test_idmap_noop_writes.py`,
`test_idmap_vacuum.py`. databox_dev: `day8.sh`.

**Docs.** `docs/subsidiary-idmap.md` if it names a removed method.

**Not verifiable locally.** `day8.sh`.

**Size.** About 80 lines removed. Three to four hours.

## IN43. `_remember` and `_forget` for the idmap's memory cache (move)

**After.** IN42 merged.

**Files and symbols.** `storage/idmap/postgres.py`: the twelve
`if self.memory_cache_enabled:` blocks on writes.

**Confirm first.** `grep -n "memory_cache_enabled" lux_pipeline/storage/idmap/postgres.py`:
classify each as a write-side update or a read-side hit.

**Steps.** Test first: after `set`, `delete`, `mint`, `assign_bulk` with
the memory cache enabled, a `get` answers the new value without a query
(fake cursor counts queries); with it disabled, nothing is remembered.
Then `_remember(ikey, value)` and `_forget(*ikeys)`; the write sites call
them. Read-side hits are not touched.

**Must stay identical.** Lookups; the number of queries per operation.

**Docs.** None.

**Not verifiable locally.** `day8.sh` on databox_dev.

**Size.** About 30 lines. One hour.

## IN44. The catalogue on `PostgresStorage` (move) **BASE CLASS**

**After.** DUP-3.12's iterator item and IN42 merged.

**Files and symbols.** `storage/postgres/base.py`: `PostgresStorage`,
`_table_columns`. `storage/cache/postgres.py`, `storage/idmap/postgres.py`,
`storage/postgres/pg_tune.py` (the readers).

**Confirm first.** `grep -n "pg_attribute\|information_schema\|pg_index\b" lux_pipeline/storage/postgres/*.py lux_pipeline/storage/cache/postgres.py lux_pipeline/storage/idmap/postgres.py`;
`grep -n "time.time()}\".replace\|id(self) & 0xffff" lux_pipeline/storage -r`.

**Steps.** Test first over a fake cursor: `table_columns` and
`table_indexes` return what each present reader returns for canned rows.
Then the methods; each reader calls them; `_streaming(prefix, itersize)`
names the cursor; `PooledCache._conn()`. In `len_estimate`: the table name
as a query parameter and a narrowed `except`, the formula unchanged
(IN58's safe half): check on a real table that the number is the same.

**Must stay identical.** Hot-path SQL. `tests/test_idmap_indexes.py`,
`test_cli_pg_maintain.py`, `test_pg_tune.py`.

**Docs.** `docs/modules.md` `storage/postgres/base.py`.

**Not verifiable locally.** `lux pg-maintain --bloat`, `lux pg-tune`, `lux
counts` on databox_dev, equal to main's.

**Size.** About 60 lines removed. Three hours.

## IN45. `PooledCache._cursor()` and `_stream()` (move)

**After.** IN44 merged.

**Files and symbols.** `storage/cache/postgres.py`: `_cursor` and its
callers.

**Confirm first.** `grep -n "_cursor(" lux_pipeline/storage/cache/postgres.py`:
list each call's arguments; none uses the default mode.

**Steps.** Test first: over a fake pool, `_cursor()` takes the write
connection and `_stream(size)` a named cursor on the iterating connection;
a closed connection is taken again from the pool in both. Then split the
method; each call site becomes one of the two.

**Must stay identical.** Which connection every statement runs on
(`tests/test_cache_conn_reopen.py`, `test_write_autocommit.py`,
`test_deferred_commits.py`).

**Docs.** None.

**Not verifiable locally.** One source's reconcile on databox_dev (`lux
reconcile --source ycba --no-finish`), within main's spread.

**Size.** About 30 call sites. One hour.

## IN46. `PooledCache.set`'s non-overwrite branch: not yet

**After.** Not started: decide `lux load --no-overwrite` first (memory:
deferred by Rob).

**If Rob decides to retire it.** Files: `storage/cache/postgres.py` (`set`),
`config_schema.py` (`overwrite`). Confirm first:
`grep -rn '"overwrite"' ../pipeline-configs lux_pipeline tests`: no record
sets it false. Steps: tests that set `"overwrite": false` go; the branch
and the key's catalogue row go. Must stay identical: every write of a
cache with the default. Size: one hour. pipeline-configs: none unless a
record names the key.

## IN47. `storage/lmdb`: the header, `merge_index`, `build_store`: lands in STRUCT-G1

No separate task. In STRUCT-G1's PR (`KeyFormat`, same files):
`storage/lmdb/base.py`'s header becomes a docstring of what the module
holds; `merge_index` becomes `IndexRuns.merge_into`, `build_store`
`StoreRuns.build` (four call sites). The write half of `Lmdb` stays. Must
stay identical: the index and store files (`tests/test_index_artifacts.py`,
`test_distribution.py`).

## IN48. `IdMap.index_names` for `pg_tune` (move)

**After.** IN44 merged (or inside it).

**Files and symbols.** `storage/postgres/pg_tune.py`:
`Tuning.assumed_idmap_indexes`. `storage/idmap/postgres.py`: `IdMap.INDEXES`.

**Confirm first.** Read the regex and `INDEXES`; list the names it yields.

**Steps.** Test first: `IdMap.index_names(table)` returns exactly those
names. Then `pg_tune` calls it; the regex goes.

**Must stay identical.** `lux pg-tune --no-db` output
(`tests/test_pg_tune.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Fifteen lines. Thirty minutes.

## IN49. `load_export` removed (fix) **BASE CLASS**

**After.** IN1 merged. Waits on its decision.

**Files and symbols.** `process/base/loader.py`: `load_export`,
`override_file`, `prepare` (the mode). `process/tasks/load_task.py` (the
worker-0 branch).

**Confirm first.** `grep -rn "load_export\|harvested" lux_pipeline tests docs ../pipeline-configs/subs`:
no configured source has a `harvested` path.

**Steps.** Tests first: `lux load --type export` on a source with no
`export` entry logs "No configured file" and loads nothing; an unplaceable
`--file` asks for `--file-type`. Remove the method and its three mode
sites; `tests/test_load_task.py:159-166` goes;
`tests/test_loader_dsl.py:580-589` becomes "raises, give `--file-type`".

**Must stay identical.** `lux load --type export` for a source with an
entry (aat, gbif, tgn, ulan). databox_dev: `loadcmp2.py` on aat's export
entry.

**Docs.** `docs/loader-dsl.md:94, 480-481`; the loader docstring.

**Not verifiable locally.** The aat comparison.

**Size.** About 45 lines. One to two hours.

## IN50. `Loader.child_name` (move)

**After.** IN49 merged. Not beside STRUCT-D1.

**Files and symbols.** `process/base/loader.py`: the four copies of the
Pointer / path / file-object switch.

**Confirm first.** Read the four; note any difference between them (a
difference is a finding: report it, keep it).

**Steps.** Test first: `child_name` for a `Pointer`, a path, a file object
with and without a name. Then the method and four calls.

**Must stay identical.** Identifiers derived from member names. Local:
`tests/test_loader_dsl.py`'s zip and tar cases. databox_dev: `loadcmp2.py`
on one zipped source (geonames).

**Docs.** None.

**Not verifiable locally.** The geonames comparison.

**Size.** About 20 lines. One hour.

## IN51. `_ensure_dsl` and its guards (move)

**After.** The ashmol / mds decision (`docs/reviews/outstanding.md`, CP-11).

**Files and symbols.** `process/base/loader.py`: `_ensure_dsl`, the
`hasattr(self, ...)` guards, `getattr(self, "config", None)`,
`getattr(self, "_identifier_rule", None)`. `sources/ashmol/loader.py`,
`sources/mds/loader.py`.

**Confirm first.** `grep -rn "_ensure_dsl" lux_pipeline`; that no
configured loader skips `Loader.__init__`
(`grep -rn "def __init__" lux_pipeline/sources/*/loader.py` and read
each).

**Steps.** With ashmol and mds deleted (or made to call
`Loader.__init__`): remove `_ensure_dsl` and the guards; the tests of the
guards go.

**Must stay identical.** Every configured loader's set-up
(`tests/test_loader_dsl*.py`; the per-source loader tests).

**Docs.** Remove CP-11 from `docs/reviews/outstanding.md`.

**Not verifiable locally.** Nothing.

**Size.** About 25 lines. One hour.

## IN52. One hook signature for `post_process_*` (move) **BASE CLASS**

**After.** IN50 merged.

**Files and symbols.** `process/base/loader.py`: the two
`inspect.signature` wrappers. The overrides in the wikipedia, lc,
wikimedia and orcid loaders.

**Confirm first.** `grep -rn "def post_process_json\|def post_process_other" lux_pipeline`
and each signature; `grep -n "inspect.signature" lux_pipeline/process/base/loader.py`
(two). `grep -rn "post_process_" ../pipeline-configs`: no class outside
the package.

**Steps.** Test first: `tests/test_loader_dsl_hooks.py` with both hooks in
the one form. Then the four overrides take `(data, identifier=None)`; the
wrappers go; the base definitions' signatures say so.

**Must stay identical.** The four sources' loaded records. databox_dev:
`loadcmp2.py` on wikipedia, lcnaf, wikimedia, orcid.

**Docs.** `docs/loader-dsl.md:496-497`.

**Not verifiable locally.** The four comparisons.

**Size.** About 40 lines removed. One hour.

## IN53. One registry of containers and formats (move) **BASE CLASS**

**After.** IN52 merged.

**Files and symbols.** `process/base/loader.py`: `step_functions`,
`extra_containers`, `process_step`, the 13 iterators taking `remaining`.
The five source loaders that register a container. `progress.py`:
`Sliced`'s docstring.

**Confirm first.** `grep -rn "extra_containers\|step_functions" lux_pipeline tests`;
`grep -n "remaining" lux_pipeline/process/base/loader.py`: how each
iterator uses it (as a flag only?). If any uses its value, stop and report.

**Steps.** Test first: a subclass that registers one container once is
found for both dispatch and "is a container" tests; progress totals for
`tests/test_loader_dsl.py`'s nested cases equal. Then two dicts;
`count=len(steps) == 2`; the five loaders' one line each; the `Sliced`
sentence.

**Must stay identical.** Records loaded and progress totals. databox_dev:
`loadcmp2.py` on one source per registering loader.

**Docs.** `docs/loader-dsl.md` (registering a container).

**Not verifiable locally.** The load comparisons.

**Size.** About 30 lines, 6 files. Two hours.

## IN54. Dead `in_url`, `in_path` (move)

**After.** With IN51.

**Files and symbols.** `process/base/loader.py`: the two assignments.

**Confirm first.** `grep -rn "in_url\|in_path" lux_pipeline tests ../pipeline-configs`:
readers only in ashmol / mds, if any.

**Steps.** Remove the two lines in IN51's PR.

**Must stay identical.** Everything.

**Size.** Two lines.

## IN55. `sniff.py` after D2 (move)

**After.** None.

**Files and symbols.** `process/utils/sniff.py`: `sniff_container`,
`DirectorySniffer`, `MembersSniffer`, `Sniffed.evidence`.
`cli/guess_dump_type.py`.

**Confirm first.** `grep -rn "sniff_container\|\.evidence" lux_pipeline tests`.

**Steps.** Tests first: the tests that call `sniff_container` on a file
assert `sniff_spec(...).spec` instead; `lux guess-dump-type` output for
the sniffer tests' files saved and compared. Then
`DirectorySniffer.kind(path)`; the file half deleted; one
`MembersSniffer.run` with the except block; `evidence` as four optional
fields.

**Must stay identical.** `sniff_spec` and `discover_input_files` results
for every case in the sniffer tests; `lux guess-dump-type` text.

**Docs.** `docs/modules.md` if it names `sniff_container`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines, 3 files. Two hours.

## IN56. The main configuration directory as a store record: not to be done

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `config.py` (`__init__`'s bootstrap,
`instantiate_config`), `config_store.py` (`ConfigRecords.stores`, `cache`,
`store_label`). Confirm first: every reader of
`record_origins[...]["store"]` (`grep -rn '"store"' lux_pipeline/config_store.py lux_pipeline/cli/config.py lux_pipeline/web`).
Steps: tests first for `lux config list`'s new column value; the main
directory filed as a store record; the three `None` cases removed. What
changes: the store shown for every main-directory record. Size: half a
day.

## IN57. `IdMap.set` returns `(old, moved)`: not to be done **BASE CLASS**

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `storage/idmap/postgres.py` (`set`,
`_set_once`), `subsidiary.py` (`set`), `abstract.py` (the contract),
`memory.py`, `filesystem.py`. Confirm first:
`grep -rn "= .*idmap\.set(\|idmap\[.*\] = " lux_pipeline`: no caller reads
the return. Steps: tests first; the return value on every map; the
subsidiary's SELECT removed. Must stay identical: the plain map's SQL
(`day8.sh`). Size: two hours.

## IN58. One row estimate for caches and maps: not to be done

**After.** Not started ("don't"). Its safe half (the table name as a
parameter, a narrowed `except`, the formula kept) is a step of IN44.

**If Rob decides otherwise.** Files: `storage/postgres/base.py`
(`row_estimate(tables)`), `storage/cache/postgres.py` (`len_estimate`),
`storage/idmap/postgres.py` (`__len__`). What changes: the numbers `lux
counts` and progress totals show for caches; compare both formulas on
databox_dev's caches first and put the table in the PR. Size: one hour.

## IN59. One byte formatter for the CLI and the web: not to be done

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `process/utils/io.py` (`size_text`),
`cli/pg_maintain.py` (`_fmt`), `web/api/maintenance.py`. Steps: tests
pinning the chosen units; both read one function. What changes: the units
in one of the two outputs (say which in the PR). Size: one hour.

## IN60. `lux update --step` as a command of its own: not to be done

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `cli/update.py` (`process`,
`process_step`, `steps`), a new `cli/update_step.py`, `docs/cli.md`,
`docs/update.md`, `tests/test_cli_update.py`, `tests/command_specs.json`.
What changes: the argv `lux update` builds for its own steps and the
command each step's run record names. Size: half a day, plus the update
test on databox_dev.

---

## Comparisons on databox_dev, by task

| Task | Comparison |
|---|---|
| AR5a | `lux testinstall`, `lux counts`; the `instantiate_all` seconds from a worker log |
| AR5b, IN20, IN45 | `lux reconcile --source ycba --no-finish`: assertion files within main's run-to-run spread (about 30 lines in 166k) |
| IN20 | `mapcmp2.py`, all sources |
| IN1, IN5, IN49, IN50, IN52, IN53 | `loadcmp2.py` + `cmpload.py` on the sources each names |
| IN2, IN42, IN43 | `day8.sh` (identify on fixed assertion files; idmap fingerprint) |
| AR7 | `lux update` end to end (the #633 test) |
| IN32, IN41 | `lux pg-maintain --expire-yuids --dry-run`: breakdown equal |
| IN44 | `lux pg-maintain --bloat`, `lux pg-tune`, `lux counts` equal |
| AR6c | `lux build --check` |
| IN9 | `lux build --dry-run` |
| IN3 | portable backup and restore of one cache on the throwaway copy |
| IN17, IN19 | `lux artifact google_sheets` / `place_parentheticals`: files equal to the previous make |

No task here needs the merge comparison (`structure.md` P0): none
changes merge or the final mapper. AR12 records the `Cleaner`'s present
output locally.
