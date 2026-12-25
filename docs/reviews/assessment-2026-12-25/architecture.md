# Architecture and infrastructure structure (2026-12-25): review fragment

Proposals only, except the four marked approved. Nothing else starts until
Rob has approved it. The tasks for implementing agents are in
`architecture-tasks.md`, with the same ids. The index of the whole
assessment, with the register of items that appear in two fragments, is
`README.md` in this directory.

Two prefixes. `AR` items come from the architecture review (`arch.md` and its
three sub-reports); `IN` items from the infrastructure structure review
(`struct-infra.md` and its five sub-reports). `struct-process.md` S12 is
merged into AR7. Every finding of `struct-infra.md` that is not approved
already has an item of its own here, the Low ones included: the table at
the end of the summary maps each finding id to its item.

Paths are relative to `lux_pipeline/` unless they start with `tests/` or
`docs/`. Line numbers are from `origin/main` at f3e9c633; #699
(`AssertionLog`) and #700 (`CommandSpec`) have since moved
`process/identity_resolver.py`, `cli/_introspect.py`, `web/api/commands.py`
and one set-up line of `process/phases/reconcile.py`, so find symbols by
name.

## Approved 2026-12-25

Four findings were approved by Rob, one PR each. Two are merged, one is an
open PR and one is being implemented. They have no task entry here. Items
that depend on one point to it by its finding id.

| Finding | State on 2026-12-25 |
|---|---|
| **INF-1** | merged, PR #704: the storage interface declared on the abstract bases, the probe sites made plain calls (the next table says which probes stay) |
| **ART-1** | merged, PR #703: the `Artifact` class in `artifacts/artifact.py` |
| **CLI-1** | **merged**, PR #702 |
| **STO-2** | **merged**, PR #701 (BUG8 in `bugs.md`, done) |

| Finding | Option taken | Items here that wait for it |
|---|---|---|
| **INF-1** The storage interface is probed, not declared | One PR. `isinstance(store, PostgresStorage)` for `pg_maintain`'s DDL set; `is_empty` and `master_name` on the bases; no `count`; identify's presence hooks and backup's probes left as probes, with a comment. | AR8, IN2 to IN8, IN32, IN35 |
| **ART-1** `Artifact` | `class Artifact` in `artifacts/artifact.py`. | IN9 to IN16, IN18, AR14 |
| **CLI-1** `Installation`, `Prompter`, `PostgresServer` | `Installation` in `cli/initialize.py`; `PostgresServer` in `storage/postgres/server.py`. | IN23, IN28, IN29 |
| **STO-2** `_run` needs the fallback `_prepare` promises (a bug) | The fix as the report proposes. Owned by the bugs fragment. | IN41, IN42, IN43 |

"After CLI-1" and "after STO-2" are met now: those items branch from
current `main`. Each item that follows one of the four begins its task with
"confirm what the approved PR already did": where that PR has already removed a probe or
moved a function an item names, the item shrinks to what is left, and the
implementing agent says so in its PR.

## Summary

**What the two reports say, merged.**

1. The chain load, reconcile, identify, merge, export has no test that runs
   it. The real `Reconciler.reconcile`, the `Cleaner`, identify on the
   configured idmap class and any step as a child process are never driven
   by pytest. One test module over the fixture installation closes that and
   is the check every other item here leans on (AR1 to AR4).
2. A source is a dict that holds its record, its built components and the
   whole `Config`; "build it once" is written three times outside `Config`;
   the one cross-reference every mapper needs is fetched lazily in three
   classes because of construction order (AR5).
3. A phase's prerequisites are a `check()` on five of ten managers, callable
   only by starting the run; the build's phase tuple is written twice and
   the timing report has its own (AR6). The reconcile and merge managers
   carry an update as `if self.work_dir` branches (AR7).
4. What a store can do is asked by probing it at about 75 sites (INF-1,
   approved). What is left after it is in AR8 and IN2 to IN8.
5. Fourteen keys the code reads are not in the catalogue, and an unknown key
   in a source record is silent (AR9).
6. State handed round by name: one artifact (ART-1, approved; IN9 to IN16
   land on it), the URI work inside `Config` (IN20), an installation being
   set up (CLI-1, approved). Library logic sits in `cli/` and is reached by
   the web through fake `argparse.Namespace`s (IN9, IN28 to IN30, IN35,
   IN36).

**Corrections to the reports** (found on re-reading the code):

- **arch proposal B is not behaviour-neutral as written.** It moves
  `check()` into `TaskManager.process`. Today every manager calls
  `self.check()` *before* `clear_stale()`, `release_claims()`,
  `new_update_token(...)` and `prepare_snapshot()`
  (`process/tasks/reconcile_task.py:351-355`, `merge_task.py:282-288`,
  `export_task.py:401-406`), and `super().process` comes after them. Checked
  from the base, a refused run would first delete the last run's files and
  mint a token. AR6a keeps the order (a `run_workers` split).
- **arch-q8 blocker 5 is not a `KeyError`.** `Config.build_component`
  returns None for a component with no class (`config.py:945-948`) and
  `instantiate` stores it, so `results["merged"]["reconciler"]` exists and is
  None; the failure would be an `AttributeError` at
  `process/reconciler.py:164` on the first record with an equivalent.
  SUSPECTED: not run. The chain test configures the real `GlobalReconciler`,
  so no code change is a prerequisite for it.
- **`docs/sample_config` is read by five test files, not one**:
  `tests/test_bne_bnf_pleiades_loaders.py:200`, `test_dnb_loader.py:125`,
  `test_source_downloaders.py:145, 173`, `test_wikipedia_source.py:49`,
  `test_yale_loaders.py:186`.
- **The `work_dir` branch counts** (arch: 7 and 8; struct-process: 8 and 9):
  `ReconcileManager` tests it seven times (`reconcile_task.py:151, 186, 203,
  250, 272, 292, 337`); `MergeManager` five times (`merge_task.py:101, 139,
  154, 239, 283`) and has three methods only an update uses
  (`check_work_dir` `:182`, `plan` `:200`, `_update_worker` `:249`).
- **CFG-1's comparison with B1 and B2 does not hold.** (The structure
  review's B1 and B2, merged as #699 and #691.) Those edited one
  set-up line each, outside the loops. The four URI calls
  (`phases/reconcile.py:397, 399, 403`, `phases/merge.py:363`) are inside the
  loops (not inside a `with timer.stage` block). IN20 is specified so that
  no loop line changes.
- **CFG-1's stub count**: a grep for the four method names finds
  hand-written copies in 29 test files, not 30.
- **The filesystem `IdMap` needs more than "a dozen lines mirroring
  memory.py"**: `FsMap.set` (`storage/idmap/filesystem.py:54-56`) does not
  keep a YUID's member list, which only `mint` writes (`:109`), so
  `assign_bulk` cannot be built on `set` (AR1).
- **Found while specifying AR3, in no report**: `Cleaner.__init__` reads
  `self.configs.external["wikimedia"]` unguarded
  (`sources/lux/final/mapper.py:23`) and opens `metatypes.json` and
  `yuid_personname.lmdb` (`:34-46`), against "a component's `__init__` opens
  no files". The fixture needs a `wikimedia` record. The two files are M1
  in `structure.md`; the unguarded `wikimedia` read is M37 there (added at
  assembly). Cross-reference only: no item here.

**Not repeated.** Already planned elsewhere, with only what is new added
here: STRUCT-A2b, STRUCT-C2, STRUCT-C3, STRUCT-D1, STRUCT-E3, STRUCT-F2, STRUCT-G1; DUP-3.2, DUP-3.3,
DUP-3.6, DUP-3.8, DUP-3.10, DUP-3.11, DUP-3.12, DUP-4.4. The merge comparison is P0 in
`structure.md` (an earlier draft of the bugs fragment had it as "BUG-M";
that item was dropped in P0's favour); AR3 does not replace it (a fixture
of 20 records is not a sample of the data).

**Count.** 82 spec items: 22 `AR` (AR1 to AR19, with AR5 in two parts and
AR6 in three) and 60 `IN`. Priority 1: 5. Priority 2: 26. Priority 3: 51.
One item is one PR. Eleven of the priority 3 items are written out with the
recommendation "don't" or "not now" (AR14 to AR18, IN46, IN56 to IN60), and
seven land in a plan that already exists (AR19, IN33, IN34, IN38, IN47,
IN51, IN54): each says which.

Kinds: **move** (output byte-identical, verified as the task says); **fix**
(something observable changes on purpose; the item says what);
**addition** (a method, key or check added, nothing existing changed);
**tests**; **docs**.

| Id | Proposal | From | Pri | Risk | Kind | Base class |
|---|---|---|---|---|---|---|
| AR1 | Filesystem `IdMap`: identify's write path | arch F, D | 1 | L | addition | **yes** |
| AR2 | Fixture installation for a chain | arch F | 1 | L | tests | no |
| AR3 | The build chain test | arch F | 1 | L | tests | no |
| AR4 | One real child step | arch F | 1 | L | tests | no |
| AR5a | `Source(dict)` | arch A | 2 | M | move | `Config` gains a class |
| AR5b | `Config.global_reconciler` | arch A | 2 | L | move | **yes** |
| AR6a | `TaskManager.check` and `run_workers` | arch B | 2 | L | move | **yes** |
| AR6b | `BUILD_PHASES` in `progress.py` | arch B, I | 3 | L | move | no |
| AR6c | `ready()`, `lux build --check`, testinstall | arch B | 2 | L | addition | **yes** |
| AR7 | Update-mode managers as subclasses | arch C, S12 | 2 | M | move | no |
| AR8 | `SnapshotIdMap` is an `AbstractIdmap`; what arch D adds beyond INF-1 | arch D | 3 | L | addition | **yes** |
| AR9 | Config keys catalogued; `SourceCheck` warns; census test | arch E | 2 | L | addition | no |
| AR10 | The run record keeps every failed worker | arch I | 3 | L | addition | no |
| AR11 | `lux_pipeline/__init__.py` | arch H | 3 | L | fix | no |
| AR12 | `Cleaner` unit tests | arch F | 2 | L | tests | no |
| AR13 | Tests: README, markers, the two skips, `sample_config` | arch Q8, Q9 | 3 | L | tests | no |
| AR14 | What a build's artifact check covers | arch G | 3 | L | docs | no |
| AR15 | A `Phase` registry | arch Q3 | 3 | L | **don't** | no |
| AR16 | `AbstractReferenceQueue` | arch D | 3 | L | **not now** | **yes** |
| AR17 | Build a source's components on first use | arch A | 3 | M | **don't** | no |
| AR18 | `all_configs` as an attribute only | arch A | 3 | M | **not now** | no |
| AR19 | The update's export through the build's code | arch Q2 | 3 | M | lands in DUP-4.4, STRUCT-C2 | no |
| IN1 | Remove the dead TSV "index data" files | LDR-1 | 1 | L | fix | **yes** |
| IN2 | `strict` on `get_multi`; `strict.py` goes | STO-6 | 2 | M | fix | **yes** |
| IN3 | `portable.py` calls what `AbstractCache` defines | STO-7 | 3 | L | move | no |
| IN4 | The subsidiary's Redis-era probes and fallbacks | STO-8 | 3 | L | move | no |
| IN5 | The loader's `hasattr` on its datacache | LDR-5 | 3 | L | move | no |
| IN6 | Fifteen dead guards in `cli/` | CLI-8 | 3 | L | move | no |
| IN7 | "Empty?" and "subsidiary?" asked of the store | CLI-9 | 3 | L | move | no |
| IN8 | Real stores over a fake connection; nine guards go | STO-13 | 3 | L | move | no |
| IN9 | The build's artifact checks on `ArtifactCache` and `Runs` | CLI-2 | 2 | L | move | no |
| IN10 | `artifact_path` and `index_path` on `Artifact` | CFG-3 | 3 | L | move | no |
| IN11 | One artifact row; no second walk in the web | WEB-2 | 2 | L | move | no |
| IN12 | `Making` for `lux artifact` | CLI-7 | 3 | L | move | no |
| IN13 | `made_from` and `md5s` declared on `ArtifactGenerator` | ART-5 | 3 | L | move | **yes** |
| IN14 | `Download.record_problems` | ART-6 | 3 | L | move | no |
| IN15 | `AiResults` uses the configuration's `ArtifactCache` | ART-7 | 3 | L | move | no |
| IN16 | `package_path` out of `copied.py` | ART-8 | 3 | L | move | no |
| IN17 | `SheetReader`; the generator owns the tabs | ART-2 | 2 | L | move | no |
| IN18 | `AiResults`: `LeftOut`, `how()`, the tail functions | ART-3 | 2 | L | move | no |
| IN19 | `ParentResolver` | ART-4 | 2 | L | move | no |
| IN20 | `Uris`, inherited by `Config` | CFG-1 | 2 | M | move | **yes** |
| IN21 | Base-record keys as `Config` attributes | CFG-4 | 3 | L | move | no |
| IN22 | `Config.__init__` in three named steps | CFG-2, LDR-3 | 2 | L | move | no |
| IN23 | Schema defaults and tables read, not restated | LDR-10 | 3 | L | move | no |
| IN24 | `TEMPLATES` built from `required` | LDR-11 | 3 | L | move | no |
| IN25 | `config_checks`: one `filed(kind)`; generator attributes | LDR-12 | 3 | L | move | **yes** |
| IN26 | `ConfigCache.get` reads each file once | LDR-13 | 3 | L | fix | no |
| IN27 | `runtime.use_env` through `EnvFile.use` | LDR-14 | 3 | L | move | no |
| IN28 | `InstallationChecks` | CLI-5 | 2 | L | move | no |
| IN29 | No fake `Namespace` in the web | WEB-3 | 2 | L | move | no |
| IN30 | `Uploads` | CLI-3 | 2 | L | move | no |
| IN31 | `ReferenceGraph.update_problems` | CLI-6 | 2 | L | move | no |
| IN32 | `pg_maintain`: expiry scope, token date, formatters | CLI-4 | 2 | L | move | no |
| IN33 | The web server does not import Rich | CLI-10 | 3 | L | move | no |
| IN34 | The web's counts do not import `cli/counts.py` | CLI-11 | 3 | L | move | no |
| IN35 | `records.py`: `Ref` methods, `sample`, `identity_graph` | REC-1 | 2 | L | move | **yes** |
| IN36 | The record lookup written once | WEB-1 | 2 | L | move | no |
| IN37 | The web's config area: one `ConfigRecords` a request | WEB-4 | 3 | L | move, one fix | no |
| IN38 | `Runner`: one child environment, one refusal | WEB-5 | 3 | L | move | no |
| IN39 | Server state on `AppState` | WEB-6 | 3 | L | move | no |
| IN40 | `lux build --dry-run` from the web is not an action | WEB-7 | 3 | L | docs | no |
| IN41 | `YuidExpiry` | STO-1 | 2 | L | move | no |
| IN42 | The subsidiary idmap's copies | STO-3 | 2 | M | move | no |
| IN43 | `_remember` and `_forget` for the idmap's memory cache | STO-9 | 3 | L | move | no |
| IN44 | The catalogue on `PostgresStorage` | STO-4 | 2 | L | move | **yes** |
| IN45 | `PooledCache._cursor()` and `_stream()` | STO-5 | 3 | L | move | no |
| IN46 | `PooledCache.set`'s non-overwrite branch | STO-10 | 3 | L | decision | no |
| IN47 | `storage/lmdb`: the header, `merge_index`, `build_store` | STO-11 | 3 | L | move | no |
| IN48 | `IdMap.index_names` for `pg_tune` | STO-12 | 3 | L | move | no |
| IN49 | `load_export` removed | LDR-2 | 2 | L | fix | **yes** |
| IN50 | `Loader.child_name` | LDR-4 | 3 | L | move | no |
| IN51 | `_ensure_dsl` and its guards | LDR-6 | 3 | L | move | no |
| IN52 | One hook signature for `post_process_*` | LDR-7 | 3 | L | move | **yes** |
| IN53 | One registry of containers and formats | LDR-8 | 3 | L | move | **yes** |
| IN54 | Dead `in_url`, `in_path` | LDR-9 | 3 | L | move | no |
| IN55 | `sniff.py` after D2 | LDR-15 | 3 | L | move | no |
| IN56 | The main configuration directory as a store record | CFG-2 | 3 | L | **don't** | no |
| IN57 | `IdMap.set` returns `(old, moved)` | STO-3(d) | 3 | M | **don't** | **yes** |
| IN58 | One row estimate for caches and maps | STO-4 | 3 | L | **don't** | no |
| IN59 | One byte formatter for the CLI and the web | CLI-4 | 3 | L | **don't** | no |
| IN60 | `lux update --step` as a command of its own | CLI-6 | 3 | L | **don't** | no |

The `AR` items were re-read at their cited lines, as were every H and M
finding of `struct-infra.md`. The Low findings (the priority 3 `IN` items)
are as the reviewers reported them, at the lines they cite; each task's
"Confirm first" is the check.

---

## Decisions that unblock the rest

Each is a decision before it is a task. The recommendation is first.

### D1. `Source`: a `dict` subclass, a wrapper, or nothing (AR5)

| Option | Cost | Gives |
|---|---|---|
| **(a) `class Source(dict)`** (recommended) | About 150 lines over 11 files. Every `cfg["recordcache"]`, `cfg["name"]`, `cfg["namespace"]` read stays as it is, the loops included. 12 test lines that file a plain dict as a source change. | One `build()` in place of three build-once guards; `Config.instantiate` and `records.instantiate_source` go; a home for a source's methods. |
| (b) a wrapper holding the dict | The loops read `cfg[...]`: they would have to change (not allowed), or the wrapper needs `__getitem__` forwarding (a shim). | Nothing (a) does not. |
| (c) leave | None. | The three guards and the 49 `all_configs` reads stay. |

Unblocks: AR5a, AR5b; later, `all_configs` as an attribute, so
`config_store.py`'s "never the live dict" warning and
`ArtifactRecord.sha256`'s strip can go. Not needed by AR1 to AR4.
Sub-decision: `Source` in `config.py` (recommended: beside `Config`, no new
import) or `lux_pipeline/source.py`.

### D2. Do workers keep building all 31 sources? (AR5)

Every worker calls `runtime.get_configs()` and so `instantiate_all`
(`process/tasks/_task_manager.py:179-181`): every datacache and recordcache
of every configured source is constructed, whether the phase reads the source
or not. The cost is not measured.

| Option | Cost | Risk |
|---|---|---|
| **(a) keep, and measure** (recommended) | One debug line with the seconds `instantiate_all` took in the worker start (inside AR5a, outside any `timer.stage`). | None. |
| (b) build a source on first component access | `Source.__getitem__` would build lazily: connections open at a different moment, and a missing class is found mid-phase, not at start. | M: changes when a worker fails. |

Unblocks nothing; it closes the question so AR5a is not held up by it.
Revisit (b) only if the measurement shows more than a few seconds a worker.

### D3. Storage abstracts: what is left after INF-1 (AR8, IN2)

**Decided 2026-12-25** for the main question: defaults and class attributes
on the bases, `isinstance(PostgresStorage)` for maintenance, identify's and
backup's probes left (INF-1). Three sub-decisions remain, each **BASE
CLASS**:

- `get_multi(keys, chunk=1000, strict=False)` on `AbstractIdmap` and
  `SnapshotIdMap` (IN2). Recommended: yes. Today a snapshot silently drops
  strictness.
- `SnapshotIdMap` as an `AbstractIdmap` subclass, in the conformance test
  (AR8). Recommended: yes.
- `AbstractReferenceQueue(AbstractMap)` for the eleven queue methods
  `ReferenceManager` calls. Recommended: not now. Only
  `postgres.ReferenceMap` implements them; write the abstract when a second
  queue exists.

### D4. `Uris` out of `Config`, and the four loop lines (IN20)

The structure review looked at this and wrote "Not worth it now"
(`docs/reviews/outstanding.md`, STRUCT-NOTES): about 75
call sites, five in the protected files, and a delegating method would be a
shim. The new evidence is on the test side: 29 test files carry hand-written
copies of `make_qua` / `split_qua` / `split_uri` / `is_qua`, most without
the parent-type folding `make_qua` does (`config.py:526-535`), so a test's
keys can differ from the pipeline's. The count in the loops is four, and
they are inside the loops.

| Option | Cost | Gives |
|---|---|---|
| **(a) `class Uris` in `uris.py`; `class Config(Uris)`** (recommended) | About 230 lines moved, no call site changes, no loop line changes. Tests build `Uris.of(...)` in place of their stubs. | `config.py` about 790 lines; one real implementation in tests; `_class_fixers` declared; `rebuild()` in place of two private attributes reset by hand. The methods stay in `Config`'s namespace. |
| (b) `cfgs.uris.make_qua(...)`: a held object, every caller renamed | The above, plus about 100 call-site edits and **four lines inside the verbatim loops** (a receiver rename, no logic). Needs Rob's explicit exception to CLAUDE.md's rule. | `Config`'s namespace loses 14 names. |
| (c) leave | None. | The 29 stub files stay. |

Recommended (a) now; (b) is a later rename Rob can approve or not, and (a)
does not make it harder. The reviewer recommended (b). Unblocks: IN20.

### D5. `lux_pipeline/__init__.py` (AR11)

CLAUDE.md states the choice: "a namespace package: no `__init__.py`". Its
effect is that every `lux_pipeline` directory on `sys.path` is a portion of
one package, so two checkouts' modules can mix in one process with no
error. Agents working in worktrees meet this. Six sub-packages already have
an `__init__.py` (`cli/`, `web/`, `web/api/`, `web/routers/`,
`process/tasks/`, `process/phases/`).

| Option | Cost | Risk |
|---|---|---|
| **(a) add one empty `__init__.py`** (recommended, if the answer below is no) | One file; one sentence of CLAUDE.md and of `docs/codebase.md`. `importObject` paths, `python -P -m lux_pipeline.cli._entry` and `packages.find` are unaffected. | None to a build. |
| (b) keep the namespace package | None. | The hazard stays; say so in `docs/install.md`. |

The question only Rob can answer: is there, or will there be, a second
distribution that installs modules into `lux_pipeline` (a private source
package, say)? If yes, the namespace package is doing a job and (b) is
right. Unblocks: AR11; it removes a hazard for every worktree-based task.

### D6. The end-to-end test: in process, or a real `lux build` (AR3, AR4)

| Option | Cost | Gives |
|---|---|---|
| **(a) each phase in process through `cli._entry.run`, null engine, one worker; plus one real child step** (recommended) | 1.5 to 2.5 days with AR1 and AR2. Runtime 3 to 6 s, and 2 to 4 s more for the child. | A traceback on failure; the real `Reconciler`, `Cleaner`, `GlobalReconciler`, filesystem idmap, index artifact and pairs store. The child step covers `lux_argv`, `step_env` and `LUX_PARENT_RUN` once. |
| (b) `lux build` as eight child processes | The same, plus 10 to 20 s a run; a failure is an exit status and a log to read. | The driver's sequencing end to end, which `tests/test_cli_build.py` already pins with the steps stubbed. |

Unblocks: AR3, AR4, and through them the local verification of AR5, AR6a,
AR7, IN1, IN2 and IN20.

### D7. The key catalogue stays open; a source record's unknown key warns (AR9)

`config_schema.py:3-7`: "It describes; it never forbids." Recommended: keep
that; catalogue the keys the code reads; have `SourceCheck` warn on a key
that is neither catalogued nor in its classes' `optional_keys`; add a
census test. Sub-decisions: drop the undeclared `master` alias of
`masterMap` (`storage/idmap/subsidiary.py:208`, `cli/_targets.py:66`;
recommended: yes, it is an old path kept working); retire `testerClass` and
`Component("tester")` (`config_schema.py:164`: no class, no reader;
recommended: yes); drop `subconfigs` from the live `system.json:8` (a
one-line pipeline-configs PR). Unblocks: AR9, IN21.

### D8. `Artifact`

**Decided 2026-12-25** (ART-1): `Artifact` in `artifacts/artifact.py`. The
structure review's "no state is handed around today" is superseded; the list
(`docs/reviews/outstanding.md`, STRUCT-NOTES) says so.

### D9. "Ready to build": `--dry-run`, or a new `--check` (AR6c)

`lux build --dry-run` today "print[s] the steps, run[s] nothing"
(`cli/build.py:11`), writes no record
(`tests/test_cli_build.py::test_a_dry_run_writes_no_record`), and is started
by the web without an action record (IN40). A readiness check builds
managers and opens stores. Recommended: a separate `lux build --check`
(and the same rows as one check in `lux testinstall`); `--dry-run` stays
free of side effects. Unblocks: AR6c.

---

## Order, and what must be sequenced

Recommended order:

1. **AR1, AR2, then AR3, AR4.** The chain test first: everything after is
   checked against it.
2. **IN1** at any time (it touches `loader.py` and `mapper.py` only).
3. After INF-1 merges: **IN2**, then **AR8**, **IN3** to **IN7**, **IN8**
   last.
4. After ART-1 merges: **IN9**, **IN10**, **IN11**, then **IN12** to
   **IN16**, **IN18**.
5. **AR5a, AR5b.** **AR6a, AR6b**, then **AR7**, then **AR6c**.
6. **IN20**. **AR9**, then **IN21**. **IN22** last of the `config.py`
   moves.
7. After CLI-1 merges: **IN28**, **IN29**, **IN23**. **IN30, IN31, IN35,
   IN36** any time after their file neighbours.
8. After STO-2 merges: **IN41**, **IN32**, **IN42**, **IN43**, **IN44**,
   **IN45**, **IN48**.
9. The rest of priority 3 as convenient.

Items that touch the same files and must not be open together:

| File | Items, in the order to merge |
|---|---|
| `tests/webui_fixtures.py` | AR2, then AR3 (reads it only), AR12 |
| `storage/idmap/abstract.py`, `tests/test_idmap_abstract.py` | INF-1, AR1, IN2, AR8 |
| `storage/idmap/snapshot.py` | IN2, AR8 |
| `storage/idmap/strict.py`, `process/update/base.py` | IN2 |
| `storage/idmap/postgres.py` | STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8 |
| `storage/idmap/subsidiary.py` | STO-2, INF-1, IN4, IN2, IN42 |
| `storage/cache/postgres.py` | INF-1, DUP-3.12's iterators, IN44, IN45, IN46, IN8 |
| `storage/portable.py` | INF-1, IN3 |
| `config.py` | ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`) |
| `config_schema.py`, `config_checks.py` | AR9, IN21, IN23, IN24, IN25, IN14 |
| `config_store.py` | IN26, IN37 |
| `process/tasks/_task_manager.py` | AR6a, AR5a (one debug line), then DUP-3.11's helpers |
| `process/tasks/reconcile_task.py`, `merge_task.py` | INF-1, AR6a, AR7, then DUP-3.11's `RecordPhaseManager` |
| `process/base/mapper.py`, `process/reconciler.py`, `process/collector.py` | IN1 (`mapper.py`), AR5b, IN35 (`reconciler.py`: `enable_debug`) |
| `process/base/loader.py` | IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it |
| `artifacts/cache.py`, `artifacts/artifact.py` | ART-1, IN9, IN10, IN11 |
| `artifacts/base.py` (`ArtifactGenerator`) | IN13, IN25 |
| `artifacts/ai.py` | IN15, IN18 |
| `artifacts/copied.py`, `pairs.py` | IN16 |
| `cli/build.py` | AR6b, IN9, AR6c |
| `cli/testinstall.py` | CLI-1, IN28, AR6c, IN6 |
| `cli/initialize.py` | CLI-1, IN23 |
| `cli/pg_maintain.py` | INF-1, IN41, IN32 |
| `cli/artifact.py`, `_artifact_listing.py`, `list.py` | ART-1, IN11, IN12, IN33 |
| `cli/counts.py`, `web/api/counts.py` | INF-1, IN7, IN29, IN34 (IN29 and IN34 best inside DUP-3.6) |
| `records.py` | INF-1, AR5a, IN35, IN36 |
| `cli/show.py`, `web/api/records.py` | IN36 |
| `progress.py` | AR6b, AR10, IN9 (`Runs.previous_build`) |
| `web/runner.py` | STRUCT-A2b, the security fragment's `check_tail`, IN38 |
| `web/app.py`, `web/state.py` | AR5a (`state.py`), IN39 |
| `web/api/config.py`, `routers/config.py` | IN33, IN37 |
| `web/api/artifacts.py` | IN11 |
| `process/utils/sniff.py` | IN55 |
| `runtime.py`, `environment.py` | IN27 |

Disjoint, and can run in parallel once approved: {AR1}, {AR2}, {IN1},
{AR10}, {AR11}, {IN17}, {IN19}, {IN30}, {IN31}, {IN47}, {IN55}, {AR14,
IN40} (docs).

---
## AR. Architecture

### AR1. Filesystem `IdMap`: identify's write path (priority 1)

**Now.** `storage/idmap/filesystem.py:81-83`: "An identity map in a file,
for a small installation's lookups and tests. `assign_bulk`, identify's
write path, is not implemented." It inherits `AbstractIdmap.assign_bulk`,
which raises (`abstract.py:124`), and has no `delete_empty_yuids`, which
identify calls unguarded (`IdentityResolver`: `self.idmap.delete_empty_yuids(
list(old_keys))`). `FsMap.set` (`:54-56`) writes one key and rewrites the
whole file; only `mint` (`:103-111`) keeps a YUID's member list.

**Problem.** The fixture installation's idmap is this class
(`tests/webui_fixtures.py:116-118`), and identify cannot write it. Every
chain test swaps in `storage.idmap.memory.IdMap`
(`tests/test_update_patterns.py:110`), which persists nothing
(`memory.py:19-22`), so no chain of processes can share an idmap, and
identify has never run against the class the installation configures.

**Proposed.** On `filesystem.IdMap`:

- `assign_bulk(items)`: `memory.IdMap.assign_bulk`'s contract
  (`memory.py:119-141`: the same `set`, `moved`, `clusters`, `unchanged`
  counts for the same input), written for this map's own shape
  (`data[member] = yuid`, `data[yuid] = [members..., token]`), with one
  `_persist()` per call.
- `delete_empty_yuids(yuids)`: `memory.py:143-151`'s rule (a YUID whose
  list holds only tokens is deleted), one `_persist()`.
- `supports_member_dump` stays False: identify then takes its `get_multi`
  path, which the abstract default serves.
- The class docstring says what it now is for, and that it has no locking:
  one writer at a time (a chain runs with one worker).

`delete_empty_yuids` is also declared on `AbstractIdmap` beside
`assign_bulk` (raises `NotImplementedError`), because identify calls it on
every map.

**Benefit.** Identify runs on the configured class in tests; AR3 and AR4
become possible; a small installation on filesystem stores can build.

**Risk: L.** No build uses this class (the build servers' idmap is
Postgres). No output changes anywhere.

**Decision.** Approve the two methods and the one abstract declaration.
**BASE CLASS** (`AbstractIdmap`, one required method). (arch proposal D's
`delete_empty_yuids` row; arch-q8 blocker 1.)

### AR2. Fixture installation for a chain (priority 1)

**Now.** `tests/webui_fixtures.py:42-65`: seven sources, each naming a real
Yale, Getty or LC mapper; none has `loaderClass`, `input_files`, `indexes`,
`reconcilerClass` or `indexLoaderClass`. `merged` has no `mapperClass` or
`reconcilerClass` (`:101-103`), so its mapper is the base no-op and it has
no reconciler. No artifact records, no globals entries.

**Problem.** Synthetic Linked Art records pass through the real mappers only
because the chain tests replace `transform`
(`tests/test_update_patterns.py:127-131`). Nothing can be loaded: `lux load`
on this installation loads nothing.

**Proposed.** In `tests/webui_fixtures.py`, nothing in the package:

- Three test-only entries in `SOURCES` whose mapper is the base
  `process.base.mapper.Mapper` (its `transform` returns the record,
  `process/base/mapper.py:494-497`, so `post_mapping` still runs for real):
  `tiny_a` and `tiny_b` (internal, `merge_order` 1 and 2) and `tiny_auth`
  (external, with `reconcilerClass` `process.base.reconciler.LmdbReconciler`,
  an `indexes` block and an index loader, as
  `tests/test_index_artifacts.py:50-55` configures `aat`).
- A `wikimedia` entry (external, base mapper): `Cleaner.__init__` reads
  `external["wikimedia"]`.
- `CHAIN_EXTRA`: the keys a chain needs and the default installation does
  not: `merged` with `mapperClass` `sources.lux.final.mapper.Cleaner` and
  `reconcilerClass` `sources.lux.final.reconciler.GlobalReconciler`; a
  `pairs` artifact record with one different-from pair; the globals the
  `Cleaner` and the QLever mapper read (found by running; `ML_GLOBALS` in
  `tests/test_update_export.py:46` is the precedent); `input_files` for the
  three loaded sources.
- `write_dumps(cfgs, records_by_source)`: a `jsonl.gz` per source under
  `dumps_dir` in the shape the loader DSL reads.
- `chain_records()`: about 20 Linked Art records as data, with the cases in
  AR3's table.

`DEFAULT_SOURCES` does not change, so no existing test sees a difference.

**Benefit.** A chain can be loaded and mapped without a stub. Other tests
(AR12's `Cleaner` tests, portal on real stores) get the same fixture.

**Risk: L.** Tests only.

**Decision.** None beyond D6. (arch-q8 blockers 3 and 4.)

### AR3. The build chain test (priority 1)

**Now.** TODO-8 in `docs/reviews/outstanding.md` asks for it. The nearest thing is
`tests/test_update_patterns.py`: two in-process builds and an update over a
handful of records in about a second, with `Reconciler` replaced by a
pass-through (`:102-109`), every `transform` by a deep copy (`:127-131`),
the merged reconciler by `NoDiffs` (`:122-126`), the idmap by a memory map
(`:110-113`) and the queues by in-memory ones (`:117-120`).

**Problem.** A regression in the real `Reconciler.reconcile`
(`process/reconciler.py:58`), the `Collector`, the `Cleaner`
(`sources/lux/final/mapper.py:17`: no test constructs it), the loader DSL on
an installation, or identify on the configured idmap fails no test. Every
"move" in this assessment that touches those is today verified only on
databox_dev.

**Proposed.** `tests/test_build_chain.py`. A module-scoped fixture builds
the installation once (AR2's sources and `CHAIN_EXTRA`), writes the dumps
and runs the chain in process through `cli._entry.run`, null engine, one
worker, `--no-ui`, in this order:

| Step | Command | Real code driven |
|---|---|---|
| load | `lux load --source tiny_a` (and `tiny_b`, `tiny_auth`) | the loader DSL into filesystem datacaches |
| index | `lux artifact --source tiny_auth` | `IndexManager`, the LMDB index artifact |
| stores | `lux artifact --stale` | the `pairs` store |
| reconcile | `lux reconcile --source all` with its tail | `Acquirer`, `post_mapping`, `Reconciler`, `Collector`, `LmdbReconciler`, `GlobalReconciler`, `ReferenceManager`, `AssertionLog`, identify on the filesystem idmap, metatypes, write-refs |
| merge | `lux merge --source all --live-idmap` | `merge_slice`, `Reidentifier`, `RecordMerger`, `Cleaner` |
| portal | `lux portal` | `PortalTagger` on filesystem caches |
| export | `lux export` (jsonl), `--type nt`, `--format lmdb` | `export_cache_slice`, the QLever mapper, the distribution store |

Stubbed, and said so in the module docstring: the reference queues
(`all_refs`, `done_refs` are `FsMap`s with none of the queue's methods; an
in-memory queue as `test_update_patterns.py:117` stands in),
`reference_idle_timeout` and `reference_idle_poll` set to 0, the network
(`allow_network: False`). Nothing else.

The records (AR2's `chain_records()`), and what each proves:

| Case | Records | Asserted after |
|---|---|---|
| a cluster of two internal records | `tiny_a/1` and `tiny_b/1` share an `equivalent` to `tiny_auth/p1` | identify: one YUID for the three; merge: one record with both members' names, base record from `tiny_a` (`merge_order`) |
| a reference one hop away | `tiny_a/2` refers to `tiny_auth/c1` | reconcile: `c1` acquired into the recordcache; merge: a record for it |
| a reference beyond `max_distance` (3) | a chain `c1 → c2 → c3 → c4 → c5` in `tiny_auth` | `c5` is not in the recordcache; its URI is in the worker's distance file |
| a label match through the index | `tiny_b/3` has no `equivalent` and the label of `tiny_auth/p2` | reconcile: the equivalent is added (the index artifact is read) |
| a different-from pair | `tiny_a/4` and `tiny_b/4` share an equivalent and are in the pairs store as different | identify: two YUIDs; a conflict event names the pair |
| the `Cleaner` | any merged record | no key the `Cleaner` removes is left; `equivalent` holds the members' URIs; ids are YUID URIs |
| export | the first cluster | one line in the jsonl; triples for it in the nt file; `DistributionStore` reads it back |

One test function per row of the two tables, each reading what the fixture
left. The exact assertions are written against the first green run and then
frozen: the test is a regression net, and the PR says so.

**Benefit.** The largest gap in the suite closed; a local check for every
move in reconcile, identify, merge and export set-up code.

**Risk: L.** Tests only. To watch: runtime (budget 10 s for the module).

**Decision.** D6. **Not covered, and stated in the docstring:** the mp and
Ray engines, Postgres, the snapshot, MarkLogic export, real source mappers.

### AR4. One real child step (priority 1)

**Now.** `StepsHandler.run_step` is `subprocess.run(argv,
env=self.step_env())` (`cli/_steps.py:120-122`), `argv` from `lux_argv()`
(`[sys.executable, "-P", "-m", "lux_pipeline.cli._entry"]`,
`cli/_handler.py:38`). `tests/test_cli_build.py` stubs the steps;
`tests/test_update_patterns.py:240` replaces `run_step` with an in-process
call.

**Problem.** No test starts a step as a process: `-P -m`, the inherited
environment and `LUX_PARENT_RUN` are unverified.

**Proposed.** One test in `tests/test_build_chain.py`, after AR3's fixture:
`lux build --from export --to export --engine null --max-workers 1 --no-ui`
with the real `run_step`. Asserts: exit 0; the child's run record names the
parent's prefix; the parent's record lists the step; the export file exists.
The child reads the idmap the in-process chain wrote, which AR1 makes
possible.

**Benefit.** The subprocess path is covered once.

**Risk: L.** Tests only; 2 to 4 s.

**Decision.** None beyond D6.

### AR5a. `Source(dict)` (priority 2)

**Now.** A source is a plain dict filed by `Config.handle_config_record`
(`config.py:390-392`). `Config.instantiate` (`:965-1006`) writes its built
components and `cfg["all_configs"] = self` into the same dict and rebuilds
on every call, so three callers guard "once" themselves:
`records.instantiate_source` (`records.py:80-90`),
`web/state.AppState.build_all` (`web/state.py:76-88`),
`cli/testinstall.check_components` (`testinstall.py:176-185`).

**Problem.** CLAUDE.md's rule 4 ("Several dicts with the same keys handed
from function to function are one class not yet written") describes the
dict exactly. The build-once rule has three copies.

**Proposed.** `class Source(dict)` in `config.py`: `configs`, `group`
(`internal` / `external` / `results`), `name`; `build()` (today's
`Config.instantiate` body; a built source is not built again; returns
`self`); `built`. `handle_config_record` files a `Source`.
`Config.instantiate` and `records.instantiate_source` are deleted and their
callers call `cfgs.source_config(name).build()` (`config.py:779-783`,
`records.py:89`, `testinstall.py:185`, `sources/wikidata/uploader.py:320`,
`cli/show.py` three sites, `artifacts/indexes.py:167`, `web/state.py:74`);
`instantiate_all` is a loop of `build()`. `build()` still sets
`self["all_configs"]`: its 49 readers do not change in this PR (AR18).

**Benefit.** One build-once rule; a home for a source's methods; the web
and AR3's fixture build a source the way a worker does.

**Risk: M.** Configuration loading and construction only; no loop edited;
the same components in the same order. To watch: 12 test lines file a
plain dict as a source (`tests/test_reconcile_task.py` ×4 and six other
files); `type(rec) is dict` (`config.py:356, 364`) runs before filing and
is not affected.

**Decision.** D1 and D2.

### AR5b. `Config.global_reconciler` (priority 2)

**Now.** `instantiate_all` builds internal, external, then results
(`config.py:777-783`), and three constructors read the merged results'
reconciler before it exists:

```python
# process/base/mapper.py:124; process/reconciler.py:30; process/collector.py:17
self.global_reconciler = self.configs.results["merged"].get("reconciler", None)
# process/base/mapper.py:324-325; process/reconciler.py:60-61; process/collector.py:112-113
if self.global_reconciler is None:
    self.global_reconciler = self.configs.results["merged"]["reconciler"]
```

So every internal and external mapper is built with `global_reconciler`
None, and each of the three classes re-fetches it on first use.

**Problem.** The cross-source dependency every mapper has is a
construction-order accident with three copies of its workaround; a fourth
class that needs it will copy it again.

**Proposed.** `Config.global_reconciler`: a property,
`self.results["merged"].get("reconciler")`. `Mapper`, `Reconciler` and
`Collector` lose the attribute and the lazy block and gain a read-only
property of the same name returning `self.configs.global_reconciler`, so
the method bodies that use `self.global_reconciler` do not change.

**Benefit.** The dependency has a name and one place.

**Risk: L.** The reconciler object used is the same one the lazy block
fetched, so reconcile output does not change. Six test files assign
`global_reconciler` on an instance: they set
`cfgs.results["merged"]["reconciler"]` instead.

**Decision.** D1. **BASE CLASS**: `Mapper`, `Reconciler` (the orchestrator)
and `Collector` each lose an attribute for a property.

### AR6a. `TaskManager.check` and `run_workers` (priority 2)

**Now.** Five managers have a `check()` (`reconcile_task.py:196`,
`merge_task.py:148`, `export_task.py:243`, `refetch_task.py:68`,
`validate_task.py:96`); download, load, harvest, upload and index have
none. Each of the five calls it from its own `process`, first, before its
destructive set-up; `TaskManager.process` (`_task_manager.py:300-315`) does
not call it.

**Problem.** A manager cannot be asked "would you run" in a uniform way,
and five cannot be asked at all. AR6c needs both.

**Proposed.** `TaskManager.check(self)`: a documented no-op hook ("raise
`ValueError` before any worker starts"). The body of today's
`TaskManager.process` moves to `run_workers(engine, prefix, view)`;
`process` becomes `self.check(); return self.run_workers(...)`. The five
managers that override `process` keep their own `self.check()` where it is
and call `self.run_workers(...)` where they call `super().process(...)`
today.

**Benefit.** Every manager has a `check`, called once, at the same moment
as now.

**Risk: L.** No manager's `process` changes its order of statements, only
the name of one call (see the correction in the summary).

**Decision.** **BASE CLASS**: `TaskManager` (a hook and a renamed body).

### AR6b. `BUILD_PHASES` in `progress.py` (priority 3)

**Now.** `cli/build.py:110`: `PHASES = ("clear", "artifacts", "reconcile",
"identify", "merge", "portal", "export")`. `process/base/uploader.py:91`:
the same tuple as `BUILD_PHASES`, copied because `process/` may not import
`cli/`, pinned equal by `tests/test_idmap_backup.py:293`.
`process/utils/timing_report.py:42-48`: `PHASE_ORDER`, its own vocabulary
(`"sheets"`, `"export-merged"` and others that are no longer a step;
`"artifacts"` missing).

**Problem.** Two copies kept equal by a test; the timing report sorts a
build's `artifacts` and `export-lmdb` runs last, by name.

**Proposed.** `BUILD_PHASES` in `progress.py` beside `DRIVER_COMMANDS`
(the module both `cli/` and `process/` import). `uploader.BUILD_PHASES` is
deleted and its readers use `progress`'s; `cli/build.PHASES` is that
object. `timing_report.PHASE_ORDER` is built from it plus the sub-step
names `build.CommandHandler.steps` uses; names no step has any more are
dropped (old flat runs are not read since #396).

**Benefit.** One tuple; the report in build order.

**Risk: L.** The build's plan and `after` values are pinned by tests.

**Decision.** None.

### AR6c. `ready()`, `lux build --check`, testinstall (priority 2)

**Now.** Above the managers, a build's prerequisites are
`build.check_artifacts` (`cli/build.py:132-164`), `check_mapped_versions`
(`:243-275`), the uploads' check (a subprocess) and
`Runs.refuse_while_building`; an update's `check_ready`
(`cli/update.py:86-115`). `lux testinstall` has seventeen `check_*` of its
own, none a phase's `check`.

**Problem.** "Is this build ready" (to-do B6) cannot be asked without
starting each run.

**Proposed.** `BaseHandler.ready(self, args) -> [(level, message)]`,
default `[]`; `CommandHandler.ready` builds the manager, prepares its
sources, calls `manager.check()` and returns a raised `ValueError` as one
row. `build.CommandHandler.ready` adds `check_artifacts` and
`check_mapped_versions`; `update`'s adds `check_ready`. `lux build --check`
prints each phase's rows and exits 1 on an error row; `lux testinstall`
gains one check, "ready to build".

**Benefit.** to-do B6 with no table keyed by phase name.

**Risk: L.** `--check` opens stores, as a run would; it clears nothing and
writes no record.

**Decision.** D9. **BASE CLASS**: `BaseHandler.ready`.

### AR7. Update-mode managers as subclasses (priority 2)

Merges arch proposal C and struct-process S12. The structure fragment's
P18 is this same change and is marked a duplicate of this item: one PR,
from this item's task.

**Now.** `ReconcileManager` tests `self.work_dir` seven times and
`MergeManager` five, with three update-only methods (lines in the summary).
Each branch is "an update does this instead": different sources
(`maybe_add`), a different `check`, a different worker body, a different
driver sequence, no tail.

**Problem.** Two modes are two classes; the second is written inside the
first. A change to the build path has to be read around the update's.

**Proposed.** `UpdateReconcileManager(ReconcileManager)` and
`UpdateMergeManager(MergeManager)` in the same modules;
`cli/reconcile.make_manager` and `cli/merge.make_manager` choose by
`args.work_dir`. The subclass owns `work_dir`, `recids_by_source`,
`maybe_add`, `check` (`check_work_dir`'s body), `_distributed`
(`_update_worker`'s body), `process` (plan, clear the queues, no tail),
`why_not_finish`, `clear_stale`, `prepare_snapshot` ("live"). The parents
lose every `work_dir` test. Method bodies move verbatim.

DUP-3.11's `RecordPhaseManager` (the two build managers' shared parent) is
**already planned as DUP-3.11**; new here: do AR7 first, so DUP-3.11 is written
over managers with one mode each. What the two update subclasses share
(`recids_by_source[name][n::self.max_workers]`) goes to DUP-3.11's base as a
method both call.

**Benefit.** `MergeManager` and `ReconcileManager` read as a build.

**Risk: M.** Source order and slicing must come out the same.
`tests/test_update_patterns.py` runs both modes with an oracle rebuild;
about 20 test sites construct the managers. No loop edited.

**Decision.** Order against DUP-3.11: AR7 first (recommended).

### AR8. `SnapshotIdMap` is an `AbstractIdmap`; what arch D adds beyond INF-1 (priority 3)

**Now.** `SnapshotIdMap` (`storage/idmap/snapshot.py:262`) has no base
class; it lacks `iter_keys`, `__len__`, `is_token`, `update`, and is not in
the conformance test's `MAPS` (`tests/test_idmap_abstract.py:20`). "Is this
the idmap" is otherwise decided by exact type (`snapshot.py:406`, B2's
recorded decision, #691) and by `isinstance(master, postgres.IdMap)`
(`subsidiary.py:259, 628`). `memory.IdMap.mint(key, slug="")`
(`memory.py:191`) lacks the abstract's `typ` (`abstract.py:119`). The
comment at `process/reference_manager.py:409` still names a Redis backend.

**Problem.** Merge and export are handed a `SnapshotIdMap` in place of the
idmap, and nothing checks that it answers what an idmap answers.

**Proposed.** `class SnapshotIdMap(AbstractIdmap)`: the read methods it has
stay; every inherited write refuses with `ReadOnlyIdMapError`; `iter_keys`
and `__len__` over the snapshot. It joins the conformance test for the read
half. `memory.IdMap.mint` takes `typ=""`. The Redis comment goes. INF-1
already declares `enable_memory_cache` / `disable_memory_cache`,
`iter_items`, `is_empty`, `master_name`; `delete_empty_yuids` is AR1;
`strict` is IN2; reading the distribution store through its class is
**already planned as DUP-3.12** (new there: `LmdbFile.items_with_prefix`,
about 10 lines, since `items_from` scans whole databases).

**Benefit.** `isinstance(x, AbstractIdmap)` is true of everything the
phases are handed as an idmap.

**Risk: L.** No read path changes; merge reads the same values.

**Decision.** D3's second sub-decision. **BASE CLASS** (a class gains a
base). The exact-type test in `IdmapSnapshot.supported` stays (B2, #691).

### AR9. Config keys: catalogue, warn, census (priority 2)

**Now.** Read by the code and not catalogued for the record they are read
from (each re-read): source records `fetch_headers`
(`process/base/fetcher.py:12`), `harvest_overwrite`, `last_harvest`,
`harvest_from` (`process/base/harvester.py:163-165`), `pmhEndpoint` (`:255`,
`config["pmhEndpoint"]`, a `KeyError` when absent), `pmhMetadataPrefix`
(`:256`), `start_page` (`:318, :334`), `hasDifferentFrom` (`loader.py:1046`,
which IN1 removes), `forceReload` (ashmol and mds, neither configured);
base record `max_cluster_equivs` (`process/reidentifier.py:41`),
`reference_idle_timeout`, `reference_idle_poll`
(`process/reference_manager.py:60-61`), `download_verify_ssl` for a source
(`process/base/downloader.py:124`; catalogued for artifacts only); map
record `master`, an alias of `masterMap`. An unknown key in a source record
is silent; in an artifact, rule or upload record it warns
(`config_checks.py:83-89`).

**Problem.** A typo in a source record is ignored. The harvester's
docstring (`harvester.py:34-50`) is a second key table.

**Proposed.** (1) The keys above added to `config_schema.py` with the
defaults the code has (no default changes); `forceReload` and
`hasDifferentFrom` not added. (2) `SourceCheck` calls
`unknown_key_problems` with the catalogue's source keys and each component
class's `optional_keys` where it has them: a warning. (3)
`tests/test_config_census.py`: every `config.get("...")` / `config["..."]`
literal in `process/base/` and in the configured sources is catalogued or
in an allow-list with a reason; every catalogued key not marked `unused`
has a reader. (4) The `master` alias, `testerClass` and
`Component("tester")` removed; `subconfigs` dropped from the live
`system.json`.

Not proposed now: per-class `required_keys` / `optional_keys` for source
components; folding the upload and download keys' duplicated declarations.
Both wait for (3) to show how often the catalogue drifts.

**Benefit.** A typo warns; the catalogue is checked against the code on
every test run.

**Risk: L.** Configuration checking only.

**Decision.** D7. pipeline-configs: one line (`subconfigs`), and a grep
that no map record uses `master`.

### AR10. The run record keeps every failed worker (priority 3)

**Now.** `WorkerFailed.failures` is `[(worker, exception)]`
(`_task_manager.py:318-327`); `RunRecord.finish_from` (`progress.py:455-470`)
writes `error: f"{type(exc).__name__}: {exc}"`, the first failure's text.

**Problem.** The record, and so the web run page and `lux watch`, cannot
say which workers failed.

**Proposed.** When `exc` has `failures`, `finish_from` also writes
`failures: [{"worker": n, "error": "Type: text"}]`. (`progress.py` does not
import `_task_manager`: it reads the exception's attribute.)

**Benefit.** Ten lines; every failed worker named in `run.json`.

**Risk: L.** One optional key.

**Decision.** None.

### AR11. `lux_pipeline/__init__.py` (priority 3)

**Now.** `pyproject.toml:50` has `namespaces = true` and there is no
`lux_pipeline/__init__.py`; six sub-packages have one.

**Problem.** D5: two checkouts on `sys.path` mix silently.

**Proposed.** One empty file; CLAUDE.md's first paragraph and
`docs/codebase.md` lose "namespace package". A test asserts
`lux_pipeline.__file__` is not None.

**Benefit.** The first checkout on the path wins whole.

**Risk: L.** None to a build. On databox_dev the checkout is installed
editable: confirm the import after the pull.

**Decision.** D5: a fix that reverses a stated choice.

### AR12. `Cleaner` unit tests (priority 2)

**Now.** `sources/lux/final/mapper.py`: the last thing every published
record passes through. `grep "Cleaner(" tests/` is empty.

**Problem.** A change to the final mapper is checked by no test; the bug
fixes that touch it (`bugs.md` BUG1, BUG5, BUG19; BUG37 if Rob chooses to
change it) have nothing to change an expectation in. (This sentence first
cited "BUG1, BUG10, BUG16" from a draft numbering of the bugs fragment;
the three named now are the current items that edit `Cleaner`.) The
structure fragment's P0a takes whole clusters through merge, the
`Reidentifier` and `Cleaner.transform`; this item is the `Cleaner` alone,
method by method. Both stay; they can share fixture records.

**Proposed.** `tests/test_cleaner.py` on AR2's installation: a table of
before and after records for names (`process_names`), equivalents,
metatypes, images, empty values. The assertions record what the code does
today; where a bug item will change that, a comment names the item.

**Benefit.** The final mapper has a regression net before it is changed.

**Risk: L.** Tests only.

**Decision.** None.

### AR13. Tests: README, markers, the two skips, `sample_config` (priority 3)

**Now.** 228 modules, 3,450 tests, three implicit tiers, no
`[tool.pytest]` table, no markers, no `tests/README`. Two permanent skips
(`tests/test_identity_streaming.py:282`, `test_web_runs.py:365`). Five test
files read `docs/sample_config`, which CLAUDE.md says is out of date and
never to build tests on.

**Problem.** Nothing names the tiers or lets "unit only" be run; a
permanently skipped parity test reads as coverage.

**Proposed.** (1) `tests/README.md`: the tiers, how the fixture
installation is used, `PYTHONPATH` for a worktree, `LUX_TEST_RAY=0`. (2)
`[tool.pytest.ini_options]` with `slow`, `web`, `engine` markers; the mp
engine tests, `LiveServer` tests and AR4 marked. (3)
`test_stream_partition_matches_reference`: revive in an hour or delete.
`test_a_builds_stream_passes_to_the_next_step`: rewritten to wait for the
first `status` event before writing the child run. (4) The five
`sample_config` readers: decision below (the same decision as SAMPLE-1 in
`docs/reviews/outstanding.md`, which lists what each reader needs).

**Benefit.** The suite's structure is written down and selectable.

**Risk: L.**

**Decision.** Does `lux initialize --samples` stay? If yes, the samples are
a shipped artefact and the five tests are their check: CLAUDE.md's sentence
changes. If no, `--samples`, the directory and the five tests' sample cases
go. Recommended: ask before either; parts (1) to (3) do not wait.

### AR14. What a build's artifact check covers (priority 3)

arch proposal G.

**Now.** `build.check_artifacts` reads `cache.status()` for every
configured artifact (`cli/build.py:144`) and refuses on any at the error
level (`:156-162`), whether or not a phase of this build reads it. Which
phase reads which artifact is in code, per reader
(`reconcile_task.RECONCILE_STORES`, `build.MAPPING_STORES`,
`reconciler_indexes`, `PairsStore`, `FixesStore`, `AiStore`).

**Problem.** None today: every enabled artifact feeds a store a build
reads (`wikidata_lux_id_edits` is disabled). It becomes one the day an
artifact exists for an upload only.

**Proposed.** Either (a) a `reads` class attribute on the handlers that
read artifacts, and `check_artifacts` over the union of this build's
phases' `reads`; or (b) one sentence in `docs/artifacts.md`: "a build
checks every enabled artifact, whether or not its phases read it".

**Benefit.** (a) a build is not refused for an artifact it does not use;
(b) the behaviour is written down.

**Risk: L.** (a) changes a refusal.

**Decision.** Recommended: **don't do (a)**; do (b), a docs line, after
ART-1. Revisit (a) when an upload-only artifact exists; on `Artifact` it is
about ten lines.

### AR15. A `Phase` registry (priority 3)

**Now.** "A phase" has no one definition: its name and order in
`cli/build.PHASES`, its inputs in each manager's `check` and `clear_stale`,
its run directory in `build.CommandHandler.steps` and `progress`, its facts
as class attributes of its handler (`cli/_handler.py:69-113`).

**Problem.** The knowledge is spread over four places.

**Proposed (by the question the review was asked).** A registry: one table
of `Phase(name, handler, reads, writes, check)` that `lux build`,
testinstall, the web and the timing report iterate.

**Benefit.** One place to read what a phase is.

**Risk: L.** But it contradicts `docs/modules.md`, `cli/_entry.py` section:
"The facts about a command are class attributes of its handler, never
tables keyed by its name."

**Decision.** Recommended: **don't**. AR6 gives the same answers with the
facts on the classes.

### AR16. `AbstractReferenceQueue` (priority 3)

**Now.** `ReferenceManager` calls `merge_refs`, `popitems`, `get_multi`,
`delete_multi`, `iter_items` unguarded
(`process/reference_manager.py:190-463`) and probes `prepare_queue` (`:71`),
`marks_claims` / `mark_done` (`:81-82`), `queue_length` (`:291`),
`get_multi_pair` (`:410`), `release_claims` (`reconcile_task.py:311`). Only
`postgres.ReferenceMap` implements any.

**Problem.** The interface `ReferenceManager` is written against is not
written down; the tests' in-memory queues re-derive it.

**Proposed.** `class AbstractReferenceQueue(AbstractMap)` in
`storage/idmap/abstract.py` declaring the eleven methods (about 40 lines);
`ReferenceMap` and the tests' queue (`tests/memory_refs.py`) subclass it;
the six probes become calls.

**Benefit.** A second queue could be written from the abstract.

**Risk: L.** No behaviour change; the probes are in reconcile's reference
loop set-up, which is not edited.

**Decision.** Recommended: **not now**. There is one implementation and no
second planned; INF-1 left the queue's probes. Write it with the second
queue. **BASE CLASS.**

### AR17. Build a source's components on first use (priority 3)

**Now.** Every worker runs `instantiate_all`: every component of all 31
configured sources, about two connections and sixty catalogue queries a
process (`storage/postgres/base.py:176-182, 425-439`), whether the phase
touches the source or not. Not measured.

**Problem.** Start-up work a phase may not need; it is why `AppState` and
`records` avoid `instantiate_all`.

**Proposed.** `Source.__getitem__` builds the component asked for on first
access; `instantiate_all` becomes a no-op kept for callers that want
everything.

**Benefit.** A worker opens only what it reads.

**Risk: M.** Connections open mid-phase; a missing class or bad record is
found when first read, not at start; `instantiate_all` running every
`__init__` is the check the rule "a component's `__init__` opens no files"
relies on.

**Decision.** Recommended: **don't**, until AR5a's timing line shows the
cost is more than a few seconds a worker (D2).

### AR18. `all_configs` as an attribute only (priority 3)

arch proposal A, step 3.

**Now.** `cfg["all_configs"] = self` (`config.py:993`; also `:793` for
maps, `:822` for config stores, `artifacts/download.py:113`). 49 lines read
it. `config_store.py:25-26` warns "Never the live dict" because of it and
`ArtifactRecord.sha256` strips it (`artifacts/record.py:89`).

**Problem.** The whole `Config` is a value inside a configuration record.

**Proposed.** After AR5a: readers use `source.configs`; `build()` stops
setting the key; `merge_configs` and `sha256` lose the special case. Maps
and config stores need the same treatment (they are not `Source`s).

**Benefit.** A record is data again; two workarounds go.

**Risk: M.** 49 readers, including every base component's `__init__`, and
source classes outside the package's tests (`sources/lc/mapper.py:64`,
`sources/lux/final/mapper.py:23`).

**Decision.** Recommended: **not now**. Wait until AR5a has been in a
build; then spec it against the code as it is.

### AR19. The update's export through the build's code (priority 3)

**Now.** `ExportStep.marklogic_line` and `discovery_lines`
(`process/update/export.py:310-336`) restate `export_slice`'s per-record
transform (`process/phases/export.py:185-200`) and `NtFile.lines`
(`:287-303`). Confirmed drift: the event's key is `str(row.get("yuid") or
uuid_of(id))` (`update/export.py:314`) against `str(rec["yuid"])`
(`phases/export.py:185`), and the update deep-copies each row for each
mapper (`:268, :274`).

**Problem.** An update can write a record differently from a build.

**Proposed.** **Already planned as DUP-4.4 and STRUCT-C2**
(`ExportFile`): `ExportStep.write_records` calls the build's `ExportFile`.
Nothing new but the drift above, which is evidence for DUP-4.4.

**Benefit.** One transform for both.

**Risk: M.** Output must be byte-identical (DUP-4.4's own check).

**Decision.** Lands in DUP-4.4 / STRUCT-C2, when the MarkLogic export goes (the
MarkLogic half goes with it). No separate task.

---
## IN. Infrastructure structure

### IN1. Remove the dead TSV "index data" files (priority 1)

LDR-1. The structure fragment's M26 rewords the docstring of
`Mapper.extract_index_data`, the method this item deletes: M26 is marked a
duplicate of this item and is done only if this one is refused.

**Now.** `process/base/loader.py:1036-1056`: `open_temp_files` opens
`<temp_dir>/<source>_{labels,equivs,diffs}_<slice>.tsv` for every source
with a `reconcile_label` or `reconcile_id` index; its docstring says
"Nothing reads these files yet". `post_store_record` (`:998-1006`) writes
`mapper.extract_index_data(record)` into them; the only definition in the
package is the base's (`process/base/mapper.py:251`), which returns `{}`.

**Problem.** Every load creates empty files under `temp_dir` that nothing
reads or removes.

**Proposed.** Remove `open_temp_files`, `close_temp_files`,
`temp_file_handles`, the block in `post_store_record`, the two calls
(`:1290, :1321`) and `Mapper.extract_index_data`, with its three test
assertions and `tests/test_loader_dsl.py:407-427`'s cases.

**Benefit.** 45 lines and a side effect gone.

**Risk: L.** A fix: the empty files are no longer created. The datacache is
written by `store_record`; the index rows by `index_row_writers`.

**Decision.** **BASE CLASS**: `Mapper` loses a method nothing overrides.

### IN2. `strict` on `get_multi`; `strict.py` goes (priority 2)

STO-6; arch Q4.

**Now.** `storage/idmap/strict.py:18-39` finds whether a map's `get_multi`
takes `strict` by `inspect.signature`, and asks plainly when it does not.
`postgres.IdMap` and the subsidiary take it; the abstract (`:131`) and
`SnapshotIdMap.get_multi` (`snapshot.py:342-348`) do not.

**Problem.** A strict lookup against a snapshot is silently not strict.
SUSPECTED consequence: the snapshot's live fallback answering None on a
failed query, the failure strictness exists to prevent in an update. No
path was found that does this today: an update reads the live map
(`merge_task.py:269`, `use_snapshot=False`).

**Proposed.** `AbstractIdmap.get_multi(keys, chunk=1000, strict=False)`
(the default cannot fail, so it ignores it); `SnapshotIdMap.get_multi`
takes `strict` and passes it to its live fallback; the ten
`strict_get_multi(idmap, keys)` calls (`process/identity_resolver.py`,
`process/update/base.py:93, 104`, `subsidiary.py:329`) become
`idmap.get_multi(keys, strict=True)`; `strict.py` and
`tests/test_idmap_strict.py`'s probe cases go; test stubs that define
`get_multi` gain the keyword.

**Benefit.** 50 lines and a signature probe removed; strictness cannot be
dropped by a map that forgot the keyword.

**Risk: M.** A fix in one place (the snapshot's fallback raises where it
answered None). Identify's incremental path and the update's lookups call
the same Postgres method with the same argument as today.

**Decision.** D3's first sub-decision. **BASE CLASS.** It reverses
`abstract.py:18-19`'s note. Confirm first whether INF-1's PR already added
the parameter.

### IN3. `portable.py` calls what `AbstractCache` defines (priority 3)

STO-7.

**Now.** `storage/portable.py:100-233`: seven probes (`:100, 178, 201,
204, 213, 215, 233`) for `iter_items`, `defer_commits`, `set`'s keywords
(by `inspect.signature`, `:201`), `checkpoint`, `flush`, `resume_commits`,
and `iter_members` / `iter_yuid_registry` / `load_portable`; one is dead.

**Problem.** The portable backup, which exists to work on any store, asks
each store whether it has methods `AbstractCache` gives every store.

**Proposed.** Call `defer_commits`, `set(**kw)`, `checkpoint`, `flush`,
`resume_commits` and `self.store.key` directly; use
`AbstractMap.iter_items()` (INF-1); read `AbstractIdmap.portable_registry`
in place of `PortableIdMap.supports`'s three probes (if INF-1 did not add
that attribute, add it here: False on the base, True on Postgres and
memory).

**Benefit.** 25 lines; a misspelt method raises.

**Risk: L.** Backup formats do not change.

**Decision.** `portable_registry` as a class attribute (recommended), if
INF-1 left it. Confirm first what INF-1's PR did to this file.

### IN4. The subsidiary's Redis-era probes and fallbacks (priority 3)

STO-8.

**Now.** `storage/idmap/subsidiary.py:245-250` probes its master for
`get`, `get_cluster`, `get_multi`; the fallbacks at `:325-326` and
`:358-362` re-implement `AbstractIdmap`'s defaults; `:468` probes
`has_update_token_multi`. The docstring (`:14-23`) and
`docs/subsidiary-idmap.md:37, 39, 97, 103` describe a Redis master.

**Problem.** Code and documentation for a master that no longer exists
(memory: no Redis).

**Proposed.** Delete the three probes and the two fallbacks; call
`has_update_token_multi` (INF-1's default, or add it here on
`AbstractIdmap`, built on `has_update_token`); rewrite the docstring and
the four doc lines for Postgres and memory masters only.

**Benefit.** About 30 lines; the docs say what runs.

**Risk: L.** `idmap_sam` runs as a plain map today, so no build exercises
this class.

**Decision.** None. Confirm first what INF-1's PR did to this file.

### IN5. The loader's `hasattr` on its datacache (priority 3)

LDR-5.

**Now.** `process/base/loader.py:984, 1291, 1317, 1319` guard
`checkpoint`, `defer_commits`, `resume_commits` and `flush` on the
datacache with `hasattr`; `:1041` guards `extract_index_data` (IN1 removes
that one).

**Problem.** `AbstractCache` defines all four. The guards exist for the
loader tests' plain `dict` datacache and make a misspelt name the silent
branch.

**Proposed.** Drop the four guards. The loader tests use a small
`AbstractCache` subclass over a dict (in the test module) or `FsCache` over
`tmp_path`.

**Benefit.** The loader calls its cache as every other phase does.

**Risk: L.** Every real cache takes the hit branch today.

**Decision.** None. Confirm first whether INF-1's PR already did it.

### IN6. Fifteen dead guards in `cli/` (priority 3)

CLI-8.

**Now.** Guards for what the base classes define: `cli/counts.py:25`
(`len_estimate`), `testinstall.py:195, 277`, `clear.py:111` (`clear`),
`restore.py:40`, `upload.py:55`, `artifact.py:248`, `_handler.py:226, 280`,
`pg_maintain.py:243`, and ten `getattr(hdlr, "needs_configs", ...)`-style
reads of `BaseHandler` attributes in `cli/_entry.py:173-243` that DUP-3.7
made certain.

**Problem.** Each reads as if the attribute might be missing; none can be.

**Proposed.** Read the attributes and call the methods plainly.
SUSPECTED: `tests/test_cli_entry.py` may stub handlers that are not
`BaseHandler`s; read it first, and make those stubs subclasses.

**Benefit.** About 20 lines; `_entry.py` reads as what it is.

**Risk: L.** `lux`'s dispatch: every command's `--help` and one run of each
group is the check (`tests/test_cli_entry.py`, `test_cli_small_commands.py`).

**Decision.** None. Confirm first which INF-1's PR removed.

### IN7. "Empty?" and "subsidiary?" asked of the store (priority 3)

CLI-9.

**Now.** `cli/restore.py:35-52` decides whether a target is empty by
probing `env` ("is it LMDB") and `iter_keys`; `cli/write_refs.py:32-38`
probes `queue_length`; `cli/counts.py:21-31` picks a cheap count by
probing, and `:161-166` decides "subsidiary" by `hasattr(store,
"standing")`.

**Problem.** Three questions every store can answer, asked by probing.

**Proposed.** `store.is_empty()` and `idmap.master_name` (INF-1, approved:
on the bases). `cli/restore.py`, `write_refs.py` and `counts.py:161-166`
call them. No `count()` on the bases (Rob's decision in INF-1):
`counts.py:21-31` keeps its own rule until DUP-3.6's `Target` takes it.

**Benefit.** `lux restore`'s "refuse a non-empty target" rule reads the
same for every store.

**Risk: L.** `lux restore` is destructive: its refusal must be unchanged
(`tests/test_cli_backup.py`).

**Decision.** None beyond INF-1. Confirm first which sites INF-1's PR
already changed.

### IN8. Real stores over a fake connection; nine guards go (priority 3)

STO-13.

**Now.** Nine guards in `storage/idmap/postgres.py:274, 313-314,
1766-1774` and `storage/cache/postgres.py:170-172, 189, 530-532, 1251`
exist for instances twelve test files make with `object.__new__`, skipping
`__init__`.

**Problem.** Production code defends against objects only tests create.

**Proposed.** One fixture module in `tests/` that constructs a real
`IdMap`, `PooledCache` and `ReferenceMap` through `__init__` over a fake
connection (the `FakeCursor` pattern of `tests/test_idmap_get_cluster.py`);
the twelve files use it; then the guards go.

**Benefit.** Tests exercise `__init__`; nine guards removed.

**Risk: L.** No SQL changes.

**Decision.** None. Last of the storage items.

### IN9. The build's artifact checks on `ArtifactCache` and `Runs` (priority 2)

CLI-2. After ART-1.

**Now.** `cli/build.py:122-275`: `made_by_phases`, `check_artifacts`,
`artifact_versions`, `MAPPING_STORES`, `full_clear`, `previous_build`,
`mapping_changes`, `check_mapped_versions`; six take `cfgs` only to reach
`cfgs.artifacts_cache` or `cfgs.log_dir`. `tests/test_artifact_levels.py`
and `test_cli_build.py` import them from the CLI module.

**Problem.** Rules about artifacts and runs live in a command; anything
else that needs them (AR6c's `ready`, the web) imports `cli/`.

**Proposed.** `ArtifactCache.build_problems(made_here=(),
skip_indexes=False) -> (errors, warnings, noted)`;
`ArtifactCache.made_by_phase()`; `ArtifactCache.versions(content_for=())`
with `MAPPING_STORES` in `artifacts/stores/base.py` beside
`content_digest`; `ArtifactCache.mapping_changes(before, now)`;
`Runs.previous_build(exclude=None)` in `progress.py`. Where a rule is about
one artifact it is a method of ART-1's `Artifact`. The handler keeps
logging, the raise, `full_clear`, `check_mapped_versions`' message and
`--force`.

**Benefit.** The build's refusal rules are testable without the CLI.

**Risk: L.** The checks run before the first phase; what a build refuses
and the text it logs are pinned (`tests/test_cli_build.py:407-540`).

**Decision.** None.

### IN10. `artifact_path` and `index_path` on `Artifact` (priority 3)

CFG-3. After ART-1.

**Now.** `config.py:470-514` (`artifact_path`, 45 lines) decides where an
artifact's file is read from: the cache's path with a staleness warning,
else `<data_dir>/<file>` with a "has not been made" warning, else a legacy
file with a "no record" warning. `index_path` (`:894-911`) repeats the
staleness warning for an index. 7 package callers, 26 test calls.

**Problem.** Rules about artifacts on `Config`; the `<data_dir>` fallback
is the second place a file can come from that `docs/data-files.md` lists
as the disaster-recovery gap.

**Proposed.** `Artifact.read_path(file)` and `Artifact.index_path(warn)`;
the callers (`process/base/reconciler.py` ×2, `reconcile_task.py`,
`cli/list.py`, `cli/_targets.py`, `artifacts/stores/base.py`) reach them
through `cfgs.artifacts_cache.artifact(name, check_sources=False)`. The
two `Config` methods are deleted. The fallbacks and warnings move
verbatim; removing the `<data_dir>` fallback is a separate question, not
proposed.

**Benefit.** `config.py` loses 60 lines that are not about configuration.

**Risk: L.** The reconcilers open their indexes through this path: the
paths returned must be equal.

**Decision.** Whether `Config` keeps one-line `artifact_path` /
`index_path` for the short spelling. Recommended: no (a kept one is a
shim).

### IN11. One artifact row; no second walk in the web (priority 2)

WEB-2. After ART-1. Closes DUP-3.8's artifact-rows bullet.

**Now.** Three shapes of one status row: `cli/_artifact_listing.Row`
(`:46-111`), `cli/list.artifact_rows` (`:113-125`),
`web/api/artifacts.artifacts_data` (`:70-87`). The web calls
`cache.cannot_make(r["name"])` per stale row (`:81`) and again on the
artifact page (`:151`), although `status()` already fills `row["blocked"]`
from the same `cannot_make_steps` walk, which instantiates the generator
class for the artifact and every member and input. `stores_of` /
`readers_of` (`:33-41`) scan every record per row.

**Problem.** The artifacts page does the expensive walk twice and builds
O(n²) `ArtifactRecord`s.

**Proposed.** `Row` to `artifacts/listing.py` (**already planned as dup
DUP-3.8**) with `state` and `cannot_make` read from `blocked`;
`ArtifactCache.compiled_into(name)` and `readers(name)` from one memoised
pass (with ART-1, properties of `Artifact`); `artifact_data` reads the
members' rows from one `status()` call.

**Benefit.** One row shape; the page walks once.

**Risk: L.** The web's JSON and the `cannot_make` text are identical.

**Decision.** None.

### IN12. `Making` for `lux artifact` (priority 3)

CLI-7.

**Now.** `cli/artifact.py:86-92` keeps per-run state as class attributes
set to `()` and read with `getattr` (`:312-314`); `--type` is validated in
more than one method.

**Problem.** A run's state lives on the handler as sentinels.

**Proposed.** `Making(cache, force=False, params=None)` beside `Result` and
`Summary`: `results`, `left`, `unmendable`, `mendable()`, `make_all`,
`from_files`, `indexes`, `summary`; the handler validates `--type` once and
builds one. If IN11 moves `Row` to `artifacts/listing.py`, `Making` goes
with it.

**Benefit.** About 80 lines regrouped; no sentinel attributes.

**Risk: L.** `lux artifact`'s output and exit status are pinned by
`tests/test_artifact_view.py` and `test_artifacts.py`.

**Decision.** None. After ART-1 and IN11.

### IN13. `made_from` and `md5s` declared on `ArtifactGenerator` (priority 3)

ART-5.

**Now.** `ArtifactCache.make` (`artifacts/cache.py:916-922`) reads the
generator's `made_from` and `md5s` with `getattr`; four subclass
`__init__`s exist to set them.

**Problem.** Two attributes every generator may set are declared by none.

**Proposed.** `ArtifactGenerator.__init__` sets `self.made_from = None`,
`self.md5s = {}` beside `left_out`; the four subclass `__init__`s that only
did that go; `make` (on `Artifact` after ART-1) reads the attributes.

**Benefit.** About 20 lines.

**Risk: L.** Manifest entries unchanged.

**Decision.** **BASE CLASS** (two attributes on `ArtifactGenerator`).

### IN14. `Download.record_problems` (priority 3)

ART-6.

**Now.** `artifacts/download.py:56-90`: a module function
`download_problems(record)`; `config_checks.py:370-381` imports and calls
it, though every generator has a `record_problems` hook.

**Problem.** A check outside the hook that exists for it.

**Proposed.** `Download.record_problems` takes the function's body;
`NtPairs` and `TableDownload` call `super()`; `config_checks.py:381` drops
the import.

**Benefit.** About 15 lines; one way a generator's record is checked.

**Risk: L.** `lux config check` may list a download problem under another
heading: the PR shows before and after.

**Decision.** None.

### IN15. `AiResults` uses the configuration's `ArtifactCache` (priority 3)

ART-7.

**Now.** `artifacts/ai.py:410` and `:657` build `ArtifactCache(self.configs)`
to ask about their own artifact; `self.configs.artifacts_cache` is the one
every other caller uses.

**Problem.** A second cache object, reading the manifest again.

**Proposed.** `self.configs.artifacts_cache` at both sites (after ART-1,
`...artifact(self.name)`).

**Benefit.** Two lines; one cache.

**Risk: L.**

**Decision.** None. May be done inside IN18 (same file) if Rob prefers one
PR.

### IN16. `package_path` out of `copied.py` (priority 3)

ART-8.

**Now.** `artifacts/copied.py:71-92`: `package_path` and `PACKAGE`,
re-exported at `artifacts/pairs.py:46` for one test
(`tests/test_pairs.py:467`); a dangling comment at `artifacts/getty.py:57`.

**Problem.** A helper about the package's own files lives in one generator
module and is re-exported from another.

**Proposed.** `package_path` and `PACKAGE` to `process/utils/objects.py`;
the re-export and the test's import change; the comment goes.

**Benefit.** One home.

**Risk: L.**

**Decision.** None.

### IN17. `SheetReader`; the generator owns the tabs (priority 2)

ART-2.

**Now.** `process/sheets.py:111-339` `SheetImport` (229 lines) is three
jobs: the format contract (`describe`, `open`, `close`, `read_rows`,
`made_from`), which the Google, Xlsx and Csv subclasses implement; the
five tabs' parsers (`canonical_pairs`, `parse_fixes`, `parse_replacements`,
`parse_places`) with `write_pairs` / `keep` / `fetch`; and
`GoogleSheetImport.client` / `service_account` (110 lines of credentials).
`SheetArtifact.generate` (`artifacts/sheets.py:94-113`) is a thin wrapper;
the tab-to-file knowledge is split between constants in both modules.

**Problem.** A reader of a file format also knows what the sheet's tabs
mean and how Google authenticates.

**Proposed.** (1) `process/sheets.py` keeps readers: `SheetReader` and
`GoogleSheetReader`, `XlsxSheetReader`, `CsvSheetReader`,
`sheet_reader(cfgs, path)`. (2) The parsers, `keep`, `write_pairs`,
`fetch`'s body and the constants move to `SheetArtifact`; `FIX_FIELDS` is
one definition (`artifacts/stores/record_fixes.py:33`). (3)
`GoogleCredentials(cfgs)` in `process/network/google.py`.

**Benefit.** Three subjects in three places; DUP-3.10's constant note
closed.

**Risk: L.** The five files are byte-identical if the parsers move
unchanged. "Which checker wins" (**already planned as DUP-3.10**'s sheets
bullet) is not decided here.

**Decision.** The generator owns the parsers (recommended: yes); the
credentials class in `process/network/` (recommended: yes).

### IN18. `AiResults`: `LeftOut`, `how()`, the tail functions (priority 2)

ART-3.

**Now.** `artifacts/ai.py:454-495`: `generate` picks dump, full pull or
update by six conditions on `params` and the previous file's `meta`;
`full_pull` / `update` (`:497-622`) carry `state = {"counts", "kept"}`
through `_leave_out` (`:446-450`) with 45-line nested closures. The tail:
`ai_store(configs, name)` (`:841`), `describe` (`:863`), `ai_artifacts` /
`values_for` (`:833, 850`), `at_confidence` / `min_confidence_problems`
(`:813-828`) called identically by both processors.

**Problem.** The mode choice cannot be tested alone; state travels as a
dict; four module functions are methods of classes that exist.

**Proposed.** `LeftOut` (counts, kept, `add`, `meta()`, `stats()`,
`from_meta`); `AiResults.how(previous_meta)` returning `("dump", path)` /
`("full", why)` / `("update", None)`; `AiStore.opened(configs, name)`
classmethod and `AiStore.describe` static; `AiResults.configured(configs)`
and `values_for(configs, uris)` classmethods;
`AiProcessor.at_confidence(values)` and a `minConfidence` check in
`AiProcessor.record_problems`. `records.py:571-578` and `cli/show.py:100`
updated.

**Benefit.** The six conditions get a table-driven test.

**Risk: L.** File and meta unchanged if `LeftOut.meta()` writes the same
two keys.

**Decision.** None. After ART-1.

### IN19. `ParentResolver` (priority 2)

ART-4.

**Now.** `artifacts/places.py:237-326`: `resolver()` opens datacaches and
label indexes, defines `close`, `split`, `find`, `wikidata_tgns`, `resolve`
as closures over eight variables, and returns `(resolve, counts, close)`.

**Problem.** Three closures over shared state are a class; the indexes are
closed by a hand-written try/except calling a function not yet returned.

**Proposed.** `ParentResolver(generator)` in `places.py`: `__init__` opens
nothing; `__enter__` / `__exit__` open and close the label indexes; `find`,
`wikidata_tgns`, `resolve` (memoised) methods; `split` static.

**Benefit.** The resolver can be tested with a fake index; the close is
guaranteed.

**Risk: L.** The `place_parentheticals` table must be equal.

**Decision.** None.

### IN20. `Uris`, inherited by `Config` (priority 2)

CFG-1.

**Now.** `config.py:521-728`: 14 methods, 208 lines (`is_qua`,
`make_qua`, `split_qua`, `split_curie`, `fix_identifier`,
`class_fix_identifier`, `pre_split_fix_uri`, `build_match_index`,
`_finish_split`, `_split_uri_scan`, `split_uri`, `canonicalize`,
`rewrite_uri`, `_canonicalize`), with `match_at_start`, `MATCH_PREFIX`,
`CONTROL_CHARS` (`:18-35`). State: `_match_pairs` (`:212`), `_canon_cache`
(`:218`) and `_class_fixers`, never declared, made by
`self.__dict__.setdefault("_class_fixers", {})` (`:595`).
`tests/test_config_store.py:167-169` resets two of them by hand.

**Problem.** `Config` has two subjects. 29 test files hand-write the qua
and split methods, most without `make_qua`'s parent-type folding.

**Proposed.** `lux_pipeline/uris.py`, `class Uris`: the 14 methods
verbatim, the three module names, `__init__` declaring the three pieces of
state, `rebuild()` (today's `build_match_index`, also clearing
`_canon_cache`). `class Config(Uris)`. `Uris.of(ok_record_types,
parent_record_types, sources=(), other_external_matches=(),
external_uri_rewrites=None)` builds one with no `Config`; the 29 test
files' stubs use it. No call site of the 14 methods changes; no loop line
changes.

**Benefit.** `config.py` has one subject left; tests use the pipeline's key
format.

**Risk: M.** `canonicalize` and `split_uri` run on every record in
reconcile, merge and reidentify. The methods move verbatim and resolve
through one more class in the MRO. A test whose stub skipped the
parent-type folding may see its keys change: the PR lists each.

**Decision.** D4. **BASE CLASS**: `Config` gains a base. May be split in
two PRs (the class; the test stubs).

### IN21. Base-record keys as `Config` attributes (priority 3)

CFG-4.

**Now.** `process_base` (`config.py:516-519`) `setattr`s every key of the
base record; `Config` declares none, so 120 sites read `getattr(cfgs,
"key", default)` on 48 keys, seven restating a default:
`reference_idle_timeout` 60 and `reference_idle_poll` 2
(`reference_manager.py:60-61`), `max_workers` 1 (`_task_manager.py:238`),
`download_verify_ssl` True (`downloader.py:126`), `allow_network` False
(`harvester.py:217`, `web/routers/graph.py:20`), `max_cluster_equivs`
(`reidentifier.py:41`).

**Problem.** A default is written at the call site and again in the
catalogue's prose; nothing makes them agree.

**Proposed.** `Config` class attributes for every `config_schema.BASE` key,
set from the table's `default`; the seven call-site defaults go; other
`getattr(cfgs, "x", None)` reads become `cfgs.x` where a file is otherwise
being edited (no sweep of 120 sites).

**Benefit.** The catalogue is the one place a default is written.

**Risk: L**, if each of the seven defaults equals the catalogue's.

**Decision.** Attributes set from the schema table (recommended), or an
explicit block. After AR9 (which catalogues three of the seven).

### IN22. `Config.__init__` in three named steps (priority 2)

CFG-2 / LDR-3.

**Now.** `config.py:151-316`: 166 lines, twelve ordered steps: the
attribute block; the bootstrap `ConfigCache` built by hand (`:220-239`);
find `system` or `base`; env settings; local overrides; `process_base`;
required settings; `settle_settings`; the validator; the main directory's
records; the sub-config loop; the legacy `caches` default;
`derive_index_artifacts`. The order is load-bearing and nothing names it.
`if configcache: pass else:` (`:221-224`) is left from an older signature.

**Problem.** A reader cannot see where one step ends; a change in the
middle risks the order.

**Proposed.** `read_base(configcache)`, `read_stores(configcache)`,
`settle_caches()`, called in order from `__init__`, which keeps the
attribute block and the bootstrap. Bodies verbatim.

**Benefit.** The three stages have names the docs can use.

**Risk: L.** Configuration reading only.

**Decision.** None. The report's optional second step is IN56.

### IN23. Schema defaults and tables read, not restated (priority 3)

LDR-10.

**Now.** The default map store class path is written in the catalogue,
at `config.py:795` and at `cli/initialize.py:114-116`; `CONFIG_CACHE_CLASS`
restates `CONFIG["datacacheClass"].default` (`config.py:147`); `DIR_KEYS`
is listed three ways (initialize 9 keys, testinstall 7, `SETTINGS` 12 with
`directory=True`); `("internal", "external")` is written at four sites;
`web/api/config.py:123-140` re-derives `Config.instantiate`'s path rule.

**Problem.** A default changed in the catalogue does not change the code.

**Proposed.** `config_schema.DEFAULT_MAP_STORE` read by the catalogue,
`instantiate_map` and initialize; `instantiate_config` reads the
catalogue's default; `DIR_KEYS` from `SETTINGS` (if CLI-1's PR did not);
`config_schema.RECORD_SOURCE_TYPES`; `Config.resolve_path(cfg, key)`
extracted from `instantiate` (`Source.build` after AR5a) and called by the
web.

**Benefit.** About 25 lines; one writer per default.

**Risk: L.** Every default class built must be the same: `lux config
check` on pipeline-configs.

**Decision.** None. After CLI-1 and IN22.

### IN24. `TEMPLATES` built from `required` (priority 3)

LDR-11.

**Now.** `config_schema.py:817-833`: `TEMPLATES` lists, per record type,
the keys a new record starts with, restating each type's `required` keys.

**Problem.** A key made required must be added in two places.

**Proposed.** `template(type)` builds the required keys from
`keys_for(type)`; `TEMPLATES` keeps only the extras.

**Benefit.** One list.

**Risk: L.** `lux config new` and the web's new-record form must produce
the same record (`tests/test_cli_config.py`, `test_web_config.py`).

**Decision.** None.

### IN25. `config_checks`: one `filed(kind)`; generator attributes (priority 3)

LDR-12.

**Now.** `config_checks.py` writes "`cfgs` may be None" nine ways
(`getattr(self.cfgs, kind, None) or {}`), and reads
`ArtifactGenerator` class attributes with `getattr` at `:80, 86-87, 312,
315, 407` because `compiles` and `extra_keys` are not declared on the base.

**Problem.** Sixteen sites of defensive reading in a module whose
framework (`RecordCheck`) is otherwise consistent.

**Proposed.** `RecordCheck.filed(kind)`; `ArtifactGenerator.compiles =
None`, `extra_keys = None`; `downloads()` uses
`self.record.generator_class`.

**Benefit.** About 20 lines.

**Risk: L.** `lux config check` output unchanged.

**Decision.** **BASE CLASS** (two attributes on `ArtifactGenerator`).

### IN26. `ConfigCache.get` reads each file once (priority 3)

LDR-13.

**Now.** `config_store.py:105-115`: `ConfigCache.get` reads a record's
file twice, because `FsCache._read_file`
(`storage/cache/filesystem.py:345-357`) swallows a non-JSON file and the
override has to find out why it got nothing.

**Problem.** Every configuration record is read twice at start; an error
is hidden then rediscovered.

**Proposed.** `FsCache.get` raises `RecordError` for a non-JSON file, as
`read` does; the `ConfigCache.get` override goes.

**Benefit.** One read; the error has one source.

**Risk: L.** A fix: a filesystem *data* cache holding a non-JSON file
would raise where it answered None. SUSPECTED none exists.

**Decision.** Yes, after confirming no configured filesystem data cache
holds a non-JSON file.

### IN27. `runtime.use_env` through `EnvFile.use` (priority 3)

LDR-14.

**Now.** `runtime.py:30-61`: `use_env` repeats half of `EnvFile.use`
(`environment.py`), with `machine_variables()` as a helper.

**Problem.** Two implementations of "put the `.env`'s settings into the
environment", in the security-relevant part of start-up.

**Proposed.** `EnvFile.use(everything=False)`; `runtime.use_env` calls it;
`machine_variables()` goes. The pop-then-set order and the file's ownership
and mode checks do not move.

**Benefit.** One implementation.

**Risk: L.** `tests/test_runtime.py` and `test_env_settings.py` pin the
precedence and the refusals.

**Decision.** None.

### IN28. `InstallationChecks` (priority 2)

CLI-5. After CLI-1.

**Now.** `cli/testinstall.py:113-430`: the handler (318 lines, 21 methods)
is the check runner. `check_pg_tune` (`:341-358`) repeats
`web/api/maintenance.tune_data` (`:30-36`).

**Problem.** The checks can only be run by building a command handler; the
web does so with a fake `Namespace` (IN29).

**Proposed.** `InstallationChecks(cfgs=None, workers=0, spawn=True,
pg_tune=True, on_result=None)` in `cli/testinstall.py` with `run(out=None,
stop_on_fail=True)`; `CommandHandler.process` builds it from `args` with
keywords. `check_pg_tune` and the web's `tune_data` call one function. It
uses CLI-1's `PostgresServer` for the Postgres probe.

**Benefit.** The checks are an object anything can run.

**Risk: L.** `lux testinstall` output unchanged
(`tests/test_testinstall_checks.py`).

**Decision.** None.

### IN29. No fake `Namespace` in the web (priority 2)

WEB-3. **Already planned as DUP-3.6 and DUP-3.8** for the counts and
maintenance resolvers; new here: the current lines and what to call.

**Now.** `web/api/health.py:41` builds `Namespace(skip_workers,
skip_pg_tune, workers=0)` to call `testinstall.CommandHandler(None)
.run_checks`; `web/api/counts.py:33` builds `Namespace(source, cache, map,
index)` for `counts.CommandHandler`'s four resolvers;
`web/api/maintenance.py:61` the same for `pg_maintain.CommandHandler.tables`.

**Problem.** The web depends on three commands' argparse `dest` names,
which nothing checks.

**Proposed.** `api/health.run_health` builds IN28's `InstallationChecks`
with keywords. Counts and maintenance: DUP-3.6's
`TargetsHandler.resolve_targets(values)` on a dict. If DUP-3.6 is not done
first: module functions `counts.sources_for(cfgs, source, map, index)`,
`counts.index_targets(cfgs, which)`, `pg_maintain.cache_tables(cfgs,
source, cache, defaults=None)` that the handlers and the web both call.

**Benefit.** No `argparse` import in `web/api/`.

**Risk: L.** `tests/test_web_security.py`'s 400-before-stream rule must
hold.

**Decision.** With DUP-3.6 (recommended), or the interim functions now.

### IN30. `Uploads` (priority 2)

CLI-3.

**Now.** `cli/upload.py:51-171` (`reads_build`, `upload_names`,
`check_upload` returning a 4-tuple, `build_check`) and
`process/base/uploader.py:135-148, 660-690` (`uploader_class`,
`make_uploader`, `idmap_backups`, `backup_reminder`) all take `(cfgs,
name)`; `after` is read in three places (`upload.py:166`,
`cli/_steps.py:72-73`, `cli/update.py:161-169`). `lux build` runs
`build_check` as a subprocess and `tests/test_idmap_backup.py` imports it
from the CLI module.

**Problem.** The set of upload records has no object; a library rule (the
idmap must be backed up before a build) lives in a command.

**Proposed.** `Uploads(cfgs)` in `process/base/uploader.py`: `names()`,
`select(which=None, all=False)`, `after(step)`, `idmap_backups()`,
`backup_reminder(map_name)`, `reads_build(name)`, `uploader(name,
params)`, `check(name) -> UploadCheck` (a dataclass: `problem`, `stale`,
`dest`, `current`), `build_check(phases) -> (errors, warnings)`.
`list_lines`, `check_lines`, `summary_line` stay in the handler.

**Benefit.** One reader of `after`; the build check importable from
`process/`.

**Risk: L.** The idmap backup's refusal rule moves verbatim.

**Decision.** The name `Uploads`.

### IN31. `ReferenceGraph.update_problems` (priority 2)

CLI-6.

**Now.** `cli/update.py:83, 99`: `QLEVER_MISSING = "qlever is not on PATH"`
and `if answers and msg.startswith(QLEVER_MISSING)` over
`ReferenceGraph.check()`'s messages.

**Problem.** A reworded message makes every update refuse on a machine
whose QLever server runs elsewhere.

**Proposed.** `ReferenceGraph.update_problems()` in
`storage/qlever/refgraph.py`, with the "it answers, so the binary is not
needed" rule inside; `check_ready` keeps the token check and the raise; the
CLI constant goes.

**Benefit.** No matching on another class's text.

**Risk: L.** When `lux update` refuses is pinned by
`tests/test_cli_update.py`.

**Decision.** None.

### IN32. `pg_maintain`: expiry scope, token date, formatters (priority 2)

CLI-4. Its probes (`_has`, seven calls; `callable(getattr(idmap, ...))` at
`:217, :235`) are INF-1's (approved: `isinstance(PostgresStorage)`).

**Now.** `cli/pg_maintain.py`: `expiry_scope` (`:228-246`) assembles
`expire_yuids`' keyword arguments from `--namespace` and the record's
`keepMissing`; `keep_missing` is read with a default (`:243`) after the
type is certain; `token_date` (`:356-360`) parses the update-token format;
`_elapsed` is a third duration formatter.

**Problem.** Facts about the idmap (its expiry scope, its token format)
are in a command.

**Proposed.** `PostgresIdMap.expiry_scope(namespaces=None) -> dict`;
`AbstractIdmap.token_date(token)` static beside `update_token_path`;
`_elapsed` replaced by `timing_report.fmt_duration` if the format is the
same (SUSPECTED; `tests/test_cli_pg_maintain.py` pins `_elapsed` three
times). With IN41 the expiry calls go through `YuidExpiry`.

**Benefit.** About 60 lines out of the command.

**Risk: L.** Maintenance only. The scope handed to expiry must be equal.

**Decision.** None. The single byte formatter is IN59.

### IN33. The web server does not import Rich (priority 3)

CLI-10.

**Now.** `cli/list.py:13-16` imports Rich at module level;
`web/api/config.py:24` imports `source_rows` from it.

**Problem.** The web server imports a console library; CLAUDE.md keeps
`rich` out of everything but `cli/`'s views.

**Proposed.** **Lands in DUP-3.7's Rich-tables item**: the four `*_rows`
functions are data and move out of `cli/list.py` (`Row` to
`artifacts/listing.py` with IN11; source rows to `ConfigRecords` or
`Config`, SUSPECTED which). The web imports the data function.

**Benefit.** `web/` imports no `rich`.

**Risk: L.**

**Decision.** With DUP-3.7 (recommended); no separate PR unless DUP-3.7 is not
scheduled.

### IN34. The web's counts do not import `cli/counts.py` (priority 3)

CLI-11.

**Now.** `web/api/counts.py:48-61` imports eight functions from
`cli/counts.py`, one private (`_fmt`).

**Problem.** Library logic in a command module, reached by the web.

**Proposed.** **Lands in DUP-3.6 / DUP-3.8** ("counts on DUP-3.6's `Target`"): the
counting moves onto `Target`; `cli/counts.py` and `web/api/counts.py` both
read it. Nothing new but the list of eight.

**Benefit.** Counts have one data shape.

**Risk: L.**

**Decision.** With DUP-3.6 (recommended); no separate PR.

### IN35. `records.py`: `Ref` methods, `sample`, `identity_graph` (priority 2)

REC-1.

**Now.** `records.resolve`, `record_types`, `record_keys` (`:103-192`) take
`cfgs` and a `Ref` or make one. `records.sample` (`:657-692`) reaches into
a Postgres cache's `iterating_conn` to roll it back (`:687`), with nine
lines of docstring about that cache's internals. `records.identity_graph`
(`:711`) imports `cli.viz.graph_data`: library importing a command.
`group_of` (`:73`) is `Config.source_group` (DUP-3.4).

**Problem.** Functions that are methods of a dataclass that exists; a
library module that knows one cache's connection handling and imports
`cli/`.

**Proposed.** `Ref.resolve(cfgs, text, source=None)` (classmethod),
`Ref.record_keys(cfgs, group, rectype)`, `Ref.types(cfgs)`;
`AbstractCache.sample(n, typ=None, since=None)` with the Postgres cache
overriding to end its own iteration; `cli/viz.graph_data`'s replay as the
body of `records.identity_graph`; `Reconciler.enable_debug(store=False)`
(`process/reconciler.py` holds `debug` / `debug_graph` already); `lux viz`
keeps `render`.

**Benefit.** `records.py` imports nothing from `cli/`.

**Risk: L.** Reads only.

**Decision.** **BASE CLASS**: `AbstractCache.sample`. After INF-1 and
AR5a.

### IN36. The record lookup written once (priority 2)

WEB-1. **Already planned as DUP-3.8** ("replay and journey text on
`records.Journey`"); new here: the list.

**Now.** `cli/show.py:168-180` `prepare` and `web/api/records.py:43-57`
`_build_for` are the same "which sources a lookup needs" rule; the
stage-row switch (`show.py:216-217`, `api/records.py:125-129`) and the
validation loop (`:224`, `:138-139`) are written twice; the web imports
`show.subsidiary_text`, `show.change_text`, `SAMPLE_CACHES`
(`api/records.py:19-20, 106-107, 152`); the fixes / pairs / judgments /
rules text is built in `show.py:83-110` and again in `api/records.py:97-103`
(the rule text differs). `api/records.stage_row` re-runs the whole journey
to get one stage.

**Problem.** Two copies that have begun to differ; the web imports a
command.

**Proposed.** On `records.Journey`: `needed_sources()`, `rows_of(stage)`,
`validate(stage)`, `subsidiary_text`, `change_text`, the per-store text
lines; `SAMPLE_CACHES` beside `sample`.

**Benefit.** `lux show` and the web page cannot disagree.

**Risk: L.** Reads; `lux show`'s text moves verbatim. The web's rule text
changes to `lux show`'s where they differ today: a visible fix, listed in
the PR.

**Decision.** Which rule text is right where they differ (recommended:
`lux show`'s). After IN35.

### IN37. The web's config area: one `ConfigRecords` a request (priority 3)

WEB-4.

**Now.** `web/api/config.py` and `routers/config.py` build
`ConfigRecords(cfgs)` 14 times; `config_index` reads every record twice;
`resolve_path` re-derives `Config`'s path rule. The web record page 404s
on a derived index key and omits `local_problems()`, both of which `lux
config` handles (`show_derived`, `do_check`).

**Problem.** Repeated reads, and a behaviour gap between the page and the
command.

**Proposed.** `ConfigRecords.rows()` carries `data`;
`config_store.parse_json(text) -> (data, error)` with line and column, used
by `cli/config.CommandHandler.parse` and the web; `routers/config.py`
builds `ConfigRecords(cfgs)` once per request; `resolve_path` calls IN23's
`Config.resolve_path`. Two fixes: the page shows a derived index key and
lists `local_problems()`.

**Benefit.** About 50 lines; the page shows what the command shows.

**Risk: L.** Every write route still goes through `actions.record`
(`tests/test_web_security.py`).

**Decision.** The two fixes (recommended: yes).

### IN38. `Runner`: one child environment, one refusal (priority 3)

WEB-5. **Duplicate of SEC4 and SEC26 (security fragment); not implemented
separately.** SEC4's `Runner.check_tail` replaces both `FORBIDDEN` loops
with one check; SEC26 edits `Runner.env`, `dry_run` and `child_env`
together. What is left of this item after those two (that `dry_run` calls
`self.env(None)`) is one line, made in SEC26's PR or in STRUCT-A2b.

**Now.** `web/runner.py:89-105, 161-169`: inside `Runner`, the child
environment is built twice (`dry_run` rebuilds what `env` makes) and the
`FORBIDDEN` loop is written twice (`:89-91`, `:161-163`).

**Problem.** A security-relevant rule (which options the web may not pass;
which variables the child must not inherit) with two copies.

**Proposed.** `Runner.dry_run` calls `self.env(None)`; one
`refuse_forbidden(tail)` for both sites.

**Benefit.** One copy of each rule.

**Risk: L.**

**Decision.** None of its own. Recommended: SEC4 and SEC26 do it (SEC4 is
priority 1 and a fix; this is a tidy of the same lines). If neither is
approved, it lands in STRUCT-A2b (`DetachedRun`), about 15
minutes there.

### IN39. Server state on `AppState` (priority 3)

WEB-6.

**Now.** `web/app.py:123-265`: `create_app` is 143 lines; server state is
split over `app.state.lux` and six other attributes (`csrf`, `version`,
`flashes`, `nav`, `templates`, `runner`).

**Problem.** Two places to look for the server's state.

**Proposed.** `csrf`, `version`, `flashes`, `nav` on `AppState` with
`flash()` / `take_flash()` holding `FLASH_LIMIT`; `templates` and `runner`
stay on `app.state` (five tests patch them). The closures in `create_app`
stay (the FastAPI idiom).

**Benefit.** About 30 lines; flashes have methods.

**Risk: L.** CSRF handling must not change (`tests/test_web_security.py`,
`test_web_app.py:45`).

**Decision.** Optional; recommended: yes, low value, do when `web/app.py`
is next edited.

### IN40. `lux build --dry-run` from the web is not an action (priority 3)

WEB-7.

**Now.** Every write or start route records through `actions.record`
except the two that start `lux build --dry-run`
(`web/api/commands.py:173-178`, `web/routers/commands.py:93-98`). Also:
`routers/counts.py:27` and `maintenance.py:30` record before a 409 can
refuse.

**Problem.** CLAUDE.md says anything a page changes goes through
`actions.record`; a dry run changes nothing, but the exception is not
written down.

**Proposed.** Either record the dry run, or say in `docs/web.md`'s Actions
paragraph that a dry run is not an action because it changes nothing.

**Benefit.** The rule and its one exception agree.

**Risk: L.**

**Decision.** Recommended: **don't record it**; the docs sentence only.
The record-before-409 ordering is cosmetic; leave.

### IN41. `YuidExpiry` (priority 2)

STO-1. After STO-2.

**Now.** `storage/idmap/postgres.py:867-1130`: the retention window as
nine methods (`expiry_token`, `missing_member_summary`, `missing_summary`,
`expiry_report`, `expiry_prefixes`, `_like_any`, `_expiry_filters`,
`expire_yuids`, `_delete_empty`). `_expiry_filters(only, keep)` (`:989`)
returns two closures; `expiry_report` (`:898`) calls it twice and passes
four closures into an inner function; `expire_yuids(dry_run=True)` counts
a second way; the `_changes_members` decorator finds `dry_run` by method
name and argument position (`:81-82`). Only `cli/pg_maintain.py` calls any
of it.

**Problem.** One operation's state (cutoff, scope, compiled patterns)
passed as closures; a decorator with a special case for one method's
argument.

**Proposed.** `IdMap.expiry(cutoff, only=(), keep=()) -> YuidExpiry`
holding the map, cutoff and patterns, with the two filter fragments as
methods; `report()`, `count()`, `run(chunk=1000)` (which calls
`_members_changing()` itself, so the decorator's special case goes).
`expiry_token` and `expiry_prefixes` stay on `IdMap`.

**Benefit.** The only code that deletes YUIDs is one class, readable top
to bottom.

**Risk: L.** Maintenance only. The SQL and the batch loop move verbatim;
the statements executed must be equal byte for byte.

**Decision.** `missing_summary` / `missing_member_summary` (tests only):
move with the class (recommended) or delete.

### IN42. The subsidiary idmap's copies (priority 2)

STO-3. After STO-2 (same `_prepare` / `_run`).

**Now.** `storage/idmap/subsidiary.py`: 48 methods; seven copy a parent
body with changes (`_prepare`, `_absorb_many` ×2, `_local_yuids`, `remint`
×2, `set`, `clear`, `optimize`; 59 lines). `ON CONFLICT (yuid) DO NOTHING`
is written six times across the two files (`postgres.py:604, 760, 840,
1157`; `subsidiary.py:436, 771`); a four-line hydrate prologue opens seven
writes.

**Problem.** A fix to the parent's SQL has to be made again in the child.

**Proposed.** (a) `IdMap._prepare` formats `self.PREPARED` with
`self._statement_names()`; the subsidiary extends the table and loses its
`_prepare` and `shutdown`. (b) `IdMap._register(ivalues, token=None)` for
the six INSERTs. (c) `IdMap._any(sql, keys, chunk)` for the `WHERE col =
ANY(%s)` batch loop. (e) `clear` / `optimize` through DUP-3.12's
`_tables()`. (f) the subsidiary's `_before_write(key, typ) -> (ckey, ikey,
old)` for the seven prologues. (The report's (d) is IN57.)

**Benefit.** About 80 lines removed; one registry INSERT.

**Risk: M.** `idmap_sam` runs as a plain map today, so the subsidiary is
not exercised by a build; the parent's SQL text must not change, `mint`
above all.

**Decision.** None.

### IN43. `_remember` and `_forget` for the idmap's memory cache (priority 3)

STO-9.

**Now.** `storage/idmap/postgres.py`: `if self.memory_cache_enabled:` at
twelve write sites.

**Problem.** The same guard and two-line body twelve times; a new write
path can forget it and leave a stale entry.

**Proposed.** `IdMap._remember(ikey, value)` and `_forget(*ikeys)`, each
holding the guard; the twelve sites call them. Read-side hits stay inline
(the hot loop).

**Benefit.** One place that knows the memory cache is optional.

**Risk: L.** Writes only; lookups unchanged.

**Decision.** None. May share a PR with IN42 if Rob prefers.

### IN44. The catalogue on `PostgresStorage` (priority 2)

STO-4. Beyond DUP-3.12.

**Now.** A table's columns are read from `pg_attribute`
(`storage/postgres/base.py:420, 565`) and from `information_schema`
(`storage/cache/postgres.py:505, 534, 1243`); its indexes five ways
(`base.py:577`, `idmap/postgres.py:199, 1261`, `cache/postgres.py:1256`,
`pg_tune.py:282`); ten streaming cursors are named by the caller in two
conventions (`f"{time.time()}"...` and `id(self) & 0xffff`, which also
names the PREPARE statements); "take the connection again" is written
three times (`cache/postgres.py:305-306, 318-321, 1084-1085`).

**Problem.** The same catalogue question answered by different SQL in
different classes.

**Proposed.** On `PostgresStorage`, each taking a cursor:
`table_columns(cur, table) -> [(name, type, width)]`, `table_indexes(cur,
table) -> [(name, definition, is_primary, bytes)]`, `_streaming(prefix,
itersize)` naming the cursor itself; `PooledCache._conn()`.

**Benefit.** About 60 lines removed; one answer per question.

**Risk: L.** Hot-path SQL unchanged; these are start-up and maintenance
reads.

**Decision.** **BASE CLASS** (`PostgresStorage` additions). The row
estimate is IN58.

### IN45. `PooledCache._cursor()` and `_stream()` (priority 3)

STO-5.

**Now.** `storage/cache/postgres.py:309-336`: `_cursor(internal=True,
iter=False, size=0)`; about 30 calls, none in the default mode.

**Problem.** Two different things (a plain cursor on the write connection;
a named cursor on the iterating connection) behind one signature whose
default nobody uses.

**Proposed.** `_cursor()` (plain, write connection) and `_stream(size=0)`
(named, iterating connection); the unused mode goes.

**Benefit.** A call site says which connection it uses.

**Risk: L.** Each call maps to exactly one of the two.

**Decision.** None. After DUP-3.12's iterators and IN44.

### IN46. `PooledCache.set`'s non-overwrite branch (priority 3)

STO-10.

**Now.** `storage/cache/postgres.py:951-975`: `set` has a branch for a
cache configured `"overwrite": false`. No live cache record sets it.

**Problem.** 25 lines on the write path with no live user.

**Proposed.** Retire the branch and the `overwrite` key (a
pipeline-configs companion only if a record names it: none does).

**Benefit.** `set` has one path.

**Risk: L**, if nothing sets it.

**Decision.** Recommended: **don't, yet**. Memory records `--no-overwrite`
on load as deferred by Rob, not dropped; the branch is what that option
would use. Decide the option first.

### IN47. `storage/lmdb`: the header, `merge_index`, `build_store` (priority 3)

STO-11.

**Now.** `storage/lmdb/base.py:1-38` is a changelog as a module header;
`merge_index` (`index.py:126`) and `build_store` (`distribution.py:218`)
are module functions over an `IndexRuns` / `StoreRuns`.

**Problem.** The header describes history, not the module; two functions
are methods of classes that exist.

**Proposed.** A docstring of what the module holds; `IndexRuns.merge_into`
and `StoreRuns.build` (four call sites). The write half of `Lmdb` stays
(left for `yuid_personname`, Rob).

**Benefit.** Small.

**Risk: L.** The files written are equal.

**Decision.** **Lands in STRUCT-G1** (`KeyFormat`, same files);
no separate PR.

### IN48. `IdMap.index_names` for `pg_tune` (priority 3)

STO-12.

**Now.** `storage/postgres/pg_tune.py:657-667`:
`Tuning.assumed_idmap_indexes` regex-parses `IdMap.INDEXES`' SQL for the
index names.

**Problem.** One class parsing another's SQL text for names the other
could give.

**Proposed.** `IdMap.index_names(table)` classmethod; `pg_tune` calls it.

**Benefit.** No regex over SQL.

**Risk: L.** `lux pg-tune --no-db` output equal (`tests/test_pg_tune.py`).

**Decision.** None. Not worth a PR alone: do with IN44.

### IN49. `load_export` removed (priority 2)

LDR-2.

**Now.** `process/base/loader.py:1343-1366` opens
`<dumps_dir>/harvested/export_<name>.jsonl.gz` by hand, unsliced, with its
own progress; `override_file` (`:1150-1155`) and `prepare` carry its mode;
`process/tasks/load_task.py:121-125` runs it on worker 0 only. The DSL
reads the same shape as `lines.gz/tabjson`. The live configuration has
`export` entries for aat, gbif, tgn, ulan and no `harvested` path, so this
runs only for `lux load --type export` on a source with no entry, or
`--file` with a file the sniffer cannot place.

**Problem.** A second walk of one format, with its own mode in three
places.

**Proposed.** (a) Delete it and the three mode sites; `lux load --type
export` with no entry logs "No configured file" (already at `prepare`); an
unplaceable `--file` needs `--file-type`. Or (b) synthesise a DSL entry
(changes how a line that is exactly `{"data": ...}` is read).

**Benefit.** About 45 lines; every load goes through the DSL.

**Risk: L.** A fix: that one invocation loads nothing where it read a file
by convention.

**Decision.** (a), recommended. **BASE CLASS**: `Loader` loses a method.

### IN50. `Loader.child_name` (priority 3)

LDR-4.

**Now.** `process/base/loader.py:633-657, 757-769, 789-806`: "the name of a
child" (a `Pointer`, a path, or a file object) is worked out four times.

**Problem.** Four copies of one switch.

**Proposed.** `Loader.child_name(child)` returning the name or None; the
four sites call it.

**Benefit.** About 20 lines.

**Risk: L.** Identifiers derived from a child's name must be equal.

**Decision.** None. Not beside STRUCT-D1 (same class).

### IN51. `_ensure_dsl` and its guards (priority 3)

LDR-6.

**Now.** `process/base/loader.py:237-298`: `_ensure_dsl`, the
`hasattr(self, "total" / "out_cache" / "step_functions")` guards
(`:246-249, 297`), `getattr(self, "config", None)` (`:241`) and
`getattr(self, "_identifier_rule", None)` (`:675`) exist for the
unconfigured ashmol and mds loaders, which do not call `Loader.__init__`.

**Problem.** The base class defends against two subclasses nothing
configures.

**Proposed.** When ashmol and mds are deleted or fixed
(`docs/reviews/outstanding.md`, CP-11), remove `_ensure_dsl` and the
guards.

**Benefit.** The loader's set-up reads straight.

**Risk: L.** None once the two loaders are gone or call `__init__`.

**Decision.** **Lands with the ashmol / mds decision**,
CP-11 in `docs/reviews/outstanding.md` (delete, or fix). Until then: don't.

### IN52. One hook signature for `post_process_*` (priority 3)

LDR-7.

**Now.** `process/base/loader.py:897-936`: `post_process_json` and
`post_process_other` may be defined with one argument or two; the loader
decides per instance by `inspect.signature` (`:902, :924`) and wraps.

**Problem.** A hook contract discovered by reflection.

**Proposed.** Every override takes `(data, identifier=None)` (four one-line
edits: wikipedia, lc, wikimedia, orcid); the two wrappers go;
`docs/loader-dsl.md:496-497` states one form.

**Benefit.** The contract is the signature.

**Risk: L.** The four loaders' records must be equal.

**Decision.** **BASE CLASS** (a hook contract): one signature
(recommended: yes).

### IN53. One registry of containers and formats (priority 3)

LDR-8.

**Now.** `process/base/loader.py:216-219, 275-294`: a container is
registered twice (`step_functions` and `extra_containers`);
`:1058-1080`: `remaining` is passed to 13 iterators as a "count here"
flag. `progress.py:888-890` (`Sliced`'s docstring, "nothing here divides")
contradicts `Loader._per_slice`.

**Problem.** A subclass adding a container edits two tables; a parameter
named for one thing is used as a boolean.

**Proposed.** `step_functions` as two dicts (`containers`, `formats`), so
`extra_containers` goes and a subclass registers once (five source loaders
edit one line each); `process_step` passes `count=len(steps) == 2`; the
`Sliced` docstring sentence corrected.

**Benefit.** About 30 lines; one registration.

**Risk: L.** Progress totals and the records loaded must be equal.

**Decision.** **BASE CLASS** (`Loader`'s registry).

### IN54. Dead `in_url`, `in_path` (priority 3)

LDR-9.

**Now.** `process/base/loader.py:229-230` sets `self.in_url` and
`self.in_path`; nothing in the configured sources reads them (the
unconfigured ashmol / mds loaders may).

**Problem.** Dead attributes.

**Proposed.** Remove them, with IN51.

**Benefit.** Two lines.

**Risk: L.**

**Decision.** With IN51, when ashmol and mds are settled.

### IN55. `sniff.py` after D2 (priority 3)

LDR-15.

**Now.** `process/utils/sniff.py:195-218`: `sniff_container`'s file half
serves only tests; `:621-636`: an `except` block written twice; `:81`:
`Sniffed.evidence` is a dict of four fixed keys.

**Problem.** Left-overs of D2's move (the structure review's D2, #695).

**Proposed.** `DirectorySniffer.kind(path)` classmethod replaces
`sniff_container`'s directory half; the file half goes (tests assert
`sniff_spec(...).spec`); one `MembersSniffer.run` carries the except
block; `Sniffed.evidence` becomes four optional fields
(`cli/guess_dump_type.py` prints them).

**Benefit.** About 30 lines.

**Risk: L.** `sniff_spec` and `discover_input_files` results unchanged.

**Decision.** None.

### IN56. The main configuration directory as a store record (priority 3)

CFG-2's optional second step.

**Now.** `config.py:220-239` builds the bootstrap `ConfigCache` by hand,
for a store not in `subconfig_stores`, so `ConfigRecords.cache(None)`,
`stores()` and `store_label` special-case the main directory
(`config_store.py:224-227`).

**Problem.** One store is not a store record; three methods carry a `None`
case.

**Proposed.** The main directory as a store record built by
`instantiate_config`.

**Benefit.** The `None` case goes.

**Risk: L.** It changes `record_origins[...]["store"]` from None to a key
for every main-directory record, which `lux config list` and the web page
print.

**Decision.** Recommended: **don't**. A visible change to every record's
listing to remove three small special cases.

### IN57. `IdMap.set` returns `(old, moved)` (priority 3)

STO-3(d).

**Now.** The subsidiary's `set` re-runs the SELECT that `_set_once` already
does and discards (`subsidiary.py:806-811` against `postgres.py:665-666`),
to log what moved.

**Problem.** One extra query per subsidiary `set`.

**Proposed.** `_set_once` returns `(old, moved)` and `set` returns it; the
subsidiary logs from it and drops its SELECT.

**Benefit.** One query fewer on a path no build runs (`idmap_sam` is a
plain map today).

**Risk: M.** A public method's return value changes on the map every
phase writes through.

**Decision.** Recommended: **don't**. Revisit when the subsidiary runs in
a build. **BASE CLASS** if done.

### IN58. One row estimate for caches and maps (priority 3)

STO-4, the part not in IN44.

**Now.** A row estimate is computed two ways:
`storage/idmap/postgres.py:575-584` (parameterised, with a fallback) and
`storage/cache/postgres.py:479-487` (the table name interpolated into the
SQL, a bare `except:`).

**Problem.** Two formulas; one builds SQL by interpolation.

**Proposed.** `PostgresStorage.row_estimate(tables)` in the idmap's form,
used by `IdMap.__len__` and `PooledCache.len_estimate`.

**Benefit.** One formula.

**Risk: L.** The cache's estimate changes, and `lux counts` and progress
totals print it.

**Decision.** Recommended: **don't** change the formula. Do the safe half
inside IN44: pass the table name as a parameter and narrow the `except`,
keeping the cache's formula. (The interpolated name is a configured
`StoreName`, checked at load; cross-reference `security.md` if it
lists it.)

### IN59. One byte formatter for the CLI and the web (priority 3)

CLI-4, the part not in IN32.

**Now.** `cli/pg_maintain.py:416` `_fmt` (1024-based) and
`web/api/maintenance.py`'s use of `io.size_text` (10⁹-based) print
different units for one bloat report.

**Problem.** The same number reads differently in two places.

**Proposed.** One formatter in `process/utils/io.py` with the finer units,
read by both.

**Benefit.** One unit.

**Risk: L.** A visible change to one of the two outputs.

**Decision.** Recommended: **don't**, unless Rob wants the units aligned;
if so, say which output changes (recommended then: the web's, to 1024).

### IN60. `lux update --step` as a command of its own (priority 3)

CLI-6's note.

**Now.** `cli/update.py`: `--step` turns `lux update` into a different
command (`process` → `process_step`) that runs one of the update's own
steps in its own process. Documented and tested (#633).

**Problem.** A second command hidden behind a mode flag.

**Proposed.** A separate `lux update-step` command, or one handler per
step.

**Benefit.** One command, one behaviour.

**Risk: L.** It changes what an update's run records name, and the argv
`lux update` builds.

**Decision.** Recommended: **don't**. Leave as is.

---

## Every decision, in one list

| # | Decision | Recommended |
|---|---|---|
| D1 | `Source`: dict subclass, wrapper, or leave; its module | `class Source(dict)` in `config.py` |
| D2 | Workers build every source, or lazily | keep; measure in AR5a |
| D3 | `strict` on `AbstractIdmap.get_multi` (IN2); `SnapshotIdMap` an `AbstractIdmap` (AR8) | yes to both |
| D4 | `Uris`: inherited by `Config`, held object with four loop lines edited, or leave | inherited; the rename later, if at all |
| D5 | `lux_pipeline/__init__.py` | yes, unless a second distribution installs into the package |
| D6 | End-to-end test in process plus one child step, or a subprocess build | in process plus one child |
| D7 | Catalogue stays open; `SourceCheck` warns; `master` alias and `tester` row go | yes to all |
| D9 | Readiness in `--dry-run`, or a new `--check` | `lux build --check` |
| AR1 | `delete_empty_yuids` declared on `AbstractIdmap` | yes |
| AR5b | Tests set the merged reconciler on `cfgs`, not on a mapper | yes |
| AR7 | Before or after DUP-3.11's `RecordPhaseManager` | before |
| AR13 | Does `lux initialize --samples` stay | ask; parts 1 to 3 do not wait |
| AR14 | A build checks only the artifacts its phases read | don't; one docs sentence |
| AR15 | A `Phase` registry | don't |
| AR16 | `AbstractReferenceQueue` | not now |
| AR17 | Lazy source building | don't |
| AR18 | `all_configs` as an attribute only | not now |
| AR19 | Update export through the build's code | with DUP-4.4 / STRUCT-C2 |
| IN1 | `Mapper.extract_index_data` removed | yes |
| IN3 | `portable_registry` class attribute | yes |
| IN10 | `Config.artifact_path` kept as a property | no |
| IN17 | The generator owns the sheet's parsers; credentials in `process/network/` | yes |
| IN21 | Attributes set from the schema table, or an explicit block | from the table |
| IN26 | `FsCache.get` raises for a non-JSON file | yes, after the check |
| IN29 | With DUP-3.6, or interim functions now | with DUP-3.6 |
| IN30 | The name `Uploads` | yes |
| IN33, IN34 | With DUP-3.7 / DUP-3.6 | yes |
| IN36 | Which rule text, where `lux show` and the web differ | `lux show`'s |
| IN37 | The web page shows derived index keys and local problems | yes |
| IN38 | In SEC4 / SEC26 (its duplicates), or STRUCT-A2b | SEC4 and SEC26 |
| IN39 | Server state on `AppState` | yes, when `web/app.py` is next edited |
| IN40 | Record a web dry run as an action | no; a docs sentence |
| IN41 | `missing_summary` / `missing_member_summary` | move with the class |
| IN46 | Retire `set`'s non-overwrite branch | not yet |
| IN47 | In STRUCT-G1 | yes |
| IN49 | `load_export`: delete, or a DSL entry | delete |
| IN51, IN54 | With the ashmol / mds decision | yes |
| IN52 | One hook signature `(data, identifier=None)` | yes |
| IN56 | Main directory as a store record | don't |
| IN57 | `set` returns `(old, moved)` | don't |
| IN58 | The cache takes the idmap's estimate formula | don't; parameterise only |
| IN59 | One byte formatter | don't |
| IN60 | `update --step` as its own command | don't |

## Looked at: no finding

- **`QleverStorage` and `PostgresStorage` sharing a base.** They share
  nothing; QLever is not a backup kind.
- **`AbstractCache`'s interface.** Complete: every method called on a
  cache outside `storage/` is declared.
- **The artifact dependency graph and staleness.** Declared in the records
  and computed from them (`artifacts/cache.py:360-547`).
- **Observability.** One logger, one status protocol, one record; a worker
  failure reaches the driver, the record and the exit status under all
  three engines. AR10 is the one gap.
- **Packaging beyond AR11.** `requires-python`, `python -P`, `rich` as a
  hard dependency, `requirements.txt` pinned equal by a test: consistent.
- **Confirmed as fine by the infrastructure review:** `log.py`,
  `progress.py` after A2a (#692), `cli/_timing_view.py` (CLI-12),
  `config_schema.py` as data, `config_checks.py`'s `RecordCheck` framework,
  `pg_tune.py`'s classes, `environment.py` after A3 (#693), the web areas as data
  functions.

## Not verified

- Nothing was run. AR3's runtime and the list of globals the `Cleaner` and
  QLever mapper need on the fixture are estimates.
- arch-q8 blocker 5 as corrected (an `AttributeError`, not a `KeyError`):
  read, not run.
- IN2's SUSPECTED consequence (a snapshot answering None for a failed
  strict lookup): no path was found that asks a snapshot strictly today.
- The cost of `instantiate_all` per worker (D2): not measured.
- `lux config check` on pipeline-configs after AR9's new warning: not run
  (the reviewer's run, 75 records and 0 warnings, predates it).
- The Low findings (priority 3 `IN` items) were not re-read line by line;
  their lines are the reviewers'. The H and M findings and every `AR` item
  were re-read. Test-file lists name files, not cases.
- What exactly the four approved PRs change. STO-2 (#701) and CLI-1 (#702)
  are merged, as are ART-1 (#703) and INF-1 (#704); all four can be read on
  `main`. This fragment was written before any of them existed and
  was not re-read against #701 or #702. IN2 to IN8, IN9 to IN16, IN23,
  IN28, IN29, IN32 and IN41 to IN43 each start by confirming it.
- The review worktree (`wtreview`) may not have survived the reboot that
  cleared `/private/tmp`; line numbers here were read before it.
