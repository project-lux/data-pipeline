# To do: testing

Tests, fixtures and comparisons still owed (including the full-size comparisons run on databox_dev).

9 entries, most urgent first: Rob's "high priority", then the source's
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

### P0. The merge comparison

- **Ids:** `P0`, `P0a`, `P0b` (assessment structure)
- **Status:** Awaiting Rob's decision: (1) where P0b lives: `~/lux/restore-test/mergecmp.py` beside the other comparison scripts, or a `lux` command; (2) the stand-in merged cache, or a scratch merged cache named by a local override and dumped with `lux export`. Recommended: `~/lux/restore-test/mergecmp.py`; the stand-in; yes.
- **Priority:** 1
- **Source says it needs:** P0a: nothing. P0b: after P0a merged, and Rob's answer. Every merge move (P4, P5, P7, M8, M24, M25, M29) waits on P0b.

**On main (checked 2027-01-02).** The bug fixes this item says would be measured with P0b (BUG1, BUG5, BUG19, BUG20, BUG22, BUG25, BUG26) have all merged since without it (#713, #726, #734, #738, #741, #743). P0 is still the check every remaining merge move needs.

**Now.** There is a comparison for mapping (`mapcmp2.py`), for loading
(`loadcmp2.py`), for reconcile (assertion files against run-to-run noise) and
for identify (`day8.sh`). There is none for merge. The merge tests
(`tests/test_merge_common_dedup.py`, `test_merge_person.py`,
`test_merge_batch.py`, `test_determinism_fixes.py`, `test_reidentifier_*.py`)
pin particular behaviours on small hand-made records; no test takes a
cluster through `MergeHandler.merge`, the `Reidentifier` and
`Cleaner.transform` and compares the whole record. No test covers
`Cleaner.process_names` at all.

**Problem.** P4-P7 and M8 move code that every merged record passes through.
Without a comparison the only check is a full build and the build-churn
measurement, which takes a day and says "something changed", not what.

**Proposed.** Two parts.

- **P0a, in the repository.** `tests/test_merge_golden.py` and
  `tests/data/merge_golden/`: about forty hand-built clusters (two to five
  member records each, as recordcache rows), one or more per class and per
  branch P4-P7 and M8 touch, with the expected merged record stored as
  sorted-key JSON. The test builds a real `Config` with
  `tests/webui_fixtures.make_configs(tmp_path, instantiate=True)`, a stub
  idmap (as `tests/test_merge_batch.py`), and runs each cluster through
  `MergeHandler.merge` -> `Reidentifier.reidentify` -> `Cleaner.transform`,
  the order `merge_slice` uses. The expected files are written once from
  `main` by the test's own `--update` switch (an environment variable, as
  `tests/command_specs.json` is regenerated) and reviewed by hand in the PR.
  The cases come from the guards themselves: a member with no `id`, with
  `id: None`, a string where a dict is expected, a `dimension` with no
  `unit`, a BC timespan on each side, a `defined_by` that is JSON but not a
  `FeatureCollection`, and so on. The tasks list them per item.
- **P0b, on databox_dev.** `~/lux/restore-test/mergecmp.py`, beside
  `mapcmp2.py` and run the same way (a code tree on `PYTHONPATH`, output to a
  directory, two directories diffed). For a fixed list of record
  identifiers per internal source and a fixed list of external URIs for the
  references pass, it calls the real `merge_slice` (so the verbatim loop,
  `ClusterClaims`, the snapshot reader and the final mapper all run as in a
  build) with `cfgs.results["merged"]["recordcache"]` replaced, before the
  call, by an object that records what is set and writes nothing to
  Postgres. It then writes one sorted-key JSON file per merged record, and
  the N-Triples `QleverMapper.transform` gives for each (which is M2's and
  any later export check). Two runs of `main` must be identical before the
  harness is trusted; the Cleaner's Commons licence lookup writes the
  wikimedia caches from inside merge (`sources/lux/final/mapper.py:60-86`),
  so the first run may warm a cache the second reads.
  The lists: 2,000 identifiers per internal source, every n-th key of its
  recordcache, with every record-fix target; the 500 largest clusters; 2,000
  external URIs from the last build's `reference_uris.txt`. The lists and the
  outputs stay on databox_dev: its YUIDs go nowhere else.

**Benefit.** Every later merge item has a check that takes minutes and
names the record and property that changed. It also gives merge its first
whole-record tests.

**Risk: L.** No pipeline code changes. P0b reads the live dev idmap and
caches and writes only files (and the wikimedia caches, as merge does).

**Relation to the bugs section.** An earlier draft of the bugs section had
an item of its own for this tool (`lux merge --recid` against the dev
`merged` cache, then an export). It was dropped in favour of this one: the
bugs section has no merge-comparison item and names P0 wherever it needs
one. The bug fixes measured with P0b are BUG1, BUG5, BUG19, BUG20, BUG22,
BUG25 and BUG26 (and BUG21's effect in a cluster, after BUG20).

**Decision.** (1) Where P0b lives: `~/lux/restore-test/` beside the other
comparison scripts (recommended: it is a test harness of the same family, and
they are not in the repository), or a `lux` command. A command would be a new
abstraction and is not recommended. (2) Whether the stand-in merged cache is
acceptable, or the comparison should write a scratch merged cache named by a
local override (`LUX_LOCAL_CONFIG`) and dump it with `lux export --source
merged --cache recordcache`. Recommended: the stand-in; nothing to clean up.
Not verified: that `merge_slice` uses only `config`, `defer_commits`,
`checkpoint`, item assignment and `metadata` on the merged cache; the task
confirms the list first.

#### Task P0a. The merge fixture test

**After.** None.

**Files and symbols.** New: `tests/test_merge_golden.py`,
`tests/data/merge_golden/<case>.json` (one file a case: `{"members":
[<recordcache rows>], "idmap": {<qua key>: <yuid or member list>},
"expected": <merged record>}`). Read: `process/merger.py` (`MergeHandler.
merge`, `RecordMerger`), `process/reidentifier.py` (`Reidentifier.
reidentify`), `sources/lux/final/mapper.py` (`Cleaner.transform`),
`process/phases/merge.py` (`merge_slice`, to copy the order of the three
calls, not to edit), `tests/test_merge_batch.py` (the stub idmap),
`tests/webui_fixtures.py`.

**Confirm first.** `grep -n "merger.merge\|reider\.\|final.transform"
lux_pipeline/process/phases/merge.py`: note the exact call sequence and
arguments for one cluster; the test uses the same.

**Steps.**
1. A helper in the test that builds the `Config` (`make_configs(tmp_path,
   instantiate=True)`), a dict-backed idmap, and runs one case's members
   through merge -> reidentify -> clean, returning the record.
2. `LUX_UPDATE_GOLDEN=1` rewrites each case's `expected` from the code
   under test; without it the test compares with `json.dumps(...,
   sort_keys=True)` and shows a unified diff on failure.
3. The cases (about forty). For `RecordMerger`: one per row of P4's by-id
   table, each with members that have no `id`, `id: None`, and (where the
   row's code would raise) a case asserting the raise or the swallow; the
   dimension block in each of the five classes, with a `dimension` lacking
   `unit` and one lacking `classified_as`; names (primary on both, primary
   on neither, alternate, sort, an internal and an external source,
   language added); notes with a list `content` and with "AI generated";
   `subject_of` by access point; `representation`; a Type merged with a
   Language. For `merge_activity`: P5's seven. For `merge_place`: P6's six.
   For the `Reidentifier`: a top node whose equivalents span two YUIDs; a
   nested AAT reference; a global (`preserve_equivalents`); a node with no
   `type`; a bnode with equivalents; a `do_not_reidentify` URI. For the
   Cleaner: a Person with names in three languages and no sort name; two
   primary names in one language; a record with no names and a `_label`;
   a DigitalObject of four keys; an impossible lifespan; a self-reference
   in `part_of`; a Place with one parent with and without an authority
   equivalent.
4. Generate `expected` on `main`; read every file; put anything surprising
   in the PR body under "What main does today" (these are findings, not
   things to fix here).

**Must stay identical.** No pipeline code changes. `git diff --stat`
shows only `tests/`.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 2 days (most of it writing cases).

#### Task P0b. `mergecmp.py` on databox_dev

**After.** P0a merged. Rob's answer to P0 (home; stand-in cache).

**Files and symbols.** New, outside the repository:
`~/lux/restore-test/mergecmp.py` and `~/lux/restore-test/mergecmp-lists/`
on databox_dev, in the style of `mapcmp2.py` there (read it first). Read
in the package: `process/phases/merge.py` (`merge_slice`, `select_sources`,
`fetch_records`), `process/tasks/merge_task.py` (how `--recid` calls it),
`process/reference_manager.py` (`write_done_refs`, the done-references
file format), `process/work_files.py`.

**Confirm first.** `grep -n "merged_cache\." lux_pipeline/process/phases/
merge.py`: list every attribute and method `merge_slice` uses on the merged
cache. The stand-in implements exactly those; if there are more than
`config`, `defer_commits`, `checkpoint`, `__setitem__`/`set`, `metadata`
and `commit`-like calls, report before going on.

**Steps.**
1. `mergecmp.py OUT_DIR` with the code tree on `PYTHONPATH`: build the
   configuration (`LUX_BASEPATH` as the dev instance has it), replace
   `cfgs.results["merged"]["recordcache"]` with a `RecordingCache` that
   keeps what is set in a dict and answers `metadata` with None.
2. For each internal source, call `merge_slice(cfgs, idmap, select_sources
   (cfgs, names=[src], recids=ids), recids=ids, do_references=False,
   use_snapshot=True)`. For the external list, write the URIs as a
   done-references file in a scratch directory (through `ReferenceManager.
   write_done_refs`'s format) and call `merge_slice(..., to_do=[],
   do_references=True, work_dir=<scratch>)`.
3. Write each recorded record to `OUT_DIR/records/<yuid>.json`
   (`sort_keys=True, indent=1`), and `QleverMapper(cfgs.results
   ["marklogic"]).transform(...)`'s lines, sorted, to
   `OUT_DIR/triples/<yuid>.nt`. Write `OUT_DIR/summary.json`: counts, the
   `Reidentifier.batch_misses` total, the events raised by kind.
4. The lists, made once and kept: every n-th key of each internal
   recordcache to 2,000; every record-fix target; the 500 YUIDs with most
   members (from the idmap); 2,000 lines of the last build's
   `reference_uris.txt`, every n-th.
5. Run `main` twice into two directories; `diff -r` must be empty. If it
   is not, find why (expected candidates: the wikimedia cache warmed by the
   first run; set order) and report before the harness is used.

**Must stay identical.** Nothing in the package changes. The dev `merged`
cache is not written; confirm by its row count before and after.

**Docs.** A paragraph in `docs/rebuild.md` or wherever the other
comparison scripts are described (grep `mapcmp2` in `docs/`; if they are
not described anywhere, none).

**Not verifiable locally.** All of it.

**Size.** 2 days.

**Not verified (source).** That `merge_slice` uses only `config`, `defer_commits`, `checkpoint`, item assignment and `metadata` on the merged cache (the task confirms the list first).

### AR2. Fixture installation for a chain

- **Ids:** `AR2` (assessment architecture; from arch F)
- **Status:** Awaiting Rob's decision: none beyond D6 (the end-to-end test in process plus one real child step, recommended; or `lux build` as child processes). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 1
- **Source says it needs:** Nothing before it; waits on D6 (carried in AR3). Shares files with other items (merge in this order, never two open together): `tests/webui_fixtures.py`: AR2, then AR3 (reads it only), AR12.

**Proposal** (kind: tests; risk: L; base class: no):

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
  `process/base/mapper.py:496-499`, so `post_mapping` still runs for real):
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

**Task** (Fixture installation for a chain (tests)):

**After.** None. Parallel with AR1.

**Files and symbols.** `tests/webui_fixtures.py`: `SOURCES`,
`installation_records`, `make_installation`, `make_configs`.
`tests/test_webui_fixtures.py`. Patterns to copy:
`tests/test_index_artifacts.py:50-55` (an `indexes` block,
`indexLoaderClass`, `LmdbReconciler`); `tests/test_index_rows.py:71-81`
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
   AR3's second table.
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

### AR3. The build chain test

- **Ids:** `AR3` (assessment architecture; from arch F), `TODO-8` (outstanding: "an end-to-end test"; it is AR3); also `AR1`, `AR2`
- **Status:** Awaiting Rob's decision: D6 (the end-to-end test in process plus one real child step, recommended; or `lux build` as child processes). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 1
- **Source says it needs:** After AR1 and AR2; waits on D6 (below). Shares files with other items (merge in this order, never two open together): `tests/webui_fixtures.py`: AR2, then AR3 (reads it only), AR12.

**Proposal** (kind: tests; risk: L; base class: no):

**Now.** TODO-8 asks for it. The nearest thing is
`tests/test_update_patterns.py`: two in-process builds and an update over a
handful of records in about a second, with `Reconciler` replaced by a
pass-through (`:102-109`), every `transform` by a deep copy (`:127-131`),
the merged reconciler by `NoDiffs` (`:122-126`), the idmap by a memory map
(`:110-113` (at f3e9c633)) and the queues by in-memory ones (`:117-120` (at f3e9c633)).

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

**Decision D6. The end-to-end test: in process, or a real `lux build` (AR3, AR4)**

| Option | Cost | Gives |
|---|---|---|
| **(a) each phase in process through `cli._entry.run`, null engine, one worker; plus one real child step** (recommended) | 1.5 to 2.5 days with AR1 and AR2. Runtime 3 to 6 s, and 2 to 4 s more for the child. | A traceback on failure; the real `Reconciler`, `Cleaner`, `GlobalReconciler`, filesystem idmap, index artifact and pairs store. The child step covers `lux_argv`, `step_env` and `LUX_PARENT_RUN` once. |
| (b) `lux build` as eight child processes | The same, plus 10 to 20 s a run; a failure is an exit status and a log to read. | The driver's sequencing end to end, which `tests/test_cli_build.py` already pins with the steps stubbed. |

Unblocks: AR3, AR4, and through them the local verification of AR5, AR6a,
AR7, IN1, IN2 and IN20.

**Task** (The build chain test (tests)):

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
3. One test function per row of AR3's two tables, reading
   what the fixture left (caches through a fresh `make_configs` on the same
   root; assertion and distance files through `WorkFiles` and the names in
   `progress.py`, never built by hand).
4. Write assertions against the first green run; then freeze them. Where
   the first run shows behaviour that looks wrong, do not fix it and do not
   assert it: report it in the PR.
5. Module docstring: what is real, what is stubbed, what is not covered.

**Must stay identical.** Tests only. The module runs in under 10 s: report
`--durations=10`.

**Docs.** Remove TODO-8 from the to-do files, saying in the PR what the
test does not cover.

**Not verifiable locally.** Nothing; this is the local check.

**Size.** About 300 lines. A day.

#### The same item in earlier reviews (outstanding.md): TODO-8. An end-to-end test: initialize → load → index → artifacts → build → export

- **Ids:** `TODO-8` (outstanding), `AR3` (assessment architecture; specifies this, with `AR1`, `AR2` before it)
- **Status:** Awaiting Rob's decision on the assessment's AR1-AR3 (D6 recommended: in process, plus one child step).
- **Priority:** unset
- **Source says it needs:** AR1, AR2

- **From:** `docs/to-do.txt` C.8
- **Same work as:** the assessment's AR3.
- **Kind:** feature (tests)
- **Status on 2026-12-25:** not started; specified in full as **AR2** (fixture installation) and **AR3** ("The build chain test") in the assessment's architecture (AR3 cites this entry), with AR1 and AR4 beside them.
- **Now / To do:** as AR3. AR3's task (the assessment's architecture, its **Docs** line) removes this entry when it lands.
- **Size:** as AR3

### AR4. One real child step

- **Ids:** `AR4` (assessment architecture; from arch F)
- **Status:** Awaiting Rob's decision: none beyond D6 (the end-to-end test in process plus one real child step, recommended; or `lux build` as child processes) (see AR3). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 1
- **Source says it needs:** After AR3; waits on D6.

**Proposal** (kind: tests; risk: L; base class: no):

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

**Task** (One real child step (tests)):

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

### AR12. `Cleaner` unit tests

- **Ids:** `AR12` (assessment architecture; from arch F)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Several bug fixes that edit the `Cleaner` (BUG1, BUG5, BUG19) have since merged (#713, #726, #734): the tests record the code as it is now. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR2. Shares files with other items (merge in this order, never two open together): `tests/webui_fixtures.py`: AR2, then AR3 (reads it only), AR12.

**Proposal** (kind: tests; risk: L; base class: no):

**Now.** `sources/lux/final/mapper.py`: the last thing every published
record passes through. `grep "Cleaner(" tests/` is empty.

**Problem.** A change to the final mapper is checked by no test; the bug
fixes that touch it (BUG1, BUG5, BUG19; BUG37 if Rob chooses to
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

**Task** (`Cleaner` unit tests (tests)):

**After.** AR2 merged.

**Files and symbols.** New `tests/test_cleaner.py`.
`sources/lux/final/mapper.py`: `Cleaner.transform` and what it calls. Read
BUG1, BUG5, BUG19 and BUG37 first (the items that edit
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

### AR13. Tests: README, markers, the two skips, `sample_config`

- **Ids:** `AR13` (assessment architecture; from arch Q8, Q9), `SAMPLE-1` (outstanding: part 4 is the same decision)
- **Status:** Awaiting Rob's decision: does `lux initialize --samples` stay (part 4 only; parts 1 to 3 do not wait). Recommended: ask before either. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After AR4 (it marks AR4's test); part 4 waits on the `--samples` decision.

**Proposal** (kind: tests; risk: L; base class: no):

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
`sample_config` readers: decision below (the same decision as SAMPLE-1, which lists what each reader needs).

**Benefit.** The suite's structure is written down and selectable.

**Risk: L.**

**Decision.** Does `lux initialize --samples` stay? If yes, the samples are
a shipped artefact and the five tests are their check: CLAUDE.md's sentence
changes. If no, `--samples`, the directory and the five tests' sample cases
go. Recommended: ask before either; parts (1) to (3) do not wait.

**Task** (Tests: README, markers, the two skips (tests)):

**After.** AR4 merged. Part 4 (`sample_config`) waits on Rob's answer and
is not started; it is the same decision as SAMPLE-1, which lists what each reader needs.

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

#### The same item in earlier reviews (outstanding.md): SAMPLE-1. Decide what `docs/sample_config/` is, then refresh it and move the tests off it

- **Ids:** `SAMPLE-1` (outstanding), `AR13` part 4 (assessment architecture; the same decision)
- **Status:** Awaiting Rob's decision: keep `lux initialize --samples` (then the samples are a product that tracks the code and moves out of `docs/`), or drop it. AR13 recommends asking; its parts 1 to 3 do not wait. Until then `docs/sample_config/` is program data, not documentation: do not delete it with the reports.
- **Priority:** unset
- **Source says it needs:** Rob's decision (1). No live instance.

- **From:** `docs/sample_config/` (36 files: 35 JSON records and `example-dotenv.txt`); CLAUDE.md "Never build tests on `docs/sample_config` (out of date)"; the same decision is AR13 part 4 / architecture Q8-Q9 in the assessment's architecture.
- **Same work as:** part 4 of the assessment's AR13 (the assessment's architecture, "AR13. Tests: README, markers, the two skips, `sample_config`"; its task in the assessment's architecture waits on this answer). One decision. This entry has the measurements and both ways out; AR13 does the test work.
- **Kind:** decision, then move + fix
- **Status on 2026-12-25:** not started.
- **Now:** it is not documentation and it cannot simply be retired: it is the configuration `lux initialize --samples` installs (`lux_pipeline/cli/initialize.py:112`, `SAMPLES = ... / "docs" / "sample_config"`; `docs/install.md:78`, `docs/cli.md:1486`). It is program data kept under `docs/`. How out of date it is, measured:
  - all 89 `*Class` paths in it import (so the two reasons `tests/webui_fixtures.py` used to give, "classes that no longer exist, no `idmap_name`", were themselves out of date, and its docstring was corrected when this file was made: `base.json` has `idmap_name`), and `tests/test_cli_initialize.py::test_the_shipped_samples_check_clean` passes;
  - against pipeline-configs it has 35 records where the live configuration has 75: no artifact, rule or upload records at all, and fewer sources;
  - of the 32 records with the same name in both, 23 differ in keys. The ones that matter: `dnb`, `geonames`, `ipch`, `ycba` still use `dumpFilePath` / `dumpFileType` where the live records use `input_files` (every source loads through the DSL since #650-#656); `aat`, `tgn`, `ulan` name a different `harvesterClass` and lack `harvestProtocolClass` / `input_files`; `lcsh` names a different `indexLoaderClass`; `wikidata`, `wikimedia`, `wof`, `japan`, `japansh`, `lcdgt` lack the download and loader keys; `globals.json` lacks 31 keys;
  - `map_idmap_sub.json`, `base.json` and `caches.json` have no file of the same name in pipeline-configs (`docs/subsidiary-idmap.md:16` cites the first as its example).
- **Readers, and what each needs:**
  - `lux_pipeline/cli/initialize.py:112` and about 15 tests in `tests/test_cli_initialize.py` (through `initialize.SAMPLES`): a small configuration that installs and passes `lux config check`. Needs the directory to exist, wherever it lives.
  - `tests/test_source_downloaders.py:145` reads `pleiades.json` for `dumps_dir` and `input_files` and asserts the exact URLs; `:172-177` (`ror`, `viaf`, `pleiades`): the file parses, every `*Class` imports, `downloaderClass` ends in `Downloader`.
  - `tests/test_yale_loaders.py:186-191` (`ycba`, `ypm`, `yuag`, `ipch`, `pmc`): parses, has `dumpFileType` or `input_files`, classes import.
  - `tests/test_bne_bnf_pleiades_loaders.py:199-207` (`bne`, `bnf`, `pleiades`): classes import, and every `input_files.records` entry's `type` is accepted by the loader's `process_fmt`.
  - `tests/test_dnb_loader.py:125-130`: `dnb.json`'s `input_files` types are exactly `arraylines.gz/json`, `sachbegriff.gz/json`; classes import.
  - `tests/test_wikipedia_source.py:49-54`: `wikipedia.json` classes import; first `input_files` type is `lines.gz/json`.
  All of these pass today (126 passed, 1 skipped over the six files). The five are really tests of the samples, not tests built on them: they check that the shipped records still name real classes and DSL types.
- **To do:** (1) Rob decides: keep `--samples` (then the samples are a supported product and must track the code), or drop it now that `lux initialize` clones pipeline-configs by default (#402). (2) If kept: move the directory out of `docs/` to package data (for example `lux_pipeline/cli/data/sample_config/`, added to `[tool.setuptools.package-data]`; today `SAMPLES` is found relative to the repository, so it only works from a checkout), update `SAMPLES`, the two doc lines, the `subsidiary-idmap.md` citation and the six test files; refresh the 23 drifted records from pipeline-configs (DSL `input_files` everywhere, current harvester classes); replace the five per-source "sample parses and resolves" tests with one parametrised test over every sample record (classes import, DSL types accepted by the record's loader), keeping the exact-value assertions (pleiades URLs, dnb types) on records written in the test; then correct CLAUDE.md and `tests/webui_fixtures.py:16`. (3) If dropped: remove `--samples` and `install_samples` from `initialize.py`, rewrite the `test_cli_initialize.py` tests on `tests/webui_fixtures.py`, give the five source tests their records inline, move `map_idmap_sub.json`'s content into `docs/subsidiary-idmap.md`, delete the directory.
- **Size:** medium either way (the test rewrites are most of it).

### DET-3. Determinism tested through the pipeline with real data

- **Ids:** `DET-3` (outstanding)
- **Status:** Not yet proposed to Rob. Part 1 after the assessment's AR3; part 2 needs databox_dev. Re-measure build churn only after both builds have #636 (Rob).
- **Priority:** unset
- **Source says it needs:** AR3 for part 1; databox_dev and disk for part 2; re-measure build churn only after both builds have #636 (Rob's note)

- **From:** `docs/determinism-audit.md` "Testing through the pipeline with real data"
- **Kind:** feature (tests / measurement)
- **Status on 2026-12-25:** not started. `experiments/recon_test/` (`detrecon.py`, `test_determinism.py`, `pull_lux_class.py`) still replays production concepts through assertion → cluster → assign; the merge-side tests run on stubs (`tests/test_determinism_fixes.py:274` `test_merge_output_independent_of_equivalent_set_order`). Nothing asserts byte-identical merged output across worker counts and orderings on real records.
- **Now:** build-to-build differences are measured after the fact by comparing builds (the equivalent-order churn fixed in PRs #636, #637; INCS-7a is the next comparison).
- **To do:** two parts.
  1. In pytest, small: the assessment's **AR3** build chain test (the assessment's architecture) runs load → reconcile → identify → merge → export on a fixture installation; add to it one parametrised case that runs the chain with `--max-workers 1` and with 3 slices (`--my-worker i --max-workers 3` in turn) and asserts the merged records and the export files are byte-identical. Depends on AR1-AR3.
  2. On real data, on databox_dev, not in pytest: with the concepts snapshot the experiment already pulls (`experiments/recon_test/pull_lux_class.py`; people, places, events once pulled), run reconcile → identify → merge twice into two scratch installations with different worker counts and compare the merged caches (`lux export --cache merged` to JSONL, sort, `cmp`). Record the command and the result in `experiments/recon_test/README.md`. The experiment's harness predates the package layout (its last change is 1c12ec2e): check it imports before relying on it.
- **Size:** part 1 about 30 lines on top of AR3; part 2 half a day

### CP-37. `test_a_builds_stream_passes_to_the_next_step` is a timing race

- **Ids:** `CP-37` (outstanding), `TODO-17a` (outstanding), `AR13` point 3 (assessment architecture; specifies this)
- **Status:** Awaiting Rob's decision on the assessment's AR13 (its parts 1 to 3 do not wait on the samples question).
- **Priority:** unset
- **Source says it needs:** AR13's approval.

- **From:** `docs/code-problems-2026-12-09.md`, "Flaky tests", row 2; also TODO-17.
- **Same work as:** TODO-17a. Both are point 3 of the assessment's AR13.
- **Kind:** fix (test)
- **Status on 2026-12-25:** not started: the test is skipped (`tests/test_web_runs.py:365`, `@pytest.mark.skip(reason="depends on timing: often fails when the machine is busy")`).
- **Now:** as above; CLAUDE.md lists it as one of the two skipped tests.
- **To do:** specified in full as **AR13** in the assessment's architecture (the test rewritten to wait for the event, not for a time). CLAUDE.md's "Environment and testing" paragraph loses its mention in the same PR.
- **Size:** an hour.

**As recorded under `TODO-17a` (The flaky `test_a_builds_stream_passes_to_the_next_step`):**

- **From:** `docs/to-do.txt` E.17, first half (also code-problems-2026-12-09 "Flaky tests")
- **Now / To do:** as AR13, point 3.

### DEV-CMP. Comparisons owed on databox_dev for merged PRs

- **Ids:** `DEV-CMP`, handover status of questions-for-rob (2026-12/2027-01) ("Owed on databox_dev when reachable")
- **Status:** Not run: databox_dev was unreachable when the PRs merged (2027-01-02). Each PR body says the comparison was not verified.
- **Priority:** unset
- **Source says it needs:** databox_dev reachable; the PRs are all merged, so each comparison is a tree from before the PR against main.

All merged together on 2027-01-02 (6,318 tests passed). Owed:

| PR | What | Comparison |
|---|---|---|
| #746 | BUG42: Wikidata `guess_type`, each Place property one vote | `mapcmp2.py wikidata`, and the count of records whose guessed class changed |
| #747 | BUG43: WoF repeated points dropped from each ring | `mapcmp2.py wof` |
| #752 | BUG49, BUG50: Getty statement language as a name's; `transform` leaves its row alone | `mapcmp2.py` for aat, ulan, tgn; BUG49's count (statements whose language changed) |
| #753 | BUG51, BUG52: BnF gender from the person's own node; events for missing or bad XML | `mapcmp2.py bnf` |
| #754 | IS11a: `super()` for explicit calls to the one direct base (62 calls) | `mapcmp2.py` on all sources |
| #755 | IS11b: cooperative `__init__`s for the component bases (BASE CLASS) | `mapcmp2.py` on all sources, and `loadcmp2.py` for wikidata |

"Identical" for `mapcmp2.py` and `loadcmp2.py` means no differing file (those scripts live in `~/lux/restore-test/` on databox_dev: 5,000 sampled records of a source, plus record-fix targets, through `transform` + `post_mapping` in two code trees, file by file; `loadcmp2.py` + `cmpload.py` load a dump to files with two trees). For #746, #747, #752 and #753 a difference is expected only in the records the fix targets; report the counts to Rob. For #754 and #755 any difference is a regression.
