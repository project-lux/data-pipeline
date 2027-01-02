# Structure tasks, `process/` and the source mappers (2026-12-25): for implementing agents

Tasks fragment. **No task starts until Rob has approved it.** The proposals,
their reasons and the decisions are in `structure.md`; the numbers here
are the same. A task that "waits on" a decision is not started until that
decision is recorded there.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against
  `main`. **Never stack PRs.** Where a task is "After" another, wait until
  that one is merged, then branch from `main`.
- Read `CLAUDE.md` first, and the `docs/modules.md` sections the task names.
  Line numbers are from `origin/main` at `f3e9c633` (`3cee5473` for
  `process/identity_resolver.py`); **find symbols by name**.
- **Confirm first.** Run the greps the task gives and read the lines it
  cites. If the code is not as the task says, stop and report; do not adapt
  the task.
- **These are moves.** Bodies move verbatim: same statements, same order,
  same exceptions caught, same log and event text. A bug in the moved code
  moves with it. Do not narrow an `except`, rename an event field, reorder
  appends, or change a `list` whose order is read into a `set`. The only
  exceptions are the ones a task states.
- Never edit a `with timer.stage(...)` or `with timing.stage(...)` block; a
  `with self._step(...)` block moves whole. The loops in `process/phases/`
  are not edited. Where a task names a set-up line in a phase file, that
  line and nothing else in the file changes.
- No shim: when a function becomes a method or a name changes, the old one
  is deleted and every caller (package, tests, docs) changes in the same PR.
  Check with `grep -rnw <old name> lux_pipeline tests docs`.
- No task renames a class or key a configuration record names. Confirm with
  `grep -rn '<ClassName>' ../pipeline-configs/subs ../pipeline-configs/system`
  and say "pipeline-configs: no change" in the PR.
- A component's `__init__` opens no files. Library code never prints. Every
  record is processed by exactly one worker.
- **BASE CLASS** marks a change to a class other classes inherit; it needs
  Rob's approval of that item specifically.
- Tests first: write the new tests against `main`, see them pass, then make
  the change and see them still pass. Then `python -m pytest tests/ -q`
  (Python `/Users/rs2668/Development/ENV/bin/python`). Tests use no
  Postgres; build a real `Config` with `tests/webui_fixtures.py`
  (`make_configs(tmp_path, instantiate=True)`), never `docs/sample_config`
  or pipeline-configs.
- Docs: correct each `docs/modules.md` section the change makes wrong, in
  the same PR. `process/base/mapper.py`, `process/merger.py`,
  `process/collector.py`, `process/reidentifier.py`, `process/reconciler.py`
  and `sources/lux/final/mapper.py` have no section today: the first PR to
  change one adds a short section (what the class holds; what is not
  obvious), and later PRs keep it right.
- The PR body says what changed, the test counts, the pipeline-configs
  note, and under "Not verified" the databox_dev comparison the task names,
  which the coordinator runs before the PR is merged.

## The comparisons

| Name | What it shows | Used by |
|---|---|---|
| `mapcmp2.py <source>` | 5,000 sampled records of the source (plus record-fix targets) through `transform` + `post_mapping`, two code trees, file by file | every M task that touches a source mapper; P13, P14 |
| `loadcmp2.py` + `cmpload.py` | a dump loaded to files by two trees: every record, record_time and index row | M22, M23, M31 |
| reconcile assertions | `lux reconcile --source ycba --no-finish` on both trees; sorted `assertions-*.tsv` diffed, against main-to-main noise (about 30 lines in 166k) | P2, P3, P10, M9 |
| `day8.sh` | `lux identify --no-vacuum --no-snapshot` on fixed assertion files, idmap restored around it; stats, conflict events, idmap fingerprint | P8, P9 |
| update test | `lux update --to identify` on the fixed change set used for #633; `identity.json` diffed | P9 |
| `mergecmp.py` (P0b, **to be built**) | fixed clusters through the real `merge_slice`; merged records and their N-Triples diffed | P4-P7, M1, M2, M8, M24, M25, M29 |

"Identical" for `mapcmp2.py`, `loadcmp2.py` and `mergecmp.py` means no
differing file. For reconcile it means no more differing lines than two
runs of `main` show.

## Dependencies at a glance

| Task | After | Waits on decision |
|---|---|---|
| P0a | none | none |
| P0b | P0a | P0 (home; stand-in) |
| P1 | none | none |
| P2 | none | P2 (a or b) |
| P3 | P2 | none |
| P4a | P0b | P4 |
| P4b | P4a | P4 |
| P5 | P4b | none |
| P6 | BUG20 decided (a duplicate of it if approved) | P6 |
| P7 | P0b, P1 | none |
| P8 | none | P8 |
| P9 | P8 | P9 |
| P10 | P3 | P10 (base class) |
| P11 | P10 | P11 |
| P12 | none | P12 (base class) |
| P13 | none | P13 (base class) |
| P14a | none | none |
| P14b | P14a | P14 |
| P15 | INF-1 merged | P15 (recommended defer) |
| P16 | none | none |
| P17 | none | P17 (recommended leave) |
| P18 | duplicate of AR7: no task of its own | at AR7 |
| P19 | none | P19 |
| M1 | none | M1 |
| M2 | none | none |
| M3a | none | none |
| M3b | M3a | M3b (base class) |
| M3c | M3b | none |
| M4a | none | M4a (base class) |
| M4b | M4a | M4b (base class) |
| M5 | none | M5 (base class) |
| M6a | BUG9 merged | M6 |
| M6b | M6a | M6 |
| M7a | none | none |
| M7b | M7a | none |
| M8a | P0b, M1 | none |
| M8b | M8a | none |
| M9 | none | M9 (base class) |
| M10 | BUG2, BUG11 merged | none |
| M11 | BUG28, BUG29, M5 merged | none |
| M12 | BUG18 merged | none |
| M13 | BUG6, BUG16, BUG17, M5 merged | none |
| M14 | BUG15 merged | none |
| M15 | BUG14 merged | none |
| M16 | none | none |
| M17 | BUG12, BUG13, BUG21 merged | none |
| M18 | BUG3 merged | none |
| M19 | M16 | M19 (base class) |
| M20 | M14, M15 | M20 (recommended no) |
| M21 | none | none |
| M22 | none | VIAF |
| M23 | duplicate of BUG24: no task of its own | at BUG24 |
| M24 | P0b | M24 |
| M25 | P0a (or done in M8b) | M25 |
| M26 | duplicate of IN1: only if IN1 is refused | at IN1 |
| M27 | none | M27 |
| M28 | none | M28 |
| M29 | M5 | none |
| M30 | M7a | none |
| M31 | none | none |
| M32 | none (or done in M22) | none |
| M33 | M3b | none |
| M34 | none | none |
| M35 | M3b (or done in M3c) | none |
| M36 | none | none |
| P20 | not started | recommended "don't" |
| M37 | none; one PR with M1 | M37 |
| M38 | not started | recommended "don't" |
| M39 | not started | recommended "don't" |

Never open two PRs on the same file at once. The files most shared:
`process/merger.py` (P4a, P4b, P5, P6), `process/reidentifier.py` (P1, P7),
`process/base/mapper.py` (P13, M4a, M4b, M5, M19, M20, M26),
`process/utils/mapper_utils.py` (P14b, M27, M28, M29),
`sources/lux/final/mapper.py` (M1, M8a, M8b, M24, M25),
`sources/wikidata/mapper.py` (M7a, M7b, M30), `sources/lc/mapper.py` (M5,
M6a, M6b), `sources/oclc/mapper.py` (M5, M22, M32).

---

# P. `process/`

## P0a. The merge fixture test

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

## P0b. `mergecmp.py` on databox_dev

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

## P1. `Reidentifier`: dead state removed

**After.** None.

**Files and symbols.** `process/reidentifier.py`: `__init__` (`collector`,
`reconciler`, `use_slug`, `equivalent_refs`), `find_slug`, `process_entity`
(`all_equivs = []` before `return result`). `tests/test_determinism_fixes.
py:171, 173`.

**Confirm first.** `grep -rn "find_slug\|use_slug\|equivalent_refs"
lux_pipeline tests` (expected: the definitions and the two test lines
only); `grep -rn "reidentifier\.collector\|reidentifier\.reconciler\|
reider\.collector\|reider\.reconciler" lux_pipeline tests` (expected:
none).

**Steps.** Delete the four attributes, the method, the dead assignment and
the two test lines. Run `tests/test_reidentifier_*.py`,
`test_determinism_fixes.py`, `test_cluster_key_discipline.py`.

**Must stay identical.** Everything; nothing live is touched.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 30 minutes.

## P2. The dead `networkmap` chain removed

**After.** None. Rob's answer: (a) the whole chain, or (b) stop at
`Reconciler`.

**Files and symbols.** `process/collector.py`: `Collector.__init__`
(parameter, `self.networkmap`). `process/reconciler.py`: `Reconciler.
__init__` (parameter; the `Collector(...)` call). With (a) also:
`process/phases/reconcile.py`: `reconcile_slice`'s `def` line and the
`reconciler = Reconciler(...)` set-up line; `process/tasks/reconcile_task.
py`: `_distributed` (`networkmap = ...`, the call); `cli/viz.py`
(`networkmap = ...`, the call). Tests that call any of them positionally.

**Confirm first.** `grep -rn "networkmap" lux_pipeline/process/collector.py
lux_pipeline/process/reconciler.py lux_pipeline/process/phases
lux_pipeline/process/tasks lux_pipeline/cli/viz.py` matches the review's
list. `grep -rn "self\.networkmap" lux_pipeline/process/collector.py`: one
line. `grep -rn "reconcile_slice(\|Reconciler(\|Collector(" lux_pipeline
tests`: every caller, with its argument positions.

**Steps.**
1. A test first: `Collector(cfgs, idmap)` and `Reconciler(cfgs, idmap)`
   construct over `make_configs(...)`.
2. Remove the parameter and the attribute; fix every caller (keyword
   arguments shift: `skip_missing_indexes` is already passed by keyword).
3. With (a): the two lines of `phases/reconcile.py` and nothing else in
   that file; `git diff lux_pipeline/process/phases/reconcile.py` shows two
   changed lines.

**Must stay identical.** Reconcile's output. Unit: `tests/
test_phase_reconcile_slice.py`, `test_reconcile_task.py`, `test_cli_viz.
py`. databox_dev: the reconcile assertions comparison.

**Docs.** `docs/modules.md` "`process/phases/reconcile.py`" and
"`process/tasks/reconcile_task.py`, `cli/reconcile.py`" if either gives the
signature; "`cli/viz.py`".

**Not verifiable locally.** The reconcile comparison.

**Size.** 2 hours.

## P3. `Collector.collect` as methods

**After.** P2 merged.

**Files and symbols.** `process/collector.py`: `collect`. New:
`tests/test_collector.py`.

**Confirm first.** Read `collect` whole. Check: `done` and `base` are used
only with `in`, `not in` and `append` (`grep -n "done\b\|base\b"` within
the method); `equiv` is popped from the front and appended to.

**Steps.**
1. `tests/test_collector.py` first, on `main`: a `Collector` over
   `make_configs(...)` with each source's `acquirer` replaced by a stub
   returning canned records, and a stub global reconciler for `"diffs"`.
   Cases: a -> b -> c chain; an equivalent that is different-from one
   already held; a URI no source splits, in `base` and not in `base`; a
   non-canonical alias of a done URI (assert the stub is asked twice: that
   is today's behaviour); `should_process_record` False (assert the URI is
   not added and is acquired again if met again); a prefix with more than
   two equivalents (all ignored); `external_uri_rewrites`;
   `other_external_matches`; an http/https twin; `uniquePerRecord`;
   `debug=True` (assert `debug_graph`). Assert `rec["equivalent"]` in
   order, and the order of `acquire` calls.
2. Extract `_canonical`, `_keep`, `_follow`, `_rewritten`,
   `_unique_per_record` as the review describes; `done` and `base` to
   sets (`done.add`).
3. The same tests pass unchanged.

**Must stay identical.** The equivalents each record gets, their order,
and the order records are acquired in. Unit: step 1. databox_dev: the
reconcile assertions comparison.

**Docs.** `docs/modules.md`: add "`process/collector.py`" (what `collect`
does; the two kept behaviours the review lists).

**Not verifiable locally.** The reconcile comparison.

**Size.** 1 day.

## P4a. `RecordMerger`: `_merge_dimensions` and `merge_common`'s sections

**After.** P0b working (two `main` runs identical).

**Files and symbols.** `process/merger.py`: `RecordMerger.__init__` (the
aliases), `merge_humanmadeobject`, `merge_linguisticobject`, `merge_set`,
`merge_visualitem`, `merge_digitalobject` (their dimension blocks),
`merge_common`.

**Confirm first.** `grep -n 'if "dimension" in merge' lux_pipeline/process/
merger.py`: five. `diff` the four blocks after the first against each other
(they must be the same text); read the first against them (it must differ
only as the review says). `grep -n "primaryType\|sortType\|alternateType"`:
where each dict is appended into a record.

**Steps.**
1. P0a's cases for these blocks exist and pass.
2. `_merge_dimensions(self, rec, merge, guarded=False)`; the five sites
   call it. The stale comment is kept once, in the method.
3. `_name_types(self)` returning `(primaryType, sortType, alternateType)`,
   **new dicts on every call**; `_merge_names`, `_merge_notes`,
   `_merge_subject_of`, `_merge_representation`, each beginning with the
   `if "<prop>" in merge and ... not in skip` test it has now.
   `merge_common` keeps the guard, the key copy, the by-id loop and the
   dispatch. The long comment about sets moves with `_merge_notes`.
4. The aliases become class-level assignments below the methods.
5. Do not touch `"_label": "Sort Name"` (BUG22).

**Must stay identical.** Every merged record. Unit: P0a, `tests/
test_merge_common_dedup.py`, `test_merge_person.py`, `test_merge_batch.py`,
`test_determinism_fixes.py`. databox_dev: `mergecmp.py`, zero differing
files.

**Docs.** `docs/modules.md`: add "`process/merger.py`" (the three classes;
that `_name_types` must build new dicts; that the guards differ on purpose
of this PR, not by design).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

## P4b. `RecordMerger._merge_by_id`

**After.** P4a merged.

**Files and symbols.** `process/merger.py`: the nine sites in the review's
table.

**Confirm first.** Re-derive the table from the code: for each site, how
`ids` is built, whether `rec["id"]` is added, the acceptance test, whether
there is a `try`, whether `rec[prop]` may be created. If any row differs
from the review's table, the code wins: correct the table in the PR and say
so.

**Steps.**
1. P0a has a case for each row (step 3 of P0a); add any that are missing,
   on `main`.
2. `_merge_by_id` with the parameters in the review; its docstring holds
   the table. Each site becomes one call inside its existing `for rp in
   ...` and `if rp in merge and not rp in skip`.
3. `merge_activity`'s site passes `extra_ids` (the ids gathered from
   `rec["part"]`) and `create=True`.

**Must stay identical.** As P4a. In particular the cases where a variant
raises: the same exception from the same input.

**Docs.** The "`process/merger.py`" section: the table, or a pointer to
the docstring.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

## P5. `merge_activity`: the timespan choice

**After.** P4b merged.

**Files and symbols.** `process/merger.py`: `merge_activity`, the block
under `if "timespan" in merge and not "timespan" in skip`.

**Confirm first.** `grep -n "rb_bc\|re_bc" lux_pipeline/process/merger.py`:
two lines, assignments only. Read the block; list each place `rec`'s
handling differs from `merge`'s and check it against the review's five
bullets.

**Steps.**
1. P0a's seven timespan cases exist and pass on `main`.
2. `_span_length(self, begin, end, strip_bc)` and `_pick_timespan(self,
   rec, merge)`. `rec`'s None becomes `timedelta(100000)` with `is None`.
   The warning for `rec`'s missing dates stays. The test `if mdelta and
   mdelta < rdelta` stays as written.
3. Rename the local `re`; delete the two flags.

**Must stay identical.** Which timespan each merged event has, including
that a BC `merge` timespan never wins (BUG25 changes that later, by passing
`strip_bc=True`). Unit: P0a. databox_dev: `mergecmp.py`.

**Docs.** The "`process/merger.py`" section: one line on the asymmetry
until BUG25.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Half a day.

## P6. `merge_place`: the geometry choice

**Duplicate of BUG20 with BUG26 if BUG20 is approved: then no task here.**

**After.** Rob's answer on order. If BUG20 is approved, this task is not
done: BUG20 (with BUG26, if approved) is written into `_parse_shapes` and
`_pick_geometry` directly.
Otherwise: P5 merged.

**Files and symbols.** `process/merger.py`: `merge_place`, the block under
`if "defined_by" in merge`.

**Confirm first.** Read the block. Confirm a JSON value that is not a
`FeatureCollection` appends nothing to `shapes`.

**Steps.**
1. P0a's six cases, on `main`, including the short list (record what
   happens: an `IndexError`, or the wrong shape chosen).
2. `_parse_shapes(self, rec, a, b)` returning the list as built today;
   `_pick_geometry(self, rec, shapes)` with the nine branches.

**Must stay identical.** Each Place's `defined_by`, and the exception for
the short list. Unit: P0a. databox_dev: `mergecmp.py`.

**Docs.** The "`process/merger.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 2 hours.

## P7. `Reidentifier.process_entity` as methods

**After.** P0b working; P1 merged.

**Files and symbols.** `process/reidentifier.py`: `process_entity`,
`_node_keys`.

**Confirm first.** Read both. Mark where `process_entity` returns early and
check `_node_keys`'s docstring against it.

**Steps.**
1. P0a's reidentifier cases pass on `main`; `tests/
   test_reidentifier_batching.py` asserts `batch_misses == 0` for a record
   (add the assertion if it is not there).
2. `_class_of(self, node, qcls, top)` (the three lines both walks write),
   called by both.
3. `_yuid_for`, `_top_equivalents`, `_embedded_reference` as the review
   describes; comments move with their code; events keep their text and
   fields.

**Must stay identical.** Every id and `equivalent` in every merged record;
the events raised; `batch_misses` 0. Unit: `tests/test_reidentifier_*.py`,
`test_cluster_key_discipline.py`, P0a. databox_dev: `mergecmp.py`, and its
`summary.json` shows `batch_misses` 0 and the same event counts.

**Docs.** `docs/modules.md`: add "`process/reidentifier.py`" (the
prefetch and why the two walks must agree).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

## P8. `IdentifyFiles`

**After.** None (B1, #699, is merged). Rob's answer to P8.

**Files and symbols.** `process/identity_resolver.py` at current `main`:
`IdentityResolver.__init__` (the `*_path` assignments), `resolve_identity`
(the block after `p = lambda name: ...`), `apply_incremental` (four
assignments), every `self.<x>_path` read.

**Confirm first.** `grep -n "_path\b" lux_pipeline/process/
identity_resolver.py | grep -v "def "`: every attribute, where set and
where read. `grep -rn "_path" tests/test_ident*.py tests/test_update_
identify.py | grep -v tmp_path`: tests that read one (they change too).
Confirm `clusters_sorted_path` is read nowhere.

**Steps.**
1. `class IdentifyFiles` above `IdentityResolver`: `__init__(self,
   directory)` sets one attribute per file (`sorted`, `edges`, `selfs`,
   `selfs_sorted`, `edges_by_vote`, `clusters`, `prior`, `map_dump`, ...),
   same file names.
2. `self.tmp = None` in `__init__`; `self.tmp = IdentifyFiles(td)` in the
   two entry points; replace each `self.<x>_path` with `self.tmp.<x>`.
   `temp_work_dir_path` stays.
3. Drop `clusters_sorted_path`.

**Must stay identical.** The files written, their names and contents; the
idmap. Unit: `tests/test_identity.py`, `test_identity_streaming.py`,
`test_identify_sorts.py`, `test_identify_progress.py`, `test_update_
identify.py`, `test_idmap_presence.py`. databox_dev: `day8.sh` (same
stats, conflict events, fingerprint).

**Docs.** `docs/modules.md` "`process/phases/identify.py`" if it names the
attributes.

**Not verifiable locally.** `day8.sh`.

**Size.** Half a day.

## P9. `apply_incremental` as its five steps

**After.** P8 merged. Rob's answer to P9.

**Files and symbols.** `process/identity_resolver.py`: `apply_incremental`,
`_record_presence`, `_record_member_presence`.

**Confirm first.** Read `apply_incremental` and mark the five comments
(`# 1.` to `# 5.`). For each of the two presence flushes confirm `size`
counts one per item whatever its kind.

**Steps.**
1. `_remove_deleted(deleted_members) -> (deleted_members_out,
   deleted_short)`; `_run_edges(files, td, deleted_short) -> (nodes,
   edges)`; `_expand_live(nodes, deleted_short) -> (prior, live)`;
   `_union_live(nodes, live, edges, files) -> (groups, refused)`;
   `_plan_assignments(groups, prior, left) -> (plan, changed, absorbed,
   new_yuids)`. `apply_incremental` keeps the `try/finally`, builds `out`
   in today's key order, calls `before_write`, runs `assign_bulk`.
2. The `with self._step(...)` blocks move whole.
3. The two presence loops: `for chunk in in_batches(diff, self.
   batch_size):` then split the chunk by kind and call `record(...)`.
   Leave `_apply_stream` alone.

**Must stay identical.** `identity.json` (keys and their order, values),
the idmap after an update, the `diffs` events; for a build, the presence
counts and the number and size of `record_presence` calls. Unit:
`tests/test_update_identify.py`, `test_update_patterns.py`,
`test_idmap_presence.py`; add a test that counts `record_presence` calls
for 2 x `batch_size` + 1 items before and after. databox_dev: the update
test; `day8.sh`.

**Docs.** `docs/modules.md` "`cli/update.py`, `process/update/`" if it
describes the method's inside.

**Not verifiable locally.** The update test; `day8.sh`.

**Size.** 1 day.

## P10. The record reconciler

**After.** P3 merged. Rob's answer on the base class.

**Files and symbols.** `process/reconciler.py`: `reconcile`,
`reconcile_uris`, `call_reconcilers`. `process/collector.py`,
`process/base/reconciler.py` (`Reconciler.__init__`, `LmdbReconciler.
reconcile`), `sources/wikidata/reconciler.py`, `sources/oclc/reconciler.py`,
`cli/viz.py`, `web/api/graph.py` (readers of `debug_graph`).

**Confirm first.** `grep -rn "debug_graph" lux_pipeline`: every writer and
reader; sort the writers into the three shapes. If a writer has a fourth
shape, report.

**Steps.**
1. Tests first: `tests/test_cli_viz.py` covers the readers; add
   `tests/test_debug_graph.py` for the three methods, and a test of
   `reconcile_uris` with stub reconcilers and a stub collector counting how
   many times each is called for (no new ids), (new id on the first pass),
   (new id from the collector).
2. `DebugGraph(dict)`: `add`, `extend`, `merge_new`. Use it at each site
   with the method matching that site's shape. Resetting stays `= DebugGraph
   ()` where it is `= {}` now.
3. `reconcile_uris`: `None` for both sentinels; the loop's conditions
   rewritten to mean the same (`r_equivs is None`, `cr_equivs is None`).
4. `call_reconcilers`: `_drop_known_different`, `_new_ids`, `_write_ids`;
   the `while new_equivs:` loop stays in `call_reconcilers`.

**Must stay identical.** Each record's equivalents and their order; the
`diffs` events; `lux viz`'s graph. Unit: step 1, `tests/
test_determinism_fixes.py`, `test_pairs.py`. databox_dev: the reconcile
assertions comparison; `lux viz --recid` on two URIs before and after.

**Docs.** `docs/modules.md`: add "`process/reconciler.py`"; "`cli/viz.py`".

**Not verifiable locally.** The reconcile comparison.

**Size.** 1 day.

## P11. The orchestrator renamed `RecordReconciler`

**After.** P10 merged. Rob's answer.

**Files and symbols.** `process/reconciler.py`: `class Reconciler`.
Importers: `process/phases/reconcile.py` (the import and the set-up line),
`process/tasks/reconcile_task.py`, `cli/viz.py`, tests.

**Confirm first.** `grep -rn "process.reconciler\|from .reconciler\|from
\.\.reconciler" lux_pipeline tests docs`; `grep -rn "process.reconciler"
../pipeline-configs`: expected none.

**Steps.** Rename; change every import and use. In `phases/reconcile.py`
only the import line and the `reconciler = ...` line change.

**Must stay identical.** Everything.

**Docs.** Every `docs/` mention of the class (`grep -rn "Reconciler"
docs`), told apart from the base class.

**Not verifiable locally.** Nothing.

**Size.** 1 hour.

## P12. One "already fetched since" check for the harvesters

**After.** None. Rob's answer (base class).

**Files and symbols.** `process/base/harvester.py`: `HarvestProtocol`,
`ASProtocol.process_items`, `ASHarvester.harvest_from_list`.

**Confirm first.** Read both checks; they must differ only in the name of
the cache variable. `grep -rn "insert_time" lux_pipeline/process/base/
harvester.py lux_pipeline/sources/*/harvester.py`: any third copy.

**Steps.**
1. Tests: `tests/test_harvester_protocols.py` and `test_harvest_task.py`
   already drive both paths; add one case each where the datacache row is
   newer than the change (no fetch) and older (fetch).
2. **BASE CLASS**: `HarvestProtocol.fetched_since(self, cache, ident,
   dt)`; both sites call it (`harvest_from_list` through
   `self.protocol`).
3. `ASProtocol._change_of(self, it)` for the part of `process_items`
   before the yields, only if it can return a value for every path without
   changing the order of the `seen` / `deleted` updates; if it cannot,
   leave `process_items` as it is and say so.

**Must stay identical.** Which items are fetched, yielded and skipped, in
order. Unit: step 1.

**Docs.** None unless `docs/modules.md` "`process/base/file_feed.py`"
describes the check.

**Not verifiable locally.** A live harvest (`lux harvest --source ycba`)
is the coordinator's.

**Size.** 3 hours.

## P13. `Mapper.__init__`: tables built once

**After.** None. Rob's answer (base class).

**Files and symbols.** `process/base/mapper.py`: `Mapper.__init__`.

**Confirm first.** `grep -rn "process_langs\[.*\] *=\|lang_three_to_two\
[.*\] *=\|aat_material_ids\.\|aat_unit_ids\.\|must_have\.\|must_have *="
lux_pipeline --include=*.py | grep -v "^lux_pipeline/old"`: the only
writers are in `Mapper.__init__`. `grep -rn "register_instance\|register_
vocab_class\|register_aat" lux_pipeline`: none outside `old/`.

**Steps.**
1. A test: two mappers built over `make_configs(...)` have equal
   `process_langs`, `aat_material_ids`, `aat_unit_ids`,
   `lang_three_to_two`, `must_have`, and equal regex patterns, before and
   after (record the lengths and a few entries on `main`).
2. `LANG_THREE_TO_TWO`, `MUST_HAVE`, `SINGLE_CENTURY`, `RANGE_CENTURIES`
   as class attributes; `_vocab_tables()` a classmethod caching on
   `Mapper`; `__init__` binds the instance names to them.
3. The seven factory lines stay in `__init__`, in order.

**Must stay identical.** Every mapped record. Unit: step 1, `tests/
test_mapper_period_dates.py`, `test_mapper_dated_event.py`. databox_dev:
`mapcmp2.py` for three sources that use the tables (wikidata, pleiades,
ils).

**Docs.** `docs/modules.md`: add "`process/base/mapper.py`".

**Not verifiable locally.** `mapcmp2.py`.

**Size.** 2 hours.

## P14a. The date corpus

**After.** None.

**Files and symbols.** New: `tests/data/dates/corpus.tsv`
(`value<TAB>precision<TAB>begin<TAB>end<TAB>problems`; an empty begin for
None), `tests/data/dates/unstable.txt`, `tests/test_make_datetime_corpus.
py`. Read: `process/utils/mapper_utils.py` (`make_datetime`,
`_make_datetime_cached`, `_make_datetime`, `_date_problem`).

**Confirm first.** `grep -n "PREFER_DATES_FROM\|RELATIVE_BASE\|default_dt"
lux_pipeline/process/utils/mapper_utils.py`: how "today" can enter a
result.

**Steps.**
1. On databox_dev (the coordinator runs it): `mapcmp2.py` for every source
   with `_make_datetime_cached` wrapped to append `(value, precision)` to
   a file; `sort -u`.
2. A builder script (kept in `tests/data/dates/build_corpus.py`): run the
   current function over the strings; reduce by shape (each digit -> `9`,
   each letter run kept), keeping up to three strings a shape and **every**
   string for which `dateutil` failed (those reach EDTF or `dateparser`:
   find them by wrapping the stage, not by guessing); run the kept strings
   under two dates (monkeypatch `datetime.now` / `dateparser`'s
   `RELATIVE_BASE`) and move those whose result differs to `unstable.txt`.
3. The test: every line of `corpus.tsv` through `make_datetime`, result
   and problems compared.

**Must stay identical.** No pipeline code changes.

**Docs.** None.

**Not verifiable locally.** Step 1.

**Size.** 1 day after the strings are dumped.

## P14b. `DateParse`

**After.** P14a merged. Rob's answer to P14.

**Files and symbols.** `process/utils/mapper_utils.py`: `_make_datetime`.

**Confirm first.** Read the function; mark the six stages and every
`return`; list the locals alive at each stage boundary (expected: `value`,
`precision`, `is_bce_date`, `begin`, `prec`, `dt`).

**Steps.**
1. `class DateParse` in the same module: `__init__(self, value,
   precision)`; `rewrite`, `fast_path`, `by_dateutil`, `by_edtf`,
   `by_dateparser`, `result`; `_np_result(self, dt, text)` for the three
   copies of the precision lines; `parse()` in today's order with today's
   early returns. `is_bce_date` is set where it is set now (note: it is
   unbound on some paths today; keep whatever today's code does on those
   paths, checked by the corpus).
2. `_make_datetime` is `return DateParse(value, precision).parse()`.
   `_date_problem` calls stay where they are.

**Must stay identical.** Every `(begin, end)` and every problem. Unit:
P14a's corpus, `tests/test_make_datetime_end.py`, `test_mapper_dated_
event.py`. databox_dev: `mapcmp2.py` for every source.

**Docs.** None.

**Not verifiable locally.** `mapcmp2.py`.

**Size.** 1-2 days.

## P15. `ReferenceManager`: `Metatypes` and `DoneRefs`

**After.** INF-1 merged. Rob's yes (the recommendation is to defer).

**Files and symbols.** `process/reference_manager.py`: `ReferenceManager.
__init__`, `write_metatypes`, `merge_metatypes`, `write_done_refs`,
`iter_done_refs`, `_split_done_ref`. Callers: `process/phases/reconcile.py`
(set-up, `write_refs`), `process/phases/merge.py` (set-up),
`process/update/identify.py`, `process/tasks/reconcile_task.py`,
`process/tasks/merge_task.py`, `cli/metatypes.py`, `cli/write_refs.py`.

**Confirm first.** `grep -rn "ref_mgr\.\|ReferenceManager(" lux_pipeline`:
every method the loops in `process/phases/` call on it; those names stay
on `ReferenceManager`. Read what INF-1 did to `prepare_queue` and
`marks_claims`.

**Steps.**
1. Tests: `tests/test_reference_*.py` cover the queue; add tests of
   `write_metatypes` / `merge_metatypes` and `write_done_refs` /
   `iter_done_refs` round trips on `main` if there are none.
2. `class Metatypes` and `class DoneRefs` in the same module with the
   moved bodies. `ReferenceManager` holds one of each and keeps one-line
   methods only for the names the loops call; every other caller uses the
   new classes directly.
3. `ReferenceManager.prepare()` holds the `prepare_queue` call;
   `reconcile_slice`'s set-up calls it on the line after the manager is
   built (one new line, set-up block only). Every other constructor site
   that relied on it calls it too (`grep`).

**Must stay identical.** The metatypes and done-references files; the
queue's behaviour. Unit: step 1, the phase tests. databox_dev: the
reconcile assertions comparison; `mergecmp.py`'s references part.

**Docs.** `docs/modules.md`: "`process/phases/reconcile.py`",
"`cli/identify.py`, `new_token.py`, `metatypes.py`, `write_refs.py`".

**Not verifiable locally.** Both comparisons.

**Size.** 1 day.

## P16. `ValidationTally`

**After.** None.

**Files and symbols.** `process/tasks/validate_task.py`: `ValidateManager.
_distributed`, `_one`, `summary`.

**Confirm first.** Read `_distributed` and `_one`: what each of `counts`,
`kinds`, `samples` holds and where each is written.

**Steps.** A test first asserting the worker's returned dict for a small
store with one invalid record (extend `tests/test_validate_task.py`).
`class ValidationTally` with `counts`, `kinds`, `samples`, `add(cls,
found)`, `kinds_list()`; `_one(self, rec, v, tally, report)`.

**Must stay identical.** The report files and the summary. Unit: the test.

**Docs.** `docs/modules.md` "`process/tasks/validate_task.py`,
`cli/validate.py`" if it gives `_one`'s signature.

**Not verifiable locally.** Nothing.

**Size.** 2 hours.

## P17. `Acquirer.acquire` as four stage methods

**After.** Rob's yes (the recommendation is to leave it). **BASE CLASS.**

**Files and symbols.** `process/base/acquirer.py`: `acquire`.

**Confirm first.** `grep -rn "def acquire\|def do_fetch\|def do_post_map"
lux_pipeline/sources`: subclasses that override any of them (their
overrides must still be called at the same points).

**Steps.**
1. Tests exist: `tests/test_acquire_supplied_row.py`,
   `test_mapper_error_handling.py`, `test_refetch_task.py`. Add a table
   test of the flag combinations the package uses (`grep -rn "\.acquire("
   lux_pipeline`) with stub caches, fetcher and mapper, asserting which of
   the four are called.
2. `_cached`, `_settle_type`, `_map` as the review describes. Each `with
   timing.stage(...)` block is cut and pasted whole; `git diff -w` of the
   block's lines shows only indentation.

**Must stay identical.** The returned record for every combination; the
stage names and what each times; the `maps` event. Unit: step 1.
databox_dev: the reconcile assertions comparison; `lux timing-report`
shows the four `acquire.*` stages with comparable call counts.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## P18. `UpdateReconcileManager`, `UpdateMergeManager`

**After / decision.** A duplicate of AR7 (the architecture section's
proposal C). Do **that** task, not this one, if both are approved; this entry is the
structure side's statement of the same work, for a reader of this file.

**Files and symbols.** `process/tasks/reconcile_task.py`: `ReconcileManager`
(`__init__`, `maybe_add`, `check`, `_distributed`, `finish`).
`process/tasks/merge_task.py`: `MergeManager` (`__init__`, `check`, `plan`,
`prepare_snapshot`, `_distributed`). `cli/reconcile.py`, `cli/merge.py`,
`process/update/` (whatever builds the managers for an update).

**Confirm first.** `grep -n "work_dir" lux_pipeline/process/tasks/
reconcile_task.py lux_pipeline/process/tasks/merge_task.py`: every branch;
sort them by method. `grep -rn "ReconcileManager(\|MergeManager("
lux_pipeline tests`: every constructor site.

**Steps.**
1. Tests exist for both modes (`tests/test_reconcile_task.py`,
   `test_merge_task.py`, `test_update_reconcile.py`, `test_update_merge.
   py`, `test_update_patterns.py`); they pass before and after with only
   the class name changed where a test builds an update's manager.
2. The subclasses in the same files, each overriding the methods that
   branch; the base classes lose every `work_dir` test and reject a
   `--work-dir` argument.
3. The CLI handlers and `process/update/` pick the class.

**Must stay identical.** The arguments each manager passes to
`reconcile_slice` / `merge_slice`; the refusals and their messages.

**Docs.** `docs/modules.md` "`process/tasks/reconcile_task.py`,
`cli/reconcile.py`", "`process/tasks/merge_task.py`, `cli/merge.py`",
"`cli/update.py`, `process/update/`".

**Not verifiable locally.** The update test on databox_dev.

**Size.** 1 day.

## P19. The two lifecycles written down

**After.** None. Rob's answer.

**Files and symbols.** `docs/codebase.md` ("Where new code goes" or the
section on `process/base/`). For the session, if approved separately from
DUP-3.2: `process/base/fetcher.py`: `Fetcher.__init__`, every
`self.session` use in `process/base/fetcher.py` and `sources/*/fetcher.py`.

**Confirm first.** `grep -n "class .*Sliced\|def prepare\|def process"
lux_pipeline/process/base/*.py`: the table in the review is still right.
`grep -rn "\.session" lux_pipeline/process/base/fetcher.py lux_pipeline/
sources`: every use.

**Steps.**
1. The paragraph: the two lifecycles, one sentence each on what
   `__init__` may do, where the work goes (`prepare`, or first use), and
   the three exceptions with the items that remove them (P2, P15, dup
   DUP-3.2).
2. Only with Rob's yes to doing it now: **BASE CLASS** `Fetcher.session`
   as a property creating the session and setting `self.headers` on first
   use; a test that building a fetcher creates no session and that the
   first `fetch` sends the configured headers.

**Must stay identical.** The requests sent.

**Docs.** That is the task.

**Not verifiable locally.** Nothing.

**Size.** 1 hour for the paragraph; 2 hours for the session.

---

# M. The source mappers

For every M task: "the comparison" is `mapcmp2.py` for the sources named,
run by the coordinator with the same reconcile indexes and the same network
setting for both trees. No test maps a whole record through most of these
mappers today; each task adds a fixture test (a small datacache row in
`tests/data/mappers/<source>/`, the mapped record stored beside it,
generated on `main` and read by hand) and that test must pass unchanged
after the move.

## M1. `Cleaner` opens its files on first use

**After.** None. Rob's answer (both files, or `metatypes.json` only).

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.__init__`,
`check_for_metatypes`, `process_names` (the one read of
`self.llm_person_names`). `process/base/mapper.py`: how `apply_rules`
holds `_rule_set` (the pattern to follow). `tests/test_final_images.py`
(builds the Cleaner with `object.__new__`).

**Confirm first.** `grep -n "self\.metatypes\b\|llm_person_names"
lux_pipeline/sources/lux/final/mapper.py`: the reads. `grep -rn
"\.metatypes\b\|llm_person_names" lux_pipeline tests | grep -v
final/mapper.py`: anything outside that sets or reads them (a test that
assigns `cleaner.metatypes = {...}` must keep working: use a property with
a setter, or a plain attribute filled by a `_load` on first read). Read
how the merge workers get their `Config` (`process/tasks/merge_task.py`,
`_task_manager.py`): confirm each worker instantiates its own after it
starts.

**Steps.**
1. A test: a Cleaner over `make_configs(tmp_path, instantiate=True)` with
   neither file present constructs, and opens nothing (patch `open` and
   `JsonLmdb.open` to record calls); with a `metatypes.json` present, the
   first `check_for_metatypes` reads it once and the second does not.
2. `metatypes` and `llm_person_names` as lazy attributes. Missing files
   give `{}` and None as now. The branch at `:268-272` is not touched
   (BUG37).

**Must stay identical.** Every merged record. Unit: step 1, P0a when it
exists. databox_dev: `mergecmp.py` when it exists; until then, say so in
the PR.

**Docs.** `docs/modules.md`: add "`sources/lux/final/mapper.py`" (what the
Cleaner reads and when).

**Not verifiable locally.** `mergecmp.py`; that no process other than a
merge worker opens the LMDB (`lsof` on a `lux counts` run).

**Size.** 2 hours.

## M2. `QleverMapper` reads its idmap terms on first use

**After.** None.

**Files and symbols.** `sources/lux/qlever/mapper.py`: `QleverMapper.
__init__` (`sortIdentifier`, `height`, `width`, `depth`, `weight`,
`temp_collection_uri`), `transform`. `tests/test_qlever_mapper.py`,
`test_qlever_mapper_ntriples.py`, `test_update_export.py`.

**Confirm first.** `grep -n "self\.idmap\[" lux_pipeline/sources/lux/
qlever/mapper.py`: six, all in `__init__`. `grep -n "self\.sortIdentifier\|
self\.height\|self\.width\|self\.depth\|self\.weight\|temp_collection_uri"`:
every read is inside `transform` or a method it calls (if one is read
elsewhere, that reader calls `_load_terms` too).

**Steps.**
1. A test: constructing the mapper over a stub idmap that counts reads
   makes none; the first `transform` makes six; the second none.
2. `_load_terms(self)`; `self._terms_loaded = False` in `__init__`; one
   `if not self._terms_loaded: self._load_terms()` as the first statement
   of `transform`, outside every loop.

**Must stay identical.** The N-Triples. Unit: the 37 existing tests.
databox_dev: `mergecmp.py`'s `triples/` when it exists.

**Docs.** `docs/modules.md` "`process/phases/export.py`" if it says the
mapper reads the idmap when built.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 hour.

## M3a. Unit mappers: one walk

**After.** None.

**Files and symbols.** `sources/yale/ycba/mapper.py` (`self.fix_links(rec)`
in `transform`), `sources/yale/pmc/mapper.py` (the same),
`sources/yale/yuag/mapper.py` and `ypm/mapper.py` (`rec = UnitMapper.
transform(self, rec, rectype)`). `process/base/mapper.py`: `post_mapping`,
`fix_links`, `_walk_fix_links`, `Mapper.transform`. `config.py`:
`canonicalize`.

**Confirm first.** `Mapper.transform` returns its argument unchanged (read
it). `post_mapping`'s first statement is `fix_links`. Read `canonicalize`:
for an input it has already returned, does it return the same string?
Write the cases where it would not; if there is one, stop.

**Steps.**
1. Fixture tests for ycba and pmc through `transform` then
   `post_mapping`, on `main`.
2. Delete the four lines.

**Must stay identical.** The mapped records. The comparison: ycba, pmc,
yuag, ypm.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 hour.

## M3b. `UnitMapper.transform` as a template

**After.** M3a merged. Rob's answer (**BASE CLASS**: `UnitMapper`; the
library's validation moved).

**Files and symbols.** `sources/yale/unit_mapper.py`: `UnitMapper`.
`sources/yale/yuag/mapper.py`, `ypm/mapper.py`, `ycba/mapper.py`,
`library/mapper.py`: `transform`. `process/utils/mapper_utils.py`:
`validate_timespans`, `walk_for_timespan`, `time_rectype`.
`tests/test_yale_unit_mapper.py`.

**Confirm first.** For each unit, list in order: the edits, the
`validate_timespans` call, the `mark_collection_item` call, the edits
after. For the library, list every edit between its `validate_timespans`
and its `mark_collection_item`, and for each say whether it can change a
timespan or `data["type"]` (read `time_rectype` for the properties
walked). If one can, stop and report.

**Steps.**
1. A fixture test per unit (two records each: an object and an agent or
   place), on `main`.
2. `UnitMapper.transform`, `fix_record(self, data, rec)` (default: return
   `data`), `finish_record(self, data)` (default: nothing).
3. Each unit: its body into `fix_record` and `finish_record` as the review
   says. ypm: `is_collection_item` override for "HMO only". ycba and the
   library: `process_period_record` stays in `finish_record`.
4. pmc is not changed.

**Must stay identical.** The mapped records. Unit: step 1. The
comparison: ils, yuag, ypm, ycba (pmc to show it is untouched).

**Docs.** `docs/modules.md`: add "`sources/yale/unit_mapper.py`" (the
template and its two hooks).

**Not verifiable locally.** The comparison; the library's is the one that
proves the validation move.

**Size.** 1 day.

## M3c. Unit mappers: bodies as methods

**After.** M3b merged.

**Files and symbols.** The four units' `fix_record` / `finish_record`.

**Confirm first.** Read each body; mark its sections and the locals shared
between them.

**Steps.** Library: `move_representations`, `swap_marcgt`,
`fix_name_classifications`, `fix_set_class`; `multi_props` /
`single_props` class constants. yuag: `fix_agents`, `fix_identifiers`,
`fix_activity`; delete the `if False:` block. ypm: `fix_place_names`,
`fix_image_classification`, `drop_unidentified`. Do not reorder ypm's
name-drop against its Place block (BUG33 does). If M35 is approved, make
its three edits here.

**Must stay identical.** As M3b.

**Docs.** None.

**Not verifiable locally.** The comparison: ils, yuag, ypm.

**Size.** 1 day.

## M4a. `Mapper.wrap`

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`. Every
configured external mapper's `return {"identifier": ...}`.

**Confirm first.** `grep -rn "[\"']source[\"']:" lux_pipeline/sources
--include=mapper.py`: every return that builds the wrapper (both quote
styles; GeoNames has two). For each literal, check the one pipeline-configs
record naming the class has that `name` (`grep -l <Class>
../pipeline-configs/subs/sources_cache/*.json`); for a class named by two
records (`LcnafMapper`: lcnaf and lcdgt) the code must already use
`self.name`.

**Steps.**
1. A test per mapper class is too much: one test that `Mapper.wrap("x",
   {"a": 1})` on a mapper named `n` gives `{"identifier": "x", "data":
   {"a": 1}, "source": "n"}` in that key order.
2. `Mapper.wrap(self, identifier, data)`; each return calls it with the
   identifier and data it uses now.

**Must stay identical.** The wrapper's three values for every record. The
comparison: every external source. If `mapcmp2.py` reports Wikidata
differing only in key order, that is this PR's one expected difference:
say so, and confirm the stored row is the same.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

## M4b. One `guess_type` contract

**After.** M4a merged. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`process/base/index_loader.py`: `IndexLoader.rows`. Every `def guess_type`
under `sources/` for a configured source, and every caller of each.

**Confirm first.** `grep -rn "guess_type(" lux_pipeline`: every definition
and call. For each definition note what it returns (string, class, pair,
None); for each call note what it does with the result. BUG36 (Pleiades)
changes one of these: if it has merged, start from its result; if not, do
not fix it here (keep `transform`'s comparison behaving as today).

**Steps.**
1. A test: for each configured mapper class, `guess_type` of a small
   fixture returns a `str` naming a `model` class, or None.
2. `Mapper.guess_type(self, data)` returning None, with the docstring.
3. Each override returns `cls.__name__`; each caller that wants the class
   does `getattr(model, name)`. `BnfXmlMapper.guess_type(rec, ident)` ->
   `class_and_name`; `ViafMapper.guess_type(rec, nameType)` ->
   `_class_for`.

**Must stay identical.** Every mapped record and every index row. The
comparison: every external source. An index build of one source compared
(the coordinator's choice of how).

**Docs.** The "`process/base/mapper.py`" section; "`artifacts/indexes.py`,
... `process/base/index_loader.py`" if it mentions the fallback.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

## M5. `Mapper.drop_impossible_lifespan`

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`sources/lc/mapper.py`, `getty/mapper.py`, `dnb/mapper.py`,
`bne/mapper.py`, `oclc/mapper.py`: the block after `okay =
test_birth_death(...)`.

**Confirm first.** `grep -rn -A7 "test_birth_death(" lux_pipeline/sources`:
the five crom copies are the same but for the variable name; the Cleaner's
is the dict form and is not changed.

**Steps.**
1. A test: a `model.Person` born after dying loses both events; one with a
   possible lifespan keeps them; one with no dates is untouched.
2. `Mapper.drop_impossible_lifespan(self, top)` with the verbatim body
   (`except Exception: pass`); each site calls it under the condition it
   has now.

**Must stay identical.** The comparison: lcnaf, lcdgt, ulan, dnb, bne,
viaf.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

## M6a. LC: `_date_text`, `_place_of`, `_root`

**After.** BUG9 merged. Rob's answer to M6.

**Files and symbols.** `sources/lc/mapper.py`: `LcMapper.transform`,
`LcshMapper.transform` and `LcnafMapper.transform` (its two callers),
`LcnafMapper.process_rwo` (the birth, death, establish and terminate date
blocks; the two place blocks). `tests/test_lc_graph_root.py`,
`test_lc_equivalents.py`.

**Confirm first.** After BUG9: `diff` the two place blocks with
`birth`/`death`, `bpid`/`dpid`, the property names and the event call
normalised; the remaining differences must be only the event's text and
fields. `diff` the four date blocks the same way. If anything else
differs, report it and keep that site out of the helper.

**Steps.**
1. Tests on `main`: `_date_text`'s shapes (str; list of str; dict with
   `rdfs:label` str, list, dict; dict with `@value`; `(edtf)` prefix) as
   whole-record fixtures through `transform`; the place block with a dict
   with `@id`, a blank node with a label, a label with a parenthetical, a
   string (assert today's result, a raise included).
2. `_date_text`, `_place_of` on `LcnafMapper`. `_place_of` must leave a
   string-valued place behaving as it does after BUG9.
3. `LcMapper.transform` -> `_root`; delete its lazy `self.acquirer`
   (confirm `get_reference` sets it: `process/base/mapper.py`).

**Must stay identical.** The comparison: lcnaf, lcsh, lcdgt, against a
tree with BUG9.

**Docs.** None (no section for `sources/lc/`; add one only if the PR
changes what a reader must know).

**Not verifiable locally.** The comparison.

**Size.** 1 day.

## M6b. LC: `process_rwo`'s sections; `LcshMapper.transform`

**After.** M6a merged.

**Files and symbols.** `sources/lc/mapper.py`: `process_rwo`,
`LcshMapper.transform`.

**Confirm first.** For each section of `process_rwo`, the locals it reads
that an earlier section set (expected: `act`, set by field-of-activity and
read by the activity dates; `birth` / `death` inside M6a's helper). Any
other is a leak: report it, and reproduce it by passing the value.

**Steps.** `_gender`, `_activities` (field of activity and activity
dates), `_occupations`, `_affiliations`, `_corporate_dates`;
`_label_text(node)` only at label sites whose code is the same after
normalising names (the `["@value"]` site keeps its own line);
`LcshMapper._broader`, `_components`.

**Must stay identical.** As M6a.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

## M7a. `WdMapper`: tables as class constants

**After.** None.

**Files and symbols.** `sources/wikidata/mapper.py`: `guess_type`.

**Confirm first.** Read the three literals. Count `P2046` and `P1566` in
`prop_dist` (expected: twice each). Confirm no literal's values depend on
`self` or `data`.

**Steps.**
1. Tests on `main`: `guess_type` for a record of each class by `P31`; by
   property vote; a tie (assert which class wins); a record with only
   `P2046` (assert its vote is 2); no signal (Type).
2. `INSTANCE_OF_CLASSES`, `PROPERTY_SIGNALS`, `SIGNAL_CLASSES` on the
   class, same entries in the same order, duplicates included;
   `_class_from_instance_of`, `_class_from_properties`.
3. One fixture record per class through `transform`.

**Must stay identical.** The comparison: wikidata. An index build's rows
if `guess_type` is reached from `IndexLoader` (see M4b).

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M7b. `WdMapper`: sections

**After.** M7a merged. BUG4 merged if approved (it edits `process_period`
/ `process_event` nearby).

**Files and symbols.** `sources/wikidata/mapper.py`:
`process_humanmadeobject`, `process_place`.

**Confirm first.** Mark the sections and their shared locals. Note
`broader.extend(...)` in `process_place` mutates the row's list: keep it.

**Steps.** `hmo_production`, `hmo_identifiers`, `hmo_dimensions`,
`hmo_encounter`, `place_bounds`, `place_point`; the two type maps as class
constants; delete the `if 0:` block.

**Must stay identical.** The comparison: wikidata.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M8a. `Cleaner.process_names` as methods

**After.** P0b working; M1 merged.

**Files and symbols.** `sources/lux/final/mapper.py`: `process_names`.

**Confirm first.** Mark the seven sections; for each list the locals it
reads from earlier ones (expected: the type dicts and ids, `llm_primaryname`
and `llm_sortname`, `lang_names`, `sort_name_langs`, `primary_name_langs`,
`remove` reused, `target`). Note where the type dicts are appended into
`data`.

**Steps.**
1. P0a's Cleaner name cases pass on `main`; add any section without one.
2. `name_types()` building new dicts per call; `llm_names`,
   `names_by_language`, `settle_primary`, `settle_sort`, `ensure_a_name`,
   `name_score`. Every bare `except:` kept.

**Must stay identical.** Every merged record's `identified_by`, order
included. Unit: P0a. databox_dev: `mergecmp.py`.

**Docs.** The "`sources/lux/final/mapper.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1-2 days.

## M8b. `Cleaner.transform` as methods

**After.** M8a merged. BUG5 merged if approved (it may edit the Place
parent block).

**Files and symbols.** `sources/lux/final/mapper.py`: `transform`,
`set_timespan_defaults`.

**Confirm first.** `grep -n "set_timespan_defaults(" lux_pipeline`: the
callers and how they pass `event`.

**Steps.** `dedupe`, `default_timespans`, `drop_self_references`,
`prune_place_parents`; M25's three edits.

**Must stay identical.** As M8a.

**Docs.** The same section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Half a day.

## M9. Reconcilers' name tables built once

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/reconciler.py`: `Reconciler.
extract_names`. `sources/getty/reconciler.py`: `AatReconciler.
extract_names`.

**Confirm first.** Read both; the tables depend only on `self.configs`.
Find the comment that relies on dict order.

**Steps.** A test of `extract_names` on a record with names in three
languages for each class, on `main`. `_name_tables()` on each, cached on
the instance at first use (not in `__init__`: `self.configs.external
["aat"]` may not be built then). The two tables stay different.

**Must stay identical.** `extract_names`'s result, order included. The
reconcile assertions comparison; one name index built by both trees and
compared.

**Docs.** None.

**Not verifiable locally.** Both comparisons.

**Size.** 2 hours.

## M10. `GettyMapper`: three helpers, `UlanMapper.transform`

**After.** BUG2 and BUG11 merged (BUG49 and BUG50 too, if approved: they
edit the statement language pick and the `broader` list in these lines).

**Files and symbols.** `sources/getty/mapper.py`: `process_getty_name`,
`process_getty_statement`, `AatMapper.transform`, `UlanMapper.transform`,
`TgnMapper.transform`.

**Confirm first.** `diff` the two language blocks (the `break` is in one
only); the two broader blocks; the two classification loops.

**Steps.** Fixture tests for one AAT, one ULAN person, one ULAN group, one
TGN record, plus a name and a statement whose language label is a list of
two short codes (assert first for the name, last for the statement).
`_language_code(js, first)`, `_broaders(rec)` (keeping the in-place
`extend`), `_classify(rec, top, meta)`, `UlanMapper._lifecycle`,
`_activities`.

**Must stay identical.** The comparison: aat, ulan, tgn.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

## M11. `DnbMapper`: home page, `handle_person`, `transform`

**After.** BUG28, BUG29 and M5 merged.

**Files and symbols.** `sources/dnb/mapper.py`: `handle_person`,
`transform`, `handle_lds` (read only).

**Confirm first.** Read the two home page blocks; confirm they differ as
the review says. `unknowns = []` is followed by a loop over it.

**Steps.** Fixture tests (a person, a corporate body, a place, an LDS
record). `_homepage` (used by `transform` only), `_birth`, `_death`,
`_activity`, `_person_classes`, `_names`, `_depictions`, `_equivalents`;
delete the `unknowns` loop.

**Must stay identical.** The comparison: dnb.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

## M12. `BnfXmlMapper`: `_about`, `_first`

**After.** BUG18 merged (BUG51 and BUG52 too, if approved).

**Files and symbols.** `sources/bnf/mapper.py`: `BnfXmlMapper.guess_type`,
`handle_person`, `handle_place`, `handle_group`, `handle_common`.

**Confirm first.** `grep -n "#about" lux_pipeline/sources/bnf/mapper.py`:
four in `BnfXmlMapper`, one with `//`. For each "first value" site note
whether it is guarded by a `try` or an `if`; `_first` must fail the same
way at each (if they differ, `_first` raises and each site keeps its
guard).

**Steps.** Fixture tests (person, group, place, concept). `_about`,
`_first`. `//foaf:gender` is not changed.

**Must stay identical.** The comparison: bnf.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M13. `BneMapper.handle_person` as methods

**After.** BUG6, BUG16, BUG17 and M5 merged (or Rob's word that this goes
first).

**Files and symbols.** `sources/bne/mapper.py`: `handle_person`.

**Confirm first.** Mark the sections; `d` from the birth block is read by
the death block.

**Steps.** A person fixture. `_names`, `_equivalents`, `_lifecycle`,
`_person_classes`.

**Must stay identical.** The comparison: bne.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M14. `OrcidMapper.transform` as methods

**After.** BUG15 merged.

**Files and symbols.** `sources/orcid/mapper.py`: `transform`.

**Confirm first.** Read `transform` whole; mark its sections (the review
read only its head and tail); `diff` the employment and membership blocks.

**Steps.** A fixture with names, a biography, two external ids, an
employment and a membership. `add_names`, `add_biography_and_links`,
`add_external_ids`, `add_distinctions`, `add_affiliations`.

**Must stay identical.** The comparison: orcid.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M15. `GnMapper.transform` as methods

**After.** BUG14 merged.

**Files and symbols.** `sources/geonames/mapper.py`: `transform`.

**Confirm first.** Read the name gathering; list what it reads from the
XPath results above it.

**Steps.** An RDF fixture with official, alternate and short names in two
languages, and one with no `gn:name`. `names(feature)`, `add_names(top,
pnames, anames)`.

**Must stay identical.** The comparison: geonames (RDF rows in the sample;
if the sample has none, the coordinator adds some).

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

## M16. `PleiadesMapper.parse_place` as methods

**After.** None (BUG36 touches `guess_type` and `transform`, not
`parse_place`; if it is open, wait for it).

**Files and symbols.** `sources/pleiades/mapper.py`: `parse_place`.

**Confirm first.** Mark the sections.

**Steps.** A fixture with three names, a geometry, a connection.
`add_names`, `add_geometry`, `add_connections`.

**Must stay identical.** The comparison: pleiades.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

## M17. `WofMapper.transform` as methods

**After.** BUG12, BUG13 and BUG21 merged (BUG43 and BUG44 too, if approved).

**Files and symbols.** `sources/wof/mapper.py`: `transform`.

**Confirm first.** Read `transform` as those two fixes left it; mark the
sections; list the locals each geometry section reads (`bbox`, `point`,
`coords`).

**Steps.** Fixtures: a polygon, a point-only record, a box-only record.
`add_names`, `add_concordances`, `add_parent`, `bounding_box`,
`representative_point`, `polygon`, `box_polygon`.

**Must stay identical.** The comparison: wof.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

## M18. `RorMapper.transform`: `dated_event`, methods

**After.** BUG3 merged.

**Files and symbols.** `sources/ror/mapper.py`: `transform`.
`process/base/mapper.py`: `dated_event`, `time_span`.

**Confirm first.** In a Python shell: build the Formation by hand as the
code does for 1701 and by `dated_event(top, "formed_by", model.Formation,
"1701")`; compare `model.factory.toJSON` of both, key order included. Try
a three-digit year and a year before 1000. If any differs, do only the
methods.

**Steps.** A fixture (v2 record with `established`). The `dated_event`
call if the check passed; `add_names`, `add_places`, `add_links`.

**Must stay identical.** The comparison: ror.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

## M19. `Mapper.language(code)`

**After.** M16 merged. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`sources/pleiades/mapper.py` (two sites), `sources/gbif/mapper.py` (one).

**Confirm first.** In a shell: `[k for k in mapper.process_langs if len(k)
== 3]` and whether each is a key of `lang_three_to_two`. If a three-letter
key of `process_langs` is not in the table, GBIF's result would change:
stop and report.

**Steps.** A test of `language("eng")`, `("en")`, `("xxx")`, `("")`.
`Mapper.language`; the three sites.

**Must stay identical.** The comparison: pleiades, gbif.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 1 hour.

## M20. `Mapper.parse_xml` with a failure policy

**After.** M14 and M15 merged. Rob's yes (the recommendation is no).
**BASE CLASS.**

**Files and symbols.** `process/base/mapper.py`: `parse_xml`.
`sources/orcid/mapper.py`: `get_dom` and `transform`'s root lookup.
`sources/geonames/mapper.py`: `transform`'s parse, `self.namespaces`.
`tests/test_mapper_parse_xml.py`.

**Confirm first.** `grep -rn "parse_xml(" lux_pipeline`: the existing
callers (they keep `"raise"`). ORCID's event text and fields; GeoNames's
behaviour for unparseable XML (None) and for a missing root (IndexError).

**Steps.** Tests of the three policies in `test_mapper_parse_xml.py`.
`on_error` parameter; ORCID with `"event"` (same message and fields);
GeoNames with `"none"`, raising `IndexError` itself for a missing root;
`self.namespaces` -> `self.nss` (grep its uses).

**Must stay identical.** The comparison: orcid, geonames; ORCID's `maps`
events for an unparseable row.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

## M21. `JapanMapper`: `year_span`, one preamble

**After.** None.

**Files and symbols.** `sources/japan/mapper.py`: `NdlMapper`,
`JapanMapper.time_span`, `add_event`, `JapanMapper.transform`,
`JapanShMapper.transform`.

**Confirm first.** `grep -rn "time_span(" lux_pipeline/sources/japan`: the
callers of the override. `diff` the two preambles.

**Steps.** Fixtures for a person, a group and a subject heading. Rename to
`year_span`. `NdlMapper._begin(self, record, rectype, override)` only if
the two `rectype` rules can each be passed in without changing either; if
not, leave the preambles and say so.

**Must stay identical.** The comparison: japan, japansh.

**Docs.** `docs/modules.md` "`sources/japan/`, `artifacts/ndl.py`" if it
names `time_span`.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

## M22. `ViafMapper`: methods and `source_links`

**After.** Rob's VIAF decision.

**Files and symbols.** `sources/oclc/mapper.py`: `ViafMapper.transform`.
`sources/oclc/loader.py`: `index_key`, `ViafLoader.index_entries`.
`tests/test_viaf_loader.py`.

**Confirm first.** `diff` the two loops; list every difference (expected:
`to_plain_string`; how the cluster's class is found for the WKP check;
what is done with a link).

**Steps.** A mapping fixture with LC `n`, LC `s`, FAST, WKP of the right
and wrong class, DNB. `source_links` on the mapper; both callers use it;
`index_key` keeps only what the loop does not already do.
`process_names`, `process_equivalents`, `process_dates`. Delete `xml`,
and M32's two tables.

**Must stay identical.** `tests/test_viaf_loader.py`; `loadcmp2.py` and
the comparison for viaf.

**Docs.** None.

**Not verifiable locally.** Both.

**Size.** 1 day.

## M23. The VIAF load and the Wikidata acquirer, option (b)

**Duplicate of BUG24: do BUG24's task, not this one.** This entry is the
structure side's statement of the same work; anything it has that BUG24's
task lacks (the count of clusters resolved by a live fetch) is added to
that PR.

**After.** M22 merged. Rob's VIAF decision, and (b).

**Files and symbols.** `sources/oclc/mapper.py`: `ViafMapper.__init__`
(`wikidata_config`). `sources/oclc/loader.py`: `ViafLoader`.
`process/base/loader.py`: how a loader refuses to start (`check`, or the
nearest hook). `docs/rebuild.md`.

**Confirm first.** How loads run on the build server: is `allow_network`
off? Count, in the last VIAF load's log, fetches made by the Wikidata
fetcher (expected none). If there are some, report the number before
changing anything: those clusters' rows will change.

**Steps.** `wikidata_config` and the Wikidata mapper as lazy properties. A
refusal when the Wikidata datacache is empty (a test with an empty and a
seeded cache). The Wikidata fetcher's `enabled` set False for the load and
restored after. The load order in `docs/rebuild.md`.

**Must stay identical.** `loadcmp2.py` for viaf with the same Wikidata
datacache.

**Docs.** `docs/rebuild.md`.

**Not verifiable locally.** `loadcmp2.py`.

**Size.** Half a day.

## M24. Commons licences through the wikimedia acquirer (a fix)

**After.** P0b working. Rob's answer.

**Files and symbols.** `sources/lux/final/mapper.py`:
`get_commons_license`, `process_images`. `process/base/acquirer.py`:
`acquire`. `tests/test_final_images.py`.

**Confirm first.** Read `get_commons_license` against `acquire`: list
every difference (expected: `post_mapping`; the tombstone; the
reidentify). `grep -rn '"data": {}' lux_pipeline/sources/lux/final`: the
tombstone and who reads it.

**Steps.** Tests on `main` for: recordcache hit; datacache hit; neither
(fetcher disabled). Replace the body with the acquirer call and the
reidentify; update the tests to the new behaviour, saying in the PR which
assertions changed.

**Must stay identical.** Every merged record outside `representation`. This
is a fix: the next paragraph says what changes.

**What changes, and how it is measured.** `representation` entries whose
wikimedia record a judgment, rule or fix matches; no tombstone rows
written. `mergecmp.py`: every differing file is listed in the PR with the
property that differs; all must be under `representation`.

**Docs.** The "`sources/lux/final/mapper.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Half a day.

## M25. Small things in the Cleaner

**After.** P0a merged. Not done separately if M8b is approved.

**Files and symbols.** `sources/lux/final/mapper.py`:
`set_timespan_defaults`, `transform` (`my_equivs`; the empty `elif`).

**Confirm first.** `grep -n "my_equivs\|set_timespan_defaults"
lux_pipeline/sources/lux/final/mapper.py`.

**Steps.** Rename `event` to `is_event` in the signature, body and
callers; delete `my_equivs` and the `elif ...: pass`.

**Must stay identical.** P0a.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 30 minutes.

## M26. `Mapper.extract_index_data`'s docstring

**Duplicate of IN1 (architecture): not done if IN1 is approved, since IN1
deletes the method.**

**After.** None.

**Files and symbols.** `process/base/mapper.py`: `extract_index_data`.
`process/base/loader.py`: its two uses.

**Confirm first.** `grep -rn "extract_index_data" lux_pipeline`: no
override in `sources/`.

**Steps.** Reword the docstring: what `Loader` does with the result today
(read the two sites), that no configured mapper overrides it, and nothing
about CSVs.

**Must stay identical.** Code untouched.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 15 minutes.

## M27. `get_wikidata_qid` out of `mapper_utils`

> Approved by Rob, 2027-01-01 (at BUG45): move. State: PR #748 open.

**After.** None. Rob's answer (move, or delete with `fast`).

**Files and symbols.** `process/utils/mapper_utils.py`: `get_wikidata_qid`.
`sources/fast/mapper.py`: the import and the call.

**Confirm first.** `grep -rn "get_wikidata_qid" lux_pipeline tests`: one
caller.

**Steps.** Move the function into `sources/fast/mapper.py` as a method of
that mapper, body unchanged; drop the `requests` import from
`mapper_utils` if nothing else there uses it.

**Must stay identical.** Nothing configured changes.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 15 minutes.

## M28. `validate_timespans`: an event, not a warning per record

> Approved by Rob, 2027-01-01 (at BUG48). State: PR #751 open.

**After.** None. Rob's answer.

**Files and symbols.** `process/utils/mapper_utils.py`:
`validate_timespans`. `log.py`: `event`.

**Confirm first.** `grep -rn "validate_timespans(" lux_pipeline`: the
callers. How `event` attaches the record (`about_record`): is the record
known where `validate_timespans` is called from a unit mapper's
`transform`?

**Steps.** A test that a record of an unlisted class raises one event with
`failure="no_timespan_paths"` and logs no WARNING. Replace the warning.

**Must stay identical.** Records. **Changes:** the log (fewer WARNING
lines; new event rows). Say so in the PR.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 30 minutes.

## M29. `test_birth_death`: one rule, two readers

**After.** M5 merged.

**Files and symbols.** `process/utils/mapper_utils.py`: `test_birth_death`.
`process/base/mapper.py`: `drop_impossible_lifespan`.
`sources/lux/final/mapper.py`: the lifespan block. `sources/fast/mapper.
py`.

**Confirm first.** `grep -rn "test_birth_death" lux_pipeline tests`.

**Steps.** A test of `lifespan_possible(begin, end)`: over 122 years; end
before begin; BC dates; an unparseable value (True). `lifespan_possible`
in `mapper_utils`; the base method reads the crom values; the Cleaner the
dict values; `test_birth_death` reduced to a call for `fast`, or removed
with `fast`'s call changed.

**Must stay identical.** The comparison: lcnaf, ulan, dnb, bne, viaf;
P0a's lifespan case; `mergecmp.py`.

**Docs.** None.

**Not verifiable locally.** The comparisons.

**Size.** 2 hours.

## M30. Dead code in `sources/wikidata/`

**After.** M7a merged.

**Files and symbols.** `sources/wikidata/base.py`: `WdConfigManager.
__init__` (`property_to_source`), `process_equivs`.
`sources/wikidata/loader.py`: the caller. `sources/wikidata/mapper.py`:
`process_all_langs`, `descs`, `self.acquirer = None`, `transform`'s lazy
acquirer.

**Confirm first.** `grep -rn "property_to_source\|process_all_langs\|
different_prop\|instance_of_prop\|disambiguations" lux_pipeline tests`;
`grep -rn "process_equivs" lux_pipeline tests`; `grep -n "descs"
lux_pipeline/sources/wikidata/mapper.py`. `Mapper.get_reference` sets the
acquirer (read it); confirm nothing in `WdMapper` reads `self.acquirer`
directly before a `get_reference` call.

**Steps.** Delete each. `process_equivs` returns the list of sames; the
loader's call changes.

**Must stay identical.** `tests/test_wikidata_loader.py`; the comparison:
wikidata.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

## M31. `WdLoader` no longer a `WdFetcher`

**After.** None.

**Files and symbols.** `sources/wikidata/loader.py`: `WdLoader`.
`sources/wikidata/fetcher.py`: `WdFetcher.post_process`.
`sources/wikidata/base.py`: `WdConfigManager`.

**Confirm first.** Read `post_process` whole: every `self.` it reads must
be on `WdConfigManager`. `grep -n "self\.\(session\|fetch\|headers\|
networkmap\|enabled\)" lux_pipeline/sources/wikidata/loader.py`: none.

**Steps.** Move `post_process` to `WdConfigManager` (or, if it reads
fetcher state, call the source's fetcher from the loader); `class
WdLoader(WdConfigManager, Loader)`; drop the `WdFetcher.__init__` call.

**Must stay identical.** `tests/test_wikidata_loader.py`; `loadcmp2.py`
for wikidata.

**Docs.** None. pipeline-configs: the class path is unchanged; say so.

**Not verifiable locally.** `loadcmp2.py`.

**Size.** 1 hour.

## M32. Dead tables in `ViafMapper.__init__`

**After.** None (done in M22 if that is approved first).

**Files and symbols.** `sources/oclc/mapper.py`: `datere`,
`ignore_sameas`.

**Confirm first.** `grep -rn "datere\|ignore_sameas" lux_pipeline tests`.

**Steps.** Delete both.

**Must stay identical.** Everything.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

## M33. `YcbaMapper`'s unused datacache

**After.** M3b merged.

**Files and symbols.** `sources/yale/ycba/mapper.py`: `__init__`.

**Confirm first.** `grep -n "datacache" lux_pipeline/sources/yale/ycba/
mapper.py`: the one line.

**Steps.** Delete `__init__`.

**Must stay identical.** Everything.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

## M34. `IpchMapper`'s copies of the base

**After.** None.

**Files and symbols.** `sources/yale/ipch/mapper.py`: `__init__`,
`should_merge_into`, `should_merge_from`.

**Confirm first.** `Mapper.should_merge_into` and `should_merge_from`
return True (`process/base/mapper.py`).

**Steps.** Delete the three.

**Must stay identical.** Everything.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

## M35. `YulMapper` housekeeping

**After.** M3b merged (done in M3c if that is approved).

**Files and symbols.** `sources/yale/library/mapper.py`: `__init__`,
`walk_multi`, the `remove` in a bare `try`.

**Confirm first.** `grep -n "walk_multi(\|top\b" lux_pipeline/sources/
yale/library/mapper.py`: `top` is not read in `walk_multi`.

**Steps.** The comment to the class docstring; delete `__init__`; drop
`top`; the warning to an `event("maps", ..., failure="representation")`.

**Must stay identical.** Records (the comparison: ils). **Changes:** one
warning becomes an event.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 30 minutes.

## M36. `wikipedia/loader.py`'s `Loader` alias

**After.** None.

**Files and symbols.** `sources/wikipedia/loader.py`: `Loader =
WpLoader`.

**Confirm first.** `grep -rn "wikipedia.loader.Loader\|wikipedia\.loader
import Loader" lux_pipeline tests docs ../pipeline-configs`: none.

**Steps.** Delete the line. `LUX_BASEPATH=../pipeline-configs/system lux
config check`.

**Must stay identical.** Everything.

**Docs.** None. pipeline-configs: no change.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

# Added at assembly (2026-12-25)

## P20. `merge_slice` and `reconcile_slice`: not to be done

**After.** Not started: the recommendation is "don't" (CLAUDE.md: the loops
in `process/phases/` are not edited).

**Files and symbols.** `process/phases/merge.py`: `merge_slice`.
`process/phases/reconcile.py`: `reconcile_slice`.

**Confirm first.** Nothing to confirm unless Rob lifts the rule.

**Steps.** None. If Rob decides otherwise, this entry is rewritten first:
P0b for merge and the reconcile assertion comparison are prerequisites,
and no `with timer.stage(...)` block is cut.

**Must stay identical.** Everything: no change is made.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** None.

## M37. `Cleaner`: the `wikimedia` source on first use

**After.** None; **one PR with M1** if both are approved (same
constructor). Before M24. Rob's answer (warning, or a refusal in
`MergeManager.check`).

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.__init__`
(the `self.wikimedia` line), `get_commons_license`, `process_images` (its
caller). `tests/test_final_images.py` (builds the Cleaner with
`object.__new__` and sets `wikimedia` by hand). `tests/webui_fixtures.py`
(whether the fixture has a `wikimedia` record).

**Confirm first.** `grep -n "self\.wikimedia" lux_pipeline/sources/lux/final/mapper.py`:
one assignment in `__init__`, the reads all inside `get_commons_license`.
`grep -rn "\.wikimedia\b" tests | grep -v "external\["`: tests that assign
`cleaner.wikimedia = {...}` must keep working (a property with a setter,
or a plain attribute filled on first read, as M1 does for `metatypes`).

**Steps.**
1. Tests: a `Config` from `make_configs(tmp_path, instantiate=True)` with
   the `wikimedia` record removed instantiates (today `KeyError`); its
   Cleaner's `get_commons_license("X.jpg")` returns None and logs one
   warning for two calls; with the record present, the result is what
   `tests/test_final_images.py` pins today.
2. `wikimedia` as a lazy attribute; `get_commons_license` returns None
   when it is None.
3. `yuid_personname.lmdb` and the code that reads it are not touched.

**Must stay identical.** Every merged record on an installation with a
`wikimedia` source. Unit: step 1 and `tests/test_final_images.py`
unchanged. databox_dev: `mergecmp.py` (P0b) when it exists; until then,
say so in the PR.

**Docs.** `docs/modules.md`: the "`sources/lux/final/mapper.py`" section M1
adds (what the Cleaner reads and when).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 10 lines + tests; an hour, inside M1's PR.

## M38. `QleverMapper.transform`: not to be done

**After.** Not started: the recommendation is "don't".

**Files and symbols.** `sources/lux/qlever/mapper.py`:
`QleverMapper.transform`.

**Confirm first.** Nothing unless Rob decides otherwise; then an export
timing on databox_dev before any change.

**Steps.** None. If Rob decides otherwise: one PR per record class's
section, the local bindings passed as one small object, each checked by
the 37 existing tests unchanged and P0b's N-Triples output.

**Must stay identical.** Every triple and its order in the file.

**Docs.** None.

**Not verifiable locally.** Export timing; a full export diff.

**Size.** None now; a week if done.

## M39. Bare `except:` in the mappers: not to be done as a sweep

**After.** Not started: the recommendation is "don't". The sites inside
BUG29, BUG37 and BUG52 are changed by those items; SEC38 does the fetcher,
collector and harvester sites.

**Files and symbols.** The eleven files and counts in the review item.

**Confirm first.** `grep -rn '^\s*except:' lux_pipeline/sources lux_pipeline/process/merger.py lux_pipeline/process/reidentifier.py | wc -l`.

**Steps.** None. If Rob decides otherwise: `except Exception` at every
site (never a named exception: that is a behaviour change per site), in
one PR per file after that file's moves have merged; widen SEC38's test in
`tests/test_untrusted_input.py` to the file.

**Must stay identical.** Every record: `mapcmp2.py` zero diff for the
source; P0b for `final/mapper.py`, `merger.py` and `reidentifier.py`.

**Docs.** None.

**Not verifiable locally.** The comparisons.

**Size.** One word a site; the comparisons are the cost.
