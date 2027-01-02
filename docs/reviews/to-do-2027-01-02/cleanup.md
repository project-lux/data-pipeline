# To do: cleanup

Dead code, unused functions, stale or wrong comments and docstrings, commented-out code.

44 entries, most urgent first: Rob's "high priority", then the source's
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

### P1. `Reidentifier`: dead state removed

- **Ids:** `P1` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 1
- **Source says it needs:** Nothing.

**On main (checked 2027-01-02).** The test lines are now also in `tests/test_reidentifier_batching.py:137, 139` (`r.use_slug = True`, `r.equivalent_refs = True`): delete those too.

**Now.** `process/reidentifier.py:26-27, 35-36`: `self.collector = None`,
`self.reconciler = None`, `self.use_slug = True`, `self.equivalent_refs =
True`; `:60-65` `find_slug`. Grep of `lux_pipeline/`: nothing reads any of
them (`find_slug` reads `use_slug`; nothing calls `find_slug`).
`tests/test_determinism_fixes.py:172, 174` sets two of them on a hand-built
instance. In `process_entity`, `all_equivs = []` at `:308` is followed by
`return result`.

**Problem.** A reader of the class that rewrites every id in every merged
record has to prove to themself that five of its attributes do nothing.

**Proposed.** Delete the four attributes, `find_slug`, the dead assignment,
and the two lines in the test.

**Benefit.** Fourteen lines fewer in a file where every line is suspect.

**Risk: L.** No output change; merge. Checked by the existing reidentifier
tests.

**Decision.** None.

#### Task P1. `Reidentifier`: dead state removed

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

### P2. The dead `networkmap` chain removed

- **Ids:** `P2` (assessment structure)
- **Status:** Awaiting Rob's decision: (a) remove the whole chain, which edits the `def` line and one set-up line of `phases/reconcile.py`, or (b) stop at `Collector` and `Reconciler`. Recommended: (a), remove the whole chain.
- **Priority:** 1
- **Source says it needs:** Nothing (Rob's choice of a or b).

**Now.** `process/collector.py:6` `def __init__(self, config, idmap=None,
networkmap=None)` ignores its `networkmap` and at `:15` does
`self.networkmap = config.instantiate_map("networkmap")["store"]`, which no
method of `Collector` reads. `process/reconciler.py:15`
`Reconciler.__init__(self, config, idmap, networkmap, ...)` exists to pass it
on (`:36`). `process/phases/reconcile.py:211` `reconcile_slice(cfgs, idmap,
networkmap, to_do, ...)` takes it to pass it on (`:236`).
`process/tasks/reconcile_task.py:245` and `cli/viz.py:168` instantiate the
store only to pass it. Fetchers get the map from `Config.give_networkmap`
(`config.py:961-971`), which builds it if it is not built.

**Problem.** A parameter in four signatures, two of them in the reconcile
path, that does nothing; and a store instantiated in a constructor for no
reader.

**Proposed.** Remove the parameter from `Collector.__init__`,
`Reconciler.__init__` and `reconcile_slice`, the attribute at
`collector.py:15`, and the two `instantiate_map("networkmap")` lines in the
callers. `reconcile_slice`'s `def` line and its first set-up line (`:236`)
change; nothing below `# --- set up environment ---`'s block does.

**Benefit.** The reconcile entry point says what it uses.

**Risk: L.** Reconcile; no output change. One side effect goes: a
configuration with no `networkmap` map store today fails in
`Collector.__init__` ("No such map store config") even when no fetcher would
use it; afterwards it fails only when a fetcher is built. The live
configuration has the store.

**Decision.** (a) Remove the whole chain, which edits the `def` line and one
set-up line of `phases/reconcile.py` (recommended; neither is the loop), or
(b) remove it from `Collector` and `Reconciler` only and leave
`reconcile_slice` taking an argument it drops. (b) keeps a dead parameter in
the phase file for the sake of not touching it.

#### Task P2. The dead `networkmap` chain removed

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

### IN1. Remove the dead TSV "index data" files

- **Ids:** `IN1` (assessment architecture; from LDR-1), `M26` (assessment structure: marked a duplicate of IN1; it is done only if IN1 is refused)
- **Status:** Awaiting Rob's decision: approve removing `Mapper.extract_index_data` and the TSV files (**BASE CLASS**: `Mapper` loses a method nothing overrides). Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 1
- **Source says it needs:** Nothing before it. BASE CLASS. Shares files with other items (merge in this order, never two open together): `process/base/mapper.py`, `process/reconciler.py`, `process/collector.py`: IN1 (`mapper.py`), AR5b, IN35 (`reconciler.py`: `enable_debug`); `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: fix; risk: L; base class: **yes**):

LDR-1. The structure fragment's M26 rewords the docstring of
`Mapper.extract_index_data`, the method this item deletes: M26 is marked a
duplicate of this item and is done only if this one is refused.

**Now.** `process/base/loader.py:1047-1067`: `open_temp_files` opens
`<temp_dir>/<source>_{labels,equivs,diffs}_<slice>.tsv` for every source
with a `reconcile_label` or `reconcile_id` index; its docstring says
"Nothing reads these files yet". `post_store_record` (`:1009-1017`) writes
`mapper.extract_index_data(record)` into them; the only definition in the
package is the base's (`process/base/mapper.py:253`), which returns `{}`.

**Problem.** Every load creates empty files under `temp_dir` that nothing
reads or removes.

**Proposed.** Remove `open_temp_files`, `close_temp_files`,
`temp_file_handles`, the block in `post_store_record`, the two calls
(`:1301, :1328`) and `Mapper.extract_index_data`, with its three test
assertions and `tests/test_loader_dsl.py:408-428`'s cases.

**Benefit.** 45 lines and a side effect gone.

**Risk: L.** A fix: the empty files are no longer created. The datacache is
written by `store_record`; the index rows by `index_row_writers`.

**Decision.** **BASE CLASS**: `Mapper` loses a method nothing overrides.

**Task** (Remove the dead TSV "index data" files (fix) **BASE CLASS**):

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
(`tests/test_loader_dsl.py:408-428`'s cases;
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

#### The same item in assessment 2026-12-25, structure: M26. `Mapper.extract_index_data`'s docstring

- **Ids:** `M26` (assessment structure), `IN1` (assessment architecture)
- **Status:** Awaiting Rob's decision at IN1 (architecture), its duplicate: IN1 deletes `Mapper.extract_index_data` and the dead TSV files (recommended yes). M26 is done only if IN1 is refused. Not done: the method and its docstring are unchanged on main.
- **Priority:** 3
- **Source says it needs:** Only if IN1 is refused.

**Duplicate of IN1 (architecture fragment); not implemented separately.**
IN1 (priority 1) deletes `Mapper.extract_index_data` and the dead TSV files
its docstring talks about. This item is done only if IN1 is refused.

**Now.** `process/base/mapper.py:253-262`: the docstring says "No mapper
implements it and nothing reads these files yet; the wikidata and viaf
loaders still write their own equivs CSVs." `Loader` does call it
(`process/base/loader.py:1010`, and `:1052` tests for it), and the wikidata
and viaf loaders have written index rows through `index_entries` since
147be96d, not CSVs.

**Problem.** A comment that sends a reader looking for CSV files that do
not exist.

**Proposed.** Reword to what is true: what the loader does with the
result, and that no configured mapper overrides it. Whether the method and
its two call sites in `Loader` should be deleted is the architecture
fragment's IN1, which proposes exactly that.

**Benefit.** A true comment.

**Risk: L.** A docstring.

**Decision.** None.

#### Task M26. `Mapper.extract_index_data`'s docstring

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

### M25. Small things in the Cleaner

- **Ids:** `M25` (assessment structure)
- **Status:** Awaiting Rob's decision: whether to also take the three AAT literals from the globals after checking the live `globals` record gives the same ids. Recommended: not now. If M8b is approved these three edits are made in it.
- **Priority:** 3
- **Source says it needs:** After P0a (or done in M8b).

**Now.** `sources/lux/final/mapper.py`:

- `:171`, `:183`, `:196`: the three name-type dicts carry an AAT id as a
  literal, each marked "FIXME: use global", beside `self.globals[...]`
  lookups for the same concepts at `:162-164`;
- `:667`: `set_timespan_defaults(self, timespan, event=False)`: the
  parameter shadows the `event` function the module imports;
- `:918`: `my_equivs` is assigned and never read;
- `:945-946`: an `elif` whose body is `pass`;
- bare `except:` at `:107`, `:132`, `:259`, `:271`, `:287`, `:292`, `:383`,
  `:427`, `:802`, `:897`.

**Problem.** Tidiness in the code every merged record passes through; the
shadowed name is a trap for the next person to add an `event(...)` call
there.

**Proposed.** Rename the parameter `is_event` (one caller, `:869-880`);
delete `my_equivs` and the empty `elif`. The three literals stay: replacing
them with `self.configs.globals_cfg` values is identical only if the
globals resolve to the same three AAT ids, which is a property of the
configuration, not the code. The bare `except:`s stay: narrowing one
changes which errors are swallowed.

**Benefit.** Three traps fewer.

**Risk: L.** Merge. Identical (a rename and two deletions of dead code);
P0a.

**Decision.** Whether to also take the three literals from the globals
after checking the live `globals` record gives the same ids. Recommended:
not now. If M8b is approved these three edits are made in it and this item
is closed with it.

#### Task M25. Small things in the Cleaner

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

### M30. Dead code in `sources/wikidata/`

- **Ids:** `M30` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** After M7a.

**Now.**

- `wikidata/base.py:167-180`: `WdConfigManager.__init__` builds
  `self.property_to_source` from every source's `wikidata_property`. Grep:
  nothing reads it.
- `wikidata/base.py:208-233`: the second half of `process_equivs` builds
  `diffs` from `P1889`. Its only caller, `wikidata/loader.py:45`, is
  `sames, _ = self.process_equivs(...)`. (Different-from pairs come from
  the `wikidata_differents` artifact now.)
- `wikidata/mapper.py:21`: `self.process_all_langs = False`, never set
  elsewhere, so the first half of the test at `:335` is always False and
  the block at `:361-367` never runs; `descs` (`:352, 356, 364`) is filled
  and never read.
- `wikidata/mapper.py:19` `self.acquirer = None` and `:1033-1034` (`if not
  self.acquirer: self.acquirer = self.config["acquirer"]`): `Mapper.
  __init__` sets the first and `Mapper.get_reference` does the second.

**Problem.** Dead state in the largest external mapper.

**Proposed.** Delete all four. `process_equivs` returns `sames` only; its
caller changes with it. `different_prop`, `instance_of_prop` and
`disambiguations` (`:184-186`) go if nothing else reads them (the task
greps).

**Benefit.** About fifty lines.

**Risk: L.** Mapping and load of wikidata. Identical (`mapcmp2.py`;
`tests/test_wikidata_loader.py`).

**Decision.** None.

#### Task M30. Dead code in `sources/wikidata/`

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

### M32. Dead tables in `ViafMapper.__init__`

- **Ids:** `M32` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not) (can be done whatever the VIAF decision is).
- **Priority:** 3
- **Source says it needs:** Nothing (done in M22 if that is approved first).

**Now.** `sources/oclc/mapper.py:16`: `self.datere =
re.compile("^[0-9-]+$")`; `:18-23`: `self.ignore_sameas`, four BnF URIs.
Grep of `sources/oclc/`: each appears on its own line only.

**Problem.** Two tables that read as rules the mapper applies.

**Proposed.** Delete both.

**Benefit.** Nine lines.

**Risk: L.** Identical.

**Decision.** None; can be done whatever the VIAF decision is. If M22 is
approved it is done there.

#### Task M32. Dead tables in `ViafMapper.__init__`

**After.** None (done in M22 if that is approved first).

**Files and symbols.** `sources/oclc/mapper.py`: `datere`,
`ignore_sameas`.

**Confirm first.** `grep -rn "datere\|ignore_sameas" lux_pipeline tests`.

**Steps.** Delete both.

**Must stay identical.** Everything.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

### M33. `YcbaMapper` takes a datacache it never uses

- **Ids:** `M33` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** After M3b.

**Now.** `sources/yale/ycba/mapper.py:12-14`: `__init__` sets
`self.datacache = self.configs.internal["ycba"]["datacache"]`. Nothing in
the mapper reads it. It names the source `"ycba"` literally, so the class
cannot be configured under another name, and it reads another component at
construction (the construction-order question the architecture section's
proposal A is about).

**Problem.** A dependency on construction order for nothing.

**Proposed.** Delete `__init__` (it then only calls the base).

**Benefit.** One fewer cross-component read in a constructor.

**Risk: L.** Identical.

**Decision.** None.

#### Task M33. `YcbaMapper`'s unused datacache

**After.** M3b merged.

**Files and symbols.** `sources/yale/ycba/mapper.py`: `__init__`.

**Confirm first.** `grep -n "datacache" lux_pipeline/sources/yale/ycba/
mapper.py`: the one line.

**Steps.** Delete `__init__`.

**Must stay identical.** Everything.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 10 minutes.

### M34. `IpchMapper` copies the base's `should_merge_*`

- **Ids:** `M34` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `sources/yale/ipch/mapper.py:5-12`: `__init__` that only calls
the base; `should_merge_into` and `should_merge_from` that return True,
which is what `Mapper`'s return (`process/base/mapper.py:224-228`).

**Problem.** Three methods that say the default.

**Proposed.** Delete the three.

**Benefit.** The class shows only what IPCH does differently.

**Risk: L.** Identical.

**Decision.** None.

#### Task M34. `IpchMapper`'s copies of the base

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

### M35. `YulMapper` housekeeping

- **Ids:** `M35` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** After M3b (done in M3c if that is approved).

**Now.** `sources/yale/library/mapper.py:36-44`: `__init__` calls the
base, sets `self.config = config` (the base does), and holds seven lines
of comment about where two former tables went; `:46` `walk_multi(self,
node, top=False)`: `top` is never read (the task confirms); `:118-123`:
`data[key].remove(d)` in a bare `try` with `logger.warning(f"Failed to
remove {d} from {data[key]}")`, a per-record warning.

**Problem.** A constructor that is a comment; an unused parameter; a
warning per record.

**Proposed.** The comment moves to the class docstring and `__init__`
goes; `top` goes from `walk_multi` and its callers; the warning becomes an
`event("maps", ..., failure="representation")`.

**Benefit.** Tidiness in the mapper of the largest source.

**Risk: L.** Mapping of ils. Identical records (`mapcmp2.py` for ils); the
log changes for the one warning.

**Decision.** None. If M3c is approved these are made in it.

#### Task M35. `YulMapper` housekeeping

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

**Not verified (source).** `YulMapper.walk_multi`'s body (that `top` is never read).

### M36. `wikipedia/loader.py`: `Loader = WpLoader`

- **Ids:** `M36` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `sources/wikipedia/loader.py:22`: `Loader = WpLoader`, an alias
at module level. The live record (`wikipedia.json`) names
`sources.wikipedia.loader.WpLoader`.

**Problem.** A compatibility alias; CLAUDE.md: "No old path is kept
working."

**Proposed.** Delete the line, after grepping pipeline-configs (`subs/`
and `system/`), `docs/` and `tests/` for `wikipedia.loader.Loader`.

**Benefit.** One name for the class.

**Risk: L.** None if no record names the alias; `lux config check` on the
live configuration confirms.

**Decision.** None.

#### Task M36. `wikipedia/loader.py`'s `Loader` alias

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

**Not verified (source).** That no pipeline-configs record names `wikipedia.loader.Loader` (the task greps).

### M39. Bare `except:` in the mappers, the merger and the reidentifier

- **Ids:** `M39` (assessment structure); related `SEC38` (assessment security)
- **Status:** Awaiting Rob's decision: sweep the bare `except:`s. Recommended: **don't** as a sweep.
- **Priority:** 3
- **Source says it needs:** Not started. If done: after the moves in each file.

**On main (checked 2027-01-02).** Since: SEC38's collector sites (PR #744), BUG29 (PR #731) and BUG52 (PR #753) have merged. Today's count in the eleven files is 56: `final/mapper.py` 10, `merger.py` 11, `lc` 7, `dnb` 6, `bnf` 5, `getty` 5, `oclc` 3, `geonames` 3, `reidentifier.py` 3, `wikidata` 2, `bne` 1.

**Now.** `grep -c '^\s*except:'` at `2dba8fb9`: `sources/lux/final/mapper.py`
10, `process/merger.py` 11, `sources/lc/mapper.py` 7, `sources/dnb/mapper.py`
7, `sources/bnf/mapper.py` 5, `sources/getty/mapper.py` 5,
`sources/oclc/mapper.py` 3, `sources/geonames/mapper.py` 3,
`process/reidentifier.py` 3, `sources/wikidata/mapper.py` 2,
`sources/bne/mapper.py` 2: 58 in eleven files. Several are the only thing
that keeps a known fault quiet (BUG29's unbound `bs`; BUG37's unset
attribute; BnF's `transform`, BUG52).

**Problem.** A bare `except:` swallows `KeyboardInterrupt` and `SystemExit`
as well as the error it was written for, and hides the next mistake made in
the same block. The security fragment's SEC38 names the same construct at
the fetcher, collector and harvester sites.

**Proposed.** Not as a structure item. Narrowing one (`except KeyError`, or
`except Exception`) changes what that site swallows: it is a behaviour
change per site, not a move, and the sites differ. `except Exception` at
all 58 would be safe for records (only interrupts change) but would put a
one-word edit into every long method that another item here is about to
move, for no gain in reading. The useful ones are done where a bug item
already edits the block: BUG29, BUG37 (if changed), BUG52. SEC38 does the
sites where an interrupt matters (network and crawl).

**Benefit.** None claimed for a sweep.

**Risk: M** for a sweep that narrows to named exceptions (a site that
swallowed an unexpected error starts dropping the record, through the
acquirer's `maps` event); **L** for `except Exception` everywhere.

**Decision.** Recommend **don't** as a sweep. If Rob wants the construct
gone: `except Exception` at all 58 in one PR after the moves in each file
have merged, checked by `mapcmp2.py` (zero diff) and P0b, and a test in
`tests/test_untrusted_input.py` (SEC38 adds it for its own files) widened
to these eleven.

#### Task M39. Bare `except:` in the mappers: not to be done as a sweep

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

### IN4. The subsidiary's Redis-era probes and fallbacks

- **Ids:** `IN4` (assessment architecture; from STO-8)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). The probes and fallbacks were removed by INF-1 (#704); what is left is stale Redis text. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing (INF-1 is merged, #704). Shares files with other items (merge in this order, never two open together): `storage/idmap/subsidiary.py`: STO-2, INF-1, IN4, IN2, IN42.

**Done since** (PR #704, INF-1): the master probes, the `get_multi` / `get_cluster` / token fallbacks and the `has_update_token_multi` probe are gone, and the module docstring now names Postgres and memory masters. Dropped below.

**Proposal** (kind: move; risk: L; base class: no):

STO-8.

**Now.** Redis text left after #704: the `copyUpdateToken` paragraph of the
config docstring in `storage/idmap/subsidiary.py:194-200` ("free against
redis, which returns the token as a member"); `_master_tokens`' docstring
(`storage/idmap/subsidiary.py:427-433`, "Redis hands the token back as a
member of the set"); `docs/subsidiary-idmap.md:37` ("The sample
`map_idmap.json` is redis"), `docs/subsidiary-idmap.md:39` ("free against a
redis one") and `docs/subsidiary-idmap.md:101` ("redis kept update tokens as
pseudo-members of the YUID set").

**Problem.** Code and documentation for a master that no longer exists
(memory: no Redis).

**Proposed.** Rewrite the two docstrings and the three doc lines for
Postgres and memory masters only.

**Benefit.** The docs say what runs.

**Risk: L.** `idmap_sam` runs as a plain map today, so no build exercises
this class.

**Decision.** None.

**Task** (The subsidiary's Redis-era probes and fallbacks (move)):

**Files and symbols.** `storage/idmap/subsidiary.py`: the config
docstring's `copyUpdateToken` paragraph, `_master_tokens`' docstring.
`docs/subsidiary-idmap.md`.

**Confirm first.**
`grep -n -i "redis" lux_pipeline/storage/idmap/subsidiary.py docs/subsidiary-idmap.md`.

**Steps.** Rewrite each hit for Postgres and memory masters.

**Must stay identical.** No code changes.

**Docs.** `docs/subsidiary-idmap.md`.

**Not verifiable locally.** Nothing a build runs (`idmap_sam` is a plain
map).

**Size.** Ten lines. Thirty minutes.

### IN6. Fifteen dead guards in `cli/`

- **Ids:** `IN6` (assessment architecture; from CLI-8)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing (INF-1 is merged, #704). Shares files with other items (merge in this order, never two open together): `cli/testinstall.py`: CLI-1, IN28, AR6c, IN6.

**Done since** (PR #704, INF-1): the guards at `cli/counts.py` (`len_estimate`), `testinstall.py` (the datacache's `len_estimate`), `clear.py` (`clear`), `restore.py` and `pg_maintain.py` (`keep_missing`) are gone. Dropped below.

**Proposal** (kind: move; risk: L; base class: no):

CLI-8.

**Now.** Guards for what the base classes define, left after #704:
`cli/testinstall.py:281` (`hasattr(v, "missing")`; `Validator.missing`
exists), `cli/upload.py:56` (`getattr(cls, "needs_review", False) or
getattr(cls, "reads_build", False)`; both declared on `BaseUploader`),
`cli/artifact.py:249` (`getattr(..., "reads_file", None)`; declared on
`ArtifactGenerator`), `cli/_handler.py:226, 280` (`getattr(manager,
"hide_idle_workers", False)`; declared on `TaskManager`), and ten
`getattr(hdlr, "needs_configs", ...)`-style reads of `BaseHandler`
attributes in `cli/_entry.py:173-243` (`needs_configs`,
`needs_installation`, `always_a_run`, `uses_prefix`, `own_record`,
`run_record`, `run_prefix`) that DUP-3.7 made certain.

**Problem.** Each reads as if the attribute might be missing; none can be.

**Proposed.** Read the attributes and call the methods plainly.
SUSPECTED: `tests/test_cli_entry.py` may stub handlers that are not
`BaseHandler`s; read it first, and make those stubs subclasses.

**Benefit.** About 15 lines; `_entry.py` reads as what it is.

**Risk: L.** `lux`'s dispatch: every command's `--help` and one run of each
group is the check (`tests/test_cli_entry.py`, `test_cli_small_commands.py`).

**Decision.** None.

**Task** (Fifteen dead guards in `cli/` (move)):

**Files and symbols.** `cli/testinstall.py`, `upload.py`, `artifact.py`,
`_handler.py`, `_entry.py` (the reads of `BaseHandler` attributes).

**Confirm first.** Read `tests/test_cli_entry.py` in full: does it stub
handlers that are not `BaseHandler` subclasses?
`grep -n "getattr(hdlr\|getattr(mod.CommandHandler" lux_pipeline/cli/_entry.py`.
For each remaining site, confirm the attribute or method is defined on the
base class named.

**Steps.** Tests first: any stub handler in `tests/test_cli_entry.py`
becomes a `BaseHandler` subclass. Then each guard becomes a plain read or
call.

**Must stay identical.** `lux help`, every command's `--help`, and
dispatch (`tests/test_cli_entry.py`, `test_cli_small_commands.py`,
`test_cli_introspect.py` against `tests/command_specs.json`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** About 15 lines in 5 files. One to two hours.

### IN46. `PooledCache.set`'s non-overwrite branch

- **Ids:** `IN46` (assessment architecture; from STO-10)
- **Status:** Awaiting Rob's decision; the recommendation is **don't, yet**, and confirming it is the approval of no change. Decide the deferred `--no-overwrite` load option first: the branch is what it would use. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Rob's decision on `--no-overwrite`. Shares files with other items (merge in this order, never two open together): `storage/cache/postgres.py`: INF-1, DUP-3.12's iterators, IN44, IN45, IN46, IN8.

**Proposal** (kind: decision; risk: L; base class: no):

STO-10.

**Now.** `storage/cache/postgres.py:981-1005`: `set` has a branch for a
cache configured `"overwrite": false`. No live cache record sets it.

**Problem.** 25 lines on the write path with no live user.

**Proposed.** Retire the branch and the `overwrite` key (a
pipeline-configs companion only if a record names it: none does).

**Benefit.** `set` has one path.

**Risk: L**, if nothing sets it.

**Decision.** Recommended: **don't, yet**. Memory records `--no-overwrite`
on load as deferred by Rob, not dropped; the branch is what that option
would use. Decide the option first.

**Task** (`PooledCache.set`'s non-overwrite branch: not yet):

**After.** Not started: decide `lux load --no-overwrite` first (memory:
deferred by Rob).

**If Rob decides to retire it.** Files: `storage/cache/postgres.py` (`set`),
`config_schema.py` (`overwrite`). Confirm first:
`grep -rn '"overwrite"' ../pipeline-configs lux_pipeline tests`: no record
sets it false. Steps: tests that set `"overwrite": false` go; the branch
and the key's catalogue row go. Must stay identical: every write of a
cache with the default. Size: one hour. pipeline-configs: none unless a
record names the key.

### IN51. `_ensure_dsl` and its guards

- **Ids:** `IN51` (assessment architecture; from LDR-6), waits on `CP-11` (outstanding: ashmol and mds, delete or fix)
- **Status:** Waits on Rob's ashmol / mds decision (CP-11: delete or fix); until then, don't. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** CP-11. Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: move; risk: L; base class: no):

LDR-6.

**Now.** `process/base/loader.py:239-300`: `_ensure_dsl`, the
`hasattr(self, "total" / "out_cache" / "step_functions")` guards
(`:248-251, 299`), `getattr(self, "config", None)` (`:243`) and
`getattr(self, "_identifier_rule", None)` (`:677`) exist for the
unconfigured ashmol and mds loaders, which do not call `Loader.__init__`.

**Problem.** The base class defends against two subclasses nothing
configures.

**Proposed.** When ashmol and mds are deleted or fixed
(CP-11), remove `_ensure_dsl` and the
guards.

**Benefit.** The loader's set-up reads straight.

**Risk: L.** None once the two loaders are gone or call `__init__`.

**Decision.** **Lands with the ashmol / mds decision**,
CP-11 (delete, or fix). Until then: don't.

**Task** (`_ensure_dsl` and its guards (move)):

**After.** The ashmol / mds decision (CP-11).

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

**Docs.** Remove CP-11 from the to-do files.

**Not verifiable locally.** Nothing.

**Size.** About 25 lines. One hour.

### IN54. Dead `in_url`, `in_path`

- **Ids:** `IN54` (assessment architecture; from LDR-9), waits on `CP-11` (outstanding)
- **Status:** With IN51, when ashmol and mds are settled (CP-11). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** CP-11; with IN51. Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: move; risk: L; base class: no):

LDR-9.

**Now.** `process/base/loader.py:231-232` sets `self.in_url` and
`self.in_path`; nothing in the configured sources reads them (the
unconfigured ashmol / mds loaders may).

**Problem.** Dead attributes.

**Proposed.** Remove them, with IN51.

**Benefit.** Two lines.

**Risk: L.**

**Decision.** With IN51, when ashmol and mds are settled.

**Task** (Dead `in_url`, `in_path` (move)):

**After.** With IN51.

**Files and symbols.** `process/base/loader.py`: the two assignments.

**Confirm first.** `grep -rn "in_url\|in_path" lux_pipeline tests ../pipeline-configs`:
readers only in ashmol / mds, if any.

**Steps.** Remove the two lines in IN51's PR.

**Must stay identical.** Everything.

**Size.** Two lines.

### IS28. `PREF_MAP` keeps entries for the three closed datasets

- **Ids:** `IS28` (assessment issues)
- **Status:** Awaiting Rob's decision: recommended **don't** on its own; approve folding it into the next PR that edits `PREF_MAP` (DS1a, DS3 or DS4), or leave the entries for good.
- **Priority:** 3
- **Source says it needs:** Only inside another PR that edits the tables; a Wikidata index rebuild and `loadcmp2.py` comparison.

Added at assembly (2026-12-25) from "Looked at and not proposed": it is a
finding about the code, so it is written out. Read at `origin/main`
`2dba8fb9`.

**Now.** `sources/wikidata/base.py`: `PREF_MAP` has `"P6944": "bionomia"`
(`:38`), `"P402": "osm"` (`:50`) and `"P8714": "gadm"` (`:53`);
`NAMESPACE_PREFIXES` has `"https://bionomia.net/": "bionomia"` (`:90`). The
comment at `:100-103` already says of `osm` and `gadm` (with `lang`, `lcc`,
`iiif`, `openalex`) that they are "PREF_MAP prefixes with no namespace
here, so no record's equivalent is looked up by them". Rob closed #2
(OpenStreetMap), #8 (Bionomia) and #11 (GADM) on 2026-12-25 (DS13-DS15).

**Problem.** Three index key prefixes for sources LUX has decided not to
add. Each Wikidata item with one of the three properties writes a row to
the Wikidata `reconcile_id` index that nothing reads (`osm`, `gadm`) or
that could match only a URI no configured source's `matches` covers
(`bionomia`).

**Proposed.** Nothing now. Removing the three entries changes the rows of
the Wikidata `reconcile_id` index (fewer rows), which means a Wikidata
index rebuild and a `loadcmp2.py` comparison, for no change to any record.
If it is ever done, it is done with the next change to these tables for
another reason (DS1's ISNI entries, DS3's or DS4's), in that PR's
comparison.

**Benefit.** A slightly smaller index; tables that list only what is used.

**Risk: L.** Index rows only; no record's equivalents change (none of the
three resolves today).

**Decision.** Recommend **don't** on its own. Approve folding it into the
next PR that edits `PREF_MAP` (recommended), or leave the entries for good.
The related rename of `"P5587": "snl"` waits for DS5 and stays in the list
below.

**Task IS28. `PREF_MAP`'s entries for closed datasets: not to be done alone**

**After.** Not started: the recommendation is "don't" as its own PR. Folded
into the next PR that edits `PREF_MAP` for another reason (DS1a, DS3 or
DS4).

**Files and symbols.** `sources/wikidata/base.py`: `PREF_MAP` (`P6944`,
`P402`, `P8714`), `NAMESPACE_PREFIXES` (`https://bionomia.net/`), the
comment above `EQUIVALENT_URIS`.

**Confirm first.** `grep -n 'osm\|gadm\|bionomia' lux_pipeline/sources/wikidata/base.py`;
`grep -rn 'osm\|gadm\|bionomia' ../pipeline-configs/subs/sources_cache`:
no source record names any of the three.

**Steps.** In the carrying PR: remove the three `PREF_MAP` entries and the
`bionomia` namespace; shorten the comment. `lux config check` compares
`wikidata_property` with `PREF_MAP`: run it.

**Must stay identical.** Every mapped Wikidata record (none of the three
makes an `equivalent`). **Changes:** the Wikidata `reconcile_id` index
loses the rows keyed by the three prefixes; `loadcmp2.py` for wikidata
shows those rows removed and nothing else.

**Docs.** None.

**Not verifiable locally.** The load comparison.

**Size.** 5 lines, inside another PR.

### CA-2.79. Dead try/except after `except: raise` in the merge of a cluster's members

- **Ids:** `CA-2.79` (outstanding), `CP-20` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision (the code-problems list left it: "Harmless. Each one is left in place."). Do it with the assessment's M39 if that is ever approved (M39 is recommended "don't as a sweep").
- **Priority:** unset
- **Source says it needs:** nothing. The same code as CP-20; M39 in the assessment's structure (bare `except:`) edits the same file.

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/*.py`, `merger.py:179-187, 253, 261, 285, 740, 814, 1134-1136, 1150-1153` (Noisy: dead try/except, prints, a stale FIXME; [REMOVE]). The same block is the `process/merger.py:179-187` row of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code)
- **Status on 2026-12-25:** partly done. #495 removed the commented prints and the stale FIXME (`git show 59178252 -- lux_pipeline/process/merger.py`; `grep -n -E '# *print|^\s*print' process/merger.py` finds nothing). The dead try/except is still there.
- **Now:** `process/merger.py:406-414`:
  ```python
  try:
      # This returns record, but it's mutated directly so no need to assign it
      self.merger.merge(record, ext_rec2)
  except:
      raise
      try:
          logger.error(f"****** Failed to merge {record['data']['id']}")
      except:
          logger.error(f"****** Failed to merge {to_do}")
  ```
- **To do:** replace the nine lines with the comment and the bare call `self.merger.merge(record, ext_rec2)`. Behaviour is identical (the handler only re-raises). It is not inside a `with timer.stage(...)` block in this method, but check whether the caller in `phases/merge.py` wraps the call in one before treating it as free to edit. `python -m pytest tests/test_merge_batch.py tests/test_determinism_fixes.py -q` before and after.
- **Size:** minutes.

**As recorded under `CP-20` (`process/merger.py`: `except: raise` followed by a try/except that cannot be reached):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 2 (`process/merger.py:179-187`); the same lines as part of CA-2.79.
- **Now:** `process/merger.py:406-414`: `try: self.merger.merge(record, ext_rec2)` / `except: raise` / then an unreachable `try: logger.error(f"****** Failed to merge {record['data']['id']}") except: logger.error(f"****** Failed to merge {to_do}")`.
- **To do:** the same lines as **CA-2.79** (in this entry), where the edit is specified (the nine lines become the bare call `self.merger.merge(record, ext_rec2)`; behaviour identical). `to_do` in the dead branch is P2's subject in the assessment's structure (the dead `networkmap` chain): do not remove the parameter here.

### CP-38. Stale comments in the verbatim loop of `phases/reconcile.py` ("run-identify.py", "run-merge sets it")

- **Ids:** `CP-38` (outstanding), `CA-2.47` (outstanding), `CA-2.54` (outstanding)
- **Status:** Awaiting Rob's decision: may comment-only lines inside the verbatim loops of `process/phases/` be corrected in a PR of their own, or only with a change to the loop, as CLAUDE.md reads now?
- **Priority:** unset
- **Source says it needs:** a change to the loop, or Rob's word that comment lines inside the verbatim loops may be corrected alone.

- **From:** `docs/code-problems-2026-12-09.md`, "Stale comments left on purpose", bullet 1; the same lines as CA-2.47 and CA-2.54.
- **Kind:** docs (comments)
- **Status on 2026-12-25:** not started, on purpose
- **Now:** `process/phases/reconcile.py:322`, "# reason run-merge sets it after switching to an iterator."; `:351` and `:437`, "# slices complete (run-identify.py)".
- **To do:** the same lines as **CA-2.47** and **CA-2.54** (in this entry), which give the replacement text for each line. Comment-only lines: no behaviour, but the rule is the rule.
- **Size:** three lines.

**As recorded under `CA-2.47` ("(run-identify.py)" in the reconcile loops):**

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/reconcile.py:7-8,12-13,318-319,403-404`, `phases/merge.py:8-10`, `phases/export.py:10-12`, `phases/identify.py:10-11,36` (Wrong: "the legacy script calls these", "run-identify.py")
- **Now:** `process/phases/reconcile.py:350-351` and `:436-437`: "# Log equivalence assertions; identity is resolved after all / # slices complete (run-identify.py)".
- **To do:** at both places, `(run-identify.py)` becomes `(lux identify, phases/identify.py)`. Comment only; nothing inside a `with timer.stage(...)` block changes (the comment sits just above `with timer.stage("assertions"):`).

**As recorded under `CA-2.54` ("run-merge sets it" in the reconcile loop):**

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/reconcile.py:35,41,44,288-290` (Noisy: script flags; "run-merge sets it")
- **Now:** `process/phases/reconcile.py:320-322`: "# get() stamps this on every row it returns and the mappers and / # reconciler read it; the iterators don't, so set it here. Same / # reason run-merge sets it after switching to an iterator." Also, not listed by the audit, `:300`: "the change run-merge already made (iter_records_slice there)".
- **To do:** `:322` "Same reason `MergeHandler.prefetched` sets it." (the audit said `merge_batch.prefetched`; `merge_batch.py` was folded into `MergeHandler` in `process/merger.py` by 68df47f9, where `prefetched` is at `:174` and the stamp at `:218`). `:305` "the change merge already made (`iter_records_slice` in `phases/merge.py`)".

### CP-39. Stale comments and commented-out code in the verbatim loop of `phases/merge.py`

- **Ids:** `CP-39` (outstanding), `CA-2.49` (outstanding), `CA-2.50` (outstanding), `CA-2.52` (outstanding)
- **Status:** Awaiting Rob's decision (as CP-38): may comment-only lines inside the verbatim loops be corrected alone?
- **Priority:** unset
- **Source says it needs:** as CP-38.

- **From:** `docs/code-problems-2026-12-09.md`, "Stale comments left on purpose", bullet 2; the same lines as CA-2.49, CA-2.50 and CA-2.52.
- **Kind:** docs (comments)
- **Status on 2026-12-25:** not started, on purpose
- **Now:** `process/phases/merge.py:227`, "the insert_time guard above is a check-then-act" (there is no such guard); `:355`, "# equivs is a redis set; sort so the chosen base record ..."; `:401`, "# raise ValueError()"; `:403`, `# print(f" ... Processing equivs for {recid}")`.
- **To do:** the same lines as **CA-2.49**, **CA-2.50** and **CA-2.52** (in this entry), which give the replacement text for each line.
- **Size:** four lines.

**As recorded under `CA-2.49` ("the insert_time guard above" in the merge loop):**

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:321-323` (Misleading: no such guard is left)
- **Now:** `process/phases/merge.py:226-230`: "# Deterministic cross-slice claim: when several internal records / # share this YUID, the insert_time guard above is a check-then-act / # race between slices (whichever wrote first used to win). Instead, / # only the lexicographically-smallest internal member ...". There is no insert_time guard above it.
- **To do:** replace the middle with the audit's text: "# Deterministic cross-slice claim: when several internal records share this YUID (an insert_time comparison used to decide this, a race between slices): only the lexicographically smallest internal member that still exists in its recordcache builds the merged record."

**As recorded under `CA-2.50` ("equivs is a redis set" in the merge loop):**

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:442` (Wrong)
- **Now:** `process/phases/merge.py:355`: "# equivs is a redis set; sort so the chosen base record (and thus".
- **To do:** "# equivs is a set; sort so the chosen base record (and thus" (rest of the comment unchanged).

**As recorded under `CA-2.52` (Commented-out code in the merge loop):**

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:481,483` (Noisy: [REMOVE])
- **Now:** `process/phases/merge.py:401`: "# raise ValueError()" and `:403`: "# print(f\" ... Processing equivs for {recid}\")", either side of the `else:` of `if rec2 is None:`.
- **To do:** delete both lines.

### DUP-2.6. `IdentityResolver`'s in-memory path

- **Ids:** `DUP-2.6` (outstanding), `CP-29` (outstanding)
- **Status:** Awaiting Rob's decision: move the four in-memory methods into the tests as the reference, or delete them with the skipped test. Goes with the assessment's AR13 (the skipped `test_stream_partition_matches_reference`: "revive in an hour or delete"; AR13 awaits Rob). Rob left identify "alone beyond B1" (2026-12-24).
- **Priority:** unset
- **Source says it needs:** Rob's decision. (The assessment's P8 and P9 also ask to touch `IdentityResolver` beyond B1.)

- **From:** `docs/duplication-2026-12-23.md` 2.6.
- **Same work as:** CP-29 (two of its four methods).
- **Kind:** decision
- **Status on 2026-12-25:** not started
- **Now:** `process/identity_resolver.py`: `cluster(edges, diffs)` (`:447`,
  "in-memory reference"), `assign(clusters, prior)` (`:525`),
  `fetch_prior(members)` (`:560`), `apply_assignments(clusters, yuids,
  prior)` (`:574`): about 150 lines. Called only by tests
  (`tests/test_identity.py`, 11 call lines; `tests/test_identity_streaming.py`),
  and the test that compares it with the streaming path,
  `test_identity_streaming.py::test_stream_partition_matches_reference`
  (`:282`), is the one marked skip ("Known failure on main: the partition
  run writes no assertions-0.tsv").
- **To do:** one of: move the four methods into the tests as the reference
  implementation (a helper class in `tests/`), or delete them with the
  tests that use them and the skipped test. Either way no production code
  changes.
- **Size:** S.

**As recorded under `CP-29` (`IdentityResolver.fetch_prior` and `apply_assignments` are called by nothing):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 11 (`process/identity_resolver.py`); the docstrings were CA-1.4.
- **Now:** `process/identity_resolver.py:560` `fetch_prior`, `:574` `apply_assignments`. `git grep -n "fetch_prior(\|apply_assignments(" lux_pipeline tests experiments` finds only the definitions (the source said `experiments/` called them; it no longer does).
- **To do:** delete both, and `tests/test_identity_streaming.py::test_stream_partition_matches_reference` with them if it is the test that compared the streaming path with these references (it is skipped as a known failure; AR13 in the assessment's architecture says "revive in an hour or delete"). If AR13 revives the test, the two methods are its reference and stay.

### CP-26. `PostgresIdMap._remove` has no callers

- **Ids:** `CP-26` (outstanding)
- **Status:** Awaiting Rob's decision: delete, or keep for update version 2 (cluster splits, INCS-V2) and say so in the docstring. UNVERIFIED: that nothing outside the repository (a one-off script on the build server) calls `IdMap._remove`.
- **Priority:** unset
- **Source says it needs:** Rob: delete, or keep for update v2.

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 8 (`storage/idmap/postgres.py:1059`).
- **Kind:** decision, then fix
- **Status on 2026-12-25:** not started
- **Now:** `storage/idmap/postgres.py:1200-1201`, `@_changes_members def _remove(self, key, value)`. Its one caller is the override `storage/idmap/subsidiary.py:871-876` (`out = super()._remove(key, value)`), which nothing calls either. The memory map's own `_remove` (`storage/idmap/memory.py:114`) is called by that class (`:134`, `:233`) and stays.
- **To do:** delete both (`postgres.py` `_remove`, `subsidiary.py` `_remove`), with whatever in `tests/` exercises them directly (`git grep -n "\._remove(" tests`). Removing one member from a class is what `lux update` will need if a cluster split is ever done (v2 of the incremental plan): if Rob wants it kept for that, say so in its docstring instead and close this.
- **Size:** 30 lines.

### CP-30. `load_diff_pairs` sets a local `prefix_in` that is never used

- **Ids:** `CP-30` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision. If the assessment's BUG27 (approved, not implemented) changes `load_diff_pairs` first, do it in that PR.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 12.
- **Kind:** fix (dead code)
- **Status on 2026-12-25:** not started
- **Now:** `process/identity_resolver.py:365`, `prefix_in = self.prefix_in`; nothing between `:365` and the end of the method (`:404`) reads the local.
- **To do:** delete the line. BUG27 and IS9 in the assessment change this method (collector date refusals as different-from pairs): do it in the same PR if that is approved.
- **Size:** one line.

### PERF-5.1. `defer_commits` docstring gives the wrong reason

- **Ids:** `PERF-5.1` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** performance-backlog.md §5, first bullet ("should be corrected
  before it misleads someone")
- **Kind:** docs (a comment)
- **Status on 2026-12-25:** not started
- **Now:** `storage/cache/postgres.py:231-232`: "Stop committing inside every
  set(). Committing per write cost an fsync per write -- for merge, ~5 per
  record per worker." and `:268`: "Deferring already removed the fsync per
  write". The servers run `synchronous_commit = off`, so there is no fsync
  per commit: what deferring saves is the `COMMIT` round trip.
- **To do:** reword both sentences: a commit per write is a round trip per
  write (and an fsync only on a server with `synchronous_commit` on). No
  code change; `docs/modules.md`'s cache section if it repeats the reason.
- **Size:** minutes.

### DUP-2.2. Source packages with no record in pipeline-configs

- **Ids:** `DUP-2.2` (outstanding)
- **Status:** Awaiting Rob's decision per package: delete, move to `old/`, or keep (recommended: delete all but FAST). Rob, 2026-12-23, on their loaders: "when we get back to them, we'll update or delete". The assessment's IN51 and IN54 wait on the ashmol / mds answer (CP-11), M29 on FAST's.
- **Priority:** unset
- **Source says it needs:** Rob's decision per package. The assessment hangs several items on it (BUG45, M27 and M29 for `fast`; IN51 and IN54 for ashmol and mds).

- **From:** `docs/duplication-2026-12-23.md` 2.2 ("[checked]").
- **Same work as:** CP-11 (ashmol, mds), CP-15 (artic), CP-16 (arches) and CA-2.144 (fast) give each package's state at HEAD and what deleting or fixing it takes; CA-1.26 the two modules not yet marked. This entry is the decision for all of them.
- **Kind:** decision
- **Status on 2026-12-25:** not started
- **Now:** `sources/artic` (520 lines), `fast` (836), `nomisma` (291),
  `snac` (210), `homosaurus` (71), `mds` (172), `ashmol` (135), `ethan`
  (38), `sources/yale/arches` (17): 2,290 lines. No class path of any is in
  `../pipeline-configs/subs` or `system` (checked at pipeline-configs
  `d475f7e`). `NullMapper` is defined twice (`sources/ethan/mapper.py:7`,
  `sources/mds/mapper.py:17`). Their loaders keep a `load()` nothing calls
  (`sources/ashmol/loader.py:33`, `fast/loader.py:40`, `mds/loader.py:25,
  98`, `ethan/loader.py:20`): the legacy path went in #656. No test file is
  named for any of them; `tests/test_small_source_fixes.py` imports some.
  `sources/artic/mapper.py:128` is one of the bare `requests.get` calls of
  DUP-3.2. **Not isni**: unconfigured but recent, its record is pending.
- **To do:** for each package Rob says delete, move to `old/`, or keep.
  Then one PR: remove or move, with `tests/test_small_source_fixes.py`'s
  cases for them; `docs/modules.md` and `docs/codebase.md` where they are
  listed. Nomisma, snac and homosaurus are also on the list of unconfigured
  fetchers to ask about before deleting.
- **Size:** S once decided.

- **Since 2026-12-25:** `get_wikidata_qid` moved from `process/utils/mapper_utils.py` into `sources/fast/mapper.py` (#748, the assessment's BUG45 / M27), so BUG45 and M27 no longer wait on this.

### CP-11. ashmol and mds: delete or fix (the decision IN51 and IN54 wait on)

- **Ids:** `CP-11` (outstanding)
- **Status:** Awaiting Rob's decision: delete or fix (recommended delete). Part of DUP-2.2's decision; the assessment's IN51 and IN54 wait on it.
- **Priority:** unset
- **Source says it needs:** Rob: delete or fix. Recommend delete: no configuration, no data, and the base loader carries guards for them.

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 2 (`sources/ashmol/mapper.py:14`) and the table's instruction "Fix them or delete them". the assessment's architecture IN51 and IN54 name "the ashmol / mds decision in `docs/code-problems-2026-12-09.md`": this entry is that decision.
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision
- **Status on 2026-12-25:** partly done. Both are marked: `sources/ashmol/mapper.py:1-2` ("Not configured; not runnable: `transform` takes no ``reference``, which the acquirer passes."), `sources/mds/mapper.py:1`, `sources/mds/loader.py:3` (PR #495). The MDS row of the same table (CP-12) no longer holds. Neither is fixed or deleted.
- **Now:** `sources/ashmol/mapper.py:14`, `def transform(self, rec, rectype):` (the acquirer calls `transform(rec, rectype, reference=...)`: TypeError). `sources/ashmol/loader.py:18` and `sources/mds/loader.py:18, 78` have their own `__init__` and `load()` (`:33`, `:25`, `:98`) and do not call `Loader.__init__`, which is why `process/base/loader.py` keeps `_ensure_dsl` and its `hasattr` guards (IN51) and `in_url` / `in_path` (IN54). No record in `../pipeline-configs/subs/sources_cache/` names either (read on its `main`).
- **To do:** one of:
  - **delete** `lux_pipeline/sources/ashmol/` and `lux_pipeline/sources/mds/` and any test that imports them (`git grep -n "ashmol\|sources.mds\|MdsLoader\|MdsMapper" tests lux_pipeline docs`), their rows in `docs/modules.md` and `docs/loader-dsl.md` if any, and `forceReload` in `config_schema.py` if only they read it (AR9 lists it); then IN51 and IN54 land;
  - **fix**: `transform(self, rec, rectype=None, reference=False)` in ashmol; both loaders rewritten as input_files containers over the DSL (`docs/loader-dsl.md`), calling `Loader.__init__`, with a loader test each on a three-record file; then IN51 and IN54 land.
  Tests first either way: `python -m pytest tests/ -q` before and after, same counts less the removed tests. No pipeline-configs edit (neither is configured).
- **Size:** delete: an hour. Fix: a day for the two.

- **Since 2026-12-25:** IS11a / IS11b (#754, #755) did not touch the two loaders: they still have their own `__init__` and `load()`.

### CP-15. `sources/artic/`: reads a personal directory, imports a module that is not there

- **Ids:** `CP-15` (outstanding)
- **Status:** Awaiting Rob's decision: delete (recommended) or keep. Part of DUP-2.2's decision.
- **Priority:** unset
- **Source says it needs:** Rob: delete (recommended) or keep; if kept, the five data files, which are on nobody's machine here.

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 6 (`sources/artic/`).
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision (delete or fix)
- **Status on 2026-12-25:** partly done: both modules are marked "Not configured; not runnable" (`sources/artic/exhrequests.py:1`, `sources/artic/mapper.py:1`, PR #495). Not fixed or deleted.
- **Now:** `sources/artic/exhrequests.py:8`, `from ..mapper import ArticMapper` (no `sources/mapper.py`); `:11-31` read `/Users/kd736/Desktop/artic/` at import. `sources/artic/mapper.py:163, 241, 303, 326, 340` open files under the same directory; `transform` returns a cromulent object, not a record.
- **To do:** delete `lux_pipeline/sources/artic/` (`git grep -n "artic" lux_pipeline tests docs ../pipeline-configs` first: the assessment's structure and the assessment's issues mention it and say what else goes with it). To keep it instead: move `exhrequests.py` out of the package (it is a one-off script), the five data files into the source's configuration (`input_files`), and `transform` returns `{"identifier", "data", "source"}`.
- **Size:** delete: minutes.

### CP-16. `sources/yale/arches/harvester.py` defines nothing

- **Ids:** `CP-16` (outstanding)
- **Status:** Awaiting Rob: is an Arches source planned? Part of DUP-2.2's decision.
- **Priority:** unset
- **Source says it needs:** Rob: is an Arches source planned?

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 7.
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision (delete or fix)
- **Status on 2026-12-25:** partly done: marked (`sources/yale/arches/harvester.py:1`, "Not configured; not runnable: no harvester is defined here.", PR #495).
- **Now:** the module is a docstring and `from lux_pipeline.process.base.harvester import ASHarvester`; no class.
- **To do:** delete the file (and `sources/yale/arches/` whole if Arches is not coming: `mapper.py` there is a pass-through, "Not configured"), or write `ArchesHarvester(ASHarvester)` with a protocol that takes only Updates (what the docstring describes), with a harvester test over a canned stream.
- **Size:** delete: minutes.

### CA-2.144. FAST: the "Dormant" docstrings say `transform` returns None; it returns the record

- **Ids:** `CA-2.144` (outstanding), `CP-13` (code-problems row "`FastMapper.transform` never returns the record", no longer holds)
- **Status:** The docstring fix needs no decision; delete or keep FAST is DUP-2.2's decision (Rob).
- **Priority:** unset
- **Source says it needs:** a decision from Rob only for delete vs keep; the docstring fix needs none. The claim is also CP-13 (the code-problems row "`FastMapper.transform` never returns the record", which no longer holds).

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, ..., `fast/loader.py:13,16-21,51,55-57,79`, `fast/mapper.py:11-17,99,696` (Wrong: see §0 [CA-0.17]; attributes and Raises sections wrong; "transform returns None"; mark FAST as unfinished, or delete it). The same claim is the row `sources/fast/mapper.py` ("`FastMapper.transform` never returns the record") of `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources".
- **See also:** its delete-or-keep half is part of DUP-2.2; the docstring fix stands alone.
- **Kind:** docs (or a decision: delete FAST)
- **Status on 2026-12-25:** partly done. #495 marked both modules "Dormant and unfinished ... Not configured; not runnable as is" and rewrote the loader's docstrings (`fast/loader.py:1-5, 16-24`). But the reason the marks give is false at HEAD, and was false when written.
- **Now:** `sources/fast/mapper.py:1-6`: "Dormant and unfinished: no live configuration names a fast source, and transform builds the record but returns None"; `:51-53` (class docstring): "Unfinished: transform returns None"; `sources/fast/loader.py:3-4`: "FastMapper.transform returns nothing". The code, `sources/fast/mapper.py:730-757`: `def transform(self, record, rectype=None):` ... `return {'identifier': identifier, 'data': model.factory.toJSON(rec), 'source': 'fast'}` (the last line of the file; in place since at least b12406a0, 2026-10-23). What is true: the signature has no `reference` parameter, and the acquirer calls `self.mapper.transform(rec, rectype, reference=reference)` (`process/base/acquirer.py:186`), so mapping through the pipeline raises TypeError; and no configuration names a fast source.
- **To do:** in the three docstrings replace the "returns None / returns nothing" clause with the true reason, e.g. mapper module: `Dormant: no live configuration names a fast source, and transform takes no ``reference`` argument, which the acquirer passes. Not configured; not runnable as is.`; class: `Unfinished: transform lacks the ``reference`` parameter.`; loader module: `... and FastMapper.transform cannot be called by the acquirer (no ``reference`` parameter).` Or, if FAST is to be made runnable, add `reference=False` to the signature and drop the mark (then CA-0.17, the "skip deleted" `continue`, must be checked too: at HEAD `fast/loader.py:80-89` sets a `deleted` flag in the inner loop and `continue`s the outer one, which reads as fixed). Or delete `sources/fast/` (three files, `FastMapperDocumentation.md` included).
- **Size:** three sentences.

- **Since 2026-12-25:** #748 moved `get_wikidata_qid` into the top of `sources/fast/mapper.py`; the line numbers in the entry are today's. The false "returns None" claims are unchanged (`sources/fast/mapper.py:4`, `:52`; `sources/fast/loader.py:4`).

### CA-1.26. Dormant sources: two modules still do not say so

- **Ids:** `CA-1.26` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision (CP-11 may make the ashmol half moot).
- **Priority:** unset
- **Source says it needs:** nothing (CP-11 may make half of it moot).

- **From:** `docs/comment-audit-2026-12-08.md` §1, bullet 26 ("Dormant sources with no live configuration: artic, japan, mds, ashmol, ethan, snac, nomisma, homosaurus, arches, isni and fast. None says so. Add one line to each module docstring.")
- **Kind:** docs
- **Status on 2026-12-25:** partly done. PR #495 put "Not configured" in a module docstring of every one of them (`sources/ashmol/mapper.py:1`, `sources/mds/mapper.py:1`, `sources/mds/loader.py:3`, `sources/ethan/mapper.py:1`, `sources/ethan/loader.py:3`, `sources/snac/mapper.py:1`, `sources/snac/fetcher.py:1`, `sources/nomisma/fetcher.py:1`, `sources/homosaurus/mapper.py:1`, `sources/homosaurus/fetcher.py:1`, `sources/yale/arches/mapper.py:1`, `sources/yale/arches/harvester.py:1`, `sources/isni/downloader.py:42`, `sources/isni/mapper.py:3`, `sources/fast/loader.py:4`, `sources/fast/mapper.py:4`, `sources/artic/*.py:1`). japan is a live source now (NDL, PR #618) and needs none. Two modules were missed.
- **Now:** `sources/ashmol/loader.py` and `sources/nomisma/mapper.py` have no "Not configured" line (`grep -Li "not configured" lux_pipeline/sources/ashmol/*.py lux_pipeline/sources/nomisma/*.py`).
- **To do:** `sources/nomisma/mapper.py`: a module docstring `"""Nomisma concepts as Linked Art. Not configured."""`. `sources/ashmol/loader.py`: `"""Not configured."""` in its module docstring, unless CP-11 deletes ashmol first.
- **Size:** two lines.

### DUP-2.4. `BnfMapper`, the JSON-LD one

- **Ids:** `DUP-2.4` (outstanding), `CP-14` (outstanding)
- **Status:** Awaiting Rob's decision: delete (recommended: the dump is RDF/XML) or move to `old/`. The assessment's M12 leaves this class out for the same reason.
- **Priority:** unset
- **Source says it needs:** Rob's decision. (The assessment's M12 leaves this class out for the same reason.)

- **From:** `docs/duplication-2026-12-23.md` 2.4.
- **Same work as:** CP-14 (the same class, found by the code-problems list).
- **Kind:** decision
- **Status on 2026-12-25:** not started
- **Now:** `sources/bnf/mapper.py:267-553` `class BnfMapper(Mapper)`.
  pipeline-configs names `sources.bnf.mapper.BnfXmlMapper` only; nothing in
  the package or tests names `BnfMapper`. Its `guess_type(self, data)`
  (`:291`) reads `new`, an undefined name. Its `reconstitute` (`:272`) is the
  second copy of `LcMapper.reconstitute` (`sources/lc/mapper.py:328`), left
  alone on 2026-12-23 because it "goes with 2.4". `sources/bnf/fetcher.py:57`
  `BnfFetcher` (the JSON-LD fetcher) is unconfigured too (the bnf record
  names `BnfXmlFetcher`) and goes with it.
- **To do:** delete (or move) the class; then `reconstitute` has one copy.
- **Size:** S; about 290 lines.

**As recorded under `CP-14` (The JSON-LD `BnfMapper.guess_type` reads an undefined `new`):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 5 (`sources/bnf/mapper.py`, `BnfMapper`).
- **Now:** `sources/bnf/mapper.py:291-292`, `def guess_type(self, data): typ = new.get('@type', "")`. The class runs from `:267` to the end of the file; `bnf.json` in pipeline-configs names `BnfXmlMapper`.
- **To do:** delete `class BnfMapper` (`:256` to the end) after `git grep -n "BnfMapper\b" lux_pipeline tests ../pipeline-configs` shows only `BnfXmlMapper` uses and the class itself; correct the header comment at `:1-13` if it names the class, and `docs/modules.md`'s bnf section. Or fix `guess_type` to read `data`. Mapping by `BnfXmlMapper` is untouched: `python -m pytest tests/ -q -k bnf` identical.

### CA-2.132. `wikidata/mapper.py`: the `if 0:` block (genre, movement, depicts, subject)

- **Ids:** `CA-2.132` (outstanding), `CP-32` (outstanding), `M7` (assessment structure; part of it: "the `if 0:` block deleted")
- **Status:** Needs no decision alone (Rob may prefer one rationale line to plain deletion); or it goes in the assessment's M7, which awaits Rob.
- **Priority:** unset
- **Source says it needs:** nothing (Rob may prefer the rationale line to plain deletion). The same lines as CP-32, and part of M7 in the assessment's structure: one PR.

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, fast, getty, bnf, orcid, oclc, `wikidata/mapper.py:51-58, 82-84, 296-301, 456-505, 520-522, 980-990, 1156-1158` (Noisy: dead blocks and stale notes, [REMOVE], keeping one-line rationales). The block is also the row `sources/wikidata/mapper.py:911` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status on 2026-12-25:** partly done. #495 removed 76 lines of the file (`git show 59178252 --stat -- lux_pipeline/sources/wikidata/mapper.py`): the commented PREF_MAP rows, the precision print, the language list, the "Don't show residences" block, the gender print and the transform header notes are gone. The old `:980-990` block is code, so #495 left it.
- **Now:** `sources/wikidata/mapper.py:871-880`: `if 0:` / `# FIXME: This causes a mess` / `genre = data.get("P136", None)` ... `top.shows = vi`. Never runs. (Smaller leftovers that were not in the audit's list, an implementer may take with it: the commented `residence` lines at `:589-594`, and a bare `# FIXME` at `:731` under `# codes for currencies`.)
- **To do:** delete `:871-880`, or replace it with one rationale line: `# genre (P136), movement (P135), depicts (P180) and subject (P921) are not mapped: a VisualItem made here "causes a mess"`. The mapper's output must not change (the block never ran): run `python -m pytest tests/ -q`.
- **Size:** ten lines.

**As recorded under `CP-32` (`sources/wikidata/mapper.py`: an `if 0:` block):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 15 (`sources/wikidata/mapper.py:911`); part of CA-2.132.
- **Now:** `sources/wikidata/mapper.py:871-880`, `if 0:` / `# FIXME: This causes a mess` (genre, movement, depicts, subject).
- **To do:** the same lines as **CA-2.132** (in this entry); also part of **M7** in the assessment's structure ("the `if 0:` block (`:871-880`) deleted"). One PR does all three ids.

### CA-2.158. `yale/yuag/mapper.py`: the `if False:` block

- **Ids:** `CA-2.158` (outstanding), `CP-33` (outstanding), `M3` (assessment structure; part of it: "yuag's `if False:` block")
- **Status:** Part of the assessment's M3 (awaiting Rob), or alone once Rob says the three switched-off fixes are never coming back (the comment-audit entry needs no decision).
- **Priority:** unset
- **Source says it needs:** nothing. The same lines as CP-33, and part of M3 in the assessment's structure: one PR.

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: the rest, `yale/yuag/mapper.py:103-136`, `yale/library/mapper.py:129-131`, `yale/arches/*`, `yale/ipch/mapper.py:18` (Noisy: dead blocks, [REMOVE]). The yuag block is also the row `sources/yale/yuag/mapper.py:105` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status on 2026-12-25:** partly done. `yale/library/mapper.py`'s "SBX testing" block and `yale/ipch/mapper.py`'s "Do any messing around here" are gone (#495); `yale/arches/harvester.py` and `mapper.py` are marked "Not configured" (`:1`). The yuag block is code, so #495 left it.
- **Now:** `sources/yale/yuag/mapper.py:95-118`: `if False:` / `if 'dimension' in data:` ... nomisma-axis and AAT-page URI rewrites on dimension units and `referred_to_by` classifications. Never runs (and `:104` is a `==` where `=` was meant).
- **To do:** delete `:95-119`. The mapper's output must not change (the block never ran): `python -m pytest tests/ -q`. If the rewrites are still wanted they are record fixes (the `record_fixes` artifact), not mapper code: say so in the PR, do not port them.
- **Size:** 25 lines.

**As recorded under `CP-33` (`sources/yale/yuag/mapper.py`: an `if False:` block):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 16 (`sources/yale/yuag/mapper.py:105`); part of CA-2.158.
- **Now:** `sources/yale/yuag/mapper.py:95`, `if False:` to about `:118`.
- **To do:** the same lines as **CA-2.158** (in this entry); also part of **M3** in the assessment's structure ("yuag's `if False:` block (`:93-118`)"). One PR does all three ids.

### CP-34. `sources/dnb/mapper.py`: an `isA` statement read and not mapped

- **Ids:** `CP-34` (outstanding)
- **Status:** Awaiting Rob: is DNB's `isA` wanted (map it as a classification of the Group) or is the read deleted? UNVERIFIED what the `isA` values are.
- **Priority:** unset
- **Source says it needs:** Rob: is DNB's `isA` wanted? If not, delete.

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 17.
- **Kind:** decision (map it, or delete the read)
- **Status on 2026-12-25:** not started (a comment now says so: `:176`, "# read but not mapped")
- **Now:** `sources/dnb/mapper.py:174-176`: `if "isA" in rec:` / `# read but not mapped` / `isa = rec["isA"]`.
- **To do:** delete the three lines (output identical), or map `isA` as a classification of the Group: that changes DNB Group records and needs a look at what the values are (`lux show dnb:<id> --raw` on a few on databox_dev) and which of them have AAT equivalents.
- **Size:** three lines to delete.

### CP-35. `Cleaner`: an unused `my_equivs` and an `elif ... broader: pass`

- **Ids:** `CP-35` (outstanding), `M25` (assessment structure; specifies this: "delete `my_equivs` and the empty `elif`")
- **Status:** Awaiting Rob's decision on the assessment's M25.
- **Priority:** unset
- **Source says it needs:** M25's approval.

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 18 (`sources/lux/final/mapper.py`).
- **Kind:** fix (dead code)
- **Status on 2026-12-25:** not started
- **Now:** `sources/lux/final/mapper.py:918`, `my_equivs = data["equivalent"] if "equivalent" in data else []` (never read); `:945-946`, `elif data['type'] in ['Type', 'Language', 'Currency', 'MeasurementUnit', 'Material'] and "broader" in data: pass`.
- **To do:** specified in full as **M25** in the assessment's structure ("delete `my_equivs` and the empty `elif`").
- **Size:** three lines.

### CA-2.90. `Mapper.post_mapping`: the "fix_links killed record" log cannot run

- **Ids:** `CA-2.90` (outstanding), `CP-23` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing. The same lines as CP-23.

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/base/`, `storage/cache/`, `storage/marklogic/`, `base/mapper.py:21, 32-34, 366-367` (Noisy: vague FIXMEs, an unreachable log, [REMOVE]). The same lines are the row `process/base/mapper.py:360` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status on 2026-12-25:** partly done. The FIXMEs at old :21 and :32-34 were removed by PR #495 (59178252; `grep -n FIXME process/base/mapper.py` finds none). The unreachable log is still there: #495 changed comments only.
- **Now:** `process/base/mapper.py:387-389`:
  `record = self.fix_links(record)` / `if record is None and self.debug:` / `logger.error(f"fix_links killed record")`. `fix_links` (`:298`) returns its argument on every path, so the test is true only when `post_mapping` was handed None.
- **To do:** delete the two lines at `:388-389`. Leave `:391-392` (`trash_different killed record`) unless `trash_different_from` is also shown never to return None (not checked here). No test names the message (`grep -rn "killed record" tests/` to confirm). No docs, no pipeline-configs.
- **Size:** two lines.

**As recorded under `CP-23` (`Mapper.post_mapping` logs "fix_links killed record", which cannot happen):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 5 (`process/base/mapper.py:360`); part of CA-2.90.
- **Now:** `process/base/mapper.py:387-389`: `record = self.fix_links(record)` / `if record is None and self.debug:` / `logger.error(f"fix_links killed record")`. `fix_links` returns its record on every path.
- **To do:** the same lines as **CA-2.90** (in this entry), where the edit is specified (delete `:388-389`; output identical).

### CA-2.98. `LmdbReconciler.get_keys_like`: a `pass` stub nothing calls

- **Ids:** `CA-2.98` (outstanding), `CP-25` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing. The same lines as CP-25.

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/base/`..., `base/acquirer.py:20, 174`, `base/index_loader.py:233`, `base/reconciler.py:160-170` (Noisy: dead code, [REMOVE] "(and the `get_keys_like` stub)"). Also the row `process/base/reconciler.py:241` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status on 2026-12-25:** partly done. The commented-out blocks at the four locations are gone (#495; the old `reconciler.py:160-170` block that called `get_keys_like` in a comment is removed, and `grep -n '^ *# *\(print\|if \|for \)' process/base/acquirer.py process/base/index_loader.py process/base/reconciler.py` finds nothing). The stub itself remains.
- **Now:** `process/base/reconciler.py:258-260`: `def get_keys_like(self, which, key):` / `# Use set_range()` / `pass`. `grep -rn get_keys_like lux_pipeline tests` finds only this definition.
- **To do:** delete the method (three lines and the blank after). Run `python -m pytest tests/ -q`.
- **Size:** three lines.

**As recorded under `CP-25` (`LmdbReconciler.get_keys_like` is a `pass` stub nothing calls):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 7 (`process/base/reconciler.py:241`); part of CA-2.98.
- **Now:** `process/base/reconciler.py:258-260`: `def get_keys_like(self, which, key):` / `# Use set_range()` / `pass`. `git grep -n get_keys_like` finds only this definition.
- **To do:** the same lines as **CA-2.98** (in this entry): delete the method.

### CA-2.82. `xpath_ops.py`'s `__main__` demo that makes a network request

- **Ids:** `CA-2.82` (outstanding), `CP-31` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing. The same code as CP-31.

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/*.py`, `collector.py:90,108,236`, `utils/mapper_utils.py:23-24,114,118`, `utils/xpath_ops.py:263-268` (Noisy: prints, "ABANDON ALL HOPE", a dead `__main__`; [REMOVE]). Also the `process/utils/xpath_ops.py:263` row of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code)
- **Status on 2026-12-25:** partly done. #495 removed the collector's commented prints and `mapper_utils`' banner and prints (no `print` or `ABANDON` left in either). The `__main__` block is still there.
- **Now:** `process/utils/xpath_ops.py:263-267`: `if __name__ == "__main__":` / `import requests` / `resp = requests.get("https://lux.collections.yale.edu/data/object/436afada-...")` and the lines after it to the end of the file.
- **To do:** delete from `if __name__ == "__main__":` to the end of the file. Nothing runs the module as a script (`grep -rn "xpath_ops" tests/ lux_pipeline/ | grep -i main` finds nothing). Run the xpath tests (`python -m pytest tests/ -q -k xpath`).
- **Size:** minutes.

**As recorded under `CP-31` (`process/utils/xpath_ops.py` has a `__main__` demo that makes a network request):**

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 14 (`process/utils/xpath_ops.py:263`); part of CA-2.82.
- **Now:** `process/utils/xpath_ops.py:263-266`: `if __name__ == "__main__":` / `import requests` / `resp = requests.get("https://lux.collections.yale.edu/data/object/436afada-...")`.
- **To do:** the same lines as **CA-2.82** (in this entry): delete from `:263` to the end of the file.

### CA-1.5. `Mapper.extract_index_data`: a hook nothing implements, and a docstring that is stale again

- **Ids:** `CA-1.5` (outstanding), `IN1` (assessment architecture; specifies this), `M26` (assessment structure; the docstring-only version, done only if IN1 is refused)
- **Status:** Awaiting Rob's decision on the assessment's IN1 (recommended yes). outstanding.md recorded IN1 as approved; the assessment's README gives only the recommendation ("`Mapper.extract_index_data` removed | yes").
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** `docs/comment-audit-2026-12-08.md` §1, bullet 5 (`process/base/mapper.py:240-247` and `process/base/loader.py:978-980`).
- **Kind:** fix
- **Status on 2026-12-25:** partly done: PR #495 wrote the audit's sentence, and the code has since moved on. `process/base/mapper.py:257-259` says "No mapper implements it and nothing reads these files yet; the wikidata and viaf loaders still write their own equivs CSVs." The second half is false since 147be96d ("Wikidata and VIAF index rows come from the load, not temp CSVs"): those loaders write index rows through `Loader.index_entries` (`process/base/loader.py:967-971`, `sources/wikidata/loader.py:15`).
- **Now:** `process/base/mapper.py:253-262` (`extract_index_data` returns `{}`); `process/base/loader.py:1009-1017` writes its result to `temp_file_handles`; no mapper overrides it.
- **To do:** specified in full as **IN1** in the assessment's architecture (delete the method, `temp_file_handles`, `open_temp_files` / `close_temp_files` and the block in `post_store_record`). **M26** in the assessment's structure is the docstring-only version, done only if IN1 is refused: then the sentence ends at "nothing reads these files."
- **Size:** IN1: about 60 lines removed.

### CA-2.145. `lc/mapper.py`: one leftover question comment

- **Ids:** `CA-2.145` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, ..., `lc/mapper.py:625..1013, 832-845, 913`, `lc/loader.py:185`, `lc/harvester.py:87`, `orcid/mapper.py:51-55,104` (Noisy: prints and changelogs, [REMOVE] / shorten).
- **Kind:** docs
- **Status on 2026-12-25:** partly done. The commented prints (`grep -c '# print' sources/lc/mapper.py` = 0), the "Three separate bugs" changelog, `lc/loader.py`'s `# idt =`, and `orcid/mapper.py`'s changelog and `# return make_datetime` are gone (#495); `lc/harvester.py` was deleted (7efcfbf3). The old `:913` comment is still there.
- **Now:** `sources/lc/mapper.py:852`: `# affiliation as ... self?` above `affa = aff["madsrdf:hasAffiliationAddress"]`.
- **To do:** replace with what the branch does (read `:851-864` first), e.g. `# an affiliation that is only an address`, or remove the line.
- **Size:** one line.

### DUP-2.11. `getty.ReplacementUris`, `getty.SparqlUriJudgments`, `copied.TableFile`

- **Ids:** `DUP-2.11` (outstanding)
- **Status:** Awaiting Rob's decision: keep them for Getty's return (and say so in each docstring), or delete them with their tests.
- **Priority:** unset
- **Source says it needs:** Rob's decision.

- **From:** `docs/duplication-2026-12-23.md` 2.11.
- **Kind:** decision
- **Status on 2026-12-25:** not started
- **Now:** `artifacts/getty.py:60` `ReplacementUris`, `:131`
  `SparqlUriJudgments`; `artifacts/copied.py:320` `TableFile`. No
  pipeline-configs record names any as its `generatorClass`
  (`getty_replacement_uris` is `getty.ReplacementFile`,
  `unidentified_people_ulan` is `copied.UriJudgments`; the rule tables are
  `TableDownload`). `artifacts/getty.py:11-14` says Getty's endpoint no
  longer has what the first two ask for and "`ReplacementUris` stays for
  when the endpoint says it again". Tests still use them (`test_copied.py`,
  `test_identifier_lookup.py`, `test_member_mixins.py`, `test_artifacts.py`,
  `test_artifact_stores.py`, `test_artifact_sheets.py`,
  `test_lcsh_period_components.py`, `test_web_config.py`).
- **To do:** keep (and say so in each class's docstring), or delete with
  their tests. `TableFile` is the file twin of `TableDownload` and shares
  `GivesTables` (#696): deleting it removes the only file-fed tables
  generator.
- **Size:** S.

### CP-22. `CommandHandler.process`: the `except NotImplementedError` fallback, with a `print`

- **Ids:** `CP-22` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 4 (`cli/_handler.py:338, 383`); the same as CA-2.27.
- **Kind:** fix (dead code)
- **Status on 2026-12-25:** not started (the comments were corrected in PR #495; the code is there)
- **Now:** `cli/_handler.py:256-263`: `try: manager = self.make_manager(wks, args)` / `except NotImplementedError:` / `print(f"{args.command}: {len(sources)} source(s) over {wks} worker(s), ...")` / `return None`. `:212-215`, the base `make_manager`, raises it; every worker command overrides `make_manager` (ten definitions under `cli/`).
- **To do:** drop the `try` / `except`, leaving `manager = self.make_manager(wks, args)`: a subclass that forgets `make_manager` then fails with the base's message. A test in `tests/` that a bare `CommandHandler` subclass raises `NotImplementedError` from `process` (check first that no test relies on the printed line: `git grep -n "source(s) over" tests`).
- **Size:** eight lines.

### CA-2.38. Retired script names in `lux export`'s usage text

- **Ids:** `CA-2.38` (outstanding)
- **Status:** Awaiting Rob's word on the unlisted files (all, or only `export.py`): CLAUDE.md says "Docstrings that name an old script (`run-merge.py`'s body) say where the code came from", which may be why they were kept.
- **Priority:** unset
- **Source says it needs:** a word from Rob on the unlisted ones: CLAUDE.md says "Docstrings that name an old script (`run-merge.py`'s body) say where the code came from", which may be why they were kept.

- **From:** `docs/comment-audit-2026-12-08.md` §2 `cli/`, `identify.py:6`, `merge.py:39-40`, `reconcile.py:46-47`, `export.py:3,5-7`, `viz.py:17`, `backup.py:4`, `_background.py:17-18`, `initialize.py:36-37` (Noisy: "retired script names and item numbers in usage text")
- **Kind:** docs
- **Status on 2026-12-25:** partly done. #495 cleaned `identify.py`, `merge.py:39-40` (`--all` wording), `reconcile.py`, `viz.py`, `backup.py`, `_background.py`, `initialize.py` (grep for `run-*.py`, `.sh`, `item N` finds nothing in them at the audited places). `export.py` still has it.
- **Now:** `cli/export.py:15-17`: "Replaces `run-export.py`, `manage-data.py --nt`, export-source.py, exportExternal.py, make_dataset_lmdb.py, make_external_lmdb.py and the `export_parallel.sh` / `nt_parallel.sh` loops." This docstring is the command's `--help` text. The same kind of line, not listed by the audit, is in `cli/build.py:16` ("What `run-all.sh` did, as one command"), `cli/clear.py:11` ("Equivalents of the `manage-data.py` flags:" and the table under it), `cli/counts.py:24,283`, `cli/harvest.py:10`, `cli/load.py:11`, `cli/merge.py:12-13`, and `cli/_introspect.py:3` ("item W10").
- **To do:** delete the three-line "Replaces ..." paragraph from `cli/export.py`. If Rob wants the others gone too: drop the "Replaces ..." sentence in `harvest.py`, `load.py`, `merge.py`; reword `build.py:16` to "The phases, in order:"; drop "(..., item W10)" from `_introspect.py:3`; `clear.py`'s flag table and `counts.py`'s two mentions go only if nobody still translates from `manage-data.py` (deleted in 0f5d4b22). No test matches these strings (check with `grep -rn "run-export\|Replaces" tests/`).
- **Size:** minutes.

### TODO-15. The remaining legacy root scripts

- **Ids:** `TODO-15` (outstanding)
- **Status:** Awaiting Rob: who runs `checkDataUpdates.py` / `populate-timestamps.py`, if anyone. Rob's standing instruction for the root scripts: "assess, don't delete".
- **Priority:** unset
- **Source says it needs:** Rob (who runs `checkDataUpdates.py` / `populate-timestamps.py`, if anyone)

- **From:** `docs/to-do.txt` E.15 ("Item 33: delete the legacy root scripts")
- **Kind:** decision
- **Status on 2026-12-25:** partly done: `manage-data.py`, the `run-*.py` scripts and the shell wrappers were deleted in 0f5d4b22 ("Delete manage-data.py and the scripts lux replaced"). Left at the repository root: `checkDataUpdates.py`, `fix-place-cycles.py` (+ `place-cycle-fixes.json`), `populate-timestamps.py`, `requirements.txt`.
- **Now:** nothing imports or tests them. `checkDataUpdates.py` polls sources for new dumps (its header: "Pipeline #439"); `populate-timestamps.py` writes dump dates to a Google Sheet; `fix-place-cycles.py` reads the idmap and writes `place-cycle-fixes.json`. Two comments name them as callers: `storage/cache/postgres.py:202`, `:491`. `cycleBreakPath`/`Mapper.break_cycles` were removed (#464), so `fix-place-cycles.py`'s output has no reader.
- **To do:** for each, say whether a `lux` command does its job (`lux download`'s staleness for `checkDataUpdates.py`; nothing for `populate-timestamps.py`) and whether anyone runs it; then delete, move to `old/`, or port as a command. Fix the two comments in `storage/cache/postgres.py` with whatever is decided. `requirements.txt` against `pyproject.toml`: delete if redundant.
- **Size:** small
