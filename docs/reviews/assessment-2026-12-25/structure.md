# Structure of `process/` and the source mappers: long methods and copies (2026-12-25)

Review fragment. Proposals only: nothing starts until Rob has approved it.
The tasks for implementing agents are in `structure-tasks.md`, with the
same numbers. `P` items are in `lux_pipeline/process/`; `M` items are in the
source mappers (`sources/`, with the base `Mapper` where a mapper item needs
it). The index of the whole assessment, with the register of items that
appear in two fragments, is `README.md` in this directory.

Paths are relative to `lux_pipeline/`. Line numbers are from `origin/main` at
`f3e9c633`, except `process/identity_resolver.py` (P8, P9), which is cited at
`origin/main` `3cee5473` (after #699, `AssertionLog`). They will move: find
symbols by name.

## Summary

**What this is.** Every item is a **move**: code is cut into named methods,
or a copy is replaced by a call, and the records a build writes are the same
bytes as before. Each item says how that is checked. Where the code being
moved holds a bug, the move keeps the bug and says so; the fix is a separate
item in the bugs section (`bugs.md`, cited as BUG<n>), and the item
says which of the two goes first. Two items are **rule fixes** with
identical output (M1, M2: work done in a constructor). One item is a fix
(M24) and two change the log but no record (M28, M35).

**Why now.** The structure review of 2026-12-24 ("Looked at and not proposed",
now STRUCT-NOTES in `docs/reviews/outstanding.md`)
left the long merge and mapper methods alone, because splitting them risks
output for no change in behaviour. Rob has asked again for anything that
reduces spaghetti. So they are proposed here, each with its verification, and
the merge ones wait on a comparison that does not exist yet (P0). The risk
the earlier review named has not gone away: P0 is what answers it.

**Main findings.**

1. `RecordMerger` (`process/merger.py:423-1294`) writes "merge a list
   property by id" nine times with seven different guards, and "merge
   dimensions" five times with two. Nobody can say which guard is intended
   (P4).
2. `merge_common` (268 lines), `Collector.collect` (171), `Reidentifier.
   process_entity` (155), `IdentityResolver.apply_incremental` (200),
   `Cleaner.process_names` (486), `LcnafMapper.process_rwo` (362) and
   `_make_datetime` (309) are each a run of sections that share locals. In
   two of them a local leaks from one section into the next and changes a
   record (LC's `lbl`, M6; merger's `shapes` list, P6).
3. Dead state is threaded through live code: `networkmap` through four
   signatures to a class that never reads it (P2); five attributes of
   `Reidentifier` (P1); 23 `*_path` attributes of `IdentityResolver` set to
   names that are not paths (P8).
4. Two constructors do work the rules say they must not: `Cleaner.__init__`
   reads a JSON file and opens an LMDB in every process that instantiates the
   configuration (M1); `QleverMapper.__init__` makes six idmap reads (M2).
5. Sixteen mappers end with the same wrap; `guess_type` has three signatures
   and three return types and the base declares none (M4). The lifespan check
   is written six times (M5). The four unit mappers write the same skeleton
   in four orders, and two of them walk every record twice (M3).

**Count.** 60 numbered items: `P0`-`P20` (21) and `M1`-`M39` (39). 6 at
priority 1, 15 at priority 2, 39 at priority 3. P20 and M37 to M39 were
added at assembly (2026-12-25) and are at the end, before "Recommended
order". The 56 items first written were 65 PRs (`P0`-`P19` 23, `M1`-`M36`
42); of the four added, only M37 is a PR, and it rides in M1's. Every
finding of the two reviews (`process/`: S1-S16; sources: S-1 to S-17) is
written out as one or more items; the table after the next one says which.
Seven items are written out with a recommendation **not** to do them (P15,
P17, P20, M20, M38, M39, and P19's second half); one is a fix, not a move
(M24). Four are duplicates of an item in another fragment and are not
implemented separately: P18 (architecture AR7), P6 (BUG20 with BUG26, if
BUG20 is approved), M23 (BUG24) and M26 (architecture IN1). The register is
in `README.md`.

Risk: **L** = covered by unit tests, or constants only; **M** = runs on
every record of a phase, proved by a databox_dev comparison that exists;
**H** = merge output, proved by a comparison that has to be built first (P0).

| # | Proposal | Priority | Risk | Phase | Base class | Waits on |
|---|---|---|---|---|---|---|
| P0 | The merge comparison (a: fixture test, b: databox_dev harness) | 1 | L | none (tests) | no | decision |
| P1 | `Reidentifier`: dead state removed | 1 | L | merge | no | none |
| P2 | The dead `networkmap` chain removed | 1 | L | reconcile | no | decision (a set-up line) |
| P3 | `Collector.collect` as methods | 2 | M | reconcile | no | P2 |
| P4 | `RecordMerger`: `_merge_dimensions`, `_merge_by_id`, `merge_common`'s sections (a, b) | 1 | H | merge | no | P0 |
| P5 | `merge_activity`: the timespan choice | 2 | H | merge | no | P0, P4 |
| P6 | `merge_place`: the geometry choice | 3 | H | merge | no | P0; BUG20 |
| P7 | `Reidentifier.process_entity` as methods | 2 | H | merge | no | P0, P1 |
| P8 | `IdentifyFiles`: the resolver's temporary files | 2 | M | identify | no | none |
| P9 | `apply_incremental` as its five steps | 2 | M | update | no | P8 |
| P10 | The record reconciler: `call_reconcilers` in three, `None` for "not yet", `DebugGraph` | 2 | M | reconcile | **yes** (`DebugGraph` held by `base.Reconciler`) | P3 |
| P11 | The orchestrator renamed `RecordReconciler` | 3 | L | none | no | P10 |
| P12 | One "already fetched since" check for the harvesters | 3 | L | harvest | **yes** | none |
| P13 | `Mapper.__init__`: tables built once | 3 | L | every mapper | **yes** | none |
| P14 | `_make_datetime`: the date corpus (a), then `DateParse` (b) | 2 | M | every mapper | no | a before b |
| P15 | `ReferenceManager`: `Metatypes` and `DoneRefs` split out | 3 | M | reconcile, merge | no | decision (recommended defer); INF-1 |
| P16 | `ValidationTally` | 3 | L | none | no | none |
| P17 | `Acquirer.acquire` as four stage methods | 3 | M | reconcile, merge | **yes** | decision (recommended no) |
| P18 | `UpdateReconcileManager`, `UpdateMergeManager` | 2 | L | none | no | architecture C |
| P19 | The two lifecycles written down; `Fetcher.session` lazy | 3 | L | none | **yes** (session) | DUP-3.2 for the session |
| M1 | `Cleaner` opens its files on first use | 1 | L | merge | no | none |
| M2 | `QleverMapper` reads its idmap terms on first use | 2 | L | export | no | none |
| M3 | Unit mappers: one walk (a), `UnitMapper.transform` template (b), bodies as methods (c) | 2 | M | reconcile | **yes** (b) | a, b, c in order |
| M4 | `Mapper.wrap` (a); one `guess_type` contract (b) | 2 | M | reconcile, index | **yes** | none |
| M5 | `Mapper.drop_impossible_lifespan` | 2 | M | reconcile | **yes** | none |
| M6 | `LcnafMapper.process_rwo` as methods (a: helpers, b: sections) | 1 | M | reconcile | no | BUG9 |
| M7 | `WdMapper`: tables as class constants (a), sections (b) | 2 | M | reconcile, index | no | none |
| M8 | `Cleaner.process_names` (a) and `transform` (b) as methods | 2 | H | merge | no | P0, M1 |
| M9 | Reconcilers' name tables built once | 3 | M | reconcile, index | **yes** (body of `base.Reconciler.extract_names`) | none |
| M10 | `GettyMapper`: three helpers, `UlanMapper.transform` | 3 | M | reconcile | no | BUG2, BUG11 |
| M11 | `DnbMapper`: home page, `handle_person`, `transform` | 3 | M | reconcile | no | BUG28, BUG29, M5 |
| M12 | `BnfXmlMapper`: `_about`, `_first` | 3 | M | reconcile | no | BUG18 |
| M13 | `BneMapper.handle_person` as methods | 3 | M | reconcile | no | BUG6, BUG16, BUG17, M5 |
| M14 | `OrcidMapper.transform` as methods | 3 | M | reconcile | no | BUG15 |
| M15 | `GnMapper.transform` as methods | 3 | M | reconcile | no | BUG14 |
| M16 | `PleiadesMapper.parse_place` as methods | 3 | M | reconcile | no | none |
| M17 | `WofMapper.transform` as methods | 3 | M | reconcile | no | BUG12, BUG13, BUG21 |
| M18 | `RorMapper.transform`: `dated_event`, methods | 3 | M | reconcile | no | BUG3 |
| M19 | `Mapper.language(code)` | 3 | M | reconcile | **yes** | M16 |
| M20 | `Mapper.parse_xml` with a failure policy (ORCID, GeoNames) | 3 | M | reconcile | **yes** | decision (recommended no) |
| M21 | `JapanMapper`: `year_span`, one preamble | 3 | M | reconcile | no | none |
| M22 | `ViafMapper.transform` as methods; one `source_links` | 3 | M | load, reconcile | no | VIAF decision |
| M23 | The VIAF load and the Wikidata acquirer | 3 | M | load | no | VIAF decision |
| M24 | Commons licences through the wikimedia acquirer (**fix**) | 3 | M | merge | no | decision; P0 |
| M25 | Small things in the Cleaner | 3 | L | merge | no | P0a (or in M8b) |
| M26 | `Mapper.extract_index_data`'s docstring | 3 | L | none | no | none |
| M27 | `get_wikidata_qid` out of `mapper_utils` | 3 | L | none | no | none |
| M28 | `validate_timespans`: an event, not a warning per record | 3 | L | none (log) | no | none |
| M29 | `test_birth_death`: one rule, two readers | 3 | M | reconcile, merge | no | M5 |
| M30 | Dead code in `sources/wikidata/` | 3 | L | none | no | M7a |
| M31 | `WdLoader` no longer a `WdFetcher` | 3 | L | load | no | none |
| M32 | Dead tables in `ViafMapper.__init__` | 3 | L | none | no | none |
| M33 | `YcbaMapper`'s unused datacache | 3 | L | none | no | M3b |
| M34 | `IpchMapper`'s copies of the base | 3 | L | none | no | none |
| M35 | `YulMapper` housekeeping | 3 | L | none (log) | no | M3b (or in M3c) |
| M36 | `wikipedia/loader.py`'s `Loader` alias | 3 | L | none | no | none |
| P20 | `merge_slice` and `reconcile_slice`: 365 and 250 lines (**don't**) | 3 | H | reconcile, merge | no | decision (recommended no) |
| M37 | `Cleaner.__init__` reads `external["wikimedia"]` unguarded | 2 | L | merge | no | with M1 |
| M38 | `QleverMapper.transform`: 512 lines (**don't**) | 3 | M | export | no | decision (recommended no) |
| M39 | Bare `except:` in the mappers, the merger and the reidentifier (**don't** as a sweep) | 3 | M | reconcile, merge | no | decision (recommended no) |

**Where each finding went.**

| `process/` finding | Items | Sources finding | Items |
|---|---|---|---|
| S1 `merge_common`, by-id copies | P4 (label: BUG22) | S-1 `Cleaner.__init__` | M1 |
| S2 `merge_activity` | P5 (asymmetry: BUG25) | S-2 `QleverMapper.__init__` | M2 |
| S3 `merge_place` | P6 | S-3 `process_names`, `transform` | M8 |
| S4 `Collector.collect`, `networkmap` | P2, P3 | S-4 the wrap, `guess_type` | M4 |
| S5 `Reidentifier` | P1, P7 | S-5 lifespan check | M5, M29 |
| S6 `process/reconciler.py` | P10 | S-6 `process_rwo` | M6 (A7: BUG9) |
| S7 `IdentityResolver` | P8, P9 | S-7 unit `transform`s | M3 |
| S8 `process_items` | P12 | S-8 `WdMapper` | M7 |
| S9 `Acquirer.acquire` | P17 | S-9 `ViafMapper`, the link loop | M22 |
| S10 `Mapper.__init__` | P13 | S-10 VIAF load and Wikidata | M23 |
| S11 `_make_datetime` | P14 | S-11 Commons licences | M24 |
| S12 build and update mode | P18 (architecture C) | S-12 `extract_names` tables | M9 |
| S13 `ReferenceManager` | P15 | S-13 long `transform`s | M10-M18 |
| S14 `ValidateManager._one` | P16 | S-14 `parse_xml`, language, ROR, Japan | M18-M21 |
| S15 two `Reconciler`s | P11 | S-15 stale docstring, `get_wikidata_qid`, warning, `test_birth_death` | M26-M29 |
| S16 lifecycle | P19 | S-16 Cleaner tidiness | M25 |
| (none) the merge comparison | P0 | S-17 dead and copied code | M30-M36 |

**The approved infrastructure items.** INF-1 (store capabilities declared,
not probed), ART-1 (`Artifact`), CLI-1 (`Installation`) and STO-2 (the
idmap's PREPARE fallback; BUG8 in the bugs section) were approved on
2026-12-25. STO-2 (PR #701), CLI-1 (PR #702), ART-1 (PR #703) and INF-1 (PR
#704) are merged. ART-1
and CLI-1 touch no file named here. STO-2 is in `storage/idmap/postgres.py`
only. INF-1 touches the probes in `ReferenceManager.__init__` (P15) and
`merge_slice`'s `getattr(final, "use_idmap", None)` (which M1 leaves as it
is): P15 waits for it. No other item here overlaps them.

No item adds, renames or retires a config key or a class path a record
names, so none needs a pipeline-configs companion PR. (M2 mentions a
`qlever` results record; that is left with the MarkLogic removal and is not
part of M2's task. M23(b) adds a documented load order, not a key.) Each task says how to confirm it.

No item edits a loop in `process/phases/` or a `with timer.stage(...)` /
`with timing.stage(...)` block. P2 changes two set-up lines of
`phases/reconcile.py` if Rob chooses option (a); P11 its import line and
one set-up line; P15 one set-up line. Where a method
being split contains a `with self._step(...)` block (P9), the block moves
whole.

---

## P. `process/`

### P0. The merge comparison (priority 1)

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

### P1. `Reidentifier`: dead state removed (priority 1)

**Now.** `process/reidentifier.py:26-27, 35-36`: `self.collector = None`,
`self.reconciler = None`, `self.use_slug = True`, `self.equivalent_refs =
True`; `:60-65` `find_slug`. Grep of `lux_pipeline/`: nothing reads any of
them (`find_slug` reads `use_slug`; nothing calls `find_slug`).
`tests/test_determinism_fixes.py:171, 173` sets two of them on a hand-built
instance. In `process_entity`, `all_equivs = []` at `:311` is followed by
`return result`.

**Problem.** A reader of the class that rewrites every id in every merged
record has to prove to themself that five of its attributes do nothing.

**Proposed.** Delete the four attributes, `find_slug`, the dead assignment,
and the two lines in the test.

**Benefit.** Fourteen lines fewer in a file where every line is suspect.

**Risk: L.** No output change; merge. Checked by the existing reidentifier
tests.

**Decision.** None.

### P2. The dead `networkmap` chain removed (priority 1)

**Now.** `process/collector.py:6` `def __init__(self, config, idmap=None,
networkmap=None)` ignores its `networkmap` and at `:15` does
`self.networkmap = config.instantiate_map("networkmap")["store"]`, which no
method of `Collector` reads. `process/reconciler.py:15`
`Reconciler.__init__(self, config, idmap, networkmap, ...)` exists to pass it
on (`:36`). `process/phases/reconcile.py:211` `reconcile_slice(cfgs, idmap,
networkmap, to_do, ...)` takes it to pass it on (`:236`).
`process/tasks/reconcile_task.py:245` and `cli/viz.py:168` instantiate the
store only to pass it. Fetchers get the map from `Config.give_networkmap`
(`config.py:953-963`), which builds it if it is not built.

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

### P3. `Collector.collect` as methods (priority 2)

**Now.** `process/collector.py:111-281`, 171 lines, nested eleven deep. One
`while equiv:` loop that: skips a done uri (`:152`); splits and canonicalises
it (`:157-170`); acquires the record (`:172`); asks `should_process_record`
(`:177-187`); adds it to `rec["equivalent"]` and `equiv_recs` (`:190-199`);
then walks the fetched record's own equivalents (`:202-278`): counts
prefixes, canonicalises, checks the different-from pairs, applies
`external_uri_rewrites` and `other_external_matches`, the `uniquePerRecord`
option, and writes `debug_graph`. `done` and `base` are lists used only for
membership (`uri in done`, `eqid in base`). `Collector` has no test of its
own.

Two behaviours a reader would not expect, both kept:

- the `done` test at `:152` is on the uri as popped, and the append at
  `:279` is of the canonical form, so a non-canonical alias of a done uri is
  acquired again (`should_process_record` then decides);
- the `continue`s at `:182`, `:187` and `:194` skip the
  `done.append(uri)` at the bottom, so a record that failed the check is not
  marked done.

**Problem.** The crawl that decides which external records join a cluster
cannot be read in one sitting, and has no test.

**Proposed.** On `Collector`, bodies moved verbatim:

- `_canonical(self, uri, base, done)` (`:157-170`): returns `(source,
  identifier, uri)` or None (after the `done.append` the None path does);
- `_keep(self, rec, cls, lbl, xrec, equiv_recs)` (`:190-199`): returns False
  for the record with no id;
- `_follow(self, xrec, equiv, equiv_recs, done, base)` (`:202-278`), with
  `_rewritten(self, eqid, currids)` for the unknown-source branch and
  `_unique_per_record(self, known, currids)` for the known one;
- `collect` keeps the loop, its three `continue`s and the final append.

`done` and `base` become sets (membership only; their order is never read).
`equiv` stays a list: `pop(0)` order is the crawl order.

**Benefit.** Each decision of the crawl has a name and a test.

**Risk: M.** Reconcile. Output identical: the equivalents each record ends
with and the order they are added in.

**Decision.** None for the move. The pre-canonical `done` check is noted for
Rob (it costs repeat acquires; recommended: leave it). The second kept
behaviour, the skipped `done.append`, is BUG53 in the bugs section
(recommended "don't" until measured). **Overlap:** the security fragment's
SEC43a makes `done` a set, with a new `tests/test_collector.py`. The set
change is made once: SEC43a first if both are approved (it is one line and
brings the test), and this item then finds `done` a set and changes `base`
only.

### P4. `RecordMerger`: the nine "by id" copies and the five dimension copies (priority 1)

**Now.** `process/merger.py`. The block "append `merge[prop]`'s members that
`rec[prop]` does not have, by id" is written nine times. The copies differ in
how the existing ids are read and in what a new member must have:

| Where | Properties | Existing ids | Self added | A new member is taken when | Other |
|---|---|---|---|---|---|
| `merge_type` `:500-508` | `broader` | `x.get("id")` `if x` | yes | `i.get("id")` is truthy | |
| `merge_place` `:584-592` | `part_of`, `approximated_by` | `x.get("id")` `if x` | yes | `"id" in i and i["id"]` | |
| `merge_actor` `:614-621` | `residence` | `x.get("id")` `if x` | no | `i.get("id")` is truthy | |
| `merge_humanmadeobject` `:674-684` | eight | `x["id"]` `if "id" in x` | no | `"id" in i` | `try/except: continue` round the id set |
| `merge_linguisticobject` `:733-740` | six | `x["id"]` `if "id" in x` | no | `"id" in i` | |
| `merge_set` `:785-792` | `about` | `x["id"]` (raises) | no | always (`i["id"]` raises) | |
| `merge_visualitem` `:835-842` | six | `x.get("id")` `if x` | no | `"id" in i and i["id"]` | |
| `merge_activity` `:981-1006` | five | `x["id"]` `if "id" in x`, plus the ids in `rec["part"]` | no | `"id" in i` | creates `rec[prop]` |
| `merge_common` `:1262-1268` | `classified_as`, `equivalent`, `member_of` | `x["id"]` `if "id" in x` | no | `"id" in i` | |

(`"id" in i` on a member that is a string is a substring test, and
`i.get` on one raises: the variants are not interchangeable on bad data.)

The dimension block is written five times: `merge_humanmadeobject`
`:699-718` (compares only when both have `unit`, `try/except` that treats an
error as "found", no creation of `rec["dimension"]`), and identically at
`:760-777`, `:803-820`, `:851-868`, `:877-894` (unguarded, creates the
list), each with the same comment about a bug fixed long ago.

`merge_common` (`:1027-1294`) is: the type guard (`:1028-1053`); copy the
keys `rec` lacks (`:1057-1065`); three name-type dicts built per call
(`:1071-1106`); names and identifiers (`:1108-1200`); notes (`:1214-1242`);
`subject_of` (`:1244-1260`); the by-id properties; `representation`
(`:1270-1286`); the dispatch to `merge_<type>` (`:1291-1294`).
`alternateType["_label"]` is `"Sort Name"` (`:1098`): BUG22 in the bugs section.
The class-dependent aliases (`merge_event = merge_activity`, ...) are set as
instance attributes in `__init__` (`:426-437`).

**Problem.** A fix to one copy is a change to one property of one class;
the other eight stay. Nobody can say which guard is intended. The method
that every cluster member passes through is 268 lines with eleven levels of
nesting.

**Proposed.** On `RecordMerger`, same module. Two PRs.

- **P4a.** `_merge_dimensions(self, rec, merge, guarded=False)`: the four
  identical copies call it plain, `merge_humanmadeobject` with
  `guarded=True` (its `unit` test, its `try/except`, and no creation of the
  list). And `merge_common`'s sections as methods called in today's order:
  `_merge_names(rec, merge, msource)` (`:1108-1200`, with
  `_name_types()` returning the three dicts), `_merge_notes` (`:1214-1242`),
  `_merge_subject_of` (`:1244-1260`), `_merge_representation`
  (`:1270-1286`). The three dicts are built **per call, as now**: they are
  appended into records (`main["classified_as"].append(primaryType)`,
  `:1170`), so a dict shared between records could be changed through one
  record and read in another. They also read `self.globals`, so they cannot
  be class attributes. The aliases move from `__init__` to class level
  (`merge_event = merge_activity` after the methods): `getattr(self,
  f"merge_{t}")` finds either.
- **P4b.** `_merge_by_id(self, rec, merge, prop, *, existing="get",
  accept="present", include_self=False, swallow=False, create=False,
  extra_ids=())`, with `existing` one of `"get"` (`x.get("id")` `if x`),
  `"in"` (`x["id"]` `if "id" in x`), `"raw"` (`x["id"]`) and `accept` one of
  `"truthy_get"`, `"present_truthy"`, `"present"`, `"raw"`: exactly the
  table above. Each of the nine sites calls it with its own row. The
  docstring carries the table. Nothing is collapsed.

**Benefit.** `merger.py` loses about 170 lines; the differences between the
copies are one table instead of nine places; `merge_common` reads as a list
of what it merges. A later decision to use one guard everywhere is then a
change to the arguments at nine call sites, measured by P0.

**Risk: H.** Merge output for every record. Byte-identical by construction
if every row of the table is kept; proved by P0a's cases for each row and
P0b on databox_dev.

**Decision.** Approve the extraction with the variants kept. Collapsing the
variants to one is **not** part of this item: it changes behaviour on
records with members that have no id, and belongs in the bugs section after
P0b has counted how many records each variant decides differently.

### P5. `merge_activity`: the timespan choice (priority 2)

**Now.** `process/merger.py:900-978`. Both timespans are read (`:904-913`);
an end of `01-01` a year after a `01-01` begin is rewritten to the last
second of the year before (`:915-927`); an "estimated" or "possibly" `rec`
timespan loses outright (`:928-936`); otherwise each side's length is
computed and the shorter wins (`:937-978`). In that last part:

- `re` is a local name (`:911`) in a module that imports `re`;
- `rb_bc = True` (`:946`) and `re_bc = True` (`:951`) are set and never
  read;
- `rec`'s dates have a leading `-` stripped (`:944-951`) and `merge`'s do
  not (`:964-976`), so a BC date in `merge` fails `strptime` and `merge`'s
  timespan is never preferred (BUG25 in the bugs section);
- a failed parse gives `rec` `timedelta(100000)` (`:959`) and `merge` `None`
  (`:974`); a missing date gives `rec` a warning and `timedelta(100000)`
  (`:961-962`);
- `if mdelta and mdelta < rdelta` (`:978`): a `merge` timespan of zero
  length is falsy and never wins.

**Problem.** Ninety lines inline, two copies of the parse that differ in
ways that matter, in the method that merges every event.

**Proposed.** `_span_length(self, begin, end, strip_bc)`: strips a trailing
`Z`, a leading `-` when `strip_bc`, parses both, returns the `timedelta` or
None. `_pick_timespan(self, rec, merge)`: `:900-978`, calling it with
`strip_bc=True` for `rec` and `False` for `merge`, mapping `rec`'s None to
`timedelta(100000)` with `is None` (not `or`: a zero-length span is falsy),
keeping the warning for `rec`'s missing dates and the `if mdelta and` test.
The locals are renamed (`r_end` for `re`); the two dead flags go.

**Benefit.** The asymmetry becomes one visible argument, which the bugs
section's fix then removes in one line.

**Risk: H.** Merge. Identical, including the asymmetry. P0a cases: AD/AD,
BC `rec` and AD `merge`, AD `rec` and BC `merge`, a zero-length `merge`
span, an unparseable date on each side, the `01-01` rewrite, "estimated".

**Decision.** None for the move. The BC asymmetry is BUG25 in the bugs
section: this item goes first, and BUG25 is then a one-argument change.

### P6. `merge_place`: the geometry choice (priority 3)

**Duplicate of BUG20 with BUG26 (bugs fragment) if BUG20 is approved; then
not implemented separately.** BUG20 rewrites both halves of this block and
is written straight into the two methods named below. This item stands
alone only if BUG20 is refused.

**Now.** `process/merger.py:511-582`. Both `defined_by` values are parsed
into a `shapes` list (`:518-541`), then a nine-branch choice (`:543-582`).
A value that is JSON but not a `FeatureCollection` appends nothing to
`shapes` (`:520-530`), so `shapes[1]` (`:544`) raises `IndexError`, or the
second shape is read as the first. That fault is BUG26 in the bugs section;
the move keeps it. BUG20 in the bugs section rewrites the parse and the
ranking in this same block for multipolygons (#168).

**Problem.** Parsing and choosing are one 70-line block, and the short-list
case is invisible in it.

**Proposed.** `_parse_shapes(self, rec, a, b)` returning the list exactly as
built today (so the short list is kept), and `_pick_geometry(self, rec,
shapes)` for the choice.

**Benefit.** Small: two names for two jobs, and the short-list case becomes
visible.

**Risk: H.** Merge, Places only. Identical; P0a cases over point, polygon,
box, unparseable WKT, unknown text and the short list.

**Decision.** Order against BUG20 (and BUG26, which edits the same ten
lines and may ride in BUG20's PR). Recommended: **BUG20 first**, written
straight into the two methods named here (it rewrites both halves anyway),
and this item is then closed by it. If BUG20 is not approved, this item
stands alone and BUG26 is then a change to `_parse_shapes`.

### P7. `Reidentifier.process_entity` as methods (priority 2)

**Now.** `process/reidentifier.py:197-351`, 155 lines: the early returns
(`:204-228`); the equivalents looked up (`:230-244`); the record's own YUID
or the fallback, with the two events (`:246-303`); for a top node, the
cluster's members read, capped and compared (`:305-339`); for a nested
node, the external reference kept (`:340-349`). `_node_keys` (`:79-108`)
derives the same keys for the prefetch and says "MUST stay in step with
process_entity"; `batch_misses` counts when it has not.

**Problem.** The method that rewrites every id of every merged record is 155
lines with five jobs, and its twin walk is kept in step by a comment.

**Proposed.** On `Reidentifier`: `_yuid_for(self, recid, qrecid, equivs,
qcls)` returning the YUID or None (`:230-303`, events included);
`_top_equivalents(self, record, uu, recid, equivs)` (`:305-339`);
`_embedded_reference(self, record, recid, uu)` (`:340-349`); and
`_class_of(self, node, qcls, top)` for the one derivation `_node_keys`
(`:94-97`) and `process_entity` (`:213-216`) both write. The long comments
move with their code.

**Benefit.** The two walks share the line that most needs to stay in step.

**Risk: H.** Merge, every id of every record. Identical; `batch_misses`
must stay 0 over P0b's run (it is the existing guard that the walks agree).

**Decision.** None.

### P8. `IdentifyFiles`: the resolver's temporary files (priority 2)

**Now.** `process/identity_resolver.py` at `origin/main`:
`IdentityResolver.__init__` sets 24 attributes to bare file names
(`:323-346`, `self.sorted_path = "assertions.sorted"` ...), which are not
paths anything could open; `resolve_identity` sets 23 of them again under
its temporary directory (`:1241-1263`); `apply_incremental` sets four
(`:1472-1475`). `clusters_sorted_path` (`:329`) is set and read nowhere.
(S7's stale docstring is fixed on main: the module names `AssertionLog`.)

**Problem.** The same list twice, and a constructor that sets paths it
cannot know. A new step's file has to be added in two places or it is
written to the current directory.

**Proposed.** `IdentifyFiles(directory)` in `identity_resolver.py`: one
attribute per file, each the name joined to the directory (`self.sorted =
join(directory, "assertions.sorted")`, ...): the list that is in
`IdentityResolver.__init__` today, once. `resolve_identity` and `apply_incremental` build one
(`self.tmp = IdentifyFiles(td)`) where they now assign; every
`self.<x>_path` in the module becomes `self.tmp.<x>`; `__init__` sets
`self.tmp = None`. `temp_work_dir_path` stays (tests and `keep_temp` read
it). No relation to `WorkFiles`: that is the directory the phases share,
this is one run's scratch.

**Benefit.** One list. A use before `resolve_identity` fails on `None`
instead of writing `edges.tsv` in the working directory.

**Risk: M.** Identify and the update's identify. File names and contents
identical. Checked by the identify tests and `day8.sh`.

**Decision.** Rob left identify "alone beyond B1" (#699) on 2026-12-24; this is a
rename of attributes, not logic. Approve or leave.

### P9. `apply_incremental` as its five steps (priority 2)

**Now.** `identity_resolver.py:1412-1611` at `origin/main`, 200 lines. Its
docstring numbers five steps and the body follows them with comments:
deleted members out (`:1452-1465`); sort and aggregate (`:1467-1504`); the
live clusters the nodes touch (`:1506-1534`); union under the
different-from pairs (`:1536-1555`); assign, `before_write`, `assign_bulk`
(`:1557-1605`). The `out` dict is written by four of them. Separately, the
two presence flushes (`_record_presence` `:1099-1116`,
`_record_member_presence` `:1170-1185`) each keep a hand-counted batch;
`in_batches` is imported and used five times elsewhere in the module.

**Problem.** A 200-line method whose five steps cannot be tested apart; a
batching pattern written by hand where a helper is already imported.

**Proposed.** Five methods named for the docstring's steps
(`_remove_deleted`, `_run_edges`, `_expand_live`, `_union_live`,
`_plan_assignments`), each taking and returning what the next reads;
`apply_incremental` calls them, runs `before_write` and `assign_bulk`, and
builds `out`. The three `with self._step(...)` blocks move whole. The two
presence flushes become a loop over `in_batches(diff, self.batch_size)`
(same batch boundaries: both count one per item). `_apply_stream`'s flush
(`:989-997`) is **not** changed: it counts members and clusters together, so
`in_batches` would move its boundaries.

**Benefit.** The update's identify can be tested a step at a time; its
docstring and its code have the same shape.

**Risk: M.** The update's identify; the build's only through the presence
flushes. Identical `identity.json` and idmap.

**Decision.** As P8. An `IncrementalResult` class for `out` (the reviewer's
suggestion) is not proposed: `out` is the documented return value, read as a
dict by `update/identify.py` and written to `identity.json`.

### P10. The record reconciler (priority 2)

**Now.** `process/reconciler.py`. `call_reconcilers` (`:149-246`) does three
things: drops equivalents that are known to be different from each other
(`:160-183`); runs each source reconciler and collects ids, refusing one
that is different from an id already held (`:185-232`); writes the ids into
the record (`:234-245`), all inside `while new_equivs:`. `reconcile_uris`
(`:117-147`) uses the integers `1` and `2` to mean "no set yet" (`r_equivs =
1`, `cr_equivs = 2`, `while r_equivs == 1 or ...`). `debug_graph` (a dict of
lists, read by `cli/viz.py`) is written or merged by hand six times in three
shapes: append-or-create (`:76-81`, `collector.py:271-276`,
`base/reconciler.py:296-304, 328-334`), extend-or-assign (`:136-141`), and
append-if-absent-or-assign (`:195-205`).

**Problem.** The method that decides a record's equivalents is nested eight
deep with three jobs inside one loop; two integers stand in for sets; one
small structure is written six ways.

**Proposed.** `_drop_known_different(self, record, ids)`,
`_new_ids(self, record, ids, reconcileType)` and `_write_ids(self, record,
ids)` on the orchestrator; `None` for the two sentinels. `DebugGraph(dict)`
in `process/reconciler.py` with `add(src, dst, kind)` (append-or-create),
`extend(other)` and `merge_new(other)`, the three shapes kept as three
methods; the orchestrator, `Collector` and `base.Reconciler` hold one each
(`self.debug_graph = DebugGraph()`), so `cli/viz.py` reads a dict as before.
**BASE CLASS**: `process/base/reconciler.py`'s `Reconciler.__init__` sets
`debug_graph`, and `LmdbReconciler.reconcile` writes it.

**Benefit.** `call_reconcilers` reads as its three steps; the debug graph
has one writer.

**Risk: M.** Reconcile. `debug_graph` is written only under `self.debug`
(`lux viz`); the rest is a move. Identical, checked by the reconcile
assertion comparison and `tests/test_cli_viz.py`.

**Decision.** The base class's `debug_graph` becoming a `DebugGraph`:
recommended yes. If no, `DebugGraph` is used by the orchestrator and the
collector only, and the two sites in `base/reconciler.py` stay.

### P11. The orchestrator renamed `RecordReconciler` (priority 3)

**Now.** Two classes are named `Reconciler`: `process.reconciler.Reconciler`
(runs every source's reconciler over a record) and
`process.base.reconciler.Reconciler` (the base of a source's reconciler).
The first is imported by `phases/reconcile.py`, `tasks/reconcile_task.py`,
`cli/viz.py` and tests. No configuration record names either module path
(reviewer's grep of pipeline-configs `subs/`; to be confirmed by the task).

**Problem.** `from ...reconciler import Reconciler` means two different
things depending on the module, and both appear in `process/`.

**Proposed.** Rename the orchestrator `RecordReconciler`. No shim.
`phases/reconcile.py`'s import line and its one set-up line change.

**Benefit.** One name, one meaning.

**Risk: L.** No output change.

**Decision.** The name; and that the import and set-up line of the phase
file may change. If P2(b) was chosen to avoid touching that file, leave this.

### P12. One "already fetched since" check for the harvesters (priority 3)

**Now.** `process/base/harvester.py:455-463` (`ASProtocol.process_items`)
and `:726-733` (`ASHarvester.harvest_from_list`) both read the datacache
row's `insert_time`, treat a missing row as None, and skip the fetch when it
is later than the change. `process_items` is 93 lines (`:387-479`).

**Problem.** One rule ("do not fetch what was stored after the change") in
two classes; a fix to one is not a fix to the other.

**Proposed.** `HarvestProtocol.fetched_since(self, cache, ident, dt)`
(**BASE CLASS**) called by both; `ASProtocol._change_of(self, it)` for the
item-to-`(chg, ident, dt)` part of `process_items` (`:389-441`), returning
None for an item to skip. The "done with the stream" return, the yields and
the fetch stay in `process_items`.

**Benefit.** One place for the freshness rule.

**Risk: L.** Harvest. Identical; `tests/test_harvester_protocols.py` and
`test_harvest_task.py` cover both paths with file feeds.

**Decision.** A method on `HarvestProtocol`. Recommended yes.

### P13. `Mapper.__init__`: tables built once (priority 3)

**Now.** `process/base/mapper.py:25-134`. Every mapper instance: sets seven
process-wide `model.factory` flags (`:26-34`); scans `vocab.instances` for
languages, materials and units (`:36-46`); builds a 65-entry
`lang_three_to_two` dict (`:48-113`) and `must_have` (`:115`); compiles two
regular expressions (`:128-134`). No file is opened. About thirty mappers
are instantiated per process. Nothing in the package writes to any of the
tables after `__init__` (grep), and nothing registers a vocabulary instance
at run time.

**Problem.** A 110-line constructor, most of it constants, run about thirty
times a process; what is a constant and what is per-instance state cannot be
told apart.

**Proposed.** **BASE CLASS.** `LANG_THREE_TO_TWO`, `MUST_HAVE` and the two
regexes as class attributes; the vocabulary scan in a classmethod that
caches its three results on `Mapper` at first use; `__init__` binds the same
names on the instance (`self.process_langs = ...`) so no mapper changes. The
factory flags stay in `__init__` as they are: `sources/pleiades/mapper.py:8`
and an unconfigured source set one of them again, and moving them to import
time would change which assignment is last.

**Benefit.** `__init__` drops from 110 lines to about 25, and what is a
constant looks like one.

**Risk: L.** Constants. The instance attributes become shared objects: a
mapper that mutated one would now change it for all. None does today; the
task greps again.

**Decision.** Base class. Recommended yes, with the factory flags left.

### P14. `_make_datetime`: the date corpus, then `DateParse` (priority 2)

**Now.** `process/utils/mapper_utils.py:303-611`, 309 lines, 72 branches.
Six stages in line: rewrites of the string (`:314-370`); three fast paths
through `np.datetime64` (`:375-421`), each ending with the same four lines
("`if not precision: return process_np_datetime(dt, value)` else
`(dt, precision)`"); `dateutil` (`:433`); EDTF (`:437-519`); `DateDataParser`
(`:522-547`); the precision and the final tuple (`:549-611`). `value`,
`is_bce_date`, `begin` and `prec` are locals carried from stage to stage. It
is cached by `_make_datetime_cached` (`:291`), with its problems in a
thread-local. `tests/test_make_datetime_end.py` and
`test_mapper_dated_event.py` cover a handful of strings.

**Problem.** Every date in every record goes through it, and a change to
one stage cannot be checked against the strings the other stages handle.

**Proposed.**

- **P14a, first, on its own.** The corpus: every distinct date string the
  mappers hand to `make_datetime` over `mapcmp2.py`'s samples (a wrapper
  that logs the argument, run once on databox_dev; about 50,000 strings
  expected), with the `(begin, end)` result or None and the problems
  reported, reduced to a few thousand by shape (digits replaced) plus every
  string that reaches the EDTF or `DateDataParser` stage. Stored as
  `tests/data/dates/corpus.tsv`; `tests/test_make_datetime_corpus.py` runs
  the current function over it. `dp_settings` has `PREFER_DATES_FROM:
  "past"` (`:25`), so some results depend on today's date: the builder runs
  the corpus under two different dates and leaves out, and lists, the
  strings whose results differ.
- **P14b.** `class DateParse` in the same module: one object per call
  holding `value`, `precision`, `is_bce`, `begin`; methods `rewrite`,
  `fast_path` (the three copies of the four lines become `_np_result(dt,
  text)`), `by_dateutil`, `by_edtf`, `by_dateparser`, `result`; `parse()`
  runs them in today's order with today's early returns. `_make_datetime`
  becomes `return DateParse(value, precision).parse()`. `make_datetime`,
  the cache and the thread-local are untouched.

**Benefit.** P14a is worth having whatever is decided about P14b: it is the
first test of the date parser as a whole. P14b makes each stage testable.

**Risk: M.** Every mapper. Identical over the corpus, and over `mapcmp2.py`
for every source.

**Decision.** P14a: yes. P14b: the 2026-12-24 review said "pure functions,
leave alone"; the function stays pure, the class holds one call's state.
Recommended yes, after P14a has merged and shown the corpus is stable.

### P15. `ReferenceManager`: `Metatypes` and `DoneRefs` split out (priority 3)

**Now.** `process/reference_manager.py`: one class with three jobs: the
metatypes files (`write_metatypes`, `merge_metatypes`); the done-references
file (`write_done_refs`, `iter_done_refs`, `_split_done_ref`); the live
reference queue (`_claim_size`, `pop_ref`, `did_ref`, `resolve_refs`,
`walk_for_refs`, ...). `__init__` (`:30-84`) instantiates two map stores
(`:34-35`) and calls the store's `prepare_queue()` (`:71-73`), which in
Postgres makes an index.

**Problem.** One class with three jobs and a constructor that does store work.

**Proposed.** `Metatypes(work_files)` and `DoneRefs(work_files, done_refs,
idmap)` in the same module, holding the first two jobs; `ReferenceManager`
keeps the queue and every name the verbatim loops call (`pop_ref`,
`did_ref`, `walk_top_for_refs`, `write_metatypes` as a one-line call to its
`Metatypes`, ...). `prepare_queue()` moves to a method
`ReferenceManager.prepare()` called from the reconcile set-up.

**Benefit.** Modest. The queue is the hard part of the class and would be
read without the file handling around it.

**Risk: M.** Reconcile and merge. Identical. The delegating one-line
methods kept for the loops are close to what the no-shim rule forbids.

**Decision.** Whether this is wanted at all. Recommended: **defer**. The
loops pin most of the names, so the split leaves a `ReferenceManager` that
delegates, and `prepare()` needs a new set-up line in
`phases/reconcile.py`. The task is written out in full for a yes. Related:
the `getattr(self.all_refs, "prepare_queue", None)` and `marks_claims`
probes in this constructor (`:70-73`, `:81-82`) are instances of INF-1
(store capabilities probed, not declared), approved and being implemented;
this item must not start until INF-1 has merged, and takes whatever
declared form INF-1 gives those two capabilities.

### P16. `ValidationTally` (priority 3)

**Now.** `process/tasks/validate_task.py:183`: `_one(self, rec, name,
ctype, v, counts, kinds, samples, report)`; `counts`, `kinds` and `samples`
are three accumulators made in `_distributed` (`:154-181`) and summarised
there.

**Problem.** Four accumulators handed through a method's signature are one
class not yet written (CLAUDE.md, "State belongs to a class").

**Proposed.** `ValidationTally` in the same module: `counts`, `kinds`,
`samples`; `add(cls, found)`; `kinds_list()` (`:179-180`). `_one` takes
`(rec, v, tally, report)`.

**Benefit.** `_one` takes four arguments instead of eight.

**Risk: L.** `lux validate` only; its report identical
(`tests/test_validate_task.py`).

**Decision.** None.

### P17. `Acquirer.acquire`: six mode switches (priority 3)

**Now.** `process/base/acquirer.py:130-212`:
`acquire(self, identifier, rectype=None, dataonly=False, store=True,
reference=False, refetch=False, data=None, cached=True)`. Its 83 lines are:
validate the identifier (`:139-142`); the recordcache lookup, under
`with timing.stage("acquire.cache_hit")` (`:145-164`); the fetch, under
`acquire.fetch` (`:166-169`); settle the type from the fetched data
(`:171-182`); `mapper.transform` under `acquire.map`, with the event for a
mapper that raises (`:184-198`); `do_post_map` under `acquire.post_map`
(`:206-212`). `dataonly`, `reference`, `refetch` and `cached` each switch
off one or more of these. The verbatim loops call it with keyword flags.

**Problem.** Eight parameters, five of them switches; which stages run for
which combination is read from four `if`s spread down the method.

**Proposed.** The signature stays. The body becomes four private methods on
`Acquirer`, each holding one whole stage block, unedited:
`_cached(identifier, rectype)` (the block at `:145-164`, returning the
record or None), `_settle_type(rec, rectype)` (`:171-182`, returning the
type, or a marker for the dict case that returns None today),
`_map(rec, rectype, reference, identifier)` (`:184-203`) and the existing
`do_post_map`. `acquire` is then the conditions and four calls.

**Benefit.** The switches are readable in one screen. Small: the stage
names already label the sections.

**Risk: M.** Reconcile, merge's references, refetch. Identical. The four
`with timing.stage(...)` blocks would move whole, which is the closest any
item here comes to the rule "never edit a `with timer.stage(...)` block":
the rule is written for `timer.stage`, and these are the module-level
`timing.stage`, but the intent is the same.

**Decision.** Do it, moving the stage blocks whole, or leave `acquire` as it
is. Recommended: **leave**. It is the one long method in `process/` whose
sections are already named, and it is 83 lines. If Rob says yes the task is
written out below and is half a day.

### P18. Build mode and update mode in `ReconcileManager` and `MergeManager` (priority 2)

**Duplicate of AR7 (architecture fragment); not implemented separately.**
Kept because Rob asked for every finding in full. Where the two differ,
AR7 is followed.

**Now.** `process/tasks/reconcile_task.py` reads `self.work_dir` at
`:151-153`, `:186`, `:203`, `:249-250`, `:260`, `:265`, `:272`, `:291-292`,
`:337-347`; `process/tasks/merge_task.py` at `:101-102`, `:139`,
`:153-155`, `:182`, `:196`, `:206`, `:239`, `:269`, `:280-287`. Each
`if self.work_dir:` is the update's path: no finishing steps, the changed
records sliced as `[n::max_workers]` instead of a datacache slice
(`reconcile_task.py:249-260`, read), the plan from `to_merge.txt`, always
the live idmap. `update/` already has one class per step (`UpdateStep`).

**Problem.** Two managers each hold two programs, chosen by one attribute
at eight or nine places. A change to a build's reconcile has to be read
past the update's branches, and the reverse.

**Proposed.** `UpdateReconcileManager(ReconcileManager)` and
`UpdateMergeManager(MergeManager)` in the same two files, overriding the
methods that branch (`maybe_add`, `check`, `_distributed`, `finish` in
reconcile; `check`, `plan`, `_distributed`, `prepare_snapshot` in merge);
the base classes lose every `work_dir` test. `cli/reconcile.py` and
`cli/merge.py` pick the class by `--work-dir`.

**Benefit.** A build's manager and an update's can each be read alone.

**Risk: L.** No record changes: the same calls reach `reconcile_slice` and
`merge_slice`. `tests/test_reconcile_task.py`, `test_merge_task.py`,
`test_update_reconcile.py`, `test_update_merge.py` and the
`tests/update_patterns/` oracle cover both modes.

**Decision.** This finding is also the architecture section's proposal C
(build and update as subclasses), which is item AR7 there. It is written out here because Rob asked
for every finding in full; **one** of the two is implemented, and where they
differ the architecture section's is the one to follow. Approve there.

### P19. The lifecycle of `process/base/` classes (priority 3)

**Now.** Two lifecycles exist and neither is written down. The components
a source instantiates (`Mapper`, `Acquirer`, `Fetcher`, `Reconciler`) have
`__init__` and one verb (`transform`, `acquire`, `fetch`, `reconcile`). The
sliced workers (`Sliced` subclasses: downloader, harvester, loader, index
loader, uploader) have `__init__`, `prepare(my_slice, max_slice, ...)` and
`process`. Three classes do work in `__init__` that neither lifecycle
allows: `Fetcher.__init__` opens a `requests.Session`
(`process/base/fetcher.py:18`), once per source per process through
`instantiate_all`; `Collector.__init__` instantiates the networkmap store
(P2); `ReferenceManager.__init__` instantiates two map stores and calls
`prepare_queue()` (P15).

**Problem.** "A component's `__init__` opens no files" is a rule with no
statement of where the work goes instead; each new class has to infer it.

**Proposed.** (1) A paragraph in `docs/codebase.md` naming the two
lifecycles and saying which a new class follows. (2) **BASE CLASS**:
`Fetcher.session` as a property that makes the `requests.Session` on first
use and sets the headers then.

**Benefit.** The rule has a positive form; thirty sessions per process are
not made for fetchers that never fetch.

**Risk: L.** No record changes. A session made lazily sends the same
requests.

**Decision.** The paragraph: recommended yes. The lazy session: DUP-3.2
(`HttpClient`, open) replaces the fetchers' sessions altogether;
recommended: **do it there**, not as a separate change, and only the
paragraph now.

---

## M. The source mappers

### M1. `Cleaner` opens its files on first use (priority 1)

**Now.** `sources/lux/final/mapper.py:18-48`: `Cleaner.__init__` reads
`<data_dir>/metatypes.json` (`:33-38`) and opens
`<indexes_dir>/yuid_personname.lmdb` (`:42-48`). The Cleaner is the
`merged` record's `mapperClass`, so `Config.instantiate_all`
(`config.py:777-783`) builds it, and opens both, in every process that
instantiates the configuration. CLAUDE.md: "A component's `__init__` opens
no files: `instantiate_all` runs them all." `metatypes` is read in
`check_for_metatypes` (`:683, 688`), `llm_person_names` in `process_names`
(`:258`). `self.llm_label_person_names` (`:270`) is never set
(CP-1 in `docs/reviews/outstanding.md`, still open; BUG37): a bare `except` hides the
`AttributeError`.

**Problem.** A rule broken in the build path: `lux counts`, a reconcile
worker and a web request each open an LMDB they never read.

**Proposed.** Two lazy attributes on `Cleaner`, in the pattern `apply_rules`
uses for `_rule_set`: `metatypes` (the JSON, `{}` when the file is missing)
and `llm_person_names` (the LMDB, or None). `__init__` keeps the idmap and
the `Reidentifier` (they are what `use_idmap` swaps; the connection is the
store's). The file is read when the first record that needs it is cleaned.

**Benefit.** The rule holds; processes that never clean a record open
nothing.

**Risk: L.** Merge. Identical: the same data, read later. A worker forked
after the first use would share the LMDB handle; today each process opens
its own in `__init__`. The merge workers are spawned and instantiate their
own configuration, so first use is in the worker; the task confirms this.

**Decision.** None for the move. `llm_label_person_names` is BUG37 in the
bugs section, which recommends leaving it (Rob said on 2026-12-22 to leave
`yuid_personname` and its loader alone). M1 follows that: the branch is not
touched, and the lazy attribute changes when the LMDB is opened, not what
is read from it. If Rob does not want even that near `yuid_personname`,
M1 moves only `metatypes.json`.

### M2. `QleverMapper` reads its idmap terms on first use (priority 2)

**Now.** `sources/lux/qlever/mapper.py:143, 156-160, 182`: `__init__` takes
`configs.get_idmap()` and reads six `##quaType` keys from it
(`sortIdentifier`, `height`, `width`, `depth`, `weight`,
`temp_collection_uri`). The class is built by hand from the `marklogic`
record in `process/phases/export.py:298` and `process/update/export.py:260`
(no record names it, so `instantiate_all` does not build it).

**Problem.** Six Postgres reads in a constructor. Not a broken rule today
(no file, not built by `instantiate_all`), but it becomes one the day a
`qlever` record names the class.

**Proposed.** `_load_terms(self)` doing the six reads, called at the top of
`transform` when a `_terms_loaded` flag is unset (one attribute test per
record; `transform` binds its namespaces to locals for speed, `:268-271`,
and this stays out of its inner loops). A missing term stays None, as now.

**Benefit.** The constructor is safe to run anywhere.

**Risk: L.** Export. Identical N-Triples (`tests/test_qlever_mapper.py`,
`test_qlever_mapper_ntriples.py`; P0b's N-Triples output when it exists).

**Decision.** None for the move. Two things the reviewer raised are not in
it: raising when a term is missing (a behaviour change), and a `qlever`
results record (a config change that belongs with the MarkLogic removal).

### M3. The unit mappers: one walk, one skeleton (priority 2)

**Now.** `sources/yale/`. Each of `yuag`, `ypm`, `ycba` and `library` has a
`transform` that unwraps `rec["data"]`, makes the unit's edits, calls
`validate_timespans(data)` and `self.mark_collection_item(data)`, and
returns `rec`, in four different orders:

| Step | yuag | ypm | ycba | library |
|---|---|---|---|---|
| call of the base no-op `transform` | `:8` | `:16` | - | - |
| `validate_timespans(data)` | `:121`, after the edits | `:95`, after | `:80`, mid | `:84`, **before** the edits |
| `mark_collection_item(data)` | `:125`, last | `:100`, last (HMO only) | `:83`, mid | `:165`, mid |
| edits after the mark | - | - | `:86-99` | `:167-187` |
| `self.fix_links(rec)` | - | - | `:101` | - |

`ycba:101` and `pmc:42` call `self.fix_links(rec)` inside `transform`;
`Mapper.post_mapping`'s first line (`process/base/mapper.py:385`) runs it
again, so every YCBA and PMC record is walked and canonicalised twice.

**Problem.** Four copies of one skeleton that have drifted in order; a
whole-record walk done twice for two sources.

**Proposed.** Three PRs.

- **M3a.** Delete `ycba:101`, `pmc:42`, and the no-op base calls at
  `yuag:8`, `ypm:16`. Identical if `Config.canonicalize` gives the same
  answer for a URI it has already canonicalised; it returns `namespace +
  identifier`, which the config check of #398 requires to match its own
  source first.
- **M3b. BASE CLASS** (`UnitMapper`, the base of four mappers).
  `UnitMapper.transform`: `data = rec["data"]`; `self.fix_record(data, rec)`
  (None ends it); `validate_timespans(data)`; `self.mark_collection_item
  (data)`; `self.finish_record(data)`; `return rec`. Each unit's body moves
  into `fix_record` and, for ycba and the library, `finish_record`. ypm's
  "HMO only" becomes its `is_collection_item`. The one real move is the
  library's `validate_timespans`, from before its edits to after them: by
  reading, no edit in between touches a timespan or `data["type"]`; the
  comparison proves it. `process_period_record` stays in `finish_record`
  (it writes `""` for an open end, which the validation would delete). pmc
  is not a `UnitMapper` and stays as it is (making it one would start
  validating its timespans).
- **M3c.** The long `fix_record` bodies cut into named methods on each unit
  (`move_representations`, `swap_marcgt`, `fix_name_classifications`,
  `fix_set_class` for the library; `fix_agents`, `fix_identifiers`,
  `fix_activity` for yuag; `fix_place_names`, `fix_image_classification`,
  `drop_unidentified` for ypm); yuag's `if False:` block (`:93-118`)
  deleted; the library's `multi_props` / `single_props` as class constants
  and its comments-only `__init__` gone.

**Benefit.** Four mappers with one shape; one walk fewer per YCBA and PMC
record.

**Risk: M.** Reconcile (mapping of the units). Identical, by `mapcmp2.py`
for ils, yuag, ypm, ycba, pmc after each of the three.

**Decision.** M3b's template on `UnitMapper`, and the library's validation
moving after its edits. Recommended yes to both. (The ypm name-drop order,
C8, is an output change: BUG33 in the bugs section.)

### M4. `Mapper.wrap`, and one `guess_type` contract (priority 2)

**Now.** Sixteen external mappers end by returning
`{"identifier": ..., "data": ..., "source": ...}`. `source` is a literal in
eleven places (`getty/mapper.py:346, 480, 563`; `dnb:330, 443`; `oclc:266`;
`wikidata:1061`; `wof:261`; `orcid:302`; `ror:105`; `pleiades:105, 202`)
and `self.name` in the rest (`lc:470, 573`; `japan:179, 233`). Every
literal equals the configured `name` of the one record that names the class
(checked against pipeline-configs `subs/sources_cache/`). ROR and Pleiades
take the identifier from a local, not `record["identifier"]`; Wikidata
writes the keys in another order.

`guess_type` is defined in fourteen configured mappers and not on `Mapper`.
Its signatures: `(data)`; `(rec, ident)` in `BnfXmlMapper`
(`bnf/mapper.py:36`), returning a pair; `(rec, nameType=None)` in
`ViafMapper` (`oclc/mapper.py:86`). It returns a class name in LC and a
`model` class elsewhere. `IndexLoader.rows`
(`process/base/index_loader.py:108`) calls `self.mapper.guess_type
(res["data"])` on whatever mapper the source has, and
`IndexRunWriter.add` then does `typ.encode("utf-8")`
(`storage/lmdb/index.py:98`): a class object would raise. That path is reached only when a
mapped record has no `type`, which `toJSON` always writes.

**Problem.** The one method every mapper shares in name has no declared
shape, and a base-class caller assumes one that most overrides do not have.

**Proposed. BASE CLASS**, two PRs.

- **M4a.** `Mapper.wrap(self, identifier, data)` returning
  `{"identifier": identifier, "data": data, "source": self.name}`; the
  sixteen returns call it. Key order becomes the same everywhere.
- **M4b.** `Mapper.guess_type(self, data)` declared: returns the class name
  (a string) or None; default None. Each override keeps its body and
  returns the name; the callers that want the class take `getattr(model,
  name)`. `BnfXmlMapper.guess_type(rec, ident)` is renamed
  `class_and_name`; `ViafMapper`'s `nameType` form becomes a private
  `_class_for`. `WdMapper`'s "Disambiguation page" entry maps to None
  already.

**Benefit.** `IndexLoader.rows` has the contract it assumes; a new mapper
has one line to end with and one signature to follow.

**Risk: M.** Mapping of every external source, and index building.
Identical by `mapcmp2.py` for every external source. Not verified: whether
`mapcmp2.py` compares the wrapper's key order (Wikidata's changes in M4a);
the stored record does not keep it (the wrapper's keys are columns).

**Decision.** Both are base-class changes. Recommended: M4b yes; M4a yes,
though its gain is small (one line for one line) and it can be dropped
without loss to M4b. A template `Mapper.transform` is not proposed: the
unwrap and the `rectype` conventions differ for good reasons.

### M5. `Mapper.drop_impossible_lifespan` (priority 2)

**Now.** Five copies of

```python
okay = test_birth_death(top)
if not okay:
    try:
        top.born = None
        top.died = None
    except:
        pass
```

at `lc/mapper.py:563-570`, `getty:453-460`, `dnb:140-147`, `bne:246-253`,
`oclc:256-263`, and the dict form in `lux/final/mapper.py:843-850`
(`del data["born"]`).

**Problem.** Six copies; a change to the rule (the 122-year limit, say) has
to be made in each mapper's wrapper as well as in `test_birth_death`.

**Proposed. BASE CLASS.** `Mapper.drop_impossible_lifespan(self, top)`: the
crom form verbatim (`except Exception: pass`), called at the five sites
under the conditions each has now. The Cleaner keeps its dict form.

**Benefit.** One place for "born after dying".

**Risk: M.** Mapping of lcnaf, lcdgt, ulan, dnb, bne, viaf. Identical by
`mapcmp2.py`.

**Decision.** A method on `Mapper`. Recommended yes.

### M6. `LcnafMapper.process_rwo` as methods (priority 1)

**Now.** `sources/lc/mapper.py:575-936`, 362 lines, eleven sections that
write to `top` and share locals. Read at `:614-746`:

- the date-literal unwrap (list -> first; dict -> `rdfs:label` (list ->
  first, dict -> `@value`) or `@value`; then strip `"(edtf) "`) is written
  for the birth date (`:614-630`), the death date (`:681-697`), the
  establish date (`:897-913`) and the terminate date (`:915-931`);
- the place block is written twice (`:635-679`, `:703-746`). The death copy
  has no `else: lbl = ""` (the birth copy has it at `:647-648`). So with no
  label on the death place, `lbl` is **whatever the birth place block left
  in it** (the birth place's label is then reconciled as the death place),
  or a `NameError` when there was no birth place. This is BUG9
  in the bugs section, which has both effects;
- in both copies `bpid` / `dpid` is bound only when the value is a dict
  (`:638-639`, `:706-707`), so a string place raises `UnboundLocalError` at
  `:658` / `:724` and the acquirer drops the record;
- `birth` / `death` are bound only when the date parsed, and used when
  `top` already has the event (`:676-679`).

`LcMapper.transform` (`:165-177`) returns the raw root node, not a record:
both subclasses call it for that. It also sets `self.acquirer` lazily
(`:166-167`), which the base's `get_reference` already does.

**Problem.** The largest build-path mapper method. Locals leak between its
sections and change records. Four copies of one unwrap and two of a 44-line
block have already drifted.

**Proposed.** On `LcnafMapper`, two PRs, **after BUG9 (the bugs section's fix of A7) has
merged** (so the two place blocks are the same code when they are joined;
joining them first would either fix BUG9 silently or need a parameter that
reproduces a leak).

- **M6a.** `_date_text(self, rwo, prop)` for the four date unwraps;
  `_place_of(self, rwo, prop, top, event_prop, event_cls, failure_text)`
  for the two place blocks (the two events differ in wording and in a
  `text=` field, `:668-670` against `:737-740`: both kept through the
  argument); `LcMapper.transform` renamed `_root(self, record, rectype)`
  and its lazy acquirer deleted.
- **M6b.** `process_rwo`'s remaining sections as `_gender`, `_activities`
  (which owns `act`), `_occupations`, `_affiliations`, `_corporate_dates`;
  `process_rwo` becomes the list of calls. `LcshMapper.transform`
  (`:367-470`): `_broader` and `_components`. The label unwrap with the
  qualifier strip, at `:643-656`, `:711-721`, `:759-770`, `:806-817` and
  `:869-879` (the last with `lbl["@value"]` where the others use `.get`),
  gets `_label_text(node)` only
  where the guards are the same; a site with a different guard keeps its
  own lines.

**Benefit.** No local survives from one section to the next, so the class
of bug BUG9 belongs to cannot recur.

**Risk: M.** Mapping of lcnaf, lcsh, lcdgt. Identical by `mapcmp2.py`
**after BUG9**, except: a string-valued place, which today raises, would map
if `_place_of` binds the id first. The task keeps the raise (binds nothing
for a string) and reports the count for the bugs section. The comparison
must run with the same lcnaf and lcsh reconcile indexes and the same network
setting both times (`:64-65, 100`; `:668-669, 735-736` reach other
sources).

**Decision.** (1) That M6 waits on BUG9 (recommended), or goes first with the
leak reproduced by a parameter. (2) Rob dropped a cross-source SKOS label
helper on 2026-12-23 (DUP-4.3, "not the same code"); `_label_text` here is
inside one method of one mapper, only where the code is the same. Approve or
leave the labels alone.

### M7. `WdMapper`: tables as class constants, then sections (priority 2)

**Now.** `sources/wikidata/mapper.py:121-295`: `guess_type` builds three
dict literals on every call (`useful_instance_of` from `:144`, `prop_dist`
from `:210`, `class_dist` `:266-279`) and votes: each property of
`prop_dist` present in the record adds one to its class, and the class with
most wins; a tie goes to the class listed first, because the sort is stable
and `hits` fills in `prop_dist`'s order (`:281-293`). `P2046` and `P1566`
are each listed twice (`:239-248`), so they count twice.
`process_humanmadeobject` (`:756-884`) is: the class from `P31`
(`:760-771`); production from date, creator and place (`:773-815`);
catalogue code and inventory number (`:817-827`); materials (`:829-833`);
dimensions (`:835-857`); the encounter (`:859-871`); an `if 0:` block
(`:873-882`); the image. `process_place` (`:610-693`) is: the type
(`:612-629`); the broader places (`:631-641`; `broader.extend(...)` at
`:632` grows the datacache row's `P361` list in place, kept); the bounds
(`:643-673`); the point (`:675-693`).

**Problem.** About 160 lines of constants rebuilt for every record whose
class is guessed, in the mapper of the largest external source; a vote whose
inputs can only be read by reading a method.

**Proposed.**

- **M7a.** `INSTANCE_OF_CLASSES`, `PROPERTY_SIGNALS`, `SIGNAL_CLASSES` as
  class constants of `WdMapper`, **in today's key order and with the
  doubled entries kept**; `guess_type` as `_class_from_instance_of(data)`
  then `_class_from_properties(data)`.
- **M7b.** `process_humanmadeobject` as `hmo_production`,
  `hmo_identifiers`, `hmo_dimensions`, `hmo_encounter`; `process_place` as
  `place_bounds`, `place_point`; the `if 0:` block (`:873-882`) deleted.
  Both type maps (`:612-618`, `:760-765`) become class constants.

**Benefit.** Three large tables stop being rebuilt for every record typed
by guess; the vote's inputs are visible as data.

**Risk: M.** Mapping and the Wikidata index. Identical by `mapcmp2.py` for
wikidata. No test maps a Wikidata record through `transform` today; M7a
adds one per class.

**Decision.** None for the move. The doubled `P2046` / `P1566`: see the
bugs section (removing them changes the vote).

### M8. `Cleaner.process_names` and `transform` as methods (priority 2)

**Now.** `sources/lux/final/mapper.py:161-646` (`process_names`, 486
lines) and `:793-903` (`transform`, 111). `process_names` is the type and
language dicts (`:162-226`); the LLM-parsed name (`:252-363`); names by
language (`:365-387`); the primary name per language (`:397-540`); one sort
name (`:542-574`); "ensure a name exists" (`:576-612`); `score_name`, a
nested function (`:616`), and the sort (`:616-645`). `transform` is: five
properties deduplicated (`:797-802`); web pages (`:804-808`); timespan
defaults on eight event properties (`:810-831`); names; images; metatypes;
the lifespan (`:842-850`); self-references dropped from `broader`,
`part_of`, `member_of` (`:853-862`); a Place's only parent dropped unless
it has an authority equivalent (`:864-893`); record fixes; `@context`. `set_timespan_defaults
(self, timespan, event=False)` (`:667`) shadows the imported `event`.
There is no test of `process_names`.

**Problem.** The longest method in the build path after the QLever mapper,
with no test, where locals (`remove`, `target`) are reused across sections.

**Proposed.** On `Cleaner`, two PRs.

- **M8a.** `name_types()` returning the dicts the sections read, **built
  per call as now** (they are appended into records); `llm_names`,
  `names_by_language`, `settle_primary`, `settle_sort`, `ensure_a_name`,
  `name_score`. Bodies verbatim, the bare `except:`s kept as they are.
- **M8b.** `transform`: `dedupe`, `default_timespans`,
  `drop_self_references`, `prune_place_parents` (`:864-893`); with M25's
  three edits (the `event` parameter renamed, `my_equivs` and the empty
  `elif` gone).

The three hard-coded AAT ids marked "FIXME: use global" (`:171, 183, 196`)
stay literals.

**Benefit.** The code that chooses every record's primary name can be read
and tested a part at a time.

**Risk: H.** Merge output for every record. Identical by construction;
proved by P0a (name cases added by this item) and P0b. `mapcmp2.py` over
stored merged records is **not** enough: a stored record has already been
cleaned, so most branches do not run on it.

**Decision.** None beyond approval. The reviewer also proposed narrowing
the bare `except:`s; that can change which errors are swallowed and is left
out.

### M9. Reconcilers' name tables built once (priority 3)

**Now.** `process/base/reconciler.py:67-85` (`Reconciler.extract_names`)
and `sources/getty/reconciler.py:5-19` (`AatReconciler.extract_names`)
build a language-priority dict and three or four AAT ids on every call,
once per record per worker. The two tables differ (the base has `fr: 3`,
AAT `fr: 2`, and so on down): kept.

**Problem.** A dict of eight entries and several string concatenations built
once per record per worker, in reconcile and in every index build.

**Proposed. BASE CLASS** (the body of a base method). A lazily built
`self._name_tables` in each, in the `LazyIndexes` pattern; the loops below
unchanged; dict order kept (a comment at `:110` relies on it).

**Benefit.** A small, measurable saving per record; the table reads as a table.

**Risk: M.** Reconcile and index building. Identical; the reconcile
assertion comparison, and an index build compared.

**Decision.** Base class. Recommended yes; small.

### M10. `GettyMapper`: three helpers and `UlanMapper.transform` (priority 3)

**Now.** `sources/getty/mapper.py` (563 lines).

- A statement's or name's language is resolved twice:
  `process_getty_name` `:70-90` and `process_getty_statement` `:119-133`.
  Both take `js["language"][0]["_label"]`, pick a short code when the label
  is a list, cut to two letters and look it up in `process_langs`. They
  differ on purpose in the result (a name in an unmapped language is
  dropped, `:86-87`; a statement is kept without a language) and by
  accident in the pick: the name loop `break`s on the first code shorter
  than four letters (`:74-77`), the statement loop has no `break` and keeps
  the last (`:122-124`).
- The broader terms are gathered twice: `AatMapper.transform` `:330-343`
  and `TgnMapper.transform` `:530-560`: `part_of` then `broader`, each made
  a list, a string member made a dict, a dict label unwrapped. Both do
  `brdrs.extend(brdrs2)` on the list taken from the record (`:336`,
  `:538`), so the datacache row's `part_of` grows in place.
- The classification loop is written twice: `UlanMapper.transform`
  `:387-415` (accept, ignore, then nationality / gender / occupation / role
  by meta-class) and `TgnMapper.transform` `:517-526` (accept and ignore
  only).
- `UlanMapper.transform` (`:367-480`) is 114 lines.

**Problem.** Three copies that have each drifted once already, in the
mapper of three authorities.

**Proposed.** On `GettyMapper`, bodies verbatim:

- `_language_code(self, js, first=True)`: the pick and the cut; the name
  caller passes `first=True`, the statement caller `first=False`, and each
  keeps its own lookup and its own policy;
- `_broaders(self, rec)`: yields `(id, label)`, with the in-place `extend`
  **kept**;
- `_classify(self, rec, top, meta=False)`: the loop; `meta=True` is
  Ulan's `else` branch (`:399-415`);
- `UlanMapper.transform`: the block at `:417-477` (everything a Person
  or Group has beyond the common part: birth and death, then activities)
  cut into `_lifecycle(rec, top)` and `_activities(rec, top)`.

**Benefit.** About 60 lines fewer; the first-against-last difference in the
language pick is one visible argument.

**Risk: M.** Mapping of aat, ulan, tgn. Identical by `mapcmp2.py` for the
three.

**Decision.** None for the move. Three things in these lines change output
and are elsewhere: the `_label` comparison (BUG2), the unbound `lng`
(BUG11), and whether the statement pick should be the first code like the
name's (BUG49). The `brdrs.extend` that changes the row's own list is
BUG50. Where a
helper would cross one of those, that fix merges first.

### M11. `DnbMapper`: the home page block, and `handle_person` and `transform` as methods (priority 3)

**Now.** `sources/dnb/mapper.py` (443 lines). A home page is made into a
`LinguisticObject` carried by a `WebPage` twice: in `handle_lds`
(`:289-298`) and in `transform` (`:378-397`). They are not the same code:
the first builds the `DigitalObject` before it tests whether the URL is the
record's own, and has no guard; the second tests first and wraps the build
in a `try` with a `maps` event. `handle_person` (`:25-148`) is 124 lines in
nine sections (birth date and place `:28-46`; death `:48-68`; period and
place of activity `:70-108`; gender `:109-119`; occupation `:120-129`;
affiliation `:130-139`; lifespan `:140-147`). `transform` (`:339-443`) is
names (`:357-374`), biography, home page, depiction (`:399-414`), `sameAs`
(`:415-431`), the class handler, then `unknowns = []` and a loop over it
that can never run (`:436-439`).

**Problem.** Long methods; one statement built two ways.

**Proposed.** On `DnbMapper`: `_homepage(self, top, url, record_number)`
holding `transform`'s form (test, guarded build), called from `transform`
only; `handle_lds` keeps its own lines (joining them would change what an
unbuildable URL does there). `handle_person` as `_birth`, `_death`,
`_activity`, `_person_classes` (gender, occupation, affiliation), then M5's
lifespan call. `transform` as `_names`, `_depictions`, `_equivalents`. The
`unknowns` loop deleted.

**Benefit.** Each of the mapper's statements has a name; four dead lines
go.

**Risk: M.** Mapping of dnb. Identical by `mapcmp2.py` for dnb.

**Decision.** None. `pn` unbound in the depiction label and
`periodOfActivity`'s split are BUG28 and BUG29 (one old id, two items
now): both merge first, since
`_depictions` and `_activity` would hold those lines.

### M12. `BnfXmlMapper`: `_about` and `_first` (priority 3)

**Now.** `sources/bnf/mapper.py:16-254` (the live mapper; `BnfMapper`
below it is DUP-2.4). The XPath for the record's own description,
`rdf:Description[@rdf:about='https://data.bnf.fr/ark:/12148/{ident}#about']`,
is written four times: `guess_type` `:40` (with `//`), `handle_person`
`:84`, `handle_place` `:121`, `handle_group` `:141` (each with `./`).
"First text value of this XPath, as a plain string" is written at `:45`,
`:87`, `:123`, `:144`, `:178` and for the dates. `handle_person` reads the
gender with `//foaf:gender` (`:95`), from the document root, not from
`me`. `transform` wraps the parse in `except Exception: return None`
(`:224-232`): a BnF document that does not parse disappears with no event.

**Problem.** One namespace-heavy expression in four places; one of them
differs (`//`), and nobody can tell whether on purpose.

**Proposed.** `_about(self, rec, ident, anywhere=False)` returning the
element (`anywhere=True` is `guess_type`'s `//`), and `_first(self, node,
xpath)` for the first-value sites. `:95` keeps its `//`.

**Benefit.** The record's own node is found in one place.

**Risk: M.** Mapping of bnf. Identical by `mapcmp2.py` for bnf.

**Decision.** None for the move. Two neighbours are not in it: making
`:95` relative (`./`) changes the gender of a record whose document names
another person's; and the silent `return None` at `:224-232` should be a
`maps` event, which changes the log, not a record. They are BUG51 and
BUG52 in the bugs section. BUG18's contentless
`Description` (`:89-93`, `:147-153`) merges first.

### M13. `BneMapper.handle_person` as methods (priority 3)

**Now.** `sources/bne/mapper.py:136-253`, 118 lines: names (`:137-147`);
equivalents from `P5024`, `seeAlso` and `sameAs` (`:149-165`); birth
(`:167-187`); death (`:188-207`); gender (`:208-216`); depiction
(`:217-226`); biography (`:227-233`); nationality and classification
(`:234-245`); lifespan (`:246-253`).

**Problem.** One method for a person's whole record.

**Proposed.** On `BneMapper`: `_names`, `_equivalents`, `_lifecycle`
(birth and death: death reads `d` from birth, `:193`), `_person_classes`
(gender, nationality, classification), with depiction and biography left in
`handle_person`; M5's call for the lifespan.

**Benefit.** Readable; the equivalents rule is one method, which is where
BUG6 will change it.

**Risk: M.** Mapping of bne. Identical by `mapcmp2.py` for bne.

**Decision.** None. BUG6 (`closeMatch` / `seeAlso` as equivalents), BUG17
(places on the TimeSpan) and BUG16 (a Group with nothing) change these
lines' output:
they merge first, or Rob says the move goes first and they rebase.

### M14. `OrcidMapper.transform` as methods (priority 3)

**Now.** `sources/orcid/mapper.py:103-303`, 201 lines: the root and the
identifier (`:104-127`); names; biography and links; external identifiers;
distinctions; then, inside a nested `act_xpath` helper (`:230`),
employments (`:273-285`) and memberships (`:287-297`), which are the same
eleven lines but for the XPath: organisation name, organisation id, and
`top.member_of = model.Group(...)` when the id starts `http`.

**Problem.** A 200-line method; a twin.

**Proposed.** On `OrcidMapper`: `add_names`, `add_biography_and_links`,
`add_external_ids`, `add_distinctions`, and `add_affiliations(self, top,
nodes)` called twice. `transform` keeps the root handling and the wrap.

**Benefit.** Each part testable with a small XML fragment.

**Risk: M.** Mapping of orcid. Identical by `mapcmp2.py` for orcid.

**Decision.** None. The `"None Smith"` label is BUG15 and merges first.

### M15. `GnMapper.transform` as methods (priority 3)

**Now.** `sources/geonames/mapper.py:52-163`, 112 lines: the pass-through
for a Place the loader already built (`:55-64`); the parse (`:66-72`);
twelve XPath reads (`:76-89`); names gathered into `pnames` and `anames`
by language (`:92-126`); the Place and its names (`:128-141`); the point
(`:143-146`); the parent (`:148-153`); `seeAlso` (`:155-157`); the wrap.

**Problem.** The name gathering (35 lines of fallbacks) sits in the middle
of the method and cannot be tested without a whole document.

**Proposed.** On `GnMapper`: `names(self, feature)` returning `(name,
pnames, anames)` (`:76-79`, `:92-126`) and `add_names(self, top, pnames,
anames)` (`:130-141`).

**Benefit.** The fallback order has a test.

**Risk: M.** Mapping of geonames. Identical by `mapcmp2.py` for geonames
(RDF records; the dump-loaded Places take the pass-through).

**Decision.** None. `pnames.values()[0]` (`:121, 124`) is BUG14 and merges
first.

### M16. `PleiadesMapper.parse_place` as methods (priority 3)

**Now.** `sources/pleiades/mapper.py:107-202`, 96 lines: names gathered
and the first made primary (`:114-147`); description (`:150-156`); place
types (`:158-161`); geometry from one of four fields (`:163-176`);
connections (`:178-195`); references (`:197-199`); the wrap.

**Problem.** A method with five jobs.

**Proposed.** On `PleiadesMapper`: `add_names(self, top, rec)` (returning
False for a record with no name, `:126-128`), `add_geometry`,
`add_connections`. Description, types and references stay in
`parse_place`.

**Benefit.** Readable.

**Risk: M.** Mapping of pleiades. Identical by `mapcmp2.py` for pleiades.

**Decision.** None. `guess_type` against the string comparison in
`transform` is BUG36; it touches other lines.

### M17. `WofMapper.transform` as methods (priority 3)

**Now.** `sources/wof/mapper.py:69-261`, 193 lines: names from the
properties (`:85-105`); concordances (`:107-121`); the parent
(`:123-138`); the bounding box (`:140-151`); a representative point from
one of three property pairs (`:153-159`); the geometry by type
(`:161-180`); a 50-line block that rounds and reduces a polygon
(`:182-231`); the box as a polygon when there is no other (`:233-252`);
`defined_by` (`:254-258`); the wrap.

**Problem.** The longest of the small mappers, and the part with the most
arithmetic is in the middle of it.

**Proposed.** On `WofMapper`: `add_names`, `add_concordances`,
`add_parent`, `bounding_box(rec, props)`, `representative_point(props)`,
`polygon(coords)` (`:182-231`), `box_polygon(bbox)` (`:233-252`).

**Benefit.** The geometry code can be tested without a record.

**Risk: M.** Mapping of wof. Identical by `mapcmp2.py` for wof.

**Decision.** None for the move, but **order matters**: BUG12 (the
`mps:` typo, `:158-159`), BUG13 (`point[0]` at `:258`) and BUG21
(multipolygon; it rewrites `:164-171`) change these lines, as do BUG43 (the
dead duplicate-point removal at `:216-224`) and BUG44 (the `float` test at
`:169, 177`, closed by BUG21 if that is approved). This item goes **after**
those that are approved, on what they leave.

### M18. `RorMapper.transform`: the hand-built TimeSpan, and methods (priority 3)

**Now.** `sources/ror/mapper.py:13-105`, 93 lines: the v1/v2 shapes
(`:19-30`); names (`:38-50`); the Formation, with a TimeSpan built by hand
from the year (`:52-60`: `begin_of_the_begin = f"{b}-01-01T00:00:00"`,
`end_of_the_end = f"{b}-12-31T23:59:59"`, a `DisplayName` of the year);
places (`:66-74`); links (`:76-87`); external ids (`:89-96`);
relationships (`:98-101`).

**Problem.** `Mapper.dated_event(top, prop, cls, text)` exists for exactly
`:52-60` (DUP-4.3 moved five other sources to it and did not reach ROR).

**Proposed.** `:52-60` becomes `self.dated_event(top, "formed_by",
model.Formation, str(b))`; `add_names`, `add_places`, `add_links` on
`RorMapper`.

**Benefit.** One fewer hand-built TimeSpan.

**Risk: M.** Mapping of ror. The reviewer checked `make_datetime("1701")`
gives the same two strings; the display name and the property order inside
the TimeSpan must also be the same. Proved by `mapcmp2.py` for ror; if
there is any difference, `:52-60` stays as it is and only the methods move.

**Decision.** None. The equivalents built as `isni<n>` / `wdQ<n>`
(`:89-96`) are BUG3 and merge first.

### M19. `Mapper.language(code)` for three-letter codes (priority 3)

**Now.** "A three-letter code becomes its two-letter form, then the
`Language`" is written three times: `sources/pleiades/mapper.py:132-136`
and `:142-146` (`lang_three_to_two.get(code, code)`, then `if code in
self.process_langs`), and `sources/gbif/mapper.py:71-76`
(`lang_three_to_two.get(code, None)`, then `process_langs.get(...)`). The
two forms differ for a three-letter code that is not in the table: Pleiades
looks the three-letter code itself up; GBIF looks up None.

**Problem.** Three copies of a lookup whose tables are the base's.

**Proposed. BASE CLASS.** `Mapper.language(self, code)` returning the
`model.Language` or None: Pleiades's form (fall back to the code as given).
The three sites call it.

**Benefit.** The base class owns both tables and the lookup over them.

**Risk: M.** Mapping of pleiades and gbif. Identical unless
`process_langs` has a three-letter key that `lang_three_to_two` lacks,
which would give GBIF a language it does not get today; the task lists
`process_langs`'s keys first and stops if there is one.

**Decision.** A method on `Mapper`. Recommended yes.

### M20. ORCID's and GeoNames's own XML parsing beside `Mapper.parse_xml` (priority 3)

**Now.** `Mapper.parse_xml` (`process/base/mapper.py:237-249`) parses with
`safe_xml`, returns the first match of the mapper's `XML_ROOT`, None when
there is no such element, and **raises** when the XML does not parse. Two
mappers do the same by hand with other policies:
`OrcidMapper.get_dom` (`orcid/mapper.py:48-63`) returns None for no XML and
for unparseable XML, the second with a `maps` event, and `transform` then
finds the root itself (`:121-126`) and returns None without one;
`GnMapper.transform` (`geonames/mapper.py:66-72`) returns None on a parse
failure and **raises** `IndexError` on a missing root (`[0]`, "if doesn't
exist, v broken"), and calls its namespaces `self.namespaces`, not
`self.nss`.

**Problem.** Three failure policies for one job; the base's helper is
there and two XML mappers cannot use it.

**Proposed. BASE CLASS.** `Mapper.parse_xml(self, xml, on_error="raise")`
with `on_error` one of `"raise"` (today's), `"none"` (GeoNames's) and
`"event"` (ORCID's: a `maps` event with `failure="unparseable"`, then
None). ORCID sets `XML_ROOT = "/record:record"` and calls it with
`"event"`; GeoNames sets `XML_ROOT = "/rdf:RDF/gn:Feature"`, renames
`self.namespaces` to `self.nss`, calls it with `"none"`, and keeps a raise
for a missing root.

**Benefit.** One parser for the XML mappers.

**Risk: M.** Mapping of orcid and geonames. Identical records; identical
events for ORCID if the message text is kept.

**Decision.** A parameter on a base-class method for two callers with two
policies. Recommended: **no**. The gain is about fifteen lines and the base
method gets a mode switch. Written out because Rob asked; the task is
ready if the answer is yes.

### M21. `JapanMapper`: `time_span` narrows the base, and the twin preambles (priority 3)

**Now.** `sources/japan/mapper.py:74`: `def time_span(self, text)`
overrides `Mapper.time_span(self, text, display=True, require_end=False)`
(`process/base/mapper.py:463`) with fewer parameters. `Mapper.dated_event`
calls `self.time_span(text, display=..., require_end=...)`, so calling the
base's `dated_event` on a `JapanMapper` is a `TypeError`; the mapper uses
its own `add_event` (`:89`) instead. `JapanMapper.transform` (`:140-156`)
and `JapanShMapper.transform` (`:199-211`) open with the same lines: guess
the class, read the label from `prefLabel.literalForm` or `label`, return
None without one, build `top`. They differ in how `rectype` overrides the
guess (`:146-149`, with a debug line, against `:204`).

**Problem.** An override that breaks the base's own caller; a preamble
written twice.

**Proposed.** Rename the override `year_span(self, text)` (its docstring
says "a year as NDL writes it"), and its one caller in `add_event`. A
shared `_begin(self, record, rectype)` on `NdlMapper`, the base of both
(`:15`), returning `(top, rec)` or None, with the `rectype` rule passed in by each.

**Benefit.** `dated_event` works on every mapper; one preamble.

**Risk: M.** Mapping of japan and japansh. Identical by `mapcmp2.py`.

**Decision.** None. (`docs/modules.md` "`sources/japan/`, `artifacts/
ndl.py`" names the method if it names any: the task checks.)

### M22. `ViafMapper.transform` as methods, and one `source_links` (priority 3)

**Now.** `sources/oclc/mapper.py:120-266`, 147 lines: the class from
`nameType` (`:129-134`; the caller's `rectype` is not used); names and the
primary (`:138-163`); equivalents (`:165-188`); dates for a person or
corporate body (`:190-253`); lifespan (`:255-263`); the wrap. `xml =
rec["xml"]` (`:123`) is unused.

The loop over a cluster's `viaf:source` entries (split `which|val`; an LC
id starting `s` is LCSH; skip DNB and BNF; strip FAST's `fst`; strip
spaces; take a WKP link only when the Wikidata reference has the cluster's
class) is written in the mapper (`:168-188`) and again in
`sources/oclc/loader.py:75-96`, and `loader.py:19-28` (`index_key`) does
the LC and space parts a third time. `ViafLoader.index_entries`
(`loader.py:48-57`) reads the mapper's `nss`, `nameTypeMap`,
`viaf_prefixes` and `wikidata_config`.

**Problem.** One normalisation in three places; the load depends on four
of the mapper's attributes.

**Proposed.** `ViafMapper.source_links(self, top, class_name)` yielding
`(which, val, wd_reference)` with the whole loop, the Wikidata check
included and unchanged; `transform` turns each into an equivalent, the
loader into an index key. `transform` as `process_names`,
`process_equivalents`, `process_dates`; the unused `xml` gone.

**Benefit.** The mapping and the index cannot disagree about a link.

**Risk: M.** The VIAF load's `reconcile_id` rows and the VIAF mapping.
Identical (`tests/test_viaf_loader.py`; `loadcmp2.py` and `mapcmp2.py` for
viaf).

**Decision.** Waits on Rob's decision about VIAF's future. The unbound
`what` (`:243`) is BUG23, which waits on the same decision.

### M23. The VIAF dump load calls the Wikidata acquirer (priority 3)

**Duplicate of BUG24 (bugs fragment); not implemented separately.** BUG24
holds the decision between (a) and (b) and has the task; option (b) below
is the same change as BUG24's (b). One PR, from BUG24's task.

**Now.** `sources/oclc/loader.py:55, 89`: for every cluster with a WKP
link, `ViafLoader.index_entries` calls `wdm.get_reference(val)`, which is
`Acquirer.acquire(reference=True)` on the Wikidata source: a datacache
read, and a fetch when the network is allowed. The loader's own default
total is 14,000,000 lines (`:41-42`). `ViafMapper.__init__`
(`oclc/mapper.py:84`) reads `config["all_configs"].external["wikidata"]`,
so a configuration without a `wikidata` source cannot instantiate the VIAF
mapper. Nothing says the Wikidata datacache must be loaded before VIAF's.

**Problem.** A load whose result depends on another source's cache at the
time it runs, undocumented; and network access from inside a dump load.

**Proposed.** Two options.

- **(a)** Index the WKP link unconditionally and let
  `LmdbReconciler.reconcile`'s type comparison filter at reconcile time.
  The load no longer touches Wikidata. **Not a move**: the index gains rows
  and the mapping gains equivalents; it would need a reconcile comparison.
- **(b), the move.** Keep the check. `ViafMapper` looks the Wikidata
  mapper up on first use (a property), not in `__init__`. `ViafLoader`
  refuses to start (`check`) when the Wikidata datacache is empty, saying
  why, and turns the Wikidata fetcher's `enabled` off for the load, so a
  miss is a miss and never a request. `docs/rebuild.md` says "wikidata
  before viaf".

**Benefit.** (b): the dependency is stated and enforced; no network in a
load.

**Risk: M.** (b): identical rows given the same Wikidata datacache **and**
no cluster that today is resolved by a live fetch during the load; with the
network off those become misses. The task counts them first (the load's
log; expected none on the build server, where loads run with the network
off).

**Decision.** Waits on the VIAF decision. Then (a) or (b); recommended
**(b)**, and (a) considered separately with a reconcile comparison.

### M24. The Cleaner's Commons licences through the wikimedia acquirer (priority 3; a fix, not a move)

**Now.** `sources/lux/final/mapper.py:60-86`, `get_commons_license`: for
an image file name it looks in the wikimedia recordcache; else the
datacache; else calls the wikimedia fetcher (disabled in the live
configuration) and writes the datacache; then calls the wikimedia mapper's
`transform` and writes the recordcache (a `{"data": {}}` row for a record
that does not map); then reidentifies the result, every time. This is
`Acquirer.acquire(identifier, store=True)` (`process/base/acquirer.py:130`)
written by hand, inside merge, without `post_mapping`, with every merge
worker writing another source's two caches.

**Problem.** The merge phase writes caches that belong to reconcile; the
wikimedia records it writes skip `fix_links`, judgments, rules and record
fixes; the logic exists twice.

**Proposed.** `self.wikimedia["acquirer"].acquire(fn)` and then the
reidentify. The tombstone row goes (an image that does not map is tried
again, which with the fetcher off is one datacache miss).

**Benefit.** One way to get a record; wikimedia records treated like every
other source's.

**Risk: M. Output changes.** `post_mapping` would now apply to wikimedia
records, so a `representation`'s licence statement can differ where a
judgment, rule or fix matches one. Measured with P0b, restricted to
`representation`. Merge still writes the wikimedia caches (through the
acquirer); stopping that is a larger change (map Commons images in
reconcile) and is not proposed.

**Decision.** Whether wikimedia records should go through `post_mapping`
like every other source's. Recommended yes. This item is a **fix** and is
listed here only because the finding was in the structure review; if the
bugs section takes it, it is dropped here.

### M25. Small things in the Cleaner (priority 3)

**Now.** `sources/lux/final/mapper.py`:

- `:171`, `:183`, `:196`: the three name-type dicts carry an AAT id as a
  literal, each marked "FIXME: use global", beside `self.globals[...]`
  lookups for the same concepts at `:162-164`;
- `:667`: `set_timespan_defaults(self, timespan, event=False)`: the
  parameter shadows the `event` function the module imports;
- `:868`: `my_equivs` is assigned and never read;
- `:894-895`: an `elif` whose body is `pass`;
- bare `except:` at `:107`, `:132`, `:259`, `:271`, `:287`, `:292`, `:383`,
  `:427`, `:773`, `:848`.

**Problem.** Tidiness in the code every merged record passes through; the
shadowed name is a trap for the next person to add an `event(...)` call
there.

**Proposed.** Rename the parameter `is_event` (one caller, `:820-831`);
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

### M26. `Mapper.extract_index_data`'s docstring (priority 3)

**Duplicate of IN1 (architecture fragment); not implemented separately.**
IN1 (priority 1) deletes `Mapper.extract_index_data` and the dead TSV files
its docstring talks about. This item is done only if IN1 is refused.

**Now.** `process/base/mapper.py:251-260`: the docstring says "No mapper
implements it and nothing reads these files yet; the wikidata and viaf
loaders still write their own equivs CSVs." `Loader` does call it
(`process/base/loader.py:999`, and `:1041` tests for it), and the wikidata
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

### M27. `mapper_utils.get_wikidata_qid` (priority 3)

> **Approved** (Rob, 2027-01-01, at BUG45): move now. State: PR #748 open.

**Now.** `process/utils/mapper_utils.py:82-108`: a function that calls the
Wikipedia API with a bare `requests.get` and no timeout. Its only caller is
`sources/fast/mapper.py:126`; `fast` has no record in pipeline-configs.

**Problem.** Network access with no timeout in the module every mapper
imports, for a source that is not configured. (The security section lists
the missing timeout.)

**Proposed.** Move the function to `sources/fast/mapper.py` as a method of
that mapper, unchanged. It then goes when the unconfigured sources go (dup
DUP-2.2).

**Benefit.** `mapper_utils` has no network code.

**Risk: L.** No configured source changes.

**Decision.** Move it, or delete it with `fast` under DUP-2.2.
Recommended: move now; it is five minutes and does not wait on DUP-2.2. BUG45
in the bugs section is this same function and recommends "leave until fast
is decided"; BUG45 is marked the duplicate, and Rob's one answer here
settles both. SEC19 (security) leaves the function for the same decision.

### M28. `validate_timespans` warns once per record (priority 3)

> **Approved** (Rob, 2027-01-01, at BUG48). State: PR #751 open.

**Now.** `process/utils/mapper_utils.py:147-149`: for a record whose class
is not in `time_rectype`, `logger.warning(f"Couldn't find timespan paths
for {rec['type']} in mapper_utils")`. The four unit mappers call
`validate_timespans` for every record (M3), so every Set, every
VisualItem of a class not listed, logs a warning.

**Problem.** CLAUDE.md: "A frequent problem with one record is an `event`".
A WARNING per record floods the driver log and is not counted anywhere.

**Proposed.** `event("dates", ..., failure="no_timespan_paths",
type=rec["type"])` in place of the warning, at debug level, so the run
directory counts them by class and the log stays quiet.

**Benefit.** A count per class instead of a flood.

**Risk: L.** No record changes. **The log changes**: fewer WARNING lines,
new event rows.

**Decision.** An event (recommended), or add the missing classes to
`time_rectype` so the branch is not reached (that would start validating
their timespans: an output change, for the bugs section). BUG48 in the bugs
section is this same finding, written out there at Rob's request; it is
marked the duplicate and this item is the one implemented.

### M29. `test_birth_death` has two bodies (priority 3)

**Now.** `process/utils/mapper_utils.py:173-224`: `if type(person) ==
dict:` reads `person["born"]["timespan"]["begin_of_the_begin"]` and the
death the same way; `else:` reads the same from a crom object with
`hasattr`; then one comparison (`:212-224`). The dict form has one caller,
the Cleaner (`final/mapper.py:843`); the crom form has five (M5) and the
unconfigured `fast`.

**Problem.** One function, two inputs, told apart by a type test.

**Proposed.** After M5: `lifespan_possible(begin, end)` holding the
comparison (`:212-224`); `Mapper.drop_impossible_lifespan` reads the two
values from the crom object (the `else` branch) and calls it; the Cleaner
reads them from the dict and calls it. `test_birth_death` stays as a
two-line function for `fast` until DUP-2.2 removes that source, or goes at
once if `fast` is changed in the same PR.

**Benefit.** Each caller reads its own shape; the rule is one small
function with a test.

**Risk: M.** Mapping of the five sources and merge (the Cleaner).
Identical: `mapcmp2.py` for lcnaf, ulan, dnb, bne, viaf; P0 for the
Cleaner.

**Decision.** None. After M5; small enough to be part of M5's PR if Rob
prefers one base-class change to two.

### M30. Dead code in `sources/wikidata/` (priority 3)

**Now.**

- `wikidata/base.py:161-174`: `WdConfigManager.__init__` builds
  `self.property_to_source` from every source's `wikidata_property`. Grep:
  nothing reads it.
- `wikidata/base.py:202-227`: the second half of `process_equivs` builds
  `diffs` from `P1889`. Its only caller, `wikidata/loader.py:46`, is
  `sames, _ = self.process_equivs(...)`. (Different-from pairs come from
  the `wikidata_differents` artifact now.)
- `wikidata/mapper.py:20`: `self.process_all_langs = False`, never set
  elsewhere, so the first half of the test at `:336` is always False and
  the block at `:362-368` never runs; `descs` (`:353, 357, 365`) is filled
  and never read.
- `wikidata/mapper.py:18` `self.acquirer = None` and `:1034-1035` (`if not
  self.acquirer: self.acquirer = self.config["acquirer"]`): `Mapper.
  __init__` sets the first and `Mapper.get_reference` does the second.

**Problem.** Dead state in the largest external mapper.

**Proposed.** Delete all four. `process_equivs` returns `sames` only; its
caller changes with it. `different_prop`, `instance_of_prop` and
`disambiguations` (`:178-180`) go if nothing else reads them (the task
greps).

**Benefit.** About fifty lines.

**Risk: L.** Mapping and load of wikidata. Identical (`mapcmp2.py`;
`tests/test_wikidata_loader.py`).

**Decision.** None.

### M31. `WdLoader` subclasses `WdFetcher` (priority 3)

**Now.** `sources/wikidata/loader.py:8`: `class WdLoader(WdFetcher,
WdConfigManager, Loader)`, and `__init__` calls `WdFetcher.__init__`
(`:19`), which opens a `requests.Session` the loader never uses. The
loader inherits `fetch` and `fetch_many`. It wants one method:
`WdFetcher.post_process` (`wikidata/fetcher.py:61`), which turns an entity
into the form the datacache keeps (`loader.py:30`).

**Problem.** A loader that is also a fetcher, for one method.

**Proposed.** `post_process` moves to `WdConfigManager`
(`wikidata/base.py`), which both `WdFetcher` and `WdLoader` already
inherit; `WdLoader(WdConfigManager, Loader)`. `self._modified` (`:21`) is
unchanged.

**Benefit.** The loader opens no session and has no `fetch`.

**Risk: L.** Load of wikidata. Identical rows (`tests/test_wikidata_loader.
py`; `loadcmp2.py` for wikidata). The class path
`sources.wikidata.loader.WdLoader` does not change.

**Decision.** None. If `post_process` reads fetcher state (the task reads
it first), it stays on the fetcher and the loader calls
`self.config["fetcher"].post_process` instead.

### M32. Dead tables in `ViafMapper.__init__` (priority 3)

**Now.** `sources/oclc/mapper.py:16`: `self.datere =
re.compile("^[0-9-]+$")`; `:18-23`: `self.ignore_sameas`, four BnF URIs.
Grep of `sources/oclc/`: each appears on its own line only.

**Problem.** Two tables that read as rules the mapper applies.

**Proposed.** Delete both.

**Benefit.** Nine lines.

**Risk: L.** Identical.

**Decision.** None; can be done whatever the VIAF decision is. If M22 is
approved it is done there.

### M33. `YcbaMapper` takes a datacache it never uses (priority 3)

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

### M34. `IpchMapper` copies the base's `should_merge_*` (priority 3)

**Now.** `sources/yale/ipch/mapper.py:5-12`: `__init__` that only calls
the base; `should_merge_into` and `should_merge_from` that return True,
which is what `Mapper`'s return (`process/base/mapper.py:222-226`).

**Problem.** Three methods that say the default.

**Proposed.** Delete the three.

**Benefit.** The class shows only what IPCH does differently.

**Risk: L.** Identical.

**Decision.** None.

### M35. `YulMapper` housekeeping (priority 3)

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

### M36. `wikipedia/loader.py`: `Loader = WpLoader` (priority 3)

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

---

## Added at assembly (2026-12-25): P20, M37 to M39

Rob asked that every finding be written out. Three of these were under
"Looked at and not proposed" and are findings about the code, not ideas
that were considered and rejected (P20, M38, M39); each is written with the
recommendation "don't" and the reason. M37 was found by the architecture
writer while specifying the chain test and belongs here. Lines are from
`origin/main` at `2dba8fb9`.

### P20. `merge_slice` and `reconcile_slice`: 365 and 250 lines (priority 3)

**Now.** `process/phases/merge.py:86-450`, `merge_slice`: one function of
365 lines. `process/phases/reconcile.py:211-460`, `reconcile_slice`: 250
lines. Each is the set-up for a slice followed by the loop over its
records, with the `with timer.stage(...)` blocks that the timing report
reads. They are the two longest functions in `process/`.

**Problem.** By the measure used for every other item here (a long run of
sections that share locals) these two are the worst cases in the package.
A reader has to hold the whole loop to change one line of it.

**Proposed.** Nothing. CLAUDE.md: "the loops in `process/phases/` were moved
verbatim and are not edited", and "Never edit a `with timer.stage(...)`
block". The loops were kept verbatim so that a build's output could be
compared before and after the refactor; base-record selection inside
`merge_slice` already delegates to `ClusterClaims.claim_member`. The items
that do touch these files change set-up lines only and say so (P2, P11,
P15; architecture IN20 is specified so that no loop line changes).

**Benefit.** None claimed.

**Risk: H** if it were done: every record of reconcile and merge, and every
stage timing.

**Decision.** Recommend **don't**. Written out so that the finding is on
record with its reason. If Rob ever lifts the rule, the order would be: P0
(merge) and the reconcile assertion comparison first, then the set-up
before the loop as a method of the manager, and the loop body last.

### M37. `Cleaner.__init__` reads `external["wikimedia"]` unguarded (priority 2)

**Now.** `sources/lux/final/mapper.py:23`, in `Cleaner.__init__`:

```python
self.wikimedia = self.configs.external["wikimedia"]
```

read only by `get_commons_license` (`:59-86`). The Cleaner is the `merged`
record's `mapperClass`, so `Config.instantiate_all` builds it in every
process that instantiates the configuration (M1 has the detail). The same
constructor opens `metatypes.json` and `yuid_personname.lmdb` (`:34-46`):
that half is M1.

**Problem.** A configuration with no `wikimedia` source cannot be
instantiated at all: `KeyError: 'wikimedia'` from the constructor, in `lux
counts` as much as in merge. The live configuration has the source, so
nothing fails today; a test installation has to carry a `wikimedia` record
for a reason that has nothing to do with what it tests (the architecture
fragment's AR2 and AR3 found this). `sources/oclc/mapper.py:84` does the
same with `external["wikidata"]` (M23 / BUG24 cover that one).

**Proposed.** On `Cleaner`: `wikimedia` as a lazy attribute, in the pattern
M1 uses for `metatypes` (`self.configs.external.get("wikimedia")` on first
read). `get_commons_license` returns None when there is no such source,
which is the answer it already gives for an image it cannot map; one
warning the first time, not one per image. `__init__` no longer names
another source.

**Benefit.** The final mapper can be built over any configuration; the
fixture for the chain test loses a record it carries only for this line.

**Risk: L.** Merge. Identical wherever a `wikimedia` source is configured
(every real installation): the same dict, read later. With none, records
that had failed to build at all are merged without Commons licences.

**Decision.** Yes or no; and whether a missing `wikimedia` source should be
a refusal at `check` time (`MergeManager.check`: "the final mapper needs a
`wikimedia` source") in place of a warning. Recommend: lazy attribute, and
a warning (an installation without Commons images is a valid one). It is
the same constructor and the same pattern as M1: **one PR with M1** if
both are approved. `yuid_personname`, its content and its loader are not
touched by either (Rob's standing instruction). M24 rewrites
`get_commons_license`'s body and goes after this.

### M38. `QleverMapper.transform`: 512 lines (priority 3)

**Now.** `sources/lux/qlever/mapper.py:249-760`: one method, 512 lines, the
longest in the package. It binds its namespaces and triple builders to
locals on purpose (`:268-271`), for speed in the export's inner loop, and
then walks the record class by class.

**Problem.** Too long to read in one sitting; a change to one class's
triples is made in the middle of it.

**Proposed.** Nothing now. The 2026-12-24 review left it alone for two
reasons that still hold: the local bindings are a measured optimisation
(export is the phase the 2026-12-18 build work shortened), and splitting
the method means passing those locals to every piece or giving the
optimisation up; and the method is pinned by 37 tests that would have to
be re-cut. M2 (the constructor's idmap reads) is the one change proposed in
this file.

**Benefit.** None claimed.

**Risk: M** if it were done: every exported triple; proved only by P0b's
N-Triples output or a full export diff.

**Decision.** Recommend **don't**. Reconsider after the MarkLogic export
has gone (the QLever mapper is then the only export mapper and may change
for other reasons), and only with an export timing before and after.

### M39. Bare `except:` in the mappers, the merger and the reidentifier (priority 3)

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

## Recommended order

1. **P1, P2, M1** now: small, no comparison needed, two of them rules.
2. **P0a, then P0b.** Nothing in merge moves before both exist and two runs
   of `main` agree.
3. **P4a, P4b** (the largest gain), then **P5, P7, M8a, M8b, M25**, one at
   a time, each compared with P0b. They all touch `merger.py`,
   `reidentifier.py` or the Cleaner: never two open at once on one file.
   **P6** follows BUG20.
4. Beside those, on other files: **M3a-c**, **M6a-b** (after BUG9),
   **M4a-b** and **M5** (one base-class approval), **M7a-b**, **P3**,
   **P10**, **P8**, **P9**, **P18** (as the architecture section orders it).
5. **P14a** whenever a mapping run is next made on databox_dev; **P14b**
   after it.
6. **M37** with M1 (step 1). **P20, M38, M39**: not to be done. The
   priority 3 items as time allows. Each per-source item (**M10-M18**)
   waits for the bug fixes in its file, named in the table; **M19** after
   M16; **M29** after M5; **M30** after M7a; **M33, M35** after M3b.
   **P11, P12, P13, P16, M9, M21, M26, M27, M28, M31, M32, M34, M36** wait
   on nothing.
7. **M22, M23** after the VIAF decision. **P15, P17, M20** only if Rob
   overrides the recommendation. **M24** after Rob's answer, with P0b.

Items that touch `process/base/mapper.py` (P13, M4a, M4b, M5, M19, M20,
M26) edit different methods of one file: open them one after another, not
together. The same for `process/utils/mapper_utils.py` (P14b, M27, M28,
M29).

## Decisions

| # | Decision | Recommended |
|---|---|---|
| P0 | Where the databox_dev comparison lives; stand-in merged cache or a scratch cache | `~/lux/restore-test/mergecmp.py`; stand-in; yes |
| P2 | Remove `networkmap` from `reconcile_slice`'s signature and one set-up line, or stop at `Reconciler` | remove the whole chain |
| P4 | Extract with every guard variant kept; collapsing is a later, separate fix | yes |
| P6 | Before or after BUG20 | after; closed by it |
| P8, P9 | Touch `IdentityResolver` beyond B1, #699 (attribute rename; `apply_incremental` as steps) | yes, with `day8.sh` and the update test |
| P10 | **BASE CLASS**: `base.Reconciler.debug_graph` a `DebugGraph` | yes |
| P11 | Rename the orchestrator `RecordReconciler` (changes an import and a set-up line in `phases/reconcile.py`) | yes |
| P12 | **BASE CLASS**: `HarvestProtocol.fetched_since` | yes |
| P13 | **BASE CLASS**: `Mapper`'s tables as class attributes; factory flags left | yes |
| P14 | The corpus test (a); `DateParse` (b), against the earlier "leave alone" | a yes; b yes after a |
| P15 | Split `ReferenceManager` (after INF-1) | defer |
| P17 | **BASE CLASS**: `Acquirer.acquire` as four stage methods, moving `timing.stage` blocks whole | leave |
| P18 | Build and update managers as subclasses | decided at AR7 (its duplicate) |
| P20 | Cut the two slice functions | don't |
| P19 | The lifecycle paragraph; **BASE CLASS** `Fetcher.session` lazy | paragraph yes; session with DUP-3.2 |
| M1 | Lazy open of `yuid_personname.lmdb` as well as `metatypes.json` | both |
| M3b | **BASE CLASS**: `UnitMapper.transform` template; the library's validation after its edits | yes |
| M4a | **BASE CLASS**: `Mapper.wrap(identifier, data)` | yes (small gain) |
| M4b | **BASE CLASS**: `Mapper.guess_type(data) -> str or None`; two overrides renamed | yes |
| M5 | **BASE CLASS**: `Mapper.drop_impossible_lifespan(top)` | yes |
| M6 | Wait for BUG9; `_label_text` inside the LC mapper (Rob dropped a cross-source one on 2026-12-23) | wait; yes |
| M9 | **BASE CLASS**: `base.Reconciler.extract_names` builds its table once | yes |
| M10-M18 | Each per-source move after the bug fixes in the same lines | yes |
| M19 | **BASE CLASS**: `Mapper.language(code)` | yes |
| M20 | **BASE CLASS**: `Mapper.parse_xml(xml, on_error=...)` | no |
| M22, M23 | VIAF's future; then (a) or (b), decided at BUG24 (M23's duplicate) | Rob's, pending; (b) |
| M24 | Wikimedia records through `post_mapping` (an output change) | yes |
| M25 | The three AAT literals from the globals | not now |
| M27 | Move `get_wikidata_qid` to `fast`, or delete with `fast` (settles BUG45 too) | move |
| M28 | An event, or add the classes to `time_rectype` | event |
| M37 | `wikimedia` read on first use; a warning or a refusal when the source is missing | yes, in M1's PR; warning |
| M38 | Split `QleverMapper.transform` | don't |
| M39 | Sweep the bare `except:`s | don't as a sweep |

## Looked at and not proposed

Every finding of the two reviews is an item above. These are things seen
while verifying them that are **not** proposed, with the reason. At
assembly, the entries that were findings about the code became items (P20,
M38, M39, and BUG54 in the bugs section) and are named here by id; what is
left are ideas that were considered and rejected, and pointers.

- **`merge_slice` and `reconcile_slice`** (365 and 250 lines): now P20
  ("don't").
- **`IdentityResolver.resolve_identity`** (151 lines). A list of `with
  self._step(...)` blocks, one per step, each a few lines: already the
  shape P9 gives `apply_incremental`. Only its path assignments change
  (P8).
- **`IdentityResolver._apply_stream`'s flush.** Batches by members plus
  clusters; `in_batches` would move the boundaries. Left (P9).
- **The `Source` / global-reconciler construction order** (the lazy
  `self.global_reconciler` lookups in `Collector.collect`,
  `Reconciler.reconcile`, `Mapper.__init__`): the architecture section's
  proposal A, items AR5a and AR5b there.
- **`IncrementalResult`** for `apply_incremental`'s `out` (in S7). The dict
  is the documented return value and the content of `identity.json`.
- **Collapsing `_merge_by_id`'s variants.** An output change on records
  with members that have no id: now BUG54 in the bugs section ("not yet";
  a count after P4b and P0b).
- **The doubled `P2046` / `P1566` in `WdMapper.guess_type`.** Kept by M7a.
  It is BUG42 in the bugs section, which asks Rob whether the doubling was
  meant and recommends a count.
- **A `qlever` results record naming `mapperClass`** (in S-2): a config
  change, with the MarkLogic removal.
- **`QleverMapper.transform`** (512 lines): now M38 ("don't").
- **A template `Mapper.transform`** for the external mappers. The unwrap
  (XML, `@graph[0]`, a list wrapper) and the `rectype` conventions differ
  for reasons; M4 shares what can be shared.
- **`pmc` as a `UnitMapper`.** It would start validating timespans: an
  output change.
- **`xpath_ops.process_operation`.** As the 2026-12-24 review: could be a
  class; small gain; record fixes depend on it.
- **Narrowing the bare `except:`s** in the Cleaner, LC, DNB, Wikidata and
  the small sources: now M39 ("don't" as a sweep); SEC38 does the fetcher,
  collector and harvester sites.
- **`ViafFetcher`'s missing timeout and unbounded redirects** (B-9): BUG38
  in the bugs section (the timeout is also SEC19's). **The record totals in
  code** (`oclc/loader.py:42-43`, `geonames/loader.py:86`): BUG47 there
  ("don't" alone). Neither is structure.

## Not verified

- `struct-sources-A.md`, `-B.md` and `-C.md` were used through
  `struct-sources.md`; every line cited in an item above was then read in
  the code at `f3e9c633`, except: the inside of `UlanMapper.transform`'s
  block `:417-477` (M10), `handle_lds` beyond `:286-300` (M11),
  `OrcidMapper.transform` `:128-270` (M14: section names from the review),
  `WofMapper` `:182-252` (M17: read as an outline only), `JapanMapper`
  `:74-95` beyond the signature (M21), `YulMapper.walk_multi`'s body
  (M35). The tasks tell the implementer to confirm each by reading before
  moving it.
- That `mapcmp2.py` compares the wrapper's key order (M4a), or can run for
  the Cleaner: assumed not; P0b covers the Cleaner.
- That no pipeline-configs record names `process.reconciler` (P11) or
  `wikipedia.loader.Loader` (M36): the task greps.
- That `merge_slice` uses only `config`, `defer_commits`, `checkpoint`,
  item assignment and `metadata` on the merged cache (P0b).
- That the merge workers first use the Cleaner after they are spawned (M1).
- `process_langs`'s keys (M19); whether `WdFetcher.post_process` reads
  fetcher state beyond `:61-75` (M31).
- No definition of INF-1 beyond `struct-infra.md`'s summary row was read;
  its tasks file was not in the review directory. It is still in
  implementation; P15 reads its merged diff first.
- The stale bug ids this fragment first cited (from a draft numbering of
  the bugs fragment) were mapped to BUG1-BUG54 at assembly by what each
  citing sentence describes; the mapping is in `README.md`.
- P20, M37 to M39: read at `2dba8fb9`; nothing run. M37's claim that
  nothing but `get_commons_license` reads `self.wikimedia` is from a grep
  of `final/mapper.py`.
- Nothing was run. No comparison named here has been run for these items.
