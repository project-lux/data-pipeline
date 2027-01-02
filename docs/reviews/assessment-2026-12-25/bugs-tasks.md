# Bug-fix tasks (2026-12-25): for implementing agents

**No task starts until Rob has approved it.** The findings, their reasons and
the decisions Rob must make are in the review fragment (`bugs.md`); the
numbers here are the same. A task that "waits on" a decision is not started
until that decision is recorded there. One finding is one task and one PR.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against `main`.
  **Never stack PRs.** Where a task depends on another, wait until that one is
  merged, then branch from `main`.
- Read `CLAUDE.md` and the task's `docs/modules.md` sections first. Line
  numbers are from `origin/main` at `f3e9c633`; find the symbols by name.
- **Confirm the item before changing anything**: run the greps the task gives
  and compare with what it says. If the code has moved on, stop and report.
- **These are fixes, not moves.** Each changes records on purpose, and only
  the records the task names. Change nothing else in the file: no tidying, no
  renaming, no reformatting, no bare-`except` clean-up beside the fix. The
  comparison's diff must contain the intended change and nothing more; an
  unexplained line in the diff fails the task.
- Never edit a `with timer.stage(...)` block. The loops in `process/phases/`
  are not edited.
- A component's `__init__` opens no files. Library code never prints; a
  frequent problem with one record is an `event` (`log.py`). Every record is
  processed by exactly one worker.
- A new configuration key is optional with a fallback, is described in
  `config_schema.py`, and has a pipeline-configs companion PR checked with
  `lux config check` (`LUX_BASEPATH=../pipeline-configs/system`).
- Tests: write the test first and see it fail on `main` for the reason the
  task gives, then fix. Each test is a minimal record in and the expected
  record out. Run `python -m pytest tests/ -q`
  (`/Users/rs2668/Development/ENV/bin/python`). Build a mapper as its nearest
  existing test does (`tests/test_yale_unit_mapper.py`,
  `tests/test_mapper_period_dates.py`, `tests/test_getty_future_dates.py`,
  `tests/test_merge_person.py`, `tests/test_final_images.py`), over
  `tests/webui_fixtures.py` (`make_configs(tmp_path, instantiate=True)`)
  where a `Config` is needed; never `docs/sample_config` or pipeline-configs.
  No Postgres: stub it.
- Docs: correct each `docs/modules.md` section the change makes wrong. Most
  source mappers have no section; then the task says "none". Remove the
  entry from `docs/reviews/outstanding.md` where the task says "carried from".
- The PR body says: what changed; **which records change and the count
  expected**; the test counts; what was not verified locally; the
  pipeline-configs note ("no change" unless the task says otherwise).
- The coordinator runs the databox_dev counts and comparisons. A task's
  "Not verifiable locally" is the request to the coordinator: put it in the
  PR body word for word.

**Three phrases used below.**
- *Mapping comparison for S*: `~/lux/restore-test/mapcmp2.py` for source S,
  `main` against the branch.
- *Event count for S, E*: the number of `maps` events for source S whose
  error is E in the last build's run directory on databox_dev, and their
  identifiers; after the fix each of those identifiers maps.
- *Merge comparison*: item P0 of the structure fragment (P0a the fixture
  test, P0b `mergecmp.py` on databox_dev). A task that needs it waits for
  it.
- Where a task says "the structure fragment's `process_rwo` item" it is M6;
  "the `merge_activity` extraction" is P5; the `merge_place` item is P6;
  the `RecordMerger` extraction is P4; the `WdMapper` item is M7.

## Dependencies at a glance

| Task | After | Waits on decision |
|---|---|---|
| BUG1 | merge comparison | fallback or skip |
| BUG2 | none | yes/no |
| BUG3 | none | ISNI |
| BUG4 | none | references |
| BUG5 | merge comparison; BUG1 merged (same file) | three |
| BUG6 | BUG7's count | `P5024` |
| BUG7 | none (the count); BUG6 merged (the mapping) | after the count |
| BUG8 | no task | approved; done, PR #701 |
| BUG9 | none; before the structure fragment's `process_rwo` item | yes/no |
| BUG10 | BUG4 merged (same method) | yes/no |
| BUG11 | BUG2 merged (same method) | yes/no |
| BUG12 | none | yes/no |
| BUG13 | BUG12 merged | keep or None |
| BUG14 | none | yes/no |
| BUG15 | none | one-part names |
| BUG16 | BUG6 merged | handled or not |
| BUG17 | BUG16 merged | yes/no |
| BUG18 | none | yes/no |
| BUG19 | merge comparison; BUG5 merged (same file) | sweep only |
| BUG20 | merge comparison; BUG5 merged (same file) | yes/no |
| BUG21 | BUG20 and BUG13 merged | after examples |
| BUG22 | merge comparison; BUG20 merged (same file) | yes/no |
| BUG23 | none | now or with VIAF |
| BUG24 | VIAF decision (this is also the task for M23, its duplicate) | (a) or (b) |
| BUG25 | merge comparison; the structure fragment's `merge_activity` extraction | fix or keep |
| BUG26 | BUG20 merged | yes/no |
| BUG27 | #699 on main | step 1 only |
| BUG28 | none | yes/no |
| BUG29 | BUG28 merged | yes/no |
| BUG30 | BUG11 merged | yes/no |
| BUG31 | none | yes/no |
| BUG32 | BUG30 merged | drop or keep |
| BUG33 | none | yes/no |
| BUG34 | none | yes/no |
| BUG35 | BUG34 merged | (a) or (b) |
| BUG36 | none | yes/no |
| BUG37 | no task | leave |
| BUG38 | VIAF decision | here or in DUP-3.2 |
| BUG39 | BUG10 merged | yes/no |
| BUG40 | BUG39 merged | yes/no |
| BUG41 | BUG40 merged | accept or refuse |
| BUG42 | the count | Rob |
| BUG43 | BUG13 merged; not if BUG21 is approved (it deletes the loop) | (a) or (b) |
| BUG44 | BUG13 merged; not if BUG21 is approved | yes/no |
| BUG45 | no task: a duplicate of M27 (structure), which has the task | at M27 |
| BUG46 | none | yes/no |
| BUG47 | not started (recommended "don't" alone) | with STRUCT-D1 / M22 |
| BUG48 | no task: a duplicate of M28 (structure) | at M28 |
| BUG49 | BUG32 merged (same file); the count | yes/no |
| BUG50 | BUG49 merged or refused | yes/no |
| BUG51 | BUG18 merged (same method) | yes/no |
| BUG52 | BUG51 merged | yes/no |
| BUG53 | not started (SEC43b's measurement first) | leave |
| BUG54 | not started (P0b, P4b, then the count) | the rule |

One file at a time, in number order: `getty/mapper.py` (BUG2, 11, 30, 32,
49, 50); `bnf/mapper.py` (BUG18, 51, 52);
`wikidata/mapper.py` (BUG4, 10, 39, 40, 41); `wof/mapper.py` (BUG12, 13, 21,
43, 44); `bne/mapper.py` (BUG6, 7, 16, 17); `dnb/mapper.py` (BUG28, 29);
`final/mapper.py` (BUG1, 5, 19); `merger.py` (BUG5, 20, 22, 25, 26);
`gbif/mapper.py` (BUG34, 35). The rest are disjoint and can run in parallel.

---

## BUG1. No null metatype id (#246)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG1): (a) AAT URI + event; baseline follow-up, **high priority**. State: approved; not implemented.

**After.** The merge comparison. **Waits on.** (a) fallback or (b) skip.

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.check_for_metatypes`
(`:680-712`), `metatype_yuid_cache`.

**Confirm first.**
- `grep -n 'mdy' lux_pipeline/sources/lux/final/mapper.py`: `mdy =
  self.idmap[md]`, no None test before `"id": mdy`.
- `grep -n 'def __getitem__' lux_pipeline/storage/idmap/*.py`: what each
  returns for an unknown key (None or raises); handle both.

**Steps.**
1. Tests (`tests/test_final_metatypes.py`, the `Cleaner` built as in
   `tests/test_final_images.py`): `metatypes` `{"<uri>":
   ["http://vocab.getty.edu/aat/300250435"]}`, a stub idmap returning None, a
   record with `<uri>` in `equivalent`. Expected with (a): one
   `classified_as` entry, `id` the AAT URI, `_label` "Metatype", no
   `equivalent`; with (b): none. Either way no None id, and one event
   `failure="metatype_unidentified"` across two records (cached). With a
   stub returning a YUID: the node exactly as today.
2. Implement; the idmap is still asked once per metatype per worker.

**Must stay identical.** Records whose metatypes all have YUIDs: the pinned
test; merge comparison over the fixed sample.

**Docs.** None. Close #246 in the PR.

**Not verifiable locally.** Count of `"id": null` in the last export and the
distinct AAT ids on those nodes; merge comparison (diff: only those
records).

**Size.** 10 lines + tests.

## BUG2. Getty `_label` from the English preferred name

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG2): approved, **high priority**. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/getty/mapper.py`: `do_common` (`:170-213`),
`process_getty_name`.

**Confirm first.** `grep -n 'process_langs\["en"\]' lux_pipeline/sources/getty/mapper.py`:
one comparison, no `.id` on the right.

**Steps.**
1. Tests (`tests/test_getty_label.py`, as `tests/test_getty_future_dates.py`
   builds the mapper): an AAT JSON-LD record whose first name is a French
   preferred term and second the English preferred term (read
   `process_getty_name` for the shape that yields a `PrimaryName` with a
   language): `_label` is the English content (French on `main`). A record
   with no English name: the first name, as today.
2. `== self.process_langs["en"].id`.

**Must stay identical.** Everything but `_label` values.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for aat, ulan, tgn: files
changed, and that every changed line is a `_label`.

**Size.** 1 line + tests.

## BUG3. ROR equivalents as URIs

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG3): both equivalents, ISNI as bare URIs, **high priority**. State: approved; not implemented.

**After.** None. **Waits on.** ISNI included or Wikidata only.

**Files and symbols.** `sources/ror/mapper.py`: `RorMapper.transform`, the
`known_typs` block (`:89-95`).

**Confirm first.**
- `grep -n 'known_typs' lux_pipeline/sources/ror/mapper.py`.
- `grep -n 'isni' ../pipeline-configs/system/config_cache/system.json`:
  `isni.org/isni` in `other_external_matches`; the rewrite to
  `http://isni.org/isni/`.
- The ISNI form the VIAF and Wikidata mappers write (spaces or not): write
  the same and say which.

**Steps.**
1. Tests (`tests/test_ror_mapper.py`): a v2 record with `external_ids`
   `[{"type": "isni", "all": ["0000 0001 2156 6853"]}, {"type": "wikidata",
   "all": ["Q49112"]}, {"type": "grid", "all": ["grid.1.2"]}]` through
   `transform` and `post_mapping`: two `equivalent` entries with full URIs.
   The same with capitalised types: same result. `Mapper.fix_links` drops
   an equivalent whose id is `wdQ42` (pins why the old form vanished).
2. Class constant `EXTERNAL_ID_NAMESPACES`; key on `ext["type"].lower()`.

**Must stay identical.** Everything but added `equivalent` entries.

**Docs.** None.

**Not verifiable locally.** One dump record's `external_ids` (case of
`type`); mapping comparison for ror with the count of records having
`equivalent` before and after; `lux reconcile --source ror --no-finish`
before and after, assertion files diffed against the ~30-line noise.

**Size.** 8 lines + tests.

## BUG4. Wikidata Periods get the Period classification

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG4): full records only. State: approved; not implemented.

**After.** None. **Waits on.** References too, or full records only.

**Files and symbols.** `sources/wikidata/mapper.py`: `WdMapper.process_period`
(`:977-986`), `transform` (`:1040-1061`). `process/base/mapper.py`:
`process_period_record` (read only).

**Confirm first.** `grep -rn 'process_period_record' lux_pipeline`: the
Wikidata call passes the raw `data` inside `process_period`; ycba and
library pass the serialised record.

**Steps.**
1. Tests (`tests/test_wikidata_period.py`, rows as
   `tests/test_wikidata_loader.py` makes them): a Period row (a `P31` from
   `guess_type`'s Period list, a label): `classified_as` holds
   `aat/300081446` once; no `timespan` invented; the input row dict has no
   `classified_as` key after. An Event row: no Period classification.
2. In `transform`, after `toJSON`: `if rectype == "Period" and not
   reference: self.process_period_record(data)`. Delete the call in
   `process_period`.

**Must stay identical.** Every class but Period.

**Docs.** None.

**Not verifiable locally.** Count of wikidata records of type Period;
mapping comparison for wikidata with twenty Period Q-ids from the
recordcache added to the sample (diff: one `classified_as` entry on each).

**Size.** 3 lines + tests.

## BUG5. `trust_place_hierarchy` (#394)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG5): keep both; per-source key; lifts only-parent rule, **high priority**. State: approved; not implemented.

**After.** The merge comparison; BUG1 merged. **Waits on.** Keep both or
prefer YPM's; the key; the only-parent rule.

**Files and symbols.** `process/merger.py`: `pre_merge_fixes` (`:293-309`).
`sources/lux/final/mapper.py`: `Cleaner.transform`, the only-parent block
(`:861-890`). `config_schema.py`: the source keys (beside `merge_order`).
pipeline-configs `subs/sources_cache/ypm.json`.

**Confirm first.**
- `grep -n 'Trash part_of' lux_pipeline/process/merger.py`.
- `grep -n "only parent" lux_pipeline/sources/lux/final/mapper.py`.
- Neither is inside `with timer.stage(`.
- `grep -rn 'pre_merge_fixes' lux_pipeline tests`.

**Steps** (for "keep both"; for "prefer YPM's", step 2 deletes `part_of`
from the external members when a trusting member has one).
1. Tests (stub sources as `tests/test_merge_batch.py`): a Place cluster with
   an internal member from a source with the key and `part_of` P1, and an
   external member with `part_of` P2: the merged record has both. Without
   the key: P2 only, as today. `Cleaner`: a Place with one parent whose
   cluster has no external member: kept when a trusting source's URI is in
   the record's `equivalent`; removed otherwise, as today.
2. `pre_merge_fixes`: skip the `del` for a member whose source config has
   the key.
3. `Cleaner.trusts_place_hierarchy(data)`, called once before the
   only-parent loop.
4. Describe the key in `config_schema.py`.
5. pipeline-configs PR: the key in `ypm.json`; `lux config check`.

**Must stay identical.** Records with no member from a trusting source:
merge comparison over the fixed sample, zero diff.

**Docs.** `docs/modules.md`: the merger's section if it describes
`pre_merge_fixes`. Close #394.

**Not verifiable locally.** Counts: YPM Places with `part_of`; with an
external member having `part_of`; with a single YPM-only parent. Merge
comparison over all YPM Places (diff: `part_of` additions only).

**Size.** 30 lines + tests + the config PR.

## BUG6. BNE: `sameAs` only

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG6): drop closeMatch, seeAlso, P5024. State: approved; not implemented.

**After.** BUG7's count. **Waits on.** `P5024`.

**Files and symbols.** `sources/bne/mapper.py`: `handle_common` (`:70-81`),
`handle_person` (`:149-165`).

**Confirm first.** `grep -n "closeMatch\|seeAlso\|P5024" lux_pipeline/sources/bne/mapper.py`.

**Steps.**
1. Tests (`tests/test_bne_mapper.py`): a `@graph` record of each class with
   `sameAs` S and `closeMatch` C, and a Person with `seeAlso` A and `P5024`
   P: `equivalent` ids are S only (and P if Rob kept it).
2. Remove the `closeMatch` loop; remove `seeAlso` (and `P5024`) from `sames`.

**Must stay identical.** Names, dates, classes.

**Docs.** Add BNE wherever `docs/` records the bnf/dnb closeMatch decision
(`grep -rn closeMatch docs`).

**Not verifiable locally.** Mapping comparison for bne (diff: removed
`equivalent` entries only); `lux reconcile --source bne --no-finish`
assertion diff.

**Size.** 8 lines + tests.

## BUG7. BNE: what maps (#187)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG7): count, then map the dump form, **low priority**. State: approved; not implemented.

**After.** Step 1: none. Step 2: BUG6 merged. **Waits on.** Rob, after the
count.

**Step 1: the count (databox_dev, no code).** From the bne datacache and
recordcache: records in each; datacache records whose `data` has `@graph`,
and without; the top-level keys of five without; records by `@type` or
`inScheme`; records with `closeMatch`, `seeAlso`, `P5024`; whether a
subject (materia) record exists and what `lux show bne:<id>` gives for it.
The numbers go into the review fragment under BUG7.

**Step 2a (always). Files and symbols.** `sources/bne/mapper.py`:
`transform` (`:102-106`). **Confirm first.** The `try` / bare `except` /
`logger.debug` / `return None`. **Steps.** Test: a record without `@graph`
returns None and emits one `event("maps", ..., failure="no_graph")`. Then
replace the debug line; narrow the `except` to `(KeyError, IndexError,
TypeError)`. **Must stay identical.** Mapping comparison for bne, zero diff.
**Size.** 4 lines + test.

**Step 2b (only if dump records lack `@graph`).** Specified from the five
records the count returns: `transform` reads `record["data"]` when there is
no `@graph`; a `handle_` method for the subject form (label from
`encabezamiento_materia`, alternates from the rejected-term field,
equivalents from the other-identifiers field, as the count shows them); one
test per zip's record shape. Not started until Rob has seen the count.

**Docs.** Comment on #187 with the count.

**Not verifiable locally.** Step 1 entirely; for 2b, the recordcache size
after a remap and the mapping comparison.

**Size.** 2a: small. 2b: about 60 lines + tests.

## BUG8. The idmap's PREPARE fallback

**Done: approved 2026-12-25, merged as PR #701.** No task here.

## BUG9. LC: the deathPlace label

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG9): approved; before M6, **high priority**. State: approved; not implemented.

**After.** None; before the structure fragment's `process_rwo` item.

**Files and symbols.** `sources/lc/mapper.py`: `process_rwo`, the birthPlace
block (`:636-660`), the deathPlace block (`:703-727`).

**Confirm first.** The deathPlace block has no `else: lbl = ""`; neither
block initialises `lbl`, `bpid` or `dpid`.

**Steps.**
1. Tests (`tests/test_lc_death_place.py`; stub `build_recs_and_reconcile` to
   record its argument): an RWO with `madsrdf:birthPlace` labelled "Paris"
   and `madsrdf:deathPlace` `{"@id": "_:b1"}`: a birth place, **no** death
   place, the stub never called with "Paris" for the death (today it is).
   An RWO with only an unlabelled deathPlace: maps (today NameError). A
   deathPlace that is a number: maps, no death place. A labelled deathPlace:
   as today.
2. `lbl = ""` and `dpid = ""` at the top of the deathPlace block; `bpid =
   ""` at the top of the birthPlace block.

**Must stay identical.** Records with labelled places or none.

**Docs.** None.

**Not verifiable locally.** Event count for lcnaf, `NameError`; mapping
comparison for lcnaf with those identifiers added: the diff is death places
removed where they equalled the birth place, and files that were absent.
Report the first number separately: those are wrong statements in LUX
today.

**Size.** 3 lines + tests.

## BUG10. Wikidata: one image per P18

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG10): approved. State: approved; not implemented.

**After.** BUG4 merged.

**Files and symbols.** `sources/wikidata/mapper.py`: `process_event`
(`:959-961`), `process_period` (`:977-979`), `process_activity` (`:1022`).

**Confirm first.** `grep -n 'process_imageref' lux_pipeline/sources/wikidata/mapper.py`:
called in all three.

**Steps.**
1. Tests (in `tests/test_wikidata_period.py`): an Event row with one `P18`:
   one `representation` (two on `main`). A Period row: one. An Activity
   row: one, as today.
2. Delete the call in `process_event` and in `process_period`.

**Must stay identical.** Every class but Event and Period.

**Docs.** None.

**Not verifiable locally.** Count of Events and Periods with P18; mapping
comparison for wikidata with twenty such Q-ids added (diff: one
`representation` entry fewer per image).

**Size.** 2 lines + tests.

## BUG11. Getty: empty coordinates

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG11): approved, **high priority**. State: approved; not implemented.

**After.** BUG2 merged.

**Files and symbols.** `sources/getty/mapper.py`: `do_common` (`:188-200`).

**Confirm first.** The `top.defined_by = f"POINT` line is at the indent of
`if coords:`, not inside it.

**Steps.**
1. Tests (in `tests/test_getty_label.py` or beside it): a TGN record with a
   `crm:E47_Spatial_Coordinates` value `""`: maps, no `defined_by` (today
   UnboundLocalError). Value `"[-1.5,52.0]"`: `POINT ( -1.5 52.0 )` exactly
   as today.
2. Indent the line.

**Must stay identical.** Every record that maps today.

**Docs.** None.

**Not verifiable locally.** Event count for tgn, `UnboundLocalError`;
mapping comparison for tgn, zero diff on the sample.

**Size.** 1 line + tests.

## BUG12. WoF: `mps:latitude`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG12): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/wof/mapper.py`: the `point` block
(`:153-159`).

**Confirm first.** `grep -n 'mps:' lux_pipeline/sources/wof/mapper.py`.

**Steps.**
1. Test (`tests/test_wof_mapper.py`): a feature with only `mps:latitude` and
   `mps:longitude` and a Point geometry: maps, `defined_by` `POINT (lng lat
   )` in today's format (today KeyError).
2. `props["mps:latitude"]`.

**Must stay identical.** Records with `lbl:` or `geom:` coordinates.

**Docs.** None.

**Not verifiable locally.** Event count for wof, `KeyError: 'lbl:latitude'`;
mapping comparison for wof, zero diff on the sample.

**Size.** 1 line + test.

## BUG13. WoF: no shape and no point

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG13): keep the record without coordinates. State: approved; not implemented.

**After.** BUG12 merged. **Waits on.** Keep without geometry, or None.

**Files and symbols.** `sources/wof/mapper.py`: the last `defined_by`
(`:254-258`).

**Confirm first.** `else: top.defined_by = f"POINT ({point[0]}`.

**Steps.**
1. Test: a feature with no bbox, no coordinate properties and a
   non-polygon geometry: maps with no `defined_by` (or returns None, per
   Rob); today IndexError.
2. `elif point:` (or `else: return None`).

**Must stay identical.** Records with a shape or a point.

**Docs.** None.

**Not verifiable locally.** Event count for wof, `IndexError`; mapping
comparison for wof, zero diff on the sample.

**Size.** 1 line + test.

## BUG14. GeoNames: the name fallback

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG14): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/geonames/mapper.py` (`:113-126`).

**Confirm first.** `grep -n 'values()\[0\]' lux_pipeline/sources/geonames/mapper.py`: two.

**Steps.**
1. Tests (`tests/test_geonames_mapper.py`): RDF for a feature with no
   `gn:name` and one `gn:officialName` tagged `fr`: labelled by it (today
   TypeError). One with only a `gn:alternateName` tagged `de`: labelled by
   it. One with `gn:name`: as today.
2. `next(iter(pnames.values()))`; `next(iter(anames.values()))[0]`.

**Must stay identical.** Features with a `gn:name`, an English or an
untagged name.

**Docs.** None.

**Not verifiable locally.** Event count for geonames, `TypeError`; mapping
comparison for geonames, zero diff on the sample.

**Size.** 2 lines + tests.

## BUG15. ORCID: no "None" in a name

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG15): one name part kept, **high priority**. State: approved; not implemented.

**After.** None. **Waits on.** One-part names kept or dropped.

**Files and symbols.** `sources/orcid/mapper.py`: `transform` (`:128-136`),
`get_text`.

**Confirm first.** `grep -n 'firstname\|famname' lux_pipeline/sources/orcid/mapper.py`.

**Steps.**
1. Tests (`tests/test_orcid_mapper.py`): family name only: `_label` and
   primary name "Smith" (today "None Smith"). Given name only: "Jane".
   Neither, no credit name: None (today a Person "None None"). A credit
   name: used, as today.
2. `name = " ".join(p for p in (firstname, famname) if p)`.

**Must stay identical.** Records with both parts or a credit name.

**Docs.** None.

**Not verifiable locally.** Count of ORCID records whose `_label` starts
`None ` or ends ` None`; mapping comparison for orcid (diff: `_label` and
the primary name's `content` on those; "None None" files gone).

**Size.** 1 line + tests.

## BUG16. BNE: `handle_group`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG16): handle Groups. State: approved; not implemented.

**After.** BUG6 merged (and BUG7's step 2b if it happens). **Waits on.**
Handled or not mapped.

**Files and symbols.** `sources/bne/mapper.py`: `guess_type`,
`handle_common`, `transform`'s `getattr`.

**Confirm first.** `grep -n 'def handle_' lux_pipeline/sources/bne/mapper.py`:
no `handle_group`.

**Steps.**
1. Test: a `C1006` record with a label and a `sameAs`: a Group with a
   primary name, `_label` and one equivalent (today `id` and `type` only).
2. `def handle_group(self, rec, top, topcls): self.handle_common(rec, top,
   topcls)`.

**Must stay identical.** Places, Types, Persons.

**Docs.** None.

**Not verifiable locally.** Count of BNE Groups (BUG7's count); mapping
comparison for bne (diff: Groups gain names and equivalents).

**Size.** 2 lines + test.

## BUG17. BNE: places on Birth and Death

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG17): approved. State: approved; not implemented.

**After.** BUG16 merged.

**Files and symbols.** `sources/bne/mapper.py`: `handle_person`
(`:166-206`).

**Confirm first.** `grep -n 'took_place_at\|DisplayName' lux_pipeline/sources/bne/mapper.py`:
both set on `ts`.

**Steps.**
1. Tests: a Person with `P5010` "1900" and `P50119` "Madrid":
   `born.took_place_at` is the Place and `born.timespan` has no
   `took_place_at`. `P5010` as `["1900", "1980"]`: the birth display name
   is "1900", a Death exists with display name "1980"; neither is a list or
   empty. `P5011` "1980", `P50118` "Roma": `died.took_place_at`.
2. Move the two `took_place_at`; display names from the string parsed, not
   written when empty.

**Must stay identical.** Persons without these fields; dates.

**Docs.** None.

**Not verifiable locally.** Count of Persons with `P50119`, `P50118` or a
two-part `P5010`; mapping comparison for bne (diff: `took_place_at` one
level up; display name content a string).

**Size.** 8 lines + tests.

## BUG18. BnF: no contentless Description

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG18): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/bnf/mapper.py`: `BnfXmlMapper.handle_person`
(`:89-93`), `handle_group` (`:147-153`).

**Confirm first.** `grep -n 'Description(content=notes)' lux_pipeline/sources/bnf/mapper.py`: two.

**Steps.**
1. Tests (XML as `tests/test_mapper_parse_xml.py` builds it): a person with
   no `biographicalInformation`: no `referred_to_by` (today one entry
   without `content`). With one: the Description byte for byte as today.
   The same pair for a group with `corporateHistory` (language kept).
2. `if notes:` around each assignment.

**Must stay identical.** Records with a note.

**Docs.** None.

**Not verifiable locally.** Count of BnF records with a `referred_to_by`
entry lacking `content`; mapping comparison for bnf (diff: that entry
removed).

**Size.** 4 lines + tests.

## BUG19. `Cleaner.drop_empty` (#170, #247)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG19): the sweep only, **high priority**. State: approved; not implemented.

**After.** The merge comparison; BUG5 merged. **Waits on.** The sweep only.

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.transform`
(its end, before `apply_record_fixes`); new `Cleaner.drop_empty`.

**Confirm first.**
- `grep -n 'drop_empty\|== \[\]' lux_pipeline/sources/lux/final/mapper.py lux_pipeline/process/merger.py`: no sweep.
- Consumers that index without a default:
  `grep -n '\["classified_as"\]\|\["part_of"\]\|\["identified_by"\]\|\["broader"\]\|\["member_of"\]' lux_pipeline/sources/lux/qlever/*.py lux_pipeline/process/phases/export.py lux_pipeline/process/phases/portal.py`.
  List each hit in the PR and say why it is safe, or guard it there.

**Steps.**
1. Tests (`tests/test_final_drop_empty.py`): `drop_empty` on a nested
   record: `[]` and `{}` removed at every depth; `""`, `0`, `False` kept;
   list order kept; a dict emptied by the sweep is itself removed. Through
   `transform`: two sort names, the loser's only classification removed: no
   `classified_as` key on it. A Place whose only parent is removed: no
   `part_of`. A record that is its own `broader`: no `broader`.
2. Implement; call it last before `apply_record_fixes`.

**Must stay identical.** Records with no empty list or dict.

**Docs.** None. Close #247 and #170, saying what #170 asked that this does
not do.

**Not verifiable locally.** Count of records with `: []` or `: {}` in the
last export, by key; merge comparison (diff: removed empty keys only); a
QLever export of one slice with the branch, to show it does not raise.

**Size.** 20 lines + tests.

## BUG20. `merge_place` reads any WKT (#168)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG20): approved; closes P6. State: approved; not implemented.

**After.** The merge comparison; BUG5 merged.

**Files and symbols.** `process/merger.py`: `merge_place` (`:511-583`).

**Confirm first.** `grep -n 'startswith("POINT")\|exterior' lux_pipeline/process/merger.py`.
The method is not inside a `with timer.stage(` block.

**Steps.**
1. Tests (`tests/test_merge_place_geometry.py`). First pin today's result
   on `main` for the product of (point, box polygon, detailed polygon,
   FeatureCollection, invalid WKT, absent) as `rec` and as `merge`. Then
   the new cases: POINT + MULTIPOLYGON: the multipolygon (today the point).
   MULTIPOLYGON + POINT: kept (today replaced). MULTIPOLYGON against
   POLYGON: the one with more vertices in all.
2. `wkt.loads` for any WKT (keep the `invalid_wkt` event); `_vertex_count`
   for Polygon and MultiPolygon; branch on `geom_type`.

**Must stay identical.** Every pinned case; merge comparison over the fixed
sample.

**Docs.** `docs/modules.md`, the merger's section if it states the geometry
rule.

**Not verifiable locally.** Count of Place clusters with a member whose
`defined_by` starts `MULTIPOLYGON`; merge comparison over those.

**Size.** 40 lines + tests.

## BUG21. WoF keeps a real multipolygon (#168)

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG21): multipolygons kept; five examples in the PR. State: approved; not implemented.

**After.** BUG20 and BUG13 merged. **Waits on.** Rob, after five rendered
examples from this branch.

**Files and symbols.** `sources/wof/mapper.py`: the geometry block
(`:161-258`). `sources/lux/qlever/mapper.py`: its geometry code (near
`:680`).

**Confirm first.** `grep -n 'real multipolygon' lux_pipeline/sources/wof/mapper.py`.
That the QLever mapper accepts a `MULTIPOLYGON` `defined_by`: add a test
there if none exists.

**Steps.**
1. Tests (in `tests/test_wof_mapper.py`): a MultiPolygon of two separate
   squares: `defined_by` is a `MULTIPOLYGON` of two rounded rings (today the
   box). One that is a single ring: `POLYGON` as today. A part below the
   point threshold is dropped; when all are, the box as today.
2. Implement; delete the dead duplicate-point loop (`:216-224`); the number
   test becomes `isinstance(..., (int, float))`.

**Must stay identical.** Every WoF record that is not a real multipolygon.

**Docs.** None.

**Not verifiable locally.** Count of real multipolygons in the wof
datacache; mapping comparison for wof (diff: `defined_by` on those); the
largest new `defined_by`; the frontend's map.

**Size.** 40 lines + tests.

## BUG22. "Alternate Name"

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG22): approved, **low priority**. State: approved; not implemented.

**After.** The merge comparison; BUG20 merged; before the structure
fragment's `merge_common` item.

**Files and symbols.** `process/merger.py`: `merge_common`, `alternateType`
(`:1095-1106`).

**Confirm first.** `grep -n '"_label": "Sort Name"' lux_pipeline/process/merger.py`:
two, the second on `alternateType`. `grep -rn 'Sort Name' tests`: any test
pinning the wrong label.

**Steps.**
1. Test (as `tests/test_merge_common_dedup.py`): two members with different
   primary names: the demoted name's alternate classification has `_label`
   "Alternate Name" and the same `id`.
2. The one string.

**Must stay identical.** Ids and structure.

**Docs.** None.

**Not verifiable locally.** Count in the last export of classifications
with the alternate-name YUID and `_label` "Sort Name"; merge comparison
(diff: that `_label`).

**Size.** 1 line + test.

## BUG23. VIAF: the unbound `what`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG23): approved. State: approved; not implemented.

**After.** None. **Waits on.** Now, or with the VIAF decision.

**Files and symbols.** `sources/oclc/mapper.py`: `transform` (`:233-243`).

**Confirm first.** `grep -n '\bwhat\b' lux_pipeline/sources/oclc/mapper.py`:
one line.

**Steps.**
1. Test (cluster XML as `tests/test_viaf_loader.py` builds it): `viaf:gender`
   "c": maps, no gender classification (today NameError). "a": female, as
   today.
2. `record['identifier']`.

**Must stay identical.** Clusters with a, b, u, x or no gender.

**Docs.** None.

**Not verifiable locally.** Event count for viaf, `NameError`; mapping
comparison for viaf, zero diff on the sample.

**Size.** 1 line + test.

## BUG24. VIAF and the Wikidata datacache

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG24): (b): refuse to load VIAF without Wikidata; closes M23. State: approved; not implemented.

**After.** Rob's VIAF decision. **Waits on.** (a) or (b).

**Files and symbols.** `sources/oclc/mapper.py`: `__init__` (`:84`),
`transform` (`:165-188`). `sources/oclc/loader.py`: `index_entries`
(`:49-97`). `docs/rebuild.md`.

**Confirm first.** `grep -n 'wikidata_config\|get_reference' lux_pipeline/sources/oclc/*.py`.

**Steps for (b), recommended.**
1. Tests: a `Config` with no `wikidata` source: the VIAF mapper
   instantiates (today KeyError in `__init__`). The loader, asked to load
   with an empty wikidata datacache (stub its length): refuses with a
   message naming the order. A cluster with a WKP link whose item is in the
   stub datacache with the cluster's class: index row and equivalent as
   today; with another class: neither, as today.
2. Look the wikidata mapper up on first use (a property). The refusal in
   the loader's start-up, not in `__init__`. The network is off for those
   lookups during a load (pass what `get_reference` accepts; if it accepts
   nothing, say so and stop).
3. `docs/rebuild.md`: the order.

**Steps for (a).** Remove the class check from both; tests that a WKP link
is indexed and mapped whatever the datacache holds.

**Must stay identical.** (b): `loadcmp2.py` for viaf with Wikidata loaded:
identical records and index rows. (a): not identical; the index-row diff is
added WKP rows only.

**Docs.** `docs/modules.md`, the VIAF loader's section if there is one;
`docs/rebuild.md`.

**Not verifiable locally.** `loadcmp2.py` + `cmpload.py` for viaf; for (a)
also a reconcile assertion diff for a source that reaches VIAF.

**Size.** (b) 20 lines + tests. (a) -10 lines + tests.

## BUG25. `merge_activity`: BC dates alike on both sides

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG25): fix. State: approved; not implemented.

**After.** The merge comparison; the structure fragment's `merge_activity`
extraction merged with its test of today's cases. **Waits on.** Fix or keep.

**Files and symbols.** `process/merger.py`: `merge_activity` (`:896-978`),
or the extracted method.

**Confirm first.** `grep -n 'rb_bc\|re_bc' lux_pipeline/process/merger.py`:
set, never read; the merge side has no `[0] == "-"` strip.

**Steps.**
1. Tests (extend the extraction's test file): rec `-0500..-0400`, merge
   `-0450..-0440`: merge's wins (today rec's). rec AD wide, merge BC
   narrow: merge's. rec `-0100..0100`, merge `0001..0050`: merge's, the
   first measured as 200 years. AD against AD: unchanged.
2. One width from signed years for both sides; delete `rb_bc` / `re_bc`.

**Must stay identical.** AD-only timespans; the "estimated" rule
(`:928-936`).

**Docs.** None.

**Not verifiable locally.** Count of clusters whose members have differing
BC timespans; merge comparison over them and over the fixed sample.

**Size.** 20 lines + tests.

## BUG26. `merge_place`: one entry in `shapes` per input

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG26): approved; with BUG20. State: approved; not implemented.

**After.** BUG20 merged.

**Files and symbols.** `process/merger.py`: `merge_place`, the JSON branch
(`:520-529`).

**Confirm first.** The `if x.startswith("{")` branch has an inner `if` with
no `else`; `shapes[1]` is read after the loop.

**Steps.**
1. Tests (in `tests/test_merge_place_geometry.py`): `rec` a bare GeoJSON
   Polygon string, `merge` a POINT: the polygon is kept, as WKT (today
   IndexError or the wrong slot: record which on `main`). A GeoJSON
   Feature: its geometry. JSON with no geometry: treated as absent, with
   the existing warning.
2. `shape(geo["geometry"])` for a Feature, `shape(geo)` for a bare
   geometry, `shapes.append(None)` otherwise.

**Must stay identical.** FeatureCollection and WKT inputs: BUG20's pinned
cases.

**Docs.** None.

**Not verifiable locally.** Count of `defined_by` values starting `{` in
the recordcaches, by their `type`.

**Size.** 8 lines + tests.

## BUG27. Collector refusals: count first

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG27): different-from for 10+ years apart (count reported in the PR). State: approved; not implemented.

**After.** #699 on main. **Waits on.** Step 1 only is a task.

**Files and symbols.** `process/collector.py`: `should_process_record`
(`:39-80`), its call (`:179`). `log.py`: `event`.

**Confirm first.** `grep -n 'should_process_record' lux_pipeline/process/collector.py`.

**Steps (step 1).**
1. Test (`tests/test_collector_refusal.py`): a Person pair with births 1800
   and 1850: refused as today, and one event with `failure="date_refusal"`,
   the internal record's URI and the external one's; a pair within ten
   years: accepted, no event.
2. Emit the event at the call site when `okay` is False.

**Step 2 (not started).** If Rob chooses it:
`AssertionLog.write_different(a, b, asserter)`, a file named through
`WorkFiles`, `IdentityResolver.load_diff_pairs` reading it, the key
`reconcile_date_tolerance_years` in `config_schema.py`; tests in
`tests/test_identity.py`; measured by `day8.sh`'s identify comparison.
Written out after the count.

**Must stay identical.** Assertion files: `lux reconcile --source ycba
--no-finish` before and after, within the known noise.

**Docs.** None for step 1.

**Not verifiable locally.** One full reconcile on databox_dev; a script over
its events that looks each refused pair up in the idmap and counts those
sharing a YUID. That count goes to Rob.

**Size.** 5 lines + test.

## BUG28. DNB: the depiction label

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG28): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/dnb/mapper.py` (`:400-412`, `:357-361`).

**Confirm first.** `grep -n '\bpn\b' lux_pipeline/sources/dnb/mapper.py`:
bound only under `if "preferredName" in rec`.

**Steps.**
1. Tests (`tests/test_dnb_mapper.py`): an entity with `depiction` and no
   `preferredName`: maps, image labels "Digital Image of " and "Appearance
   of " with an empty name (today NameError). With a string
   `preferredName`: labels as today.
2. `name = getattr(top, "_label", "")`, used in both labels.

**Must stay identical.** Entities with a string `preferredName`. Where it
is not a string the label changes from its `repr` to `_label`: list those
in the PR.

**Docs.** None.

**Not verifiable locally.** Event count for dnb, `NameError`; mapping
comparison for dnb.

**Size.** 3 lines + tests.

## BUG29. DNB: `periodOfActivity`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG29): approved. State: approved; not implemented.

**After.** BUG28 merged.

**Files and symbols.** `sources/dnb/mapper.py` (`:68-94`).

**Confirm first.** `bs, es = doa.split("-")` inside a `try` whose `except`
is `pass`.

**Steps.**
1. Tests: "1800-1850": an Active with those dates, byte for byte as today.
   "1800": none, as today. "1800-1820-1850": none, record maps. A list
   `["1800-1850"]`: an Active from the first value (today: record what
   `main` does, and say so).
2. Take the first of a list; `parts = doa.split("-")`; proceed only when
   `len(parts) == 2`.

**Must stay identical.** Mapping comparison for dnb: zero diff expected;
any record that gains or loses an Active is listed in the PR.

**Docs.** None.

**Not verifiable locally.** The mapping comparison.

**Size.** 6 lines + tests.

## BUG30. Getty: `broader` by the class

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG30): approved. State: approved; not implemented.

**After.** BUG11 merged.

**Files and symbols.** `sources/getty/mapper.py`: `AatMapper.transform`
(`:314-335`).

**Confirm first.** `if rectype in ["Type", "Material", ...` follows a
`guess_type` taken when `rectype is None`.

**Steps.**
1. Tests: an AAT record with `part_of` mapped with `rectype=None`: has
   `broader` (none on `main`). With `rectype="Type"`: as today.
2. Test `topcls.__name__`.

**Must stay identical.** Records mapped with a rectype.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for aat run with
`rectype=None` (diff: `broader` added) and with the sample's own rectype
(zero diff).

**Size.** 1 line + tests.

## BUG31. Getty fetcher: None for a response it cannot use

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG31): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/getty/fetcher.py`: `fetch` (`:25-62`).

**Confirm first.** After `if type(data) == list:` there is no `else`; the
method falls to `return {"data": result, ...}` with `result` falsy.

**Steps.**
1. Tests (`tests/test_getty_fetcher.py`, a stub session as
   `tests/test_wof_fetcher.py` uses): the first fetch fails and the
   fallback returns 200 with a JSON object: `fetch` returns None (today
   `{"data": None, ...}`). The fallback returns a list with
   `isReplacedBy`: the replacement is fetched, as today.
2. `return None` after the `if`.

**Must stay identical.** Successful fetches and the replacement path.

**Docs.** None.

**Not verifiable locally.** Whether any aat/ulan/tgn datacache row has null
`data` (a count); if so, say how many and leave them for a refetch.

**Size.** 2 lines + tests.

## BUG32. Getty: Ulan and Tgn honour `do_common`'s None

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG32): drop nameless records. State: approved; not implemented.

**After.** BUG30 merged. **Waits on.** Drop or keep.

**Files and symbols.** `sources/getty/mapper.py`: `UlanMapper.transform`
(`:385`), `TgnMapper.transform` (`:516`), `do_common`'s returns
(`:206-221`).

**Confirm first.** `grep -n 'self.do_common' lux_pipeline/sources/getty/mapper.py`:
the result is used in `AatMapper` only. `do_common` returns `top` on
success.

**Steps.**
1. Tests: a ULAN record with no `identified_by`: None (today a record). A
   TGN record with only an Identifier: None. Records with a name: as today.
2. `if not self.do_common(rec, top): return None` in both.

**Must stay identical.** Records with names.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for ulan and tgn: the files
that vanish (expected none or few), listed.

**Size.** 4 lines + tests.

## BUG33. YPM: drop nameless names first

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG33): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/yale/ypm/mapper.py` (`:42-59`, `:85-86`).

**Confirm first.** `drop_without(data["identified_by"], "content")` is
after the Place block.

**Steps.**
1. Tests (as `tests/test_yale_unit_mapper.py`): a Place with a classified
   Name lacking `content` and one good name: maps, the nameless one gone
   (today KeyError). A Place with "[no locality data]" primary and an
   alternate: output as today, pinned.
2. Move the two lines above the Place block.

**Must stay identical.** Mapping comparison for ypm, zero diff.

**Docs.** None.

**Not verifiable locally.** Event count for ypm, `KeyError: 'content'`; the
mapping comparison.

**Size.** 2 lines moved + tests.

## BUG34. GBIF: missing rank or name

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG34): approved. State: approved; not implemented.

**After.** None.

**Files and symbols.** `sources/gbif/mapper.py`: `transform` (`:31-52`).

**Confirm first.** `data['rank'].lower()` and `names[0]` unguarded.

**Steps.**
1. Tests (`tests/test_gbif_mapper.py`): a taxon with no `rank`: maps, no
   rank classification (today KeyError). A taxon with no name fields: None
   (today IndexError). A full taxon: as today.
2. `data.get('rank', '').lower()`; `if not names: return None`.

**Must stay identical.** Mapping comparison for gbif, zero diff.

**Docs.** None.

**Not verifiable locally.** Event count for gbif, `KeyError: 'rank'` and
`IndexError`.

**Size.** 3 lines + tests.

## BUG35. GBIF's fetcher

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG35): (a): configure GBIFFetcher and make its calls work. State: approved; not implemented.

**After.** BUG34 merged. **Waits on.** (a) or (b).

**Files and symbols.** `sources/gbif/fetcher.py`; `sources/gbif/mapper.py`
(`:61-93` and the tables only those blocks use); pipeline-configs
`subs/sources_cache/gbif.json`.

**Confirm first.** `grep -rn 'GBIFFetcher' lux_pipeline tests docs ../pipeline-configs`:
named by no configuration.

**Steps for (b), recommended.** A test that a core taxon maps as today;
delete the fetcher module and the two blocks; `grep` that `altid_types` and
`lang_three_to_two` are unused before removing them.

**Steps for (a).** pipeline-configs PR setting `fetcherClass` to
`sources.gbif.fetcher.GBIFFetcher`, `lux config check`; re-indent the
fetcher with spaces; tests of the three-request fetch (stub session) and of
the two mapper blocks.

**Must stay identical.** (b): mapping comparison for gbif, zero diff.

**Docs.** None.

**Not verifiable locally.** (a): the fetch rate against api.gbif.org, and
twenty mapped records with descriptions for Rob to read.

**Size.** (b) -70 lines. (a) config + tests.

## BUG36. Pleiades `guess_type`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG36): approved. State: approved; not implemented.

**After.** None. Carried from code-problems-2026-12-09 (CP-2 and CP-3 in
`docs/reviews/outstanding.md`).

**Files and symbols.** `sources/pleiades/mapper.py`: `guess_type`
(`:10-15`), `transform` (`:204-213`).

**Confirm first.** `grep -n 'parse_concept\|guess_type' lux_pipeline/sources/pleiades/mapper.py`:
`parse_concept` called, not defined; `guess_type(record)`.
`grep -rn 'guess_type' lux_pipeline/process`: what its other callers pass
and expect; keep its return type for them.

**Steps.**
1. Tests (records as `tests/test_bne_bnf_pleiades_loaders.py` makes them):
   a place with `rectype=None`: maps as with `rectype="Place"` (today
   None). `rectype="Type"`: None and one event (today AttributeError).
   `rectype="Place"`: as today, pinned.
2. `rectype = self.guess_type(record["data"]).__name__`; the Type branch
   returns None with `event("maps", ..., failure="pleiades_types_unmapped")`.

**Must stay identical.** Mapping comparison for pleiades with the sample's
rectype, zero diff.

**Docs.** Remove CP-2, CP-3 and CA-0.18 from `docs/reviews/outstanding.md`
(the place types themselves stay unmapped: say so in the PR).

**Not verifiable locally.** Pleiades `maps` events in the last build;
datacache against recordcache size.

**Size.** 5 lines + tests.

## BUG37. The person-name fallback

> Rob, 2026-12-26 (see `bugs.md` BUG37): no change: the AI layer is wired in here later. State: no change.

No task: recommended "leave". If Rob chooses "delete": remove the fallback
loop in `Cleaner.process_names` (`final/mapper.py:262-273`), test
`self.llm_person_names is not None` before the lookup, a test that a Person
maps identically with the LMDB absent, merge comparison zero diff, remove
CP-1 and CA-0.14 from `docs/reviews/outstanding.md`.

## BUG38. VIAF fetcher: timeout and redirect loop

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG38): approved; in DUP-3.2 with the network items. State: waits on DUP-3.2.

**After.** Rob's VIAF decision. **Waits on.** Here, or inside DUP-3.2.

**Files and symbols.** `sources/oclc/fetcher.py`: `fetch` (`:10-65`).
`process/base/fetcher.py`: how the base passes `timeout=self.timeout`.

**Confirm first.** `grep -n 'session.get\|self.fetch(' lux_pipeline/sources/oclc/fetcher.py`:
no `timeout`; two recursive calls.

**Steps.**
1. Tests (`tests/test_viaf_fetcher.py`, stub session): the `get` is called
   with `timeout`. A redirects to B and B to A: None, two requests (today
   RecursionError). A `directto` record naming itself: None. A single
   redirect: the target's record, the networkmap entry as today.
2. Pass the timeout; a `seen` set as an optional argument of `fetch`,
   defaulting to None.

**Must stay identical.** Successful fetches and single redirects.

**Docs.** None.

**Not verifiable locally.** One live fetch of a known redirected VIAF id.

**Size.** 8 lines + tests.

## BUG39. Wikidata: `transform` does not change its row

> Rob, 2026-12-26 (see `bugs.md` BUG39): approved after the explanation. State: approved; not implemented.

**After.** BUG10 merged.

**Files and symbols.** `sources/wikidata/mapper.py`: `process_place`
(`:630-632`).

**Confirm first.** `broader = data.get("P361", [])` followed by
`broader.extend(`.

**Steps.**
1. Test: a Place row with `P361` `["Q1"]` and `P131` `["Q2"]` transformed
   twice from the same dict: the second record equals the first; the row's
   `P361` is still `["Q1"]` (today `["Q1", "Q2", "Q2"]` after two).
2. `broader = list(data.get("P361", [])) + list(data.get("P131", []))`.

**Must stay identical.** Mapping comparison for wikidata, zero diff.

**Docs.** None.

**Not verifiable locally.** The mapping comparison.

**Size.** 1 line + test.

## BUG40. Wikidata: a class with no handler

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG40): approved. State: approved; not implemented.

**After.** BUG39 merged.

**Files and symbols.** `sources/wikidata/mapper.py`: `transform`
(`:1056-1058`).

**Confirm first.** `fn = getattr(self, f"process_{typ}")` with no default.
List the `process_<class>` methods and the classes in
`configs.ok_record_types`; name in the PR any class with no method.

**Steps.**
1. Test: `transform` with a `rectype` that has no `process_` method: None
   and one event `failure="no_class_handler"` (today AttributeError). If
   every class in `ok_record_types` has a method, use a made-up name and
   say so.
2. `getattr(..., None)`; the event; `return None`.

**Must stay identical.** Mapping comparison for wikidata, zero diff.

**Docs.** None.

**Not verifiable locally.** Wikidata `maps` events with `AttributeError:
... process_` in the last build (expected none).

**Size.** 4 lines + test.

## BUG41. Wikidata: one rule for `q123`

> Approved by Rob, 2026-12-26 (see `bugs.md` BUG41): accept them. State: approved; not implemented.

**After.** BUG40 merged. **Waits on.** Accept or refuse.

**Files and symbols.** `sources/wikidata/fetcher.py`: `validate_identifier`,
`make_fetch_uri` (`:18-26`). `sources/wikidata/mapper.py`: `fix_identifier`
(`:52-55`). `process/base/acquirer.py`: the `validate_identifier` call
(`:139`; read only).

**Confirm first.** The three as described; `grep -rn 'fix_identifier\|validate_identifier' lux_pipeline`
for other callers.

**Steps.**
1. Tests (`tests/test_wikidata_ids.py` exists: add there):
   `validate_identifier("q42")` is True and `make_fetch_uri("q42")` ends
   `Q42` (accept), or `fix_identifier` and `make_fetch_uri` leave it and
   validation refuses (refuse). `"Q42"`, `"P31"`, `"Qx"`: as today.
2. `WdFetcher.canonical_identifier(identifier)`; the three use it.

**Must stay identical.** Upper-case ids: mapping comparison for wikidata,
zero diff.

**Docs.** None.

**Not verifiable locally.** Nothing counts refused ids today; say so.

**Size.** 8 lines + tests.

## BUG42. Wikidata `guess_type`: the doubled votes

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG42): remove the duplicates. Step 1's count goes in the PR. State: approved; not implemented.

**After.** The count. **Waits on.** Rob.

**Step 1: the count (a script, no package change).** Over the wikidata
mapping sample, call `guess_type` on each row as it is and with the second
`"P2046"` and `"P1566"` removed from the Place list (a subclass in the
script); list the items whose class differs, with both classes and the
label. The list goes to Rob.

**Step 2 (after Rob).** **Files and symbols.** `sources/wikidata/mapper.py`:
`guess_type`, the Place signal list (`:236-250`). **Confirm first.**
`grep -n '"P2046"\|"P1566"' lux_pipeline/sources/wikidata/mapper.py`: two
each. **Steps.** Either delete the two duplicates, with a test of an item
from the list that changes class; or add a comment saying the weight is
meant, with a test pinning one such item's class. **Must stay identical.**
"Keep": mapping comparison zero diff. "Remove": the diff is the listed
items.

**Docs.** None.

**Not verifiable locally.** Step 1; for "remove", a reconcile assertion
diff for a source whose references reach those items.

**Size.** 2 lines or a comment, + test.

## BUG43. WoF: the dead duplicate-point loop

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG43): (b). The loop is already gone (BUG21, #742); the removal goes in `simplify_ring`. State: approved; not implemented.

**After.** BUG13 merged. Not done if BUG21 is approved (it deletes the
loop). **Waits on.** (a) delete or (b) apply.

**Files and symbols.** `sources/wof/mapper.py` (`:216-224`).

**Confirm first.** The loop runs over `coords`, which is `[ring]` there.

**Steps for (a).** A test pinning the `defined_by` of a polygon with a
repeated point as it is today; delete the loop.

**Steps for (b).** A test that the repeated point is gone from
`defined_by`; run the loop over `rounded`.

**Must stay identical.** (a): mapping comparison for wof, zero diff. (b):
the diff is `defined_by` on polygons with consecutive equal points.

**Docs.** None.

**Not verifiable locally.** The mapping comparison.

**Size.** -9 lines, or 3 changed, + test.

## BUG44. WoF: integer coordinates

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG44). Done by BUG21 (#742). State: done.

**After.** BUG13 merged. Not done if BUG21 is approved.

**Files and symbols.** `sources/wof/mapper.py` (`:169`, `:177`, and the
`type(coords[0][1]) == float` at `:204`).

**Confirm first.** `grep -n '!= float\|== float' lux_pipeline/sources/wof/mapper.py`.

**Steps.**
1. Test: a Polygon whose ring is written with integers: a `POLYGON`
   `defined_by` (today the bounding box or a point). The same ring in
   floats: as today.
2. `isinstance(x, (int, float))` in the three tests (`bool` excluded is not
   needed: coordinates are never booleans).

**Must stay identical.** Mapping comparison for wof, zero diff expected.

**Docs.** None.

**Not verifiable locally.** The mapping comparison.

**Size.** 3 lines + test.

## BUG45. `get_wikidata_qid`

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG45). State: PR #748 open.

A duplicate of the structure fragment's M27, which has the task; nothing
is implemented under this number. For reference, the move takes the function from
`process/utils/mapper_utils.py` into `sources/fast/mapper.py` unchanged;
`grep -rnw get_wikidata_qid lux_pipeline tests docs` shows no other user;
no test (fast is unconfigured and cannot run); pipeline-configs: no change.

---

# Added at assembly (2026-12-25): BUG46 to BUG54

Lines are from `origin/main` at `2dba8fb9`. BUG46 to BUG53 change no record
that maps today, or are not to be started; each says which.

## BUG46. `lux validate --strict`: the message names both counts

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG46). State: PR #749 open.

**After.** None.

**Files and symbols.** `cli/validate.py`: `Validate.process` (`:57-68`),
`summary_lines`. `tests/test_validate_task.py` (`:238`, the `--strict`
case).

**Confirm first.** `grep -n "invalid record" lux_pipeline/cli/validate.py tests/test_validate_task.py`:
one raise, one test. The sum at `:65` adds `c["invalid"]` and
`c["unvalidatable"]`.

**Steps.**
1. Tests: a summary with 0 invalid and 3 unvalidatable under `--strict`
   raises with "3 with no schema" and without "invalid record"; 2 and 0:
   "2 invalid record(s)"; 2 and 3: both parts; without `--strict`: no
   raise. The existing case still matches "invalid record".
2. Build the message from the two counts, each part left out when zero.

**Must stay identical.** The exit status in every case; the summary table.

**Docs.** `docs/cli.md`: `lux validate`, if it quotes the message. Remove
CP-9 from `docs/reviews/outstanding.md`.

**Not verifiable locally.** Nothing.

**Size.** 5 lines + tests.

## BUG47. GeoNames and VIAF totals: not to be done alone

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG47). State: PR #750 open.

**After.** Not started: the recommendation is "don't" as its own PR. Folded
into STRUCT-D1 (`docs/reviews/outstanding.md`) or M22 when either edits these
constructors; VIAF's half waits on the VIAF decision.

**Files and symbols.** `sources/geonames/loader.py`: `GnLoader.__init__`
(`:86`). `sources/oclc/loader.py`: `ViafLoader.__init__` (`:42-43`).
`process/base/loader.py`: where `self.total` is read from `totalRecords`
(`:232`) and passed to `progress` (`:1282-1283`).

**Confirm first.** `grep -rn "self.total = [0-9]" lux_pipeline/sources`:
these two.

**Steps.** If Rob decides otherwise: a test that a `totalRecords` in the
source record wins for GeoNames (today it does not); `DEFAULT_TOTAL` class
attributes; `GnLoader` sets the default only when `self.total <= 0`.

**Must stay identical.** Every record and index row (the load comparison
is not needed: only `progress(total=...)` reads the value; say so in the
PR).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 4 lines + a test.

## BUG48. `validate_timespans`: no task here

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG48). State: PR #751 open.

A duplicate of the structure fragment's M28. Do M28's task. Nothing is
implemented under this number.

## BUG49. Getty: the statement's language is the first short code

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG49). State: PR #752, with BUG50 open.

**After.** BUG32 merged (same file, number order); before the structure
fragment's M10. Rob's answer after the count.

**Files and symbols.** `sources/getty/mapper.py`: the name's language pick
(`:70-77`) and the statement's (`:119-124`), both in `GettyMapper`.

**Confirm first.** `grep -n "len(l) < 4" -A2 lux_pipeline/sources/getty/mapper.py`:
two loops, one with `break`.

**Steps.**
1. The count first, no code: over the aat, ulan and tgn mapping samples,
   the statements whose `language[0]["_label"]` is a list with two or more
   entries shorter than four characters, and for each whether the first
   and the last map to different `process_langs` entries. Report it; stop
   if Rob's answer depends on it.
2. Tests (beside `tests/test_getty_future_dates.py`): a statement with
   `_label: ["fr", "en"]` gets the language of "fr" (today "en"); with a
   string `_label`, as today; a name with the same list, as today.
3. `break` after `lang = l` in the statement's loop.

**Must stay identical.** Names; statements whose `_label` is a string or
has one short code.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for aat, ulan, tgn: the
diff is `language` on the statements step 1 counted, nothing else.

**Size.** 1 line + tests.

## BUG50. Getty: `transform` does not change its row's `part_of`

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG50). State: PR #752, with BUG49 open.

**After.** BUG49 merged or refused (same file).

**Files and symbols.** `sources/getty/mapper.py`: `AatMapper.transform`
(`:330-336`), `TgnMapper.transform` (`:530-536`).

**Confirm first.** `grep -n "brdrs.extend" lux_pipeline/sources/getty/mapper.py`:
two sites. Nothing after either reads `rec["part_of"]`.

**Steps.**
1. Tests: map an AAT row and a TGN row whose `part_of` and `broader` are
   both lists; `copy.deepcopy` of the row before equals the row after
   (today `part_of` has grown); the mapped record is the same as on
   `main`; mapping the same dict twice gives the same record twice (today
   the second has `broader` doubled under `part_of`).
2. `brdrs = list(brdrs) + list(brdrs2)` at both sites.

**Must stay identical.** Every mapped record.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for aat and tgn: zero diff.

**Size.** 2 lines + tests.

## BUG51. BnF: the gender of this person

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG51). State: PR #753, with BUG52 open.

**After.** BUG18 merged (same method). Before the structure fragment's
M12.

**Files and symbols.** `sources/bnf/mapper.py`: `handle_person` (`:95`).

**Confirm first.** `grep -n "xpath('//" lux_pipeline/sources/bnf/mapper.py`:
this line (report any other).

**Steps.**
1. Tests (beside the BnF cases in
   `tests/test_bne_bnf_pleiades_loaders.py`, or a new
   `tests/test_bnf_mapper.py`): a document with two `rdf:Description`s,
   the first another person's with `foaf:gender` "female", the record's
   own with "male": male (today female). The record's own with none and
   another's with one: no gender (today the other's). One description:
   as today.
2. `./foaf:gender/text()`.

**Must stay identical.** Records whose document has one `foaf:gender`, on
the record's own description.

**Docs.** None.

**Not verifiable locally.** Mapping comparison for bnf: expected zero
diff; list any record whose gender changes.

**Size.** 1 line + tests.

## BUG52. BnF: an event for XML that does not parse

> Approved by Rob, 2027-01-01 (see `bugs.md` BUG52). State: PR #753, with BUG51 open.

**After.** BUG51 merged (same file).

**Files and symbols.** `sources/bnf/mapper.py`: `BnfXmlMapper.transform`
(`:219-230`). `process/base/mapper.py`: `parse_xml` (`:237-249`).
`log.py`: `event`. `sources/orcid/mapper.py:60` (the pattern: an
`event("maps", ...)` for XML that does not parse).

**Confirm first.** `parse_xml` raises for unparseable XML and returns None
for a document with no root of the mapper's kind. The `try` in
`transform` covers both the key reads and the parse.

**Steps.**
1. Tests: a record whose `xml` is `"<a"`: None and one `maps` event with
   `failure="unparseable_xml"` and the identifier (today no event). A
   record with no `xml` key: None and one event, `failure="no_xml"`. A
   document with no matching root: None, **no** event. A good record: as
   today.
2. Split the `try`: the key reads, then the parse; an event in each
   `except`; `except Exception`, not bare.

**Must stay identical.** Every mapped record (the same inputs give None).

**Docs.** None.

**Not verifiable locally.** The count of the two events in the next bnf
mapping run on databox_dev.

**Size.** 8 lines + tests.

## BUG53. The collector's repeat acquires: not to be done yet

**After.** Not started: the recommendation is "don't" until SEC43b's
measurement. Then, if Rob asks: P3 and SEC43a merged.

**Files and symbols.** `process/collector.py`: `Collector.collect`
(`:111-281`): the `continue`s at `:182`, `:187`, `:194`; the membership
tests at `:152` and `:237`; `done.append(uri)` at `:279`.

**Confirm first.** `grep -n "continue\|done" lux_pipeline/process/collector.py`.

**Steps.** For the measurement (added to SEC43b's throwaway patch, not
merged): per `collect` call, the number of `acquire` calls for a URI
already refused in that call. If Rob then asks for the fix: tests in
`tests/test_collector.py` (SEC43a adds the file) with a stub acquirer
counting calls: a record refused for its dates and named by two accepted
records is acquired once (today three times), and the equivalents the
record ends with are the same; then a `refused` set, added to at `:187`
and `:182`, tested with `done`.

**Must stay identical.** The equivalents every record ends with and their
order: reconcile assertion files for ycba against main's run-to-run
spread.

**Docs.** `docs/modules.md`: collector, one sentence, if done.

**Not verifiable locally.** The measurement; the assertion comparison.

**Size.** 6 lines + tests, if done.

## BUG54. One rule for the "merge by id" copies: not to be done yet

**After.** Not started. The structure fragment's P0b and P4b merged, then
the count; then Rob's rule.

**Files and symbols.** `process/merger.py`: after P4b,
`RecordMerger._merge_by_id` and its nine call sites.

**Confirm first.** P4b's docstring table matches the table in the
structure fragment's P4.

**Steps.**
1. The count, no merged code: a branch that sets every call site to one
   rule (a member is taken when it has a truthy `id` that is not the
   record's own and is not present), run through `mergecmp.py` against
   `main`. Report the records that differ, by class and property, with
   five examples of each.
2. If Rob then approves a rule: tests first in `tests/test_merge_golden.py`
   (P0a), one cluster per variant that changes, expected files updated by
   hand; then the arguments at the call sites the count showed.

**Must stay identical.** Every record with no id-less, empty-id or
self-referring member under these properties.

**Docs.** `docs/modules.md`: "`process/merger.py`", the rule.

**Not verifiable locally.** The count and the comparison (`mergecmp.py`).

**Size.** Half a day for the count; the fix is nine argument lists.
