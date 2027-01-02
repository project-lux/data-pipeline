# Bugs that change build output today (2026-12-25)

Proposals only. Nothing here is implemented, and nothing starts until Rob has
approved it. The one exception is BUG8 (STO-2), approved on 2026-12-25 and
**merged as PR #701**: it is done and says so. The tasks for implementing
agents are in the tasks fragment (`bugs-tasks.md`), with the same numbers.
The index of the whole assessment, with the register of items that appear in
two fragments, is `README.md` in this directory.

Every item from BUG1 to BUG45 is a **fix**, not a move: it changes records on
purpose (BUG46 to BUG54, added at assembly, are findings that change no
record or are not to be done yet; each says which). Each
says which records change, how many (an estimate, or how to count on
databox_dev), and how the change is measured. For a mapper fix the measure is
the mapping comparison (`~/lux/restore-test/mapcmp2.py`, 5,000 records per
source through `transform` + `post_mapping`, two code trees): **the diff must
contain only the intended change**. For a fix in merge or the final mapper
(`Cleaner`) the measure is the merge comparison, which does not exist yet: it
is item P0 of the structure fragment (`structure.md`), and the items here
that need it wait for it.

Each finding is its own item and its own PR, at Rob's request: nothing is
grouped. Where several items edit one file, the tasks fragment gives the
order; they are still approved one by one.

Paths are relative to `lux_pipeline/`. Line numbers are from `origin/main` at
`f3e9c633` (BUG46 to BUG54: at `2dba8fb9`) and will move. Every item was re-read at the code for this
document; what could only be settled on data says SUSPECTED.

## Summary

**Sources of the items.** The "bugs" lists of the sources review
(`struct-sources.md` §3.2 and its group reports A, B, C), the process review
(S1's label, S2, S3), the infrastructure review (STO-2), the issue triage
(#246, #394, #168, #170/#247, #162, #187), the Wikipedia review's F2, and the
open rows of the code-problems list of 2026-12-09 (now CP-1 to CP-3 and CP-9 of
`docs/reviews/outstanding.md`).

**What they are.** Five kinds:

1. A mapper writes the wrong value into every record of a kind (Getty
   `_label`; ROR equivalents; Wikidata Periods; the merger's "Sort Name"
   label; null metatype ids).
2. A mapper raises on a shape of input and the acquirer drops the record
   (`process/base/acquirer.py:186-199` logs a `maps` event and returns None).
3. A rule that removes data it should keep (YPM place hierarchies; a
   multipolygon; a BC timespan), or keeps what it should drop (empty arrays;
   BNE `closeMatch`).
4. A failure that is answered as "no such record" (the idmap after a failed
   PREPARE).
5. Code that cannot have run, or runs with no effect (Pleiades `guess_type`;
   the person-name fallback; GBIF's fetcher; WoF's duplicate-point loop): a
   decision more than a fix.

**Corrections to the reports** (found on re-reading):

- LC `deathPlace` (A7) is worse than "NameError": `lbl` is one local of
  `process_rwo`, so when a `birthPlace` was read first, a `deathPlace` with
  no label **reuses the birth place's label** and is reconciled to it (BUG9).
- WoF does not turn a multipolygon into a POINT (#168's wording): it empties
  `coords`, then uses the **bounding box** as a polygon when there is one,
  and a point only when there is none (BUG21).
- ROR's ISNI equivalents: `isni.org/isni` is in `other_external_matches`
  (pipeline-configs `system.json`), so a full ISNI URI survives `fix_links`
  even with no ISNI source configured (BUG3).
- BNE: `BneMapper.transform` returns None for any record without `@graph`,
  and `BneLoader` keys dump records by a top-level `id` / `@id` / `idBNE`. So
  it is SUSPECTED that not only the subject (materia) file but **every
  dump-loaded BNE record** maps to nothing (BUG7).
- `merge_place` has a second fault beside the multipolygon: a `defined_by`
  that is JSON but not a FeatureCollection appends nothing to `shapes`, and
  the next line indexes `shapes[1]` (BUG26).
- The code-problems list of 2026-12-09: two rows no longer hold (dropped
  when it was sorted). LC
  `post_process_json` (`lc/loader.py:196-200` now merges each property of
  `extAuths` with the record's own values, exact and close apart). The
  "prefer a cropped image" case mismatch (`final/mapper.py:93-95, 148-153`:
  names are now compared through `commons_name`, which lower-cases and
  unquotes both sides). Both dropped.

**Count.** 54 items: BUG1 to BUG45 as first written, and BUG46 to BUG54
added at assembly. 7 at priority 1, 17 at priority 2, 30 at priority 3. One
PR each (BUG7 may become two). No PR for: BUG8 (done, #701); BUG37 and BUG45
(recommended "leave"); BUG47, BUG53 and BUG54 (recommended "don't" or "not
yet"); BUG48 (a duplicate of M28). Several items here also
appear in another fragment and are implemented once. Kept here, with the
other marked a duplicate: BUG1 (IS1), BUG5 (IS2), BUG7 (IS10), BUG19 (IS6
and IS7), BUG20 and BUG21 (IS8), BUG27 (IS9b), BUG24 (M23), and BUG20 with
BUG26 (P6). Marked a duplicate here: BUG45 (of M27) and BUG48 (of M28). The register is in `README.md`. Order within BUG1 to
BUG45 is records affected × visibility.

| Id | Source / phase | What | Records that change | Pri |
|---|---|---|---|---|
| BUG1 | final mapper (#246) | null metatype id | records classified by a metatype with no YUID | 1 |
| BUG2 | Getty | `_label` never English | most AAT/ULAN/TGN records | 1 |
| BUG3 | ROR | equivalents not URIs | every record with an ISNI or Wikidata id | 1 |
| BUG4 | Wikidata | Periods lack the Period class | every Period | 1 |
| BUG5 | merge + final (#394) | YPM hierarchies dropped | YPM Places with a parent | 1 |
| BUG6 | BNE | closeMatch/seeAlso as equivalents | BNE records with either | 1 |
| BUG7 | BNE (#187) | dump records without `@graph` unmapped (SUSPECTED) | possibly most of BNE | 1 |
| BUG8 | idmap (STO-2) | None for every key after a failed PREPARE | none in a normal build | 2, **done (#701)** |
| BUG9 | LC | deathPlace takes the birth place's label | Persons with an unlabelled deathPlace | 2 |
| BUG10 | Wikidata | each image twice | Events/Periods with P18 | 2 |
| BUG11 | Getty | empty coordinates drop the Place | TGN places dropped today | 2 |
| BUG12 | WoF | `mps:` typo | records with only `mps:` coordinates | 2 |
| BUG13 | WoF | no geometry: IndexError | records with no shape and no point | 2 |
| BUG14 | GeoNames | `values()[0]` | features with no usual name | 2 |
| BUG15 | ORCID | "None Smith" | persons with one name part | 2 |
| BUG16 | BNE | Group has no handler | every BNE Group | 2 |
| BUG17 | BNE | places on the TimeSpan | Persons with a birth/death place | 2 |
| BUG18 | BnF | contentless Description | Persons/Groups with no note | 2 |
| BUG19 | final mapper (#170, #247) | empty arrays | records left with `[]` | 2 |
| BUG20 | merge (#168) | MULTIPOLYGON is "unknown" | Places with a multipolygon member | 2 |
| BUG21 | WoF (#168) | multipolygon becomes its box | WoF multi-part places | 2 |
| BUG22 | merge | "Sort Name" on the alternate type | every name demoted to alternate | 2 |
| BUG23 | VIAF | unbound `what` | clusters with another gender code | 2 |
| BUG24 | VIAF | load reads the Wikidata datacache | VIAF index rows and WKP equivalents | 2 |
| BUG25 | merge | BC timespan cannot win | BC Periods/Events with two members | 3 |
| BUG26 | merge | short `shapes` list | Places with non-FeatureCollection JSON | 3 |
| BUG27 | reconcile + identify (#162) | date refusal is per record | clusters joined through a third member | 3 |
| BUG28 | DNB | `pn` unbound | entities with a depiction and no name | 3 |
| BUG29 | DNB | `periodOfActivity` | entities with odd values | 3 |
| BUG30 | Getty | `broader` tested on the incoming rectype | AAT records mapped with no rectype | 3 |
| BUG31 | Getty | fetcher returns `{"data": None}` | failed fetches | 3 |
| BUG32 | Getty | Ulan/Tgn emit nameless records | nameless ULAN/TGN records | 3 |
| BUG33 | YPM | content read before the drop | Places with a nameless Name | 3 |
| BUG34 | GBIF | missing rank or name raises | such taxa | 3 |
| BUG35 | GBIF (config) | `GBIFFetcher` not configured | every taxon, if configured | 3 |
| BUG36 | Pleiades | `guess_type` classes vs strings | records mapped with no rectype | 3 |
| BUG37 | final mapper | person-name fallback unset | none today | 3 |
| BUG38 | VIAF | fetcher: no timeout, redirect loop | failed fetches | 3 |
| BUG39 | Wikidata | `P361` list mutated | none today (latent) | 3 |
| BUG40 | Wikidata | `getattr` crash path | none known | 3 |
| BUG41 | Wikidata | `q123` three ways | lower-case ids through `acquire` | 3 |
| BUG42 | Wikidata | doubled votes in `guess_type` | items typed by the vote | 3 |
| BUG43 | WoF | duplicate-point loop does nothing | none, or polygons with repeats | 3 |
| BUG44 | WoF | integer coordinates | SUSPECTED none | 3 |
| BUG45 | fast (dormant) | live API call in mapping | none (unconfigured) | 3 |
| BUG46 | `lux validate` | `--strict` message counts no-schema records as invalid | none (a message) | 3 |
| BUG47 | GeoNames, VIAF loaders | record totals set in code | none (the progress bar) | 3, **don't** |
| BUG48 | unit mappers (log) | a WARNING per record from `validate_timespans` | none (the log) | 3, duplicate of M28 |
| BUG49 | Getty | statement language: last short code, not the first | SUSPECTED none or few | 3 |
| BUG50 | Getty | `part_of` list of the row mutated | none today (latent) | 3 |
| BUG51 | BnF | gender read from the document root | SUSPECTED none | 3 |
| BUG52 | BnF | unparseable XML dropped with no event | none (events added) | 3 |
| BUG53 | reconcile (collector) | a refused record is acquired again | none expected (cost) | 3, **don't** yet |
| BUG54 | merge | by-id copies disagree on a member with no id | records with such members | 3, **not yet** |

---

## Priority 1

### BUG1. A metatype with no YUID is written with `"id": null` (#246) (priority 1)

> **Approved** (Rob, 2026-12-26), approved, **high priority**: option **(a)**, the AAT URI as the node's id with an event (the recommendation; IS1's drop-the-node is not taken); the missing metatypes added to the baseline once the event names them (pipeline-configs follow-up). State: approved; not implemented.

**Kept; IS1 (issues fragment) is its duplicate.** IS1 recommends (b), dropping the node; this item recommends (a). Rob chooses once, here.

**Now.** `sources/lux/final/mapper.py:689-712`, `Cleaner.check_for_metatypes`:

```python
mdy = self.idmap[md]
self.metatype_yuid_cache[md] = mdy
if not mdy in curr:
    data["classified_as"].append({"id": mdy, "type": "Type", "_label": "Metatype", ...
```

No check that `mdy` is a YUID. When the idmap has nothing for
`<aat uri>##quaType` (the metatype was never a referenced record in this
build), the node is written with `"id": null`: the issue's record exactly.

**Problem.** A classification with a null id in an exported record. The None
is cached per worker, so every later record with that metatype gets it too.
Consumers that follow `classified_as[*].id` break.

**Proposed.** In `Cleaner.check_for_metatypes`, when `mdy` is None, one of:
(a) **AAT fallback**: the AAT URI (`self.configs.split_qua(md)[0]`) as the
node's `id`, no `equivalent` block, and one `event("maps", ...,
failure="metatype_unidentified", value=md)` per metatype per worker;
(b) **skip**: no node, same event.

**Benefit.** No null ids. The event names the metatypes the build never
identified (they should be baseline terms, `lux reconcile --baseline`).

**Risk: L.** Final mapper (merge phase). Only records with a null metatype
id change. Count before: records with `"id": null` in the last export and
the distinct AAT ids on those nodes; expected a handful of metatypes, each
on many records. Measured with the merge comparison.

**Decision.** (a) or (b). With (a) the record still says what it is by a
resolvable id; a consumer that tests metatypes by YUID will not match it,
and for that consumer (b) is the same result. Recommend **(a)**. Also:
add the missing metatypes to the baseline once the event names them
(recommend yes, a pipeline-configs follow-up).

### BUG2. Getty `_label` is never the English preferred term (priority 1)

> **Approved** (Rob, 2026-12-26), approved, **high priority**. State: approved; not implemented.

**Now.** `sources/getty/mapper.py:177-183`, `do_common`:

```python
and nm.language[0].id == self.process_langs["en"]
```

`process_langs["en"]` is a `model.Language` object
(`process/base/mapper.py:36-42`); the left side is a URI string. Checked with
cromulent: `en.id == en` is `False`. Every record falls to `:201-205`, "No
primary english, just pick the first".

**Problem.** The `_label` of every AAT, ULAN and TGN record is its first name
in file order, whatever the language. `fix_links` copies it onto equivalents
(`process/base/mapper.py:311`); reference labels and logs show it.

**Proposed.** `== self.process_langs["en"].id`, in `do_common`, which the
three Getty mappers share.

**Benefit.** English labels where Getty has one.

**Risk: L.** Mapping only; names, equivalents and structure do not change.
Affected: every Getty record whose first name is not its English preferred
name; the count is the number of changed files in the aat, ulan and tgn
mapping samples. The diff must contain `_label` lines only.

**Decision.** Yes or no.

### BUG3. ROR's ISNI and Wikidata equivalents never reach a record (priority 1)

> **Approved** (Rob, 2026-12-26), approved, **high priority**, as recommended: yes to both (ROR's Wikidata and ISNI equivalents; ISNI as bare URIs through `other_external_matches` while ISNI is not a configured source). State: approved; not implemented.

**Now.** `sources/ror/mapper.py:89-95`:

```python
known_typs = {"ISNI": "isni", "Wikidata": "wd"}
...
top.equivalent = model.Group(ident=f"{known_typs[typ]}{a}")
```

The identifier is `isni0000 0001 ...` or `wdQ42`, not a URI. `fix_links`
keeps an equivalent only when `canonicalize` returns a URI
(`process/base/mapper.py:305-307`; `config.py:717-728` returns None for what
nothing matches). SUSPECTED on data: the v2 dump the mapper says it maps
(`:14-16`; `ror/downloader.py:13` names a `v2.15` file) writes the types in
lower case, so the branch is not entered at all.

**Problem.** ROR is in the build for these links. Without them a ROR record
joins a cluster only when the other side names ROR.

**Proposed.** In `RorMapper`: a class constant `EXTERNAL_ID_NAMESPACES =
{"isni": "http://isni.org/isni/", "wikidata":
"http://www.wikidata.org/entity/"}`, keyed on `ext["type"].lower()`; the ISNI
value with spaces removed (the form `oclc/mapper.py:34` uses).

**Benefit.** ROR records reconcile into existing Group clusters.

**Risk: M.** Mapping, then reconcile and identify: new sameAs assertions. A
wrong Wikidata id in ROR now joins two clusters. Count: records with an
`equivalent` in the ROR mapping sample, before (expected 0) and after. The
diff must contain added `equivalent` entries only; then a `lux reconcile
--source ror --no-finish` assertion diff.

**Decision.** Yes or no; and ISNI equivalents while ISNI is not a configured
source (kept as bare URIs through `other_external_matches`). Recommend yes
to both.

### BUG4. Wikidata Periods never get the Period classification (priority 1)

> **Approved** (Rob, 2026-12-26), approved, as recommended: full records only (a Period mapped as a reference does not get it). State: approved; not implemented.

**Now.** `sources/wikidata/mapper.py:977-980`:

```python
def process_period(self, data, top):
    ...
    self.process_period_record(data)
```

`process_period_record` (`process/base/mapper.py:142-217`) appends the AAT
Period type (300081446) to a serialised Linked Art dict. Here it is given
the raw Wikidata row: the classification lands on the datacache row's dict
and is lost. The other callers pass the JSON (`yale/ycba/mapper.py:98-99`,
`yale/library/mapper.py:181-182`).

**Problem.** A Wikidata Period has no Period classification, unlike a
unit's; and the row in memory is changed.

**Proposed.** In `WdMapper.transform`, after `data =
model.factory.toJSON(top)` (`:1060`): `if rectype == "Period" and not
reference: self.process_period_record(data)`. Delete the call in
`process_period`.

**Benefit.** Periods classified alike whatever their source.

**Risk: L.** Mapping. Every Wikidata Period gains one `classified_as` entry
(count from the wikidata recordcache by type). The method's timespan branch
should stay inert for Wikidata; the test pins that. The sample needs a
fixed list of Period Q-ids added; the diff must contain that one entry on
Periods and nothing else.

**Decision.** Yes or no; and whether a Period mapped as a reference (label
only) gets it too. Recommend full records only.

### BUG5. YPM place hierarchies are dropped (#394) (priority 1)

> **Approved** (Rob, 2026-12-26), approved, **high priority**, as recommended: keep both hierarchies; a key per source; the key also lifts the only-parent rule in `Cleaner`. State: approved; not implemented.

**Kept; IS2 (issues fragment) is its duplicate.**

**Now.** `process/merger.py:293-309`, `pre_merge_fixes`: "Trash part_of from
internal places if there's a part_of from an external": when any external
member of a Place cluster has `part_of`, every internal member's is deleted.
`sources/lux/final/mapper.py:864-890`: a Place's only parent is removed
unless the parent's cluster has a member whose URI contains `whosonfirst`,
`geonames`, `wikidata`, `getty`, `loc.gov` or `viaf`.

**Problem.** A YPM place that reconciled to TGN or GeoNames loses YPM's
hierarchy at merge; one with only a YPM parent loses it at the final mapper.
Rob asked for YPM's hierarchies to be kept (#394, 2026-11-12).

**Proposed.** An optional key on an internal source's record,
`trust_place_hierarchy` (bool, default false; catalogued in
`config_schema.py`; set in `ypm.json` by a pipeline-configs companion PR).
`Merger.pre_merge_fixes` keeps the `part_of` of a member whose source has
it. `Cleaner`'s only-parent rule is skipped when the record's cluster has a
member from such a source (from the record's `equivalent` URIs, with
`self.configs.split_uri`). Neither place is inside a `with timer.stage(...)`
block or a phase loop.

**Benefit.** YPM's hierarchies appear in LUX as YPM sends them.

**Risk: M.** Merge and final mapper, Places with a YPM member only. With
"keep both" a place can have two parents. Count: YPM Places with `part_of`;
of those, with an external member having `part_of`; with a single YPM-only
parent. Measured with the merge comparison over all YPM Places: `part_of`
additions only.

**Decision.** (1) Keep both hierarchies (the external `part_of` stays, YPM's
is added) or prefer YPM's (the external members' is deleted)? Recommend
**keep both**. (2) A key per source, or a rule for YPM alone? Recommend the
key. (3) Does the key also lift the only-parent rule? Recommend yes.

### BUG6. BNE: `closeMatch` and `seeAlso` become equivalents (priority 1, SUSPECTED on data)

> **Approved** (Rob, 2026-12-26), approved, as recommended: drop `closeMatch` and `seeAlso`; drop `P5024` until someone reads its definition. State: approved; not implemented.

**Now.** `sources/bne/mapper.py:76-81`, `handle_common`:

```python
close = rec.get('closeMatch',[])
...
        top.equivalent = topcls(ident=c)
```

and `handle_person` (`:149-165`) adds `P5024` and `seeAlso` to `sameAs` and
writes all three as `equivalent`.

**Problem.** closeMatch is not sameAs: the same mapping chained distinct
entities into one cluster in the 2026-12-07 build and was removed from bnf
and dnb (pipeline-configs #48; bnf fixed 2026-12-22). BNE was missed.
`seeAlso` is weaker still. Whether BNE records carry these keys is not
known here.

**Proposed.** `handle_common` and `handle_person` write `sameAs` only.

**Benefit.** No closeMatch chains from BNE.

**Risk: M.** Mapping, then reconcile and identify: fewer assertions. Count
first (BUG7's count covers it): BNE records with `closeMatch`, `seeAlso`,
`P5024`. The mapping diff must contain removed `equivalent` entries only;
then a `lux reconcile --source bne --no-finish` assertion diff.

**Decision.** Drop `closeMatch` and `seeAlso` (recommend yes, as for bnf and
dnb). `P5024`: datos.bne.es refused the reviewers' fetches, so its meaning
is not known; recommend dropping it until someone reads the definition.

### BUG7. BNE: dump records without `@graph` map to nothing (#187) (priority 1, SUSPECTED)

> **Approved** (Rob, 2026-12-26), approved, **low priority**, as recommended: run the count, then map the dump form. State: approved; not implemented.

**Kept; IS10a and IS10b (issues fragment) are its duplicates.** IS10 speaks of the subject file only; this item suspects every dump-loaded record.

**Now.** `sources/bne/mapper.py:102-106`:

```python
try:
    rec = record['data']['@graph'][0]
except:
    logger.debug(f"BNE record {record['identifier']} doesn't have @graph")
    return None
```

`BneLoader.extract_identifier` (`sources/bne/loader.py`) keys a dump record
by its top-level `id`, `@id` or `idBNE`. pipeline-configs `bne.json` loads
four zips (`entidad`, `geografico`, `persona`, `materia`).

**Problem.** A record keyed by a top-level `id` has, by that shape, no
`@graph`: it maps to None at debug level. If the dump records are of that
shape, the four zips are loaded and almost nothing of BNE is built except
records fetched one by one as `.jsonld`. The subject (materia) file is a
flat dict per the issue's sample and certainly has no `@graph`; nothing in
the mapper reads its fields (`idBNE`, `encabezamiento_materia`).

**Proposed.** Two steps. (1) A count on databox_dev, no code: BNE datacache
records with and without `@graph`; the top-level keys of five without; the
recordcache size against the datacache size; `closeMatch`/`seeAlso`/`P5024`
counts for BUG6; records by `@type` for BUG16. (2) By what it shows: the
silent return becomes `event("maps", ..., failure="no_graph")` in any case;
if dump records lack `@graph`, `transform` maps the dump form, and the
materia form gets its own `handle_` method (label from
`encabezamiento_materia`, alternates and equivalents from the fields the
count shows). The second part is written as its own PR from the five
records.

**Benefit.** Either BNE is shown to map, or it starts to.

**Risk: M.** Mapping: possibly a large number of new BNE records, with their
equivalents, into reconcile. BUG6 goes first so they arrive without
closeMatch.

**Decision.** Run the count (recommend yes). Then: map the dump form
(recommended), or make BNE a fetched-only source and remove the zips from
`bne.json`.

---

## Priority 2

### BUG8. After one failed PREPARE the idmap answers None for every key (priority 2)

**Done: approved 2026-12-25 and merged as PR #701.** From the infrastructure
review (STO-2). `storage/idmap/postgres.py`: `_prepare` (`:240-262`) logs "callers
fall back to plain SQL" and leaves `self._stmt[name]` unset; `_run`
(`:263-267`) always reads `self._stmt[name]` and raises KeyError; `_db_get`
(`:376-388`) catches every exception and returns None. The fix was the
fallback the comment promises, and `_db_get` no longer swallowing the
KeyError (the lines above are as they were before #701). No task is written
here. Listed because it is the one way a build
could give wrong output and still finish; `grep -c "could not prepare"` over
past build logs (expected zero) is worth one look.

**Decision.** None left: approved 2026-12-25, merged as PR #701.

### BUG9. LC: a deathPlace with no label takes the birth place's (priority 2)

> **Approved** (Rob, 2026-12-26), approved, **high priority**. Goes before the structure fragment's M6, so M6 stays a byte-identical move. State: approved; not implemented.

**Now.** `sources/lc/mapper.py`, `process_rwo`. The birthPlace block ends its
label lookup with `else: lbl = ""` (`:647-648`). The deathPlace copy
(`:711-719`) does not:

```python
if "madsrdf:authoritativeLabel" in bp:
    lbl = bp["madsrdf:authoritativeLabel"]
elif "rdfs:label" in bp:
    lbl = bp["rdfs:label"]
if type(lbl) == list:
```

`lbl` is one local of the method. `dpid` (`:708`) and `bpid` (`:640`) are
bound only when the node is a dict.

**Problem.** With no birthPlace before it: NameError, the record is dropped.
With one: `lbl` still holds the birth place's label, so `txt` is the birth
place's name and, when the death node is blank, `dpid =
self.build_recs_and_reconcile(txt, "Place")` (`:726-727`): the person's
death place becomes their birth place.

**Proposed.** `lbl = ""` and `dpid = ""` at the top of the deathPlace block,
`bpid = ""` at the top of the birthPlace block.

**Benefit.** No invented death place; no dropped record.

**Risk: L.** Mapping (lcnaf). Persons with a labelled birthPlace and an
unlabelled deathPlace lose a death place; records dropped with `NameError:
lbl` appear. Count: `maps` events for lcnaf with that error; and in the
lcnaf mapping sample, Persons whose `died.took_place_at` equals
`born.took_place_at` before and not after.

**Decision.** Yes or no. The structure fragment's M6 turns the two blocks
into one method; this goes first so that M6 is a byte-identical move.

### BUG10. Wikidata Events and Periods get each image twice (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/wikidata/mapper.py`: `process_event` (`:960`) and
`process_period` (`:978`) call `self.process_imageref(data, top)` and then
`self.process_activity(data, top)`, which calls it again (`:1022`).

**Problem.** Each P18 image on an Event or Period is two `representation`
entries; nothing later removes the copy at mapping.

**Proposed.** Delete the calls at `:960` and `:978`; `process_activity`
keeps its own, so an Activity is unchanged.

**Benefit.** One image, once.

**Risk: L.** Mapping. Events and Periods with P18 (count from the wikidata
recordcache). The diff: one `representation` entry fewer per image on those
classes, nothing else.

**Decision.** Yes or no.

### BUG11. Getty: empty coordinates drop the Place (priority 2)

> **Approved** (Rob, 2026-12-26), approved, **high priority**. State: approved; not implemented.

**Now.** `sources/getty/mapper.py:192-200`:

```python
if coords:
    ...
    lng, lat = coords.split(",")
top.defined_by = f"POINT ( {lng} {lat} )"
```

The last line is outside the `if`.

**Problem.** A `crm:E47_Spatial_Coordinates` whose value strips to `""`
raises `UnboundLocalError`; the acquirer drops the Place.

**Proposed.** Indent the line under `if coords:`.

**Benefit.** The place is kept, without coordinates.

**Risk: L.** Mapping (tgn). Only records dropped today change. Count: `maps`
events for tgn with `UnboundLocalError`.

**Decision.** Yes or no.

### BUG12. WoF: `mps:longitude` is paired with `lbl:latitude` (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/wof/mapper.py:158-159`:

```python
if "mps:latitude" in props and not point:
    point = [props["mps:longitude"], props["lbl:latitude"]]
```

Reached only when `lbl:latitude` is absent.

**Problem.** KeyError every time the branch runs; the record is dropped.

**Proposed.** `props["mps:latitude"]`.

**Benefit.** Records with only `mps:` coordinates map.

**Risk: L.** Mapping (wof). Only records dropped today change. Count: wof
`maps` events with `KeyError: 'lbl:latitude'`.

**Decision.** Yes or no.

### BUG13. WoF: a record with no shape and no point raises (priority 2)

> **Approved** (Rob, 2026-12-26), approved: keep such a record without geometry (the recommendation). State: approved; not implemented.

**Now.** `sources/wof/mapper.py:254-258`:

```python
if coords:
    ...
else:
    top.defined_by = f"POINT ({point[0]} {point[1]} )"
```

`point` is `[]` when none of the three coordinate pairs is present.

**Problem.** IndexError; the record is dropped for lacking a geometry.

**Proposed.** `elif point:`; with neither, no `defined_by`.

**Benefit.** A place with a name and a hierarchy is kept.

**Risk: L.** Mapping (wof). Records dropped today appear, without
`defined_by`. Count: wof `maps` events with `IndexError`.

**Decision.** Keep such a record without geometry (recommended), or return
None on purpose (same output as today, without the exception)?

### BUG14. GeoNames: the name fallback raises TypeError (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/geonames/mapper.py:119-124`:

```python
elif pnames:
    name = pnames.values()[0]
elif anames:
    name = anames.values()[0][0]
```

**Problem.** `dict_values` is not subscriptable: a fetched feature with no
`gn:name`, no English name and no untagged official name is dropped.

**Proposed.** `next(iter(pnames.values()))`, `next(iter(anames.values()))[0]`.

**Benefit.** Such features map, labelled by a name they have.

**Risk: L.** Mapping (geonames, the RDF path). Count: geonames `maps` events
with `TypeError: 'dict_values'`.

**Decision.** Yes or no.

### BUG15. ORCID: a missing name part is written as "None" (priority 2)

> **Approved** (Rob, 2026-12-26), approved, **high priority**: a person with one name part is kept under that part (the recommendation). State: approved; not implemented.

**Now.** `sources/orcid/mapper.py:128-134`:

```python
if name is None:
    name = f"{firstname} {famname}".strip()
if not name:
    return None
```

`get_text` returns None for a missing element (`:65-70`).

**Problem.** A person with no credit name and one part missing is labelled
"None Smith"; with both missing, "None None", which is truthy and passes
the test below. Visible in LUX, and a wrong name for reconcile.

**Proposed.** `name = " ".join(p for p in (firstname, famname) if p)`.

**Benefit.** No invented names; a nameless record is dropped as intended.

**Risk: L.** Mapping (orcid). Count: ORCID records whose `_label` starts
`None ` or ends ` None`. The diff: `_label` and the primary name on those;
"None None" records gone.

**Decision.** A person with one name part only: kept under that part
(recommended), or dropped?

### BUG16. BNE: a Group has no handler (priority 2)

> **Approved** (Rob, 2026-12-26), approved: handle Groups (the recommendation). State: approved; not implemented.

**Now.** `sources/bne/mapper.py`: `guess_type` returns `model.Group` for
`C1006` (`:25-27`); `transform` does `fn = getattr(self,
f"handle_{rectype.lower()}", None)` (`:119-121`) and there is no
`handle_group`.

**Problem.** Every BNE corporate body is written as a Group with an id and
nothing else: no name, no equivalents.

**Proposed.** `handle_group` that calls `handle_common` (names and `sameAs`,
as Place and Type do).

**Benefit.** BNE corporate bodies can reconcile.

**Risk: L.** Mapping (bne). Every BNE Group gains `identified_by`, `_label`
and `equivalent` (count: BUG7's count by `@type`). After BUG6, so the
equivalents are `sameAs` only.

**Decision.** Handle Groups (recommended), or return None for them?

### BUG17. BNE: birth and death places are put on the TimeSpan (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/bne/mapper.py:182-184` and `:201-203`:

```python
ts.identified_by = vocab.DisplayName(content=dob)
if pob:
    ts.took_place_at = model.Place(label=pob)
```

`ts` is a `model.TimeSpan`. Checked: cromulent, with validation off, writes
`{"type": "TimeSpan", "took_place_at": {...}}`. `dob` can be a two-element
list (`:173-176`); `dod` is `""` when the death came from `d` (`:193-194`).

**Problem.** A place on a TimeSpan is not Linked Art; no consumer reads it.
A display name whose content is a list or an empty string.

**Proposed.** `birth.took_place_at`, `death.took_place_at`; the display name
is the string parsed (`b` or `dob`; `d` or `dod`) and is not written when
empty.

**Benefit.** BNE birth and death places are where every other source puts
them.

**Risk: L.** Mapping (bne). Persons with `P50119` or `P50118`, or a
two-part `P5010`. The diff: `took_place_at` moves up one level; display
name content becomes a string.

**Decision.** Yes or no.

### BUG18. BnF: a Description with no content (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/bnf/mapper.py:89-93` (`handle_person`) and `:147-153`
(`handle_group`):

```python
notes = me.xpath('./rdagroup2elements:biographicalInformation/text()',namespaces=nss)
if len(notes) >= 1:
    notes = self.to_plain_string(notes[0])
top.referred_to_by = vocab.Description(content=notes)
```

**Problem.** With no note, `notes` is `[]`: every such Person and Group gets
a Description statement with no content.

**Proposed.** `if notes:` around the assignment, in both.

**Benefit.** No empty statements.

**Risk: L.** Mapping (bnf). Count: BnF records with a `referred_to_by` entry
lacking `content`. The diff: that entry removed.

**Decision.** Yes or no.

### BUG19. Empty arrays left in records (#170, #247) (priority 2)

> **Approved** (Rob, 2026-12-26), approved, **high priority**: the sweep only (the recommendation); a name left with no classification does not get the alternate-name one. State: approved; not implemented.

**Kept; IS6 (issues fragment) is its duplicate, and IS7 (#170) is closed by this item's PR.**

**Now.** `Cleaner` removes entries and leaves the key:
`final/mapper.py:553-562` (a losing sort name loses its Sort Name
classification; nothing deletes an emptied list); `:851-859`
(self-references removed from `broader`, `part_of`, `member_of`);
`:864-890` (a Place's only parent removed). There is no sweep in the final
mapper, the merger or `post_mapping`.

**Problem.** `"classified_as": []`, `"part_of": []` in exported records:
what #170 saw as names losing their classifications, and what #247 asks to
end.

**Proposed.** One method on `Cleaner`, `drop_empty(data)`: walk dicts and
lists, delete a key whose value is `[]` or `{}`; never `""`, `0` or
`False`. Called last in `transform`, before `apply_record_fixes`. Not a
base-class method.

**Benefit.** One rule for consumers: a key that is present has a value.

**Risk: M.** Final mapper, every class: absence instead of `[]`. The QLever
mapper is said by the triage to read with `data.get(..., [])`; the task
greps for direct indexing first. The MarkLogic export is not adapted.
Count: records matching `: []` or `: {}` in the last export, by key.
Measured with the merge comparison: removed empty keys only.

**Decision.** Yes or no; and whether a name left with no classification
should get the alternate-name one (what #170 expected). Recommend the sweep
only.

### BUG20. `merge_place`: a MULTIPOLYGON is "unknown" (#168) (priority 2)

> **Approved** (Rob, 2026-12-26), approved. P6 (structure) is therefore closed by it, as the duplicates register says; BUG26 may ride in the same PR. State: approved; not implemented.

**Kept; IS8 (issues fragment) is the duplicate of this item and BUG21 together. P6 (structure fragment) is closed by this item if it is approved.**

**Now.** `process/merger.py:531-540`:

```python
elif x.startswith("POINT") or x.startswith("POLYGON"):
    ...
else:
    logger.warning(f"Unknown place.defined_by value: {x}")
    shapes.append(None)
```

Polygons are compared by `len(shapes[0].exterior.coords)` (`:563-564`).

**Problem.** `MULTIPOLYGON (...)` (what `pleiades/mapper.py:30-37` writes)
is treated as absent: in a cluster it loses to any other shape, a point
included. A MultiPolygon has no `exterior`.

**Proposed.** In `Merger.merge_place`: parse any WKT with `wkt.loads`; rank
by kind (an area over a point), then by vertex count through one helper for
Polygon and MultiPolygon. Every existing POINT/POLYGON outcome is kept.
`merge_place` is called from the merge loop; the loop is not edited.

**Benefit.** A multi-part outline survives the merge.

**Risk: M.** Merge: Places with two different geometries, one a
multipolygon. Today only Pleiades writes one (count: Place clusters with
such a member). Measured with the merge comparison. The structure
fragment's P6 extracts this choice into methods; whichever goes second
rebases.

**Decision.** Yes or no.

### BUG21. WoF: a real multipolygon becomes its bounding box (#168) (priority 2)

> **Approved** (Rob, 2026-12-26), approved: a real multipolygon is kept in the export. The five rendered examples still go in the PR body. State: approved; not implemented.

**Kept; with BUG20, IS8 (issues fragment) is its duplicate.**

**Now.** `sources/wof/mapper.py:164-171`:

```python
if len(coords[0]) != 2 or type(coords[0][0]) != float:
    # A real multipolygon :( Just use bounding box for now
    coords = []
```

then `:234-252` builds a polygon from `bbox`, or `:258` a point when there
is none.

**Problem.** Countries and island states with several parts (the issue's
Russia) are a rectangle on the map.

**Proposed.** In `WofMapper.transform`: a real multipolygon becomes
`MultiPolygon(...).wkt`, each part simplified and rounded as a polygon is
today, parts below the "so small as to be a point" area dropped; the
bounding box is the fallback when nothing is left.

**Benefit.** Real outlines for multi-part places.

**Risk: M.** Mapping (wof), larger `defined_by` strings in the export.
After BUG20: until then the new shape is discarded in any cluster with a
second geometry. Not verified: that the QLever mapper
(`sources/lux/qlever/mapper.py:680`) and the frontend's map accept
`MULTIPOLYGON`. Count: WoF records whose geometry is a MultiPolygon that
does not collapse to one ring. The diff: `defined_by` on those.

**Decision.** Is a multipolygon wanted in the export, given its size?
Recommend deciding after five rendered examples.

### BUG22. The alternate-name type is labelled "Sort Name" (priority 2)

> **Approved** (Rob, 2026-12-26), approved, **low priority**. State: approved; not implemented.

**Now.** `process/merger.py:1095-1098`, in `merge_common`:

```python
alternateType = {
    "id": alternateName,
    "type": "Type",
    "_label": "Sort Name",
```

Appended at `:1179` when a second primary name is demoted to alternate.

**Problem.** The id is right; the label beside it says the opposite.

**Proposed.** `"_label": "Alternate Name"`.

**Benefit.** The label tells the truth.

**Risk: L.** Merge output, one string; not in a `with timer.stage` block.
Not verified: whether `Cleaner` rewrites this `_label` later. Count: in the
last export, classifications with the alternate-name YUID and `_label`
"Sort Name" (zero means it is rewritten and only the merged cache changes).
Measured with the merge comparison. The structure fragment's P4 moves these
dicts; this goes first.

**Decision.** Yes or no.

### BUG23. VIAF: an unknown gender code drops the cluster (priority 2)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/oclc/mapper.py:242-243`:

```python
elif not g in ["u", "x"]:
    logger.debug(f"Unknown gender: {g} in {what}")
```

`what` is bound nowhere in `transform` (grep: this line only).

**Problem.** Any `viaf:gender` other than a, b, u, x is NameError: the
record is dropped by what was meant as a debug line.

**Proposed.** `record['identifier']`.

**Benefit.** The cluster maps.

**Risk: L.** Mapping (viaf). Count: viaf `maps` events with `NameError`.

**Decision.** Yes or no. VIAF's place in the build is an open decision of
Rob's; this is one line and does not depend on it, but can wait with the
rest.

### BUG24. VIAF's load and mapping depend on the Wikidata datacache (priority 2)

> **Approved** (Rob, 2026-12-26), approved, option **(b)** (the recommendation): `lux load --source viaf` refuses when the Wikidata datacache is empty; the network is off during the load; the order is in `docs/rebuild.md`; the Wikidata mapper is looked up on first use. One PR, closing M23. Rob's choice settles this item's part of the VIAF question. State: approved; not implemented.

**Kept; M23 (structure fragment) is its duplicate.**

**Now.** `sources/oclc/loader.py:55, 89` and `oclc/mapper.py:184-186`:

```python
if which == "WKP":
    wdeq = wdm.get_reference(val)
    if wdeq is not None and wdeq.type == rec.type:
        rec.equivalent = wdeq
```

`get_reference` is the Wikidata acquirer: a datacache SELECT per cluster
with a WKP link, and a network fetch when the item is missing and the
network is allowed. `ViafMapper.__init__:84` reads
`config["all_configs"].external["wikidata"]`.

**Problem.** VIAF's index rows and equivalents differ by whether Wikidata
was loaded before VIAF, and by what was in its datacache that day: the same
dump gives different output. A Postgres round trip, or an HTTP request,
per cluster inside a 14M-line load. A configuration without a `wikidata`
source cannot instantiate the VIAF mapper.

**Proposed.** One of: (a) index and map the WKP link unconditionally and
let the reconciler's own class check filter it
(`process/base/reconciler.py:315-325` compares types on a hit); (b) keep
the check as an explicit input: `lux load --source viaf` refuses when the
wikidata datacache is empty, the network is off during the load, and the
order is written in `docs/rebuild.md`. In both, the wikidata mapper is
looked up on first use, not in `__init__`.

**Benefit.** The VIAF load is a function of the VIAF dump (a), or of two
named inputs (b).

**Risk: M** for (a): more WKP index rows and unchecked WKP equivalents;
measured by `loadcmp2.py` on the index rows and a reconcile assertion diff.
**L** for (b): output identical when Wikidata is loaded first, as it is in
a build.

**Decision.** (a) or (b). Recommend **(b)**: it changes no record and makes
the dependency visible. Waits on Rob's VIAF decision. The structure
fragment's M23 is this same change, written there as option (b); it is
marked a duplicate of this item, and one PR is made, from this item's task.

---

## Priority 3

### BUG25. `merge_activity`: a BC timespan from a later member can never win (priority 3)

> **Approved** (Rob, 2026-12-26), approved: fix (the recommendation). State: approved; not implemented.

**Now.** `process/merger.py:940-978`. The base record's dates have a leading
`-` stripped before `strptime` (`:944-951`, setting `rb_bc`/`re_bc`, which
nothing reads); the merging record's do not (`:964-968`). `mdelta` is then
None and `if mdelta and mdelta < rdelta` (`:977`) is never true.

**Problem.** "Use most specific dates" does not hold for BC dates. With the
sign stripped, a span from -0100 to 0100 measures as zero (the FIXME at
`:941` says as much).

**Proposed.** One width calculation from signed years, used for both sides.

**Benefit.** The same rule for every member.

**Risk: M.** Merge: classes routed to `merge_activity` whose members
disagree on a BC timespan, mostly Periods. Count: such clusters (expected
small, not measured). Measured with the merge comparison. After the
structure fragment's P5, which extracts the choice byte-identically and
pins today's cases.

**Decision.** Fix (recommended), or keep the asymmetry.

### BUG26. `merge_place`: JSON that is not a FeatureCollection leaves `shapes` short (priority 3)

> **Approved** (Rob, 2026-12-26), approved; may ride in BUG20's PR. State: approved; not implemented.

**Kept; the structure fragment's P6 names the same fault and keeps it in its move.**

**Now.** `process/merger.py:520-529`:

```python
if x.startswith("{") and x.endswith("}"):
    geo = json.loads(x)
    if "type" in geo and geo["type"] == "FeatureCollection" and "features" in geo:
        ...
        shapes.append(shape(ftr["geometry"]))
```

No `else`. Then `:542-543` read `shapes[0]` and `shapes[1]`.

**Problem.** A bare GeoJSON geometry or Feature appends nothing: IndexError,
or (when it is the first of the two) the other record's shape is taken for
this one's. SUSPECTED on data: no mapper read here writes such a value, so
it may never occur.

**Proposed.** `shape(geo["geometry"])` for a Feature, `shape(geo)` for a
bare geometry, `None` with the existing warning otherwise: one entry per
input, always.

**Benefit.** No IndexError in merge from a unit's geometry.

**Risk: L.** Merge. Count: `defined_by` values starting `{` in the
recordcaches, by `type`. If none is other than FeatureCollection, the fix
is defensive and changes nothing.

**Decision.** Yes or no; may ride in BUG20's PR if both are approved (same
ten lines), but approved separately.

### BUG27. A collector date refusal does not constrain the cluster (#162's remainder) (priority 3)

> **Approved** (Rob, 2026-12-26), approved, step 2 chosen: a collector date refusal (dates 10+ years apart) becomes a **different-from assertion** for the two URIs (`AssertionLog.write_different`, read by `IdentityResolver.load_diff_pairs`), with `reconcile_date_tolerance_years` (default 10) as the optional key. Step 1's event and count are still made, in the same PR, and the count of clusters that split is reported in the PR body before merge (risk H: identify output). State: approved; not implemented.

**Kept; IS9b (issues fragment) is its duplicate.** IS9 recommends "yes for dates" after the measurement; this item gives no recommendation before the count.

**Now.** `process/collector.py:21-60`: `should_process_record` refuses an
external record as an equivalent of an internal one when their birth, death
or formation years are more than ten apart (`:31`). identify refuses a
union only for a pair in the pairs store's `diffs`
(`identity_resolver.py`, `load_diff_pairs`, `_constrained_union`).

**Problem.** When both records also name a third (the same ULAN), they are
joined through it. The rule written to keep two people apart does not.

**Proposed.** Step 1, no behaviour change: an `event` per refusal, one
reconcile run, and a count of refused pairs that share a YUID. Step 2, if
Rob wants it: a refusal becomes a different-from assertion
(`AssertionLog.write_different`, a file named through `WorkFiles`,
`IdentityResolver.load_diff_pairs` reading it), and the ten years an
optional key `reconcile_date_tolerance_years`.

**Benefit.** The count says whether the rule matters; step 2 makes a
refusal mean what it says.

**Risk: L** for step 1. **H** for step 2: identify output, clusters split;
a wrong date in one source splits a correct cluster.

**Decision.** Step 1 (recommend yes). Then: different-from assertions,
leave it, or remove the date rule. No recommendation before the count.

### BUG28. DNB: the depiction label reads `pn` before it is bound (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/dnb/mapper.py:409-410`:

```python
do = vocab.DigitalImage(label=f"Digital Image of {pn}")
vi = model.VisualItem(label=f"Appearance of {pn}")
```

`pn` is set only under `if "preferredName" in rec` (`:357-358`).

**Problem.** An entity with a `depiction` and no `preferredName` is
NameError and dropped. Also, when `preferredName` is not a string, the label
holds its `repr`.

**Proposed.** `getattr(top, "_label", "")` for both labels.

**Benefit.** No drop; a label that is a name.

**Risk: L.** Mapping (dnb). Count: dnb `maps` events with `NameError`. The
diff may also show label changes where `preferredName` was not a string;
say so.

**Decision.** Yes or no.

### BUG29. DNB: `periodOfActivity` works by accident (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/dnb/mapper.py:70-80`:

```python
if "-" in doa[1:]:
    try:
        bs, es = doa.split("-")
    except:
        pass
    try:
        b, be = make_datetime(bs)
    except:
        b = None
```

**Problem.** With three parts `bs` is unbound and the next bare `except`
hides the NameError. A list value makes `doa.split` an AttributeError
inside the `try`, also hidden; a non-sliceable value raises at the `if`
and the record is dropped. SUSPECTED on data.

**Proposed.** Take the first value of a list; split only when it gives
exactly two parts; no reliance on the unbound name.

**Benefit.** The code does what it reads as doing.

**Risk: L.** Mapping (dnb). Expected zero diff in the sample; if any record
gains or loses an Active, list them.

**Decision.** Yes or no.

### BUG30. Getty: `broader` is tested on the incoming `rectype` (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/getty/mapper.py:318-329`:

```python
if rectype is None or rectype == "Type":
    topcls = self.guess_type(rec)
...
if rectype in ["Type", "Material", "Language", "Currency", "MeasurementUnit"]:
```

**Problem.** With `rectype` None the class is guessed but the test fails:
the AAT record gets no `broader`. `UlanMapper` and `TgnMapper` test
`topcls`. Rare: Getty JSON-LD carries `type`, which the acquirer uses.

**Proposed.** Test `topcls.__name__`.

**Benefit.** The hierarchy does not depend on how the record was reached.

**Risk: L.** Mapping (aat). AAT records mapped with no rectype gain
`broader`. Count: the diff of the aat sample run with `rectype=None`.

**Decision.** Yes or no.

### BUG31. Getty fetcher: a 200 that is not a list returns `{"data": None}` (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/getty/fetcher.py:45-62`: after the fallback request, the
method returns inside `if type(data) == list:`; a dict response falls to
`return {"data": result, "identifier": identifier, "source": self.name}`
with `result` None.

**Problem.** The acquirer then maps it: `rec["data"]["type"]` is TypeError,
logged as a failed mapping of a record that was never fetched; and a
`{"data": None}` row may be stored in the datacache (not verified).

**Proposed.** `return None` when the response is not a list.

**Benefit.** A failed fetch is a failed fetch.

**Risk: L.** Fetch path only. No mapped record changes.

**Decision.** Yes or no.

### BUG32. Getty: Ulan and Tgn mappers emit nameless records (priority 3)

> **Approved** (Rob, 2026-12-26), approved: drop them (the recommendation). State: approved; not implemented.

**Now.** `sources/getty/mapper.py:385` and `:516`: `self.do_common(rec,
top)` with the result ignored. `do_common` returns None when the record has
no names (`:206-213`); `AatMapper` honours it (`:324-326`).

**Problem.** A nameless ULAN or TGN record is emitted with an id and
whatever else it has. No comment says this is wanted.

**Proposed.** `if not self.do_common(rec, top): return None`. First confirm
`do_common` returns a truthy value on success (read its last line; the task
says what to do if it does not).

**Benefit.** The three Getty mappers agree.

**Risk: L.** Mapping (ulan, tgn). Nameless records disappear. Count: the
files that vanish from the two samples (expected none or few).

**Decision.** Drop them (recommended, as AAT does), or keep and say so in a
comment.

### BUG33. YPM: a Name's content is read before nameless names are dropped (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/yale/ypm/mapper.py:46-48` reads `n["content"].lower()`
for a Place's names; `drop_without(data["identified_by"], "content")` is at
`:85-86`.

**Problem.** A Place with a classified Name lacking `content` is KeyError
and dropped.

**Proposed.** Move the two lines of the drop above the Place block.

**Benefit.** The place is kept without the empty name.

**Risk: L.** Mapping (ypm). Identical for records that map today. Count:
ypm `maps` events with `KeyError: 'content'`.

**Decision.** Yes or no.

### BUG34. GBIF: a taxon with no rank or no name raises (priority 3)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/gbif/mapper.py:37` `rank = data['rank'].lower()`; `:50`
`top._label = names[0]`.

**Problem.** KeyError or IndexError where a `return None` (no name) or no
rank classification is meant.

**Proposed.** `data.get('rank', '').lower()`; `if not names: return None`.

**Benefit.** A rankless taxon maps; a nameless one is dropped on purpose.

**Risk: L.** Mapping (gbif). Count: gbif `maps` events with those errors.

**Decision.** Yes or no.

### BUG35. GBIF: the fetcher that adds descriptions is not the configured one (priority 3)

> **Approved** (Rob, 2026-12-26), approved, option **(a)**, not the recommendation: make the extra calls work. `sources.gbif.fetcher.GBIFFetcher` is configured (pipeline-configs PR), the fetcher and the two mapper blocks are tested and fixed until descriptions and alternate ids reach the record; three requests per taxon. State: approved; not implemented.

**Now.** pipeline-configs `gbif.json` names `process.base.fetcher.Fetcher`.
`sources/gbif/fetcher.py` (`GBIFFetcher`) adds `description` and `altids`
from two more API calls; `gbif/mapper.py:61-93` maps them. Neither runs.

**Problem.** Dead code, or missing data, depending on what was meant.

**Proposed.** (a) configure `sources.gbif.fetcher.GBIFFetcher`
(pipeline-configs PR; three requests per taxon), or (b) delete the fetcher
and the two mapper blocks.

**Benefit.** The code and the configuration agree.

**Risk: L** for (b), byte-identical. **M** for (a): every taxon gains
descriptions and alternate ids on its next fetch.

**Decision.** (a) or (b). Recommend **(b)**: the mapper's own comment says
the frontend does not render the descriptions' attribution.

### BUG36. Pleiades: `guess_type` returns classes, `transform` compares strings (priority 3; carried from code-problems-2026-12-09, outstanding CP-2 and CP-3)

> **Approved** (Rob, 2026-12-26), approved; the types stay deferred. State: approved; not implemented.

**Now.** `sources/pleiades/mapper.py:10-15` returns `model.Type` or
`model.Place`; `:204-213`:

```python
if not rectype:
    rectype = self.guess_type(record)
if rectype == "Place":
    return self.parse_place(record)
elif rectype == "Type":
    return self.parse_concept(record)
```

**Problem.** A class is never `"Place"`: a record mapped with no `rectype`
returns None. `guess_type` is given the wrapper, not `record["data"]`.
`parse_concept` does not exist: AttributeError for `rectype == "Type"`.

**Proposed.** `rectype = self.guess_type(record["data"]).__name__`; the
`"Type"` branch returns None with an `event` until place types are done
(deferred by Rob).

**Benefit.** No silent drop, no AttributeError.

**Risk: L.** Mapping (pleiades). Whether any record is mapped with no
rectype is not known. Count: pleiades `maps` events; datacache against
recordcache size.

**Decision.** Yes or no; the types stay deferred.

### BUG37. The person-name label fallback reads an attribute that is never set (priority 3; carried from code-problems-2026-12-09, outstanding CP-1)

> **no change** (Rob): this is where the AI layer is wired in later. `yuid_personname` and its loader stay. State: no change.

**Now.** `sources/lux/final/mapper.py:268-272`:

```python
try:
    pname = self.llm_label_person_names[nm]
except:
    pname = {}
```

Set nowhere (grep: this line only). `:258-260`: with no
`yuid_personname.lmdb`, `self.llm_person_names` is None and `None[my_uuid]`
raises into the same kind of `except`, for every Person.

**Problem.** A fallback that reads as if it works. No output effect.

**Proposed.** Delete the fallback loop and test `is not None` before the
lookup (byte-identical); or open `label_personname.lmdb`, which changes
Person names wherever that file exists.

**Benefit.** The code says what it does.

**Risk: L** to delete; **M** to wire.

**Decision.** Delete, wire, or leave. Rob said to leave `yuid_personname`
and its loader alone (2026-12-22); recommend **leave**. No task is written.

### BUG38. VIAF fetcher: no timeout, unbounded redirect recursion (priority 3)

> **Approved** (Rob, 2026-12-26), approved. Folded into DUP-3.2's fetcher PR with the other network items (SEC14, SEC18, SEC19, SEC20): the timeout is SEC19's, the redirect loop is fixed there too. State: waits on DUP-3.2.

**Overlap:** the missing timeout at `:17` is also one of SEC19's four sites (security fragment); it is passed once, by whichever is done first. The redirect recursion is this item's alone.

**Now.** `sources/oclc/fetcher.py:17` `self.session.get(url,
allow_redirects=False)`; `:33` `return self.fetch(newid)` for a `directto`
record; `:55` `new = self.fetch(newid)` for a 3xx, guarded only by `newid ==
identifier` (`:51`).

**Problem.** A hung connection blocks a worker for ever. A -> B -> A
recurses to RecursionError, which the acquirer reports as a failed record.

**Proposed.** `timeout=self.timeout` as the base fetcher passes; a `seen`
set carried through the recursion, None on a repeat.

**Benefit.** A bad response costs one record, quickly.

**Risk: L.** Fetch path, failures only.

**Decision.** Yes or no. Waits with VIAF. DUP-3.2
(`HttpClient`) will replace this code; if DUP-3.2 is near, fold it in there.

### BUG39. Wikidata: `P131` is appended to the row's own `P361` list (priority 3)

> **Approved** (Rob, 2026-12-26), after the explanation: "not terrible, but should be fixed". State: approved; not implemented.

**Now.** `sources/wikidata/mapper.py:631-632`:

```python
broader = data.get("P361", [])
broader.extend(data.get("P131", []))
```

**Problem.** The datacache row's list is changed. Nothing shows today
(every transform reads a fresh row); a second transform of the same dict
would add `P131` again.

**Proposed.** `broader = list(data.get("P361", [])) + list(data.get("P131", []))`.

**Benefit.** `transform` does not change its input.

**Risk: L.** Byte-identical (mapping comparison, zero diff).

**Decision.** Yes or no.

### BUG40. Wikidata: a class with no `process_` method raises (priority 3, SUSPECTED)

> **Approved** (Rob, 2026-12-26), approved. State: approved; not implemented.

**Now.** `sources/wikidata/mapper.py:1056-1058`:

```python
typ = rectype.lower()
fn = getattr(self, f"process_{typ}")
fn(data, top)
```

**Problem.** AttributeError for a `rectype` with no such method; the
acquirer drops the record with an error that does not say why. No such
class was found among those the callers pass.

**Proposed.** `getattr(..., None)`; when None, an `event("maps", ...,
failure="no_class_handler")` and `return None`.

**Benefit.** A clear reason if it ever happens.

**Risk: L.** Byte-identical for every class with a method.

**Decision.** Yes or no.

### BUG41. Wikidata: `q123` is handled three ways (priority 3)

> **Approved** (Rob, 2026-12-26), approved: accept them (the recommendation). State: approved; not implemented.

**Now.** `WdMapper.fix_identifier` (`wikidata/mapper.py:52-55`) upper-cases;
`WdFetcher.make_fetch_uri` (`wikidata/fetcher.py:23-26`) upper-cases;
`WdFetcher.validate_identifier` (`:18-21`) rejects it, and
`Acquirer.acquire` calls that first (`process/base/acquirer.py:139`).

**Problem.** A lower-case id that reaches `acquire` is refused; the same id
reaching the mapper is accepted.

**Proposed.** One `WdFetcher.canonical_identifier`, used by the three;
validation after upper-casing.

**Benefit.** One answer for one id.

**Risk: L.** Behaviour changes only for lower-case ids through `acquire`:
fetched where refused today. Count: not known; the refusal is silent.

**Decision.** Accept them (recommended), or refuse them everywhere.

### BUG42. Wikidata `guess_type`: two properties are counted twice (priority 3, SUSPECTED accidental)

> **Approved** (Rob, 2027-01-01): remove the duplicates (not the recommendation, which was to keep them). State: approved; not implemented.

**Now.** `sources/wikidata/mapper.py:239-248`: the Place signal list has
`"P2046"` at `:239` and `:243`, and `"P1566"` at `:240` and `:248`. Each
hit adds one to the class's vote (`:282-288`).

**Problem.** Area and GeoNames id count double toward Place, with no
comment saying so. It may be an accident of editing or a deliberate weight.

**Proposed.** Either remove the duplicates (some items typed by the vote
change class), or keep them with a comment that the weight is meant.

**Benefit.** The vote is what it reads as.

**Risk: M** to remove: class changes for items with no usable `P31`,
through reconcile into clusters. Count: run `guess_type` both ways over the
wikidata sample with `rectype=None` and list the items whose class differs.

**Decision.** Rob's: was the doubling meant? Recommend running the count
and keeping the duplicates, commented, unless the changed items are wrong
today. The structure fragment's M7 keeps them as they are.

### BUG43. WoF: the duplicate-point removal does nothing (priority 3)

> **Approved** (Rob, 2027-01-01): (b), smaller, cleaner polygons (not the recommendation). BUG21 (#742) had already deleted the dead loop, so the removal goes into `WofMapper.simplify_ring`, which every ring passes through. State: approved; not implemented.

**Now.** `sources/wof/mapper.py:216-224`:

```python
remove_idx = []
for x in range(len(coords) - 1):
    if coords[x] == coords[x + 1]:
```

`coords` is the ring wrapped in a list (length 1) by then; the Polygon at
`:226` is built from `rounded`.

**Problem.** Dead code where a clean-up was meant: consecutive duplicate
points after rounding stay in `defined_by`.

**Proposed.** (a) delete the loop (byte-identical), or (b) apply it to
`rounded` (output changes for polygons with repeated points).

**Benefit.** (a) less to read; (b) slightly smaller, cleaner polygons.

**Risk: L.** (b): `defined_by` on some WoF records; count from the sample
diff.

**Decision.** (a) or (b). Recommend **(a)**; duplicates do no harm to the
map.

### BUG44. WoF: integer coordinates read as "not a polygon" (priority 3, SUSPECTED on data)

> **Approved** (Rob, 2027-01-01). Already done by BUG21 (#742): `is_ring` tests `isinstance(..., (int, float))`, and `test_a_polygon_in_integers_is_a_polygon` pins it. State: done (#742).

**Now.** `sources/wof/mapper.py:169, 177`: `type(coords[0][0]) != float`.

**Problem.** A ring written with integer coordinates (`[10, 20]`) is taken
for a real multipolygon and replaced by the bounding box. WoF writes
floats; no case is known.

**Proposed.** `not isinstance(coords[0][0], (int, float))`.

**Benefit.** The test means "a number".

**Risk: L.** Expected zero diff in the wof sample.

**Decision.** Yes or no. If BUG21 is approved it rewrites this test and
this item is closed by it.

### BUG45. `get_wikidata_qid`: a live API call inside mapping (priority 3; dormant)

> **Approved** (Rob, 2027-01-01): moved now (M27's recommendation, not this item's). State: PR #748 open.

**Duplicate of M27 (structure fragment); not implemented separately.** M27 recommends moving the function now; this item recommends leaving it. Rob chooses once, at M27.

**Now.** `process/utils/mapper_utils.py:82-108`: a bare `requests.get` to
`www.wikidata.org/w/api.php` per Wikipedia URI, no User-Agent, no timeout,
no pacing, ignoring `allow_network`. Its only caller is
`sources/fast/mapper.py:126`.

**Problem.** None today: fast has no record in
`pipeline-configs/subs/sources_cache`, so no configured mapper calls it. If
fast returns, mapping would make unpaced calls to Wikidata.

**Proposed.** Move the function into `sources/fast/` (it is that source's,
not a shared utility), unchanged; when fast is configured, replace it with
a lookup through the wikidata datacache's sitelinks.

**Benefit.** `process/utils` holds no network call.

**Risk: L.** No configured source changes.

**Decision.** Move it now, or leave it until fast is decided (DUP-2.2
covers the unconfigured sources). Recommend leave: one decision
for fast covers it. The structure fragment's M27 is the same move and
recommends "move now"; the two recommendations differ and Rob chooses once,
at M27 (this item is the duplicate).

---

## Added at assembly (2026-12-25): BUG46 to BUG54

Rob asked that every finding be written out, whatever its effect. These
nine were either listed under "Looked at and not proposed" (BUG46 to BUG48:
they change no record), reported by the structure writer after this
fragment was written (BUG49 to BUG53), or left by the structure fragment
"for the bugs section" (BUG54). Each was read in the code at `origin/main`
`2dba8fb9` (after #701 and #702), and the lines cited are from there. Two
rows of the code-problems list of 2026-12-09 that were on the same list no
longer hold and are not items: see "Looked at and not proposed".

### BUG46. `lux validate --strict` counts records with no schema as "invalid" (priority 3; carried from code-problems-2026-12-09, outstanding CP-9)

> **Approved** (Rob, 2027-01-01): approved. State: PR #749 open.

**Now.** `cli/validate.py:65-67`:

```python
invalid = sum(c["invalid"] + c["unvalidatable"] for c in s["sources"].values())
if invalid and getattr(args, "strict", False):
    raise RuntimeError(f"{invalid:,} invalid record(s)")
```

The summary table above it (`:74-78`) prints the two numbers in separate
columns, "invalid" and "no schema". The option's help (`:51-52`) and the
module docstring (`:21-24`) say `--strict` fails on either.

**Problem.** The failure message gives one number and calls it "invalid
record(s)"; a run with 0 invalid records and 12 of a class with no schema
fails with "12 invalid record(s)". The exit status is right; the sentence
is not. No record changes.

**Proposed.** In `Validate.process`, the message names both counts: `f"{n:,}
invalid record(s), {u:,} with no schema"`, each part left out when zero.
`tests/test_validate_task.py:238` matches "invalid record" and gains a case
for the no-schema-only run.

**Benefit.** The message agrees with the table printed above it.

**Risk: L.** No pipeline output. The exit status is unchanged; a script that
greps the message for "invalid record" would miss a no-schema-only failure
(none is known).

**Decision.** Yes or no. Recommend yes: five lines and a test.

### BUG47. GeoNames and VIAF record totals are numbers in the code (priority 3)

> **Approved** (Rob, 2027-01-01): done on its own (not the recommendation to fold it into D1/M22). State: PR #750 open.

**Now.** `sources/geonames/loader.py:86`, in `GnLoader.__init__`:

```python
self.total = 12363290
```

set unconditionally, after `Loader.__init__` has read the record's
`totalRecords` (`process/base/loader.py:232`). `sources/oclc/loader.py:42-43`,
in `ViafLoader.__init__`:

```python
if self.total <= 0:
    self.total = 14000000
```

**Problem.** The progress bar's total is a 2025 count. GeoNames ignores a
`totalRecords` in its own record; VIAF honours one. Past the number the bar
reads over 100%. No record, index row or count in a manifest changes: the
total is read only by `progress(total=...)` (`loader.py:1282-1283`).

**Proposed.** Not to do it as a fix of its own. If done: `GnLoader` sets
the default only when `self.total <= 0`, as `ViafLoader` does (so
`totalRecords` in `geonames.json` wins), and both numbers become the class
attribute `DEFAULT_TOTAL`.

**Benefit.** A configured total is honoured for both; the numbers are named.

**Risk: L.** The progress bar only.

**Decision.** Recommend **don't** as its own PR: it is cosmetic. Fold the
three lines into STRUCT-D1 (`InputEntry`, open in `docs/reviews/outstanding.md`)
or M22 when either next edits these constructors. VIAF's half waits on the
VIAF decision in any case.

### BUG48. `validate_timespans` logs a WARNING per record (priority 3)

> **Approved** (Rob, 2027-01-01): approved, as M28 (field `problem`, as every `dates` event). State: PR #751 open.

**Duplicate of M28 (structure fragment); not implemented separately.**

**Now.** `process/utils/mapper_utils.py:147-149`:

```python
def validate_timespans(rec):
    if not rec["type"] in time_rectype:
        logger.warning(f"Couldn't find timespan paths for {rec['type']} in mapper_utils")
```

The unit mappers call it for every record.

**Problem.** One WARNING per record of a class not in `time_rectype`: log
volume, counted nowhere. CLAUDE.md: "A frequent problem with one record is
an `event`". No record changes.

**Proposed.** As M28: an `event("dates", ..., failure="no_timespan_paths")`
in place of the warning.

**Benefit.** A count per class in the run directory, a quiet driver log.

**Risk: L.** The log changes; no record does.

**Decision.** Decide it at M28. The alternative M28 names (add the missing
classes to `time_rectype`, so their timespans start being validated) would
change records and would be a bug item of its own; it is not proposed.

### BUG49. Getty: the statement's language is the last short code, the name's the first (priority 3, SUSPECTED on data)

> **Approved** (Rob, 2027-01-01): approved; the count waits on databox_dev. State: PR #752, with BUG50 open.

**Now.** `sources/getty/mapper.py:119-124`, for a statement:

```python
lang = js["language"][0]["_label"]
if type(lang) == list:
    for l in lang:
        if len(l) < 4:
            lang = l
```

and `:70-77`, for a name, the same loop with a `break` after `lang = l`.

**Problem.** When a language's `_label` is a list with two codes shorter
than four characters, a name takes the first and a statement the last. One
of the two is an accident; the name's copy carries the comment ("en or
eng") and the `break`. If the last element is not short, `lang` is still
the last short one, so the statement's loop does not fail; it only
disagrees. SUSPECTED on data: whether any Getty record has a `_label` list
with two short codes that map to different `process_langs` entries is not
known.

**Proposed.** `break` after `lang = l` in the statement's loop, so both
picks are the first short code.

**Benefit.** One rule for a record's names and its statements.

**Risk: L.** Mapping (aat, ulan, tgn). Only statements whose language
`_label` is a list with two different short codes change `language`.
Count: the diff of the three mapping samples; expected none or few.

**Decision.** Yes or no. Recommend yes if the count is zero or the changed
records read better; if the count shows the last code is the better one,
the name's loop changes instead. Before M10, which would otherwise have to
keep two loops apart.

### BUG50. Getty: `broader` is appended to the row's own `part_of` list (priority 3)

> **Approved** (Rob, 2027-01-01): approved. State: PR #752, with BUG49 open.

**Now.** `sources/getty/mapper.py:330-336` (`AatMapper.transform`) and
`:530-536` (`TgnMapper.transform`):

```python
brdrs = rec.get("part_of", [])
if type(brdrs) != list:
    brdrs = [brdrs]
brdrs2 = rec.get("broader", [])
...
brdrs.extend(brdrs2)
```

When `part_of` is a list, `brdrs` is that list: the datacache row in memory
gains the `broader` entries under `part_of`.

**Problem.** `transform` changes its input. Nothing shows today: every
transform reads a fresh row and nothing later in the method reads
`rec["part_of"]`. A second transform of the same dict would add `broader`
again. The same fault in the Wikidata mapper (`wikidata/mapper.py:631-632`)
is BUG39.

**Proposed.** `brdrs = list(brdrs) + list(brdrs2)` at both sites (after the
two list tests).

**Benefit.** `transform` does not change its row, in the Getty mappers as
in BUG39's.

**Risk: L.** Byte-identical: mapping comparison for aat and tgn, zero
diff.

**Decision.** Yes or no. Recommend yes, in number order with the other
`getty/mapper.py` items (BUG2, BUG11, BUG30, BUG32, BUG49).

### BUG51. BnF: a Person's gender is read from the whole document (priority 3, SUSPECTED on data)

> **Approved** (Rob, 2027-01-01): approved. State: PR #753, with BUG52 open.

**Now.** `sources/bnf/mapper.py:95`, in `handle_person`:

```python
gender = me.xpath('//foaf:gender/text()',namespaces=nss)
```

`me` is the `rdf:Description` for this record's `#about` (`:84`). Every
other read in the method is relative (`./foaf:name`, `:87`;
`./rdagroup2elements:biographicalInformation`, `:90`). In lxml a path that
starts `//` is taken from the document root, whatever element it is called
on.

**Problem.** If the record's RDF document holds a `foaf:gender` on another
`rdf:Description`, the first one in document order is used, which may be
another person's. SUSPECTED on data: whether a data.bnf.fr record document
ever names a second person with a gender is not known; if none does, the
two paths give the same answer.

**Proposed.** `./foaf:gender/text()`.

**Benefit.** The gender is this person's, by construction.

**Risk: L.** Mapping (bnf). A Person whose document's first `foaf:gender`
is not their own changes or loses a gender classification. Count: the
diff of the bnf mapping sample; expected zero.

**Decision.** Yes or no. Recommend yes. Before M12 (`_about`, `_first`),
which names this line.

### BUG52. BnF: `transform` returns None for XML that does not parse, with no event (priority 3)

> **Approved** (Rob, 2027-01-01): approved. State: PR #753, with BUG51 open.

**Now.** `sources/bnf/mapper.py:221-230`:

```python
try:
    data = record['data']
    ident = record['identifier']
    xml = data['xml']
    rec = self.parse_xml(xml)
    if rec is None:
        return rec
except Exception as e:
    return None
```

`Mapper.parse_xml` (`process/base/mapper.py:237-249`) returns None when the
XML has no root element of the mapper's kind ("a redirection record,
likely") and **raises** when the XML does not parse.

**Problem.** A record with no `xml` key, and a document that does not
parse, are answered exactly as a redirection is: None, nothing logged. A
mapper that raises is reported by the acquirer as a `maps` event with the
error; this one hides the failure before the acquirer can see it. How many
BnF records are lost this way cannot be counted from a run directory.

**Proposed.** In `BnfXmlMapper.transform`: the `except` raises an
`event("maps", ..., failure="unparseable_xml")` (or `"no_xml"` for a
missing key) before returning None; the `rec is None` return stays silent
(a redirection is not a failure).

**Benefit.** A count of BnF records dropped at parse, by reason.

**Risk: L.** No record changes: the same records map to None. The run
directory gains event rows.

**Decision.** Yes or no. Recommend yes. The structure fragment's M20
(`Mapper.parse_xml` with a failure policy, recommended "no") would do the
same for ORCID and GeoNames in the base class; this item is the BnF site
alone and does not need M20.

### BUG53. The collector acquires a refused record again each time it is named (priority 3)

**Now.** `process/collector.py:111-281`, `Collector.collect`. The loop ends
with `done.append(uri)` (`:279`). Three `continue`s leave the loop body
before it: `should_process_record` raised (`:182`); it answered False
(`:187`); the record has no `id` (`:194`). A later record's equivalent is
queued when `not eqid in done and not eqid in base and not eqid in currids`
(`:237`); a refused record is in none of the three unless it was one of the
record's own equivalents (`base`).

**Problem.** A record refused once (dates more than ten years apart, a
class mismatch, a `part_of` cycle) is queued, acquired and tested again
every time another accepted record names it. The cost is a cache read (or,
in `lux refetch`, possibly a fetch) and a pass of `should_process_record`
per repeat. The answer can also differ between passes: the cycle test
(`:92-108`) reads `equiv_recs`, which has grown, so a record refused early
can only be refused again, but one refused for a cycle is tested against
more records each time. SUSPECTED: whether a second pass ever accepts a
record the first refused. Reading the tests, it cannot (the date and class
tests read only `rec` and `xrec`; the cycle test only adds reasons to
refuse), so the output is the same and only the cost changes.

**Proposed.** Not to change it alone. The structure fragment's P3 extracts
the loop and keeps the three `continue`s as they are; the security
fragment's SEC43a makes `done` a set; BUG27 (and IS9b) decide what a
refusal means. If Rob wants the repeats gone: a `refused` set beside
`done`, added to in the two refusal `continue`s and tested where `done` is
(`:152`, `:237`), after P3 and SEC43a have merged.

**Benefit.** Fewer acquires for clusters where several records name the
same refused record.

**Risk: M.** Reconcile. Expected identical output (see above), to be shown
by the reconcile assertion comparison against main's run-to-run spread.

**Decision.** Recommend **don't** until SEC43b's measurement of the crawl
exists: have it count repeat acquires of one URI in one `collect` call. If
the number is small, close this; if not, the `refused` set after P3.

### BUG54. The nine "merge by id" copies disagree on a member with no id (priority 3)

**Now.** `process/merger.py`: the block "append `merge[prop]`'s members that
`rec[prop]` does not have, by id" is written nine times with seven
different guards. The table is in the structure fragment's P4. In short: a
new member with no `id` is skipped in six copies and raises in one
(`merge_set`, `:785-792`, `i["id"]`); a member whose `id` is `""` or None
is taken by `"id" in i` (`merge_humanmadeobject`, `merge_linguisticobject`,
`merge_activity`, `merge_common`) and skipped by `i.get("id")`
(`merge_type`, `merge_actor`); `merge_type` and `merge_place` add the
record's own id to the "have" set and the others do not.

**Problem.** The same malformed member is kept, dropped or fatal by the
property it is under. A `Set` whose `about` has a member with no id fails
the merge of that record. Nobody has said which guard is intended.

**Proposed.** Not yet. P4b turns the nine copies into nine calls of one
method with the variant as arguments, byte-identical. After it and P0b:
count, over the merge comparison's sample, the records each variant decides
differently from one chosen rule ("a member is taken when it has a truthy
`id` that is neither the record's own nor already present"). Then one PR
that changes the arguments at the call sites the count shows matter.

**Benefit.** One rule for a member with no id; no merge failure from a
`Set`'s `about`.

**Risk: H.** Merge output, every class. Measured with the merge comparison
(P0b). Not started before P4b.

**Decision.** Recommend **don't** now: approve the count as a step after
P4b and P0b, and decide the rule from it. If the count is zero for every
variant, close this with a comment in `_merge_by_id`'s docstring.

---

## Decisions

| Item | Rob decides | Recommended |
|---|---|---|
| BUG1 | AAT-URI fallback or skip; add the missing metatypes to the baseline | fallback; yes |
| BUG2 | yes/no | yes |
| BUG3 | yes/no; ISNI equivalents while ISNI is not a source | yes; yes |
| BUG4 | yes/no; references too | yes; full records only |
| BUG5 | keep both or prefer YPM's; key or fixed rule; lift the only-parent rule | keep both; key; yes |
| BUG6 | drop `closeMatch`/`seeAlso`; `P5024` | drop; drop until defined |
| BUG7 | run the count; then map the dump form or fetch-only | yes; map |
| BUG8 | approved 2026-12-25 | done, PR #701 |
| BUG9 | yes/no | yes, before M6 |
| BUG10 | yes/no | yes |
| BUG11 | yes/no | yes |
| BUG12 | yes/no | yes |
| BUG13 | keep without geometry, or None | keep |
| BUG14 | yes/no | yes |
| BUG15 | one-part names kept or dropped | kept |
| BUG16 | Groups handled or not mapped | handled |
| BUG17 | yes/no | yes |
| BUG18 | yes/no | yes |
| BUG19 | the sweep; a default classification for names left with none | sweep only |
| BUG20 | yes/no | yes |
| BUG21 | multipolygons in the export | after five examples |
| BUG22 | yes/no | yes |
| BUG23 | yes/no; now or with VIAF | yes |
| BUG24 | (a) unconditional or (b) explicit input | (b), with VIAF |
| BUG25 | fix or keep | fix, after P5 |
| BUG26 | yes/no | yes |
| BUG27 | the count; then different-from, leave, or remove the rule | count first |
| BUG28 | yes/no | yes |
| BUG29 | yes/no | yes |
| BUG30 | yes/no | yes |
| BUG31 | yes/no | yes |
| BUG32 | drop nameless records or keep | drop |
| BUG33 | yes/no | yes |
| BUG34 | yes/no | yes |
| BUG35 | configure `GBIFFetcher` or delete it | delete |
| BUG36 | yes/no | yes |
| BUG37 | delete, wire or leave | leave |
| BUG38 | yes/no; here or in DUP-3.2 | yes, with VIAF |
| BUG39 | yes/no | yes |
| BUG40 | yes/no | yes |
| BUG41 | accept lower-case ids or refuse them everywhere | accept |
| BUG42 | was the doubling meant | count; keep, commented |
| BUG43 | delete or apply | delete |
| BUG44 | yes/no | yes, or closed by BUG21 |
| BUG45 | move now or leave with fast (decided at M27, its duplicate) | leave |
| BUG46 | yes/no | yes |
| BUG47 | fix alone, or with STRUCT-D1 / M22 | don't alone |
| BUG48 | decided at M28 | (M28: an event) |
| BUG49 | yes/no; which of the two picks is right | yes, after the count |
| BUG50 | yes/no | yes |
| BUG51 | yes/no | yes |
| BUG52 | yes/no | yes |
| BUG53 | a `refused` set, or leave | don't; count repeats in SEC43b's measurement |
| BUG54 | one guard for all nine copies | not yet; count after P4b and P0b |

No item changes a base class (BUG46 to BUG54 included). BUG5 adds one optional configuration key
(`trust_place_hierarchy`) and BUG27's second step another
(`reconcile_date_tolerance_years`), each catalogued in `config_schema.py`;
BUG5 and BUG35(a) have a pipeline-configs companion PR.

## Looked at and not proposed

- **LC `post_process_json` writing exact links as close** and **the final
  mapper's cropped-image case mismatch** (both code-problems-2026-12-09):
  fixed since; see the corrections above.
- **BnF `closeMatch`** (same list): marked fixed 2026-12-22 there; not
  re-read.
- **`oclc/index_loader.py` division by zero** (same list, `:79, 87`): no
  longer holds. The file was removed by 147be96d ("Wikidata and VIAF index
  rows come from the load, not temp CSVs"); its successor guards the
  division (`process/base/index_loader.py:126`, `rate = n / durn if durn
  else 0`). The row of the code-problems list and its "flaky
  test" row were dropped as done when the list was sorted. Not an item.
- **`config.py`'s Redis default for a map with no `storeClass`** (same
  list, `config.py:1117`): no longer holds. The default is
  `storage.idmap.postgres.IdMap` (`config.py:795`), and `grep -n -i redis
  lux_pipeline/config.py lux_pipeline/config_schema.py` finds nothing. The
  row was dropped as done. Not an item.
- **`lux validate --strict`'s count**: now BUG46.
- **GeoNames and VIAF record totals set in code**: now BUG47.
- **`validate_timespans` warning per record**: now BUG48 (a duplicate of
  M28).
- **Commons licences read by `Cleaner` outside the wikimedia acquirer**
  (sources review S-11): the structure fragment's M24, a fix with a
  decision. No wrong record was shown, so it has no second item here.

## Not verified

- Every count: nothing was run on databox_dev for this document. Each item
  says how to count.
- BUG3: the case of `external_ids[].type` in the dump loaded; the share of
  ROR records with each id.
- BUG6, BUG7: the shape of a dump-loaded BNE record; the meaning of `P5024`.
- BUG20, BUG21: that the QLever mapper and the frontend accept
  `MULTIPOLYGON`.
- BUG22: whether a later step rewrites the label.
- BUG26, BUG29, BUG40, BUG44: that any record of the failing shape exists.
- BUG31: whether a `{"data": None}` row reaches the datacache.
- BUG1: that every idmap class returns None (and does not raise) for an
  unknown key.
- BUG49, BUG51: that any Getty or BnF record of the shape exists.
- BUG53: that a second pass of `should_process_record` can never accept a
  record the first refused (read, not run).
- BUG54: how many records each guard variant decides differently (needs
  P4b and P0b).
