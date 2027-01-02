# Done: the bug items of the 2026-12-25 assessment

Completed items from the bug items of the 2026-12-25 assessment: 43 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### BUG1. A metatype with no YUID is written with `"id": null` (#246)

- **Ids:** `BUG1` (assessment bugs), `IS1` (assessment issues)
- **Done:** PR #713 (merged 2027-01-02)
- **Remaining:** the baseline follow-up Rob approved (add the metatypes the `metatype_unidentified` events name to the baseline, in pipeline-configs): see the to-do entry BUG1 (remainder).

`Cleaner.check_for_metatypes` wrote a classification with `"id": null` when the idmap had no YUID for the metatype, and cached the None per worker. Option (a), as Rob chose: the node takes the AAT URI as its id and one `event("maps", ..., failure="metatype_unidentified")` is emitted per metatype per worker; the PR also fixed the metatype YUID cache, which never hit (it was keyed by the plain URI, not the `##qua` key).

#### The same item in assessment 2026-12-25, issues: IS1. A metatype node is written with `"id": null` (#246)

- **Ids:** `IS1` (assessment issues); `BUG1` (assessment bugs); GitHub issue #246
- **Done:** PR #713 (merged 2027-01-02); GitHub issue #246 closed 2027-01-02
- **Remaining:** closing #246 on GitHub (todo-other IS1); BUG1's baseline follow-up (the missing metatypes added to the baseline) is BUG1's.

`FinalMapper.check_for_metatypes` appended a Metatype classification whose `id` was the idmap's answer with no check, so a metatype with no YUID was exported as `"id": null`. Rob chose BUG1's fallback (the metatype's own AAT URI as the id, with an event) over IS1's drop-with-event; #713 implements it.

### BUG2. Getty `_label` is never the English preferred term

- **Ids:** `BUG2` (assessment bugs)
- **Done:** PR #714 (merged 2027-01-02)

`do_common` compared a name's language URI with the `model.Language` object `process_langs["en"]`, which is never equal, so every AAT/ULAN/TGN record took its first name in file order as `_label`. It now compares with `process_langs["en"].id`. Side effect noted in the PR: ULAN's English preferred term is inverted, so a few labels become e.g. "Levee, John" (6 in 5,000).

### BUG3. ROR's ISNI and Wikidata equivalents never reach a record

- **Ids:** `BUG3` (assessment bugs)
- **Done:** PR #717 (merged 2027-01-02)
- **Remaining:** a follow-up decision on 278 lost ROR-to-Wikidata links and on widening to every id in ROR's `all` lists: see the to-do entry BUG3 (follow-up).

`RorMapper` wrote equivalents as `isni0000...` / `wdQ42`, which `fix_links` drops, so no ROR equivalent survived. It now has the class constant `EXTERNAL_ID_NAMESPACES`, keys on the lower-cased type, writes full URIs (ISNI as bare URIs via `other_external_matches`), taking the `preferred` value, or `all` only when it has one value.

### BUG4. Wikidata Periods never get the Period classification

- **Ids:** `BUG4` (assessment bugs)
- **Done:** PR #708 (merged 2027-01-02)

`process_period` passed the raw Wikidata row to `process_period_record`, so the AAT Period classification landed on the datacache row and was lost. A full (non-reference) Wikidata Period now gets `classified_as` aat:300081446 directly in `WdMapper` (not through `process_period_record`, whose timespan-from-name would invent timespans).

### BUG5. YPM place hierarchies are dropped (#394)

- **Ids:** `BUG5` (assessment bugs), `IS2` (assessment issues)
- **Done:** PR #726 (merged 2027-01-02); pipeline-configs #88
- **Remaining:** pipeline-configs #88 open (sets `trust_place_hierarchy` in `ypm.json`).

`Merger.pre_merge_fixes` deleted an internal member's `part_of` whenever an external member had one, and `Cleaner` removed a Place's only parent unless an external authority was in its cluster. A new optional source key `trust_place_hierarchy` (catalogued in `config_schema.py`, internal sources only) keeps both hierarchies and lifts the only-parent rule; a trusting member is found by the record's `sources` as well as its equivalent URIs.

#### The same item in assessment 2026-12-25, issues: IS2. YPM's place hierarchies are discarded (#394)

- **Ids:** `IS2` (assessment issues); `BUG5` (assessment bugs); GitHub issue #394
- **Done:** PR #726 (merged 2027-01-02); GitHub issue #394 closed 2027-01-02
- **Remaining:** pipeline-configs #88 open (`trust_place_hierarchy` on `ypm.json`); closing #394 (todo-other IS2).

`Merger.pre_merge_fixes` deleted internal members' `part_of` whenever an external member had one, and the final mapper dropped a Place's only parent without an external equivalent. #726 adds the optional source key `trust_place_hierarchy` (both hierarchies kept; the only-parent rule lifted for such sources), as Rob decided at BUG5.

### BUG6. BNE: `closeMatch` and `seeAlso` become equivalents

- **Ids:** `BUG6` (assessment bugs)
- **Done:** PR #720 (merged 2027-01-02)

`handle_common` and `handle_person` wrote `closeMatch`, `seeAlso` and `P5024` as `equivalent`, the closeMatch-chaining fault already removed from bnf and dnb. BNE now writes `sameAs` only.

### BUG7 (step 2a). BNE: a record without `@graph` is a `maps` event (#187)

- **Ids:** `BUG7` (assessment bugs), `IS10a`, `IS10b` (assessment issues)
- **Done:** PR #720 (merged 2027-01-02)
- **Remaining:** step 1 (the count on BNE data) and step 2b (mapping the dump form): see the to-do entry BUG7.

`BneMapper.transform` returned None at debug level for any record without `@graph`. It now narrows the `except` to `(KeyError, IndexError, TypeError)` and emits `event("maps", ..., failure="no_graph")`.

### BUG9. LC: a deathPlace with no label takes the birth place's

- **Ids:** `BUG9` (assessment bugs)
- **Done:** PR #733 (merged 2027-01-02)
- **Remaining:** the "deathPlace that is a number" case needs a guard beyond the approved three lines; left out because no such data is known (question 44 to Rob).

In `LcMapper.process_rwo`, `lbl` was one local shared by the birthPlace and deathPlace blocks, so an unlabelled deathPlace reused the birth place's label (and was reconciled to it), or raised NameError. `lbl`, `dpid` and `bpid` are now initialised at the top of each block. Done before M6 so M6 stays a byte-identical move.

### BUG10. Wikidata Events and Periods get each image twice

- **Ids:** `BUG10` (assessment bugs)
- **Done:** PR #708 (merged 2027-01-02)

`process_event` and `process_period` called `process_imageref` and then `process_activity`, which called it again. The two extra calls were deleted.

### BUG11. Getty: empty coordinates drop the Place

- **Ids:** `BUG11` (assessment bugs)
- **Done:** PR #714 (merged 2027-01-02)

In `do_common` the `top.defined_by = f"POINT ..."` line sat outside `if coords:`, so an empty `crm:E47_Spatial_Coordinates` raised UnboundLocalError and the TGN place was dropped. The line is now inside the `if`.

### BUG12. WoF: `mps:longitude` is paired with `lbl:latitude`

- **Ids:** `BUG12` (assessment bugs)
- **Done:** PR #742 (merged 2027-01-02)

The `mps:` fallback read `props["lbl:latitude"]`, a KeyError every time the branch ran. It now reads `props["mps:latitude"]`.

### BUG13. WoF: a record with no shape and no point raises

- **Ids:** `BUG13` (assessment bugs)
- **Done:** PR #742 (merged 2027-01-02)

With no shape and no coordinate properties `point[0]` raised IndexError. Now `elif point:`; a record with neither is kept without `defined_by`, as Rob chose.

### BUG14. GeoNames: the name fallback raises TypeError

- **Ids:** `BUG14` (assessment bugs)
- **Done:** PR #716 (merged 2027-01-02)

`pnames.values()[0]` / `anames.values()[0][0]` are not subscriptable. Now `next(iter(...))`, so a feature with only a tagged official or alternate name maps.

### BUG15. ORCID: a missing name part is written as "None"

- **Ids:** `BUG15` (assessment bugs)
- **Done:** PR #729 (merged 2027-01-02)

A person with no credit name and a missing part was labelled "None Smith" (or "None None", which passed the nameless test). The name is now `" ".join(p for p in (firstname, famname) if p)`; a one-part name is kept, a nameless record dropped.

### BUG16. BNE: a Group has no handler

- **Ids:** `BUG16` (assessment bugs)
- **Done:** PR #720 (merged 2027-01-02)
- **Remaining:** question 33 to Rob, unanswered: should BNE Groups get a `_label`? (`handle_common` sets none.)

`guess_type` returned `model.Group` for `C1006` but there was no `handle_group`, so every BNE corporate body had only an id. `handle_group` now calls `handle_common` (names and `sameAs`).

### BUG17. BNE: birth and death places are put on the TimeSpan

- **Ids:** `BUG17` (assessment bugs)
- **Done:** PR #720 (merged 2027-01-02)

`took_place_at` was set on the TimeSpan and display names could be a list or `""`. The places are now on `birth` / `death`, and the display name is the parsed string, not written when empty.

### BUG18. BnF: a Description with no content

- **Ids:** `BUG18` (assessment bugs)
- **Done:** PR #722 (merged 2027-01-02)

With no note, `handle_person` and `handle_group` wrote a Description with `content=[]`. Each assignment is now under `if notes:`.

### BUG22. The alternate-name type is labelled "Sort Name"

- **Ids:** `BUG22` (assessment bugs)
- **Done:** PR #741 (merged 2027-01-02)

In `merge_common` the `alternateType` dict had the alternate-name id with `_label` "Sort Name". The label is now "Alternate Name".

### BUG23. VIAF: an unknown gender code drops the cluster

- **Ids:** `BUG23` (assessment bugs)
- **Done:** PR #725 (merged 2027-01-02)

The debug line for an unknown `viaf:gender` named an unbound `what`, a NameError that dropped the record. It now names `record['identifier']`.

### BUG24. VIAF's load and mapping depend on the Wikidata datacache

- **Ids:** `BUG24` (assessment bugs), `M23` (assessment structure)
- **Done:** PR #725 (merged 2027-01-02)
- **Remaining:** `lux load --source all` is now refused because VIAF must load after wikidata in a separate run: see the to-do entry BUG24 (follow-up).

Option (b): a new no-op base hook `Loader.check(load_type, sources, clear)`, called by the load manager before `--clear`; `ViafLoader` (OCLC) refuses when the wikidata datacache is empty or when the same run would load/clear wikidata; the network is off for those lookups; the Wikidata mapper is looked up on first use, not in `__init__`; the order is in `docs/rebuild.md`.

#### The same item in assessment 2026-12-25, structure: M23. The VIAF dump load and the Wikidata acquirer

- **Ids:** `M23` (assessment structure), `BUG24` (assessment bugs)
- **Done:** PR #725 (merged 2027-01-02)

The VIAF load called the Wikidata acquirer for every WKP link, depending undocumented on the Wikidata datacache and able to fetch from the network. Rob chose option (b) at BUG24 ("refuse to load VIAF without Wikidata; closes M23"): `ViafMapper` looks the Wikidata source up in properties (`wikidata_config`, `wikidata_mapper`), `ViafLoader.check` refuses an empty Wikidata datacache or a run that also loads wikidata, the Wikidata fetcher is off during the load, and `docs/rebuild.md` says "wikidata before viaf".

### BUG25. `merge_activity`: a BC timespan from a later member can never win

- **Ids:** `BUG25` (assessment bugs)
- **Done:** PR #743 (merged 2027-01-02)

The base record's dates had the leading `-` stripped, the merging record's did not, so a BC timespan from a later member never won. One width from signed years is now used for both sides (`rb_bc` / `re_bc` removed). Done before P5, with today's AD cases pinned.

### BUG21. WoF: a real multipolygon becomes its bounding box (#168)

- **Ids:** `BUG21` (assessment bugs), `IS8` (assessment issues, with BUG20); also `BUG26`, `P6`
- **Done:** PR #742 (merged 2027-01-02)
- **Remaining:** a size cap and validity repair for the new multipolygons: see the to-do entry BUG21 (follow-up).

A real WoF multipolygon was replaced by its bounding box. It is now written as `MultiPolygon(...).wkt`, each part simplified and rounded through `WofMapper.simplify_ring`, parts too small dropped, the box as the fallback; the dead duplicate-point loop was deleted and the number test became `is_ring` (`isinstance(..., (int, float))`). Five rendered examples were in the PR.

#### The same item in assessment 2026-12-25, bugs: BUG20. `merge_place`: a MULTIPOLYGON is "unknown" (#168)

- **Ids:** `BUG20` (assessment bugs), `IS8` (assessment issues, with BUG21), `P6` (assessment structure, closed by it)
- **Done:** PR #738 (merged 2027-01-02)

`merge_place` parsed only POINT/POLYGON, so a MULTIPOLYGON lost to any other shape. It now parses any WKT, ranks by kind (an area over a point, `_shape_kind`) and then by vertex count through `_vertex_count` for Polygon and MultiPolygon; every earlier POINT/POLYGON outcome is kept.

#### The same item in assessment 2026-12-25, bugs: BUG26. `merge_place`: JSON that is not a FeatureCollection leaves `shapes` short

- **Ids:** `BUG26` (assessment bugs), `P6` (assessment structure, same fault)
- **Done:** PR #738 (merged 2027-01-02)

A bare GeoJSON geometry or Feature appended nothing to `shapes`, so `shapes[1]` raised or took the other record's shape. A Feature now gives its geometry, a bare geometry `shape(geo)`, anything else None: one entry per input.

#### The same item in assessment 2026-12-25, structure: P6. `merge_place`: the geometry choice

- **Ids:** `P6` (assessment structure), `BUG20`, `BUG26` (assessment bugs)
- **Done:** PR #738 (merged 2027-01-02)

P6 was a duplicate of BUG20 (with BUG26) if BUG20 was approved (Rob: "approved; closes P6"). #738 wrote the fix straight into the two methods P6 named: `RecordMerger._parse_shapes` / `_parse_shape` and `_pick_geometry`, with a MULTIPOLYGON read as an area and GeoJSON Features and geometries read (so the short `shapes` list of BUG26 is gone).

#### The same item in assessment 2026-12-25, issues: IS8. Polygons lost in place merging (#168)

- **Ids:** `IS8` (assessment issues); `BUG20`, `BUG21` (assessment bugs); GitHub issue #168
- **Done:** PR #738 (merged 2027-01-02), #742 (merged 2027-01-02)
- **Remaining:** closing #168 (todo-other IS8); the size and validity follow-up of the kept multipolygons belongs to BUG21.

`merge_place` read WKT only when it began `POINT` or `POLYGON`, so a MULTIPOLYGON never won, and `WofMapper` turned a real multipolygon into nothing. #738 makes `merge_place` treat a MULTIPOLYGON as an area (and read GeoJSON Features and geometries); #742 keeps a real WoF multipolygon as a MULTIPOLYGON.

### BUG28. DNB: the depiction label reads `pn` before it is bound

- **Ids:** `BUG28` (assessment bugs)
- **Done:** PR #731 (merged 2027-01-02)

An entity with a `depiction` and no `preferredName` was NameError. Both image labels now use the record's `_label` (empty when there is none).

### BUG29. DNB: `periodOfActivity` works by accident

- **Ids:** `BUG29` (assessment bugs)
- **Done:** PR #731 (merged 2027-01-02)

The split relied on bare `except`s hiding an unbound name and AttributeErrors. It now takes the first value of a list and splits only when the value gives exactly two parts.

### BUG30. Getty: `broader` is tested on the incoming `rectype`

- **Ids:** `BUG30` (assessment bugs)
- **Done:** PR #714 (merged 2027-01-02)

`AatMapper.transform` tested the incoming `rectype` (None when not given) instead of the guessed class, so such AAT records got no `broader`. It now tests `topcls.__name__`.

### BUG31. Getty fetcher: a 200 that is not a list returns `{"data": None}`

- **Ids:** `BUG31` (assessment bugs)
- **Done:** PR #714 (merged 2027-01-02)

After the fallback request a 200 with a JSON object fell through to `{"data": None, ...}`, which the acquirer then tried to map. The fetcher now returns None for a 200 that is not a replacement list.

### BUG32. Getty: Ulan and Tgn mappers emit nameless records

- **Ids:** `BUG32` (assessment bugs)
- **Done:** PR #714 (merged 2027-01-02)

`UlanMapper` and `TgnMapper` ignored `do_common`'s None for a record without names. Both now `return None` when `do_common` does (Rob: "drop nameless records"), as `AatMapper` did.

### BUG33. YPM: a Name's content is read before nameless names are dropped

- **Ids:** `BUG33` (assessment bugs)
- **Done:** PR #726 (merged 2027-01-02)

The Place block read `n["content"]` before `drop_without(data["identified_by"], "content")`, a KeyError for a nameless Name. The drop now comes first.

### BUG34. GBIF: a taxon with no rank or no name raises

- **Ids:** `BUG34` (assessment bugs)
- **Done:** PR #735 (merged 2027-01-02)

`data['rank'].lower()` and `names[0]` were unguarded. A rankless taxon now maps without a rank classification, a nameless one returns None (and the `""` language lookup, which gave Serbo-Croatian, was fixed for GBIF).

### BUG35. GBIF: the fetcher that adds descriptions is not the configured one

- **Ids:** `BUG35` (assessment bugs)
- **Done:** PR #735 (merged 2027-01-02); pipeline-configs #90
- **Remaining:** pipeline-configs #90 open (names `sources.gbif.fetcher.GBIFFetcher`); the filtering decision before a refetch: see the to-do entry BUG35 (follow-up).

Option (a), as Rob chose: `GBIFFetcher` (two more API calls for descriptions and alternate ids) and the two mapper blocks were fixed and tested so that descriptions and alternate ids reach the record; three requests per taxon.

### BUG36. Pleiades: `guess_type` returns classes, `transform` compares strings

- **Ids:** `BUG36` (assessment bugs), `CP-2`, `CP-3`, `CA-0.18` (outstanding); also `BUG16`, `CA-2.148`
- **Done:** PR #736 (merged 2027-01-02)

A record mapped with no `rectype` returned None (a class is never `"Place"`; `guess_type` was given the wrapper), and `rectype == "Type"` called a missing `parse_concept`. Now `rectype = self.guess_type(record["data"]).__name__`, and the Type branch returns None with `event("maps", ..., failure="pleiades_types_unmapped")`; place types stay deferred.

#### The same item in earlier reviews (outstanding.md): CP-2. Pleiades `transform` calls a `parse_concept` that does not exist; `guess_type` returns classes, `transform` compares strings

- **Ids:** `CP-2`, `CP-3`, `CA-0.18`, `CA-2.148` (outstanding), `BUG36` (assessment bugs; also its BUG16 under an earlier draft's numbers)
- **Done:** PR #736 (merged 2027-01-02)

`transform` now turns `guess_type(record["data"])`'s class into its name before comparing, and the `"Type"` branch returns None with a `maps` event (`failure="pleiades_types_unmapped"`) instead of calling the missing `parse_concept`. Mapping the place types themselves stays deferred by Rob.

### BUG39. Wikidata: `P131` is appended to the row's own `P361` list

- **Ids:** `BUG39` (assessment bugs)
- **Done:** PR #708 (merged 2027-01-02)

`process_place` extended the datacache row's `P361` list in place. Now `broader = list(data.get("P361", [])) + list(data.get("P131", []))`.

### BUG40. Wikidata: a class with no `process_` method raises

- **Ids:** `BUG40` (assessment bugs)
- **Done:** PR #708 (merged 2027-01-02)

`getattr(self, f"process_{typ}")` with no default raised AttributeError. It now defaults to None and emits `event("maps", ..., failure="no_class_handler")` and returns None.

### BUG41. Wikidata: `q123` is handled three ways

- **Ids:** `BUG41` (assessment bugs)
- **Done:** PR #708 (merged 2027-01-02)

`fix_identifier` and `make_fetch_uri` upper-cased a lower-case id but `validate_identifier` refused it. One `WdFetcher.canonical_identifier` is now used by all three, so lower-case ids are accepted everywhere.

### BUG42. Wikidata `guess_type`: two properties are counted twice

- **Ids:** `BUG42` (assessment bugs)
- **Done:** PR #746 (merged 2027-01-02)
- **Remaining:** the mapping comparison / `guess_type` count on databox_dev is still owed (it was unreachable when the PR was made).

The Place signal list had `"P2046"` and `"P1566"` twice each, doubling their vote. Rob chose to remove the duplicates (2027-01-01): each Place property is one vote.

### BUG43. WoF: the duplicate-point removal does nothing

- **Ids:** `BUG43` (assessment bugs)
- **Done:** PR #747 (merged 2027-01-02)
- **Remaining:** the wof mapping comparison on databox_dev is still owed.

The old loop ran over the wrapped ring and removed nothing (BUG21 deleted it). Option (b), as Rob chose (2027-01-01): `WofMapper.simplify_ring` drops a point equal to the one before it after rounding, for every ring.

### BUG44. WoF: integer coordinates read as "not a polygon"

- **Ids:** `BUG44` (assessment bugs)
- **Done:** PR #742 (merged 2027-01-02)

`type(coords[0][0]) != float` took an integer ring for a multipolygon. Done as part of BUG21: `is_ring` tests `isinstance(..., (int, float))`, pinned by `test_a_polygon_in_integers_is_a_polygon`.

### BUG46. `lux validate --strict` counts records with no schema as "invalid"

- **Ids:** `BUG46` (assessment bugs), `CP-9` (outstanding)
- **Done:** PR #749 (merged 2027-01-02)

The `--strict` failure message summed invalid and no-schema records and called them all "invalid record(s)". The message now names both counts ("N invalid record(s), M with no schema"), each left out when zero; the exit status is unchanged.

#### The same item in earlier reviews (outstanding.md): CP-9. `lux validate --strict` counts records with no schema as "invalid"

- **Ids:** `CP-9` (outstanding), `BUG46` (assessment bugs)
- **Done:** PR #749 (merged 2027-01-02)

The `--strict` failure now names both counts ("N invalid record(s)", "M with no schema"), each left out when zero, instead of adding records with no schema to "invalid".

### BUG47. GeoNames and VIAF record totals are numbers in the code

- **Ids:** `BUG47` (assessment bugs)
- **Done:** PR #750 (merged 2027-01-02)

`GnLoader` overwrote a configured `totalRecords` with 12363290; `ViafLoader` defaulted to 14000000. Rob chose to do it on its own (2027-01-01): both numbers are the class attribute `DEFAULT_TOTAL`, used only when `totalRecords` is not set (progress bar only).

### BUG49. Getty: the statement's language is the last short code, the name's the first

- **Ids:** `BUG49` (assessment bugs)
- **Done:** PR #752 (merged 2027-01-02)
- **Remaining:** the count (statements whose language `_label` list has two short codes mapping to different languages) and the aat/ulan/tgn mapping comparison on databox_dev are still owed (Rob: "the count waits on databox_dev").

The statement's language loop lacked the name loop's `break`, so it took the last short code. It now breaks after the first, as names do.

### BUG50. Getty: `broader` is appended to the row's own `part_of` list

- **Ids:** `BUG50` (assessment bugs)
- **Done:** PR #752 (merged 2027-01-02)
- **Remaining:** the aat/tgn mapping comparison (expected zero diff) on databox_dev is still owed.

`AatMapper.transform` and `TgnMapper.transform` extended the datacache row's `part_of` list. Both now build `brdrs = list(brdrs) + list(brdrs2)`.

### BUG51. BnF: a Person's gender is read from the whole document

- **Ids:** `BUG51` (assessment bugs)
- **Done:** PR #753 (merged 2027-01-02)
- **Remaining:** the bnf mapping comparison on databox_dev is still owed.

`handle_person` read `//foaf:gender`, which lxml takes from the document root. It now reads `./foaf:gender/text()`, relative to the record's own description.

### BUG52. BnF: `transform` returns None for XML that does not parse, with no event

- **Ids:** `BUG52` (assessment bugs)
- **Done:** PR #753 (merged 2027-01-02)

A missing `xml` key and unparseable XML were answered silently as a redirection. `BnfXmlMapper.transform` now emits `event("maps", ..., failure="no_xml")` or `failure="unparseable_xml"` before returning None; a document with no matching root (a redirection) stays silent.
