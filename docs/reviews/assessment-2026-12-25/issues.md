# Issues, new datasets and Wikipedia descriptions (2026-12-25)

Proposals only. Nothing here is implemented, and nothing starts until Rob has
approved it. The tasks for implementing agents are in `issues-tasks.md`,
with the same numbers; the draft comments for GitHub are in
`issue-comments.md` and are not posted until Rob approves them. The index of
the whole assessment, with the register of items that appear in two
fragments, is `README.md` in this directory.

Paths are relative to `lux_pipeline/` unless they start with `docs/`,
`tests/`, `.github/` or `pipeline-configs/`. Line numbers are from `main` at
`f3e9c633` and will move. "Read" means I read the lines cited while writing
this; "per the report" means the reviewer's report says so and I did not
re-read it (listed at the end).

Every open issue and every dataset has an item of its own below, whatever its
recommendation, so that each can be approved or refused by number.

## Summary

**What was assessed.** The 42 issues open on 2026-12-24: 15 dataset proposals
and 27 others, each against the code; and the question of taking descriptions
from Wikipedia. Rob closed #2 (OpenStreetMap), #8 (Bionomia) and #11 (GADM) on
2026-12-25; they are recorded as DS13-DS15.

**Main findings.**

1. Eleven issues are already done or overtaken by the design and can be
   closed with a comment (IS19-IS27, DS8, DS12); two more close after one
   check each (IS9 #162, IS10 #187).
2. Two datasets are mostly built and need finishing, not starting: ISNI
   (DS1: code and tests are on main; the dump is reachable on OCLC's host
   without the Cloudflare challenge; no configuration record exists) and
   Pleiades (DS2: record exists, `disabled`; the mapper cannot run).
3. Two new sources are worth doing, both small: Nomenclature (DS3) and BNCF
   (DS4, which waits on two things).
4. **#227 cannot be done as the report proposed.** Getty's endpoint has no
   `skos:exactMatch` triple at all (I asked it on 2026-12-25: count 0), and
   the Linked Art record of the issue's own example has no Wikidata link. See
   IS3.
5. Six issues are bugs with a known cause (IS1, IS2, IS6, IS7, IS8, and the
   finding inside IS9). The bugs fragment owns their PRs (BUG1, BUG5,
   BUG19, BUG20 and BUG21, BUG27); they are written out here as well because
   each is an open issue Rob must decide on. Each is marked "duplicate of
   BUG<n>" at its head; the decision about the *issue* (close it, comment
   on it) stays here.
6. Wikipedia: the premise does not hold on the data (every merged record
   with an enwiki article already has a Wikidata description). What could be
   added is a paragraph in place of a line for 0.55-0.85M records, and the
   licence (CC BY-SA 4.0 against CC0) decides it before any design (WP1).

**Count.** 47 items: 15 DS, 28 IS (IS28 added at assembly), 4 WP. By
priority: 5 at priority 1 (IS3 and IS16 only once Rob has answered), 5 at
priority 2, 19 at priority 3, and 18 with none: the eleven closures (DS8,
DS12, IS19-IS27) and the three issues already closed (DS13-DS15) need no
work; WP1 is a decision; WP2 to WP4 have no priority until it is answered.
By recommendation:

| Group | Items | Count |
|---|---|---|
| Do now | DS1, DS2a, DS3, IS1, IS2, IS4, IS5, IS6, IS7, IS8, IS11, IS12 | 12 |
| Do after a decision or a precondition | DS2b, DS4, IS9, IS10 | 4 |
| Ask Rob (no work can be specified until answered) | IS3, IS13, IS14, IS15, IS16, WP1 | 6 |
| Defer | DS5, DS6, DS7, DS9, DS10, DS11 | 6 |
| Keep open, no work | IS17, IS18 | 2 |
| Close with a comment | DS8, DS12, IS19-IS27 | 11 |
| Don't (a finding, written out) | IS28 | 1 |
| Already closed | DS13, DS14, DS15 | 3 |
| Only if WP1 is answered yes | WP2 (recommended design), WP3, WP4 (not recommended) | 3 |

(IS7 is fixed by IS6's PR; it is counted with "do now". 12 + 4 + 6 + 6 + 2 +
11 + 1 + 3 + 3 = 48 because DS2 is counted twice, as DS2a and DS2b. Of the
"do now" items, IS1, IS2, IS6, IS7 and IS8 are implemented through their
bugs-fragment items.)

## Issue triage: all 42 open issues

Priority: 1 = do first, 2 = worth doing, 3 = when convenient, `-` = no work.

| # | Title | Recommendation | Priority | Item |
|---|---|---|---|---|
| 1 | Add Swedish National Library as a source | defer | 3 | DS5 |
| 2 | Add Open Street Map as a source | CLOSED 2026-12-25 (Rob) | - | DS13 |
| 4 | Add Nomenclature as a source | do now | 3 | DS3 |
| 5 | Add Europeana as a source | defer | 3 | DS6 |
| 8 | Consider Bionomia as a source | CLOSED 2026-12-25 (Rob) | - | DS14 |
| 10 | Add kulturnav, SOCH as sources | defer | 3 | DS7 |
| 11 | Investigate GADM as a source | CLOSED 2026-12-25 (Rob) | - | DS15 |
| 12 | Japan authority data is almost never reached | close | - | IS19 |
| 13 | Implement incremental update processing | close | - | IS20 |
| 17 | Add BNCF as source | do, after two preconditions | 3 | DS4 |
| 25 | Stopping collector after a given distance | ask Rob | 2 | IS13 |
| 26 | Maintain history of ID merges | do now (one decision) | 2 | IS4 |
| 27 | Prevent links from cross-class reconciled records | ask Rob | 3 | IS14 |
| 30 | Investigate voting in merger | keep (research) | 3 | IS17 |
| 48 | Should reconciler trust an existing equivalent? | do now (opt-in key) | 2 | IS5 |
| 60 | Use super() | do now | 3 | IS11 |
| 79 | Add reconciliation order to configs | ask Rob | 3 | IS15 |
| 97 | Merge Spinque/VGWW additions back to YUAG | close | - | DS12 |
| 99 | Consider datasets from NL | close, re-scope | - | DS8 |
| 109 | Consider Pleiades as new dataset | do now (places); types after a decision | 2 | DS2 |
| 162 | Ghost records | close as superseded; new issue for what remains | 2 | IS9 (bug: BUG27) |
| 168 | Refactor polygon merging code | do now | 3 | IS8 (bug: BUG20, BUG21) |
| 170 | Pipeline dropping some name classifications | do now, by #247's fix | 3 | IS7 (bug: BUG19) |
| 187 | BNE source needs refactoring | close after one check | 3 | IS10 (bug: BUG7) |
| 197 | Logic error in reference manager | close | - | IS21 |
| 209 | Internal/external as configuration | close | - | IS22 |
| 211 | Document the 3 ways LUX gets data | close | - | IS23 |
| 212 | Determine if AAT references are Periods | close | - | IS24 |
| 213 | Compressed CSV versions of reconciliation indexes | close | - | IS25 |
| 215 | Wikidata still not finding correct class | keep | 3 | IS18 |
| 218 | Add internal/external flag to triples | close | - | IS26 |
| 223 | Incorporate YAGO into Wikidata guesser | defer (measure first) | 3 | DS9 |
| 227 | Get exactMatch from AAT | ask Rob (source of the data is gone) | 1 | IS3 |
| 228 | National Library of Korea | defer | 3 | DS10 |
| 229 | CERL | defer | 3 | DS11 |
| 244 | ISNI | do now | 1 | DS1 |
| 246 | null concept id | do now | 1 | IS1 (bug: BUG1) |
| 247 | Records should not have empty arrays | do now | 3 | IS6 (bug: BUG19) |
| 248 | Adjust criteria for new data sources | do now | 3 | IS12 |
| 249 | Populate empty sort name | close | - | IS27 |
| 250 | Set data transcluded to works | ask Rob | 1 once known | IS16 |
| 394 | Allow new YPM place part_of hierarchies | do now (two decisions) | 1 | IS2 (bug: BUG5) |

---

## A. New datasets (DS)

**What a source needs** (read: `docs/codebase.md` "Where new code goes";
`sources/wikidata/base.py`; `config_schema.py:685-703`). A record in
pipeline-configs `subs/sources_cache/<name>.json` with `namespace`, `matches`,
`merge_order`, `input_files` (the dump, typed for the loader DSL), optionally
`fetch`, and the `*Class` keys; classes in `sources/<name>/` extending
`process/base/` (`Loader`, `Mapper`, ...). Links from Wikidata need three
entries in `sources/wikidata/base.py`: `PREF_MAP` (property -> index key
prefix), `NAMESPACE_PREFIXES` (namespace -> the same prefix) and
`EQUIVALENT_URIS` (property -> the URI the Wikidata mapper emits as
`equivalent`), plus `wikidata_property` on the source record
(`config_schema.py:701`), which `lux config check` compares with `PREF_MAP`
(`config_checks.py:214-245`). The Wikidata datacache keeps every claim (per
the report), so a new property needs no reload of Wikidata, but the Wikidata
`reconcile_id` index and recordcache change when the tables do.

**Rule kept throughout:** `skos:exactMatch` only, never `closeMatch`
(`sources/lc/equivalents.py:11-19`, `artifacts/pairs.py:302`; decided
2026-12-07/09).

**Purpose (#248).** Each item states what LUX gains. Where the issue gave no
purpose, that is said.

### DS1. ISNI: configure the source that is already on main (#244) (priority 1)

**Now.** The code is merged and unused. `sources/isni/downloader.py`
(`IsniDownloader`, `flatten`, `iter_documents`) and `sources/isni/mapper.py`
(`IsniMapper`), with `tests/test_isni.py` (read: the files exist; mapper read
by its header only). There is no `pipeline-configs/subs/sources_cache/isni.json`
(read: directory listing). The downloader's docstring ends: "Not configured:
isni.org answers automated clients with a Cloudflare challenge, so these
downloads fail until it is reached another way." In `sources/wikidata/base.py`,
`PREF_MAP` has `"P213": "isni"` and `NAMESPACE_PREFIXES` has
`"http://isni.org/isni/": "isni"`, but `EQUIVALENT_URIS` has no `P213`, so a
Wikidata record does not name its ISNI as an `equivalent`. The live
`system.json` lists `isni.org/isni` in `other_external_matches` and rewrites
`https://isni.org/isni/` and `http://isni-url.oclc.nl/isni/` to
`http://isni.org/isni/` (read). So ISNI URIs from VIAF, ORCID and ROR survive
in records today as equivalents nobody resolves.

**Problem.** A CC0 authority with 2,588,853 Wikidata links (P213, counted
2026-12-25) and links to LC, BnF, Wikidata and NLK is three-quarters built and
does nothing. The blocker in the docstring is out of date: the same dumps are
on OCLC's host, `https://isni.oclc.org:2443/isni/public_export/ISNI_persons.jsonld.gz`
(1,000,334,039 bytes, 2026-04-24) and `ISNI_organizations.jsonld.gz`
(168,664,770 bytes, 2026-04-25), which answered 200 to a generic client with
no challenge, and a ranged read showed the shape `iter_documents` expects
(report, 2026-12-25). One code gap: those files are gzipped, and `flatten`
opens its source with `open(src, "rb")` (read), so it would feed gzip bytes to
the JSON decoder.

**Proposed.** Two PRs.

- **DS1a (code, a fix with no effect until configured).**
  `flatten` opens `src` through `gzip` when its first two bytes are
  `1f 8b` (by content, not by name: `IsniDownloader.process` saves the
  download as `<path>.jsonld` whatever the URL ends in). A test with a small
  gzipped dump. `"P213": "http://isni.org/isni/{ident}"` added to
  `EQUIVALENT_URIS`. The downloader docstring's last paragraph and its
  example URLs corrected. `docs/modules.md` gets a `sources/isni/` section if
  it has none (there is none in the section list I grepped).
- **DS1b (pipeline-configs, then a full-size run on databox_dev).** The
  record:

  ```json
  {"name": "isni", "type": "external",
   "namespace": "http://isni.org/isni/", "matches": ["isni.org/isni/"],
   "wikidata_property": ["P213"], "merge_order": 60,
   "downloaderClass": "sources.isni.downloader.IsniDownloader",
   "mapperClass": "sources.isni.mapper.IsniMapper",
   "dumps_dir": "isni",
   "input_files": {"records": [
     {"url": "https://isni.oclc.org:2443/isni/public_export/ISNI_persons.jsonld.gz",
      "path": "isni-person.jsonl.gz", "type": "lines.gz/tabjson"},
     {"url": "https://isni.oclc.org:2443/isni/public_export/ISNI_organizations.jsonld.gz",
      "path": "isni-organization.jsonl.gz", "type": "lines.gz/tabjson"}]}}
  ```

  and `isni.org/isni` removed from `other_external_matches` (the source's
  `matches` now covers it; the two rewrites stay). No `fetch`: `isni.org`
  per-record URLs answer 403 to an automated client, so the datacache is the
  only route (as for wikimedia). No reconciler and no index: ISNI is used as
  an equivalence hub, reached when a record already names an ISNI URI
  (Wikidata through P213 after DS1a, VIAF, ORCID, ROR). An external record
  is merged only when reached from an internal one, so ISNI's millions of
  other records make no LUX records.

  Outline per the brief: dump type `lines.gz/tabjson` (after the downloader's
  rewrite); namespace `http://isni.org/isni/`; mapper `IsniMapper` (Person,
  Group); no reconciliation index; `EQUIVALENT_URIS` line above;
  `wikidata_property: ["P213"]`; licence CC0 1.0; size 1.17 GB compressed,
  about 15-20 GB of JSON-LD (inferred from the docstring's "about 20 GB");
  refreshed every 6 months.

**Benefit.** Purpose (#248, from the issue): authority control and
cross-links for people and organisations. Concretely: an ISNI record's
`owl:sameAs` and `madsrdf:isIdentifiedByAuthority` links (LC, BnF, Wikidata)
join clusters that today share only an unresolved ISNI URI; names and dates
from ISNI reach the merged record.

**Risk: M.** DS1a changes the Wikidata recordcache for every item with P213
(one more `equivalent`); with no `isni` source configured that URI already
passes `canonicalize` through `other_external_matches`, so reconcile sees one
more unresolved URI per record and identify may join two records that both
name the same ISNI (that is the purpose, and it is also where a wrong ISNI on
Wikidata now merges two people). DS1b changes reconcile, identify and merge
output wherever an ISNI record is reached. Measured, not assumed: the ycba
reconcile comparison and an identify run on fixed assertions (tasks). The OCLC
URL is not ISNI's documented stable path; if it moves, the challenge is back.

**Decision.** (1) Approve DS1a and DS1b. (2) ISNI's role: equivalents only,
no name matching, no index (recommended), or a `reconcile_id` index over its
links as LC has. (3) `merge_order`: 60 is a placeholder after the national
libraries; Rob sets it. (4) Whether ISNI's names (often many, in catalogue
form) should reach merged records at all, or the mapper should keep only one;
recommended: as mapped, then look at ten merged records on databox_dev.

### DS2. Pleiades: finish the source (#109) (priority 2)

**Now.** `pipeline-configs/subs/sources_cache/pleiades.json` exists with
`"disabled": true`, namespace `https://pleiades.stoa.org/places/`,
`wikidata_property: ["P1584"]`, `fetch`, `merge_order: 100`, loader, mapper
and downloader classes, and two `input_files` (`place-types.ttl` as
`ttl/other`; `pleiades-places-latest.json.gz` as `graph.gz/raw`) (read).
`PREF_MAP`, `NAMESPACE_PREFIXES` and `EQUIVALENT_URIS` all have P1584 (read),
so Wikidata records already name Pleiades URIs. `PleiadesLoader` adds a `ttl`
container (`sources/pleiades/loader.py:24-30`, read). The mapper cannot run:
`PleiadesMapper.transform` (`sources/pleiades/mapper.py:204-214`, read)
compares `rectype` with the strings `"Place"` and `"Type"` after
`guess_type` returns classes, and calls `self.parse_concept`, which does not
exist ("NOTE: there is no parse_concept yet (parse_types is not wired in)").
Place types are written as `classified_as`
`https://pleiades.stoa.org/vocabularies/place-types/<x>` (per the report),
a namespace no source's `matches` covers, so `canonicalize` drops them. No
test calls the mapper.

**Problem.** 41,480 ancient places (CC BY 3.0, a 137 MB daily JSON dump) are
loaded by nothing. The two mapper bugs (rectype compared with strings;
missing `parse_concept`) are one item in the bugs fragment, BUG36: this item
depends on it and does not specify it again.

**Proposed.** Two PRs after BUG36.

- **DS2a (places).** A mapper test over one real place JSON (the gap that let
  the bugs through); confirm the base fetcher works with the configured
  `fetch` (`https://pleiades.stoa.org/places/{identifier}/json`, JSON); the
  downloader test moved off `docs/sample_config` onto `webui_fixtures`
  (CLAUDE.md: never build tests on the sample config). pipeline-configs:
  `"disabled"` removed. No reconciler and no index: `tgn` has neither in its
  live record (read) and `wof` and `geonames` likewise (per the report);
  ancient toponyms are too ambiguous for name matching (issue comment
  2024-12-10). Pleiades places reach LUX through Wikidata's P1584 (15,525
  items) and through the Wikidata URIs the Pleiades mapper emits.
- **DS2b (place types), after Rob's decision.** Recommended: a second source
  record, `pleiades_types`, namespace
  `https://pleiades.stoa.org/vocabularies/place-types/`, `matches`
  `pleiades.stoa.org/vocabularies/place-types/`, `wikidata_property:
  ["P2938"]`, the same `PleiadesLoader` reading only the `ttl` entry, and the
  mapper's `parse_types` as that source's `transform` (a
  `PleiadesTypeMapper(PleiadesMapper)` whose `transform` calls
  `parse_types`). The `place-types.ttl` entry moves from `pleiades.json` to
  the new record. `P2938` added to `PREF_MAP`, `NAMESPACE_PREFIXES` and
  `EQUIVALENT_URIS`. The alternative is one source whose `matches` covers
  both namespaces with identifiers of two forms (`579885`,
  `place-types/settlement`): fewer records, but one mapper deciding the class
  from the identifier's shape and one namespace that is really two.

  Outline: dump types `graph.gz/raw` (places) and `ttl/other` (types);
  mappers as above; no index; licence CC BY 3.0 (attribution: the Pleiades
  URI stays in `equivalent`; confirm that is enough); 137 MB + 116 KB;
  237 type concepts, 166 with `owl:sameAs` to AAT or Wikidata.

**Benefit.** Purpose (the issue): ancient and extinct places for YUAG, YPM
and library records that name ancient sites. Gain: names in ancient
languages, coordinates and time-bound names on the Wikidata-linked places
LUX already has; with DS2b, place types that resolve.

**Risk: M.** Output changes only once the source is enabled: load (a new
datacache), then reconcile and merge for every record whose cluster gains a
Pleiades member. TGN overlap is large and unlinked: a Pleiades place joins a
cluster only through Wikidata.

**Decision.** (1) DS2a: approve. (2) DS2b: one source or two (recommended:
two), and whether the place types are wanted now (memory, 2026-12-22:
"Pleiades types deferred too"). (3) Whether CC BY 3.0 attribution by URI is
acceptable.

### DS3. Nomenclature for Museum Cataloging: a new source (#4) (priority 3)

**Now.** No code, no record. `PREF_MAP` has no P7749 (read).

**Problem.** None in the pipeline. The dataset is available: JSON-LD 124 MB
(`https://nomenclature.info/dataset/datadump.jsonld`), Turtle 64 MB, RDF/XML
132 MB, "updated daily", no registration, CC BY 4.0 (stated on AASLH's page,
not in the dump). The report read the Turtle: 15,464 `skos:Concept` at
`https://nomenclature.info/nom/<id>`, labels in en/fr/es, `skos:broader`,
13,259 `skos:exactMatch` to AAT and 4,880 to Wikidata. Wikidata P7749 has
6,070 items.

**Proposed.** Source `nomenclature`, external.

- Loader: `NomenclatureLoader(Loader)` in `sources/nomenclature/loader.py`
  over the JSON-LD through the DSL's `graph` container (`graph/raw`:
  "a JSON-LD document; each item of its top-level `@graph` array is a
  member", `process/base/loader.py`, read), keeping only items typed
  `skos:Concept` (`should_process_item`) and identifying each by the last
  segment of its `@id` (`extract_identifier`). **Not verified:** that the
  JSON-LD has a top-level `@graph` and whether a concept's `skos:definition`
  is nested or a separate node (the report read the Turtle, where it is a
  node of its own). If the JSON-LD is not in that shape, stop and ask: the
  DSL has no Turtle container outside `PleiadesLoader`'s, and a second one
  is a base-class question. `iterate_graph` reads the whole document into
  memory in each worker (`json.load`, read): 124 MB of JSON per worker is
  acceptable for a one-off load.
- Mapper: `NomenclatureMapper(Mapper)` -> `model.Type`: names per language,
  `broader`, `equivalent` from `skos:exactMatch` only (AAT, Wikidata),
  definition as a `Description`.
- Linking: the dump's 13,259 AAT links are on the Nomenclature side, so an
  AAT record does not know them. Recommended: a pairs artifact rather than a
  reconciler, because that is what the pairs store is for (`sameAs` pairs
  that reconcile follows, as `bnf_links` and `dnb_mappings` do, read):
  `nomenclature_links`, a member of `pairs`, generated from the source's
  datacache. That needs a generator that reads a datacache, which I have not
  confirmed exists; the alternative with existing classes is a
  `reconcile_id` index and `LmdbReconciler`, as `lcsh`, `lcnaf`, `viaf` and
  `wikidata` have (read: the four live records with `reconcile_id`). The
  task takes the second unless Rob prefers the first.
- `sources/wikidata/base.py`: `"P7749": "nomenclature"` in `PREF_MAP`,
  `"https://nomenclature.info/nom/": "nomenclature"` in `NAMESPACE_PREFIXES`,
  `"P7749": "https://nomenclature.info/nom/{ident}"` in `EQUIVALENT_URIS`.
- pipeline-configs companion: `nomenclature.json` (namespace
  `https://nomenclature.info/nom/`, `matches: ["nomenclature.info/nom/"]`,
  `wikidata_property: ["P7749"]`, `merge_order` after AAT's 10, `input_files`
  with the JSON-LD URL), checked with `lux config check`.

**Benefit.** Purpose (#248): equivalents and en/fr/es labels for object-type
concepts, in the vocabulary US and Canadian history museums catalogue with.
For Yale's own records the gain is a link and labels on AAT concepts LUX
already has, no new data. That is a weak purpose; it is recommended because
it is the cheapest of the proposals (about 250 lines, 2 days) and exercises
the "new source" path end to end.

**Risk: L.** A new source: no output changes until its record is added; then
AAT-classified concepts gain a member (reconcile onward). A wrong exactMatch
in the dump joins two AAT concepts through one Nomenclature record;
different-from pairs still apply.

**Decision.** (1) Is the purpose enough to do it now? (recommended: yes, at
priority 3). (2) CC BY 4.0 attribution by the source URI in `equivalent`:
acceptable? (3) Linking by a `reconcile_id` index (recommended for now) or a
pairs artifact.

### DS4. BNCF Nuovo soggettario: a new source, after two preconditions (#17) (priority 3)

**Now.** No code, no record. LC links to BNCF only as
`hasCloseExternalAuthority`, which `sources/lc/equivalents.py` drops except
for one Wikidata URI (read, lines 11-19 and 56-61). BNCF's own record
(`https://thes.bncf.firenze.sbn.it/datiRJ.php?id=5713`) gives its links to
LC, GND, BnF, BNE and Wikidata as `skos:closeMatch` too (report).

**Problem.** The issue's entry point ("LC now references them from their
records", 2025-03-07) is a close match on both sides, so under the rule
decided on 2026-12-07/09 it is not an equivalence. The only exact bridge is
Wikidata P508 (18,613 items). The dump URL is not known: BNCF's data page is
behind a Cloudflare challenge (report, 2026-12-24); the term count (78,150)
is Wikipedia's. The per-record JSON has the key `"skos:closeMatch"` twice, so
`json.loads` loses one.

**Proposed.** Not started until (a) Rob decides the close-match question and
(b) someone reads the data page in a browser and records the SKOS dump URL.
Then: source `bncf`, external, namespace `http://purl.org/bncf/tid/`,
`matches: ["purl.org/bncf/tid/"]`; loader over the SKOS RDF/XML dump parsed
with `process/utils/safe_xml` (the nearest sibling is `sources/bnf/loader.py`,
which reads RDF/XML that way, read); `BncfMapper(Mapper)` -> `model.Type`
with Italian labels, `broader`, scope note as a `Description`, and
`equivalent` only from links the decision allows; `fetch`
`https://thes.bncf.firenze.sbn.it/datiRJ.php?id={identifier}` only if a
fetcher is wanted (it needs a duplicate-key-tolerant parse; recommended: no
`fetch`, datacache only); no index; `"P508"` in the three Wikidata tables with
template `http://purl.org/bncf/tid/{ident}`; `wikidata_property: ["P508"]`;
pipeline-configs companion `bncf.json`. Licence CC BY 4.0. Size: tens of MB
(not verified).

**Benefit.** Purpose (#248): Italian labels and scope notes on subject
concepts LUX already has, for Italian-speaking users and YUL's Italian
collections. With the recommended answer to (a), on at most the 18,613
Wikidata-linked terms.

**Risk: L** as recommended (Wikidata bridge only). **H** if close matches are
taken as equivalents: that is what chained distinct entities into one cluster
in the 2026-12-07 build.

**Decision.** (1) Close matches: keep the rule and bridge through Wikidata
P508 only (recommended), or a BNCF-specific exception in
`external_equivalents`. (2) Given (1), is 18.6k Italian-labelled concepts
enough purpose? If not, close #17. (3) Who gets the dump URL.

### DS5. LIBRIS, Swedish National Library (#1): defer (priority 3)

**Now.** No source. `PREF_MAP` has `"P5587": "snl"`, `NAMESPACE_PREFIXES` has
`https://libris.kb.se/`, and `other_external_matches` has `libris.kb.se/`
(read): Libris URIs survive as unresolved equivalents.

**Problem.** The issue's last comment (2026-12-22: "Can't find a data dump,
and API access is throttled / locked") is out of date. KB now publishes a
dump, `https://libris.kb.se/api/emm/full?selection=type:Agent&download=.ndjsonld.gz`
(331,187 agents; JSON-LD, one document a line; CC0), and a change feed (EMM,
Activity Streams 2.0), with per-record JSON-LD by content negotiation (report,
2026-12-24/25). But KB says of the dump listing that it "will NOT look like
this for long", and the gain is small: 150,670 Wikidata items carry P5587 and
73,090 of them already carry LC or ULAN; the Libris record's own
`exactMatch` points back to Wikidata.

**Proposed.** Nothing now. When unblocked: source `libris`, namespace
`https://libris.kb.se/`, `matches` `libris.kb.se/` and `libris.kb.se/auth/`,
dump as `lines.gz/json`, `fetch https://libris.kb.se/{identifier}/data.jsonld`,
a mapper from KBV (`Person`/`Organization` -> Person/Group), an
`OwnFeedHarvester` over EMM, `wikidata_property: ["P5587", "P906"]`.

**What would unblock it.** KB declaring the dump interface stable, and a
stated purpose with a count (Swedish names in YCBA/YUAG/YUL records that have
a Libris link and no LC, ULAN or VIAF: measurable from the Wikidata
datacache).

**Benefit.** Swedish name equivalents. **Risk:** none while deferred.

**Decision.** Defer (recommended) and post the status comment, which
corrects the 2026-12-22 comment; or close.

### DS6. Europeana (#5): defer (priority 3)

**Now.** No source, no table entries.

**Problem.** The dumps the issue names (4,545 weekly Turtle zips) are object
records. The entity collection that P7704 (167,017 items) points at has no
dump; it is served by the Entity API (key by registration; JSON-LD; 170,053
agents, 170,081 places, 3,320 concepts, 5,606 organisations). The agents come
from Wikidata and the places from GeoNames, which LUX has. Only the 3,320
concepts add anything: their `exactMatch` sets (AAT, LC, GND, BnF, BNE, NDL,
BNCF, Wikidata). The canonical `data.europeana.eu` URIs redirect to HTML
behind a Cloudflare challenge (report, 2026-12-24).

**Proposed.** Nothing now. If wanted later it is a harvester over the Entity
API's search pages for `type=concept` (about 34 pages of 100), not a loader,
and its output is better used as a pairs artifact (the exactMatch sets) than
as a source of records.

**What would unblock it.** A purpose for the 3,320 concepts' match sets (for
example: measured disagreement between them and LUX's clusters), an API key
registered to the project, and Rob's view on a harvester that needs a key.

**Benefit.** A second opinion on concept equivalence. **Risk:** none while
deferred.

**Decision.** Defer (recommended), or close as "agents and places add
nothing".

### DS7. KulturNav and SOCH / K-samsök (#10): defer (priority 3)

**Now.** No source, no table entries.

**Problem.** Neither has a dump. KulturNav: 533,959 published entities
(261,965 places, 73,124 persons, 34,872 organisations, 34,739 concepts) in
1,661 datasets; per-record JSON-LD without a key; licence set per record;
complete only by crawling `api/list/<dataset>`; API v2.0 due 2027. K-samsök:
122,678 person records, CC0, thin; search crawl only; a new platform in 2027.
Wikidata: P1248 81,177 items (17,059 also with LC or ULAN); P1260 318,299,
mostly monuments (report, 2026-12-24). Rob's comment of 2026-12-22: wait for
KulturNav's Linked Art release.

**Proposed.** Nothing now. When unblocked: source `kulturnav`, namespace
`http://kulturnav.org/` with `matches` for http and https, a harvester over
`api/list`, `fetch https://kulturnav.org/{identifier}.json-ld`, a loader that
keeps only records whose own `license` is CC0, PD or CC BY (as
`sources/wikimedia` does for images), `wikidata_property: ["P1248"]`. SOCH is
not proposed at all: thin agent records under one namespace per museum.

**What would unblock it.** KulturNav's Linked Art data being public (the
mapper then nearly disappears) and the 2027 API being out.

**Benefit.** Nordic artists' names and dates. **Risk:** none while deferred.

**Decision.** Defer (recommended), and split SOCH off as "not planned".

### DS8. Datasets from the Netherlands (#99): close and re-scope (priority: none; a comment, no code)

**Now.** No source. The issue is a link to the NDE dataset register and
names no dataset and no purpose.

**Problem.** The register is a catalogue (3,483 `dcat:Dataset`, SPARQL
without a key), not a dataset LUX would load. The candidates behind it are
RKDartists (P650, 117,897 Wikidata items), RKDimages (P350, 91,766) and the
KB's NTA (P1006, 601,828). RKD publishes one 10.7 GB gzipped N-Triples file
of its whole knowledge graph (ODC-BY 1.0, modified 2026-12-16) and
per-record JSON-LD at `https://data.rkd.nl/artists/{id}` (report, 2026-12-25).
The DSL has no container that groups N-Triples by subject.

**Proposed.** Close #99 with the facts. Open an issue for RKDartists only
when a purpose is measured: the number of Wikidata items the last build used
that carry P650 and none of P245 (ULAN), P214 (VIAF), P244 (LC). That count
is one query on databox_dev's Wikidata datacache and is the first step of any
future item.

**What would unblock RKDartists.** That count being large enough; RKD's
attribution wording confirmed (ODC-BY); and Rob's choice between a
subject-grouping N-Triples container in the DSL (a base-class change) and a
SPARQL CONSTRUCT harvest of artists only.

**Benefit.** One fewer issue with no action; a clear test for reopening.
**Risk:** none.

**Decision.** Close and re-scope (recommended), or keep with the `defer`
label and the status comment.

### DS9. YAGO 4.5 for the Wikidata class guesser (#223): defer, measure first (priority 3)

**Now.** `WdMapper.guess_type` (`sources/wikidata/mapper.py:121` on; read at
its head: "using P31 is not possible to determine the class ... need to use a
smell test by looking at properties") matches P31 against a table and then
counts property hits per class (per the report). #215 says it still
misclassifies. Per-item correction exists (entity judgments, IS18).

**Problem.** Nobody has measured how often the guesser is wrong, or whether
YAGO is right where it is wrong. YAGO 4.5 is a 12.4 GB zip, last released
2024-04-09, CC BY-SA 3.0; it types each entity under eight schema.org top
classes and maps to Wikidata by `owl:sameAs` or a `_Q<id>` name suffix. It
could separate Person / Group / Place; it cannot choose among Type, Material
and Language or among the creative classes (report).

**Proposed.** Nothing built now. Step 0, if Rob wants it: take 50
misclassified Wikidata items (from #215, the entity judgments' `type`
overrides and the AI `class_override` rows) and ask YAGO's SPARQL endpoint
for each one's class. If YAGO is right for most: an artifact
(`ArtifactGenerator`) that reads the YAGO facts and taxonomy files and
writes a `Q-id -> top class` table, compiled into a `CompiledStore` under
`indexes_dir`, consulted by `WdMapper.guess_type` before its own table. That
is a behaviour change in the mapper and changes the class of Wikidata
records, so the build's output from reconcile on.

**What would unblock it.** The 50-item measurement; and an answer to whether
choosing a class from CC BY-SA data makes the class a derived work that
cannot be published in CC0 records.

**Benefit.** Fewer wrong-class Wikidata records. **Risk: H** if built
(every reclassified record changes its typed key, so its YUID).

**Decision.** Defer with the measurement as the next step (recommended); or
close in favour of per-item overrides.

### DS10. National Library of Korea (#228): defer (priority 3)

**Now.** No source, no table entries. The issue gives one example record and
no purpose ("too many required fields :P").

**Problem.** The data exists (1,861,467 personal names, 156,236 corporate,
257,777 subjects; Turtle, RDF/XML, JSON; KOGL Type 1 and CC0; dated
2026-12-04) but the full files sit behind a form asking organisation and
purpose, with no direct URLs in the page. NLK's own interlinking counts (VIAF
1,037,110; LC names 188,154) mean most of its people are already reachable
through VIAF and Wikidata (P5034: 108,161 items) (report, 2026-12-25).

**Proposed.** Nothing now. When unblocked: source `nlk`, namespace
`http://lod.nl.go.kr/resource/` (the data URIs are http), a loader over the
Turtle dump once its shape is read, a mapper for the `nlon:`/`schema:` person
fields, equivalents from `owl:sameAs`, `wikidata_property: ["P5034"]`, no
index. About the size of the ISNI source.

**What would unblock it.** YUL asking for Korean authority coverage, with a
count of records that would gain; and a direct download URL from NLK
(nlklod@korea.kr).

**Benefit.** Korean-script names. **Risk:** none while deferred.

**Decision.** Defer (recommended).

### DS11. CERL Thesaurus (#229): defer (priority 3)

**Now.** No source, no table entries. The issue gives no purpose.

**Problem.** No dump was found and none was ever documented; `data.cerl.org`,
`thesaurus.cerl.org` and `documents.cerl.org` timed out on every attempt on
2026-12-25, and CERL's documentation pages are 404 since its site moved
(report). What is known is from 2018-2020 pages: RDF/XML per record by
`Accept`, a GND beacon file, an ODC-BY-like licence. Wikidata P1871 has
433,621 items, the most of any proposal but ISNI.

**Proposed.** Nothing now. When unblocked: source `cerl`, namespace
`https://data.cerl.org/thesaurus/`, a fetcher sending
`Accept: application/rdf+xml` parsed with `safe_xml`, a mapper for the three
kinds its id prefix names (`cnp` persons, `cnc` corporate, `cnl` places),
`wikidata_property: ["P1871"]`, and a `cerl_gnd` sameAs pairs artifact from
the beacon file.

**What would unblock it.** The host answering; CERL confirming a dump or
that bulk harvesting is acceptable; a stated purpose. The likely purpose is
strong and worth asking Beinecke about: printers and publishers of the
hand-press era named in YUL's rare-book imprints, which VIAF and LC cover
thinly.

**Benefit.** Early-modern imprint reconciliation. **Risk:** none while
deferred.

**Decision.** Defer (recommended); and whether someone should write to CERL
now.

### DS12. Van Gogh Worldwide (#97): close (priority: none; a comment, no code)

**Now.** No source. The issue asks for data VGWW holds about YUAG's Van Goghs
(letters, bibliography) to come back into LUX.

**Problem.** The data does not serve the purpose. The catalogue is 49
N-Triples files, 126 MB, CC0 or CC BY; the YUAG set is YUAG's own Linked Art
export (six objects); the artwork API adds nothing LUX lacks; letters are
recoverable only by joining two files through blank nodes; there is no
bibliography endpoint and no Wikidata property (report, 2026-12-25, agreeing
with the issue's 2024-08-20 comment). VGWW is neither a Yale unit nor an
authority, the two roles a source has.

**Proposed.** Close. The alternative, not recommended: a rule
(`artifacts/rules/base.py` `Rule`) that adds letter links to the six YUAG
records from the letters file: about 150 lines, and the only artifact in the
repository built for six records.

**Benefit.** None from the alternative that YUAG could not get by adding the
links to its own records. **Risk:** none.

**Decision.** Close (recommended), or the six-record rule.

### DS13. OpenStreetMap (#2): closed 2026-12-25 (priority: none; already closed)

**Now.** Closed by Rob, comment posted. Recorded for completeness: the only
full access is a 96.6 GB weekly planet file under ODbL (share-alike); the
record API is for editing and Nominatim is capped at one request a second;
names, Wikidata ids and coordinates already come from Wikidata, GeoNames,
TGN and WOF. **Problem / Proposed.** None. `PREF_MAP` keeps `"P402": "osm"`
with no namespace (the comment in `base.py` says so); removing it would
change the Wikidata index's rows for no gain. **Benefit / Risk.** None.
**Decision.** None needed.

### DS14. Bionomia (#8): closed 2026-12-25 (priority: none; already closed)

**Now.** Closed by Rob, comment posted. Its 18,118 public profiles are
identified by Wikidata Q-id or ORCID, both of which LUX has. **Problem /
Proposed.** None in the pipeline. One follow-up that is not a pipeline task:
the collector and determiner attributions for Yale Peabody's ten GBIF
datasets (1,594 person-dataset links, CC0 packages at
`bionomia.net/dataset/<gbifKey>/datapackage.json`) are YPM's to use in its
own specimen records. `PREF_MAP` and `NAMESPACE_PREFIXES` keep their
`bionomia` entries; left as they are. **Benefit / Risk.** None.
**Decision.** Whether Rob wants the package links sent to YPM (not written
here as a task).

### DS15. GADM (#11): closed 2026-12-25 (priority: none; already closed)

**Now.** Closed by Rob, comment posted. GADM 4.1 is licensed for academic
and non-commercial use with redistribution not allowed, and its units have
no URI. **Problem / Proposed / Benefit / Risk.** None; WOF remains the
polygon source (see IS8 for the polygons LUX drops today).
**Decision.** None needed.

---

## B. Issues (IS)

IS1, IS2, IS6, IS7, IS8 and the findings in IS9 and IS10 are bugs. The bugs
fragment owns their PRs; where both fragments carry a task for one of them,
the coordinator keeps one. They are written out here because each is an open
issue with a decision for Rob.

### IS1. A metatype node is written with `"id": null` (#246) (priority 1)

**Duplicate of BUG1 (bugs fragment); not implemented separately.** The two
recommend differently: this item recommends dropping the node with an
event, BUG1 the AAT URI as the node's id. Rob chooses once, at BUG1; the
PR is BUG1's. Posting the comment on #246 stays a decision here.

**Now.** `FinalMapper.check_for_metatypes` (`sources/lux/final/mapper.py:689-712`,
read): for each metatype of a classification,

```python
if not self.configs.is_qua(md):
    md = self.configs.make_qua(md, "Type")
mdy = self.idmap[md]
self.metatype_yuid_cache[md] = mdy
if not mdy in curr:
    data["classified_as"].append({"id": mdy, "type": "Type", "_label": "Metatype", ...
```

There is no check that `mdy` is a YUID.

**Problem.** When the idmap has no YUID for the metatype's typed key (the
issue's record: AAT 300250435), the node is exported with `"id": null`, its
AAT URI only in `equivalent`. A null id breaks consumers. Why the metatype
was never identified is not established: it is a referenced record that no
record of this build referenced directly.

**Proposed.** In `check_for_metatypes`, when `mdy` is None: do not append the
node, and `event("maps", ..., failure="metatype_unidentified", metatype=<AAT
URI>)` so the count is visible per build. A `None` is not cached as a YUID
(cache the miss separately so the idmap is not asked again per record). Then
read the event's counts after one build to find why those metatypes have no
YUID, which is the real fix and a second item if it is one.

**Benefit.** No null ids in exported records; the cause becomes measurable.

**Risk: L.** Export output changes for the affected records only (a node
absent where it was null). The final mapper is not a `timer.stage` block or a
phase loop.

**Decision.** Drop the node with an event (recommended: every other `id` in
a merged record is a YUID), or fall back to the AAT URI as the node's `id`
(the report's recommendation: the classification is kept, at the price of one
non-YUID id).

### IS2. YPM's place hierarchies are discarded (#394) (priority 1)

**Duplicate of BUG5 (bugs fragment); not implemented separately.** Same
key (`trust_place_hierarchy`), same two recommendations; BUG5 adds a third
decision (whether the key also lifts the only-parent rule in `Cleaner`).
The PR is BUG5's.

**Now.** Two places remove them. `Merger.pre_merge_fixes`
(`process/merger.py:293-309`, read): "Trash part_of from internal places if
there's a part_of from an external": for a Place, when any external member
has `part_of`, the internal members' `part_of` are deleted. And the final
mapper (`sources/lux/final/mapper.py:864-890`, read): "A Place's only parent
is dropped unless that parent has an external authority equivalent (WOF,
GeoNames, Wikidata, Getty, LoC, VIAF)".

**Problem.** Rob's issue (2026-11-12): YPM's new hierarchies "are much
better". A YPM place whose cluster has a TGN or GeoNames member loses YPM's
parent at merge; an internal-only YPM place with an internal-only parent
loses it in the final mapper.

**Proposed.** An optional source key `trust_place_hierarchy` (bool, default
false; `config_schema.py` `SOURCE`, beside `merge_order`).
`Merger.pre_merge_fixes` does not delete `part_of` from a record whose source
record sets it (`record["source"]` looked up in `self.config.internal`; `s`
for each `(s, r)` in `to_do`). In the final mapper's only-parent rule, a
Place is exempt when one of its own `equivalent` ids is in a trusting
source's namespace (the block already takes `my_equivs`; **confirm first**
that a merged record's `equivalent` lists its internal members: I did not
read where it is filled). pipeline-configs companion: the key on `ypm.json`.
`pre_merge_fixes` is a method called from the merge loop; the loop is not
edited.

**Benefit.** YPM places keep the hierarchy YPM curated.

**Risk: M.** Merge and final output change, for Places with a member from a
trusting source only. With both hierarchies kept, a place can have two
parents that are not the same place; the cycle checks are elsewhere and were
not read. A merge comparison does not exist yet ("comparison to be built":
`lux merge --recid` over a fixed list of YPM place YUIDs, records dumped and
diffed).

**Decision.** (1) When a trusting internal member and an external member both
have `part_of`: keep both (recommended: least change, deduplicated later), or
drop the external one. (2) The key per source (recommended) or a list on the
`merged` record.

### IS3. AAT's exactMatch links (#227): the proposed route does not exist (priority 1 once answered)

**Now.** The Getty mappers map no equivalents (per the report), so an AAT
record names no Wikidata or LC URI. The report proposed a configuration-only
fix: a `SparqlPairs` artifact (`artifacts/pairs.py:127`, read) asking
`https://data.getty.edu/vocab/sparql` for `skos:exactMatch`, as a member of
`pairs`. Its caveat was that the endpoint changed in December 2026
(`artifacts/getty.py:45-48`, read: it "serves the vocabularies as Linked Art
/ CIDOC-CRM rather than GVP").

**Problem.** I asked the endpoint on 2026-12-25, with a generic client name:

- `SELECT (COUNT(*) AS ?n) WHERE { ?s skos:exactMatch ?o }` -> **0**.
- Every triple of the issue's example, `aat:300011021`: types, labels,
  `skos:broader`, and attribute assignments; no external URI.
- Its attribute assignments (`crm:P140i_was_attributed_by`, the form
  `DistinguishedFrom` reads): 14 rows, every one an AAT-to-AAT relationship
  (`aat2100_distinguished_from`, `aat2502_material_for`, ...).
- `https://vocab.getty.edu/aat/300011021.jsonld` (39,942 bytes): the strings
  "exactMatch" and "wikidata" do not occur. `.nt` is 404.
- A query grouping assignments with a non-Getty IRI target by type returned
  no rows; with `curl -s` I cannot tell an empty answer from a timeout, so
  that one is SUSPECTED, not confirmed.

So the data the issue saw in March 2025 is not served where the pipeline can
ask for it. No artifact record can be written today.

**Proposed.** No code. The bridge that exists is from the other side and is
already used: Wikidata P1014 -> AAT (`EQUIVALENT_URIS`), LC's exact external
authorities, and, with DS3, Nomenclature's 13,259 exactMatch links to AAT.
Next step is a question to Getty (where the external matches went; whether
the "explicit" N-Triples export still exists and carries them: its old URL
did not answer a HEAD on 2026-12-25). If Getty names a file of N-Triples, the
artifact is an `NtPairs` record (`artifacts/pairs.py:286`, read, with
`relations: {skos:exactMatch: sameAs}`), still configuration only.

**Benefit.** Of asking: an answer before anyone writes a record that
generates an empty file (which `SparqlPairs` treats as an error, read: "A
query that gives no pair is an error").

**Risk:** none now. When a source of the links exists: **M**, more
AAT-Wikidata unions in identify; a wrong Getty match merges two concepts.

**Decision.** (1) Rob asks Getty, or says where the links are now. (2) Until
then #227 stays open with the status comment.

### IS4. A history of YUID merges (#26) (priority 2)

**Now.** Identify knows every absorbed YUID at the moment it assigns and
keeps none. In a build, `_best_claim` (`process/identity_resolver.py:486-499`,
read) picks the YUID most members held; the others are simply not assigned,
then marked missing (`missing_since` on the `yuids` table,
`storage/idmap/postgres.py:143-148`, read) and later deleted by
`lux pg-maintain --expire-yuids`. In an update, `apply_incremental` records
`out["absorbed"][y] = yuid` (`identity_resolver.py:1551`, read), which goes
to the run's `identity.json` and no store. The idmap has two tables, the
member map and `yuids` (read); nothing holds old -> new.

**Problem.** A published URI whose cluster was merged into another stops
resolving, and the front end has nothing to redirect with. After the expiry
window the pair cannot be reconstructed at all.

**Proposed.** Two PRs.

- **IS4a (BASE CLASS: `AbstractIdmap`).** Two methods on `AbstractIdmap`
  (`storage/idmap/abstract.py:99`): `record_redirects(pairs, token)` and
  `iter_redirects(since=None)`, with a default that does nothing and yields
  nothing, so every idmap class keeps working. `storage/idmap/postgres.IdMap`
  implements them over a third table, `<idmap>_redirects (old_yuid TEXT
  PRIMARY KEY, new_yuid TEXT NOT NULL, token TEXT)`, created with the others
  in `TABLES`; `memory.IdMap` keeps a dict. A chain is flattened on write
  (rows whose `new_yuid` is an `old_yuid` being written are repointed), so a
  reader follows one hop. Written by identify: in a build, where the stream
  assignment decides a cluster's YUID, for each other YUID its members held
  (the streaming counterpart of `assign`; `_apply_stream`,
  `identity_resolver.py:935`, not read: the task confirms where the losers
  are in hand); in an update, from `out["absorbed"]`. Only a YUID left with
  no members is a redirect: a cluster that split is not.
- **IS4b (export).** `lux export --type redirects` writes
  `<exports_dir>/redirects.csv` (`old,new`), sent by an upload record; or
  triples, see the decision.

The idmap's backup: the native format copies "the idmap's two tables ... in
one" transaction (`process/backup.py`, read) and the portable format is
`idmap-jsonl` (`storage/portable.py:38`). A third table must be in both or a
restore loses the history. CLAUDE.md: "Store class paths, backup formats and
the file names in a manifest do not change: backups in S3 name them." So the
addition has to be one a restore of an older backup ignores (an optional
third file in the entry; absent = empty table) and is Rob's decision.

**Benefit.** Old URIs can redirect; merges become auditable.

**Risk: M.** No change to clusters, YUIDs or records: identify writes one
more table. The risk is the backup: verified by `day8.sh`'s backup and
restore around an identify run on databox_dev, the idmap fingerprint
unchanged and the redirects restored.

**Decision.** (1) **BASE CLASS**: the two methods on `AbstractIdmap`.
(2) The backup gains an optional third file (recommended), or the redirects
are kept outside the idmap (a file in the run directory, appended to an
export; nothing to back up, but a restore of the idmap loses them). (3)
Where the front end reads it: a CSV in the export (recommended) or
`<old> lux:redirectsTo <new>` triples for QLever. (4) Whether redirect rows
are ever expired (recommended: never; they are the point of the table).
(5) The front end's question on the issue (should B's id go in A's
`equivalent`?): no; YUIDs are never members.

### IS5. An opt-in for trusting an existing equivalent (#48) (priority 2)

**Now.** `Reconciler.call_reconcilers` (`process/reconciler.py:152-246`,
read) takes `ids` from the record's `equivalent` and runs every reconciler
`r` to a fixpoint (`while new_equivs: ... for r in reconcilers:
newids = r.reconcile(record, ...)`), whatever the record already has. A
reconciler refuses only a record of its own source
(`process/base/reconciler.py:46-48`, read).

**Problem.** The issue: a record with a ULAN URI is still given to the ULAN
reconciler, which may add a second ULAN record; that may be an over-merge or
a true duplicate. The issue asks for a flag and a comparison, not a
decision.

**Proposed.** An optional source key `reconcile_trust_existing` (bool,
default false; `config_schema.py` `SOURCE`). In `call_reconcilers`, inside
the `for r in reconcilers` loop, before `r.reconcile`: skip `r` when
`r.config.get("reconcile_trust_existing")` and any id in `ids` starts with
`r.namespace` (both attributes are set in `Reconciler.__init__`,
`process/base/reconciler.py:14-16`, read). About 6 lines and a test with two
stub reconcilers. No pipeline-configs change in the PR: the key is set on
databox_dev through `LUX_LOCAL_CONFIG` for the comparison, and a companion
PR follows only if Rob turns it on.

**Benefit.** The issue's experiment can be run per source with no code
fork.

**Risk: L** with the key unset (byte-identical reconcile; checked by the
ycba reconcile comparison against the known ~30-line noise). With it set,
reconcile output changes on purpose: fewer added URIs for that source.

**Decision.** (1) Approve the key. (2) Which sources to try first
(recommended: `ulan`, the issue's example, on `lux reconcile --source ycba
--no-finish`, comparing assertion files and the refused-link report). (3)
Whether to turn it on anywhere, after the comparison.

### IS6. Empty arrays in exported records (#247) (priority 3)

**Duplicate of BUG19 (bugs fragment); not implemented separately.** BUG19
(priority 2 there) is `Cleaner.drop_empty`, the same sweep. The PR is
BUG19's; it closes #247.

**Now.** Several removals in the final mapper leave `[]`:
`sources/lux/final/mapper.py:553-562` (read) removes the Sort Name
classification from every sort name but one and never deletes an emptied
`classified_as`; `:853-862` (read) removes self-references from `broader`,
`part_of` and `member_of` and leaves the emptied list; the only-parent rule
(`:864-890`) can leave `part_of: []` (per the report; I read to line 892, not
the removal itself). There is no sweep of empty values.

**Problem.** The issue: records should not have empty arrays. Consumers
treat `[]` and absence differently.

**Proposed.** One method on the final mapper class, `drop_empty(data)`:
walk dicts and lists, delete keys whose value is `[]` or `{}` (never `""`,
`0` or `False`), called at the end of `transform` before the record fixes are
applied (so a fix can still add to a property). Tests for the three paths
above.

**Benefit.** #247 and #170 closed by one change.

**Risk: L.** Export output changes on purpose: keys absent instead of
empty, for affected records only. The QLever mapper reads with
`data.get(..., [])` (per the report); the MarkLogic export is being dropped.

**Decision.** Approve; and confirm no consumer relies on an empty list being
present.

### IS7. Names losing their classifications (#170) (priority 3)

**Fixed by BUG19's PR (IS6's duplicate); no PR of its own.** What stays
here is the decision to close #170 with it.

**Now.** The same code as IS6: `sources/lux/final/mapper.py:553-562` (read)

```python
for cx in n["classified_as"]:
    if "id" in cx and cx["id"] == sortName:
        remove.append(cx)
for r in remove:
    n["classified_as"].remove(r)
```

A name whose only classification was Sort Name is left with
`classified_as: []`.

**Problem.** The issue reports names with an empty `classified_as`. The
record it names could not be checked without the instance, so whether this
path is the whole cause is SUSPECTED, not confirmed.

**Proposed.** No separate PR: IS6's sweep removes the empty key. If a name
that was an alternate sort name should instead become a plain alternate name
(classified as Alternate Name rather than unclassified), that is a small
addition to the same block and Rob's choice.

**Benefit.** No unclassified-by-accident names with an empty list.

**Risk: L**, as IS6.

**Decision.** Close #170 with IS6's PR (recommended), after one look at the
issue's record on databox_dev; and whether a demoted sort name should be
classified as an alternate name.

### IS8. Polygons lost in place merging (#168) (priority 3)

**Duplicate of BUG20 and BUG21 (bugs fragment); not implemented
separately.** BUG20 is the merge half (`merge_place` reads any WKT), BUG21
the WoF mapper half (a real multipolygon kept), each its own PR and its own
approval there (priority 2). BUG21 asks for five rendered examples before
multipolygons go into the export; this item asked whether to cap sizes: one
question, decided at BUG21.

**Now.** `Merger.merge_place` (`process/merger.py:511-545`, read) parses
`defined_by` as a GeoJSON FeatureCollection (first feature only: "Found
multiple features" is a warning) or as WKT only when it starts `POINT` or
`POLYGON`; anything else is "Unknown place.defined_by value" and treated as
no shape. `WofMapper` (`sources/wof/mapper.py:164-171`, read) turns a real
multipolygon into nothing: "A real multipolygon :( Just use bounding box for
now", `coords = []`.

**Problem.** A `MULTIPOLYGON` never wins a merge, and countries of several
parts (the issue's Russia; island states) get a point.

**Proposed.** In `merge_place`: accept any WKT (`wkt.loads` on whatever
parses) and compare shapes by a measure every geometry has (area, then
number of coordinates) instead of one that only a Polygon has. In
`WofMapper`: keep a real MultiPolygon as its WKT. Tests with two WKTs each
way. `merge_place` is a method called from the merge loop; the loop is not
edited.

**Benefit.** Correct shapes on the map for a small number of large places.

**Risk: M.** Merge output changes for Places with more than one geometry.
Record size: a country's multipolygon is large; a size cap may be needed
(not measured). No merge comparison exists ("comparison to be built", as
IS2).

**Decision.** Approve; and whether very large geometries are simplified or
capped.

### IS9. Ghost records (#162): close as superseded; one finding remains (priority 2)

**The remaining finding (IS9b) is a duplicate of BUG27 (bugs fragment); not
implemented separately.** BUG27 (priority 3 there) has the two steps: the
count of refused pairs that share a YUID, then, if Rob wants it, refusals
as different-from assertions. This item recommends "yes for dates, after
the measurement"; BUG27 gives no recommendation before the count. Closing
#162 and opening the new issue stay decisions here.

**Now.** The mechanism the issue was filed against (YUIDs minted during
reconciliation) is gone: identify is a pass over the reconcile assertions
(`process/identity_resolver.py`, module docstring per the report), a YUID no
cluster takes is marked missing and expires, and a merged record's members
are its idmap cluster. What remains is the collector's date rule,
`Collector.test_dates` (`process/collector.py:21-36`, read:
`if abs(ry - xy) > 10: ... return False`), used by `should_process_record`:
a refusal there removes the external URI from that one record's equivalents.

**Problem.** A refusal is per record, not a constraint on the cluster. If
the refused record and the refusing record are both linked by a third
member, identify still joins all three: `_constrained_union`
(`identity_resolver.py:382`) refuses only different-from pairs, which come
from the pairs store alone (`load_diff_pairs`, `:330`; both per the report,
read by signature only). So the ten-year rule that split the YCBA agents in
the issue can be bypassed.

**Proposed.** Close #162 as superseded and open one focused issue. If Rob
wants the refusal to hold: `should_process_record`'s refusals are written as
different-from assertions beside the sameAs ones, and `load_diff_pairs`
unions them with the pairs store's. Since #699 the assertion log is
`AssertionLog`; the method belongs there. The ten years could become a
setting (`reconcile_date_tolerance_years`, optional, default 10).

**Benefit.** A date conflict blocks the merge whichever route joins the
records.

**Risk: M.** Identify output changes on purpose: fewer unions. A wrong date
on one source's record would then split a true cluster where today a third
member repairs it. Measured by identify on fixed assertion files
(`day8.sh`): conflict events and cluster counts compared.

**Decision.** (1) Close #162 with the comment. (2) Should a collector
refusal be a cluster constraint (recommended: yes for dates, after the
measurement), or stay advisory?

### IS10. BNE (#187): done, but subjects may not be mapped (priority 3)

**The check (IS10a) and the mapping (IS10b) are duplicates of BUG7 (bugs
fragment); not implemented separately.** BUG7 (priority 1 there, SUSPECTED)
is wider: it suspects that every dump-loaded BNE record, not only the
subjects, lacks `@graph` and maps to nothing. Its step 1 is the count this
item's check asks for. Closing #187 stays a decision here, after that
count.

**Now.** The issue's three tasks are done: `bne.json` names the four
datos.gob zips and `BneLoader` keys them (per the report; the record exists,
read by listing). `BneMapper.transform` (`sources/bne/mapper.py:101-106`,
read):

```python
try:
    rec = record['data']['@graph'][0]
except:
    logger.debug(f"BNE record {record['identifier']} doesn't have @graph")
    return None
```

**Problem.** SUSPECTED: the subject (materia) records in the issue's sample
are flat dicts with no `@graph`, so they are loaded and never mapped, with
only a debug line. Not confirmed: nobody opened the zip.

**Proposed.** One check on databox_dev: `lux show bne:<a materia idBNE>`
after a load. If it maps to nothing: a path in `BneMapper.transform` for the
flat form (label from `encabezamiento_materia`, alternates from
`termino_materia_no_aceptado`, equivalents from
`otros_codigos_identificacion`), with a test from the issue's sample, and the
bare `except:` narrowed. If it maps: nothing.

**Benefit.** BNE subjects usable, or the issue closed with certainty.

**Risk: L.** BNE subject records only (map onward).

**Decision.** Close #187 after the check; if the check fails, the mapper
path is BUG7 in the bugs fragment.

### IS11. `super()` instead of explicit parent calls (#60) (priority 3)

> **Approved** (Rob, 2027-01-01): both, `super()` everywhere (IS11b done, not the recommendation to leave the four classes). State: PRs #754 (IS11a) and #755 (IS11b) open.

**Now.** 196 `super()` calls. By my count 47 explicit calls remain (the
report says 48): 44 `X.__init__(self, config)`, and `cli/upload.py:229`
`BaseHandler.process(self, args, rest)`, `sources/lc/mapper.py:117`
`Mapper.fix_links(self, record)`, `process/base/loader.py:1205`
`Sliced.prepare(self, ...)` (read: grep
`'^\s+[A-Z][A-Za-z]+\.(__init__|[a-z_]+)\(self'`, less six `Runs.of(...)`
lines it also matches). Three classes inherit from two or three bases and
call each one's `__init__` by name: `WdReconciler(LmdbReconciler,
WdConfigManager)`, `WdLoader(WdFetcher, WdConfigManager, Loader)`,
`WdMapper(Mapper, WdConfigManager)` (read). None of the bases' `__init__`s
calls `super().__init__` (read: no hit in `process/base/mapper.py`,
`loader.py`, `fetcher.py`, `reconciler.py`).

**Problem.** Style, and one real trap: in those three classes a plain
`super().__init__(config)` would run only the first base's `__init__`.

**Proposed.**

- **IS11a (a move).** Replace the single-inheritance calls, each only where
  `X` is the class's one direct base (so `super()` resolves to the same
  method). `LmdbReconciler.__init__` (`process/base/reconciler.py:238`,
  `Reconciler.__init__(self, config)` in a class with bases `LazyIndexes,
  Reconciler`) is not one of these and waits for IS11b.
- **IS11b (BASE CLASS).** Make the chain cooperative: `Mapper`, `Loader`
  (and `Sliced`), `Fetcher`, `Reconciler`, `LazyIndexes`, `WdConfigManager`
  each call `super().__init__(config)`, and one small root they all inherit
  from takes `config` and stops the chain (`object.__init__` takes no
  arguments). Then the three Wikidata classes and `LmdbReconciler` use
  `super().__init__(config)`. The order in which the bases' `__init__`s run
  changes to the MRO's; `WdLoader` today runs `WdConfigManager`, `WdFetcher`,
  `Loader` in that order and the MRO gives another, so each `__init__` must
  be checked for reading what another sets.

**Benefit.** #60 closed; one way to call a parent.

**Risk: L** for IS11a (no output change; every class is instantiated by
`make_configs(instantiate=True)` in the tests). **M** for IS11b: a new root
class under every component, for a style gain.

**Decision.** (1) IS11a: approve. (2) IS11b: do it (**BASE CLASS**), or
leave the four multiple-inheritance classes with explicit calls and a
comment saying why, and close #60 (recommended: the explicit calls there
are the clearer code).

### IS12. The dataset template asks for a purpose (#248) (priority 3)

**Now.** `.github/ISSUE_TEMPLATE/new-dataset.yml` (read) has Priority,
Dataset Name, Description, Data Access Method, Data Format, Entity Matching,
Technical Requirements, Known Limitations and Example Integration; all but
one required. Nothing asks what gap the dataset fills. Its `labels` are
`["dataset", "enhancement"]`, while the open dataset issues carry
`new-dataset`.

**Problem.** Of the 15 dataset proposals assessed here, 5 state no purpose
(#99, #228, #229, and in effect #1 and #10), and none measures a gap. #228's
author wrote "too many required fields :P" and filled them with "yes".

**Proposed.** A required `textarea` `purpose` after Description: "What gap
in LUX does this fill? Which records and classes would change, what would a
user see, and how would we measure it (for example: N Yale records link to
this dataset and to no source LUX has)?". Make Data Format, Entity Matching,
Technical Requirements and Example Integration optional: they are what the
assessment finds out, and requiring them produced placeholder answers. Label
`new-dataset` in place of `dataset` (confirm the repository's label list
first).

**Benefit.** Proposals that can be prioritised; #248 closed.

**Risk: L.** No code.

**Decision.** Approve the purpose field; and whether to relax the four
required fields (recommended).

### IS13. A bound on the collector's crawl (#25): ask Rob (priority 2)

**Shares its measurement with SEC43b (security fragment), which is kept
for it; the measurement is not run separately.** SEC43b bounds the crawl by
the number of equivalents followed, for cost; this item would bound it by
hops, against over-merging. They are two limits on one loop and one
databox_dev run answers both. (An earlier draft called the security item
"SEC20b"; it is SEC43b.) BUG53 asks the same run to count repeat acquires.

**Now.** `Collector.collect` (`process/collector.py:111` on, read at the
lines cited): a queue of equivalent URIs, each acquired and its own
equivalents appended (`equiv.append(eqid)`, `:268`) with no depth recorded.
The only limit is per prefix (`if xpfxs[myxpfx] > 2`, `:217`).
`max_distance` is reference hops from internal records, not equivalence hops
(per the report). Over-merge control is elsewhere: different-from pairs in
identify and the collector's per-record tests.

**Problem.** The issue asks whether stopping after N equivalence hops, or
analysing the equivalents graph, would reduce over-merges. Nobody has
measured how deep real crawls go. The security fragment's SEC43b proposes a
cap on the *number* of equivalents followed, for cost, after a measurement
of the crawl's size on databox_dev; that measurement can record depth as
well and answers this issue at the same time.

**Proposed.** If wanted, after the measurement: an optional setting
`collect_max_hops` (int, default none = unbounded, `config_schema.py`),
read by `Collector.__init__`; the queue holds `(uri, hop)` and stops
appending at the bound. The issue's second half: a cluster-size histogram in
identify's report (output-neutral).

**Benefit.** Possibly fewer over-merged clusters; certainly a number where
there is now a guess.

**Risk: M.** Reconcile output changes with the bound set (fewer
equivalents, smaller clusters). Unset: identical.

**Decision.** (1) Is a hop bound still wanted now that identify applies
different-from pairs to whole clusters? (2) If unsure: approve adding depth
to SEC43b's measurement (recommended) and decide from the numbers. (3) If
no: close #25.

### IS14. Relationships from cross-class records (#27): ask Rob (priority 3)

**Now.** Partly handled as a side effect of typed keys: a reference is
mapped with the class of the referencing record (`ulan:...##quaPlace` is a
record of its own), the AAT mapper maps `broader` only for concept classes,
and the ULAN mapper builds births and deaths only for Person and Group but
maps `classified_as` for any class; whether TGN-as-non-Place keeps
`part_of` was not read (all per the report; I did not re-read
`sources/getty/mapper.py` or `acquirer.py`). Nothing general implements
"itself only" for a record mapped as a class its source does not give it.

**Problem.** The issue's example: New College as a Place brings in Oxford
University as a Place, then Oxford's consortia. Whether this still produces
wrong records in a current build is not known.

**Proposed.** If it does: an optional source key `native_classes` (list,
for example ulan: Person, Group) and a step in `Mapper.post_mapping` that,
for a record mapped as any other class, removes the reference properties
(`part_of`, `member_of`, `broader`, `residence`, ...). **BASE CLASS**
(`Mapper`), a pipeline-configs companion, and mapped output changes for
every cross-class record.

**Benefit.** No chains of wrong-class records from one cross-class
reference.

**Risk: M.** Reconcile onward, for cross-class records. The list of
properties to strip is a judgement.

**Decision.** (1) Are cross-class relationships still producing wrong
records? One query on databox_dev would say: records keyed `##quaPlace`
from `ulan` or `aat` that have `part_of` or `member_of`. Approve that query
first (recommended). (2) If the count is near zero, close #27.

### IS15. Reconciler order in the configuration (#79): ask Rob (priority 3)

**Now.** `Reconciler.__init__` (`process/reconciler.py:21-28`, read) takes
the external sources' reconcilers, then the results', in configuration
order. `call_reconcilers` has `# FIXME: Order reconcilers based on source of
record if reconcileType == names` (`:186`, read) and loops all of them until
no new equivalent is added. A new id is refused when a different-from pair
names it against one already present (`:206-219`, read).

**Problem.** The issue drafts an order per record class. With the fixpoint
loop, order changes the result only where two reconcilers' matches conflict
through a different-from pair: the first one in wins. How often that
happens is not measured, but it is exactly the `conflict="blocked"` events
reconcile already emits.

**Proposed.** If it matters: an optional source key `reconcile_order` (int,
like `merge_order`), sorted in `Reconciler.__init__`, with a pipeline-configs
companion. The per-class table of the issue would be a dict per source and a
sort per record; not recommended without evidence.

**Benefit.** A deterministic, chosen winner where matches conflict.

**Risk: L** unset (configuration order is kept). Set: reconcile output
changes where matches conflict.

**Decision.** (1) Count `blocked` events by pair of reconcilers in the last
build's reconcile run first (recommended; no code). (2) If few: close #79
and delete the FIXME. (3) If many: `reconcile_order` per source.

### IS16. Set data on works (#250): ask Rob (priority 1 once known)

**Now.** The issue is one URL
(`.../data/object/e18ea633-0a82-4ccc-bdbd-ece21ef36a9a`), the label
Critical and no description. "Transclusion" is not a concept in the
pipeline (per the report: no match for `transclu` in the package).
Candidates the report read: the library mapper's `member_of` handling, the
final mapper's de-duplication of `member_of` and removal of
self-references (`sources/lux/final/mapper.py:853-862`, read), and the
MarkLogic mapper, the only place that copies data between records.

**Problem.** Without the property that was wrong, nothing can be specified
or tested. The issue is seven months old and marked Critical.

**Proposed.** Nothing until Rob says which property of that object carried
the set's data, and whether it is in the merged record (`lux show` on the
build server) or only in MarkLogic's indexed form. If only MarkLogic: close,
since that export is being dropped. If in the merged record: a bug item
with that record as its test.

**Benefit.** A Critical issue either specified or closed.

**Risk:** unknown.

**Decision.** Rob: the field, and where it was seen.

### IS17. Voting in the merger (#30): keep, no work (priority 3)

**Now.** `Merger` orders the external sources by `merge_order`
(`process/merger.py:69-74`, read) and merges pairwise in that order: the
first source to give a value wins. Voting exists only in identify, for
YUIDs (`_best_claim`).

**Problem.** The issue (research): for fields unlikely to repeat (gender,
place of birth, hierarchy), agreement between sources could beat precedence.
No case is cited where precedence gave a wrong value.

**Proposed.** Nothing. It would be a second merge algorithm for chosen
fields in the phase that is already IOPS-bound, with no comparison tool for
merge output. If Rob wants evidence first: count, on databox_dev, Persons
whose members disagree on birth year, and how often the `merge_order`
winner is the minority value.

**Benefit.** Unknown until measured. **Risk: H** if built (merge output for
every multi-member record).

**Decision.** Keep open as research (recommended), or close.

### IS18. Wikidata class guessing (#215): keep, no code (priority 3)

**Now.** `WdMapper.guess_type` (`sources/wikidata/mapper.py:121` on) is a
table of P31 values and a property count (per the report). A per-item
correction exists: an entity judgment with `type`, including AI-made
`class_override` rows (per the report).

**Problem.** The issue's record (an inquisition typed HumanMadeObject) is
one table entry away. Each such report is; the general fix is DS9, which is
deferred.

**Proposed.** No code. The issue's record is corrected by one row in the
type overrides. Keep #215 as the place where misclassified items are
collected: they are the sample DS9's measurement needs.

**Benefit.** Records fixed today; evidence gathered. **Risk:** none.

**Decision.** Keep (recommended); who adds the override row.

### IS19. Japanese authority data (#12): close (priority: none; a comment, no code)

**Now.** Done. `EQUIVALENT_URIS` maps P349 to the `ndlna` URI with the
comment "the ndl_subject_redirects artifact renames the subjects
(artifacts/ndl.py)" (`sources/wikidata/base.py`, read); `japan.json` and
`japansh.json` are live source records (read by listing); names were added
by #618 and the weekly harvest by #619 (memory). The artifact's membership
of `entity_judgments` is per the report.

**Problem.** None remains. **Proposed.** Close with the comment.
**Benefit.** One fewer open issue. **Risk:** none.

**Decision.** Close.

### IS20. Incremental updates (#13): close (priority: none; a comment, no code)

**Now.** Done as version 1: `lux update`, six steps (`docs/update.md`,
`docs/incremental.md`; memory: update test passed on databox_dev
2026-12-24). The delete cascade the issue works through is the reference
graph (per the report).

**Problem.** Version 1 does not split clusters or re-reconcile existing
records (`docs/incremental.md`, "What version 1 does not do", per the
report); those need a periodic full build. **Proposed.** Close; a new issue
for version 2 only if wanted. **Benefit / Risk.** None.

**Decision.** Close; and whether to open "incremental updates, version 2"
now.

### IS21. Logic error in the reference manager (#197): close (priority: none; a comment, no code)

**Now.** The code the issue cites (`manage_identifiers`, "Saw ... in
existing, not setting") was removed with in-flight YUID minting; each build
reclusters from the assertions alone and a member no longer asserted is
marked missing (per the report and `docs/modules.md:410`, read: "`lux
pg-maintain --expire-yuids DAYS` deletes the long-missing, YUIDs and member
URIs").

**Problem.** None remains as filed. A stale equivalent seen after a full
build is being asserted by some record, which is a reconcile question.
**Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

### IS22. Internal/external as configuration (#209): close (priority: none; a comment, no code)

**Now.** Done in substance: a source record's `type` is `internal` or
`external` (`config_schema.py`, `SOURCE_TYPES`, read) and code only groups
sources by it (`config.internal`, `config.external`, used as such in
`process/reconciler.py:21` and `process/merger.py:67-72`, read). No code
names a source as internal.

**Problem.** The issue also wanted the words gone. They are the roles the
pipeline needs (which records start the walk; which may be the base of a
merge). A rename would touch 59 sites (per the report) for no change in
behaviour. **Proposed.** Close; no rename. **Benefit / Risk.** None.

**Decision.** Close (recommended), or name the replacement words and it
becomes a mechanical item.

### IS23. Document the three ways LUX gets data (#211): close (priority: none; a comment, no code)

**Now.** Covered: `docs/codebase.md` (harvester, read at lines 73-86;
loader, fetcher), `docs/pipeline-workflow.md`, `docs/loader-dsl.md`,
`docs/rebuild.md` section 1, and `lux list --sources` prints each source's
harvester, fetcher and input files (the last four per the report).

**Problem.** No single per-source table exists as prose; `lux list`
generates it. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

### IS24. Telling when an AAT reference is a Period (#212): close (priority: none; a comment, no code)

**Now.** Done by the design: a reference is mapped as the class the
referencing record gives it, so `occurs_during` with type Period makes
`aat:<id>##quaPeriod`, mapped as a Period; an id that should always be a
Period is a type override in the entity judgments (per the report; I did not
re-read `acquirer.py` or `sources/getty/mapper.py:318-329`).

**Problem.** None remains. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

### IS25. CSV copies of the reconciliation indexes (#213): close (priority: none; a comment, no code)

**Now.** Done differently: the indexes are artifacts, built by `lux
artifact` with a manifest, and `process/backup.py` (read) says "an index is
always copied as the file it is"; an upload record can send them (per the
report).

**Problem.** A CSV form would be a second format with its own loader.
**Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

### IS26. Internal/external flag in triples (#218): close (priority: none; a comment, no code)

**Now.** Done where it was needed: the refs export writes
`<yuid> lux:internal true` and `lux update`'s cascade reads it;
the discovery triples carry `lux:source` (per the report: `docs/refgraph.md`,
`storage/qlever/refgraph.py`, `sources/lux/qlever/mapper.py`). A distance
literal is not written. The issue's target was MarkLogic, which is being
dropped.

**Problem.** None remains. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

### IS27. Empty sort name (#249): close (priority: none; a comment, no code)

**Now.** Done: with no sort name, the English primary name (else the one
with no language, else the first) is also classified as Sort Name
(`sources/lux/final/mapper.py:563-574`, read:
`target["classified_as"].append(sortType)`). Names with empty content are
removed earlier (per the report).

**Problem.** One gap the code shows: with no primary name at all, `target`
is `{}` and nothing is classified ("no primary names, just skip"); such a
record has no name to sort by anyway. **Proposed.** Close. **Benefit /
Risk.** None.

**Decision.** Close.

### IS28. `PREF_MAP` keeps entries for the three closed datasets (priority 3)

Added at assembly (2026-12-25) from "Looked at and not proposed": it is a
finding about the code, so it is written out. Read at `origin/main`
`2dba8fb9`.

**Now.** `sources/wikidata/base.py`: `PREF_MAP` has `"P6944": "bionomia"`
(`:33`), `"P402": "osm"` (`:45`) and `"P8714": "gadm"` (`:48`);
`NAMESPACE_PREFIXES` has `"https://bionomia.net/": "bionomia"` (`:85`). The
comment at `:95-98` already says of `osm` and `gadm` (with `lang`, `lcc`,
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

---

## C. Descriptions from Wikipedia (WP)

**The measured answer** (databox_dev, read-only samples, 2026-12-25; report
section 1.2). In a 0.1% sample of the 44.1M merged records, every record
with a Wikidata equivalent and an enwiki article already has an English
description: 807 of 807. It is Wikidata's own one-line `description` (CC0),
which `WdMapper` maps to a `Description` statement for ten languages
(`sources/wikidata/mapper.py:354-360`, read). Only 54 of 1,463
Wikidata-linked records have no description, and none of the 54 has an
enwiki sitelink. The records with no description are the other 95% (library
and museum objects), which have no Wikidata item. So Wikipedia cannot fill
missing descriptions. What it could add is a paragraph in place of a line:
79% of the enwiki-linked records' longest description is under 80
characters. That is 0.55-0.85M merged records, mostly Person, Group, Place
and Type. Not measured: how many of those articles are stubs whose first
paragraph adds nothing.

**What the code does today.** The enwiki sitelink becomes one `subject_of`
web page and nothing else (`mapper.py:419-436`, read). The `wikipedia`
source is inert: `WpMapper.transform` returns None (read), the live record's
`input_files` URL is `""` and its `fetch` is an http HTML page (read), and
its datacache has 0 rows (report).

### WP1. The licence decision, and the inert `wikipedia` source (priority: decides WP2-WP4)

**Now.** Wikipedia's text is CC BY-SA 4.0: re-use needs attribution (a link
to the article is generally taken to satisfy it), a licence notice,
indication of changes (truncation is one), and share-alike for the text and
any adaptation. Wikidata's descriptions are CC0, which is why the present
state is clean. LUX's own data licence could not be read from the site or
the repository (report).

**Problem.** If LUX publishes its records under CC0 or any licence without
share-alike, a Wikipedia sentence in a record is incompatible unless that
statement is marked and licensed separately and the front end shows the
notice. That is a product and legal decision. No design below should be
built before it.

**Proposed.** Build nothing. Rob answers the seven questions; if the answer
to the first is yes, WP2. Whatever the answer, question 7 settles the inert
source record.

Rob's seven questions:

1. **Licence (decides everything).** What licence does LUX publish its
   records under, and may a record carry a CC BY-SA 4.0 statement with
   per-statement attribution and licence? Will the front end show "From
   Wikipedia, CC BY-SA 4.0" with the article link on it?
2. **Which records.** The Wikidata-linked Person, Group, Place and Type (and
   Activity, Language) only? Objects and works have no enwiki link by this
   route.
3. **Length and form.** The whole first paragraph (usually 300-1,500
   characters), a cap (say 600 characters at a sentence boundary, marked as
   truncated), or the Wikipedia short description (about 40 characters,
   which adds nothing over Wikidata's)?
4. **Language.** English only, or also the other nine `must_have`
   languages' Wikipedias (the fetcher keeps only the `enwiki` sitelink
   today; each language multiplies the harvest)?
5. **Where it lives.** A statement on the Wikidata record (`WdMapper`), or
   a row applied to the merged record from an artifact (recommended)? If the
   latter, a member of `record_fixes` or the planned `record_additions`
   store?
6. **Harvest budget.** Is a 2-3 day first fill on the build machine
   acceptable, or start with a subset (descriptions under 80 characters;
   Person only)?
7. **The `wikipedia` source record.** Rewrite it for WP2, or set
   `"disabled": true` until a decision is made?

**Benefit.** No work spent on something that cannot be published.

**Risk:** none.

**Decision.** Questions 1-7. Recommended: answer 1 first; meanwhile
`"disabled": true` on `wikipedia.json` (a pipeline-configs edit, no code).

### WP2. Design B: a `wikipedia` source harvested by title, applied by an artifact (only if WP1 is yes; recommended design) (priority: none until WP1 is answered)

**Now.** As above: nothing fetches or reads an article. The one paced,
identified Wikimedia client is `WikidataApi` (`process/network/wikidata.py`:
180 requests a minute, retries, `Retry-After`; per the report). The base
`Fetcher` has no pacing or retry (per the report; security's SEC items cover
its User-Agent).

**Problem.** A paragraph per record needs a text source. The REST summary
endpoint (`/api/rest_v1/page/summary/{title}`) returns the first paragraph
as plain text rendered by MediaWiki, so no wikitext parser is needed.
Wikimedia allows an identified client 200 requests a minute.

**Proposed.** Three PRs, in order.

- **WP2a (client).** The pacing, retry and `Retry-After` handling of
  `WikidataApi` moved into a base in `process/network/` that it and a new
  Wikipedia client share. This overlaps DUP-3.2 (`HttpClient`):
  already planned there; WP2a adds only the requirement that the shared
  client carries per-host pace. Rob's call on changing "the one client of
  Wikidata's API".
- **WP2b (source).** `WpFetcher(Fetcher)` with the project `USER_AGENT`,
  keeping `extract`, `description`, `wikibase_item`, `revision`,
  `timestamp`; `WikipediaHarvester(OwnFeedHarvester)` modelled on
  `sources/wikidata/harvester.py`: the titles are the enwiki sitelinks of
  the Wikidata items the last build used; later runs ask for revisions 50
  titles a request and fetch only changed ones. The stale loader
  (`article-texts.json.gz`) goes, with no shim. pipeline-configs companion:
  `wikipedia.json` rewritten (`fetch` to the REST URL over https,
  `fetcherClass`, `harvesterClass`, no `input_files`). `WpMapper` still
  makes no record.
- **WP2c (artifact).** `wikipedia_leads`, an `ArtifactGenerator` with
  `sources: [wikipedia, wikidata]` that writes fix rows keyed by the
  Wikidata item URI: `path /referred_to_by`, `operation APPEND`, argument a
  `Description` in English with the extract, the article URL and the licence
  as attribution. A member of `record_fixes`, or of `record_additions` if
  Rob builds that store first (question 5). Applied to the merged record
  last, as record fixes are; merge is not touched (`merge_common` keeps
  every distinct statement, per the report).

A fourth change is outside this repository: the front end showing the
attribution and licence.

**Benefit.** A paragraph on 0.55-0.85M people, groups, places and concepts,
with its origin visible in `lux show`.

**Risk: M.** No change to reconcile, identify or merge code. Merged output
changes for every record a row matches. First fill 46-71 hours at 200
requests a minute; later runs 7-14 hours if 10-20% of articles change a
month (a guess). About 15 minutes of worker time in merge for 0.8M fixes
(report, from `docs/artifacts.md`). Wikimedia's limits "are subject to
experimentation and change".

**Decision.** Only after WP1. Then: (1) WP2a as part of DUP-3.2 or its own
change; (2) `record_fixes` or `record_additions`; (3) the answers to
questions 2, 3, 4 and 6 fix the harvester's scope.

### WP3. Design A: leads from the enwiki dump (only if WP1 is yes; not recommended) (priority: none until WP1 is answered)

**Now.** `WmLoader` adds a `mediawiki` container for the Commons dump
(namespace 6) and `sources/wikimedia/wikitext.py` renders "just enough
wikitext for Commons file pages" (per the report).

**Problem.** The dump (27.1 GB bz2, twice a month) avoids the rate limit
but holds wikitext, and the lead of a person or place uses templates
(`{{lang}}`, `{{IPA}}`, `{{convert}}`, `{{birth date}}`) that `wikitext.py`
flattens to nothing, so words go missing. The abstracts dump was
discontinued in February 2025.

**Proposed.** If chosen: `WpLoader` reading namespace 0 through the
`mediawiki` container (moved from `WmLoader` to a shared base: **BASE
CLASS**), keeping `{title, lead}`; the same artifact as WP2c reading that
datacache; and a renderer, either `wikitext.render` extended for article
templates or `mwparserfromhell` (a new dependency).

**Benefit.** No network during the build and no rate limit.

**Risk: M.** A 27 GB download and a 7M-row datacache to use 0.8M leads; the
quality risk is the renderer. The same merged-output change as WP2.

**Decision.** Only after WP1, and only if the REST limit proves unworkable
(recommended: not now).

### WP4. Design C: an LLM summary (only if WP1 is yes; not recommended as a first step) (priority: none until WP1 is answered)

**Now.** The AI artifacts plan names this use: "descriptive text | one per
kind and language | each | a `record_additions` store (statements attributed
to AI), when built" (`docs/ai-artifacts.md:263`, read). No
`record_additions` store exists.

**Problem.** A summary of a CC BY-SA paragraph is an adaptation under
share-alike: an LLM rewrite does not remove the licence question. It adds a
dependency on chai, a cost per record and a review loop.

**Proposed.** If chosen, after WP2b: a chai task reading the extract and
writing one description per Wikidata item, pulled by `AiResults`
(`artifacts/ai.py`), applied as rows marked "AI generated" (which
`merge_common` already de-duplicates, per the report).

**Benefit.** House-style text of a fixed length, or text in several
languages.

**Risk: M-H.** 0.55-0.85M generations on the first run; quality and
attribution of generated text.

**Decision.** Only after WP1 and WP2, and only if Rob wants house-style or
multilingual text (recommended: no).

---

## Recommended order

1. Comments and closures (no code): IS19-IS27, DS8, DS12; status comments on
   the deferred datasets and #227.
2. IS1 (#246), then IS2 (#394): the two priority-1 bugs, through BUG1 and
   BUG5.
3. DS1a, DS1b (ISNI).
4. IS12 (template), IS11a (`super()`): small, no output change.
5. IS5 (#48 key), then its comparison on databox_dev.
6. IS4a, IS4b (#26), after the backup decision.
7. DS2a (Pleiades places), after BUG36.
8. IS6 (+IS7), IS8: through BUG19, BUG20 and BUG21.
9. DS3 (Nomenclature).
10. Measurements that answer the "ask" items: SEC43b's crawl measurement
    with depth (IS13), the cross-class query (IS14), the blocked-events
    count (IS15), the BNE check (IS10).
11. DS4, DS2b, IS9: each after its decision.

## Every decision, in one list

| Item | Decision for Rob | Recommended |
|---|---|---|
| DS1 | Approve; ISNI's role; `merge_order`; names kept | Equivalents only, no index; 60; as mapped |
| DS2a | Approve enabling Pleiades places; CC BY 3.0 by URI | Yes |
| DS2b | One source or two for the place types; now or later | Two; later is acceptable |
| DS3 | Purpose enough? CC BY 4.0; index or pairs | Yes at priority 3; `reconcile_id` index |
| DS4 | Close matches; purpose; who gets the dump URL | Keep the rule, Wikidata bridge only |
| DS5 | Defer or close #1 | Defer, post the correction |
| DS6 | Defer or close #5 | Defer |
| DS7 | Defer #10; drop SOCH | Defer; SOCH not planned |
| DS8 | Close #99 and re-scope | Close |
| DS9 | Defer #223 with a 50-item measurement; CC BY-SA question | Defer |
| DS10 | Defer #228 | Defer |
| DS11 | Defer #229; write to CERL? | Defer; ask Beinecke for the purpose |
| DS12 | Close #97, or a six-record rule | Close |
| DS14 | Send Bionomia's YPM package links to YPM? | Rob's call |
| IS1 | Drop the node with an event, or AAT URI as id (decided at BUG1, which recommends the AAT URI) | Drop with an event |
| IS2 | Both hierarchies or YPM's only; key per source | Both; per source |
| IS3 | Ask Getty where exactMatch went | Ask; #227 stays open |
| IS4 | **BASE CLASS** `AbstractIdmap`; backup gains a file; CSV or triples; retention | Yes; optional third file; CSV; never expire |
| IS5 | Approve the key; first source; turn on? | Yes; ulan; after comparison |
| IS6 | Approve the sweep | Yes |
| IS7 | Close #170 with IS6; demoted sort names | Close; leave unclassified names as IS6 leaves them |
| IS8 | Approve; cap large geometries? | Yes; measure sizes first |
| IS9 | Close #162; refusals as cluster constraints | Close; yes for dates after measuring |
| IS10 | Close #187 after the check | Yes |
| IS11 | IS11a; IS11b **BASE CLASS** or leave four classes | IS11a yes; leave the four |
| IS12 | Purpose field; relax four required fields | Both |
| IS13 | Hop bound wanted? | Add depth to SEC43b's measurement, then decide |
| IS14 | Cross-class still a problem? | Run the query, then decide |
| IS15 | Does order still matter? | Count blocked events, then decide |
| IS16 | Which field, seen where | Rob |
| IS17 | Keep or close #30 | Keep |
| IS18 | Keep #215; who adds the override | Keep |
| IS19-IS27 | Close each with its comment | Close |
| IS28 | Remove `PREF_MAP`'s `osm`, `gadm`, `bionomia` entries | Don't alone; with the next edit of the table |
| WP1 | Questions 1-7 | Answer 1 first; disable `wikipedia.json` meanwhile |
| WP2 | Only after WP1: client, store, scope | Design B, artifact route |
| WP3 | Only after WP1 | Not now |
| WP4 | Only after WP1 and WP2 | No |

## Corrections to the reports

- **#227** (`issues-code.md`): "no code change needed: a `SparqlPairs`
  artifact ... if the new Getty endpoint serves exactMatch". It does not
  (count 0 on 2026-12-25). IS3.
- **#60**: the report counts 48 explicit calls, 45 of them `__init__`; I
  count 47 and 44. It lists `process/base/reconciler.py:238
  Reconciler.__init__(self, config)` among the non-`__init__` calls; it is an
  `__init__` call, in a class with two bases.
- **DS3** (`datasets-A.md`): "`reconcile_id` index like AAT". AAT's live
  record has `reconcile_label` only; the sources with `reconcile_id` are
  lcsh, lcnaf, viaf and wikidata.
- **#246**: the report recommends the AAT URI as a fallback id; this
  document recommends dropping the node with an event, and gives both.
- **#25** and SEC43b (security fragment) both bound the collector's crawl,
  one by depth and one by count; they share one measurement.
- The two dataset reports do not conflict with each other on any fact I
  compared (Europeana's `purl.org/bncf/tid` exactMatch, in A, is consistent
  with B's bridge descriptions).

## Looked at and not proposed

- Removing `PREF_MAP`'s `osm`, `gadm` and `bionomia` entries now that #2,
  #8 and #11 are closed: a finding about the code, so now IS28 ("don't"
  alone). The rest of this list are ideas considered and rejected.
- Emitting OSM, Libris or Europeana ids as `equivalent` from Wikidata with
  no source behind them: dangling links.
- SOCH / K-samsök as a source of agents (thin records, one namespace per
  museum).
- A CSV form of the indexes (#213), a rename of `internal`/`external`
  (#209), a per-class reconciler order table (#79).
- Renaming `"P5587": "snl"` to match a future `libris` source: only when
  DS5 is done.
- A VGWW rule for six records (DS12's alternative).
- Wikipedia's short description (about 40 characters): adds nothing over
  Wikidata's.

## Not read, not verified

- Web facts in sections A and C are the dataset and Wikipedia reports'
  (pages and dates cited there); I re-fetched nothing except the Getty
  SPARQL endpoint and one AAT record for IS3.
- Per the report only, not re-read by me: `acquirer.py` and
  `sources/getty/mapper.py` (IS14, IS24); `storage/qlever/refgraph.py`,
  `docs/update.md`, `docs/incremental.md`, `docs/refgraph.md` (IS20, IS26);
  `cli/list.py` and the docs named in IS23; `artifacts/ndl.py` and the
  entity judgments (IS19, IS18); `_constrained_union` and `load_diff_pairs`
  bodies (IS9); `_apply_stream` (IS4: where a build's losing YUIDs are in
  hand); `sources/isni/mapper.py` body; `sources/pleiades/mapper.py` outside
  204-214; `process/network/wikidata.py`, `process/base/fetcher.py`,
  `merge_common` (WP2); where a merged record's `equivalent` is filled
  (IS2).
- Not known: the shape of Nomenclature's JSON-LD (DS3); BNCF's dump URL
  (DS4); the uncompressed size of the ISNI dumps; why metatypes lack a YUID
  (IS1); the record in #170; the field in #250; LUX's data licence (WP1).
- The bugs fragment did not exist when this was written. Its BUG numbers
  were added at assembly (2026-12-25), by matching each description to the
  item: IS1 = BUG1, IS2 = BUG5, IS6 and IS7 = BUG19, IS8 = BUG20 and BUG21,
  IS9b = BUG27, IS10 = BUG7, DS2's Pleiades bugs = BUG36.
- No test was run; no code was changed.
