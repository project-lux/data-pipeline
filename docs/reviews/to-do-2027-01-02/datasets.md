# To do: datasets

New sources and datasets: what each offers (a full dump, per-record access, links from Wikidata or another dataset) and what adding it needs.

17 entries, most urgent first: Rob's "high priority", then the source's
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

### DS1. ISNI: configure the source that is already on main (#244)

- **Ids:** `DS1`, `DS1a`, `DS1b` (assessment issues); GitHub issue #244
- **Status:** Awaiting Rob's decision: (1) approve DS1a and DS1b; (2) ISNI's role (recommended: equivalents only, no name matching, no index); (3) `merge_order` (60 is a placeholder; Rob sets it); (4) whether ISNI's names reach merged records (recommended: as mapped, then look at ten merged records on databox_dev). Status comment for #244 drafted, not posted.
- **Priority:** 1
- **Source says it needs:** DS1b after DS1a is merged; a pipeline-configs companion (new `isni.json`, `system.json` `other_external_matches`); a full-size run on databox_dev. DS1a, DS2b, DS3 (and DS4) each add lines to the three tables in `sources/wikidata/base.py`: merge one at a time.

Checked on main 2027-01-02: still as described. `flatten` (`sources/isni/downloader.py:117`) opens `src` with `open(src, "rb")` (line 123); the module docstring still has the "Not configured" paragraph (line 42); `sources/wikidata/base.py` has `"P213": "isni"` in `PREF_MAP` (line 45) and the namespace (line 78) but no P213 in `EQUIVALENT_URIS`; pipeline-configs has no `isni.json`. Since written, BUG3 (PR #717) makes ROR emit its ISNI ids as full-URI equivalents too, so more records carry an unresolved ISNI URI.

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

**Task DS1a. ISNI: read the gzipped dump; Wikidata names the ISNI (fix)**

**After.** None. Waits on DS1.

**Files and symbols.**
- `sources/isni/downloader.py`: `flatten`, `iter_documents`,
  `IsniDownloader.process`, the module docstring.
- `sources/wikidata/base.py`: `EQUIVALENT_URIS`.
- `tests/test_isni.py`.

**Confirm first.**
- `grep -n 'open(src, "rb")' lux_pipeline/sources/isni/downloader.py`: one
  hit, in `flatten`.
- `grep -n 'P213' lux_pipeline/sources/wikidata/base.py`: in `PREF_MAP`
  only, not in `EQUIVALENT_URIS`.
- `ls ../pipeline-configs/subs/sources_cache/isni.json`: absent.

**Steps.**
1. Tests first: a gzipped two-document dump (with `\x1e` separators, as the
   existing fixtures have) passed to `flatten` gives the same lines as the
   plain one; a plain one still works.
2. `flatten` opens `src` with `gzip.open` when its first two bytes are
   `b"\x1f\x8b"`, else as now. Decide by content, not by name.
   `iter_documents`'s progress callback counts bytes read: keep it
   meaningful (compressed bytes, since `process` sets the total from
   `os.path.getsize(raw)`).
3. Add `"P213": "http://isni.org/isni/{ident}"` to `EQUIVALENT_URIS`. A test
   in the Wikidata mapper's tests that a record with P213 gets that
   `equivalent` (find the existing test for `process_equivalents`).
4. Docstring: the OCLC URLs as the configured example; replace the "Not
   configured" paragraph with where the dumps are reachable and that
   `isni.org` itself answers a challenge.

**Must stay identical.** Everything with no P213. Changes on purpose: the
mapped Wikidata record of an item with P213 gains one `equivalent`. Checked
on databox_dev with `mapcmp2.py` over the wikidata sample (differences only
that key) and `lux reconcile --source ycba --no-finish` against the known
~30-line noise in 166k: report how many assertion lines differ and that each
new one names an `isni.org` URI.

**Docs.** `docs/modules.md`: add a `sources/isni/` section (none exists:
`grep -n '^## .*isni' docs/modules.md`), saying what the downloader rewrites
and that the source has no fetcher.

**Not verifiable locally.** The real dump (1.17 GB): DS1b.

**Size.** About 30 lines and tests; half a day.

**Task DS1b. ISNI: the configuration record and a full-size run (new source)**

**After.** DS1a merged. Waits on DS1 (role, `merge_order`).

**Files and symbols.** pipeline-configs only:
`subs/sources_cache/isni.json` (new; the record in DS1),
`system/config_cache/system.json` (`other_external_matches`: remove
`isni.org/isni`; `external_uri_rewrites` unchanged).

**Confirm first.** `grep -n 'isni' ../pipeline-configs/system/config_cache/system.json`:
one match in `other_external_matches`, two rewrites.

**Steps.**
1. Write the record; `LUX_BASEPATH=../pipeline-configs/system lux config
   check` clean (it compares `wikidata_property` with `PREF_MAP`).
2. On databox_dev: `lux download --source isni`, then `lux load --source
   isni`; record the download and rewrite times, documents, records and
   skipped nodes from the log, and the datacache row count.
3. `lux show isni:<id>` for three records (a person with dates, an
   organisation, one with LC and Wikidata links): the mapped record has
   names, dates, the `LocalNumber`, and canonical equivalents.
4. `lux reconcile --source ycba --no-finish` before and after; then
   `lux identify --no-vacuum --no-snapshot` on both sets of assertion files
   with the idmap backed up and restored around it (`day8.sh`): cluster
   counts, conflict events, and the number of clusters that gained an ISNI
   member.
5. Open the pipeline-configs PR with those numbers.

**Must stay identical.** Nothing is expected to: this turns a source on.
The comparison in step 4 is the evidence Rob approves it on. Stop and report
if the largest cluster grows or conflict events rise sharply.

**Docs.** `docs/rebuild.md` section 1 if it lists per-source downloads.

**Not verifiable locally.** All of it beyond `lux config check`.

**Size.** A configuration PR; a day of runs.

**Draft GitHub comment (not posted): #244 [Dataset]: International Standard Name Identifier (ISNI) — status**

> State on 2026-12-25. The downloader and mapper are on main (#372) with tests; no configuration record exists yet, so nothing is loaded. `isni.org`'s dump and record URLs answer automated clients with a Cloudflare challenge, but the same dumps are reachable on OCLC's host: `https://isni.oclc.org:2443/isni/public_export/ISNI_persons.jsonld.gz` (1.0 GB, 2026-04-24) and `ISNI_organizations.jsonld.gz` (169 MB), CC0. Those files are gzipped, which the downloader's rewrite step does not yet read. Wikidata: P213 on 2,588,853 items. A specification (gzip handling, the configuration record, a full-size test load) is written and awaits approval.

### IS3. AAT's exactMatch links (#227): the proposed route does not exist

- **Ids:** `IS3` (assessment issues); GitHub issue #227
- **Status:** Awaiting Rob's decision: (1) Rob asks Getty where the external matches went (or says where the links are now); (2) until then #227 stays open with the status comment (drafted, not posted). No code can be specified before the answer.
- **Priority:** 1 once answered
- **Source says it needs:** Getty's answer. If Getty names an N-Triples file, the work is an `NtPairs` artifact record (configuration only, pipeline-configs).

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

**Draft GitHub comment (not posted): #227 [Enhancement]: Get exactMatch from AAT — status**

> Checked 2026-12-25 against Getty's current endpoint, `https://data.getty.edu/vocab/sparql`: it holds no `skos:exactMatch` triples (`SELECT (COUNT(*) AS ?n) WHERE { ?s skos:exactMatch ?o }` returns 0). The example, aat:300011021, has no external URI among its triples; its attribute assignments are all AAT-to-AAT relationships; and its Linked Art JSON-LD (`https://vocab.getty.edu/aat/300011021.jsonld`) contains neither "exactMatch" nor "wikidata". So the links this issue describes are not served where the pipeline can ask for them. If Getty publishes them as a file or at another endpoint, they can be loaded as a sameAs pairs artifact with configuration only. Until then the AAT-Wikidata bridge is Wikidata's P1014.

### DS2. Pleiades: finish the source (#109)

- **Ids:** `DS2`, `DS2a`, `DS2b` (assessment issues); GitHub issue #109; depends on `BUG36` (assessment bugs, done)
- **Status:** Awaiting Rob's decision: (1) DS2a, enabling the places (recommended: approve); (2) DS2b, one source or two for the place types (recommended: two) and whether the place types are wanted now (memory, 2026-12-22: "Pleiades types deferred too"; later is acceptable); (3) whether CC BY 3.0 attribution by the Pleiades URI is acceptable. Status comment for #109 drafted, not posted.
- **Priority:** 2
- **Source says it needs:** BUG36 (done, PR #736); DS2b after DS2a is merged; pipeline-configs companions (`pleiades.json` loses `"disabled": true`; DS2b a new `pleiades_types.json`).

**Now.** `pipeline-configs/subs/sources_cache/pleiades.json` exists with
`"disabled": true`, namespace `https://pleiades.stoa.org/places/`,
`wikidata_property: ["P1584"]`, `fetch`, `merge_order: 100`, loader, mapper
and downloader classes, and two `input_files` (`place-types.ttl` as
`ttl/other`; `pleiades-places-latest.json.gz` as `graph.gz/raw`) (read).
`PREF_MAP`, `NAMESPACE_PREFIXES` and `EQUIVALENT_URIS` all have P1584 (read),
so Wikidata records already name Pleiades URIs. `PleiadesLoader` adds a `ttl`
container (`sources/pleiades/loader.py:24-30`, read). Since BUG36 (PR #736, merged 2027-01-02) the mapper runs:
`PleiadesMapper.transform` (`sources/pleiades/mapper.py:205-217`) types a
record with no rectype through `guess_type(...).__name__`, maps a Place with
`parse_place`, and for a place type emits a `pleiades_types_unmapped` event
and returns None (`parse_types` is still not wired in).
Place types are written as `classified_as`
`https://pleiades.stoa.org/vocabularies/place-types/<x>` (per the report),
a namespace no source's `matches` covers, so `canonicalize` drops them. `tests/test_pleiades_mapper.py` (from #736) has
three tests over small hand-made records.

**Problem.** 41,480 ancient places (CC BY 3.0, a 137 MB daily JSON dump) are
loaded by nothing. The two mapper bugs were BUG36, done in #736.

**Proposed.** Two PRs (BUG36, which they waited on, is merged).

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

**Task DS2a. Pleiades: enable the places (new source)**

**After.** BUG36 (merged, PR #736). Waits on DS2a.

**Files and symbols.**
- `sources/pleiades/mapper.py`: `PleiadesMapper.transform`, `parse_place`.
- `tests/test_bne_bnf_pleiades_loaders.py`,
  `tests/test_source_downloaders.py`
  (`test_pleiades_downloads_every_input_file_into_dumps_dir`).
- pipeline-configs `subs/sources_cache/pleiades.json`.

**Confirm first.**
- `grep -n 'rectype ==' lux_pipeline/sources/pleiades/mapper.py`: the
  comparisons are with `guess_type(...).__name__` (BUG36, #736).
- `grep -n disabled ../pipeline-configs/subs/sources_cache/pleiades.json`.
- `grep -n sample_config tests/test_source_downloaders.py`.

**Steps.**
1. A mapper test over one real place record (`tests/test_pleiades_mapper.py`
   from #736 uses small hand-made records; add the real one there) (fetch
   `https://pleiades.stoa.org/places/579885/json` once, by hand, and commit
   it as a fixture): a `Place` with names per language, `defined_by`, and
   Wikidata equivalents in whatever form `canonicalize` accepts.
2. A test that the acquirer can fetch with the record's `fetch` template
   through the default fetcher (stubbed session).
3. Rebuild the downloader test on `webui_fixtures` instead of
   `docs/sample_config/pleiades.json`.
4. pipeline-configs PR: remove `"disabled": true`. If DS2b is not approved
   yet, leave the `place-types.ttl` entry where it is.
5. On databox_dev: download, load, `lux show pleiades:579885`; reconcile and
   identify comparison as DS1b step 4.

**Must stay identical.** All output with the source disabled. Enabled:
changes for clusters that gain a Pleiades member; report the count.

**Docs.** `docs/modules.md` `sources/pleiades/` section (add or correct).

**Not verifiable locally.** The full load (41k places) and the comparison.

**Size.** About 100 lines of tests, a one-line configuration change; a day.

**Task DS2b. Pleiades: the place-type vocabulary (new source)**

**After.** DS2a merged. Waits on DS2b (one source or two; whether now).

**Files and symbols.** (as recommended: two sources)
- `sources/pleiades/mapper.py`: `parse_types`; new
  `PleiadesTypeMapper(PleiadesMapper)`.
- `sources/pleiades/loader.py`: `PleiadesLoader.iterate_ttl`,
  `extract_identifier`.
- `sources/wikidata/base.py`: `PREF_MAP`, `NAMESPACE_PREFIXES`,
  `EQUIVALENT_URIS` (P2938).
- pipeline-configs: new `subs/sources_cache/pleiades_types.json`;
  `pleiades.json` loses its `ttl` entry.

**Confirm first.**
- `grep -n 'vocabularies/place-types' lux_pipeline/sources/pleiades/mapper.py`:
  where `parse_place` writes the type URIs.
- What identifier the loader gives a type block
  (`test_pleiades_types_and_places`).

**Steps.**
1. Tests: one TTL block through `PleiadesTypeMapper.transform` gives a
   `Type` with its label and its `owl:sameAs` targets as equivalents; a
   place's `classified_as` URI canonicalises to the new source's namespace.
2. The mapper class; the three table lines
   (`"P2938": "pleiades_types"`, the namespace
   `https://pleiades.stoa.org/vocabularies/place-types/`, the URI template).
3. pipeline-configs: the new record (`type` external, `namespace`,
   `matches`, `wikidata_property: ["P2938"]`, `merge_order` 100,
   `loaderClass` and `mapperClass`, `input_files` with the `ttl/other`
   entry), `lux config check`.

**Must stay identical.** Place records except that their `classified_as`
type references now resolve.

**Docs.** `docs/modules.md` `sources/pleiades/`.

**Not verifiable locally.** A build with both sources.

**Size.** About 80 lines, two configuration records; a day.

**Draft GitHub comment (not posted): #109 Consider Pleiades as new dataset — status**

> State on 2026-12-25. The source exists but is disabled in the live configuration. Dump: `https://atlantides.org/downloads/pleiades/json/pleiades-places-latest.json.gz` (137 MB, rebuilt daily, CC BY 3.0; 41,480 places in release 4.1) and `place-types.ttl` (237 concepts). Wikidata: P1584 on 15,525 items, already emitted as equivalents by the Wikidata mapper. The loader reads both files; the mapper's `transform` cannot run yet (it compares the record class with strings and calls a `parse_concept` that does not exist), and the place-type URIs are in a namespace no source covers. No name reconciliation is planned: places would link through Wikidata. A specification is written and awaits approval.

### DS3. Nomenclature for Museum Cataloging: a new source (#4)

- **Ids:** `DS3` (assessment issues); GitHub issue #4
- **Status:** Awaiting Rob's decision: (1) is the purpose enough to do it now (recommended: yes, at priority 3); (2) CC BY 4.0 attribution by the source URI in `equivalent`: acceptable?; (3) linking by a `reconcile_id` index (recommended for now) or a pairs artifact. Status comment for #4 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** None; a pipeline-configs companion (`nomenclature.json`). Edits the three tables in `sources/wikidata/base.py`: not in parallel with DS1a, DS2b or DS4.

Checked on main 2027-01-02: no `sources/nomenclature/`, no P7749 in `sources/wikidata/base.py`.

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

**Task DS3. Nomenclature: a new source**

**After.** None. Waits on DS3.

**Files and symbols.**
- New: `sources/nomenclature/loader.py` (`NomenclatureLoader(Loader)`),
  `sources/nomenclature/mapper.py` (`NomenclatureMapper(Mapper)`),
  `tests/test_nomenclature.py`.
- `process/base/loader.py`: `iterate_graph`, `should_process_item`,
  `extract_identifier` (read, not changed).
- `sources/wikidata/base.py`: the three tables (P7749).
- pipeline-configs: new `subs/sources_cache/nomenclature.json`.

**Confirm first.**
- Download `https://nomenclature.info/dataset/datadump.jsonld` into an empty
  directory and look at its top-level keys with `python -I`: is there a
  top-level `@graph`; is a concept one item; is `skos:definition` nested or
  a node of its own; how `skos:exactMatch` is written. **If there is no
  top-level `@graph`, or a concept is spread over several items, stop and
  report**: the choices then (a join in the loader, or a Turtle container)
  are Rob's.
- `grep -n 'P7749\|nomenclature' lux_pipeline/sources/wikidata/base.py`:
  nothing.

**Steps.**
1. Fixtures: three concepts cut from the real dump (one with AAT and
   Wikidata exactMatch, one with a closeMatch only, one top concept).
2. Tests first: the loader over a small `@graph` document stores only
   `skos:Concept` items keyed by the id after `/nom/`; the mapper gives a
   `Type` with en/fr/es names, `broader`, a `Description` from the
   definition, `equivalent` from exactMatch only (the closeMatch-only
   concept has none).
3. The two classes. The three table lines:
   `"P7749": "nomenclature"`,
   `"https://nomenclature.info/nom/": "nomenclature"`,
   `"P7749": "https://nomenclature.info/nom/{ident}"`.
4. Linking, as decided. With the `reconcile_id` index: follow `lcsh.json`'s
   `indexes` and `reconcilerClass` and the base `IndexLoader`
   (`process/base/index_loader.py`); a test that a record naming the AAT URI
   reconciles to the Nomenclature id.
5. pipeline-configs companion: the record (`namespace`
   `https://nomenclature.info/nom/`, `matches`, `wikidata_property`,
   `merge_order` just after AAT's, `dumps_dir`, `input_files` of type
   `graph/raw`), `lux config check`.
6. databox_dev: download, load (expect 15,464 records), index, `lux show`
   of `nomenclature:1090`; the ycba reconcile comparison.

**Must stay identical.** All output without the record. With it: clusters
of AAT concepts that gain a Nomenclature member; report the count and any
cluster that now holds two AAT ids.

**Docs.** `docs/modules.md`: a `sources/nomenclature/` section.

**Not verifiable locally.** The load and the comparison.

**Size.** About 250 lines with tests; two days.

**Draft GitHub comment (not posted): #4 Add Nomenclature as a source — status**

> Assessed 2026-12-24. Dump: `https://nomenclature.info/dataset/datadump.jsonld` (124 MB; also Turtle and RDF/XML), updated daily, no registration, CC BY 4.0 (per AASLH). 15,464 concepts at `https://nomenclature.info/nom/<id>` with labels in English, French and Spanish, `skos:broader`, 13,259 `skos:exactMatch` links to AAT and 4,880 to Wikidata. Wikidata: P7749 on 6,070 items. It would add equivalents and labels to AAT concepts LUX already has. A specification is written and awaits approval.

### DS4. BNCF Nuovo soggettario: a new source, after two preconditions (#17)

- **Ids:** `DS4` (assessment issues); GitHub issue #17
- **Status:** Awaiting Rob's decision: (1) close matches: keep the rule and bridge through Wikidata P508 only (recommended), or a BNCF-specific exception in `external_equivalents`; (2) given (1), is 18.6k Italian-labelled concepts enough purpose (if not, close #17); (3) who gets the dump URL. Status comment for #17 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Not started before Rob's close-match decision AND the SKOS dump URL, read in a browser from `https://thes.bncf.firenze.sbn.it/thes-dati_eng.htm` (Cloudflare challenge to scripts); a pipeline-configs companion (`bncf.json`).

**Now.** No code, no record. LC links to BNCF only as
`hasCloseExternalAuthority`, which `sources/lc/equivalents.py` drops except
for one Wikidata URI (read, lines 11-19 and 54-61). BNCF's own record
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

**Task DS4. BNCF: a new source**

**After.** None. **Waits on** DS4: Rob's decision on close matches, and the
SKOS dump URL (read from
`https://thes.bncf.firenze.sbn.it/thes-dati_eng.htm` in a browser; the page
answers a Cloudflare challenge to scripts). Not started before both.

**Files and symbols.**
- New: `sources/bncf/loader.py`, `sources/bncf/mapper.py`,
  `tests/test_bncf.py`.
- `sources/bnf/loader.py` (`BnfLoader`: RDF/XML through `safe_xml`; the
  sibling to read).
- `sources/wikidata/base.py`: the three tables (P508).
- pipeline-configs: new `subs/sources_cache/bncf.json`.

**Confirm first.** The dump's format and size once the URL is known; that
concept URIs are `http://purl.org/bncf/tid/<n>`; how its matches are typed
(`skos:closeMatch`, `skos:exactMatch`).

**Steps.**
1. Tests first, from three concepts cut from the dump: `Type` with Italian
   label, `broader`, scope note; `equivalent` only from the links the
   decision allows (recommended decision: none from close matches).
2. `BncfLoader(Loader)` over the dump with `safe_xml`;
   `BncfMapper(Mapper)`.
3. The three table lines: `"P508": "bncf"`,
   `"http://purl.org/bncf/tid/": "bncf"`,
   `"P508": "http://purl.org/bncf/tid/{ident}"`.
4. pipeline-configs: the record (no `fetch`; `matches:
   ["purl.org/bncf/tid/"]`; `wikidata_property: ["P508"]`), `lux config
   check`.
5. databox_dev: load, `lux show`, reconcile comparison.

**Must stay identical.** All output without the record.

**Docs.** `docs/modules.md`: a `sources/bncf/` section.

**Not verifiable locally.** The load and the comparison.

**Size.** About 250 lines; two days once unblocked.

**Draft GitHub comment (not posted): #17 Add BNCF as source — status**

> Checked 2026-12-24/25. Concept URIs are `http://purl.org/bncf/tid/<n>`; per-record JSON-LD is at `https://thes.bncf.firenze.sbn.it/datiRJ.php?id=<n>` (note: the key `skos:closeMatch` occurs twice in it). Licence CC BY 4.0. The SKOS dump's URL could not be read: the data page answers automated clients with a Cloudflare challenge. Wikidata: P508 on 18,613 items. The link from LC (the 2025-03-07 comment) is `hasCloseExternalAuthority`, and BNCF's own links to LC, GND, BnF, BNE and Wikidata are `skos:closeMatch`; the pipeline takes exact matches only as equivalents, so the exact bridge today is Wikidata. Two things are needed before work: a decision on close matches for this source, and the dump URL.

### DS5. LIBRIS, Swedish National Library (#1): defer

- **Ids:** `DS5` (assessment issues); GitHub issue #1
- **Status:** Awaiting Rob's decision: defer (recommended) and post the status comment, which corrects the 2026-12-22 comment; or close #1. Status comment for #1 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: KB declaring the EMM dump interface stable, and a measured purpose (Wikidata items the last build used with P5587 and none of P244, P245, P214).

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

**Task DS5. LIBRIS (deferred: do not start)**

**After.** KB declares the EMM dump interface stable, and a purpose is
measured (Wikidata items the last build used with P5587 and none of P244,
P245, P214). **Files and symbols** when started: new `sources/libris/`
(loader over `lines.gz/json`, mapper from KBV, an `OwnFeedHarvester` for
EMM); `sources/wikidata/base.py` (`"P5587": "snl"` exists; add P906 and the
templates); pipeline-configs `libris.json`; `other_external_matches` loses
`libris.kb.se/`. **Confirm first.** The dump URL still answers and its lines
are self-contained JSON-LD. **Steps, Must stay identical, Docs.** As DS3's
pattern. **Not verifiable locally.** The dump's size (no Content-Length).
**Size.** Three days.

**Draft GitHub comment (not posted): #1 Add Swedish National Library as a source — status**

> Correction to the 2026-12-22 comment: Libris now has a dump. `https://libris.kb.se/api/emm/full?selection=type:Agent&download=.ndjsonld.gz` (331,187 agents; one JSON-LD document a line; CC0) and a change feed (EMM, Activity Streams 2.0, `https://libris.kb.se/api/emm`), with per-record JSON-LD by content negotiation and no key (checked 2026-12-24/25). KB says the dump listing "will NOT look like this for long". Wikidata: P5587 on 150,670 items, 73,090 of which already carry an LC or ULAN id. Deferred. What would unblock it: a stable dump interface, and a stated purpose (#248), such as a count of Swedish names in LUX that have a Libris link and no LC, ULAN or VIAF id.

### DS6. Europeana (#5): defer

- **Ids:** `DS6` (assessment issues); GitHub issue #5
- **Status:** Awaiting Rob's decision: defer (recommended), or close as "agents and places add nothing". Status comment for #5 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: a stated purpose for the 3,320 concepts' match sets, an API key registered to the project, and Rob's view on a harvester that needs a key.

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

**Task DS6. Europeana (deferred: do not start)**

**After.** A stated purpose for the 3,320 concepts' match sets, and an API
key. **Files and symbols** when started: a harvester over
`https://api.europeana.eu/entity/search?type=concept` and, recommended, a
pairs artifact from the `exactMatch` sets rather than a source of records.
**Confirm first.** Whether an entity dump has appeared. **Steps.** To be
written when unblocked. **Not verifiable locally.** The API with a key.
**Size.** Two days.

**Draft GitHub comment (not posted): #5 Add Europeana as a source — status**

> Checked 2026-12-24. The download service (4,545 weekly Turtle zips) holds object records, not the entity collection that P7704 (167,017 Wikidata items) points at; no entity dump was found. The Entity API (key by registration; JSON-LD) serves 170,053 agents, 170,081 places, 3,320 concepts and 5,606 organisations. The agents are drawn from Wikidata and the places from GeoNames, which LUX already has. The 3,320 concepts carry exactMatch sets (AAT, LC, GND, BnF, BNE, NDL, BNCF, Wikidata) and are the only part that would add anything; that would be a harvest of the API, not a dump load. Deferred. What would unblock it: a purpose for those match sets, and an API key.

### DS7. KulturNav and SOCH / K-samsök (#10): defer

- **Ids:** `DS7` (assessment issues); GitHub issue #10
- **Status:** Awaiting Rob's decision: defer (recommended), and split SOCH off as "not planned". Status comment for #10 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: KulturNav's Linked Art data public and its API v2.0 out (2027).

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

**Task DS7. KulturNav (deferred: do not start; SOCH not planned)**

**After.** KulturNav's Linked Art data is public and API v2.0 is out
(2027). **Files and symbols** when started: new `sources/kulturnav/`
(harvester over `api/list/<dataset>`, a loader that keeps only records whose
own `license` is CC0, PD or CC BY, a mapper that should then be thin);
`sources/wikidata/base.py` (P1248); pipeline-configs `kulturnav.json` with
`matches` for http and https. **Confirm first.** The Linked Art profile.
**Steps.** To be written when unblocked. **Size.** Three to four days.

**Draft GitHub comment (not posted): #10 Add kulturnav, SOCH as sources — status**

> Checked 2026-12-24. KulturNav: 533,959 published entities (261,965 places, 73,124 persons, 34,872 organisations, 34,739 concepts) in 1,661 datasets; per-record JSON-LD without a key; the licence is set per record; no dump without a login, but `api/list/<dataset>` can be read in full; API v2.0 is due in 2027. Wikidata: P1248 on 81,177 items. K-samsök (SOCH): 122,678 person records, CC0, thin; no dump (search crawl or RAÄ's download CLI); a new platform is due in 2027. Wikidata: P1260 on 318,299 items, mostly monuments and buildings. Deferred, as the 2026-12-22 comment says, until KulturNav's Linked Art data is public.

### DS9. YAGO 4.5 for the Wikidata class guesser (#223): defer, measure first

- **Ids:** `DS9` (assessment issues); GitHub issue #223
- **Status:** Awaiting Rob's decision: defer with the 50-item measurement as the next step (recommended), or close in favour of per-item overrides; and the CC BY-SA question. Status comment for #223 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: Rob approving the 50-item measurement (step 0, no PR); an answer on whether a class chosen from CC BY-SA data can be published in CC0 records.

**Now.** `WdMapper.guess_type` (`sources/wikidata/mapper.py:122` on; read at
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

**Task DS9. YAGO for the class guesser (deferred: measurement only)**

**After.** Rob approves the measurement. **Step 0 (no PR):** 50 Wikidata
items known to be misclassified (from #215, the type overrides, the AI
`class_override` rows), each asked of `https://yago-knowledge.org/sparql`
for its class; report how many YAGO gets right and how many it does not
have. **If Rob then approves building:** an `ArtifactGenerator` in
`artifacts/` reading the YAGO facts and taxonomy files, a `CompiledStore` of
`Q-id -> top class` under `indexes_dir`, and `WdMapper.guess_type`
consulting it first. **Must stay identical.** Nothing: it is a fix to
classes, measured by the count of Wikidata records whose class changes.
**Not verifiable locally.** The 12.4 GB download. **Size.** Half a day for
step 0; three days if built.

**Draft GitHub comment (not posted): #223 [Enhancement]: Incorporate YAGO into Wikidata Guesser — status**

> Checked 2026-12-25. YAGO 4.5 is a 12.4 GB zip of Turtle (last release 2024-04-09), CC BY-SA 3.0, with eight schema.org top classes and a mapping to Wikidata by `owl:sameAs` or a `_Q<id>` name suffix. It could separate Person, Group and Place; it cannot choose among Type, Material and Language, or among the creative-work classes. Deferred. What would unblock it: a measurement (what YAGO says for about 50 Wikidata items the guesser is known to get wrong, such as #215's), and an answer on whether a class chosen from CC BY-SA data can be published in CC0 records.

### DS10. National Library of Korea (#228): defer

- **Ids:** `DS10` (assessment issues); GitHub issue #228
- **Status:** Awaiting Rob's decision: defer (recommended). Status comment for #228 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: YUL asking for Korean authority coverage with a count, and a direct download URL from NLK (nlklod@korea.kr).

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

**Task DS10. National Library of Korea (deferred: do not start)**

**After.** YUL asks for Korean authority coverage with a count, and NLK
gives a direct download URL. **Files and symbols** when started: new
`sources/nlk/`; `sources/wikidata/base.py` (P5034); pipeline-configs
`nlk.json` (namespace `http://lod.nl.go.kr/resource/`). **Confirm first.**
The shape of the Turtle dump (one triple a line or not). **Size.** Two to
three days.

**Draft GitHub comment (not posted): #228 [Dataset]: National Library of Korea — status**

> Checked 2026-12-25. Dumps exist (1,861,467 personal names, 156,236 corporate names, 257,777 subject headings; Turtle, RDF/XML and JSON; KOGL Type 1 and CC0; dated 2026-12-04) at `https://lod.nl.go.kr/home/dataset/datadownload.do`, behind a form with no direct file URLs. Per record: `https://lod.nl.go.kr/resource/{id}` redirects to Turtle at `http://lod.nl.go.kr/data/{id}`. Wikidata: P5034 on 108,161 items. NLK's own interlinking counts (VIAF 1,037,110; LC names 188,154) mean most of its people are already reachable through VIAF and Wikidata. Deferred. What would unblock it: a stated purpose with a count of Yale records that would gain, and a direct download URL.

### DS11. CERL Thesaurus (#229): defer

- **Ids:** `DS11` (assessment issues); GitHub issue #229
- **Status:** Awaiting Rob's decision: defer (recommended); and whether someone should write to CERL now (recommended: ask Beinecke for the purpose). Status comment for #229 drafted, not posted.
- **Priority:** 3
- **Source says it needs:** Deferred: `data.cerl.org` answering, CERL confirming a dump or permitting harvesting, a stated purpose (Beinecke imprints).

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

**Task DS11. CERL Thesaurus (deferred: do not start)**

**After.** `data.cerl.org` answers, CERL confirms a dump or permits
harvesting, and a purpose is stated (Beinecke imprints). **Files and
symbols** when started: new `sources/cerl/` (fetcher with
`Accept: application/rdf+xml`, `safe_xml`; mapper for `cnp`/`cnc`/`cnl`);
`sources/wikidata/base.py` (P1871); a `cerl_gnd` pairs artifact from the
beacon file. **Size.** Three to four days.

**Draft GitHub comment (not posted): #229 [Dataset]: CERL — status**

> Checked 2026-12-25. No dump was found, and `data.cerl.org`, `thesaurus.cerl.org` and `documents.cerl.org` did not answer on two attempts that day; the linked-data documentation pages are 404 since CERL's site moved. Older documentation describes RDF/XML per record by content negotiation, a GND beacon file and an ODC-BY-like licence. Wikidata: P1871 on 433,621 items. Deferred. What would unblock it: the host answering, CERL confirming a dump or that bulk harvesting is acceptable, and a stated purpose (the likely one is printers and publishers named in early printed books' imprints).

### DS8. Datasets from the Netherlands (#99): close and re-scope

- **Ids:** `DS8` (assessment issues); GitHub issue #99
- **Status:** Awaiting Rob's decision: close #99 with the draft comment and re-scope (recommended), or keep it with the `defer` label and a status comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing for the close. Reopening RKDartists needs the count described below first.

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

**Draft closing comment (not posted): #99 Consider datasets from NL — close**

> The NDE dataset register is a catalogue, not a dataset to load: 3,483 `dcat:Dataset` entries, with a SPARQL endpoint at `datasetregister.netwerkdigitaalerfgoed.nl/sparql` that needs no key (checked 2026-12-25). The Dutch authorities Wikidata links to are RKDartists (P650, 117,897 items), RKDimages (P350, 91,766) and the KB's NTA (P1006, 601,828). RKD publishes its whole knowledge graph as one 10.7 GB gzipped N-Triples file under ODC-BY 1.0 (`https://rkd.triply.cc/rkd/RKD-Knowledge-Graph/download.nt.gz`, modified 2026-12-16) and per-record JSON-LD at `https://data.rkd.nl/artists/{id}`. Closing this pointer; a proposal for a named dataset should state its purpose (#248), for example the number of artists in LUX that link to RKD and to no other authority.

### DS12. Van Gogh Worldwide (#97): close

- **Ids:** `DS12` (assessment issues); GitHub issue #97
- **Status:** Awaiting Rob's decision: close #97 with the draft comment (recommended), or the six-record rule. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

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

**Draft closing comment (not posted): #97 Merge Spinque/VGWW additions back to YUAG — close**

> Checked 2026-12-25. The VGWW catalogue is downloadable (49 N-Triples files, 126 MB, CC0 or CC BY 4.0; the per-dataset URLs are `.../vangoghworldwide/<slug>/data/export.nt`), but the YUAG set is YUAG's own Linked Art export (six objects), the artwork API holds nothing LUX lacks, letters can only be recovered by joining two files through blank nodes, and there is no bibliography endpoint and no Wikidata property. VGWW is neither a Yale unit nor an authority, so the pipeline has no role for it. Letter links on the six Van Gogh records would be an addition to YUAG's own records.

### DS14. Bionomia (#8, closed): send the YPM package links to YPM?

- **Ids:** `DS14` (assessment issues); GitHub issue #8 (closed by Rob 2026-12-25)
- **Status:** Awaiting Rob's decision: whether the package links are sent to YPM. Not a pipeline task; the source itself was declined (see declined DS14).
- **Priority:** unset
- **Source says it needs:** Nothing in the pipeline.

The collector and determiner attributions for Yale Peabody's ten GBIF datasets (1,594 person-dataset links, CC0 packages at `bionomia.net/dataset/<gbifKey>/datapackage.json`) are YPM's to use in its own specimen records.

### DEV-4. The internal sources have no `export` entry

- **Ids:** `DEV-4` (outstanding)
- **Status:** Awaiting Rob: where each Yale unit's export is published (the S3 URLs). Then a pipeline-configs companion PR and databox_dev loads.
- **Priority:** unset
- **Source says it needs:** Rob: where each unit's export is published (the S3 URLs); databox_dev.

- **From:** devbox-install-2026-12-14.md, summary #4.
- **Kind:** fix (pipeline-configs)
- **Status on 2026-12-25:** not started. pipeline-configs `subs/sources_cache/`:
  `ipch.json` has `input_files.records` with a `path` and no `url`;
  `ycba.json` and `ypm.json` have `records` with URLs; `pmc.json` and
  `yuag.json` have only `dumpFilePath`; none has `input_files.export`.
  gbif got one in pipeline-configs #56.
- **Now:** on a new machine `lux load --source ipch,pmc,ycba,ypm,yuag`
  fails (no configured `records` file exists) and the sources' LUX exports,
  which are what a new machine is given, load only with `--type export
  --file ./<src>` one source at a time.
- **To do:** in pipeline-configs, give each of the five an
  `input_files.export` list as `gbif.json` has (`path`, `"type":
  "lines.gz/tabjson"`, `"slice": "files"`, and a `url` where the export is
  published); `lux config check`; `lux download --source <src> --type
  export` then `lux load --source <src> --type export` on databox_dev, the
  datacache counts equal to the ones the `--file` loads gave (ypm ~2.7M,
  yuag ~477k, pmc ~188k, ycba ~143k, ipch 8,848). The assessment's IN1 and
  IN49 (the assessment's architecture) change the same keys: do it with them.
- **Size:** small.

### TODO-16. VIAF in `bnf_links`

- **Ids:** `TODO-16` (outstanding)
- **Status:** Awaiting Rob's decision (with the VIAF decision, DEV-20). Recommended: confirm no and close (the record's note already says why).
- **Priority:** unset
- **Source says it needs:** Rob

- **From:** `docs/to-do.txt` E.16 ("Your decision on VIAF in bnf_links: 2.6M more pairs, and the store build's peak goes from 4.4 to 9.8 GB")
- **Kind:** decision
- **Status on 2026-12-25:** not decided on record. pipeline-configs `subs/artifacts_cache/bnf_links.json` `include` is wikidata, geonames and orcid `exact_match` only, and its note says "Not VIAF (on both sides' records already; 2.6M pairs)": the state the question was asked in.
- **Now:** as above.
- **To do:** if no: nothing (the note already says why); close this. If yes: add `dump_extref-viaf_exact_match.nt` (check the member's name in the tar) to `include` in a pipeline-configs PR, `lux config check`, remake `bnf_links` and `pairs` on databox_dev and record the pairs store's size and peak memory.
- **Size:** one line of config

### DEV-8. BNE's downloads answer 403

- **Ids:** `DEV-8` (outstanding)
- **Status:** UNVERIFIED (no network from the repository). BNE was "left out of this install" (Rob); Rob decides if the answer is "fetched by hand".
- **Priority:** unset
- **Source says it needs:** network; Rob if the answer is "by hand".

- **From:** devbox-install-2026-12-14.md, summary #8.
- **Kind:** fix (pipeline-configs)
- **Status on 2026-12-25:** UNVERIFIED (no network from here). On 2026-12-14 every
  `www.bne.es/media/datosgob/...-JSON.zip` answered 403 from databox_dev;
  pipeline-configs `bne.json` still names those URLs
  (`input_files.records`, `zip/arraylines/json`).
- **Now:** a new machine cannot download BNE; the build server has its
  copy.
- **To do:** from a machine with a browser, find whether the files moved or
  the site refuses automated clients (a User-Agent); fix the URLs in
  pipeline-configs, or record in `bne.json`'s `note` that the files are
  fetched by hand. `lux download --source bne` on databox_dev.
- **Size:** small.
