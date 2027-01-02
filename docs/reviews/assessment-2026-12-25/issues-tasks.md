# Issue, dataset and Wikipedia tasks (2026-12-25): for implementing agents

**No task starts until Rob has approved it.** The proposals, their reasons and
the decisions Rob must make are in `issues.md`; the numbers here are the
same. A task that "waits on" a decision is not started until that decision is
recorded in the review document. Items whose recommendation is to close an
issue have no task: their comments are in `issue-comments.md`.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against `main`.
  **Never stack PRs.** Where a task depends on another, wait until that one is
  merged, then branch from `main`.
- Read `CLAUDE.md` and the task's `docs/modules.md` sections first. Line
  numbers are from `main` at `f3e9c633`; find the symbols by name.
- **Confirm the item before changing anything**: run the greps the task gives
  and compare with what it says. If the code has moved on, stop and report.
- These tasks are mostly **fixes** (output changes on purpose) or **new
  sources** (no output change until a configuration record is added). Each
  says which. No other behaviour change to reconcile, identify, merge or
  export logic.
- Never edit a `with timer.stage(...)` block. The loops in `process/phases/`
  are not edited. Methods those loops call may be changed where the task
  says so.
- No shim. A new config key is optional with a fallback, described in
  `config_schema.py`, and set in a pipeline-configs companion PR checked with
  `LUX_BASEPATH=../pipeline-configs/system lux config check`. Never edit the
  local instance.
- A new source extends the bases in `process/base/` and lives in
  `sources/<name>/`; XML is parsed with `process/utils/safe_xml`; a
  component's `__init__` opens no files; library code never prints.
- A base class change is marked **BASE CLASS** and needs Rob's approval of
  that proposal specifically.
- Tests first, then `python -m pytest tests/ -q` (Python
  `/Users/rs2668/Development/ENV/bin/python`). Build tests on
  `tests/webui_fixtures.py`, never on `docs/sample_config` or pipeline-configs.
- The PR body says what changed, the test counts, what was not verified, and
  the pipeline-configs note. A PR that settles an issue says "Closes #n" only
  when Rob approved closing it.
- IS1, IS2, IS6, IS8, IS9b and IS10b are also in the bugs fragment, and
  the bugs entry is the one kept: BUG1, BUG5, BUG19, BUG20 with BUG21,
  BUG27 and BUG7. **Do the bugs task, not the one here**; each entry below
  says so at its head and stays as the issue side's statement of the same
  work. Anything it has that the bugs task lacks (the issue to close, a
  test case) goes into that PR. The register is in `README.md`.

## Review items with no task entry

| Item | Why there is no task |
|---|---|
| DS8, DS12, IS19-IS27 | a closing comment (`issue-comments.md`), no code |
| DS13, DS14, DS15 | closed by Rob on 2026-12-25 |
| IS3, IS16 | nothing can be specified until Rob answers |
| IS7 | fixed by IS6's PR, which is BUG19's |
| IS17, IS18 | kept open, no work |
| WP1 | a decision; its one action (disable `wikipedia.json`) is a pipeline-configs edit Rob approves there |

## Dependencies at a glance

| Task | After | Waits on decision |
|---|---|---|
| DS1a | none | DS1 |
| DS1b | DS1a merged | DS1 (role, `merge_order`) |
| DS2a | BUG36 merged (the two Pleiades mapper faults, one item) | DS2a |
| DS2b | DS2a merged | DS2b (one source or two; now or later) |
| DS3 | none | DS3 (purpose, licence, linking) |
| DS4 | none | DS4 (close matches; the dump URL) |
| DS5, DS6, DS7, DS9, DS10, DS11 | not to be started | deferred: each names what unblocks it |
| IS1 | none | IS1 (drop or fall back) |
| IS2 | none | IS2 (both hierarchies; key per source) |
| IS4a | none | IS4 (**BASE CLASS**; backup) |
| IS4b | IS4a merged | IS4 (CSV or triples) |
| IS5 | none | IS5 |
| IS6 | none | IS6 |
| IS8 | none | IS8 |
| IS9b | #162 closed and the new issue opened | IS9 |
| IS10a | none (a check, no PR) | none |
| IS10b | IS10a shows subjects unmapped | none |
| IS11a | no open PR touching `sources/*/mapper.py` | IS11 |
| IS11b | IS11a merged | IS11 (**BASE CLASS**) |
| IS12 | none | IS12 |
| IS13 | SEC43b's measurement | IS13 |
| IS14 | the query in IS14 | IS14 (**BASE CLASS**) |
| IS15 | the blocked-events count | IS15 |
| WP2a, WP2b, WP2c | each after the one before | **only if Rob approves the licence question (WP1)** |
| WP3, WP4 | not to be started | WP1, and Rob choosing them over WP2 |

DS1a, DS3, IS1, IS5, IS12 touch disjoint files and can run in parallel. IS1
and IS6 both edit `sources/lux/final/mapper.py`: run one after the other. IS2
and IS8 both edit `process/merger.py`: likewise. DS1a, DS2b and DS3 each add
lines to the three tables in `sources/wikidata/base.py`: merge one at a time.

---

## DS1a. ISNI: read the gzipped dump; Wikidata names the ISNI (fix)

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

## DS1b. ISNI: the configuration record and a full-size run (new source)

**After.** DS1a merged. Waits on DS1 (role, `merge_order`).

**Files and symbols.** pipeline-configs only:
`subs/sources_cache/isni.json` (new; the record in `issues.md` DS1),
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

## DS2a. Pleiades: enable the places (new source)

**After.** BUG36, the bugs fragment's Pleiades mapper item (rectype compared with
strings; `parse_concept` missing) merged. Waits on DS2a.

**Files and symbols.**
- `sources/pleiades/mapper.py`: `PleiadesMapper.transform`, `parse_place`.
- `tests/test_bne_bnf_pleiades_loaders.py`,
  `tests/test_source_downloaders.py`
  (`test_pleiades_downloads_every_input_file_into_dumps_dir`).
- pipeline-configs `subs/sources_cache/pleiades.json`.

**Confirm first.**
- `grep -n 'rectype ==' lux_pipeline/sources/pleiades/mapper.py`: no string
  comparisons left (the BUG items are in).
- `grep -n disabled ../pipeline-configs/subs/sources_cache/pleiades.json`.
- `grep -n sample_config tests/test_source_downloaders.py`.

**Steps.**
1. A mapper test over one real place record (fetch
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

## DS2b. Pleiades: the place-type vocabulary (new source)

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

## DS3. Nomenclature: a new source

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

## DS4. BNCF: a new source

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

## DS5. LIBRIS (deferred: do not start)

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

## DS6. Europeana (deferred: do not start)

**After.** A stated purpose for the 3,320 concepts' match sets, and an API
key. **Files and symbols** when started: a harvester over
`https://api.europeana.eu/entity/search?type=concept` and, recommended, a
pairs artifact from the `exactMatch` sets rather than a source of records.
**Confirm first.** Whether an entity dump has appeared. **Steps.** To be
written when unblocked. **Not verifiable locally.** The API with a key.
**Size.** Two days.

## DS7. KulturNav (deferred: do not start; SOCH not planned)

**After.** KulturNav's Linked Art data is public and API v2.0 is out
(2027). **Files and symbols** when started: new `sources/kulturnav/`
(harvester over `api/list/<dataset>`, a loader that keeps only records whose
own `license` is CC0, PD or CC BY, a mapper that should then be thin);
`sources/wikidata/base.py` (P1248); pipeline-configs `kulturnav.json` with
`matches` for http and https. **Confirm first.** The Linked Art profile.
**Steps.** To be written when unblocked. **Size.** Three to four days.

## DS9. YAGO for the class guesser (deferred: measurement only)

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

## DS10. National Library of Korea (deferred: do not start)

**After.** YUL asks for Korean authority coverage with a count, and NLK
gives a direct download URL. **Files and symbols** when started: new
`sources/nlk/`; `sources/wikidata/base.py` (P5034); pipeline-configs
`nlk.json` (namespace `http://lod.nl.go.kr/resource/`). **Confirm first.**
The shape of the Turtle dump (one triple a line or not). **Size.** Two to
three days.

## DS11. CERL Thesaurus (deferred: do not start)

**After.** `data.cerl.org` answers, CERL confirms a dump or permits
harvesting, and a purpose is stated (Beinecke imprints). **Files and
symbols** when started: new `sources/cerl/` (fetcher with
`Accept: application/rdf+xml`, `safe_xml`; mapper for `cnp`/`cnc`/`cnl`);
`sources/wikidata/base.py` (P1871); a `cerl_gnd` pairs artifact from the
beacon file. **Size.** Three to four days.

---

## IS1. No metatype node with a null id (#246) (fix)

**Duplicate of BUG1: do BUG1's task, not this one.**

**After.** None. Waits on IS1 (drop, or AAT URI). Also in the bugs fragment.

**Files and symbols.** `sources/lux/final/mapper.py`:
`check_for_metatypes`, `metatype_yuid_cache`.

**Confirm first.** `grep -n 'mdy = self.idmap\[md\]' lux_pipeline/sources/lux/final/mapper.py`:
one hit, with no None check after it.

**Steps.**
1. Test first: a stub idmap that returns None for the metatype's typed key;
   the transformed record has no node whose `id` is None, and an event with
   `failure="metatype_unidentified"` was emitted (as recommended); with a
   YUID, the node is as today.
2. In `check_for_metatypes`: when `mdy` is None, skip the append and call
   `event("maps", ...)` (`log.py`) with the record's id and the AAT URI.
   Remember the miss so the idmap is asked once per metatype per worker.
   (If Rob chose the fallback: `id` = the AAT URI instead.)

**Must stay identical.** Every record whose metatypes all have YUIDs: unit
test over fixed input. Changes on purpose: the null-id node is absent.

**Docs.** `docs/modules.md`, the final mapper's section: one sentence.

**Not verifiable locally.** How many records a build affects, and why those
metatypes have no YUID: read the event counts after the next databox_dev
build and report.

**Size.** About 10 lines and a test.

## IS2. `trust_place_hierarchy` (#394) (fix)

**Duplicate of BUG5: do BUG5's task, not this one.**

**After.** None. Waits on IS2. Also in the bugs fragment.

**Files and symbols.**
- `process/merger.py`: `Merger.pre_merge_fixes`.
- `sources/lux/final/mapper.py`: the only-parent block in `transform`
  ("A Place's only parent is dropped unless ...").
- `config_schema.py`: `SOURCE`.
- pipeline-configs `subs/sources_cache/ypm.json`.

**Confirm first.**
- `grep -n 'Trash part_of' lux_pipeline/process/merger.py`.
- That a merged Place's `equivalent` lists its internal members' URIs
  (read where the merger fills `equivalent`; if it does not, stop and
  report: the final mapper then has no way to know a trusting source is in
  the cluster).
- `grep -rn trust_place_hierarchy lux_pipeline ../pipeline-configs`: nothing.

**Steps.**
1. Tests first (`tests/test_merge_batch.py` stubs): an internal Place from
   a trusting source with `part_of`, merged with an external member with
   `part_of`: the internal `part_of` survives (and the external one too, as
   recommended); the same with the key unset: today's result. A final-mapper
   test: a Place with one internal-only parent keeps it when a trusting
   source's URI is among its equivalents.
2. `_k("bool", ...)` for `trust_place_hierarchy` in `SOURCE`, default
   false, internal sources.
3. `pre_merge_fixes`: skip the two `del`s for a record whose source record
   has the key. Do not touch the loop that calls it.
4. Final mapper: skip the only-parent rule for a Place with an equivalent
   in a trusting source's namespace.
5. pipeline-configs companion: the key on `ypm.json`; `lux config check`.

**Must stay identical.** Every record with no member from a trusting
source: unit tests, and with the key unset everywhere, all output. Merge has
no comparison tool: **comparison to be built** as its own task (`lux merge
--recid` over a fixed list of YPM place YUIDs, merged records dumped and
diffed), or checked by hand on ten YPM places on databox_dev.

**Docs.** `docs/modules.md`: `process/merger.py` and the final mapper.

**Not verifiable locally.** The effect on real YPM places; cycles with two
parents.

**Size.** About 40 lines and tests; a day.

## IS4a. Redirects in the idmap (#26) (BASE CLASS)

**After.** None. Waits on IS4 (the two methods on `AbstractIdmap`; the
backup).

**Files and symbols.**
- `storage/idmap/abstract.py`: `AbstractIdmap`.
- `storage/idmap/postgres.py`: `IdMap.TABLES`, `backup_tables`, `restore`.
- `storage/idmap/memory.py`: `IdMap`.
- `storage/portable.py`: `IDMAP_JSONL`.
- `process/identity_resolver.py`: `_best_claim`, `_apply_stream`,
  `_delete_dead_yuids`, `apply_incremental` (`out["absorbed"]`).
- `tests/test_identity.py`, `tests/test_update_identify.py`.

**Confirm first.**
- `grep -n 'redirect' lux_pipeline/storage/idmap/*.py`: nothing about YUIDs.
- Read `_apply_stream`: where a cluster's winning YUID and the other YUIDs
  its members held are both in hand. If they are never in hand together in
  the streaming path, stop and report where they could be.
- How `backup_tables` and `restore` name the idmap's files in a manifest
  entry, and what `restore` does with a file it does not expect.

**Steps.**
1. Tests first: memory idmap; two prior clusters joined by a new assertion:
   one redirect `loser -> winner`; a cluster that splits: none; A absorbed
   into B and later B into C: both rows point at C; an update's `absorbed`
   gives the same rows.
2. `AbstractIdmap.record_redirects(pairs, token)` (default: nothing) and
   `iter_redirects(since=None)` (default: nothing).
3. Postgres: the third table in `TABLES`
   (`old_yuid TEXT PRIMARY KEY, new_yuid TEXT NOT NULL, token TEXT`),
   an upsert that also repoints rows whose `new_yuid` is being redirected.
   Memory: a dict.
4. Identify calls `record_redirects` once per run with the pairs, after the
   assignment is applied; only for YUIDs left with no members.
5. Backup, as decided: an optional third file in the idmap's entry, native
   and portable; a backup without it restores with an empty table. Tests
   for both directions.

**Must stay identical.** Clusters, YUIDs, member rows, the registry:
`tests/test_identity.py`, and on databox_dev `lux identify --no-vacuum
--no-snapshot` on fixed assertion files with the idmap backed up and
restored around it (`day8.sh`), fingerprint equal to main's. A backup taken
on main restores on the branch.

**Docs.** `docs/modules.md`: `storage/idmap/abstract.py`, the Postgres
idmap, `process/phases/identify.py`; `docs/artifacts.md` or the backup
document if it lists the idmap's files.

**Not verifiable locally.** The full-size identify; native backup and
restore.

**Size.** About 150 lines and tests; two days.

## IS4b. Export the redirects (#26)

**After.** IS4a merged. Waits on IS4 (CSV or triples).

**Files and symbols.** The export command's types (`cli/export.py`: find
how `--type refs` is declared and follow it); an upload record in
pipeline-configs.

**Confirm first.** `lux export --help` lists its `--type` values; where
`refs` is written.

**Steps.** Tests first (rows in a memory idmap -> `redirects.csv` with
header `old,new`, sorted). The export type; pipeline-configs companion
adding the file to the upload record that sends the export.

**Must stay identical.** Every other export type.

**Docs.** `docs/cli.md` (export), `docs/modules.md`.

**Not verifiable locally.** The upload.

**Size.** About 60 lines; half a day.

## IS5. `reconcile_trust_existing` (#48) (fix, off by default)

**After.** None. Waits on IS5.

**Files and symbols.** `process/reconciler.py`:
`Reconciler.call_reconcilers`; `config_schema.py`: `SOURCE`.

**Confirm first.**
- `grep -n 'for r in reconcilers' lux_pipeline/process/reconciler.py`: one
  loop, inside `while new_equivs`.
- `grep -rn reconcile_trust_existing lux_pipeline ../pipeline-configs`:
  nothing.

**Steps.**
1. Test first: two stub reconcilers with `namespace` and `config`; a record
   with an equivalent in the first's namespace. Key unset: both are called.
   Key set on the first: only the second is called; a record with no such
   equivalent: both.
2. `_k("bool", "Skip this source's reconciler for a record that already
   names one of its URIs.")` in `SOURCE`.
3. In the loop, before `r.reconcile`: `continue` when
   `r.config.get("reconcile_trust_existing")` and any id in `ids` starts
   with `r.namespace`. Use `getattr` guards if a reconciler has no `config`
   (check the global one).

**Must stay identical.** With the key unset: reconcile output, by
`lux reconcile --source ycba --no-finish` on databox_dev within the known
noise. No pipeline-configs change in this PR ("pipeline-configs: no change;
the key is optional and unset").

**Docs.** `docs/modules.md` `process/reconciler.py`.

**Not verifiable locally.** The experiment itself: the key set for `ulan`
through `LUX_LOCAL_CONFIG` on databox_dev, assertion files and refused links
compared. Report it; do not turn it on.

**Size.** About 10 lines and a test.

## IS6. Drop empty arrays from merged records (#247, #170) (fix)

**Duplicate of BUG19: do BUG19's task, not this one.**

**After.** None (not at the same time as IS1). Waits on IS6. Also in the
bugs fragment.

**Files and symbols.** `sources/lux/final/mapper.py`: `transform`, the
sort-name block, the self-reference block.

**Confirm first.** `grep -n '== \[\]\|drop_empty' lux_pipeline/sources/lux/final/mapper.py`:
no sweep exists. Find where `apply_record_fixes` is called in `transform`.

**Steps.**
1. Tests first: a name whose only classification is a losing Sort Name; a
   record whose only `part_of` is itself; a Place whose only parent is
   dropped. Each has no empty list afterwards; `""`, `0` and `False` values
   are untouched.
2. `drop_empty(data)` on the mapper class: recursive, removes keys whose
   value is `[]` or `{}`. Called at the end of `transform`, before the
   record fixes.

**Must stay identical.** Records with no empty list: unit test.
`mapcmp2.py` covers `transform` + `post_mapping` of source mappers, not the
final mapper; say so.

**Docs.** `docs/modules.md`, the final mapper.

**Not verifiable locally.** The count of affected records; the record in
#170.

**Size.** About 25 lines and tests.

## IS8. MultiPolygons through place merging (#168) (fix)

**Duplicate of BUG20 and BUG21: do those two tasks, not this one.**

**After.** None (not at the same time as IS2). Waits on IS8. Also in the
bugs fragment.

**Files and symbols.** `process/merger.py`: `Merger.merge_place`;
`sources/wof/mapper.py`: the MultiPolygon branch.

**Confirm first.** `grep -n 'startswith("POINT")' lux_pipeline/process/merger.py`;
`grep -n 'real multipolygon' lux_pipeline/sources/wof/mapper.py`.

**Steps.**
1. Tests first: point against multipolygon (multipolygon wins); polygon
   against multipolygon (the larger area wins); invalid WKT still emits the
   `invalid_wkt` event; a WOF record with a two-part geometry maps to a
   `MULTIPOLYGON` WKT.
2. `merge_place`: parse any WKT; compare by area, then coordinate count.
3. `WofMapper`: build the MultiPolygon's WKT instead of `coords = []`.

**Must stay identical.** Places whose shapes are points and single
polygons: unit tests, and `mapcmp2.py` on the wof sample (differences only
in records with a real multipolygon). Merge: comparison to be built.

**Docs.** `docs/modules.md`: `process/merger.py`, `sources/wof/`.

**Not verifiable locally.** Record sizes with country multipolygons; report
the largest `defined_by` after a databox_dev load.

**Size.** About 40 lines and tests.

## IS9b. Collector refusals as different-from constraints (#162's finding) (fix)

**Duplicate of BUG27: do BUG27's task, not this one.**

**After.** #162 closed, the new issue opened. Waits on IS9. Also in the
bugs fragment.

**Files and symbols.** `process/collector.py`: `should_process_record`,
`test_dates`; `process/identity_resolver.py`: `AssertionLog` (since #699),
`load_diff_pairs`, `_constrained_union`.

**Confirm first.** Read `AssertionLog` on current main (it moved in #699);
`grep -n 'def load_diff_pairs' -A40` to see what it reads.

**Steps.** Tests first (`tests/test_identity.py`): A refuses B by dates, C
links both: A and B end in different clusters. Then: the refusal written as
a different-from assertion; `load_diff_pairs` reads them with the pairs
store's. Optional setting `reconcile_date_tolerance_years` (default 10).

**Must stay identical.** Assertion files' sameAs lines. Changes on purpose:
identify's unions; measured with `day8.sh` (cluster counts, conflict
events).

**Docs.** `docs/modules.md`: collector, identity resolver.

**Not verifiable locally.** The size of the effect.

**Size.** About 50 lines and tests.

## IS10a. Are BNE subjects mapped? (#187) (a check, no PR)

**Duplicate of BUG7's step 1 (the count): run that, once.**

On databox_dev: find one identifier from the `materia` zip in
`bne_data_cache`, `lux show bne:<id>`. Report whether a record is mapped and
the shape of the raw record (has `@graph` or not).

## IS10b. Map BNE's flat subject records (only if IS10a says they are not)

**Duplicate of BUG7's step 2: do BUG7's task, not this one.**

**After.** IS10a. Also in the bugs fragment.

**Files and symbols.** `sources/bne/mapper.py`: `BneMapper.transform`.

**Confirm first.** `grep -n "@graph" lux_pipeline/sources/bne/mapper.py`.

**Steps.** Test first from the issue's sample subject record. A path for
records without `@graph`: label from `encabezamiento_materia`, alternates
from `termino_materia_no_aceptado` (split on `//`), equivalents from
`otros_codigos_identificacion` (split on `**` and `: `). `except:` becomes
`except (KeyError, IndexError, TypeError):`.

**Must stay identical.** Every BNE record with `@graph`: `mapcmp2.py` on
the bne sample.

**Docs.** `docs/modules.md` `sources/bne/`.

**Not verifiable locally.** The `mapcmp2.py` run for bne; the recordcache
size after a remap.

**Size.** About 40 lines and a test.

## IS11a. `super()` where a class has one base (#60) (move)

> **Approved** (Rob, 2027-01-01). State: PR #754 open.

**After.** No open PR touching the source mappers. Waits on IS11.

**Files and symbols.** Every hit of
`grep -rnE '^\s+[A-Z][A-Za-z]+\.(__init__|[a-z_]+)\(self' lux_pipeline`
except the `Runs.of(...)` lines, the three Wikidata classes
(`sources/wikidata/reconciler.py`, `loader.py`, `mapper.py`) and
`LmdbReconciler.__init__`.

**Confirm first.** The grep gives 53 lines, 6 of them `Runs.of`. For each
remaining call, read the `class` line: replace only when the named parent is
the class's single direct base.

**Steps.** No new test: `make_configs(instantiate=True)` instantiates every
component; run the whole suite. Replace `X.__init__(self, config)` with
`super().__init__(config)`, and the three method calls
(`cli/upload.py`, `sources/lc/mapper.py`, `process/base/loader.py`) likewise.

**Must stay identical.** Everything: `mapcmp2.py` on all sources, identical.

**Docs.** None.

**Not verifiable locally.** The `mapcmp2.py` run on all sources.

**Size.** About 45 one-line changes in about 35 files; two hours.

## IS11b. Cooperative `__init__`s (#60) (BASE CLASS; not recommended)

> **Approved** (Rob, 2027-01-01). State: PR #755 open (made alongside IS11a, not after it: the two PRs do not conflict).

**After.** IS11a merged. Only if Rob chooses it over leaving the four
classes.

**Files and symbols.** `process/base/mapper.py` `Mapper`, `loader.py`
`Loader` and `Sliced`, `fetcher.py` `Fetcher`, `reconciler.py` `Reconciler`,
`LazyIndexes`, `LmdbReconciler`; `sources/wikidata/base.py`
`WdConfigManager`; the three Wikidata classes.

**Confirm first.** Print each of the four classes' MRO; list what each
base's `__init__` reads from `self` that another base sets.

**Steps.** Tests first: each of the four classes instantiated, attributes
from every base present. A root class taking `config`; each base calls
`super().__init__(config)`; the four classes use one `super().__init__`.

**Must stay identical.** Everything: `mapcmp2.py`, and `loadcmp2.py` for
wikidata.

**Docs.** `docs/modules.md` `process/base/` sections; `docs/codebase.md` if
it names the bases' roots.

**Not verifiable locally.** The `mapcmp2.py` and `loadcmp2.py` runs.

**Size.** About 40 lines across 8 files; half a day, most of it checking.

## IS12. A purpose field in the dataset template (#248)

**After.** None. Waits on IS12.

**Files and symbols.** `.github/ISSUE_TEMPLATE/new-dataset.yml`.

**Confirm first.** The repository's label list has `new-dataset` (GitHub
API, `GET /repos/project-lux/data-pipeline/labels`).

**Steps.** Add the required `purpose` textarea after `description` with the
wording in `issues.md` IS12. If approved: `required: false` on
`data-format`, `entity-matching`, `technical-requirements`,
`example-integration`; label `new-dataset`. Validate the YAML
(`python -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))"`).

**Must stay identical.** No code.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Ten lines.

## IS13. `collect_max_hops` (#25) (only if Rob asks for it)

**After.** SEC43b's measurement, extended to record the depth at which each
equivalent was reached. Waits on IS13.

**Files and symbols.** `process/collector.py`: `Collector.__init__`,
`collect` (the `equiv` queue); `config_schema.py`.

**Confirm first.** `grep -n 'equiv.append' lux_pipeline/process/collector.py`;
whether SEC20a has changed `done` to a set.

**Steps.** Test first with a stub acquirer over a chain of four records:
unbounded collects all; bound 2 stops after two hops. The optional setting
(default none); the queue carries `(uri, hop)`.

**Must stay identical.** With the setting unset: reconcile output, by the
ycba comparison.

**Docs.** `docs/modules.md` collector.

**Not verifiable locally.** The effect of a bound: a reconcile and identify
comparison on databox_dev.

**Size.** About 25 lines and a test.

## IS14. `native_classes` (#27) (BASE CLASS; only if the query says it is needed)

**After.** The query: on databox_dev, count recordcache keys ending
`##quaPlace` from `ulan` or `aat` whose record has `part_of` or
`member_of`, and the reverse for `tgn` as a non-Place. Waits on IS14.

**Files and symbols.** `process/base/mapper.py`: `Mapper.post_mapping`;
`config_schema.py`; pipeline-configs `ulan.json`, `aat.json`, `tgn.json`.

**Confirm first.** The order of steps in `post_mapping` (the structure review's E2, #697,
changed bodies there).

**Steps.** Tests first: a ULAN record mapped as Place loses its reference
properties, as Person keeps them. The key; the step; the companion PR.

**Must stay identical.** Records mapped as a native class: `mapcmp2.py`.

**Size.** About 40 lines.

## IS15. `reconcile_order` (#79) (only if the count says order matters)

**After.** The count: `conflict="blocked"` events in the last build's
reconcile run, grouped by `reconciler` and the source of `different_from`.
Waits on IS15.

**Files and symbols.** `process/reconciler.py`: `Reconciler.__init__`, the
FIXME in `call_reconcilers`; `config_schema.py`.

**Steps.** Test first: three stub sources with orders 2, 1 and none: the
list is 1, 2, then configuration order. The optional key; a stable sort in
`__init__`; delete the FIXME. If the answer is "close": only the FIXME is
deleted.

**Must stay identical.** With no source setting the key: the reconcilers'
order, asserted in the test.

**Size.** About 15 lines.

---

## IS28. `PREF_MAP`'s entries for closed datasets: not to be done alone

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

## WP2a. One paced Wikimedia client (only if Rob approves the licence question)

**After.** WP1 answered yes. Coordinate with DUP-3.2
(`HttpClient`): if DUP-3.2 is being done, this is a requirement on it (per-host
pace, `Retry-After`), not a separate PR.

**Files and symbols.** `process/network/wikidata.py`: `WikidataApi`
(`PER_MINUTE`, `PARALLEL`, `ATTEMPTS`, its pace and ask methods).

**Confirm first.** What DUP-3.2 has merged; `grep -rn WikidataApi lux_pipeline`.

**Steps.** Tests first for pace and retry on a stub session. The base in
`process/network/`; `WikidataApi` extends it with its own constants.

**Must stay identical.** `WikidataApi`'s requests and timing:
`tests/test_wikidata_harvest.py` and the Wikidata sender's tests.

**Size.** About 80 lines moved.

## WP2b. The `wikipedia` source: fetcher and harvester (only if Rob approves the licence question)

**After.** WP2a merged.

**Files and symbols.** `sources/wikipedia/`: new `fetcher.py`
(`WpFetcher(Fetcher)`), `harvester.py`
(`WikipediaHarvester(OwnFeedHarvester)` and its protocol, modelled on
`sources/wikidata/harvester.py`); `loader.py` deleted; `mapper.py` kept
(`transform` returns None); `tests/test_wikipedia_source.py`;
pipeline-configs `wikipedia.json`.

**Confirm first.** `wikipedia_data_cache` is empty on databox_dev; nothing
reads `article-texts.json.gz`.

**Steps.** Tests first: fetcher with a stubbed session (the kept fields; a
404; a 429 with `Retry-After`); harvester (changed, unchanged, deleted
titles against the stored `revision`). The classes. pipeline-configs
companion: `fetch` `https://en.wikipedia.org/api/rest_v1/page/summary/{identifier}`,
`fetcherClass`, `harvesterClass`, no `input_files`, no `loaderClass`.

**Must stay identical.** Every build output: nothing reads the datacache
yet.

**Docs.** `docs/modules.md` `sources/wikipedia/`; `docs/rebuild.md` 1.4.

**Not verifiable locally.** The fill (46-71 hours at 200 requests a
minute): start with `--max-records` on databox_dev.

**Size.** About 250 lines; three days.

## WP2c. The `wikipedia_leads` artifact (only if Rob approves the licence question)

**After.** WP2b merged and a fill done. Waits on WP1 questions 3 and 5.

**Files and symbols.** New generator in `artifacts/` extending
`ArtifactGenerator` with fix rows (follow a `record_fixes` member);
pipeline-configs: the artifact record and its membership of `record_fixes`
or `record_additions`.

**Confirm first.** How a `record_fixes` member gives rows keyed
`uri:<URI>` with `source` and `APPEND`
(`artifacts/stores/record_fixes.py`).

**Steps.** Test first with `make_configs`: a Wikidata record with an enwiki
sitelink and a wikipedia row -> one row; the final mapper appends a
`Description` in English carrying the article URL and the licence. The
generator; the companion.

**Must stay identical.** Records no row matches. Changes on purpose: one
more statement on each matched record.

**Docs.** `docs/artifacts.md`.

**Not verifiable locally.** Merge time with 0.8M rows.

**Size.** About 150 lines; two days.

## WP3. Leads from the enwiki dump (not to be started)

Only if Rob approves the licence question **and** chooses it over WP2. It
needs a **BASE CLASS** change (the `mediawiki` container out of `WmLoader`)
and a wikitext renderer for article templates (or `mwparserfromhell`, a new
dependency). To be specified then.

## WP4. LLM summaries (not to be started)

Only if Rob approves the licence question, WP2b is done, and Rob wants
house-style or multilingual text. An AI artifact on `artifacts/ai.py`
(`AiResults`), applied through `record_additions` once that store exists. To
be specified with the chai task.
