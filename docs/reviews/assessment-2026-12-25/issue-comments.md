# Draft issue comments (2026-12-25)

Drafts for Rob to approve. **Nothing here has been posted.** #2, #8 and #11
were closed with their comments on 2026-12-25 and are not repeated. Each
comment states what was found; none promises work that nobody has taken on.
Item numbers refer to `issues.md`.

Two comments have a precondition, marked above the text: #162 (a new issue
must exist first) and #187 (one check on the build server first). #170 is
closed by a PR, not by a comment alone.

---

# Closing comments

## #12 Japan authority data is almost never reached — close

Done. Wikidata's P349 is always mapped to the ndlna URI, and the `ndl_subject_redirects` artifact (a member of the entity judgments, generated from the japansh datacache) renames every id that is a subject heading to its ndlsh URI in every record that references it. The name authorities are loaded from NDL's JAPAN/MARC file (source `japan`, #618) and kept up to date from the weekly files (`lux harvest --source japan`, #619). See docs/modules.md, `sources/japan/`.

## #13 Implement incremental update processing — close

Implemented as `lux update` (docs/update.md; design in docs/incremental.md): the change logs `lux harvest` writes are folded per record, changed records are re-mapped and reconciled, the assertions are applied to the live idmap without splitting clusters, affected clusters are merged again, the reference graph (a local QLever index of `lux export --type refs`) decides which merged records a delete leaves unreachable, and patch files are exported. What version 1 leaves to a periodic full build (cluster splits, re-reconciling existing records) is listed in incremental.md, "What version 1 does not do".

## #97 Merge Spinque/VGWW additions back to YUAG — close

Checked 2026-12-25. The VGWW catalogue is downloadable (49 N-Triples files, 126 MB, CC0 or CC BY 4.0; the per-dataset URLs are `.../vangoghworldwide/<slug>/data/export.nt`), but the YUAG set is YUAG's own Linked Art export (six objects), the artwork API holds nothing LUX lacks, letters can only be recovered by joining two files through blank nodes, and there is no bibliography endpoint and no Wikidata property. VGWW is neither a Yale unit nor an authority, so the pipeline has no role for it. Letter links on the six Van Gogh records would be an addition to YUAG's own records.

## #99 Consider datasets from NL — close

The NDE dataset register is a catalogue, not a dataset to load: 3,483 `dcat:Dataset` entries, with a SPARQL endpoint at `datasetregister.netwerkdigitaalerfgoed.nl/sparql` that needs no key (checked 2026-12-25). The Dutch authorities Wikidata links to are RKDartists (P650, 117,897 items), RKDimages (P350, 91,766) and the KB's NTA (P1006, 601,828). RKD publishes its whole knowledge graph as one 10.7 GB gzipped N-Triples file under ODC-BY 1.0 (`https://rkd.triply.cc/rkd/RKD-Knowledge-Graph/download.nt.gz`, modified 2026-12-16) and per-record JSON-LD at `https://data.rkd.nl/artists/{id}`. Closing this pointer; a proposal for a named dataset should state its purpose (#248), for example the number of artists in LUX that link to RKD and to no other authority.

## #162 Ghost records — close

*Precondition: Rob approves IS9 and the new issue is opened; put its number in place of `#NEW`.*

The in-flight YUID minting this was filed against is gone. Identify is now a deterministic pass over the reconcile assertions (`process/identity_resolver.py`); a YUID that no cluster takes is marked missing and later expires; and a merged record's members are exactly its idmap cluster, so a source's data cannot reach a record that does not list it. The ten-year birth/death rule that separated the YCBA agents is still in the collector (`process/collector.py`, `test_dates`), and a refusal there applies to one record only: two records can still be joined through a third member. That remaining question is #NEW.

## #187 [Dataset]: BNE Source Needs Refactored — close

*Precondition: the check in IS10a. Use the first paragraph alone if subjects map; add the second if they do not, with the new issue's number.*

The three tasks are done: `bne.json` names the four datos.gob zips as `input_files`, `BneLoader` keys their records, and `BneMapper` maps the JSON-LD records.

The subject (materia) file is loaded, but its records are flat and have no `@graph`, which `BneMapper.transform` requires, so they are not mapped. That is #NEW.

## #197 [Bug]: Logic Error in Reference Manager — close

The reference manager no longer keeps or updates equivalents in flight (`manage_identifiers` was removed). Identify rebuilds every cluster from the assertions of the current reconcile, so a URI that is no longer asserted is in no cluster, and the member presence step marks it missing so merge does not write it. A stale equivalent that still appears after a full build is being asserted by some record; `lux show <uri>` shows what asserts it.

## #209 [Enhancement]: Make internal/external distinction configuration not code — close

The distinction is configuration: a source record's `type` is `internal` or `external` (config_schema.py), and the code only groups sources by it (`Config.internal`, `Config.external`); no code names a source as internal. An instance that builds the Getty vocabularies is a configuration with aat, tgn and ulan typed internal. The attribute names stay as they are.

## #211 [Enhancement]: Write documentation on the 3 ways LUX gets data — close

Covered by docs/codebase.md (harvester, loader, fetcher), docs/pipeline-workflow.md (what comes from where), docs/loader-dsl.md (dump files) and docs/rebuild.md section 1 (what each source needs). `lux list --sources` prints each source's harvester, fetcher and input files from the live configuration.

## #212 [Enhancement]: Investigate how Pipeline can determine of AAT references are Periods — close

No AAT-side detection is needed. A reference is mapped as the class the referencing record gives it: `occurs_during` with type Period makes `aat:<id>##quaPeriod`, which the AAT mapper builds as a Period. An id that should be a Period wherever it is referenced is a type override in the entity judgments (the sheet's type_overrides tab).

## #213 [Enhancement]: Compressed CSV Versions of Reconciliation Indexes — close

The reconciliation indexes are artifacts now (docs/artifacts.md, "Source indexes"): built by `lux artifact` with a manifest, copied as files by `lux backup --index` and `lux restore`, and sendable by an upload record. Another instance restores the backup or builds them from its own datacaches, so a CSV form is not needed.

## #218 [Enhancement]: Add internal/external flag to triples — close

Done where it was needed. The refs export (`lux export --type refs`) writes `<yuid> lux:internal true` for a cluster with an internal member, and `lux update` reads it from the reference graph to decide what a delete leaves unreachable; the discovery triples carry `lux:source` for each internal source. A distance literal is not written: the graph answers reachability within max_distance directly.

## #249 [Bug]: Populate Empty Sort Name — close

Done in the final mapper since 2024-11-21 (e3040fa4): a record with no sort name has its primary name (English, else the one with no language, else the first) classified as Sort Name as well, and a name with empty content is removed before that. A record with no primary name at all is left without a sort name.

## #170 Pipeline dropping some name cxns — close with the PR for #247

*Not a comment to post now. When the PR for IS6 merges, and after one look at this issue's record on the build server:*

Cause found in the final mapper: when a record has several sort names, the Sort Name classification is removed from all but one, and a name whose only classification that was is left with an empty `classified_as`. Fixed by the empty-value sweep in #PR (see #247).

---

# Status comments (issue stays open)

## #1 Add Swedish National Library as a source — status

Correction to the 2026-12-22 comment: Libris now has a dump. `https://libris.kb.se/api/emm/full?selection=type:Agent&download=.ndjsonld.gz` (331,187 agents; one JSON-LD document a line; CC0) and a change feed (EMM, Activity Streams 2.0, `https://libris.kb.se/api/emm`), with per-record JSON-LD by content negotiation and no key (checked 2026-12-24/25). KB says the dump listing "will NOT look like this for long". Wikidata: P5587 on 150,670 items, 73,090 of which already carry an LC or ULAN id. Deferred. What would unblock it: a stable dump interface, and a stated purpose (#248), such as a count of Swedish names in LUX that have a Libris link and no LC, ULAN or VIAF id.

## #4 Add Nomenclature as a source — status

Assessed 2026-12-24. Dump: `https://nomenclature.info/dataset/datadump.jsonld` (124 MB; also Turtle and RDF/XML), updated daily, no registration, CC BY 4.0 (per AASLH). 15,464 concepts at `https://nomenclature.info/nom/<id>` with labels in English, French and Spanish, `skos:broader`, 13,259 `skos:exactMatch` links to AAT and 4,880 to Wikidata. Wikidata: P7749 on 6,070 items. It would add equivalents and labels to AAT concepts LUX already has. A specification is written and awaits approval.

## #5 Add Europeana as a source — status

Checked 2026-12-24. The download service (4,545 weekly Turtle zips) holds object records, not the entity collection that P7704 (167,017 Wikidata items) points at; no entity dump was found. The Entity API (key by registration; JSON-LD) serves 170,053 agents, 170,081 places, 3,320 concepts and 5,606 organisations. The agents are drawn from Wikidata and the places from GeoNames, which LUX already has. The 3,320 concepts carry exactMatch sets (AAT, LC, GND, BnF, BNE, NDL, BNCF, Wikidata) and are the only part that would add anything; that would be a harvest of the API, not a dump load. Deferred. What would unblock it: a purpose for those match sets, and an API key.

## #10 Add kulturnav, SOCH as sources — status

Checked 2026-12-24. KulturNav: 533,959 published entities (261,965 places, 73,124 persons, 34,872 organisations, 34,739 concepts) in 1,661 datasets; per-record JSON-LD without a key; the licence is set per record; no dump without a login, but `api/list/<dataset>` can be read in full; API v2.0 is due in 2027. Wikidata: P1248 on 81,177 items. K-samsök (SOCH): 122,678 person records, CC0, thin; no dump (search crawl or RAÄ's download CLI); a new platform is due in 2027. Wikidata: P1260 on 318,299 items, mostly monuments and buildings. Deferred, as the 2026-12-22 comment says, until KulturNav's Linked Art data is public.

## #17 Add BNCF as source — status

Checked 2026-12-24/25. Concept URIs are `http://purl.org/bncf/tid/<n>`; per-record JSON-LD is at `https://thes.bncf.firenze.sbn.it/datiRJ.php?id=<n>` (note: the key `skos:closeMatch` occurs twice in it). Licence CC BY 4.0. The SKOS dump's URL could not be read: the data page answers automated clients with a Cloudflare challenge. Wikidata: P508 on 18,613 items. The link from LC (the 2025-03-07 comment) is `hasCloseExternalAuthority`, and BNCF's own links to LC, GND, BnF, BNE and Wikidata are `skos:closeMatch`; the pipeline takes exact matches only as equivalents, so the exact bridge today is Wikidata. Two things are needed before work: a decision on close matches for this source, and the dump URL.

## #109 Consider Pleiades as new dataset — status

State on 2026-12-25. The source exists but is disabled in the live configuration. Dump: `https://atlantides.org/downloads/pleiades/json/pleiades-places-latest.json.gz` (137 MB, rebuilt daily, CC BY 3.0; 41,480 places in release 4.1) and `place-types.ttl` (237 concepts). Wikidata: P1584 on 15,525 items, already emitted as equivalents by the Wikidata mapper. The loader reads both files; the mapper's `transform` cannot run yet (it compares the record class with strings and calls a `parse_concept` that does not exist), and the place-type URIs are in a namespace no source covers. No name reconciliation is planned: places would link through Wikidata. A specification is written and awaits approval.

## #223 [Enhancement]: Incorporate YAGO into Wikidata Guesser — status

Checked 2026-12-25. YAGO 4.5 is a 12.4 GB zip of Turtle (last release 2024-04-09), CC BY-SA 3.0, with eight schema.org top classes and a mapping to Wikidata by `owl:sameAs` or a `_Q<id>` name suffix. It could separate Person, Group and Place; it cannot choose among Type, Material and Language, or among the creative-work classes. Deferred. What would unblock it: a measurement (what YAGO says for about 50 Wikidata items the guesser is known to get wrong, such as #215's), and an answer on whether a class chosen from CC BY-SA data can be published in CC0 records.

## #227 [Enhancement]: Get exactMatch from AAT — status

Checked 2026-12-25 against Getty's current endpoint, `https://data.getty.edu/vocab/sparql`: it holds no `skos:exactMatch` triples (`SELECT (COUNT(*) AS ?n) WHERE { ?s skos:exactMatch ?o }` returns 0). The example, aat:300011021, has no external URI among its triples; its attribute assignments are all AAT-to-AAT relationships; and its Linked Art JSON-LD (`https://vocab.getty.edu/aat/300011021.jsonld`) contains neither "exactMatch" nor "wikidata". So the links this issue describes are not served where the pipeline can ask for them. If Getty publishes them as a file or at another endpoint, they can be loaded as a sameAs pairs artifact with configuration only. Until then the AAT-Wikidata bridge is Wikidata's P1014.

## #228 [Dataset]: National Library of Korea — status

Checked 2026-12-25. Dumps exist (1,861,467 personal names, 156,236 corporate names, 257,777 subject headings; Turtle, RDF/XML and JSON; KOGL Type 1 and CC0; dated 2026-12-04) at `https://lod.nl.go.kr/home/dataset/datadownload.do`, behind a form with no direct file URLs. Per record: `https://lod.nl.go.kr/resource/{id}` redirects to Turtle at `http://lod.nl.go.kr/data/{id}`. Wikidata: P5034 on 108,161 items. NLK's own interlinking counts (VIAF 1,037,110; LC names 188,154) mean most of its people are already reachable through VIAF and Wikidata. Deferred. What would unblock it: a stated purpose with a count of Yale records that would gain, and a direct download URL.

## #229 [Dataset]: CERL — status

Checked 2026-12-25. No dump was found, and `data.cerl.org`, `thesaurus.cerl.org` and `documents.cerl.org` did not answer on two attempts that day; the linked-data documentation pages are 404 since CERL's site moved. Older documentation describes RDF/XML per record by content negotiation, a GND beacon file and an ODC-BY-like licence. Wikidata: P1871 on 433,621 items. Deferred. What would unblock it: the host answering, CERL confirming a dump or that bulk harvesting is acceptable, and a stated purpose (the likely one is printers and publishers named in early printed books' imprints).

## #244 [Dataset]: International Standard Name Identifier (ISNI) — status

State on 2026-12-25. The downloader and mapper are on main (#372) with tests; no configuration record exists yet, so nothing is loaded. `isni.org`'s dump and record URLs answer automated clients with a Cloudflare challenge, but the same dumps are reachable on OCLC's host: `https://isni.oclc.org:2443/isni/public_export/ISNI_persons.jsonld.gz` (1.0 GB, 2026-04-24) and `ISNI_organizations.jsonld.gz` (169 MB), CC0. Those files are gzipped, which the downloader's rewrite step does not yet read. Wikidata: P213 on 2,588,853 items. A specification (gzip handling, the configuration record, a full-size test load) is written and awaits approval.
