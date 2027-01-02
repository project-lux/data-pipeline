# To do: enhancements

New features, options, commands and configuration.

48 entries, most urgent first: Rob's "high priority", then the source's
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

### AR1. Filesystem `IdMap`: identify's write path

- **Ids:** `AR1` (assessment architecture; from arch F, D)
- **Status:** Awaiting Rob's decision: approve the two methods on `filesystem.IdMap` and `delete_empty_yuids` declared on `AbstractIdmap` (**BASE CLASS**). Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 1
- **Source says it needs:** Nothing before it. BASE CLASS (`AbstractIdmap` gains a required method). Shares files with other items (merge in this order, never two open together): `storage/idmap/abstract.py`, `tests/test_idmap_abstract.py`: INF-1, AR1, IN2, AR8.

**Proposal** (kind: addition; risk: L; base class: **yes**):

**Now.** `storage/idmap/filesystem.py:81-83`: "An identity map in a file,
for a small installation's lookups and tests. `assign_bulk`, identify's
write path, is not implemented." It inherits `AbstractIdmap.assign_bulk`,
which raises (`abstract.py:172`), and has no `delete_empty_yuids`, which
identify calls unguarded (`IdentityResolver`: `self.idmap.delete_empty_yuids(
list(old_keys))`). `FsMap.set` (`:54-56`) writes one key and rewrites the
whole file; only `mint` (`:103-111`) keeps a YUID's member list.

**Problem.** The fixture installation's idmap is this class
(`tests/webui_fixtures.py:116-118`), and identify cannot write it. Every
chain test swaps in `storage.idmap.memory.IdMap`
(`tests/test_update_patterns.py:110`), which persists nothing
(`memory.py:22-25`), so no chain of processes can share an idmap, and
identify has never run against the class the installation configures.

**Proposed.** On `filesystem.IdMap`:

- `assign_bulk(items)`: `memory.IdMap.assign_bulk`'s contract
  (`memory.py:122-144`: the same `set`, `moved`, `clusters`, `unchanged`
  counts for the same input), written for this map's own shape
  (`data[member] = yuid`, `data[yuid] = [members..., token]`), with one
  `_persist()` per call.
- `delete_empty_yuids(yuids)`: `memory.py:146-154`'s rule (a YUID whose
  list holds only tokens is deleted), one `_persist()`.
- `supports_member_dump` stays False: identify then takes its `get_multi`
  path, which the abstract default serves.
- The class docstring says what it now is for, and that it has no locking:
  one writer at a time (a chain runs with one worker).

`delete_empty_yuids` is also declared on `AbstractIdmap` beside
`assign_bulk` (raises `NotImplementedError`), because identify calls it on
every map.

**Benefit.** Identify runs on the configured class in tests; AR3 and AR4
become possible; a small installation on filesystem stores can build.

**Risk: L.** No build uses this class (the build servers' idmap is
Postgres). No output changes anywhere.

**Decision.** Approve the two methods and the one abstract declaration.
**BASE CLASS** (`AbstractIdmap`, one required method). (arch proposal D's
`delete_empty_yuids` row; arch-q8 blocker 1.)

**Task** (Filesystem `IdMap`: identify's write path (addition) **BASE CLASS**):

**After.** None.

**Files and symbols.** `storage/idmap/filesystem.py`: `FsMap` (`set`,
`_persist`, `_load`), `IdMap` (`mint`, `has_update_token`,
`add_update_token`). `storage/idmap/memory.py`: `assign_bulk`,
`delete_empty_yuids` (the contract to match). `storage/idmap/abstract.py`:
`AbstractIdmap.assign_bulk`. `tests/test_idmap_abstract.py` (`MAPS`, the
allowed-list).

**Confirm first.**
- `grep -n "def assign_bulk\|def delete_empty_yuids" lux_pipeline/storage/idmap/*.py`:
  `assign_bulk` in abstract, memory, postgres, subsidiary;
  `delete_empty_yuids` in memory and postgres only.
- `grep -n "delete_empty_yuids" lux_pipeline/process/identity_resolver.py`:
  one unguarded call.
- Read `filesystem.IdMap.mint`: `data[key] = yuid`, `data[yuid] = [key]`.

**Steps.**
1. Tests first (`tests/test_idmap_abstract.py`, or a new
   `tests/test_idmap_filesystem.py`): for the same `items` (a new cluster;
   a member moved from another YUID with `prior` given; an unchanged
   member), the filesystem map and the memory map return equal stats, and
   afterwards `get(member)` and `get_cluster(member)` agree between them. A
   second `IdMap` built on the same file reads what the first wrote.
   `delete_empty_yuids` removes a YUID whose list holds only a token and
   leaves one with a member; returns the count.
2. `AbstractIdmap.delete_empty_yuids(self, yuids)`: raises
   `NotImplementedError`, beside `assign_bulk`.
3. `filesystem.IdMap.assign_bulk(items)`: for each `(yuid, members,
   prior)`: make `data[yuid]` if absent; for each member, remove it from
   its prior YUID's list when that differs, set `data[member] = yuid`,
   append to `data[yuid]` if not there. The update token in a YUID's list
   is kept as `add_update_token` keeps it. One `_persist()` at the end. Use
   the key forms this class's `mint` and `get` use, not memory's.
4. `delete_empty_yuids`: memory's rule, one `_persist()`.
5. Class docstring: what it is for; no locking, one writer at a time.

**Must stay identical.** Nothing reads this class in a build. The memory
and Postgres maps are not touched. Check: the full suite.

**Docs.** `docs/modules.md` `storage/idmap/abstract.py` section.

**Not verifiable locally.** Nothing.

**Size.** About 50 lines and 80 of tests. Half a day.

### WP2. Design B: a `wikipedia` source harvested by title, applied by an artifact (recommended design)

- **Ids:** `WP2`, `WP2a`, `WP2b`, `WP2c` (assessment issues)
- **Status:** Awaiting Rob's decision: only if WP1's licence question is answered yes. Then (1) WP2a as part of DUP-3.2 (done: #756) or its own change; (2) `record_fixes` or `record_additions`; (3) the answers to WP1 questions 2, 3, 4 and 6 fix the harvester's scope.
- **Priority:** none until WP1 is answered
- **Source says it needs:** WP1 answered yes; WP2a, WP2b, WP2c each after the one before; WP2a overlaps DUP-3.2 (done: #756) (`HttpClient`); pipeline-configs companion (`wikipedia.json` rewritten; the artifact record).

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
  Wikipedia client share. This overlaps DUP-3.2 (done: #756) (`HttpClient`):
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

**Decision.** Only after WP1. Then: (1) WP2a as part of DUP-3.2 (done: #756) or its own
change; (2) `record_fixes` or `record_additions`; (3) the answers to
questions 2, 3, 4 and 6 fix the harvester's scope.

**Task WP2a. One paced Wikimedia client (only if Rob approves the licence question)**

**After.** WP1 answered yes. Coordinate with DUP-3.2 (done: #756)
(`HttpClient`): if DUP-3.2 (done: #756) is being done, this is a requirement on it (per-host
pace, `Retry-After`), not a separate PR.

**Files and symbols.** `process/network/wikidata.py`: `WikidataApi`
(`PER_MINUTE`, `PARALLEL`, `ATTEMPTS`, its pace and ask methods).

**Confirm first.** What DUP-3.2 (done: #756) has merged; `grep -rn WikidataApi lux_pipeline`.

**Steps.** Tests first for pace and retry on a stub session. The base in
`process/network/`; `WikidataApi` extends it with its own constants.

**Must stay identical.** `WikidataApi`'s requests and timing:
`tests/test_wikidata_harvest.py` and the Wikidata sender's tests.

**Size.** About 80 lines moved.

**Task WP2b. The `wikipedia` source: fetcher and harvester (only if Rob approves the licence question)**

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

**Task WP2c. The `wikipedia_leads` artifact (only if Rob approves the licence question)**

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

### WP3. Design A: leads from the enwiki dump (not recommended)

- **Ids:** `WP3` (assessment issues)
- **Status:** Awaiting Rob's decision: only after WP1, and only if the REST limit proves unworkable (recommended: not now).
- **Priority:** none until WP1 is answered
- **Source says it needs:** WP1 answered yes and Rob choosing it over WP2; **BASE CLASS** (the `mediawiki` container out of `WmLoader`).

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

**Task WP3. Leads from the enwiki dump (not to be started)**

Only if Rob approves the licence question **and** chooses it over WP2. It
needs a **BASE CLASS** change (the `mediawiki` container out of `WmLoader`)
and a wikitext renderer for article templates (or `mwparserfromhell`, a new
dependency). To be specified then.

### WP4. Design C: an LLM summary (not recommended as a first step)

- **Ids:** `WP4` (assessment issues)
- **Status:** Awaiting Rob's decision: only after WP1 and WP2, and only if Rob wants house-style or multilingual text (recommended: no).
- **Priority:** none until WP1 is answered
- **Source says it needs:** WP1 answered yes, WP2b done, a `record_additions` store (does not exist).

**Now.** The AI artifacts plan names this use: "descriptive text | one per
kind and language | each | a `record_additions` store (statements attributed
to AI), when built" (`docs/ai-artifacts.md:266`, read). No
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

**Task WP4. LLM summaries (not to be started)**

Only if Rob approves the licence question, WP2b is done, and Rob wants
house-style or multilingual text. An AI artifact on `artifacts/ai.py`
(`AiResults`), applied through `record_additions` once that store exists. To
be specified with the chai task.

### AR6c. `ready()`, `lux build --check`, testinstall

- **Ids:** `AR6c` (assessment architecture; from arch B)
- **Status:** Awaiting Rob's decision: D9 (readiness as a new `lux build --check`, recommended; or in `--dry-run`); section below. **BASE CLASS** (`BaseHandler.ready`). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR6a, AR6b, AR7 and IN9. BASE CLASS. Shares files with other items (merge in this order, never two open together): `cli/build.py`: AR6b, IN9, AR6c; `cli/testinstall.py`: CLI-1, IN28, AR6c, IN6.

**Proposal** (kind: addition; risk: L; base class: **yes**):

**Now.** Above the managers, a build's prerequisites are
`build.check_artifacts` (`cli/build.py:133-165`), `check_mapped_versions`
(`:244-276`), the uploads' check (a subprocess) and
`Runs.refuse_while_building`; an update's `check_ready`
(`cli/update.py:86-115`). `lux testinstall` has seventeen `check_*` of its
own, none a phase's `check`.

**Problem.** "Is this build ready" (to-do B6) cannot be asked without
starting each run.

**Proposed.** `BaseHandler.ready(self, args) -> [(level, message)]`,
default `[]`; `CommandHandler.ready` builds the manager, prepares its
sources, calls `manager.check()` and returns a raised `ValueError` as one
row. `build.CommandHandler.ready` adds `check_artifacts` and
`check_mapped_versions`; `update`'s adds `check_ready`. `lux build --check`
prints each phase's rows and exits 1 on an error row; `lux testinstall`
gains one check, "ready to build".

**Benefit.** to-do B6 with no table keyed by phase name.

**Risk: L.** `--check` opens stores, as a run would; it clears nothing and
writes no record.

**Decision.** D9. **BASE CLASS**: `BaseHandler.ready`.

**Decision D9. "Ready to build": `--dry-run`, or a new `--check` (AR6c)**

`lux build --dry-run` today "print[s] the steps, run[s] nothing"
(`cli/build.py:11`), writes no record
(`tests/test_cli_build.py::test_a_dry_run_writes_no_record`), and is started
by the web without an action record (IN40). A readiness check builds
managers and opens stores. Recommended: a separate `lux build --check`
(and the same rows as one check in `lux testinstall`); `--dry-run` stays
free of side effects. Unblocks: AR6c.

**Task** (`ready()`, `lux build --check`, testinstall (addition) **BASE CLASS**):

**After.** AR6a, AR6b, AR7, IN9 merged. Waits on D9.

**Files and symbols.** `cli/_handler.py`: `BaseHandler`, `CommandHandler`
(`make_manager`, how `process` prepares sources). `cli/build.py`:
`CommandHandler.process`, `steps`; the artifact and mapped-version checks
(on `ArtifactCache` after IN9). `cli/update.py`: `check_ready`.
`cli/_entry.py`: `resolve_command`. `cli/testinstall.py`
(`InstallationChecks` if IN28 merged). `tests/command_specs.json` (a new
option appears).

**Confirm first.** Read `CommandHandler.process` for the exact sequence
from parsed args to `manager.process(...)`; `ready` repeats it up to
`manager.check()` and no further.

**Steps.**
1. Tests first: on the fixture installation with no `reference_uris.txt`,
   `lux build --check` prints merge's row and exits 1; after the chain
   (AR3's fixture) it exits 0; `--check` writes no run record, starts no
   worker, clears nothing (`clear_stale` patched to fail the test if
   called); `lux testinstall`'s new check reports the same rows.
2. `BaseHandler.ready(self, args)`: `[]`.
3. `CommandHandler.ready`: build the manager, prepare the sources, call
   `manager.check()` in a `try`; a `ValueError` is one `("error", text)`
   row.
4. `build.CommandHandler.ready`: for each selected phase, resolve its
   handler through `_entry.resolve_command`, parse the argv `steps()` gives
   it, call its `ready`; add the artifact and mapped-version checks as
   rows. `update`'s the same with `check_ready`.
5. `--check` on `lux build`: print the rows under each step, exit 1 on any
   error row. `--dry-run` is not changed.
6. `cli/testinstall.py`: one check, "ready to build".

**Must stay identical.** `lux build --dry-run`'s output
(`tests/test_cli_build.py::test_dry_run_runs_nothing`,
`test_a_dry_run_writes_no_record`). A build without `--check`.

**Docs.** `docs/cli.md` (`lux build`), `docs/rebuild.md`, `docs/modules.md`
`_handler`, `build`, testinstall sections; remove TODO-6 from
the to-do files.

**Not verifiable locally.** `lux build --check` on databox_dev.

**Size.** About 120 lines. A day.

### AR9. Config keys: catalogue, warn, census

- **Ids:** `AR9` (assessment architecture; from arch E)
- **Status:** Awaiting Rob's decision: D7 (the key catalogue stays open; `SourceCheck` warns on an unknown source key; the `master` alias and the `tester` row go; `subconfigs` dropped from the live `system.json`; recommended yes to all); section below. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** Nothing before it. pipeline-configs companion: drop `subconfigs` from `system.json:8` (pipeline-configs), and grep that no map record uses `master`. Shares files with other items (merge in this order, never two open together): `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14.

**Proposal** (kind: addition; risk: L; base class: no):

**Now.** Read by the code and not catalogued for the record they are read
from (each re-read): source records `fetch_headers`
(`process/base/fetcher.py:15`), `harvest_overwrite`, `last_harvest`,
`harvest_from` (`process/base/harvester.py:242-244`), `pmhEndpoint` (`:338`,
`config["pmhEndpoint"]`, a `KeyError` when absent), `pmhMetadataPrefix`
(`:339`), `start_page` (`:401, :417`), `hasDifferentFrom` (`loader.py:1057`,
which IN1 removes), `forceReload` (ashmol and mds, neither configured);
base record `max_cluster_equivs` (`process/reidentifier.py:41`),
`reference_idle_timeout`, `reference_idle_poll`
(`process/reference_manager.py:60-61`), `download_verify_ssl` for a source
(`process/base/downloader.py:124`; catalogued for artifacts only); map
record `master`, an alias of `masterMap`. An unknown key in a source record
is silent; in an artifact, rule or upload record it warns
(`config_checks.py:104-110`).

**Problem.** A typo in a source record is ignored. The harvester's
docstring (`harvester.py`'s module docstring (the key table)) is a second key table.

**Proposed.** (1) The keys above added to `config_schema.py` with the
defaults the code has (no default changes); `forceReload` and
`hasDifferentFrom` not added. (2) `SourceCheck` calls
`unknown_key_problems` with the catalogue's source keys and each component
class's `optional_keys` where it has them: a warning. (3)
`tests/test_config_census.py`: every `config.get("...")` / `config["..."]`
literal in `process/base/` and in the configured sources is catalogued or
in an allow-list with a reason; every catalogued key not marked `unused`
has a reader. (4) The `master` alias, `testerClass` and
`Component("tester")` removed; `subconfigs` dropped from the live
`system.json`.

Not proposed now: per-class `required_keys` / `optional_keys` for source
components; folding the upload and download keys' duplicated declarations.
Both wait for (3) to show how often the catalogue drifts.

**Benefit.** A typo warns; the catalogue is checked against the code on
every test run.

**Risk: L.** Configuration checking only.

**Decision.** D7. pipeline-configs: one line (`subconfigs`), and a grep
that no map record uses `master`.

**Decision D7. The key catalogue stays open; a source record's unknown key warns (AR9)**

`config_schema.py:3-7`: "It describes; it never forbids." Recommended: keep
that; catalogue the keys the code reads; have `SourceCheck` warn on a key
that is neither catalogued nor in its classes' `optional_keys`; add a
census test. Sub-decisions: drop the undeclared `master` alias of
`masterMap` (`storage/idmap/subsidiary.py:206`, `cli/_targets.py:66`;
recommended: yes, it is an old path kept working); retire `testerClass` and
`Component("tester")` (`config_schema.py:164`: no class, no reader;
recommended: yes); drop `subconfigs` from the live `system.json:8` (pipeline-configs) (a
one-line pipeline-configs PR). Unblocks: AR9, IN21.

**Task** (Config keys: catalogue, warn, census (addition)):

**After.** None. Waits on D7.

**Files and symbols.** `config_schema.py`: `SOURCE`, `BASE`, `MAP`,
`COMPONENTS`. `config_checks.py`: `RecordCheck.unknown_key_problems`,
`SourceCheck`. `storage/idmap/subsidiary.py`, `cli/_targets.py`
(`master`). `process/base/harvester.py` docstring table.

**Confirm first.**
- For each key in AR9: `grep -c '<key>' lux_pipeline/config_schema.py`
  is 0 (`download_verify_ssl` 1, artifacts only).
- `grep -rn '"master"' ../pipeline-configs/subs ../pipeline-configs/system`:
  no map record uses it. If one does, stop and report.
- `grep -rn "testerClass\|\"tester\"" lux_pipeline ../pipeline-configs`.

**Steps.**
1. `tests/test_config_census.py` first: collect string-literal keys read
   from a source's `config` in `process/base/*.py` and the configured
   sources (by AST); each is in the catalogue for sources or in an
   `ALLOWED` dict with a reason; every catalogued key not marked `unused`
   or `planned` has a reader or is in a second allow-list. It fails on main
   for the keys named.
2. Catalogue the keys with the code's defaults. Do not add `forceReload` or
   `hasDifferentFrom` (allow-list them with the reason).
3. `SourceCheck`: warnings from `unknown_key_problems` over the catalogue's
   source keys plus `optional_keys` of the record's classes where defined.
   Test: a source record with `fetch_heders` warns; the fixture
   installation's records do not.
4. Remove the `master` alias (both sites), `testerClass` and
   `Component("tester")`.
5. The harvester docstring points at the catalogue in place of its table.

**Must stay identical.** How any record is loaded or built.

**Docs.** `docs/modules.md` config section; `docs/install.md` if it names
`master`.

**Not verifiable locally.** `LUX_BASEPATH=../pipeline-configs/system lux
config check` must show 0 warnings: run it and paste the count. Companion
pipeline-configs PR: drop `subconfigs` from `system.json`.

**Size.** About 150 lines over 4 files. Half a day.

### IS13. A bound on the collector's crawl (#25): ask Rob

- **Ids:** `IS13` (assessment issues); GitHub issue #25; shares its measurement with `SEC43b` (assessment security) and `BUG53` (assessment bugs); also `SC-8`
- **Status:** Awaiting Rob's decision: is a hop bound still wanted now that identify applies different-from pairs to whole clusters? If no: close #25. The measurement it waited on has been made (below).
- **Priority:** 2
- **Source says it needs:** SEC43b's crawl measurement (done); `done` in `Collector.collect` is already a set (SEC43a, PR #744).

Measured since (one full reconcile on databox_dev: main plus a throwaway measuring collector, `--no-finish`, 2h14m, 18,076,791 `collect` calls): URIs crawled per call median 2, p99 10, p99.99 31, maximum 139; **hops p99.99 4, maximum 11** (LC names `n2002069725`, `n81035262`). For SEC43b the recommendation was `MAX_EQUIVALENTS = 250`.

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

**Task IS13. `collect_max_hops` (#25) (only if Rob asks for it)**

**After.** SEC43b's measurement, extended to record the depth at which each
equivalent was reached. Waits on IS13.

**Files and symbols.** `process/collector.py`: `Collector.__init__`,
`collect` (the `equiv` queue); `config_schema.py`.

**Confirm first.** `grep -n 'equiv.append' lux_pipeline/process/collector.py`;
whether SEC20a has changed `done` to a set (it has: SEC43a, PR #744).

**Steps.** Test first with a stub acquirer over a chain of four records:
unbounded collects all; bound 2 stops after two hops. The optional setting
(default none); the queue carries `(uri, hop)`.

**Must stay identical.** With the setting unset: reconcile output, by the
ycba comparison.

**Docs.** `docs/modules.md` collector.

**Not verifiable locally.** The effect of a bound: a reconcile and identify
comparison on databox_dev.

**Size.** About 25 lines and a test.

#### The same item in assessment 2026-12-25, security: SEC43b. The collector's crawl has a limit

- **Ids:** `SEC43` part b (assessment security; finding SC-8). Its measurement was the one run shared with `IS13` (assessment issues, #25: a cap on hops) and `BUG53` (assessment bugs: repeat acquires of a refused record); those stay their own items.
- **Status:** Approved by Rob (2026-12-25): the databox_dev measurement first; the `MAX_EQUIVALENTS` value goes to Rob before it is set. The measurement is done (2026-12-26); the value is awaiting Rob's decision: recommend `MAX_EQUIVALENTS = 250`.
- **Priority:** 3
- **Source says it needs:** SEC43a merged (met, #744); Rob's value.

**Measurement (2026-12-26).** One full reconcile on dev (main plus a throwaway measuring collector, `--no-finish`, 2h14m), 18,076,791 `collect` calls. URIs crawled per call: median 2, p99 10, p99.99 31, maximum 139 (`linked-art.library.yale.edu/node/89db17f9-…`; next 137, 112, 98 for `wikidata:Q6499614`, 69). Hops (IS13): p99.99 4, maximum 11 (LC names `n2002069725`, `n81035262`). Repeat acquires (BUG53): 3,938 re-fetches in 2,831 of 18M calls (maximum 4 in one call, all YPM places). Recommend `MAX_EQUIVALENTS = 250`: about twice today's largest, so a safety stop that nothing trips today. 100 would stop 4 calls.

**Now.** `Collector.collect` (`process/collector.py:111`): `done = set()` (`:136`),
`if uri in done` (`:152`), `done.add(uri)` (`:164, 279`), with no limit
on how many equivalents are followed; only the per-prefix rule prunes.

**Problem.** A record with ten thousand `equivalent`s costs ten thousand
cache reads in reconcile (the O(n²) list scan went with SEC43a); with the network on
(`lux refetch`), ten thousand fetches.

**Proposed.** A `Collector.MAX_EQUIVALENTS` class constant; past it the crawl
stops and `event("collect", ...)` names the record.

**Benefit.** One hostile or broken record cannot stall a reconcile slice.

**Risk: M.** Reconcile logic. SEC43b changes the output for a record
over the limit (none expected). The loop is the collector's own, not a
`timer.stage` block or a `process/phases/` loop.

**Task.**

**Files and symbols.** `process/collector.py`: `Collector.collect`.
`log.py`: `event`.

**Confirm first.** `collect` is not inside a `with timer.stage(...)` block.

**Steps.**
1. Tests (`tests/test_collector.py`, added by #744): with the limit patched to 5, a record
   with 20 equivalents stops at 5 and raises one `collect` event with
   `failure="too_many_equivalents"`, the uri and the count; one under the
   limit is unchanged (the SEC43a pin).
2. `Collector.MAX_EQUIVALENTS` with Rob's value; the stop and the event.

**Must stay identical.** A **fix**. Every record under the limit: assertion
files within the known run-to-run spread (~30 lines in 166k, PR #699), as SEC43a. Records over it: listed by the
event; their count is the measure of the change.

**Docs.** `docs/modules.md`: collector.

**Not verifiable locally.** Everything beyond the unit tests.

**Size.** ~12 lines, 1 file, 1 h. pipeline-configs: no change.

#### The same item in assessment 2026-12-25, bugs: BUG53. The collector acquires a refused record again each time it is named

- **Ids:** `BUG53` (assessment bugs); measured with `SEC43b` (assessment security) and `IS13` (assessment issues)
- **Status:** Awaiting Rob's decision: a `refused` set, or leave. The source recommended "don't" until SEC43b's measurement of the crawl existed. That measurement was made on databox_dev on 2026-12-26 (question 57 to Rob): 3,938 re-fetches in 2,831 of 18,076,791 `collect` calls (maximum 4 in one call, all YPM places). Recommendation now: cheap to fix, and the cost is negligible: low priority.
- **Priority:** 3 (recommended low)
- **Source says it needs:** P3 (assessment structure: extract the collector loop) merged first; SEC43a (`done` a set) is merged (PR #744).

**Now.** `process/collector.py:111-281`, `Collector.collect`. The loop ends with `done.add(uri)` (`:279`; `done` is a set since SEC43a, #744). Three `continue`s leave the loop body before it: `should_process_record` raised (`:182`); it answered False (`:187`); the record has no `id` (`:194`). A later record's equivalent is queued when `not eqid in done and not eqid in base and not eqid in currids` (`:237`); a refused record is in none of the three unless it was one of the record's own equivalents (`base`).

**Problem.** A record refused once (dates more than ten years apart, a class mismatch, a `part_of` cycle) is queued, acquired and tested again every time another accepted record names it. The cost is a cache read (or, in `lux refetch`, possibly a fetch) and a pass of `should_process_record` per repeat. The answer can also differ between passes: the cycle test (`:92-108`) reads `equiv_recs`, which has grown, so a record refused early can only be refused again, but one refused for a cycle is tested against more records each time. SUSPECTED: whether a second pass ever accepts a record the first refused. Reading the tests, it cannot (the date and class tests read only `rec` and `xrec`; the cycle test only adds reasons to refuse), so the output is the same and only the cost changes.

**Proposed.** Not to change it alone. The structure fragment's P3 extracts the loop and keeps the three `continue`s as they are; BUG27 (and IS9b) decide what a refusal means. If Rob wants the repeats gone: a `refused` set beside `done`, added to in the two refusal `continue`s and tested where `done` is (`:152`, `:237`), after P3 has merged.

**Benefit.** Fewer acquires for clusters where several records name the same refused record.

**Risk: M.** Reconcile. Expected identical output (see above), to be shown by the reconcile assertion comparison against main's run-to-run spread.

**Steps.** If Rob asks for the fix: tests in `tests/test_collector.py` with a stub acquirer counting calls: a record refused for its dates and named by two accepted records is acquired once (today three times), and the equivalents the record ends with are the same; then a `refused` set, added to at `:187` and `:182`, tested with `done`.

**Must stay identical.** The equivalents every record ends with and their order: reconcile assertion files for ycba against main's run-to-run spread.

**Docs.** `docs/modules.md`: collector, one sentence, if done.

**Not verifiable locally.** The assertion comparison.

**Size.** 6 lines + tests, if done.

### IS4. A history of YUID merges (#26)

- **Ids:** `IS4`, `IS4a`, `IS4b` (assessment issues); GitHub issue #26
- **Status:** Awaiting Rob's decision: (1) **BASE CLASS**: the two methods on `AbstractIdmap`; (2) the backup gains an optional third file (recommended) or the redirects are kept outside the idmap; (3) CSV in the export (recommended) or `lux:redirectsTo` triples; (4) whether redirect rows ever expire (recommended: never); (5) the front end's question (B's id in A's `equivalent`?): recommended no, YUIDs are never members.
- **Priority:** 2
- **Source says it needs:** **BASE CLASS** (`AbstractIdmap`); the backup format decision (CLAUDE.md: backup formats do not change, so only an optional file a restore of an older backup ignores); IS4b after IS4a merged; pipeline-configs companion for the upload record (IS4b).

Checked on main 2027-01-02: nothing records redirects (`grep -rn record_redirects lux_pipeline`: none).

**Now.** Identify knows every absorbed YUID at the moment it assigns and
keeps none. In a build, `_best_claim` (`process/identity_resolver.py:509-523`,
read) picks the YUID most members held; the others are simply not assigned,
then marked missing (`missing_since` on the `yuids` table,
`storage/idmap/postgres.py:143-148`, read) and later deleted by
`lux pg-maintain --expire-yuids`. In an update, `apply_incremental` records
`out["absorbed"][y] = yuid` (`identity_resolver.py:1575`, read), which goes
to the run's `identity.json` and no store. The idmap has two tables, the
member map and `yuids` (read); nothing holds old -> new.

**Problem.** A published URI whose cluster was merged into another stops
resolving, and the front end has nothing to redirect with. After the expiry
window the pair cannot be reconstructed at all.

**Proposed.** Two PRs.

- **IS4a (BASE CLASS: `AbstractIdmap`).** Two methods on `AbstractIdmap`
  (`storage/idmap/abstract.py:147`): `record_redirects(pairs, token)` and
  `iter_redirects(since=None)`, with a default that does nothing and yields
  nothing, so every idmap class keeps working. `storage/idmap/postgres.IdMap`
  implements them over a third table, `<idmap>_redirects (old_yuid TEXT
  PRIMARY KEY, new_yuid TEXT NOT NULL, token TEXT)`, created with the others
  in `TABLES`; `memory.IdMap` keeps a dict. A chain is flattened on write
  (rows whose `new_yuid` is an `old_yuid` being written are repointed), so a
  reader follows one hop. Written by identify: in a build, where the stream
  assignment decides a cluster's YUID, for each other YUID its members held
  (the streaming counterpart of `assign`; `_apply_stream`,
  `identity_resolver.py:958`, not read: the task confirms where the losers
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

**Task IS4a. Redirects in the idmap (#26) (BASE CLASS)**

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

**Task IS4b. Export the redirects (#26)**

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

### IS5. An opt-in for trusting an existing equivalent (#48)

- **Ids:** `IS5` (assessment issues); GitHub issue #48
- **Status:** Awaiting Rob's decision: (1) approve the `reconcile_trust_existing` key; (2) which source to try first (recommended: `ulan`); (3) whether to turn it on anywhere, after the comparison.
- **Priority:** 2
- **Source says it needs:** None. No pipeline-configs change in the PR (key set on databox_dev via `LUX_LOCAL_CONFIG` for the experiment). `process/reconciler.py` is also edited by P10 and IN35 (structure/architecture): one at a time, P10 first.

**Now.** `Reconciler.call_reconcilers` (`process/reconciler.py:149-246`,
read) takes `ids` from the record's `equivalent` and runs every reconciler
`r` to a fixpoint (`while new_equivs: ... for r in reconcilers:
newids = r.reconcile(record, ...)`), whatever the record already has. A
reconciler refuses only a record of its own source
(`process/base/reconciler.py:48-50`, read).

**Problem.** The issue: a record with a ULAN URI is still given to the ULAN
reconciler, which may add a second ULAN record; that may be an over-merge or
a true duplicate. The issue asks for a flag and a comparison, not a
decision.

**Proposed.** An optional source key `reconcile_trust_existing` (bool,
default false; `config_schema.py` `SOURCE`). In `call_reconcilers`, inside
the `for r in reconcilers` loop, before `r.reconcile`: skip `r` when
`r.config.get("reconcile_trust_existing")` and any id in `ids` starts with
`r.namespace` (both attributes are set in `Reconciler.__init__`,
`process/base/reconciler.py:15-18`, read). About 6 lines and a test with two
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

**Task IS5. `reconcile_trust_existing` (#48) (fix, off by default)**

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

### WP1. Descriptions from Wikipedia: the licence decision, and the inert `wikipedia` source

- **Ids:** `WP1` (assessment issues)
- **Status:** Awaiting Rob's decision: questions 1-7 below. Recommended: answer 1 (the licence) first; meanwhile set `"disabled": true` on pipeline-configs `wikipedia.json` (not done: the live record is not disabled; pipeline-configs #92, open, only moves its `fetch` template to https for SEC42).
- **Priority:** decides WP2-WP4
- **Source says it needs:** Nothing in code; its one action (disable `wikipedia.json`) is a pipeline-configs edit Rob approves there.

Also found since: Wikipedia refuses python-requests' User-Agent (403), so the configured fetcher cannot work until DUP-3.2 (done: #756) brings the project User-Agent.

**Background: the Wikipedia assessment (2026-12-25).**

**The measured answer** (databox_dev, read-only samples, 2026-12-25; report
section 1.2). In a 0.1% sample of the 44.1M merged records, every record
with a Wikidata equivalent and an enwiki article already has an English
description: 807 of 807. It is Wikidata's own one-line `description` (CC0),
which `WdMapper` maps to a `Description` statement for ten languages
(`sources/wikidata/mapper.py:354-362`, read). Only 54 of 1,463
Wikidata-linked records have no description, and none of the 54 has an
enwiki sitelink. The records with no description are the other 95% (library
and museum objects), which have no Wikidata item. So Wikipedia cannot fill
missing descriptions. What it could add is a paragraph in place of a line:
79% of the enwiki-linked records' longest description is under 80
characters. That is 0.55-0.85M merged records, mostly Person, Group, Place
and Type. Not measured: how many of those articles are stubs whose first
paragraph adds nothing.

**What the code does today.** The enwiki sitelink becomes one `subject_of`
web page and nothing else (`mapper.py:418-435`, read). The `wikipedia`
source is inert: `WpMapper.transform` returns None (read), the live record's
`input_files` URL is `""` and its `fetch` is an http HTML page (read), and
its datacache has 0 rows (report).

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

### SEC24. `lux upload --dry-run` for Wikidata edits

- **Ids:** `SEC24` (assessment security; finding WD-5)
- **Status:** Approved by Rob (2026-12-25): wanted, `lux upload --type wikidata_ids --dry-run` is built (WD-5 stays open). Written on branch `sec24-dry-run` (commit `21a269f6` "SEC24: lux upload --type wikidata_ids --dry-run"), pushed, no PR opened; it was to be opened after #710, which is merged. Not on main.
- **Priority:** 3
- **Source says it needs:** SEC1 merged (met, #710). Open the PR from current `main` (the branch was built on #710's branch: port or rebase, do not stack).

Finding WD-5 (L). A new option, not a defect.

**Now.** `cli/upload.py:81-93` (`list_lines`): `--list` shows what each
upload would send where (`f"  {u['src']} -> {u['dest']}"`). It never runs
the transfer's `decide` against live items.

**Problem.** There is no way to see which edits a plan would make on
Wikidata as it stands now before making them.

**Proposed.** `lux upload --type wikidata_ids --dry-run`: `WikidataTransfer`
reads each item, runs `decide`, and writes the would-edit rows to the run
directory; nothing is posted.

**Benefit.** A plan can be rehearsed against the live site.

**Risk: L.** Reads only; costs one API read per item at the bot's pace.

**Task.**

**Files and symbols.** `cli/upload.py`: `add_args`, `list_lines`, the
handler. `process/network/wikidata.py`: `WikidataTransfer` (`decide`, `:333`, the
send loop). `process/tasks/upload_task.py`. `progress.py` (the run
directory's paths).

**Confirm first.** `grep -n "dry" lux_pipeline/cli/upload.py lux_pipeline/process/network/wikidata.py`: no dry run. Read how the send loop calls `decide` and where it posts, so the dry run takes the same path up to the post.

**Steps.**
1. Tests (`tests/test_wikidata_transfer.py`, a stub API): with dry run, the
   loop reads each item, calls `decide`, writes `item, action, old, new,
   decision` rows to a file in the run directory, and the stub records no
   edit and no login for writing.
2. `--dry-run` on `lux upload` (refused for upload types that do not
   support it); `WikidataTransfer` takes a flag; the file's path comes from
   `progress.py`.

**Must stay identical.** A real send (existing tests unchanged).

**Docs.** `docs/cli.md` (`lux upload`), `docs/wikidata-ids.md`.

**Not verifiable locally.** A dry run against live Wikidata, on the sending
VM.

**Size.** ~40 lines, 3 files, 2 h. pipeline-configs: no change.

### SEC48. A download checks free space before it starts

- **Ids:** `SEC48` (assessment security; Rob's item, written after the approval, in place of SEC39)
- **Status:** Approved by Rob (2026-12-25), in place of SEC39. Not implemented: done after DUP-3.2 (done: #756) (which also changes `HttpTransfer`), and DUP-3.2 (done: #756) is not on main (how to land it is an open question to Rob).
- **Priority:** 3
- **Source says it needs:** DUP-3.2 (done: #756) (both change `HttpTransfer.download`).

A **fix** (reliability).

**Now.** `BackupDirectory.check_space` (`process/backup.py:144-156`) is the
only free-space check: it sums the stores' sizes, walks up to an existing
directory, and raises when `shutil.disk_usage(probe).free` is less. The
three download transfers know the size before writing and use it only for
the bar: `HttpTransfer.download` (`process/network/http.py:145`,
`content-length`; `byte_ranges`, `:180`, for a split download),
`S3Transfer` (`s3.py:376`, the listing's sizes), `RsyncTransfer`
(`rsync.py:191`, the dry run's total).

**Problem.** A download larger than the disk runs until the disk is full,
which also stops whatever else shares it (Postgres, the build).

**Proposed.** The check moves out of `BackupDirectory` into one shared
helper (beside `Transfer` in `process/network/base.py`, or
`process/utils/io.py`; backups call it), and each of the three transfers
calls it before writing: the bytes still to fetch (a resumed part's bytes
not counted; a replaced file counted whole, as the old one stays until the
rename) against the destination's free space. Over it: raise, nothing
written. No size known (no `content-length`): go ahead as now. A
`decompress` entry checks the compressed size and says the figure is a
floor. No new key.

**Benefit.** A download that cannot fit fails at once, with the sizes.

**Risk: L.** No build output. A size the server overstates refuses a
download that would have fitted; the message gives both figures.

**Task.**

**Files and symbols.** `process/backup.py`: `BackupDirectory.check_space`.
`process/network/base.py`: `Transfer`. `process/network/http.py`:
`HttpTransfer.download`, `byte_ranges`. `process/network/s3.py` (the fetch
total), `process/network/rsync.py` (the dry-run total).

**Steps.**
1. Tests: each transfer, with `shutil.disk_usage` patched small, raises
   before creating the part file; a resumed part reduces what is needed; a
   download with no size goes ahead; backups still refuse as before.
2. The shared helper (one; `check_space` calls it).
3. The three call sites.

**Must stay identical.** Every download that fits; backups' refusal and
message.

**Docs.** `docs/modules.md`: `process/network/`, `process/backup.py`.

**Size.** ~40 lines plus tests.

### AR10. The run record keeps every failed worker

- **Ids:** `AR10` (assessment architecture; from arch I)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `progress.py`: AR6b, AR10, IN9 (`Runs.previous_build`).

**Proposal** (kind: addition; risk: L; base class: no):

**Now.** `WorkerFailed.failures` is `[(worker, exception)]`
(`_task_manager.py:318-327`); `RunRecord.finish_from` (`progress.py:453-468`)
writes `error: f"{type(exc).__name__}: {exc}"`, the first failure's text.

**Problem.** The record, and so the web run page and `lux watch`, cannot
say which workers failed.

**Proposed.** When `exc` has `failures`, `finish_from` also writes
`failures: [{"worker": n, "error": "Type: text"}]`. (`progress.py` does not
import `_task_manager`: it reads the exception's attribute.)

**Benefit.** Ten lines; every failed worker named in `run.json`.

**Risk: L.** One optional key.

**Decision.** None.

**Task** (The run record keeps every failed worker (addition)):

**After.** None.

**Files and symbols.** `progress.py`: `RunRecord.finish_from`, `finish`.
`process/tasks/_task_manager.py`: `WorkerFailed`.

**Confirm first.** `grep -n "failures" lux_pipeline/progress.py`: nothing.

**Steps.** Test first (`tests/test_run_files.py`): a record finished from a
`WorkerFailed([(2, ValueError("x")), (5, KeyError("y"))])` holds `error` as
today and `failures == [{"worker": 2, "error": "ValueError: x"}, {"worker":
5, "error": "KeyError: 'y'"}]`; any other exception writes no `failures`
key. Then the lines in `finish_from` / `finish`.

**Must stay identical.** Every existing key of `run.json`.

**Docs.** `docs/modules.md` "A run's directory".

**Not verifiable locally.** Nothing.

**Size.** About 15 lines. One hour.

### IS14. Relationships from cross-class records (#27): ask Rob

- **Ids:** `IS14` (assessment issues); GitHub issue #27
- **Status:** Awaiting Rob's decision: (1) approve the databox_dev query first (recommended): records keyed `##quaPlace` from `ulan` or `aat` that have `part_of` or `member_of`; (2) if the count is near zero, close #27.
- **Priority:** 3
- **Source says it needs:** The query; **BASE CLASS** (`Mapper.post_mapping`); pipeline-configs companion (`ulan.json`, `aat.json`, `tgn.json`).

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

**Task IS14. `native_classes` (#27) (BASE CLASS; only if the query says it is needed)**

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

### IS15. Reconciler order in the configuration (#79): ask Rob

- **Ids:** `IS15` (assessment issues); GitHub issue #79
- **Status:** Awaiting Rob's decision: (1) count `blocked` events by pair of reconcilers in the last build's reconcile run first (recommended; no code); (2) if few, close #79 and delete the FIXME; (3) if many, `reconcile_order` per source.
- **Priority:** 3
- **Source says it needs:** The blocked-events count; a pipeline-configs companion if the key is added.

**Now.** `Reconciler.__init__` (`process/reconciler.py:21-28`, read) takes
the external sources' reconcilers, then the results', in configuration
order. `call_reconcilers` has `# FIXME: Order reconcilers based on source of
record if reconcileType == names` (`:186`, read) and loops all of them until
no new equivalent is added. A new id is refused when a different-from pair
names it against one already present (`:218-232`, read).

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

**Task IS15. `reconcile_order` (#79) (only if the count says order matters)**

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

### BUG24 (follow-up). `lux load --source all` is refused since the VIAF check

- **Ids:** `BUG24` (assessment bugs; follow-up of the merged fix, PR #725; question 50 to Rob), `M23` (assessment structure)
- **Status:** Awaiting Rob's decision: `--source all,-wikidata` in the shared parser, or let VIAF's check pass when viaf has no dump file to load. Recommended: the second (small, and a machine without VIAF can still load `all`).
- **Priority:** unset
- **Source says it needs:** nothing merged first.

Since #725, `ViafLoader.check(load_type, sources, clear)` (`sources/oclc/loader.py:58`, the base hook `Loader.check` at `process/base/loader.py:969`) refuses `lux load --source all` (and `external`), because VIAF must load after wikidata in a separate run; the message gives the exact second command. `lux build` does not run `lux load`, so builds are not affected. `--source` cannot say "all but wikidata". Options: add `--source all,-wikidata` (shared parser), or let VIAF's check pass when viaf has no dump file to load.

### BUG35 (follow-up). GBIF descriptions: filter before the refetch

- **Ids:** `BUG35` (assessment bugs; follow-up of the merged fix, PR #735 and pipeline-configs #90; question 29 to Rob)
- **Status:** Awaiting Rob's decision: filter descriptions by type/language, or drop them. Decide before the refetch. Recommended when #735 was made: merge (done), then decide filtering.
- **Priority:** unset
- **Source says it needs:** pipeline-configs #90 (names `sources.gbif.fetcher.GBIFFetcher`) merged; then `lux refetch --source gbif`.

Existing taxa gain descriptions only after `lux refetch --source gbif` (~462k taxa x 3 = ~1.4M calls to api.gbif.org). Live descriptions are often junk ("tree", "Eurasia", specimen lists), and only the first 20 descriptions are read. Decide a filter (by description type and language) or drop the descriptions before the refetch is run; measure with twenty mapped records with descriptions for Rob to read.

### PERF-P1. `lux build --remap`: map stored records again without `--clear`

- **Ids:** `PERF-P1` (outstanding)
- **Status:** Awaiting Rob's decision on the design. The need was agreed with Rob on 2026-12-17; a write-up for Rob comes before any code (CLAUDE.md, "Fit the architecture"), settling the open points the entry lists.
- **Priority:** unset
- **Source says it needs:** Rob's decision on the design.

- **From:** not in a document: the databox_dev plan of 2026-12-17
  ("incremental-build findings", agreed with Rob), named in this sorting's
  brief as still to do
- **Kind:** feature
- **Status on 2026-12-25:** not started. The guard is in (#528): a build that would
  reconcile with changed stores and no full clear is refused unless
  `--force` (`cli/build.py:198-275`: "lux build --clear maps every record
  again ...; --force builds with them as they are").
- **Now:** a record is mapped once, when reconcile first acquires it;
  `post_mapping` applies the entity judgments, rule tables and record fixes
  then. A changed store reaches stored records only through
  `lux build --clear`, which also refetches nothing but empties every
  recordcache. The pieces exist: `Acquirer.acquire(..., cached=False)`
  (`process/base/acquirer.py:130-145`) maps a datacache row without looking
  in the recordcache, `lux reconcile --fresh` uses it for the main loop
  (`process/phases/reconcile.py:284`, "Safe without [a clear], only slower:
  a record already there is mapped again", `cli/reconcile.py:50-54`), and an
  update's reconcile maps its changed records again from the datacache
  (`--work-dir`).
- **To do:** write it up for Rob before coding (CLAUDE.md, "Fit the
  architecture"): `--remap` as a `lux build` option that runs reconcile with
  `--fresh` and without the clear phase, and lets the guard pass. Open
  points to settle in that note: the external records the references pass
  and `collect()` read from their recordcaches are also mapped with the old
  stores, so either those recordcaches are cleared (cheap: they are remapped
  from the datacache, not refetched) or the references pass also runs
  uncached; records no longer in a source stay in its recordcache without a
  clear; which stores' changes need it (`cli/build.py:172-196` compares
  `content_digest`s against the last reconciling build's `run.json`). Tests
  in `tests/test_cli_build.py` beside the guard's; `docs/cli.md` and
  `docs/rebuild.md`.
- **Size:** a few days with the write-up.

### PERF-P2. Portal tags as a set beside merged, not `change` metadata

- **Ids:** `PERF-P2` (outstanding)
- **Status:** Awaiting Rob's decision: where the YUID -> tags store lives (the entry's suggestion: a build intermediate like the idmap snapshot, an LMDB under `indexes_dir`, not an artifact), and whether only QLever's reader is worth changing, MarkLogic's export being due to go. The problem was agreed with Rob on 2026-12-17.
- **Priority:** unset
- **Source says it needs:** Rob's decision; a build server for the comparison.

- **From:** not in a document: the same plan of 2026-12-17, named in this
  sorting's brief as still to do
- **Kind:** feature (a change to what export reads)
- **Status on 2026-12-25:** not started
- **Now:** `PortalTagger.set_tags` (`process/phases/portal.py:170-181`)
  writes each reached record's tags with
  `merged.set_metadata(recid, "change", tags)`, a row update per tagged
  record in the merged recordcache, and the MarkLogic and QLever mappers
  read `change` (`PortalTagger.tags`, `:86-88`). Nothing clears a tag: a
  record that falls out of a portal's reach keeps it until merge rewrites
  the record, and a tag change needs a re-export.
- **To do:** a YUID -> tags store beside the merged records, written whole
  by each `lux portal` run (so stale tags cannot survive) and read by the
  exporters in place of `change`. Where it lives is the question for Rob:
  it is a build intermediate like the idmap snapshot (an LMDB under
  `indexes_dir`, read in memory by export) rather than an artifact. The
  exports must come out identical for the same tags: compare an export
  before and after on databox_dev. MarkLogic's export is to be dropped, so
  ask whether only QLever's reader is worth changing.
- **Size:** two to three days.

### INCS-7. An Activity Stream of the changes an update makes

- **Ids:** `INCS-7` (outstanding)
- **Status:** Approved by Rob (2026-12-21) for the update half, not implemented. Still to settle with Rob: where the stream is served, and whether its files join the manifest. The full-build half waits on INCS-7a.
- **Priority:** unset
- **Source says it needs:** Rob: the serving location (still to be chosen); whether the stream's files join the manifest. INCS-7a for full builds.

- **From:** incremental-update-spec.md "Step 7: an Activity Stream of the
  changes (PR 7)"; incremental.md "Publishing the changes: an Activity
  Stream" and "Order of work" item 7.
- **Kind:** feature
- **Status on 2026-12-25:** not started. Nothing in `lux_pipeline/` or `tests/` names an
  activity stream of LUX's own (`git grep -i 'activity-stream\|activity_stream'`
  finds nothing). The file-feed writer it is to grow from exists:
  `lux_pipeline/process/base/file_feed.py:146` `write_feed(directory,
  activities, records=None, page_size=PAGE_SIZE)`.
- **Now:** `ExportStep` (`lux_pipeline/process/update/export.py:173`) writes
  six patch files to `<exports_dir>/updates/` and nothing else. Its inputs
  already hold the facts: `identity.json` (`new_yuids`, `absorbed`),
  `to_merge.txt` (built), `cascade.json` (`deleted`).
- **To do:**
  1. Activities: `Create` for a built YUID in `identity.json`'s
     `new_yuids`; `Update` for every other built YUID; `Delete` for every
     YUID in `cascade.json`'s `deleted`. A `Delete` of a YUID in
     `identity.json`'s `absorbed` carries the surviving record as `target`,
     and the survivor is an `Update`. `object` is the LUX record URI and its
     class; `endTime` is the update run's finish time, so the stream is
     ordered by it.
  2. Shape: the paged `OrderedCollection` the Yale units publish
     (`collection.json` with `first` / `last`, pages of activities), so
     `ASHarvester` reads it unchanged. Extend `file_feed.write_feed` (or a
     class beside `FileHarvester`) to append a page to an existing
     collection; it writes a whole feed today.
  3. Where: static files in `<exports_dir>/activity-stream/`; the export
     step appends one page per update, after the manifest is committed and
     before the change logs move to `done/` (a failure must leave the logs
     taken, as for the patch files).
  4. An upload record in pipeline-configs `subs/uploads_cache/` (`"type":
     "upload"`, `"after": "update"`) pushing the directory to S3; a
     companion PR, checked with `lux config check`.
  5. Tests first: `tests/test_update_export.py` (the page's activities for
     a built, a new, a deleted and an absorbed YUID; a rerun does not
     append the page twice); a test that `ASHarvester` over the written
     directory yields the same activities (the "free integration test").
     `tests/test_update_patterns.py` must pass unchanged.
  6. Docs: `docs/update.md` ("The export step", "Files", "The uploads"),
     `docs/modules.md` (`process/update/`), `docs/cli.md`.
- **Size:** medium: about 200 lines and tests for the update half.

### INCS-V2. Version 2: recompute affected clusters, so an update can split one

- **Ids:** `INCS-V2` (outstanding)
- **Status:** Awaiting Rob: a design agreed with Rob before any code (it writes the live idmap). Rob approved version 1 with this as a note (2026-12-21).
- **Priority:** unset
- **Source says it needs:** a design agreed with Rob before any code (it writes the live idmap).

- **From:** incremental-update-spec.md "Version 2 note"; incremental.md
  "What version 1 does not do" (kept there as a limit of version 1).
- **Kind:** feature
- **Status on 2026-12-25:** not started.
- **Now:** `IdentityResolver.apply_incremental` takes every touched live
  cluster's members as given and only adds to them ("a live cluster is
  never split", `docs/update.md` "The identify step"): an update that
  withdraws an equivalence leaves the two members in one cluster until the
  next full build, and a changed external record is not re-reconciled
  against the others in its cluster.
- **To do:** recompute every affected cluster from its members' current
  assertions: re-reconcile the members, and resolve them as a replacement
  of the cluster, not an addition to it. The place is step 3's expansion
  in `apply_incremental`: instead of taking the live cluster's members,
  re-derive them. It changes the update's first rule ("never splits a
  cluster") and so its tests (`tests/test_update_identify.py`,
  `tests/update_patterns/`: new patterns for a withdrawn equivalence, with
  the full-build oracle); which half of a split cluster keeps the YUID is
  `_best_claim`'s question.
- **Size:** large.

### INC-1. Changes to external records are logged and not acted on

- **Ids:** `INC-1` (outstanding)
- **Status:** Awaiting Rob's decision: what a changed external record means for an update (a stated limit of version 1). Anything that changes equivalences depends on INCS-V2.
- **Priority:** unset
- **Source says it needs:** a decision from Rob; depends on INCS-V2 for anything that changes equivalences.

- **From:** incremental.md "What version 1 does not do", third item.
- **Kind:** feature
- **Status on 2026-12-25:** not started.
- **Now:** `lux_pipeline/process/update/changes.py:130` `external_done`
  takes every external source's change log and moves it to `done/` unread:
  "change(s) of an external source not acted on (version 1 updates internal
  records only); moved to done". Getty's feed delivered 49,788 AAT updates
  in one day (incremental.md, "The feeds").
- **To do:** decide what a changed external record means for an update: it
  is in the recordcache already, so it would be mapped again from the
  datacache and its cluster rebuilt, without re-reconciling (that is
  INCS-V2). Until then the next full build picks the change up.
- **Size:** medium once designed.

### INC-2. An update does not re-tag the portal or patch the distribution stores

- **Ids:** `INC-2` (outstanding)
- **Status:** Awaiting Rob's decision: whether updates carry portal tags (a stated limit of version 1).
- **Priority:** unset
- **Source says it needs:** a decision from Rob on whether updates should carry portal tags.

- **From:** incremental.md "What version 1 does not do", second item.
- **Kind:** feature
- **Status on 2026-12-25:** not started (`git grep portal -- lux_pipeline/cli/update.py
  lux_pipeline/process/update` finds nothing).
- **Now:** a record an update builds gets no portal tag until the next full
  build's portal phase; the LMDB distribution stores are a full build's
  output (the middle tier applies `update_<label>_records.jsonl.gz` to an
  overlay of its own). Records that only reference a changed record are not
  re-exported, by design (nothing of the target is embedded).
- **To do:** if wanted: a `portal` step after `merge` that tags the built
  records reachable from portal sources (`lux portal`'s rule, over the
  built YUIDs only).
- **Size:** small to medium.

### DEV-19. A load-fed index cannot be made from a datacache loaded before the index was load-fed

- **Ids:** `DEV-19` (outstanding)
- **Status:** Awaiting Rob: build a load-fed index from the datacache, or close this (reloading is the answer; Rob's answer on the day, 2026-12-14, was to reload wikidata).
- **Priority:** unset
- **Source says it needs:** Rob.

- **From:** devbox-install-2026-12-14.md, summary #19.
- **Kind:** decision
- **Status on 2026-12-25:** not started ("worth considering").
- **Now:** `lux_pipeline/artifacts/indexes.py:231-232`: with no complete
  set of rows, `SourceIndex.blockers` answers "no complete <index> rows
  from a load of <source>" and `lux load --source <source>`: a six-hour
  reload for wikidata.
- **To do:** if wanted: when a load-fed index has no rows and the datacache
  has records, build it from the datacache with the index loader the
  not-load-fed indexes use (slower, no dump needed), marked in the
  manifest's `from`. Otherwise close this: reloading is the answer.
- **Size:** medium if done.

### ARTDOC-1. One artifact record both generated and downloaded (publishing)

- **Ids:** `ARTDOC-1` (outstanding)
- **Status:** Awaiting Rob's decisions on the three questions in the entry; "to come back to once there is somewhere to publish to". A pipeline-configs companion PR for the new keys.
- **Priority:** unset
- **Source says it needs:** Rob's decisions on the three questions the section left open: (1) where artifacts are published (S3 bucket, GitHub release, HTTP directory) and which command publishes; (2) how an installation chooses: a base configuration key saying generate or download, or download whenever the generator cannot run here (missing source, no credentials); (3) confirm the manifest-with-files rule above. A pipeline-configs companion PR for the new keys.

- **From:** docs/artifacts.md, "Later: generated in one place, downloaded everywhere else" (section removed) and the "To come back to" bullet of "Not in these PRs" (removed). Still mentioned in `docs/modules.md`, `artifacts/` section: "One record both generated and downloaded (publishing) is deferred."
- **Kind:** feature (needs decisions first)
- **Status on 2026-12-25:** not started. `lux artifact` has no publish option (`lux_pipeline/cli/artifact.py`: the only "publish" is `--from-file`, which installs a local file as the artifact). A record is generated (`generatorClass`) or downloaded (download keys, `artifacts/download.py` `Download`), never both.
- **Now:** every installation runs each generator itself, so a laptop or test instance needs the SPARQL endpoints, Google credentials and source datacaches the generators read.
- **To do:** the design as written in the removed section: one record says how to generate an artifact and where its published copy is downloaded from. The build machine generates and publishes the files with their manifest entry; every other installation downloads the published copy instead of running the generator. The published manifest entry travels with the files, so the downloader checks the md5s, takes the publisher's `generated_at` as the artifact's age (not the download time), and compares `record_sha256` to see whether the publisher's record matches its own. Since the section was written the upload records exist (`subs/uploads_cache`, `BaseUploader`, `lux upload`, S3 through `process/network/s3.py`), so publishing is probably an uploader, not a new `lux artifact` option: check "Where new code goes" in `docs/codebase.md` and ask Rob. Tests on `tests/webui_fixtures.py`. Update `docs/artifacts.md` "Downloaded or generated" and `docs/modules.md`.
- **Size:** medium to large (one PR for publishing, one for the download side).

### TODO-1. Artifacts a new machine cannot make

- **Ids:** `TODO-1` (outstanding)
- **Status:** Awaiting Rob's decision between (a), (b) and (c). Overlaps the assessment's AR14 ("What a build's artifact check covers"; recommended "don't; one docs sentence").
- **Priority:** unset
- **Source says it needs:** Rob's decision; overlaps the assessment's AR14 ("What a build's artifact check covers", the assessment's architecture)

- **From:** `docs/to-do.txt` A.1
- **Kind:** decision, then fix
- **Status on 2026-12-25:** partly done. Of the three named: `ils_ycba_links` is a download (`artifacts.copied.TableDownload`, pipeline-configs `subs/artifacts_cache/ils_ycba_links.json`; PR #476); `periods_by_name` is generated from the ils and lcsh datacaches (`artifacts.periods.PeriodsByName`; PR #473); `llm_matches` became `ai_links` (`artifacts.ai.AiResults`), read from chai-engine's Postgres (`LUX_CHAI_DSN`) or a JSONL dump with `lux artifact --type ai_links --read FILE`. No artifact record copies a hand-made `data_dir` file any more: every `"from"` in pipeline-configs `subs/artifacts_cache/*.json` is `package:...`.
- **Now:** a machine with neither chai access nor a dump cannot make `ai_links`, so cannot make `pairs`, and a build stops: `docs/install.md:190-194` "an installation ... with neither chai nor a dump of it for `ai_links`, cannot make `pairs` ... and a build stops on them". `wikidata_lux_id_edits` is disabled off production.
- **To do:** decide what an outside installation does about `ai_links`: (a) publish a dump (S3, as the idmap backup is) and give the record an `input_files` fallback; (b) let a store be made without a member whose only problem is "no access" (`Artifact.cannot_make_steps`, `artifacts/artifact.py:280`; c6728a2f already makes a store with a failed member's usable old files, which a new machine does not have); (c) document that an outside installation removes `ai_links` from `pairs` with a local override (`LUX_LOCAL_CONFIG`, `pairs.json` patch) and say so in `docs/install.md` section 3. (c) needs no code. Tests for (b): `tests/test_artifact*.py`, a store with one member that cannot be made and has no files.
- **Size:** (c) a paragraph; (b) about 40 lines

### TODO-2. A fresh instance with no access to the Google Sheet

- **Ids:** `TODO-2` (outstanding)
- **Status:** Awaiting Rob's decision (the sheet's content is curatorial: publishing it is theirs to decide).
- **Priority:** unset
- **Source says it needs:** Rob's decision (the sheet's content is curatorial; publishing it is theirs to decide)

- **From:** `docs/to-do.txt` A.2
- **Kind:** decision
- **Status on 2026-12-25:** partly done. An export of the sheet can be read once: `lux artifact --type google_sheets --read <workbook.xlsx or directory of CSVs>`; the build's artifacts phase then "cannot fetch the sheet, says so, and carries on with that copy" (`docs/install.md:376-379`; `artifacts/sheets.py:66` `reads_file`). With no record there is no sheet (`artifacts/sheets.py:25` "No record, no sheet: nothing is fetched").
- **Now:** an installation with no credentials and no export cannot make `google_sheets`, hence none of `pairs`, `entity_judgments`, `record_fixes`, `rule_tables`, and the build stops (`docs/install.md:190-194`).
- **To do:** decide whether that is right (the proposal's "skip with a warning", or a published CSV export the record can download). If a published export: an `input_files` entry on the `google_sheets` record read by `SheetArtifact` when there are no credentials (the `--read` code path), pipeline-configs companion PR. If not: nothing; `docs/install.md` already explains the `--read` route.
- **Size:** small either way

### ARTDOC-2. `rsync` and `s3` downloads for an artifact that is a directory

- **Ids:** `ARTDOC-2` (outstanding)
- **Status:** Deferred until an artifact needs it (none does today).
- **Priority:** unset
- **Source says it needs:** an artifact that needs it.

- **From:** docs/artifacts.md, "Downloaded or generated" (the paragraph "Neither is supported now ... until an artifact needs it", kept) and the last bullet of "Not in these PRs" (removed). Also `docs/modules.md`, `artifacts/` section: "`rsync` and `s3` refused for now".
- **Kind:** feature
- **Status on 2026-12-25:** not started.
- **Now:** refused twice: `lux_pipeline/artifacts/download.py:64-67` (`download_problems`: "{key} is not supported for an artifact yet (an {key} download is a directory, not a list of files): use input_files") and `download.py:132-134` in `Download.generate`.
- **To do:** only when an artifact needs it. Then: `files` names the directory, the manifest lists what arrived in it (one entry per file); `Download` passes the `rsync` / `s3` entry to the source transfer code (`process/network/`), pointed into `make`'s temporary directory; `maxShrink` needs a row or file count for a directory; remove both refusals and their tests; fix the two doc sentences.
- **Size:** small to medium.

### ARTDOC-3. `place_parentheticals`: LCNAF's own place headings, and a Wikidata parent where LC has no heading

- **Ids:** `ARTDOC-3` (outstanding)
- **Status:** Awaiting Rob: is either extension worth it? The build server's `place_parentheticals/unresolved.tsv` sizes the gain.
- **Priority:** unset
- **Source says it needs:** the build server's `unresolved.tsv` to size the gain; a decision from Rob on whether either is worth it.

- **From:** docs/artifacts.md, "Record rules", the `place_parentheticals` paragraph ("Not yet: ...", kept as a statement of what the generator does not do).
- **Kind:** feature
- **Status on 2026-12-25:** not started for both halves.
- **Now:** `lux_pipeline/artifacts/places.py` `read_library` (about line 207) counts parentheticals only in the `library` source's Place records (`cache.iter_records_type("Place")`). The `ParentheticalPlace` rule runs on LCNAF records too, but LCNAF's own headings contribute no table entries. Wikidata is consulted only through the links of an LC record that was found (`wikidata_tgns(links)`, about line 291), so a piece with no LC heading gets no parent.
- **To do:** (a) LCNAF headings: the doc gives the two obstacles: LCNAF's datacache cannot be read by type cheaply, and the label index keeps labels lower-cased while the tables are keyed as written. So it needs either a pass over the LCNAF datacache or an index that keeps the label as written. (b) Wikidata fallback: look the piece up among Wikidata place labels when no LC heading matches; this needs a Wikidata label index restricted to places, which does not exist. Measure first: the 2026-12-05 run left 12,951 of 125,033 library parentheticals with nothing (`place_parentheticals/unresolved.tsv` on the build server lists them, most records first). Tests beside the existing places tests; the tables for today's inputs must not lose entries.
- **Size:** medium each.

### ARTDOC-4. Default `maxAgeDays` of a source index

- **Ids:** `ARTDOC-4` (outstanding)
- **Status:** Awaiting Rob; needs the build server's load history.
- **Priority:** unset
- **Source says it needs:** Rob; build-server load history.

- **From:** docs/artifacts.md, "Source indexes" > "Open" (section removed).
- **Kind:** decision / measurement
- **Status on 2026-12-25:** not started.
- **Now:** `lux_pipeline/config_schema.py:189` `ENTRY_KEYS = {"maxAgeDays": 90, ...}`; the source said "90 is a guess; the right number depends on how often the big sources are reloaded."
- **To do:** decide the number from how often LCNAF, LCSH, wikidata and VIAF are actually loaded (run records under `log_dir` on the build server), change the default in `config_schema.py` (and the text at `config_schema.py:733`), or set per-index values in pipeline-configs.
- **Size:** trivial once decided.

### ARTDOC-5. Members the stores were designed for that have not arrived

- **Ids:** `ARTDOC-5` (outstanding)
- **Status:** The design (2026-12-02) names these members as coming; none is scheduled. Awaiting Rob: which of the `part_of` / `broader` removals and bad equivalent links is wanted (each needs a source of rows first). Class judgments wait on chai (AIA-B3); person names are ARTDOC-7.
- **Priority:** unset
- **Source says it needs:** the chai-engine task; Rob to say which of the others is wanted.

- **From:** docs/artifacts.md, the families table under "Applied changes" (the "coming:" items, kept) and "The first artifacts" item 11 (kept).
- **See also:** its class-judgments part is AIA-B3, which gives the record's content.
- **Kind:** feature / data
- **Status on 2026-12-25:** partly done.
  - Class judgments ("places that should be concepts"): code done, `lux_pipeline/artifacts/ai_classes.py` `ClassOverride`, a member of `entity_judgments`. No record in pipeline-configs `subs/artifacts_cache/` (checked: no class-override record among its 21 files); `docs/modules.md` says "no pipeline-configs record until chai has the task".
  - `part_of` / `broader` links to remove: the mechanism exists (`record_fixes` operations `DELETE`, `UNLINK`, `lux_pipeline/artifacts/stores/record_fixes.py:29`); no generator makes such rows.
  - Bad equivalent links: the mechanism exists (different-from pairs: the sheet's Different From tab, `ai_links`); no generator.
  - Person names parsed into components: not started, see ARTDOC-7.
- **To do:** class judgments: add the `class_override` artifact record to pipeline-configs and to `entity_judgments`' members once chai-engine has the task. The other two need a source of rows (a curator tab or a chai task) before any code.
- **Size:** small (a config record) for class judgments; unknown for the others.

### AIA-B3. `class_override` has no record in pipeline-configs

- **Ids:** `AIA-B3` (outstanding)
- **Status:** Approved by Rob (reviews of 2026-12-15), not implemented: to be added when a chai workflow writes `class_override` rows.
- **Priority:** unset
- **Source says it needs:** a chai workflow writing `class_override` rows.

- **From:** ai-artifacts.md "Building it" 3 (now "What is built" 3).
- **Same work as:** the class-judgments part of ARTDOC-5.
- **Kind:** feature (pipeline-configs)
- **Status on 2026-12-25:** partly done: the processor is built
  (`lux_pipeline/artifacts/ai_classes.py:33` `ClassOverride`); pipeline-configs
  `subs/artifacts_cache/` has `ai_links.json` only.
- **To do:** when one does: an `AiResults` record with `"task":
  "class_override"`, `"processorClass":
  "lux_pipeline.artifacts.ai_classes.ClassOverride"`, listed in
  `entity_judgments`' `artifacts` before `google_sheets`; `lux config
  check`.
- **Size:** small.

### AIA-B4. Further processors: name parts and the sort name, descriptive additions, vectors

- **Ids:** `AIA-B4` (outstanding)
- **Status:** Approved by Rob in pattern; each use as it arrives. Needs a chai task for each, and Rob for the new stores (`record_additions`, vectors).
- **Priority:** unset
- **Source says it needs:** a chai task for each; Rob for the new stores.

- **From:** ai-artifacts.md "Building it" 4.
- **Kind:** feature
- **Status on 2026-12-25:** not started (`lux_pipeline/artifacts/` has `ai.py`,
  `ai_links.py`, `ai_classes.py`; no `name_parts`, no `record_additions`
  store, no vector store).
- **To do:** per use, a subclass of `AiProcessor` (`artifacts/ai.py:774`)
  with `value_schema`, `combine` and the member method of the store it
  feeds, a record in pipeline-configs, and tests beside
  `tests/test_artifact_ai.py`: name parts into `record_fixes` (parts on
  the Name the value names) plus a sort-name rule; descriptive text into a
  new `record_additions` store (statements attributed to AI: a new store
  is a new abstraction, ask Rob); vectors read directly or into a vector
  store. The examples table in the document gives each one's values and
  `combine`.
- **Size:** medium each.

### AIA-O1. Tasks about a merged record

- **Ids:** `AIA-O1` (outstanding)
- **Status:** Open question for Rob, to settle when the first task about a merged record appears.
- **Priority:** unset
- **Source says it needs:** Rob; a first task.

- **From:** ai-artifacts.md "Still open" 1.
- **Kind:** decision
- **Status on 2026-12-25:** open.
- **Now:** every subject is a source record's URI (C2; a YUID is refused,
  `subject_is_yuid`).
- **To do:** agree when the first such task appears (a biography written
  from everything LUX knows): the proposal is that its subject is one
  member's URI (the lowest internal) and it is applied in the merged mapper
  as `merged` fix rows are.
- **Size:** n/a.

### AIA-O2. How a record shows AI-made content

- **Ids:** `AIA-O2` (outstanding)
- **Status:** Partly decided by Rob: attribution, when a use needs it, is in the task's value, as general as the use needs (`"attributed_to": "Gemini"`), not chai's metadata. Open: the Linked Art shape in the record and whether the UI shows it, with the first descriptive-text processor (AIA-B4).
- **Priority:** unset
- **Source says it needs:** Rob, with the first descriptive-text processor (AIA-B4).

- **From:** ai-artifacts.md "Still open" 2.
- **Kind:** decision
- **Status on 2026-12-25:** partly decided (Rob): attribution, when a use needs it, is in
  the task's value, as general as the use needs (`"attributed_to":
  "Gemini"`), not chai's metadata (decided item 10; C2 and C3 cover it).
  Open: the Linked Art shape in the record (an `assigned_by`, a
  "machine-generated" classification, or both) and whether the UI shows it.
- **Size:** n/a.

### AIA-O3. Records that change after the model saw them

- **Ids:** `AIA-O3` (outstanding)
- **Status:** Open question for Rob ("needs thought at build time and in the existing caches, not only here").
- **Priority:** unset
- **Source says it needs:** Rob.

- **From:** ai-artifacts.md "Still open" 3.
- **Kind:** decision
- **Status on 2026-12-25:** open (Rob: needs thought at build time and in the existing
  caches, not only here). `ClassOverride` answers part of it: `was` is
  required, so a record its source has retyped since is left alone.
- **Now:** `input_hash` is not kept, so LUX cannot tell a value made from
  an older version of the record. The same holds for the sheet's fixes and
  pairs, the entity judgments and the record caches.
- **To do:** settle it for all of them together.
- **Size:** n/a.

### ARTDOC-6. `lib_enhance_places.json` to be done again as an artifact

- **Ids:** `ARTDOC-6` (outstanding), `DF-7` (outstanding)
- **Status:** Awaiting Rob: redo through chai, convert the old file once, or drop it. Check first whether the assessment's Wikipedia descriptions work (WP1 to WP4, awaiting Rob) covers the description half.
- **Priority:** unset
- **Source says it needs:** Rob: redo through chai, convert the old file once, or drop it.

- **From:** docs/artifacts.md, "The other files" table (row kept).
- **Same work as:** DF-7 (the same file, from `docs/data-files.md`).
- **Kind:** feature
- **Status on 2026-12-25:** not started. Nothing under `lux_pipeline/` names the file (grep); it stopped being read on 2026-12-02 (#434).
- **Now:** a 14 MB LLM result in `data_dir` (library place to Wikidata item, Wikipedia page, description), unread. Library places have had no such enhancement since #434.
- **To do:** as proposed: the Wikidata item as pairs, the page and description as `record_fixes` rows. Since then AI results come in through chai (`artifacts/ai.py` `AiResults`, `docs/ai-artifacts.md`), so the likely shape is a chai task whose links come through `ai_links` and whose descriptions need a processor that writes `record_fixes` rows. The assessment's Wikipedia descriptions work (WP1 to WP4) may already cover the description half: check before starting.
- **Size:** medium.
- **Also (from DF-7):** the file came from `experiments/gemini-places.py`. Today the shape is a chai task read through `AiResults` (`docs/ai-artifacts.md`) with a processor, not a file: see AIA-B4 for the processors.

**As recorded under `DF-7` (`lib_enhance_places.json`: the LLM's place enhancements, to be made again as an artifact):**

- **From:** data-files.md section 1, the `lib_enhance_places.json` row ("To be made again as an artifact").

### ARTDOC-7. `yuid_personname.lmdb` replaced by parsed names as `record_fixes` rows

- **Ids:** `ARTDOC-7` (outstanding), `DF-2` (outstanding)
- **Status:** On hold by Rob: leave `yuid_personname` and its loader alone (2026-12-22, the LMDB tidy). Awaiting Rob: lift the hold or not.
- **Priority:** unset
- **Source says it needs:** Rob's go-ahead; the parsed-name data keyed by member URI (a chai task or a one-off conversion using the idmap); a build to compare.

- **From:** docs/artifacts.md, "The other files" table (row kept); "As built (PR 5)" notes the file is still read.
- **Same work as:** DF-2 (the same file, from `docs/data-files.md`).
- **Kind:** feature
- **Status on 2026-12-25:** not started. `lux_pipeline/sources/lux/final/mapper.py:42` still opens `<indexes_dir>/yuid_personname.lmdb`; its loader is `sources/lux/final/index_loader.py:22`.
- **Now:** an LLM-parsed table of person names keyed by YUID, hand-loaded, with no manifest entry; it is keyed by YUID, so it goes stale as clusters change.
- **To do:** as proposed: parsed person names as `record_fixes` rows keyed by a member's URI (not the YUID), with a rule for the fallback by name; then remove the LMDB read from the merged mapper and the loader. This changes merge output, so it is its own PR with a before/after comparison of merged Person records.
- **Size:** medium to large.
- **Also (from DF-2):** the file's absence is deliberately not logged (PR #516). `LlmNameIndexLoader` (`lux_pipeline/sources/lux/final/index_loader.py:15`) is named by no configuration and writes `bad-js-lines.jsonl` into the current directory (`:62`). If YUIDs change (an expiry, a restored map) the parsed names silently stop matching. Nothing makes the file: a backup is the only copy. The parsed names would come from a `name_parts` AI task (AIA-B4). The fallback beside this read, which reads an attribute that is never set, is CP-1 (the assessment's BUG37).

**As recorded under `DF-2` (`yuid_personname.lmdb` is keyed by YUID and built by a one-off LLM run):**

- **From:** data-files.md "Problems found" 2.

### ARTDOC-9. `--my-worker` for index artifacts (the merge-only half)

- **Ids:** `ARTDOC-9` (outstanding)
- **Status:** Not approved; nothing to do unless an index must be built across machines without ray ("needs a reason").
- **Priority:** unset
- **Source says it needs:** a reason.

- **From:** docs/artifacts.md, "Source indexes" > "As built (PR 2)": "`--my-worker` does not apply to them (not built: the merge-only half)" (kept).
- **Kind:** feature
- **Status on 2026-12-25:** not started. `lux_pipeline/process/tasks/index_task.py:193-195` raises "index artifacts are made over every worker at once; --my-worker does not apply".
- **To do:** nothing unless an index must be built across machines without ray; then a slice-only run that writes its runs, and a merge-only run.
- **Size:** small to medium.

### WS-2. `maps`: the one mapping warning left out of the event kind

- **Ids:** `WS-2` (outstanding), `M35` (assessment structure; its rewrite of this block makes the warning this event)
- **Status:** Approved in kind (Rob merged #518), not implemented. Do it in the assessment's M35 (awaiting Rob) if that is approved, not twice; otherwise alone.
- **Priority:** unset
- **Source says it needs:** nothing

- **From:** `docs/warning-survey-2026-12-15.md`, "2. `maps`", last table row
- **Kind:** fix
- **Status on 2026-12-25:** partly done. Every other row is an `event("maps", ...)` since PR #518 (a161a166): `process/base/acquirer.py:85` (schema), `:195` (mapper raised), `sources/lux/final/mapper.py:133` (WM licence), `:835` (no sane names), `sources/lc/mapper.py:671`, `:738` (one line each now), `sources/dnb/mapper.py:393`, `sources/orcid/mapper.py:60`, `sources/fast/mapper.py:703`, `process/base/mapper.py:318`. `sources/wof/mapper.py:214` re-raises, so the acquirer's event reports it.
- **Now:** `sources/yale/library/mapper.py:123`: `logger.warning(f"Failed to remove {d} from {data[key]}")` inside a bare `except`, per representation.
- **To do:** test first (a library record whose `representation` entry cannot be removed; assert one `maps` line with `failure="representation"`). Replace the line with `event("maps", ..., failure="representation", uri=data.get("id"))`. Nothing else in `transform` changes. The assessment's structure item that rewrites this block already says "the warning to an `event("maps", ..., failure="representation")`" (the assessment's structure): do it there, not twice.
- **Size:** 5 lines and a test

### WS-4. `refs`: references that cannot be fetched or built, as an event kind

- **Ids:** `WS-4` (outstanding)
- **Status:** Awaiting Rob's yes to a seventh event kind and its name; WS-M1's counts first.
- **Priority:** unset
- **Source says it needs:** Rob's yes to a seventh kind and its name; counts from a build server's logs (WS-M1) to confirm the volume justifies it

- **From:** `docs/warning-survey-2026-12-15.md`, "4. `refs`" (medium to high)
- **Kind:** feature
- **Status on 2026-12-25:** not started
- **Now:** plain log lines, no record fields:
  - `process/phases/reconcile.py:336` `logger.warning(f" *** Failed to acquire any record for {name}/{recid} ***")` (an internal record not mapped: a lost Yale record)
  - `process/phases/reconcile.py:442` `logger.warning(f"Failed to acquire {rectype} reference: {source['name']}:{recid}")`
  - `process/merger.py:355` `logger.warning(f"Reference to non-existent record {ident} in {ext_src['name']}")`
  - `process/base/fetcher.py:44` (network disabled), `:49` (invalid identifier), `:67` (no response), `:87` (`Got failure {resp.status_code} from {url}`); the same in `sources/bnf/fetcher.py`, `sources/oclc/fetcher.py`, `sources/getty/fetcher.py`
  - `process/reference_manager.py:516` `logger.error(f"ERROR: Reference walk error in {rec['id']}: {e}")`
- **To do:**
  1. `log.EVENT_KINDS["refs"] = "references not fetched or built"`; docstring paragraph.
  2. `Fetcher.fetch` (`process/base/fetcher.py`): each of the four lines becomes `event("refs", <same text>, failure="network_disabled"|"invalid_identifier"|"no_response"|"http_status", source=self.name, identifier=identifier, url=url, status=<code or None>)`. The subclasses' own copies the same way (one helper on `Fetcher`, e.g. `_refused(failure, identifier, url=None, status=None)`, called by all four fetchers: do not copy the call).
  3. `reconcile.py:442` and `merger.py:355`: `event("refs", ..., failure="not_acquired"|"no_record", source=..., identifier=..., rectype=...)`. In `phases/reconcile.py` change only that one line (CLAUDE.md: the loop is not edited).
  4. `reconcile.py:336` is a lost internal record: it goes to `identity` (`failure="not_acquired"`), not `refs` (the survey says so).
  5. `reference_manager.py:516`: `event("refs", ..., failure="walk_error", uri=rec["id"], error=str(e))`.
  6. Tests first: a fetcher with `networkmap`/session stubbed to return a 503 writes one `refs` line with `status=503`; `allow_network: False` writes `network_disabled`; a reference missing from the recordcache in `RecordMerger` writes `no_record`.
  7. Follow-up the survey names, a separate PR and a decision: `lux refetch --failed` reading the last build's `refs` events (transient 5xx/timeouts) instead of refetching everything a recordcache used.
  - Must stay identical: what `fetch` returns and stores in the network map; reconcile and merge output. Check with the existing fetcher and merge tests unchanged.
  - Docs: `docs/modules.md` (`log`, `fetcher`), `docs/rebuild.md` "Where the time went"/events paragraph if it lists the kinds.
- **Size:** about 60 lines and 5 tests; the refetch follow-up is its own item

- **Since 2026-12-25:** The collector's and harvester's bare `except:`s were narrowed (#744, SEC38/SEC43a); the fetcher lines in the entry are unchanged.

### WS-5. `fixes`: a curator's fix that did not apply, as an event naming the sheet row

- **Ids:** `WS-5` (outstanding)
- **Status:** Awaiting Rob's yes to the kind.
- **Priority:** unset
- **Source says it needs:** Rob's yes to the kind. The assessment notes `xpath_ops.process_operation` "could be a class" and does not propose it (the assessment's structure): do not restructure it here.

- **From:** `docs/warning-survey-2026-12-15.md`, "5. `fixes`" (medium)
- **Kind:** feature
- **Status on 2026-12-25:** not started
- **Now:** `process/utils/xpath_ops.py:132` `logger.warning(f"{operation} could not follow {p} (from {xpath})")`; `:145`, `:149`, `:154`, `:163` (APPEND that does not fit), `:176` (UNLINK), `:258` `Unknown operation: {operation}`. None names the record or the sheet row. `artifacts/stores/record_fixes.py:333` (`FixesStore.apply`) calls `process_operation(data, path, op, argument, resolve)` per row and has the row (`row["origin"]`, with the sheet `row` number) in hand. Rows that are malformed are already left out when the store is compiled (`left_out`, `:206-213`); these are the rows that compile but do not fit the record they meet.
- **To do:**
  1. `EVENT_KINDS["fixes"] = "fixes that did not apply"`.
  2. `xpath_ops` must not learn about sheets. Make the seven warning sites raise or return a reason instead of logging: simplest is a small exception `FixDidNotApply(reason)` raised at `:145-176` and `:258`, and for `:132` (which today skips one node and carries on) collect the reason and keep going, returning the skipped paths. `FixesStore.apply` catches/receives it and calls `event("fixes", f"{describe(row)}: {reason}", origin=row["origin"], path=row["path"], operation=row["operation"])` (`describe` is `record_fixes.py:337`). The record is named by `about_record` already (the mapper sets it).
  3. Other callers of `process_operation` (grep: the merged mapper through the same store; `tests/`) keep today's result: a fix that does not fit changes nothing and mapping carries on.
  4. Tests first (`tests/test_record_fixes*.py`): an APPEND to a single-valued property, an UNLINK with no URI, a path that selects nothing: each leaves `data` unchanged and writes one `fixes` line carrying the row's origin.
  - Must stay identical: every record's data after `apply` (compare `apply` output over the existing test fixtures before and after).
  - Docs: `docs/artifacts.md` (record fixes), `docs/modules.md` (`log`, `xpath_ops`).
- **Size:** about 50 lines and 4 tests

### WS-6. Authority disagreements (record's own Wikidata/VIAF id against the reconciler) into `diffs`

- **Ids:** `WS-6` (outstanding)
- **Status:** Awaiting Rob's approval (the code's own FIXMEs ask for it).
- **Priority:** unset
- **Source says it needs:** nothing beyond approval

- **From:** `docs/warning-survey-2026-12-15.md`, "6. Authority disagreements"
- **Kind:** feature
- **Status on 2026-12-25:** not started. (The bug that kept these branches from ever running is fixed: `truth` is set at `sources/wikidata/reconciler.py:36-39` and `sources/oclc/reconciler.py:56-59`, so the warnings now fire.)
- **Now:** `sources/wikidata/reconciler.py:59-60`: `logger.warning(f"WD: Record suggests {truth} and reconciler suggests {recommend} for {rec['id']}")` then `"NOT making recommendation; but FIXME: add to log for manual check"`; `:81` `Wikidata value in record {truth} but NOT found from reconciliation! FIXME...`; `:78` the same as `logger.info`. `sources/oclc/reconciler.py:83-88`, `:112` the VIAF copies.
- **To do:** each pair of lines becomes one `event("diffs", <first line's text>, conflict="record_disagrees", reconciler=self.name, uri=rec["id"], truth=truth, predicted=recommend)` (for the multi-match branch `predicted=sorted(ivtd)`). Add `record_disagrees` to the `diffs` paragraph of `log.py`'s docstring. Return values unchanged (`None`). The two reconcilers are near copies: put the call in one method on their shared base (`process/base/reconciler.py`, e.g. `LmdbReconciler.disagrees(rec, truth, predicted)`) and call it from both. Tests first: a record with `equivalent` wikidata Q1 whose other identifiers index to Q2 writes one `diffs` line and reconciles to nothing; the same for VIAF.
  - Must stay identical: what `reconcile` returns in every branch.
  - Docs: `docs/modules.md` `log` section (the kinds).
- **Size:** about 25 lines and 2 tests

### WS-7. Merge oddities into `merges` at a lower level

- **Ids:** `WS-7` (outstanding)
- **Status:** Not yet proposed to Rob; WS-M1's counts first (some lines may simply be deleted).
- **Priority:** unset
- **Source says it needs:** counts from a build (WS-M1) to see which of these are worth a line at all; some may simply be deleted

- **From:** `docs/warning-survey-2026-12-15.md`, "7. Merge oddities" (low to medium)
- **Kind:** feature
- **Status on 2026-12-25:** not started (the `merges` kind exists since PR #517, for failed merges; none of these lines uses it)
- **Now:** in `process/merger.py`: `:335` `--- Failed to split uri: {eq}` (the member is skipped); `:450-451` `Strange creation influences - different counts!` then a dump of both; `:458`; `:492` `--- merge of Type creation needs work`; `:525` `Found multiple features`; `:540` `Unknown place.defined_by value`; `:1018` `Record's timespan: {rts}` (half of a two-line message); `:1065` `Unknown activity record type with parts`; `:1267` `Broken ref_to_by in {rec}` (prints the whole record); `:1331` `-- no dsb or access_point in {rep}`; `:1352`, `:1360` `Unknown base/merge source in merge`; `:1405` `No id in equivalent[0]`.
- **To do:**
  1. Each becomes `event("merges", <one line>, level=logging.INFO, failure=<short name>, uri=rec["id"], ...)`: `event` takes `level` (`log.py:319`). Two-line messages become one event with both values as fields; whole-record dumps become `uri=`.
  2. `:1296`/`:1304` are configuration (a source missing from the merge order), one line a source not a record: use `log.warn_once(message, key=("merge-source", name))` (`log.py:261`) instead of an event.
  3. `:331` (member skipped) keeps WARNING level: `failure="member_uri"`.
  4. Tests first: one per failure name that is cheap to construct (multiple features, unknown `defined_by`, no id in `equivalent[0]`, unknown source once for two records).
  - Must stay identical: merged output. These are in `RecordMerger`'s methods, not in a `timer.stage` block; change only the logging lines. Run `tests/test_determinism_fixes.py`, `tests/test_merge*.py` unchanged.
  - Overlap: the assessment's SEC item on `merger.py:792` (the assessment's security) and BUG20/BUG26 (`merge_place`) edit nearby lines: land after them or rebase.
- **Size:** about 40 lines and 5 tests

- **Since 2026-12-25:** BUG20 and BUG26 (`merge_place`) are merged (#738), as are BUG22 (#741) and BUG25 (#743): `process/merger.py` moved; the line numbers in the entry were remapped to today's, check each. SEC46 (the shortened merger event message) was not approved: full messages are kept.

### WS-8. `loads`: records a load skipped, as an event kind

- **Ids:** `WS-8` (outstanding)
- **Status:** Awaiting Rob's yes to the kind (the survey ranks it below the others).
- **Priority:** unset
- **Source says it needs:** Rob's yes; the survey ranks it below the others ("a load is one step, and its log is read")

- **From:** `docs/warning-survey-2026-12-15.md`, "8. `loads`" (medium; partly counted already)
- **Kind:** feature
- **Status on 2026-12-25:** not started. Two end-of-load counts exist (`process/base/loader.py:1325` `not_json_names`, `:1329` `outside_namespace`).
- **Now:** `process/base/loader.py:837` `skipped a record in {where}: its identifier {value!r} is not under the namespace` (per record, and counted); `:994` `Failed to store {identifier} for {name}: {e}`; `:564` `Error parsing XML {path}`; per-source parse failures in `sources/bnf/loader.py`, `sources/fast/loader.py`, `sources/yale/archive_loader.py`, `sources/ashmol/loader.py`, `sources/mds/loader.py`, `sources/wikidata/loader.py` (line numbers moved since the survey: `grep -n "logger\.\(warning\|error\)" <file>`); `process/base/index_loader.py:118` `Dropping name as too long`, `sources/lux/final/index_loader.py:51` `Name too long`.
- **To do:** `EVENT_KINDS["loads"] = "records a load skipped"`. In `Loader` (base): `:835`, `:982`, `:562` become `event("loads", ..., failure="outside_namespace"|"store"|"parse", source=self.name, identifier=..., file=...)`; the two end-of-load counts stay (they are the summary). Source loaders: only those with a live configuration (bnf, wikidata, yale archive): check pipeline-configs `subs/sources_cache/` first; leave dormant ones. Index loaders: `failure="name_too_long"`. Tests first with `tests/webui_fixtures.py` (`make_configs(tmp_path, instantiate=True)`): load a file holding one record outside the namespace under a run prefix, assert one `loads` line and the count.
  - Must stay identical: which records reach the datacache.
  - Docs: `docs/modules.md` (`log`, `loader`), `docs/loader-dsl.md` if it describes the skip messages.
- **Size:** about 40 lines and 3 tests

### WS-9. Names with `None` language or classification

- **Ids:** `WS-9` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing

- **From:** `docs/warning-survey-2026-12-15.md`, "9. Names" (low)
- **Kind:** feature
- **Status on 2026-12-25:** not started
- **Now:** `process/base/reconciler.py:96` `logger.warning(f"None in Name language: {rec['id']}")`, `:101` `None in Name classifications: {rec['id']}`: only that name's language or class is lost for matching.
- **To do:** each becomes `event("maps", ..., level=logging.INFO, failure="name_language"|"name_classification", uri=rec["id"])`. One test. Nothing else changes.
- **Size:** 6 lines

### TODO-5. "Zero to dataset" as one path: data-gathering steps in `lux build`, or one numbered list

- **Ids:** `TODO-5` (outstanding)
- **Status:** Awaiting Rob's decision: (a) documentation only, with TODO-11, or (b) a `lux bootstrap` (or phases before `artifacts`); TODO-6 before (b).
- **Priority:** unset
- **Source says it needs:** Rob's decision; TODO-6 before (b)

- **From:** `docs/to-do.txt` B.5
- **Kind:** decision, then feature or docs
- **Status on 2026-12-25:** partly done (the documentation option, loosely): `docs/install.md` sections 4 and 5 give download → load → `lux artifact` → `lux new-token` → `lux reconcile --baseline` → `lux identify` → `lux build` in order, and `docs/rebuild.md` 1.1-1.8 the same for a rebuild. Not one numbered list, and harvest is a cross-reference.
- **Now:** `cli/build.py:110` `PHASES = ("clear", "artifacts", "reconcile", "identify", "merge", "portal", "export")`: a build starts from loaded datacaches. (`docs/install.md:372-374` still lists a `sheets` phase, which is now part of `artifacts`: fix with TODO-11.)
- **To do:** Rob chooses: (a) leave data gathering out of `lux build` and make install.md's section 4-5 one numbered list (see TODO-11); (b) a `lux bootstrap` (or phases before `artifacts`) running download → load → harvest → artifact --stale → new-token → reconcile --baseline → identify, each skipping what is done. (b) is a new command: by CLAUDE.md "Fit the architecture" it is a handler like `cli/build.py`'s (a list of `lux` steps run as child runs), and "skipping what is done" needs the ready-to-build checks of TODO-6 first.
- **Size:** (a) with TODO-11; (b) about 150 lines and tests

### TODO-6. A "ready to build" check

- **Ids:** `TODO-6` (outstanding), `AR6c` (assessment architecture; specifies this), `D9` (assessment architecture decision)
- **Status:** Awaiting Rob's decision on the assessment's AR6c (**BASE CLASS**) and D9 (recommended: a new `lux build --check`).
- **Priority:** unset
- **Source says it needs:** AR6c's decision

- **From:** `docs/to-do.txt` B.6
- **Same work as:** the assessment's AR6c.
- **Kind:** feature
- **Status on 2026-12-25:** not started; specified in full as **AR6c** ("`ready()`, `lux build --check`, testinstall") with decision D9 in the assessment's architecture (its task in the assessment's architecture names this entry). `cli/testinstall.py` today checks artifacts (`check_artifacts`, `:291`), old index files (`:235`), globals (`:176`), not datacaches non-empty, a token, or the baseline.
- **Now / To do:** as AR6c. One point from the source that AR6c should carry: `indexes_dir/yuid_personname.lmdb` is "pre-built outside" and missing silently (`docs/data-files.md:44`, `sources/lux/final/mapper.py:42`); `yul_headings.lmdb` is gone (0b0755be) and no longer applies. The assessment's BUG37 covers the person-name fallback.
- **Size:** as AR6c

- **Since 2026-12-25:** `yul_headings.lmdb` is gone; BUG37 (the person-name fallback) was decided "no change".
