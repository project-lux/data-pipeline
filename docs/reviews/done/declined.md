# Declined

Items Rob decided not to do: 8 entries, with the decision and what was
proposed, so the same proposal is not made again without new reasons.

### SEC39. A download has a byte limit

- **Ids:** `SEC39` (assessment security; finding SC-6)
- **Decision:** Not approved (Rob, 2026-12-25): "a byte limit is easily worked around with several files, and a full disk already fails loudly." Rob asked instead for a free-space check before a download starts, which is SEC48 (in the to-do list).

Proposed `HttpTransfer.MAX_BYTES` (a class default above the largest real dump) and an optional per-entry `max_bytes` key, checked against the bytes written and the decompressed size, so a runaway or hijacked mirror could not fill `dumps_dir`.

### SEC46. One merger event message is shortened

- **Ids:** `SEC46` (assessment security; finding LG-1)
- **Decision:** Not approved (Rob, 2026-12-26): "the full messages are wanted, to trace an event back to its record."

Proposed `_short()` on both values in the message of the `event("merges", f"Can't merge {rec[vp]} and {merge[vp]} in {rec['id']}", ...)` call in `process/merger.py` (its `values` field is already shortened), so event files stay small.

### SEC47. A compressed member of a dump is inflated whole

- **Ids:** `SEC47` (assessment security; from the core report's "cost" row)
- **Decision:** Noted (Rob, 2026-12-26): no change, as recommended ("don't").

`process/base/loader.py` inflates an LMDB member in one call (`zlib`/`gzip`/`bz2.decompress`), `iterate_xmls` reads a whole archive member, and `open_compressed` inflates a `.z` file whole, with no limit on the inflated size, so a decompression bomb in a dump takes one load worker's memory. A dump is trusted by configuration; if ever wanted, the shape was a `Loader.MAX_MEMBER_BYTES = None` class constant with a streaming inflate and an event, set per source only after counting each source's largest member.

### SEC-ACCEPTED. Risks accepted in the 2026-11-25 scan

- **Ids:** the "Known and accepted (2026-11-25), not proposed again" table (assessment security)
- **Decision:** Accepted by Rob (2026-11-25); the 2026-12-25 review found no new evidence and did not propose them again.

Backups, logs and run directories are written with umask-default permissions; `lux restore` trusts the paths in a backup's manifest. (Redis and `run-all2.sh` are unused and were not reviewed; the oclc index loader's `os.system` sort is gone.)

### BUG37. The person-name label fallback reads an attribute that is never set

- **Ids:** `BUG37` (assessment bugs), `CP-1`, `CA-0.14` (outstanding); also `BUG17`
- **Decision:** "no change" (Rob, 2026-12-26): this is where the AI layer is wired in later; `yuid_personname` and its loader stay (Rob, 2026-12-22).

In `Cleaner.process_names` (`sources/lux/final/mapper.py`, `self.llm_label_person_names[nm]`, set nowhere) the fallback lookup always falls into a bare `except`; with no `yuid_personname.lmdb`, `None[my_uuid]` raises into the same kind of `except` for every Person. It was proposed to delete the fallback (byte-identical) or to wire it to `label_personname.lmdb`.

#### The same item in earlier reviews (outstanding.md): CP-1. The person-name label fallback reads an attribute that is never set

- **Ids:** `CP-1`, `CA-0.14` (outstanding), `BUG37` (assessment bugs; BUG17 under an earlier draft's numbers)
- **Decision:** "no change: the AI layer is wired in here later" (Rob, at BUG37, 2026-12-26). Rob had also said on 2026-12-22 to leave `yuid_personname` and its loader alone.

`sources/lux/final/mapper.py:270` reads `self.llm_label_person_names[nm]` inside a bare `except`, an attribute set nowhere; the proposals were to delete the fallback or wire `label_personname.lmdb`.

### DS13. OpenStreetMap (#2)

- **Ids:** `DS13` (assessment issues); GitHub issue #2
- **Decision:** Closed by Rob on 2026-12-25, with a comment ("close").

OSM as a source. The only full access is a 96.6 GB weekly planet file under ODbL (share-alike), the record API is for editing and Nominatim is capped at one request a second; names, Wikidata ids and coordinates already come from Wikidata, GeoNames, TGN and WOF. `PREF_MAP` keeps `"P402": "osm"` (see IS28).

### DS14. Bionomia (#8)

- **Ids:** `DS14` (assessment issues); GitHub issue #8
- **Decision:** Closed by Rob on 2026-12-25, with a comment ("close").

Bionomia as a source: its 18,118 public profiles are identified by Wikidata Q-id or ORCID, both of which LUX has. The follow-up question (send the YPM package links to YPM) is open: todo-other DS14.

### DS15. GADM (#11)

- **Ids:** `DS15` (assessment issues); GitHub issue #11
- **Decision:** Closed by Rob on 2026-12-25, with a comment ("close").

GADM as a polygon source: GADM 4.1 is licensed for academic and non-commercial use with redistribution not allowed, and its units have no URI. WOF remains the polygon source.

## Looked at and not proposed

What the reviews examined and chose not to propose, with their reasons, so it is not proposed again without new evidence. These were the reviewers' calls, not decisions of Rob's.

# Looked at and not proposed

The lists of what the reviews examined and did not propose, copied verbatim from `docs/reviews/` (headings inside a list demoted to `####`).

### outstanding.md: Appendix, looked at and not proposed

Not work. The structure review and the duplication list each ended with a list of what was looked at and ruled out, "so they are not investigated again", and the assessment of 2026-12-25 cites the structure one. They are kept here in short so those citations resolve.

#### STRUCT-NOTES. Looked at and not proposed (structure review, 2026-12-24)

- **`Config`**: the URI half (`make_qua`, `split_uri`, `canonicalize`,
  `fix_identifier`) could be a class, but it is called at about 75 places in
  29 modules, five in the protected phase files, and a delegating method
  left on `Config` would be a shim. "Not worth it now." (The assessment's
  architecture review takes this up again.)
- **`ArtifactCache`**: large but one subject. (Superseded: #703 split
  `Artifact` out of it.)
- **`PostgresIdMap`, `PooledCache`**: nothing structural beyond DUP-3.12.
- **`IdentityResolver.resolve_identity` and `apply_incremental`**, and its
  `*_path` attributes set twice: identify logic, left alone beyond B1 (Rob,
  2026-12-24).
- **Long mapper and merge methods** (`QleverMapper.transform`,
  `Cleaner.process_names`, `LcnafMapper.process_rwo`,
  `RecordMerger.merge_common`, `mapper_utils._make_datetime`,
  `WdMapper.guess_type`, `Collector.collect`): merge or export logic, or run
  on every record; splitting risks output for no change in behaviour. (The
  assessment's `structure.md` proposes several of these, with comparisons.)
- **`cli/_timing_view.py`, `web/api/timing.py`**: renderers of one
  `PhaseSummary`; no shared mutable state.
- **`log.py`**: a module API over process-wide handlers; a class would be a
  singleton.
- **`process/utils/mapper_utils.py`, `period_spans.py`, `xpath_ops.py`,
  `sources/wikimedia/wikitext.py`**: pure functions. `xpath_ops` passes
  `what` through eleven functions and could be a class; small gain, and
  record fixes depend on it.
- **`_task_manager.py`'s module functions**: worker entry points a spawned
  process must import by name.
- **Module functions in the configured sources**: few and local.
- **The other web areas**: thin, and functions by design.
- **`storage/postgres/pg_tune.py`**: already classes.
- Covered by the duplication list instead: `cli/counts.py`, `list.py`,
  `_targets.py`, `web/api/counts.py` (DUP-3.6, DUP-3.8); the task managers
  (DUP-3.11); the SPARQL functions (DUP-3.3).
- **Not read in full by that review** (so no claim): `cli/initialize.py`,
  `cli/interactive.py`, `cli/testinstall.py`, `web/app.py`,
  `process/sheets.py`, `artifacts/ai.py`, `artifacts/places.py`,
  `periods.py`, `languages.py`, and the insides of the mappers. The
  assessment of 2026-12-25 takes up most of these.

#### DUP-NOTES. Looked at and not duplicated (duplication list, 2026-12-23)

An update's merge and reconcile (the same `merge_slice` and
`reconcile_slice` as a build); backup, restore and portable copies;
`ConnectionPool` (caches) and `shared_connection` (maps), two mechanisms
with the difference documented in both; downloader, transfers, acquirer;
`artifacts/stores/pairs.py` and `artifacts/pairs.py`, `artifacts/indexes.py`
and `storage/lmdb/index.py`, `artifacts/cache.py` and `storage/cache/`;
`sources/lux/final/mapper.py` and the QLever mapper; `fix_identifier`
overrides, the three Wikidata tables in `sources/wikidata/base.py`, the Yale
`ArchiveJsonLoader` subclasses, the thin downloader subclasses; run listing
and state, timing numbers, config display and writes; `cli/upload.py`
against `backup.py` / `restore.py`; `in_batches`; `Reidentifier._node_keys`
against `process_entity` (a deliberate mirror, commented) and
`reidentifier.py`'s inline `split("##qua")` (deliberate, measured). No
configuration key is read with two different defaults. Not read in full by
that list: `cli/initialize.py`, `testinstall.py`, `interactive.py`,
`web/app.py`, `web/security.py`, `process/collector.py`, `validator.py`,
`process/base/mapper.py`, `process/utils/period_spans.py`, `marc.py`,
`xpath_ops.py`, `storage/postgres/pg_tune.py`, and the insides of
`RecordMerger.merge_*`.

### assessment-2026-12-25/architecture.md: Looked at, no finding

- **`QleverStorage` and `PostgresStorage` sharing a base.** They share
  nothing; QLever is not a backup kind.
- **`AbstractCache`'s interface.** Complete: every method called on a
  cache outside `storage/` is declared.
- **The artifact dependency graph and staleness.** Declared in the records
  and computed from them (`artifacts/cache.py:360-547`).
- **Observability.** One logger, one status protocol, one record; a worker
  failure reaches the driver, the record and the exit status under all
  three engines. AR10 is the one gap.
- **Packaging beyond AR11.** `requires-python`, `python -P`, `rich` as a
  hard dependency, `requirements.txt` pinned equal by a test: consistent.
- **Confirmed as fine by the infrastructure review:** `log.py`,
  `progress.py` after A2a (#692), `cli/_timing_view.py` (CLI-12),
  `config_schema.py` as data, `config_checks.py`'s `RecordCheck` framework,
  `pg_tune.py`'s classes, `environment.py` after A3 (#693), the web areas as data
  functions.

### assessment-2026-12-25/bugs.md: Looked at and not proposed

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

### assessment-2026-12-25/issues.md: Looked at and not proposed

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

### assessment-2026-12-25/security.md: Known and accepted (2026-11-25), not proposed again

| Item | State |
|---|---|
| Backups, logs and run directories have umask-default permissions | accepted by Rob; no new evidence |
| `lux restore` trusts the paths in a manifest | accepted by Rob; no new evidence |
| Redis; `run-all2.sh` | unused; not reviewed |
| The oclc `os.system` sort | gone; close |

Still open from that scan and proposed here with a sharper fix: the web
token in URLs, GET login, `ps`, no TLS (SEC12); `pg-tune --idmap-table`
(SEC33); argparse abbreviations (SEC4: there is now a concrete bypass);
pipeline-configs fetching LC and Wikipedia over http (SEC42); the rsync
`options` pass-through (SEC40); `git clone` without `--` (SEC41).

### assessment-2026-12-25/security.md: Looked at and not proposed

Every reviewers' finding is an item above. What follows was examined and is
not a finding.

- **`get_wikidata_qid`** (Wikipedia review F2): dormant with fast; belongs
  to the decision on fast. See Corrections. It is M27 in the structure
  fragment (and BUG45, its duplicate, in the bugs fragment).
- **Decompression bombs inside dumps.** A finding about the code, so now
  SEC47 ("don't"). The other entries here are not findings.
- **Ray's and multiprocessing's pickle transport.** Private cluster since
  the 2026-11 fix.
- **A record steering identity through `equivalent`.** The pipeline's
  purpose; the defences are the differents artifacts and `maxChange`.
- **Checked and sound, so not re-reviewed:** web routes, auth and CSRF on
  every mutating route; XSS (autoescape, `|tojson`, CSP, no `innerHTML`);
  path traversal in runs, timing, config keys and artifact names; SSRF from
  the web (no route fetches a form's URL); `.env` ownership rules; every
  record, idmap, CLI and manifest value in SQL is bound; table names pass
  `StoreName` at load; no `pg_dump`/`psql` is run; archives are never
  extracted; all outside XML through `safe_xml`; every subprocess is a list
  argv; `HttpTransfer` verifies TLS and checksums; boto3 uses the machine's
  credential chain and deletes nothing; Wikidata edits carry `assert=bot`,
  `maxlag`, `baserevid`; the Sheets scope is read-only.
- **Dependencies.** 364 installed packages checked against OSV on
  2026-12-25; advisories for 21, none on a code path the pipeline uses.

### assessment-2026-12-25/structure.md: Looked at and not proposed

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
