# Code problems found during the comment corrections (2026-12-09)

While six agents corrected the comments listed in `docs/comment-audit-2026-12-08.md`,
they found code problems they were told not to fix (that change was comments only).
This is the list. Paths are relative to `lux_pipeline/`; line numbers are from the
`comment-corrections` branch. Items marked **[checked]** were looked at again in the
code after the agents reported them. The rest are as the agents reported them.

The audit's section 0 bugs were fixed in PRs #486-#491. Two of them are still open
(the first two rows below).

## Bugs in configured sources and the core

| Where | Problem | Impact |
|---|---|---|
| `sources/lux/final/mapper.py:256` **[checked]** | `self.llm_label_person_names` is never set. A bare `except` hides the AttributeError. (Audit §0, still open.) | The person-name label fallback always gives `{}`, and `label_personname.lmdb` is never opened. |
| `sources/pleiades/mapper.py:207-212` **[checked]** | `transform` calls `self.parse_concept`, which does not exist. (Audit §0, still open.) | Pleiades place-type records cannot be mapped. |
| `sources/pleiades/mapper.py:10, 207-209` | `guess_type` returns model classes, but `transform` compares `rectype` with the strings `"Place"` and `"Type"`. With no rectype, `transform` returns None. `guess_type(record)` reads `@type` from the wrapper, not from `data`. | A Pleiades record mapped without an explicit rectype is dropped, and Concept is never detected. |
| `sources/lc/loader.py:190-198` **[checked]** | `post_process_json` writes every link from `external_links.nt` as `madsrdf:hasCloseExternalAuthority`, exact links included. It also replaces any close values the record already has. | Exact and close are indistinguishable. Since `lc/equivalents.py` keeps only one Wikidata close match, exact links found only in that file are lost as equivalents. |
| `sources/bnf/mapper.py:223` (`BnfXmlMapper.handle_common`) **[checked]** | `skos:closeMatch` is mapped to `equivalent`, alongside `exactMatch`. The unused JSON-LD `BnfMapper` does the same (L425). | closeMatch treated as sameAs, the same failure as the 2026-12-07 crawl (bnf/dnb closeMatch pairs). |
| `sources/lux/final/mapper.py:129-136` | "Prefer a cropped image": the base URL is built lower-cased and in its original scheme, but the `ap_reps` keys keep their case and are switched to https. | Only all-lowercase https URLs match, so uncropped originals are rarely dropped. |
| `sources/oclc/index_loader.py:79, 87` **[checked]** | `n / durn` with no guard. `durn` can be 0 when the update is quicker than the clock's resolution. | `ZeroDivisionError`. `tests/test_viaf_loader.py::test_the_index_has_dnb_and_bnf_keys_the_reconciler_finds` fails now and then. |
| `config.py:1117` **[checked]** | A map with no `storeClass` defaults to `storage.idmap.redis.IdMap`, and the catalogue in `config_schema.py` says the same. | Redis is not used any more. A map record that leaves out `storeClass` gets Redis. |
| `cli/validate.py` | The `--strict` failure says `"{n} invalid record(s)"`, but the count includes records with no schema. | Misleading count. `tests/test_validate_task.py` matches "invalid record", so the test must change with it. |

## Dormant or unconfigured sources that cannot run

None of these has a live configuration. Each now says "Not configured" in its docstring.
Fix them or delete them.

| Where | Problem |
|---|---|
| `sources/getty/harvester.py:40-61` **[checked]** | `GettyHarvester2` calls `Harvester.crawl` and uses `os`, neither imported: NameError. |
| `sources/ashmol/mapper.py:14` **[checked]** | `transform(self, rec, rectype)` has no `reference` parameter, so it raises TypeError when the acquirer passes `reference=`. |
| `sources/mds/loader.py:60-65` **[checked]** | `MdsLoader.load`'s JSON-parse error message uses `what` before it is set on the first line. |
| `sources/fast/mapper.py` | `FastMapper.transform` never returns the record. |
| `sources/bnf/mapper.py` (`BnfMapper`) | `guess_type` reads an undefined `new`. The class is unused; `bnf.json` names `BnfXmlMapper`. |
| `sources/japan/loader.py` | `requests` is not imported, and what it fetches is never stored. |
| `sources/artic/` | `exhrequests.py` reads a personal directory on import, and its `from ..mapper` names no module. `mapper.py`'s `transform` returns a cromulent object, not a record, and reads a personal path. |
| `sources/yale/arches/harvester.py` | Defines nothing. |
| `storage/marklogic/ml_lexer.py` | Uses `request`, `Parser` and `query_token_rules` without defining them. Imported by nothing. |
| `sources/lux/qlever/mapper.py:70` | A second `QleverMapper`, superseded by `mapper2.QleverMapper` and imported by nothing. |

## Dead or unreachable live code

Harmless. Each one is left in place.

| Where | What |
|---|---|
| `config.py` (`instantiate_source`) | `try: cfg["acquirer"] = acq(cfg) except: raise`, a no-op wrapper. |
| `process/merger.py:179-187` | `except: raise` followed by a try/except that cannot be reached. |
| `sources/bnf/mapper.py` (`parse_xml`) | `except: raise` followed by an unreachable `return None`. |
| `cli/_handler.py:338, 383` | The `except NotImplementedError` fallback for `make_manager` (with a live `print`): every worker command overrides `make_manager`, so it never runs. |
| `process/base/mapper.py:360` | `if record is None and self.debug: logger.error("fix_links killed record")`. `fix_links` never returns None. |
| `storage/cache/postgres.py` (`list`) | Raises NotImplementedError before a body that cannot be reached. |
| `process/base/reconciler.py:241` | `get_keys_like`, a `pass` stub nothing calls. |
| `storage/idmap/postgres.py:1059` | `PostgresIdMap._remove` has no callers. |
| `process/update_manager.py:155` (`harvest_all`) | A loop over `self.changed` whose body is `pass`: changed records are not rebuilt. |
| `process/update_manager.py` (`process_pending_deletes`) | No command calls it. Deliberate: delete processing is future work, and builds always `--clear`. |
| `process/identity_resolver.py` (`fetch_prior`, `apply_assignments`) | In-memory references for the streaming path. The pipeline calls neither, only `experiments/` does. |
| `process/identity_resolver.py` (`load_diff_pairs`) | Sets a local `prefix_in = self.prefix_in` that is never used. |
| `process/utils/xpath_ops.py:263` | A `__main__` demo that makes a network request. |
| `sources/wikidata/mapper.py:911` | `if 0:` block (genre, movement, depicts, subject; "FIXME: This causes a mess"). |
| `sources/yale/yuag/mapper.py:105` | `if False:` block. |
| `sources/dnb/mapper.py` | An `isA` statement that is read but not mapped (a live no-op). |
| `sources/lux/final/mapper.py` | An unused `my_equivs` variable, and an `elif ... broader: pass` branch. |

## Flaky tests

| Test | Cause |
|---|---|
| `tests/test_viaf_loader.py::test_the_index_has_dnb_and_bnf_keys_the_reconciler_finds` | The `n / durn` division by zero in `sources/oclc/index_loader.py`, above. |
| `tests/test_web_runs.py::test_a_builds_stream_passes_to_the_next_step` | A timing race in the live-server stream test: it failed once in three runs on its own. |

## Stale comments left on purpose

These are in the loops moved verbatim into `process/phases/`, which are never edited
(CLAUDE.md). Change them only together with a change to the loop:

- `phases/reconcile.py` ~288-290 ("run-merge sets it"), ~318-319 and ~403-404 ("(run-identify.py)")
- `phases/merge.py` ~321-323 ("the insert_time guard above": there is no such guard any more),
  ~442 ("equivs is a redis set"), ~481 and ~483 (commented-out `raise` / `print`)

## Docs outside the comment pass

- `docs/subsidiary-idmap.md:105` still names `migrate-idmap.py`, which was deleted in 0f5d4b22.
- The same doc's `masterMap` row says the sample `map_idmap.json` is Redis. The live map is Postgres.
