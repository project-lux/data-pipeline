# Files the pipeline reads outside Postgres

An audit (2026-11-18) of every file a build reads that is not in Postgres. It
leaves out the source dumps themselves, which `lux download` / `lux load`
manage, and the configuration. Paths are relative to the configured
directories: `data_dir` (`<base>/files` in the live config), `indexes_dir`
(`<base>/indexes`) and `temp_dir`. Code references are to `lux_pipeline/`.

Each file has one of three origins:

* **Generated**: a `lux` command or a step of the build writes it.
* **Fetched**: a `lux` command downloads it, ready-made, from elsewhere.
* **Pre-built outside**: nothing in the pipeline makes it. It exists only
  because someone made it by hand, with an experiment script or an LLM run,
  or copied it in. It cannot be rebuilt from the pipeline, and a backup is
  the only copy.

## 1. Files for mappers

Read when a mapper is constructed. Every one of these except
`metatypes.json` is skipped silently if missing, so a fresh install maps
differently with no warning.

| File (in `data_dir`) | Read at | Origin |
|---|---|---|
| `type_overrides.json` (now `artifacts_dir/`) | compiled into `<indexes_dir>/artifacts/entity_judgments.lmdb`, which every mapper applies (`Mapper.apply_judgments`, docs/artifacts.md item 8) | **Generated** by `lux artifact --type type_overrides` (`artifacts/languages.py`, from Wikidata's and Getty's SPARQL endpoints). Before 2026-11 pre-built outside, a 2022 snapshot with no writer; no longer read from `data_dir` |
| `xpath_fixes.json` | no mapper: compiled into the `record_fixes` store (`SheetArtifact.fix_rows`), which every mapper applies (`Mapper.apply_record_fixes`) | **Generated** by `lux sheets` from the "Fixes" tab of the Google Sheet: since 2026-12-02 the `google_sheets` artifact, in `artifacts_dir` (docs/artifacts.md), each row with its sheet `row`. The sheet itself is curated by hand. |
| `<source>_cycle_breaks.json` for aat, bne, bnf, dnb, geonames, lcnaf, lcsh, tgn, wikidata, wof (the source's `cycleBreakPath`) | nothing: `cycleBreakPath` and `Mapper.break_cycles` removed 2026-12-03 | **Gone**: pre-built outside with no writer, and not in the download. Delete any copy left in `data_dir` |
| `metatypes.json` | `sources/lux/final/mapper.py:32` (merge); checked by `process/tasks/merge_task.py:119` | **Generated** by `lux metatypes` and reconcile's final step (`process/reference_manager.py:143`) |
| `periods_by_name.json` | no mapper (2026-12-03): the `periods_by_name` artifact, the `PeriodComponents` rule's table in the `rule_tables` store | **Generated** (2026-12-04) by `lux artifact --type periods_by_name` from the library's and LCSH's datacaches (`artifacts/periods.py`); before, made by hand |
| `parenthetical_places.json` | nothing (2026-12-03) | **Replaced**: the sheet's Parenthetical Places tab, the `parenthetical_places` table of the `ParentheticalPlace` rule (docs/artifacts.md, "Record rules"). To be generated with an AI model |
| `stupid_table.json` | nothing since 2026-12-03 | **Replaced** by the curators' sheet's Replacements tab (entity judgments through `google_sheets`) |
| `ils-exhs.csv`, `ils-objs.csv` | no mapper (2026-12-03): copied in as the `ils_ycba_links` artifact, the `IdentifierLookup` rules' tables in the `rule_tables` store | **Pre-built outside**: from YCBA, out of date. To be downloaded from a stable S3 location YCBA has been asked for |
| `lib_okay_parts.json` | `sources/yale/library/mapper.py:77` | **Pre-built outside** |
| `lib_enhance_places.json` | not read since 2026-12-02 (the library mapper read it until then) | **Pre-built outside**, from an LLM run (`experiments/gemini-places.py`). To be made again as an artifact. |
| `macs.nt` | nothing since 2026-12-03 | **Replaced** by the `dnb_mappings` artifact: DNB's subject mappings downloaded (`mapping-authorities-gnd-lcsh-ram_lds.nt.gz`, MACS's new name, and `…-gnd-embne_lds.nt.gz`), their `closeMatch` / `exactMatch` links pairs (`artifacts/pairs.NtPairs`). The DNB mapper no longer reads `macs.nt`; DNB's old URL is a 404 (`checkDataUpdates.py` still names it) |
| `unidentified_people_ulan.csv` | the `unidentified_people_ulan` artifact (copies it) | **Pre-built outside**: copied in as entity judgments, `{"id": null}` for each (`artifacts/copied.UriJudgments`), until a generator asks Getty's SPARQL endpoint; the Getty fetcher no longer reads it (it was only `tgn`'s fetcher in pipeline-configs, so it never refused a ULAN id) |
| `indexes_dir/yuid_personname.lmdb` | `sources/lux/final/mapper.py:39` (merge) | **Pre-built outside**. `LlmNameIndexLoader` (`sources/lux/final/index_loader.py:16`) builds it from a JSONL of LLM-parsed names, but no config or command uses that class. The LMDB is keyed by YUID. |

## 2. Indexes for reconciliation

LMDB stores in `indexes_dir`, read through `TabLmdb`.

| Index | Read at | Origin |
|---|---|---|
| `label_to_aat.lmdb`, `label_to_ulan.lmdb` | `process/base/reconciler.py:245` (opened on first use) | **Generated** by `lux load-index` with `LmdbIndexLoader`, from the source's datacache (`process/base/index_loader.py`) |
| `label_to_lcsh.lmdb` / `id_to_lcsh.lmdb`, `label_to_lcnaf.lmdb` / `id_to_lcnaf.lmdb` | same | **Generated** by `lux load-index` (`sources/lc/index_loader.py`) from the datacache |
| `id_to_wikidata.lmdb` | same | **Generated**. `lux load` for wikidata writes `temp_dir/wd_equivs_<n>.csv` (`sources/wikidata/loader.py:68`), and `WdFileIndexLoader` turns them into the index (`sources/wikidata/index_loader.py:24`). |
| `id_to_viaf.lmdb` | same | **Generated** the same way: `temp_dir/viaf_equivs_<n>.csv` (`sources/oclc/loader.py:29`), then `ViafIndexLoader` |
| `global_equivs.lmdb` (merged, `reconcile_id`) | `GlobalReconciler` only with no `pairs` record (a catch-up warning) | **Replaced** (2026-12-03, docs/artifacts.md item 9) by the `pairs` artifact, `<indexes_dir>/artifacts/pairs.lmdb`, compiled from its members: the sheet's Same As tab and a `PairFile` per CSV made outside (`yul_wiki_recon`: `yul-wiki-recon.csv`, YUL nodes matched to Wikidata by hand, kept in the codebase at `lux_pipeline/sources/yale/library/data/`; `llm_matches`: `matches-llm.csv`). Nothing writes this file any more (`GlobalIndexLoader` and `load-csv-map2.py` are gone); delete it once the `pairs` record is configured. |
| `global_diffs.lmdb` (merged, `differents`) | `GlobalReconciler` and identify only with no `pairs` record | **Replaced** by the `pairs` artifact (its `diffs`): the sheet's Different From tab, `wikidata_differents` (asked of Wikidata's SPARQL endpoint: `artifacts/pairs.SparqlPairs`; `lux build-differents`, which wrote `differentFrom/wikidata.csv`, is removed), `getty_differents` (`aat_`, `tgn_`, `ulan_different_from.csv`, generated from Getty's SPARQL endpoint: `artifacts/getty.DistinguishedFrom`, the `gvp:*_distinguished_from` predicates; the copies in `data_dir` are no longer read). `quick_differents.csv` is in the sheet's Different From tab. Nothing writes this file any more. |
| `yul_headings.lmdb` (ils `headingsPath`) | `sources/yale/library/mapper.py:155`, via `YulIndexLoader.load_index` | **Pre-built outside**. `experiments/create_precoordinated_headings.py` writes `precoordinated_headings.json` from the ils datacache, then `YulIndexLoader.update(file)` loads it. No command or build step runs either part. |

## 3. Other files

| File | Read at | Origin |
|---|---|---|
| `data_dir/idmap_update_token.txt` | `process/phases/reconcile.py:135`, `process/phases/merge.py:43`, every idmap (`storage/idmap/postgres.py:260` and others) | **Generated** by `lux new-token` and `lux initialize` |
| `artifacts_dir/getty_replacement_uris.json` (before artifacts, `data_dir/`): the replaced AAT, ULAN and TGN ids | compiled into `<indexes_dir>/artifacts/entity_judgments.lmdb`, which every mapper applies (`Mapper.apply_judgments`); until 2026-12 read by the reference manager, the Getty fetcher and the reidentifier | **Generated** by `lux artifact --type getty_replacement_uris` (`artifacts/getty.py`, docs/artifacts.md), into `artifacts_dir`. Called `replacements.json` (reference manager) and `getty_replacements.json` (fetcher) before 2026-11; neither name, nor `data_dir`, is read any more. |
| `data_dir/schema/*.json` | `process/validator.py:48` | **Fetched** by `lux initialize` (`cli/initialize.py:369`) from the Linked Art site |
| `data_dir/pending_deletes.jsonl` | `process/update_manager.py:20` | **Generated** by the harvesters (`process/base/harvester.py`) |
| `data_dir/google_sheet_id.txt`, `token.json`, `credentials.json` | `process/sheets.py` (`GoogleSheetImport`) | **Pre-built outside**: the Google API credentials. The sheet's id is `LUX_GOOGLE_SHEET_ID` in the `.env` since 2026-12-02; the file is read only without it, with a warning. With `LUX_GOOGLE_SERVICE_ACCOUNT` (a service account's key file, the sheet shared with it) neither `token.json` nor `credentials.json` is read. The OAuth files belong in `~/.lux` (`google-token.json`, `google-credentials.json`, since 2026-12-03): the ones in `data_dir` are read only when `~/.lux` has none, with a warning to move them, and a new token is always written to `~/.lux` |
| `lcsh/external_links.nt` (`externalLinksPath`, under `data_dir` else `dumps_dir`; the `.nt` or `.nt.zip`) | `sources/lc/loader.py` `read_external_links` (load time, lcsh and lcnaf) | **Downloaded** (2026-12-03): lcsh's `input_files` fetch `https://id.loc.gov/download/externallinks.nt.zip` to `<dumps_dir>/lcsh/external_links.nt.zip`, read in place. Missing: the records load without the links, with a warning (it used to stop the load). Each load worker reads only its own slice's links (the dump is sliced by identifier). |
| `temp_dir`: `assertions-<n>.tsv`, `metatypes-<n>.json`, `reference_uris.txt`, `wd_equivs_<n>.csv`, `viaf_equivs_<n>.csv`, `<source>_<kind>_<n>.tsv` | identify, metatypes, merge, `lux load-index` | **Generated**: files the phases hand to each other |

## Problems found

1. **`YulIndexLoader.update` only stores one heading.** In
   `sources/yale/library/index_loader.py:59` the `all_dicts = ...` and store
   lines sit outside the `for key ...` loop, so loading a headings file
   writes only the last key.
2. **`yuid_personname.lmdb` is keyed by YUID but built from a one-off LLM
   run.** If YUIDs change (an idmap rebuild, expiry), the parsed names
   silently stop matching. Its builder is connected to nothing, and it
   writes `bad-js-lines.jsonl` into the current directory.
3. **`getty_<prefix>_uris.json` is written but never read.** The Getty
   harvester writes it (`sources/getty/harvester.py:62`), and nothing reads it.
4. **viaf's `reconcileDumpPath` (`viaf/viaf-links.txt.gz`) is configured but
   unused.** `ViafIndexLoader` reads the temp CSVs instead.
5. **The disaster-recovery gap.** About 17 files are pre-built outside the
   pipeline, mostly mapper data. None can be rebuilt, and a fresh install
   runs without them, with no warning.

Fixed since the audit: the Getty replaced-ids file was in two copies
(`replacements.json`, `getty_replacements.json`); it is now one file,
`getty_replacement_uris.json`, read by both. It is now the first artifact
(docs/artifacts.md): `lux artifact --type getty_replacement_uris` makes it,
with a manifest entry saying when and from what, and `lux testinstall`
reports it when stale. Since 2026-12 it is a member of the entity judgments
store, which the mappers apply.

Two cheap improvements would close most of that gap:

* warn when an expected data file is missing, as a missing entity judgments
  store does;
* have `lux testinstall` list which of these files are present.
