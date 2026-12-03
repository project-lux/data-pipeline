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
| `<source>_cycle_breaks.json` for aat, bne, bnf, dnb, geonames, lcnaf, lcsh, tgn, wikidata, wof (the source's `cycleBreakPath`, which `path_types` resolves under `data_dir`) | `process/base/mapper.py:121` | **Pre-built outside**: no writer |
| `metatypes.json` | `sources/lux/final/mapper.py:32` (merge); checked by `process/tasks/merge_task.py:119` | **Generated** by `lux metatypes` and reconcile's final step (`process/reference_manager.py:143`) |
| `periods_by_name.json` | `sources/lc/mapper.py` (`LcshMapper`) | **Pre-built outside**: made by hand, and not good. To be generated with an AI model (docs/artifacts.md) |
| `parenthetical_places.json` | `sources/lc/mapper.py` (`LcnafMapper`), `sources/yale/library/mapper.py` | **Pre-built outside**: made by hand. To be generated with an AI model (docs/artifacts.md) |
| `stupid_table.json` | `sources/yale/library/mapper.py:51` | **Pre-built outside** |
| `ils-exhs.csv`, `ils-objs.csv` | `sources/yale/library/mapper.py` | **Pre-built outside**: from YCBA, out of date. To be downloaded from a stable S3 location YCBA has been asked for |
| `lib_okay_parts.json` | `sources/yale/library/mapper.py:77` | **Pre-built outside** |
| `lib_enhance_places.json` | not read since 2026-12-02 (the library mapper read it until then) | **Pre-built outside**, from an LLM run (`experiments/gemini-places.py`). To be made again as an artifact. |
| `macs.nt` | `sources/dnb/mapper.py:26` | **Pre-built outside**: downloaded by hand from DNB (`checkDataUpdates.py` only checks the URL) |
| `unidentified_people_ulan.csv` | `sources/getty/fetcher.py:33` | **Pre-built outside** |
| `indexes_dir/yuid_personname.lmdb` | `sources/lux/final/mapper.py:39` (merge) | **Pre-built outside**. `LlmNameIndexLoader` (`sources/lux/final/index_loader.py:16`) builds it from a JSONL of LLM-parsed names, but no config or command uses that class. The LMDB is keyed by YUID. |

## 2. Indexes for reconciliation

LMDB stores in `indexes_dir`, read through `TabLmdb`.

| Index | Read at | Origin |
|---|---|---|
| `label_to_aat.lmdb`, `label_to_ulan.lmdb` | `process/base/reconciler.py:245` (opened on first use) | **Generated** by `lux load-index` with `LmdbIndexLoader`, from the source's datacache (`process/base/index_loader.py`) |
| `label_to_lcsh.lmdb` / `id_to_lcsh.lmdb`, `label_to_lcnaf.lmdb` / `id_to_lcnaf.lmdb` | same | **Generated** by `lux load-index` (`sources/lc/index_loader.py`) from the datacache |
| `id_to_wikidata.lmdb` | same | **Generated**. `lux load` for wikidata writes `temp_dir/wd_equivs_<n>.csv` (`sources/wikidata/loader.py:68`), and `WdFileIndexLoader` turns them into the index (`sources/wikidata/index_loader.py:24`). |
| `id_to_viaf.lmdb` | same | **Generated** the same way: `temp_dir/viaf_equivs_<n>.csv` (`sources/oclc/loader.py:29`), then `ViafIndexLoader` |
| `global_equivs.lmdb` (merged, `reconcile_id`) | `sources/lux/final/reconciler.py` (`GlobalReconciler`) | **Generated** by `GlobalIndexLoader.load`, from the CSVs in `data_dir/sameAs/`. `google.csv` comes from `lux sheets` (the `google_sheets` artifact, in `artifacts_dir/sameAs/` since 2026-12-02), which loads it and every CSV in the directory (since 2026-12-02; before, only `google.csv`, the others by the root `load-csv-map2.py --all`). The others are **pre-built outside**: `yul-wiki-recon.csv` (library node to Wikidata, a reconciliation run's output; the library mapper read it from `data_dir` until 2026-12), `matches-llm.csv`. |
| `global_diffs.lmdb` (merged, `differents`) | `sources/lux/final/reconciler.py:21`; identify (`process/identity_resolver.py:295`) | **Generated** from `data_dir/differentFrom/`. `google.csv` comes from `lux sheets` (the `google_sheets` artifact, in `artifacts_dir/differentFrom/`) and `wikidata.csv` from `lux build-differents --load`. `lux sheets` loads every CSV in the directory. Other CSVs are **pre-built outside**, as with sameAs; the origin of `aat_`, `tgn_` and `ulan_different_from.csv` is unknown. |
| `yul_headings.lmdb` (ils `headingsPath`) | `sources/yale/library/mapper.py:155`, via `YulIndexLoader.load_index` | **Pre-built outside**. `experiments/create_precoordinated_headings.py` writes `precoordinated_headings.json` from the ils datacache, then `YulIndexLoader.update(file)` loads it. No command or build step runs either part. |

## 3. Other files

| File | Read at | Origin |
|---|---|---|
| `data_dir/idmap_update_token.txt` | `process/phases/reconcile.py:135`, `process/phases/merge.py:43`, every idmap (`storage/idmap/postgres.py:260` and others) | **Generated** by `lux new-token` and `lux initialize` |
| `artifacts_dir/getty_replacement_uris.json` (before artifacts, `data_dir/`): the replaced AAT, ULAN and TGN ids | compiled into `<indexes_dir>/artifacts/entity_judgments.lmdb`, which every mapper applies (`Mapper.apply_judgments`); until 2026-12 read by the reference manager, the Getty fetcher and the reidentifier | **Generated** by `lux artifact --type getty_replacement_uris` (`artifacts/getty.py`, docs/artifacts.md), into `artifacts_dir`. Called `replacements.json` (reference manager) and `getty_replacements.json` (fetcher) before 2026-11; neither name, nor `data_dir`, is read any more. |
| `data_dir/schema/*.json` | `process/validator.py:48` | **Fetched** by `lux initialize` (`cli/initialize.py:369`) from the Linked Art site |
| `data_dir/pending_deletes.jsonl` | `process/update_manager.py:20` | **Generated** by the harvesters (`process/base/harvester.py`) |
| `data_dir/google_sheet_id.txt`, `token.json`, `credentials.json` | `process/sheets.py` (`GoogleSheetImport`) | **Pre-built outside**: the Google API credentials. The sheet's id is `LUX_GOOGLE_SHEET_ID` in the `.env` since 2026-12-02; the file is read only without it, with a warning |
| `data_dir/lcsh/external_links.nt` (`externalLinksPath`) | `sources/lc/loader.py:15` (load time) | **Pre-built outside**: downloaded by hand from id.loc.gov. The live config does not fetch it. |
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
