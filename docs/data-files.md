# Files the pipeline reads outside Postgres

Every file a build reads that is neither in Postgres nor configuration, and
is not a source's own dump (`lux download` / `lux load` manage those).
Paths are relative to the configured directories: `data_dir`
(`<base>/files` in the live config), `artifacts_dir` (default
`<data_dir>/artifacts`), `indexes_dir` (`<base>/indexes`), `dumps_dir` and
`temp_dir`. Code references are to `lux_pipeline/`.

Each file has one of four origins:

* **Artifact**: made by `lux artifact` (a build's `artifacts` phase) from
  its configuration record, with a manifest entry saying when and how
  ([artifacts.md](artifacts.md)).
* **Generated**: another `lux` command or a step of the build writes it.
* **Fetched**: a `lux` command downloads it, ready-made, from elsewhere.
* **Pre-built outside**: nothing in the pipeline makes it. It exists only
  because someone made it by hand or with an LLM run, or copied it in. It
  cannot be rebuilt from the pipeline, and a backup is the only copy.

Hand-made data that cannot be made again and is small enough lives in the
codebase instead, as package data in a `data/` directory beside its reader
(`[tool.setuptools.package-data]` in `pyproject.toml`), read relative to
the module: `sources/yale/library/data/yul-wiki-recon.csv` (YUL nodes
matched to Wikidata by hand, the `yul_wiki_recon` pairs member),
`sources/getty/data/unidentified_people_ulan.csv`,
`getty_replacement_uris.json` and `aat_languages.csv` (Getty data copied in
because Getty's current SPARQL endpoint cannot give it).

## 1. Files read while mapping, merging and exporting

| File | Read by | Origin |
|---|---|---|
| `artifacts_dir/*`, `<indexes_dir>/artifacts/*.lmdb` | every mapper, through the compiled stores (`entity_judgments`, `record_fixes`, `rule_tables`, `pairs`) and the source indexes, read through `Config.artifact_path` / `Config.index_path` | **Artifact**. Which artifact makes which file, and what each reads, is in [artifacts.md](artifacts.md) |
| `data_dir/metatypes.json` | the final mapper (`sources/lux/final/mapper.py`, merge); `process/tasks/merge_task.py` warns when it is missing and the final mapper carries on without metatypes | **Generated** by `lux metatypes` and reconcile's final step |
| `indexes_dir/yuid_personname.lmdb` | the final mapper (`sources/lux/final/mapper.py`, merge), keyed by YUID; absent, the person-name labels are not applied | **Pre-built outside**: `LlmNameIndexLoader` (`sources/lux/final/index_loader.py`) builds it from a JSONL of LLM-parsed names, but no configuration or command uses that class |
| `data_dir/schema/*.json` | `process/validator.py` (`lux validate`, the web UI) | **Fetched** by `lux initialize` from the Linked Art site |
| `dumps_dir/lcsh/external_links.nt.zip` (`externalLinksPath`, under `data_dir` else `dumps_dir`; `.nt` or `.nt.zip`) | `sources/lc/loader.py` `read_external_links`, at load time for lcsh and lcnaf; each load worker reads only its own slice's links | **Fetched** by lcsh's `input_files` (`https://id.loc.gov/download/externallinks.nt.zip`), read in place. Missing: the records load without the links, with a warning |

## 2. Files the phases and commands keep

| File | Read by | Origin |
|---|---|---|
| `data_dir/idmap_update_token.txt` | reconcile, merge (`process/phases/merge.py` `read_update_token`), every idmap | **Generated** by `lux new-token` and `lux initialize` |
| `data_dir/changes/<source>.jsonl`, `changes/<source>.<label>.jsonl`, `changes/done/` | `lux update`, through `process/change_log.py` `ChangeLog` (`take`, `entries`, `done`) | **Generated** by `lux harvest` (`process/base/harvester.py`): the change log, one line a record stored or deleted (`create` / `update` / `delete`, identifier, uri, type, time). An update renames a source's file to `<source>.<label>.jsonl` before reading it and moves it to `done/` when finished |
| `temp_dir`: `assertions-<n>.tsv`, `metatypes-<n>.json`, `reference_uris.txt`, `<source>_<kind>_<n>.tsv` | identify, metatypes, merge (`process/work_files.py` `WorkFiles`) | **Generated**: files the phases hand to each other |
| `<indexes_dir>/artifacts/.rows/<index>/<load run>/` | `lux artifact` making a load-fed index (`wikidata.reconcile_id`, `viaf.reconcile_id`) | **Generated** by `lux load` for wikidata and VIAF, which write the index's rows as they read the dump ([artifacts.md](artifacts.md), "Source indexes"); kept, and backed up with the index |
| `data_dir/google_sheet_id.txt` | `process/sheets.py`, only when `LUX_GOOGLE_SHEET_ID` is not set in the `.env`, with a warning to move it | hand-made |
| `~/.lux/google-token.json`, `~/.lux/google-credentials.json` (or `LUX_GOOGLE_SERVICE_ACCOUNT`'s key file) | `process/sheets.py`, making the `google_sheets` artifact | the Google sign-in; each file must be its owner's alone (`check_private`). Files named `token.json` or `credentials.json` in `data_dir` are not read |

## 3. Files no longer read

Left in an older installation's directories, these are read by nothing.
Each can be archived outside the directory (keep the hand-made ones: they
cannot be made again cheaply); `lux testinstall` lists the old index files
with what to do before deleting each.

| File | What replaced it |
|---|---|
| `data_dir/type_overrides.json` | the `type_overrides` artifact (from Wikidata's and Getty's SPARQL endpoints), compiled into `entity_judgments` |
| `data_dir/replacements.json`, `getty_replacements.json` | the `getty_replacement_uris` artifact, compiled into `entity_judgments` |
| `data_dir/xpath_fixes.json` | the `google_sheets` artifact's `xpath_fixes.json` (the sheet's Fixes tab), compiled into `record_fixes` |
| `data_dir/stupid_table.json` | the sheet's Replacements tab (entity judgments through `google_sheets`) |
| `data_dir/parenthetical_places.json` | the `ParentheticalPlace` rule's table: `place_parentheticals` (generated), then the sheet's Parenthetical Places tab |
| `data_dir/periods_by_name.json` | the `periods_by_name` artifact (generated from the library's and LCSH's datacaches), the `PeriodComponents` rule's table |
| `data_dir/ils-exhs.csv`, `ils-objs.csv` | the `ils_ycba_links` artifact, downloaded from YCBA's S3 bucket, the `IdentifierLookup` rules' tables |
| `data_dir/macs.nt` | the `dnb_mappings` artifact (DNB's subject mappings, downloaded), a pairs member |
| `data_dir/yul-wiki-recon.csv` | package data, the `yul_wiki_recon` pairs member |
| `data_dir/unidentified_people_ulan.csv` | package data, the `unidentified_people_ulan` entity-judgments member |
| `data_dir/sameAs/matches-llm.csv` | the `ai_links` artifact (chai's `links` task), a pairs member ([ai-artifacts.md](ai-artifacts.md)) |
| `data_dir/differentFrom/*.csv` (`aat_`, `tgn_`, `ulan_different_from.csv`, `wikidata.csv`, `wikidata_differents.csv`, `quick_differents.csv`) | pairs members: `getty_differents` and `wikidata_differents` (SPARQL), the sheet's Different From tab |
| `data_dir/<source>_cycle_breaks.json` | nothing: a cycle that needs breaking is a `record_fixes` row |
| `data_dir/lib_okay_parts.json` | nothing |
| `data_dir/lib_enhance_places.json` | nothing: an LLM run (library place to Wikidata item, Wikipedia page, description; `experiments/gemini-places.py`) that no mapper reads |
| `data_dir/pending_deletes.jsonl` | the change log (`changes/`) |
| `indexes_dir/label_to_*.lmdb`, `id_to_*.lmdb` | the source index artifacts (`<source>.<index>.lmdb` in `<indexes_dir>/artifacts`); publish an old one as a stand-in with `lux artifact --type <source>.<index> --from-file <path>/data.mdb`, or make it again |
| `indexes_dir/global_equivs.lmdb`, `global_diffs.lmdb` | the `pairs` artifact (`<indexes_dir>/artifacts/pairs.lmdb`) |
| `indexes_dir/yul_headings.lmdb` | nothing: the library's Type records no longer include the precoordinated headings it was for |
| `data_dir/all_aats.csv`, `all_ulans.csv`, `works-wiki-recon-old.csv`, `place-cycle-fixes.jsonl`, `results.jsonl.copy`, `populate-timestamps.txt` | nothing in the pipeline (`populate-timestamps.txt` is the root `populate-timestamps.py`'s) |
