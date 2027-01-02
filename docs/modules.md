# Module reference

What each module holds, how it behaves, and why where that is not obvious. It
is for looking up: find the section of the module being changed
(`grep -n '^## ' docs/modules.md`) and read that. [codebase.md](codebase.md) is
the tour, and a command's options are in [cli.md](cli.md). A change that makes
a section wrong corrects it in the same PR.

## `progress.py`

`null_progress`, `StatusWriter`, `read_status`, `Sliced`, `PARENT_RUN_ENV` and `estimated_records` (a progress total).
The one reader of a run's files: a `Run` is a run's directory, each file's path
(`status_path`, `log_path`, `timing_path`, ...; `log_path()` is the driver's), its `record()` and its
workers' `progress()` (`RunProgress`: every worker's status and the totals, which `BuildView` renders);
`describe()` reads all of it once (`RunDescription`: `state`, by `Run.state_of`, `current_step`);
`Runs(log_dir)` (`Runs.of(cfgs)`) finds them (`describe`, `records`, `unfinished_workers`, `drivers`);
`LogTailer`. The run record `<prefix>/run.json` (`RunRecord`) is written by the driver, never a worker.
The life of a run is methods of these: `Runs.default_prefix(command)` / `free_prefix(command, taken)`
(a new run's directory, `-2`, `-3`... while one is there); `Runs.refuse_while_building(command,
force)` (the build guard every command that changes what a build reads calls; `DRIVER_COMMANDS`,
`NOT_BUILDS`) and `refuse_while_downloading(sources, command, force)` (`lux load`); `RunRecord.for_command(prefix, args,
**fields)` (argv as typed, the parent from `LUX_PARENT_RUN`, `extra_from_env`: `LUX_RUN_EXTRA`),
`finish_from(exc)` (exit 0, 1, 130 or a `SystemExit`'s code, `exit_code`; the worker count from the
status files; never raises); `Run.finish_unfinished(exit, error)` (whoever started a run detached
finishing a record its driver did not)

## `runtime.py`

`get_configs()` (cached per process; `LUX_BASEPATH` from the environment, then `./.env`, then
`~/.lux/.env`, no upward search (`get_basepath`, over `EnvFile.found`); the global `--env NAME|FILE|DIR`
(`use_env`, over `EnvFile.named`: a bare name is only `~/.lux/NAME.env`, a path with a `/` a file or
`DIR/.env`) overrides all of them and sets `LUX_ENV_FILE`; it drops the shell's machine settings
first); a `.env` sets only `LUX_` variables and one another user owns or can write is not read
(`environment.py`); a `.env` whose `LUX_BASEPATH` differs from the one in effect gives no machine
settings (`machine_variables`), `reset_configs()`, `configure_logging()`

## `environment.py`

The one reader of an installation's `.env`: `EnvFile(path)`, there or not, and `EnvHome`, `~/.lux`
(each installation's `<name>.env`, the first one's `default.env` with `.env` a symlink to it).
`EnvFile.paths()` is where `lux` looks, in order (`./.env`, `~/.lux/.env`), `found()` those that
exist, `named(value)` the file `--env` names (`FileNotFoundError` saying what was tried).
`problem()` is why a file must not be read: another user owns it, or others can write it (`chmod
go-w`); `runtime` checks it before reading one. `warning()` is why a file that is read should be
made private: others can read it and it sets a secret (a variable ending `SECRET_SUFFIXES`:
`PASSWORD`, `TOKEN`, `DSN`), logged once per file by `runtime.warn_readable` (warned, not refused,
until the build servers' files are checked). `values` is its `LUX_` variables (`PREFIX`), any
other ignored with a warning once per file (a `PYTHONPATH` in a `.env` someone else left in the
current directory would otherwise reach every worker); `basepath` its `LUX_BASEPATH`, read the same
way. `write`/`set` keep it mode 0600 (`MODE`; it may hold `LUX_PG_PASSWORD`); `set` writes each
value so `values` (python-dotenv) reads it back as it was (`quote`: single-quoted when not plain),
and refuses (ValueError, file untouched) a line break (any character `str.splitlines` breaks at,
`\u2028` and `\x0b` too: `set` reads the file so) or `${`, which python-dotenv cannot hold
(it expands `${...}` quoted or not). The file is UTF-8 whatever the locale; `use()` makes this
process read its machine settings and no others (`lux initialize`). It imports nothing from `cli/`.

## `log.py`

the shared `logger`; `warn_once` (the one record of what this process has already warned about);
`timing_logger` (`send_timing_to`) and `LoopProgress`; the event logs: frequent
problems each in its own file, not the run's log. `event(kind, message, level=, **fields)` for
`EVENT_KINDS`: `dates` (`mapper_utils.make_datetime`, memoised as `_make_datetime_cached` with its
problems so every call reports them; `walk_for_timespan`; `validate_timespans`, a class with no
timespan paths: ``no_timespan_paths``), `diffs` (identify's refused links,
`refused_link`; `process/reconciler.py`: a reconciler's prediction refused by different-from,
`blocked`, and two equivalents already different, `both_equivalent`; `Mapper.trash_different_from`,
`own_id`; each with the pair's `origin` from the pairs store, `PairsStore.origin_text` /
`GlobalReconciler.diff_origin`), `merges` (`merger.py`'s property failures, merge.py's final
transform raising or returning None and references that cannot be built), `identity` (a record merge
cannot place: no YUID, `idmap_gap`, a YUID with no members, `not_reidentified`, `cluster_escape`,
`oversized_cluster`; `reidentifier.py`, merge.py, `merger.py`), `maps` (a record or part dropped
while mapping: `Acquirer.acquire`'s mapper exception with `at` file:line, `do_post_map`'s schema
errors as one event a record, the merged mapper's `no_names` and `image_license`, links and XML a
source mapper could not build), `exports` (the MarkLogic or QLever mapper failing on a record,
`failure: record`, or a field, `field`; both mappers' `transform` name the record). In a run each
worker writes `<prefix>/errors/<kind>-w<n>.jsonl` (the driver `<kind>-driver.jsonl`;
`send_events_to` from `attach_worker_log_handler` / `send_driver_log_to`, `logs_state` /
`restore_logs` for these and the timing) and logs one count a kind at the end (`event_summary`, in
`_run_worker` and `_entry.run`); with no prefix an event is a plain log line as before. Each line
names the record worked on (`about_record` on `Acquirer.acquire`, `Reconciler.reconcile`,
`MergeHandler.merge`, `RecordMerger.merge`, `Cleaner.transform`; a context variable, so no loop is
edited)

A new kind is a key in `EVENT_KINDS`, a paragraph in `log.py`'s docstring and here. In
`process/phases/` a `logger.x(...)` becomes an `event(...)` by that one line and nothing else in the
loop. `tests/test_events.py` is the model for a test: call the code with a record of the failing shape
under a run prefix and read the JSONL line.

## `config.py`

`split_uri` takes a source's `matches` entry only where a URI's host starts (`match_at_start`,
`MATCH_PREFIX`: a scheme, slashes, whole host labels; never inside a path), a namespace around
another source's URI (double wrapping) names nothing, and `fix_identifier` refuses control
characters (`CONTROL_CHARS`; `AssertionLog.write_record` refuses them too): data from outside
cannot name another source's records or split the assertion files. A machine's settings are `LUX_*`
variables (the table `config_schema.SETTINGS`, a `Setting` each: its key, variable, default and
whether it is a directory, a number or required; `Config.settle_settings` gives each its default
and puts a relative directory under `base_dir`, in the table's order: the `*_dir`s, `LUX_MAX_WORKERS`, `LUX_IDMAP_NAME`, `LUX_MACHINE_ALIAS`
(`machine_alias`, checked by its `Setting.problem`: an upload's `{machine}`, backups under
`s3://yale-lux-data/backup/<alias>/`; `lux initialize` asks for it, the host name suggested
(`initialize.suggest_machine_alias`), `--machine-alias`; testinstall's *machine alias* check fails
when an upload needs it and it is unset), `LUX_REFGRAPH_DIR` / `LUX_REFGRAPH_URL` (`refgraph_dir`,
default `<indexes_dir>/refgraph`; `refgraph_url`, default `http://localhost:7019`), `LUX_AWS_PROFILE`
(`aws_profile`: the `~/.aws` profile every S3 read and write uses, `Transfer.for_configs` /
`transfer_for(dest, cfgs)` / `S3Transfer(profile=)`; named explicitly, it wins over `AWS_*`
variables in the environment; unset, boto3's chain; writing logs the credentials' source);
`POSTGRES_SETTINGS`: `LUX_PG_*` over a copy of `defaults["cache"]`; each value stripped except
`LUX_PG_PASSWORD`'s, a `SECRET_KEYS` one), from the `.env` (`env.template`),
winning over the system record, which wins over the code's defaults; `base_dir`, `data_dir`,
`exports_dir` must be set by one (`required` in the table); `Config.settings_from_env` says which came
from where; pipeline-configs' system record has no directories, `lux initialize` writes them to the
`.env` (`ENV_LAYOUT`), which is `~/.lux/default.env` with `~/.lux/.env` a symlink to it on a
machine's first install, `~/.lux/<dir name>.env` after, `<dir>/.env` with `--no-home-dotenv`
(`initialize.Installation.choose_env_file`; a rerun reuses its file), each mode 0600 (`environment.py`:
`EnvFile`, one .env read and changed; `EnvHome`, `~/.lux`) with
`LUX_GOOGLE_SHEET_ID=` to fill in; tests run with none set and no `.env` but their own
(`conftest._no_machine_settings`). This machine's changes to records are local overrides
(`LocalOverrides`, `LUX_LOCAL_CONFIG`, `lux initialize` makes `<dir>/local`): `<key>.json` a JSON
merge patch (`process/utils/merge_patch.py`: `merge_patch`, RFC 7386; `patch_between` makes one) over that record in whichever
store, `@<type>.json` over every record of a type, `null` removes a key or (the whole file) the
record (`local_removed`); a record with `"disabled": true` (`config_schema.DISABLEABLE`: sources, maps, stores,
artifacts, rules) is read but not filed, treated as not there (`Config.disabled`,
`record_origins[key]["disabled"]`, `lux config list` marks it), applied as each record is read
(`handle_config_record`; the system record's before `process_base`, the .env still winning);
`record_origins[key]["local"]` names the files; `lux initialize` never writes a checkout's files,
only these (`initialize.Installation.change_record`), and `lux config set|unset --local`, `revert`, `show
--effective` (`config_store.ConfigRecords.effective`, `change_local`, `local_problems`; `change_local` refuses a
key failing `KEY_RE` or an `@<type>` not in `config_schema.RECORD_TYPES`, and `LocalOverrides.write` one
with a path separator, so an override file is always in the directory). `importObject` (`process/utils/objects.py`; a class by
its dotted path, with or without the leading `lux_pipeline.`; a path from before the package was
renamed names no module: nothing rewrites it); `resolve_object` is the same resolution as data,
`(object, error)`, no logging or raising, for checks; both look a path up inside the package first,
and import one outside it only when its top-level name is in `roots`, the system record's optional
`extension_roots` (`roots_of(cfgs)`, `Config.extension_roots`; default none), refusing it otherwise
without importing it (a list; a string gives none): `Config`, the classes holding a configuration
and the record helpers (`rule_class`, `uploader_class`, `indexes.source_loader_class` / `load_fed` /
`loader_class`, `AiResults.processor_class`, `extra_keys` and `part_problems`, the processor's checks
`ArtifactCheck` runs with them, `ArtifactRecord(data, roots)`) all take them, so a
listed root works wherever a `*Class` path is read (a test checks every call passes them); only the
web (being rethought) resolves inside the package only;
`Config` reading `system`/`base` and `default` records; `max_workers`, `temp_dir`, `indexes_dir`;
optional `nt_dir`, `distribution_dir` (both fall back to `exports_dir`), `backup_dir`;
`record_origins` (each record's file and sub-config store) and `base_record_key`; a source's or
map's `name` (and a map's `tableName`) that Postgres cannot use unquoted stops loading
(`config_schema.StoreName.problem`: `[a-z_][a-z0-9_]*`, at most 40), and so does one key used by records of two
kinds in different stores (`check_key_clash`, `RecordType.kind_of`: a source and an artifact `aat`; a later
store may replace a record only with one of the same kind, a source with any source type); `lux
config list --disabled` / `--type T`

### A source's indexes

`config_schema.INDEXES` is the table of the reconciliation indexes a source
may name in its `indexes` block: an `Index` each (`reconcile_label`,
`reconcile_id`), with the short word `lux list` and `lux counts` print for
it (`label`: `name`, `id`; `LazyIndexes` knows its two indexes by the same
words). `Index.entries(cfg)` is a source record's block, the table's names
only; `index.artifact_name(source)` is `<source>.<index>`;
`index.record(cfg, entry)` is the artifact record
`Config.derive_index_artifacts` files (`Index.ENTRY_KEYS`: an entry's keys
and defaults; `Index.BASIS_KEYS`: the source's keys that make the index
stale). `Index.of(name)` is the index of a name from outside (a file's name,
`--index`): one the table does not have is its own label.

### Record types

`config_schema.RECORDS` is the table of the `type`s a record may have, a
`RecordType` each: `filed` (the `Config` dict its records are kept in:
`internal`, `map_stores`, `artifacts`, ...; a map `by_name`), `source`,
`disableable` and `tables` (its name starts Postgres tables, so
`StoreName.problem` must pass). `Config.handle_config_record` and `forget`
file and drop a record by its row; `RECORD_TYPES`, `SOURCE_TYPES` and
`DISABLEABLE` are read off it. The records there is one of (base, caches, a
default, globals) have no `filed`: `Config` places them itself. A new type
is a row here, its catalogue in `KEYS` and, if it has checks of its own, a
class in `config_checks.CHECKS`.

### A source's components

`config_schema.COMPONENTS` is the one statement of what a source is built
from: a `Component` per part, in build order (datacache, fetcher,
reconciler, indexLoader, harvester, recordcache, mapper, loader, downloader,
acquirer, tester), with its default class (one path, or one per source type)
and what is particular to it. It lives in `config_schema.py` because
`config.py` imports that module; the catalogue's class keys, and so the web
UI and the templates, take their defaults from it.

`Config.instantiate(name, group)` loops over it into the source's
configuration. `Config.component_path(cfg, name)` and
`component_class(cfg, name)` say what a source would use without building
anything (`class_fix_identifier`); `build_component(cfg, name)` builds one
part and does not store it (`ArtifactCache.datacache`). The rules a row
carries, each relied on:

- `cache`: the two caches are given the configuration over the cache
  defaults (a copy), the rest the configuration itself.
- `needs="fetch"`: no fetcher, and no `fetcher` key at all, when `fetch` is
  null or absent (an empty string still builds one). `after`: a fetcher is
  given its network map (`give_networkmap`) before the next part is built.
- `types`: a results record has no harvester whatever it names; an internal
  source defaults to `ASHarvester`, an external one has one only if named.
- `required_for`: null is refused for a datacache, and for the recordcache
  of an internal or external source (a results record may have none).
- Any other class set to null is no component (`None`).

A new component is a row; a new default is an edit to a row. Maps
(`instantiate_map`) and configuration stores (`instantiate_config`) are not
in the table.

## `config_store.py`, `config_checks.py`, `config_schema.py`, `cli/config.py`

Configuration records read, checked and written in the caches they came from.
`FsCache` (`storage/cache/filesystem.py`) does the generic part for any directory of JSON records:
`json_format` (`compact`, `normalized` = 2-space with `/` unescaped, or ujson.dumps parameters; no
key = ujson defaults, as data caches), `json_schema` (object or file;
`AbstractCache.schema_validator` / `record_problems`; `set` logs problems and writes anyway), and
`path`, `text`, `read` (strict), `validate`, `check` (`text_problems`: not JSON, a key twice),
`diff`, `write` / `write_text` / `create` (refuse errors with `error_class`, `RecordError`; problems
starting `warning:` do not block), `delete` (returns the path). `config_store.ConfigCache(FsCache)`
is every configuration directory and sub-config store (`Config` uses it when a `config` record names
plain FsCache or no class): normalized and `config_schema.json_schema()` (the catalogue as JSON
Schema, `config_schema.validator`) by default, `ConfigError`, catalogue wording, then the record's
own checks and what the other records say: a map or store name another record has, a new key free
in every store, a record shadowing one in an earlier store (warning). The checks a schema cannot
make are `config_checks.py`: `check_for(key, data, cfgs).problems()` is a `RecordCheck` (every
`*Class` importable, under `cfgs`' `extension_roots`: a path outside the package and those roots is
an error found without importing it; `SystemCheck` wants each root a bare package name, and a list) or its subclass for the type: `SourceCheck` (name
= key, indexes resolve, `wikidata_property` agreeing with the wikidata source's lists
(`wikidata_problems`, warnings: `sources/wikidata/base.py` `PREF_MAP`, its inverse
`NAMESPACE_PREFIXES` the reconciler looks equivalents up by, `EQUIVALENT_URIS` / `property_uri` the
mapper's equivalent URIs), and the first `matches` entry found in the namespace ending where the
namespace does (and none inside its path: `split_uri` never matches there) (`matches_problems`: one
that stops short leaves the rest in every identifier, so `canonicalize` writes references as
`…//x` that never meet the records; a warning when the mapper has its own `fix_identifier`)),
`ArtifactCheck`, `RuleCheck`, `UploadCheck` (each ends with the named class's own
`record_problems`), `MapCheck`, `SystemCheck`, `GlobalsCheck`. A new type of record adds its class
to `CHECKS`. Every type warns of a `fetch`, `remoteDumpFile` or `input_files` url over plain
http (`RecordCheck.url_problems`). `ConfigRecords(cfgs)` finds records across the stores: `stores`, `cache`, `find` (the
cache the record Config uses is in), `locations`, `rows`, `unknown` (a derived index's name says which source's `indexes` block
it comes from); `derived_from` / `derived_record` are a source's index as a record (`lux config show
aat.reconcile_label`, `--effective` from the source as read here; `check` on the name checks the
source); `Config.subconfig_order` is the reading order; `redact(text)` shows the value of every key in
`config_schema.SECRET_KEYS` (`password`) as `"***"`, in `lux config show` and every diff `lux config`
prints (display only: the file, `edit` and what Config loads keep it), whatever the value's type
(a number, a list, null and `""` excepted), and check messages word a secret's problem without its
value; a `"***"` given back (`show > file`) is refused by `ConfigCache.validate` (`new`, `set`), and
`diff --file` takes it as the stored value (`with_stored_secrets`); `lux initialize` writes the
Postgres password to the installation's `.env` (`LUX_PG_PASSWORD`) before taking it out of the cache
defaults record (on any run that finds one there), never the other way, and takes the samples'
`PASSWORD` placeholder out of it. `config_schema` lists every key in use with
its reader. `lux config list|show|check|set|unset|edit|diff|new|delete`, configuration read not
instantiated; writes refuse while a build runs (`--force`)

## `cli/_entry.py`, `_handler.py`, `help.py`

`lux` dispatcher, `BaseHandler` / `CommandHandler` (`needs_configs`, `resolve_sources`,
`make_manager`, `make_view`). The facts about a command are class attributes of its handler, never
tables keyed by its name: `needs_configs`, `needs_installation` (False: initialize, testinstall,
help run before an installation exists; `--background` starts them without a configuration),
`uses_prefix`, `own_record`, `always_a_run`, and what `_introspect` reports: `group` and `position`
(its place in the group's listing), `runnable`, `confirms` with `confirm_unless(values)` /
`confirm_reason(values)`, `hidden` (its own options a form never shows: `lux update`'s `--step`, the
`--work-dir` it gives its steps); `guarded = True` (identify, metatypes, write-refs, new-token,
portal, backup) makes `BaseHandler.process` call `Runs.refuse_while_building` as soon as the options
parse, and `add_all_args` (what every parser of a command is built with) adds `--force` unless the
command has its own; a command that refuses only on some paths or after other checks (restore,
pg-maintain, config, artifact, upload, refgraph, build, update) calls the guard itself.
`read_configs()` is the given configuration or, for `needs_configs = False`, the one read
uninstantiated and kept. `help.global_options()` (the global options in `lux help` and every
`--help`) is generated from `_entry.build_parser`. Given `--prefix`, every command logs this process's `lux_pipeline`
records to `<prefix>/driver.log` (`log.send_driver_log_to`, the workers' line format;
`CommandHandler.process` attaches it for a defaulted prefix) and a command with no record of its own
(`own_record = False`: the one-shot `BaseHandler`s) gets `<prefix>/run.json` from
`_entry.start_record` (`RunRecord.for_command`), finished on the way out (`RunRecord.finish_from`), once its options parse (`BaseHandler.parse_args`
into a copy: a mistake exits 2 with no record, which `--background`'s wait relies on);
`uses_prefix = False` (watch, serve, help) opts out.
The null engine's `_run_worker` puts the driver's handlers back after the worker. The global
`--background` / `-b` (`cli/_background.py`) starts the same command line, less the flag, plus
`--no-ui --prefix P`, through `_handler.start_detached` (new session, stdin `/dev/null`, output
appended to `P/stdout.log`; the web runner starts runs with it too), writes a provisional
`P/run.json` with the child's pid (`"provisional": true`, replaced by the child's own record), waits
up to 15 s for that record or the child's exit (a failure at once is reported with the child's
status) and returns; one `--my-worker` slice writes `P/w<n>.out` and no record; the child has
`LUX_BACKGROUND_CHILD` set and never backgrounds again. Every child `lux` (a build's steps,
`--background`, the web runner) is `_handler.lux_argv()`: `python -P -m lux_pipeline.cli._entry`, so
its `sys.path` never starts with the current directory (Python 3.11+)

## `cli/_view.py`, `watch.py`

`BuildView` and `lux watch`. The view tails the driver's `driver.log` beside the workers' (lines
prefixed `driver`), grows a row when a worker's status file appears (start it with 0 workers), and
is over when the run's record says so (`Run.state_of`), not when the workers are: reconcile's identify
/ metatypes / write-refs tail stays on screen. `lux watch <build prefix>` follows a `lux build` step
by step (`watch_build`: each step's prefix from the record's `steps`, `RunDescription.current_step`);
`--latest` hands a phase of a running build over to the build. `uses_prefix = False`: `--prefix` is
the run to watch

## `cli/counts.py`, `testinstall.py`, `list.py`

Each prints from data a page can show too: `counts.counts_data` (a section per
kind, None when not asked for), `testinstall.CommandHandler.run_checks(args, out, stop_on_fail,
cfgs)` (`[{label, state, detail, required}]`; without stopping, a check whose prerequisite failed
says so instead of running), `list.source_rows` / `map_rows` / `index_rows`

testinstall's *postgres reachable* is `PostgresServer.of(cfgs).probe()` (`storage/postgres/server.py`),
its *configuration directory* `initialize.base_record_path`, the base record initialize reads; its
`DIR_KEYS` are `config_schema.SETTINGS`' directories less the four the command that first writes
there makes (`MADE_WHEN_FIRST_WRITTEN`: `backup_dir`, `distribution_dir`, `artifacts_dir`,
`refgraph_dir`). `lux initialize` (`cli/initialize.py`) is `Installation(root, prompter).run(args)`:
the installation's state (`basepath`, `base`, `checkout` and its `wiring`, `env`, `env_name`, `local`,
`cfgs`, `problems`) and a method per step; `record_file` reads the files, local overrides applied
before the predicate, not `ConfigRecords` (which files the last record of a key, not the first). It
makes every directory setting the base record or the `.env` sets, and the local override directory
(`DIR_KEYS`). Its questions go through a `Prompter(assume=None)` (`yes`, `no_by_default`, `name`,
`at_keyboard`; tests pass one that types). The second `Config` in `setup_database` is built after
it writes the database's name and the idmap's store, which the idmap must be built from

## `records.py`, `cli/show.py`

`resolve` any reference (URI, `##qua` key, curie, YUID, or identifier + source;
works on an unbuilt configuration) and `Journey(cfgs, ref).look()` follows it through datacache, recordcache, identity
(`get_cluster`), merged and marklogic, trying every key form the pipeline
writes; `mapped=True` maps the stored raw record without fetching or storing; a stage that fails is a
note (`noting`), never an error; a new stage is a method, called in `look`; `instantiate_source`
builds a source once (`Config.instantiate` rebuilds every call); a sample of keys is the cache's
(`AbstractCache.sample`), `metadata`, `validate`. `lux show REF
[--cache STAGE] [--map] [--validate] [--raw]`, `lux show --sample SOURCE`. `cli/viz.graph_data` is
`lux viz`'s graph as data

## `web/`, `cli/serve.py`

`lux serve` (`.[web]` extra: FastAPI, uvicorn, Jinja2; imported only by `web/` and
inside `serve.process`). `web/app.py` `create_app(settings)`; `AREAS` lists each area as
`web/api/<area>.py` (data functions + JSON under `/api/<area>`) and `web/routers/<area>.py` (pages
via `app.page()`, `NAV`); `redirect_with` / `flash` for a message after a POST (kept in the server).
Areas: dashboard, counts / timing / maintenance (shaped from `cli/counts`,
`process/utils/timing_report`, `storage/postgres/pg_tune` and each cache's `bloat()`, which also
says whether a rewrite is worth it (`PooledCache.REWRITE_FREE` / `REWRITE_DEAD`, the rule `lux
pg-maintain --bloat` reads too); counts and
bloat stream rows over SSE on request via `static/streamtable.js`; other directories only inside the
installation, `security.under`), records (`/records/show?q=<any reference>[&source=]` from
`records.Journey`; mapping via `AppState.build_all`, never `instantiate_all`), runs
(`web/api/runs.py` run_data / log_data / run_events from `progress.Run`, `LogTailer`; a URL
names a run by its prefix relative to `log_dir`; `/log` returns file offsets the `/events?offsets=`
stream continues from (the driver's log is worker `driver`); a `lux build`'s page shows the step it
is on (`run_data["current"]`, `RunDescription.current_step`) with that step's log tagged by phase, and its
stream sends `phase` when the step changes and the step's lines in `log` (`?child=&child_offsets=`
continue the step the page rendered); test streams with `tests/web_client.LiveServer`, a real
uvicorn server, since `TestClient` holds a stream until it ends), config (Fields form saved
with `ConfigCache.write`, JSON tab with `write_text`; actions at `/config/_new`,
`/config/_reload`), health, commands (`web/runner.py` `Runner` starts `python -m
lux_pipeline.cli._entry <cmd> ... --no-ui --prefix P` in its own session, output in `P/stdout.log`,
a provisional `P/run.json` at once; `LUX_RUN_EXTRA` (JSON, `RunRecord.extra_from_env`) puts `web`/`stdout`
into the driver's record, `lux build` drops it for its phases; a reaper thread finishes records the
process left unfinished (`Run.finish_unfinished`; cancel: exit -15, read as interrupted); `cancel` signals the process group,
web runs only; `adopt` after a restart; the build guard per `Runs.refuse_while_building` (never for a
download, `progress.NOT_BUILDS`, which is not one of the phases run one at a time either); forms from
`_introspect.CommandSpec.shown_options()`, read by `api/commands.form_values` for
preview, start and prefill; "run again" via `CommandSpec.values(argv)`; `/commands/build` with
phase boxes and `lux build --dry-run` steps), artifacts (`web/api/artifacts.py` `artifacts_data` /
`artifact_data` from `ArtifactCache.status` / `stale`, each request its own `ArtifactCache`, closed;
`cannot_make` per row; `check_files` one at a time; *Make it again* / *Make every stale* start `lux
artifact --type NAME|--stale` through the runner, `guarded`), graph (`/graph?a=&b=`, `lux
viz`'s `records.identity_graph` after `AppState.build_all`, one replay at a time under
`api/graph.REPLAY_LOCK` with the source reconcilers' debug settings put back, seeded spring layout
to SVG, 120 s timeout), actions (`/actions`, `web_actions.log`). `web/state.py` `AppState`: its own
`Config` (not `runtime`'s; never instantiated whole), `source()` via `records.instantiate_source`,
`idmap()` with the memory cache off, `reset()`, the last health run. CSRF and the token are app-wide
dependencies; middlewares refuse, with no token, any `Host` but loopback (`security.host_allowed`:
DNS rebinding) and, always, anything another site's page loads or posts
(`security.embedded_elsewhere`, from `Sec-Fetch-Site`); a GET that starts work calls
`security.from_this_server`, which refuses even a link from another site (a page with a link to run
it from here); command names from the web go through `_introspect.CommandSpec.listed` (no dotted
extensions); no `/api/docs` (`web/security.py`; `/login` sets the token cookie, `OPEN_PATHS` /
`OPEN_PREFIXES` need none, `SECURITY_HEADERS` on every response (CSP `default-src 'self'`), `under`
for paths from URLs). Every change or start is a line in `<log_dir>/web_actions.log`
(`web/actions.record`, shown at `/actions`); slow reports run one at a time (`AppState.claim` /
`only_one`: counts, bloat). Templates in `web/templates`, one stylesheet and ES modules in
`web/static`, no inline scripts or styles (bars are `<progress>`). Tests:
`tests/web_client.make_client` over the test installation (`tests/webui_fixtures.py`). `docs/web.md`

## `cli/_introspect.py`

Every command and its options as data from the real parsers. `CommandSpec`: `of(name)`,
`listed(name)` (a name from outside: only what `lux help` lists), `all()`; `argv(values)` (form values
to a command line: coerced, positionals first, choices / required checked, `my_worker` refused),
`values(argv)` (the way back), `shown_options()` (minus `hidden(name)`: `HIDDEN`, the global options the
runner sets, and the handler's own), `confirm_reason(values)` (the handler's: the commands that delete
or rewrite what a build depends on). Its `options` are `Option`s: `name` (the spelling a command line
uses), `coerce(value)`, `is_unset(value)`; a new fact about an option is a field here. Their `as_dict()`
is the JSON of `lux help [cmd] --json` and `/api/commands/<name>`, whose key for `is_global` is
`global`. `completion.py` keeps what only it knows of an option (`value_of`, `value_count`,
`offered`). `groups()`: each group's commands by their handlers' `group` and `position`, in
`GROUP_NAMES` order (the web UI's catalogue). Everything it says of a command is read from the handler's
attributes (`_handler.py`). Not a command (`_`-prefixed, like `_entry.py`)

## `process/tasks/_task_manager.py`

`TaskManager`, `_run_worker`, null / mp / ray engines, `WorkerFailed`. The ray engine joins
`RAY_ADDRESS` or starts a private Ray (`private_ray_settings`: `address="local"`, never the cluster
`/tmp/ray` names; its files under a 0700 `/tmp/lux-ray-*` removed at exit; no dashboard;
`RAY_AUTH_MODE=token` with a random `RAY_AUTH_TOKEN`, set before `import ray`). `slice_for(n)` is
worker `n`'s share, all of it when a manager says it is `unsliced` (a record list)

A worker of a manager with `needs_configs` calls `runtime.get_configs()` and so `instantiate_all`
(`instantiate_configs = False` skips it: `UploadManager`): every datacache and recordcache of every
configured source is constructed, about two connections and sixty catalogue queries a process, whether
the phase reads the source or not (why `AppState` and `records` avoid `instantiate_all`). Five managers
have a `check()` (reconcile, merge, export, refetch, validate), each calling it in its own `process`
before what it destroys or mints (`clear_stale`, `release_claims`, `new_update_token`,
`prepare_snapshot`) and before `super().process`; `TaskManager.process` does not call it, and
download, load, harvest, upload and index have none.

## `process/utils/timing.py`

`PhaseTimer` (takes `progress=`; each stage keeps its wall and its cpu time, `[calls, seconds,
cpu_seconds]` (cpu None for one `add`ed without it), the report's `cpu` column
(`timing_report.Stage.cpu_share`); `timed(name, iterable)` times a loop's fetches, the `read` stage of
reconcile, merge and export; the JSON's `rusage` is the worker's page faults and context switches
(`read_rusage`, `PhaseSummary.rusage_line`); merge's `reidentify` is split into
`reidentify.collect` / `.lookup` / `.walk` / `.miss` in the reidentifier; its reports, the
minute-by-minute rates, cpu and stage shares and the finishing table, go to the
`lux_pipeline.timing` logger (`log.timing_logger`), which a worker with a prefix sends only to
`<prefix>/w<n>.timing` and the driver to `<prefix>/driver.timing` (`log.send_timing_to`, called by
`attach_worker_log_handler` and `send_driver_log_to`), so the log `lux watch` and the web UI show
gets one `<phase> finished: N records in M min` line; with no prefix it propagates; a `stream=` gets
them instead; its JSON carries `started_at` / `updated_at` clock times, and `host_cpu` start / now
readings (`HostCpu`, `process/utils/host.py`): postgres's cpu and the machine's busy / iowait split,
from `/proc` on Linux, psutil on macOS). Profiling: `profile=` / `LUX_PROFILE=1` (set by `--profile`
on reconcile, merge, export) runs cProfile and writes `profile-<phase>-<slice>.prof` beside the
timing JSON. The JSON and profiles go to the run's directory (`timing_out_dir`: the directory of the
timing file `send_timing_to` set, `log.timing_run_dir`; `log_dir` with no prefix);
`process/utils/timing_report.py` adds them up: a `TimingReport` reads a directory and the runs below
it (`timing_files`, to `RUN_DEPTH`) into a `PhaseSummary` a phase (from the run directory with its
newest file; its `Stage`s, `SliceRates` and, with `--profile`, `Profile`) and a `BuildSummary` of them
all; a `Comparison` sets two directories side by side. Each one's `lines()` is the plain text `--no-ui`
prints; the Rich view is `cli/_timing_view.py`, the page `web/api/timing.py`, and both read their
judgements from here: `cpu_grade` (`CPU_GOOD` 80, `CPU_FAIR` 50), `PhaseSummary.overrun_text`, and
`PhaseComparison.LOWER_IS_BETTER` / `better` (a change under `SIGNIFICANT`, 2%, is no change)

## `process/base/mapper.py`

`Mapper`, the base of every source's mapper. `process_langs` maps a language notation (`"en"`) to a
`model.Language` object, not a URI: compare a name's `language[0].id` with
`self.process_langs[code].id`. `guess_type` is not declared on `Mapper`: many mappers define it, with
different signatures (`(data)`; `(rec, ident)` returning a pair in `BnfXmlMapper`; `(rec,
nameType=None)` in `ViafMapper`) and results (a class name in LC, a `model` class elsewhere).
`IndexLoader.rows` calls `self.mapper.guess_type(res["data"])` for a mapped record with no `type`
and encodes the answer as a string; `toJSON` always writes `type`, so that path is not reached.
`time_span(text, display=True, require_end=False)` and `dated_event` are shared; `JapanMapper`
overrides `time_span(text)` with fewer parameters, so it uses its own `add_event`, not
`dated_event`.

`instantiate_all` builds internal, external, then results components, so a mapper, the
`Reconciler` and the `Collector` are built before the merged reconciler exists: their
`global_reconciler` is None at first and each reads `config.results["merged"]["reconciler"]` on first
use.

## `process/collector.py`

`Collector.collect` crawls a record's `equivalent`s breadth first (`equiv` is a list, and `pop(0)`
order is the crawl order), acquiring each and keeping those `should_process_record` accepts. The
`done` test is on the URI as popped, and what is added to `done` is its canonical form, so a
non-canonical alias of a done URI is acquired again (`should_process_record` then decides). The
`continue`s after `should_process_record` and the no-id check skip the `done` update, so a record that
failed the check is not marked done. `__init__` instantiates the networkmap store.

## `process/phases/reconcile.py`

`select_sources`, `reconcile_slice`: `run-reconcile.py`'s body; the loops are moved verbatim, never
edited; `next_update_token` / `new_update_token(cfgs, idmap=None)` (`manage-data.py --new-token`;
reads the file when no idmap); `write_refs` (`--write-refs`). The files the phases hand each other
live under `temp_dir`, never the working directory: `process/work_files.py` `WorkFiles` names them
(`assertions(n)`, `metatypes(n)`, `references()`, the patterns), `WorkFiles.for_run(cfgs,
work_dir=None)` the one place an update's directory replaces `temp_dir`; `metatypes`,
`metatypes_pattern` and `references` create the directory, the assertion names do not. Each slice's
assertion log is an `AssertionLog` (`process/identity_resolver.py`, beside the `IdentityResolver`
that reads it; the one set-up line in `reconcile_slice`): `write_record`, `close`, opened on its
first write and presorted at `close()`

## `process/phases/identify.py`

`resolve_identity`, `report_lines`, `vacuum_idmap`: `run-identify.py`'s body, also
`ReconcileManager.finish`'s first step. `IdentityResolver` (`process/identity_resolver.py`) is the
sort pipeline: each reconcile slice's `AssertionLog` presorts its `assertions-<n>.tsv` at `close()` and identify
merges (`sort -m`) when `sort -c` passes on every input; sorts are keyless where the line is the
order; `-S` defaults to `25%` of memory (`LUX_SORT_BUFFER`), `--parallel` to the core count up to 16
(`LUX_SORT_PARALLEL`). Its last step, `presence`, dumps the Postgres registry and diffs it against
the YUIDs assigned: the registry's `missing_since` column (the first build that assigned a YUID to
no cluster, NULL while current; `IdMap.dump_registry` / `record_presence`) replaces stamping every
registry row with the build token; `assign_bulk` registers only minted YUIDs. Member rows of a
missing YUID stay so a returning record reclaims it; then `member_presence` does the same for member
URIs (the member table's `missing_since`: a URI no cluster took while its YUID lives on, from the
map dump `fetch_prior` already took, `dump_members(presence=True)`, `IdMap.record_member_presence`;
not on the subsidiary map, `member_presence = False`, nor the `LUX_PRIOR_PROBE` path; a marked
member still answers its YUID (`get(uri)`, the snapshot's `fwd`) but is left out of the YUID's
member set (`get(yuid)`, `get_cluster`, `get_multi`, the snapshot's `members`), so merge does not
write a deleted record's URI into the merged record; the memory `IdMap` keeps the same presence for
tests); `lux pg-maintain --expire-yuids DAYS` deletes the long-missing, YUIDs and member URIs
(`missing_member_summary`)

## `cli/identify.py`, `new_token.py`, `metatypes.py`, `write_refs.py`

the steps between reconcile and merge as `BaseHandler`s; all refuse while a build runs
(`guarded`: `Runs.refuse_while_building`, `--force`; a `lux download`'s workers, `NOT_BUILDS`, are not a
build: its run record says so, and a slice with no record counts; `lux load` instead refuses a source
a running download names, `Runs.refuse_while_downloading`); `new-token` has `needs_configs = False` and never
builds the idmap; `lux identify` is always a run (`BaseHandler.always_a_run`: `_entry.run` gives it
`Runs.free_prefix` when no `--prefix` is), and each link it refuses (a different-from pair spanning
the two clusters) is a `diffs` event, `failure: refused_link` with the pair, votes, cluster sizes
and asserters, in the run's `errors/diffs-driver.jsonl` (`IdentityResolver.report_conflicts`; it was
`identity_conflicts.jsonl` in the working directory); `lux metatypes` and `lux write-refs` read and
write `temp_dir`'s files (`WorkFiles.for_run(cfgs)`)

## `process/tasks/reconcile_task.py`, `cli/reconcile.py`

`ReconcileManager` and `lux reconcile`: workers call `reconcile_slice`; the driver refuses before
any worker starts when a reconciler's index artifact is missing or out of date
(`process/base/reconciler.unusable_indexes`, `index_unusable`: an error, or any warning but a
stand-in; `--skip-missing-indexes` runs without them, `skip_unusable_indexes` setting just those to
None in each worker, and `lux build --skip-missing-indexes` does not refuse to start on them); the
driver tail (identify, `ReferenceManager.merge_metatypes`, write-refs) is skipped for `--no-finish`,
`--my-worker`, `--recid`, `--baseline`; `--fresh` (`lux build --clear` passes it) maps each
main-loop record without looking in the recordcache first (`Acquirer.acquire(cached=False)`),
the references pass still looks; `clear_stale` removes the
`WorkFiles` metatypes and assertion patterns, `--work-dir`'s for an update

## `artifacts/indexes.py`, `process/tasks/index_task.py`, `process/base/index_loader.py`, `storage/lmdb/index.py`

docs/artifacts.md "Source indexes": a source's reconciliation indexes are artifacts derived from its
`indexes` block when the configuration is read (`Config.derive_index_artifacts`,
`config_schema.Index.record`; `cfgs.derived_artifacts`): `<source>.<index>` (only `reconcile_label`,
`reconcile_id`: the table `config_schema.INDEXES`), file `<source>.<index>.lmdb`, a single-file LMDB (`subdir=False`)
under `<indexes_dir>/artifacts`, `sources: [source]`, `derived_from`, `index`, `mapExponent`,
`maxAgeDays` default 90, and `basis` (the entry plus `indexLoaderClass`, `reconcilerClass`,
`mapperClass`, `namespace`: a change to one changes the record's SHA-256, a warning); an entry's
keys are `Index.ENTRY_KEYS` (`path`, `indexClass`, `reconcileDbPath` / `inverseEquivDbPath` /
`differentDbPath` / `reconcileDumpPath` are retired: `config_checks.SourceCheck.index_problems`; an
artifacts_cache record with a derived name is replaced and an error). Newer datacache records do not
make an index stale (`Artifact.note`, shown by `lux artifact`); `Config.index_path(source,
index, warn=)` is where a reconciler reads it (an artifact names it in `inputs`) (`LazyIndexes` logs
a stale one once as it opens it; readers open with `index.open_index`, read only, no lock).
`SourceIndex` makes one in process; `lux artifact` (`--source NAMES` too) makes the index artifacts
first through `IndexManager` (every worker writes sorted runs of its slice for each index of a
source, `IndexLoader.write_runs`; the driver merges each, `merge_index`, in a spawn pool, md5 read
back straight after writing, `ArtifactCache.set(md5s=)`), then the rest. An index the source's
loader lists in `index_rows` (wikidata's and VIAF's `reconcile_id`) is fed by the load: `lux load`
writes its rows as it reads the dump (`Loader.index_row_writers`, `LoadRows`), a set per load run
(`LoadManager.rows_run`, named for the prefix) in
`<indexes_dir>/artifacts/.rows/<source>.<index>/<run>/` with `rows.json`, complete when every
slice's `w<n>.done` is there, older sets pruned then; the index is merged from the newest complete
set with no index loader (`LoadedRows.merge`, rows kept; entry `from.rows`), none is a blocker naming `lux
load` (`ArtifactGenerator.blockers`, in `cannot_make`), a newer set a warning
(`SourceIndex.changed`); values are bare ids (a row with no class). In every index the smallest
recid wins a key, compared by its number, not as text (`index.recid_rank`: Q9 before Q10). Backup
and restore take the file as it is with its manifest entry (`IndexFile`), and a load-fed index's
newest rows. The old index files left in `indexes_dir` (`label_to_*.lmdb`,
`id_to_*.lmdb`, `global_*.lmdb`, `yul_headings.lmdb`: `OLD_INDEX_FILES`) are read by nothing;
`old_index_files` lists them for testinstall's *no old index files* warning, with what to do before
deleting each (nothing deletes them)

## `storage/idmap/snapshot.py`

the idmap's read-only snapshot, a build intermediate (not an artifact), as one class:
`IdmapSnapshot(cfgs, idmap, map_name=None)` (opens nothing until asked). Its file is
`<indexes_dir>/idmap/<map>.lmdb` (`path`), `fwd` key -> YUID and `members` YUID -> its
members (a singleton too) from one `dump_members` COPY, encoded (`Codec`: namespace and `##qua`
class a byte each, a UUID its 16 bytes; tables in the file's `meta`), written as hex, `sort`ed and
appended (`build`: `_dump`, `_sort`, `_write`), renamed into place. Made by identify's last step
(`phases/identify.make_snapshot`, `lux identify --no-snapshot`, `ReconcileManager.finish`) and by
merge's driver when missing or stale (`MergeManager.prepare_snapshot` through `ensure`, which
answers `"live"`, `"current"`, `"made"` or `"failed"` and logs, then held in memory while the
workers run: `storage/lmdb/pinned`; `lux merge --live-idmap`; never for `--recid` or one
`--my-worker` slice). Used only while its token, map and table are the live map's (`problem`;
`usable_path` the path when it is, else None); every `IdMap` method writing the member table
(`postgres._changes_members`) discards it first (`discard`), once per process until `build` makes
it again; plain Postgres `IdMap` only (`supported`, a type check: a subsidiary map has none).
`reader(what, quiet)` is a `SnapshotIdMap` (the read calls, same answers as live, writes raise
`ReadOnlyIdMapError`, a key too long for LMDB asked of live) or the live map with a warning:
`merge_slice(use_snapshot=)` (and the final mapper through `Cleaner.use_idmap`), write-refs,
`PortalTagger.roots`. `lux counts` shows its state on the idmap row (`counts.map_snapshot`: `meta`)

## `storage/qlever/base.py`

`QleverStorage`: a store in a QLever index of its own (a subclass says `name`, `command`, `dataset`,
`input_pattern`, `input_command`, `docs`, `prefix`; `server_settings`, `batch_size`; `STALE`, the
`check` level of an index older than its files: a warning, the reference graph's an error), its HTTP
client `QleverClient` (a `process/network/sparql.py` `SparqlClient` that words its errors for the
store and sends the token), `QleverError`, `iri`; the HTTP, writing, lifecycle and token of the next row
are its

## `storage/qlever/refgraph.py`, `cli/refgraph.py`

docs/refgraph.md: the reference graph incremental updates read, the `lux export --type refs` triples
(`NS` `recordType`, `refs`, `member`, `internal`) in a QLever index of its own, a build intermediate
in `refgraph_dir` (`LUX_REFGRAPH_DIR`), served at `refgraph_url` (`LUX_REFGRAPH_URL`).
`ReferenceGraph(cfgs)`: HTTP only through `QleverClient` (`query` / `ask` / `select` / `update`,
`QleverError`, `available`); `outbound`, `inbound`, `members`, `record_type`, `is_internal`,
`record`, `exists`; `reachable(yuid, max_distance)` the orphan rule (internal itself or a direct
internal referrer, else `refs{1,N}` from an internal record; `reachable_many` one at a time);
`remove`, `replace` (`batch_size` subjects a request); `iri` refuses anything unsafe in a query.
Lifecycle: `input_files` (`REFS_FILE`), `write_qleverfile` (0600, `SERVER_SETTINGS`), `build`
(removes `lux_refgraph.update-triples`, `qlever index --overwrite-existing` logged, `built.json`),
`start` (`--persist-updates`: updates are lost without it), `stop`, `running` (the port), `stale`,
`status`, `check` (`[(level, message)]`); the token is `<refgraph_dir>/access_token`, 0600, never
configuration (`token` makes it on first use, `read_token` only reads; `lux initialize` makes a local
server's, `is_local`; `_run` logs `qlever`'s output with the token as `***`); nothing runs `qlever` or opens the idmap until asked. `lux refgraph
build|start|stop|status|check [--json]` (`needs_configs = False`; build refuses while building,
restarts a running server, confirms in the web UI); testinstall's *reference graph* check (not
required)

## `storage/lmdb/`

everything only LMDB files need: `base.py` (`LmdbWriter` makes a file whole, in `<path>.tmp` moved
into place, its map growing when full (`write_to`, `WRITE_CHUNK`, `GROW_ATTEMPTS`), and `LmdbFile`
reads one: named `databases`, `meta`, `get_from` / `get_many_from` / `items_from`; a subclass says
the databases and `load` / `encode_key`: `StoreReader`, `AiStore`, `DistributionStore`,
`SnapshotFile`; no other code opens a file it makes with `lmdb.open`; `Lmdb`, `TabLmdb`, `JsonLmdb`:
the store of one unnamed database, the indexes'), `runs.py` (how many workers build one file:
`RunWriter` writes a worker's rows as sorted runs and `w<n>.done`, `SortedRuns` reads and merges
them; a subclass of each says the row's `frame`, `sort_key`, `unique`), `index.py` (`IndexRuns`) and
`distribution.py` (`StoreRuns`) built from them, `pinned.py` (the idmap's snapshot is an idmap:
`storage/idmap/snapshot.py`)

## `storage/lmdb/pinned.py`

`pinned(paths, what)`: a phase's driver reads the LMDB files its workers read at random and locks
them in memory (`mlock` through ctypes; in order while they fit `RLIMIT_MEMLOCK`, `lock_limit`
raises the soft limit to the hard one) until its workers finish; one process holding the page
cache's pages keeps them for every worker mapping the file. Read in once and evicted, they cost a
disk read a lookup (databox_dev: ~2,200 major faults/s through a merge, 611 us against 1.7 us). Used
by merge (the idmap snapshot, `MergeManager.snapshot_file`), portal (the snapshot during `PortalTagger.roots`,
`PortalTagger.run`: `IdmapSnapshot.usable_path`) and reconcile
(`reconcile_task.reconcile_files`: `RECONCILE_STORES`, then every usable index from
`reconciler.reconciler_indexes`; not for `--recid`; released before the tail). A file left out or a lock refused is a warning and stays read in once; `LUX_PIN_FILES=0` only
reads them in

## `process/phases/merge.py`

`read_update_token`, `select_sources`, `merge_slice`: `run-merge.py`'s body; which worker builds
which cluster is `ClusterClaims.claim_member` (`process/merger.py`; its `pref_order`, the external
namespaces by `merge_order`, is the references pass's base-record order); the loops are moved verbatim,
never edited. The same data must give the same record in every process: a cluster is a set, so what is
listed from one is sorted first (`equivalent`: `Reidentifier._cap_equivs`)

## `process/tasks/merge_task.py`, `cli/merge.py`

`MergeManager` and `lux merge`: workers call `merge_slice`; `--recid` is one unsliced worker with no
references pass; `--only-refs`; the driver checks the token and `<temp_dir>/reference_uris.txt`
(`WorkFiles.references`; `--work-dir`'s for an update) before any worker starts; no tail

## `process/merger.py`

`ClusterClaims` (which member builds a cluster), `Merger` and `RecordMerger` (one member merged into
the record, a `merge_<class>` method per class; the class-dependent aliases, `merge_event =
merge_activity`, `merge_currency = merge_type`, ..., are instance attributes set in `__init__`). The
block "append `merge[prop]`'s members that `rec[prop]` lacks, by id" is written in nine methods, and
the copies differ on bad data:

| Where | Properties | Existing ids | Self added | A new member is taken when |
|---|---|---|---|---|
| `merge_type` | `broader` | `x.get("id")` `if x` | yes | `i.get("id")` is truthy |
| `merge_place` | `part_of`, `approximated_by` | `x.get("id")` `if x` | yes | `"id" in i and i["id"]` |
| `merge_actor` | `residence` | `x.get("id")` `if x` | no | `i.get("id")` is truthy |
| `merge_humanmadeobject` | eight | `x["id"]` `if "id" in x` (in a `try`) | no | `"id" in i` |
| `merge_linguisticobject` | six | `x["id"]` `if "id" in x` | no | `"id" in i` |
| `merge_set` | `about` | `x["id"]` (raises) | no | always (`i["id"]` raises) |
| `merge_visualitem` | six | `x.get("id")` `if x` | no | `"id" in i and i["id"]` |
| `merge_activity` | five | `x["id"]` `if "id" in x`, plus the ids in `rec["part"]` | no | `"id" in i` (creates `rec[prop]`) |
| `merge_common` | `classified_as`, `equivalent`, `member_of` | `x["id"]` `if "id" in x` | no | `"id" in i` |

`"id" in i` on a member that is a string is a substring test, and `i.get` on one raises. The three
name-type dicts in `merge_common` are built per call because they are appended into records: one
shared dict changed through one record would be read in another.

## `process/reidentifier.py`

`Reidentifier` rewrites a record's URIs to YUIDs. `prefetch` looks up a record tree's keys in one
batch, derived by `_node_keys`, which must derive the same keys `process_entity` asks for; a lookup
that misses the batch goes to the idmap and counts in `batch_misses`, which stays 0 when the two
agree (`tests/test_reidentifier_batching.py`).

## `sources/lux/final/mapper.py`

`Cleaner`, the final mapper merge runs on every merged record. `__init__` reads `metatypes.json`,
opens `yuid_personname.lmdb` if present and takes `external["wikimedia"]`. `get_commons_license`, for
an image file name, looks in the wikimedia recordcache, then the datacache, else calls the wikimedia
fetcher (disabled in the live configuration) and writes the datacache; maps it with the wikimedia
mapper's `transform` and writes the recordcache (`{"data": {}}` for a record that does not map); and
reidentifies the result every time. So every merge worker writes another source's two caches (wikimedia's), and a
second merge can differ from the first because the first warmed those caches.

## `process/phases/export.py`

every file named by `export_path`:
`export_<source>_<cache>[_used][_<mapper>][_<n>].<jsonl|tabjson|nt>[.gz]` (`export_stem`,
`stale_patterns`); `export_slice` (`run-export.py`'s body less the marklogic cache: every merged
record through the MarkLogic mapper as it is read, nothing stored; the `marklogic` results record is
the mapper's configuration, `"recordcacheClass": null` (a results record only:
`Config.instantiate`), and `records.Journey`'s `marklogic` stage maps the merged record when asked),
`export_triples_slice` (N-Triples, `mappers` naming the `TripleFile`s one reading of the records is
written to: `NtFile`, `manage-data.py --nt`, any Linked Art `targets`; `RefsFile`, always before it
as the QLever mapper changes a Set, the merged records' reference graph,
`process/reference_manager.py` `RecordGraph`: per record `lux:recordType`, `lux:refs` to each merged
record it references (`SKIP_PROPS` not followed), `lux:member` per `equivalent`, `lux:internal true`
when a member is in an internal namespace; IRIs through the `process/utils/ntriples.py` `clean_iri`,
unusable ones counted; for incremental updates' QLever), `export_cache_slice` (records as they are,
`jsonl` or `tabjson`), `export_used` (the datacache records a recordcache used), `export_lmdb_runs`

## `process/tasks/export_task.py`, `cli/export.py`

`ExportManager` and `lux export`: one selection, the `--cache` caches (default `recordcache`) of
each `--source` (default `merged`), so `lux export` alone is the merged records as they are; `--type
marklogic` (merged only; `lux build`'s export phase), `--type nt` (Linked Art records, never a
datacache) or `--type refs` (merged only; the reference graph), or `refs,nt` both from one reading
(`TYPES`; `lux build`'s export phase's second step `P/export-triples`) maps them first; `--format
jsonl` (default) / `tabjson` (`<key>\t{"data": ...}`, what `lux load`'s tabjson reads) / `lmdb`;
`--used` (with `--cache datacache` only) the datacache records each source's recordcache used, one
worker per source; gzipped unless `--no-gz`, `--gzip-level` / `LUX_EXPORT_GZIP` default 5; each
cache sliced across the workers (`_<n>` only with several); a run over every slice removes its
names' earlier files (`clear_stale`); `--format lmdb` builds one store per cache in
`distribution_dir` (workers write sorted runs, the driver tail merges them; the store's `meta`
carries `baseline`, `export_task.baseline_label`: the label of the `lux build` the run is a step of
(`LUX_PARENT_RUN`), else the run's, else now, so the middle tier's `apply_update` skips the updates
a full load already holds; `--my-worker` slices then `--merge-only`; `--lmdb-keys uuid|text`); files
to `exports_dir`, N-Triples (`nt`, `refs`) to the optional `nt_dir` (falls back to `exports_dir`),
`--out-dir` overrides both; replaced run-source-build.py's sources export (gone), export-source.py,
exportExternal.py, make_dataset_lmdb.py / make_external_lmdb.py; no zip output

## `artifacts/`, `cli/artifact.py`

docs/artifacts.md: files a build reads that a generator makes or a download fetches. A `"type":
"artifact"` record (`cfgs.artifacts`; pipeline-configs `subs/artifacts_cache/`) names
`generatorClass` or a source's download keys (`input_files`, `remoteDumpFile`/`dumpFilePath`,
`downloaderClass`, `download_verify_ssl`; then `artifacts/download.py` `Download` runs the source
downloader into the temporary directory; a source's `rsync` and `s3` keys are refused), `files` (relative to the
optional `artifacts_dir`, default `<data_dir>/artifacts`; an `.lmdb` file is under
`<indexes_dir>/artifacts` instead, `ArtifactCache.home` / `file_path`, a faster disk; making it
again removes a copy left in `artifacts_dir`), `sources` (each configured and its datacache not
empty, `latest()`, before it is made; handed to the generator as `self.sources`; the class's
`needs_sources` is the default), `maxAgeDays` (a warning), `errorAgeDays` (an error), `maxShrink`
(default 0.5), `maxGrowth` (no default: no limit) and the generator's own keys, all written out in the record. A record is generated on the
machine that reads it or downloaded from outside: no artifact is published from one LUX machine for others. `artifacts/base.py` `ArtifactGenerator` (`required_keys`,
`optional_keys` {key: default}, `needs_sources`; `generate(out_dir)` returns `{file: rows}`; reads
public services or files, never a datacache unless the record names `sources`), `ArtifactError`.
`artifacts/record.py` `ArtifactRecord` reads one record: its `generator` and `generator_class`,
`sources` (its own, else the generator's `needs_sources`), `members`, `inputs`, `needed`, `files`,
`is_index`, `sha256` (`Artifact.artifact_record`). The commits the manifest keeps are
`process/utils/checkout.py` (`Checkout`, `code_version`).
`artifacts/cache.py` `ArtifactCache` (`cfgs.artifacts_cache`, lazy) is the only writer in
artifacts_dir, and holds the directory's, the manifest's and the sources' part (`entries`,
`file_path`, `datacache`, `source_state`, `make_order`, `versions`, `status`, `check`, `set`);
`artifact(name, entry=None, check_sources=True, now=None)` builds an `artifacts/artifact.py`
`Artifact`, one artifact's record, `ArtifactRecord` and manifest entry, each read once (from the
manifest as it first read it: built per question, not kept; the members and inputs it asks about
share that reading, each built once; `status` reads the manifest once and builds each once), which
answers everything about that artifact: `path(file)`, `stale()`, `cannot_make_steps()`, `make()`.
`Artifact.make` runs a generator into `.tmp-<name>-*` and `set`s it; `set` checks the files
and the shrink, moves them in and rewrites the entry in `manifest.json` (generated_at, seconds,
files size/md5/rows, code commit/dirty/version, config commit/dirty/path/record_sha256) under an
fcntl lock; `stale` returns None or `(level, why)`: an error (never made, a file missing, past
errorAgeDays, a source not configured or empty) or a warning (past maxAgeDays, record or generator
changed, a source's datacache newer than the artifact; a code commit alone is not);
an `Artifact` built with `check_sources=False` skips the datacaches; `datacache` builds only a named source's datacache,
`close` shuts it. `status` (rows with `level`, `stale`: `Artifact.status_row`), `check`.
`Artifact.stand_in` (`lux artifact --type
NAME --from-file [FILE=]PATH`): existing files (an old copy in `data_dir`) published when the
generator cannot make them (Getty down), `"stand_in": true` and `from` in the entry, a warning until
the generator makes it (`--stale` keeps trying), its age from publishing; the stores compiled from
it made again, one with another member never made waiting. `lux build`'s `artifacts` phase runs `lux
artifact --stale --type google_sheets` (`--type` with `--stale`: those and every stale one, one make
order); an error stops the build before its first phase only when making it cannot mend it
(`Artifact.cannot_make`: a source not configured or loaded, a member's), else after that phase
if one is left (`build.check_artifacts`, `artifacts_usable`; `--force`), or before the first phase
without that phase; and fails testinstall's check; `artifact_path` only logs it.
`Config.artifact_path(name, file)` is how code reads one: the made file (stale: a warning once per
process), else `<data_dir>/<file>` with a warning (once per process: `log.warn_once`).
`ArtifactGenerator.sparql(endpoint)` is a generator's `SparqlClient` (`process/network/sparql.py`:
three tries on a bad answer, its `timeout` option, a failure an `ArtifactError`). `artifacts/getty.py`
`ReplacementUris` (`getty_replacement_uris`); `artifacts/languages.py` `LanguageTypes`
(`type_overrides`: Wikidata items with an ISO 639 code (a property path, never a VALUES list:
Blazegraph ignores it) and their AAT (kept only under aat:300389739, a replaced id with its
replacement), LCSH `sh` and LC `languages/` ids); both read only as members of `entity_judgments`
(`post_reconcile` is a no-op: nothing stored its changes). `config_checks.ArtifactCheck`; `lux
artifact [--type|--stale|--all] [--list] [--check] [--force] [--json]` (no database unless an
artifact has `sources`; making refuses while building; members before their stores, and a member's
stores made again after it: `ArtifactCache.make_order`, but not a store `--stale` left). It lists a
tree of the stores and what they are made from (`cli/_artifact_listing.Listing`, Rich in
`cli/_artifact_view.py`, plain with `--no-ui`), each artifact marked ✓ current / ↻ `--stale` makes
it / ✗ a step first, with that step under it, and after making ends with a summary (`Summary`).
The steps are data: `Artifact.stale_step` (`(level, why, do)`), `cannot_make_steps` /
`ArtifactCache.source_step` / a generator's `blocker_steps` (`[(why, do)]`; `cannot_make`, `source_problems`,
`blockers` are the text, `base.said`), a status row's `do` and `blocked` (`[{why, do, via}]`); a
shrink past `maxShrink` is `ShrinkError`, growth past `maxGrowth` `GrowthError`; `lux list --artifacts`; testinstall's last check. Compiled
stores (docs/artifacts.md, "Applied changes"): a record's `artifacts` lists its members in order; a
member's generator gives `judgments` / `fix_rows` / `table_rows` / `pairs(files)`, through a mixin
where generators of different bases give the same kind (`copied.GivesTables`: `table_problems`,
`check_tables`, `table_rows`, `count_rows`; `copied.GivesJudgments`: `judgment_problems`,
`judgments`; `pairs.GivesPairs`: `relation_problems`, `which(rel)`, `pairs(files, rel)`; a class's
`record_problems` adds the mixin's problems itself, so each keeps its order); the store's
generator is a `CompiledStore` (`compiles` names the method) that writes one LMDB file
(`write_store`, `StoreReader`, in `artifacts/stores/base.py`). Code reads a store through its
reader class, `PairsStore.opened(cfgs)`: `Config.open_stores` (`OpenStores`) finds the file and
keeps one reader of it per process, whichever configuration asks (LMDB refuses to open a file twice
in a process); None when there is no record of it or it is not made. Each store
is one module of `artifacts/stores/` holding how it is compiled, read and applied:
`entity_judgments`, `record_fixes`, `rule_tables`, `pairs`; `Artifact.build_generator` refuses a
member not configured or an error (a disabled member is left out of its stores:
`Artifact.members`; one compiled with it is stale; a disabled input an error) and hands it
`members` {name: (generator, {rel: path})}; the store's entry keeps each member's generated_at and
md5s (`member_versions`), a changed member is a warning; `config_checks.ArtifactCheck.member_problems`. An
artifact's `inputs` are artifacts its generator reads but is not compiled from
(`place_parentheticals` reads `lcnaf.reconcile_label` / `lcsh.reconcile_label`): handed over as
`self.inputs` {name: {rel: path}}, refused when one is never made or an error (`input_problems`),
kept in the entry's `inputs` (`input_versions`), one changed since a warning (`inputs_made_since`),
ordered and added like members (`ArtifactRecord.needed`: `make_order`, `cannot_make`);
`config_checks.ArtifactCheck.input_problems`; a generator's own `changed` is `Artifact.made_from_changed`.
`EntityJudgments` / `JudgmentStore`: canonical URI -> `{id (replacement or null), type, replaces,
via, origin: [{artifact, ...}]}`, chains followed, a cycle an error; members
`getty_replacement_uris`, `type_overrides`. Applied as every record is mapped:
`Mapper.apply_judgments` in `post_mapping` after `trash_different_from`
(`artifacts/stores/entity_judgments.py`: `JudgmentStore.apply` reads `Judging.ids` in one
transaction and applies them with a `Judging` (the record, its judgments and the counts),
`Judging.apply`: own URI replaced or null drops the record, references renamed / unlinked
(label and class kept) / retyped (`nested`), equivalents renamed / removed / deduplicated, the
record's class from its own judgment or an equivalent's, `retype` moves the parent property only
for a parent judged the new class and drops what cromulent does not give it, `class_properties`
cached on the class); `Acquirer.do_post_map` keys an
external record by its final class; no reference manager or reidentifier redirects any more (the
Getty fetcher still follows `isReplacedBy` for an id it is asked to fetch). `RecordFixes` /
`FixesStore` (`record_fixes`, docs/artifacts.md "Record edits"): rows keyed `<source>:<identifier>`
and `uri:<canonical URI>` (one per equivalent), each key's rows in member then row order (`n`),
arguments typed once (`typed_argument`), every row checked when compiled (`fix_row_problem`; a bad
row, an unconfigured source's, or one with no canonical URI is left out, logged naming its origin
and listed in the manifest entry's `left_out` (the generator's `left_out`; `stale` warns until it is
made without any); only a store with no good row is not made); operations `DELETE` (`/` drops the
record), `UPDATE`, `APPEND`, `UNLINK` (`xpath_ops.unlink`: references to a URI, on the merged record
through the idmap's YUID, `Cleaner.resolve_yuid`). Applied last in `post_mapping` by
`Mapper.apply_record_fixes` (`artifacts/stores/record_fixes.py`: `FixesStore.apply` applies `rows_for`, the
rows of the record's identifier and its own and its equivalents' URIs, this source or `*`, its
class), and at the end of the merged
mapper's `transform` by YUID; `records.Journey` `fixes` and `lux show` list the rows a record got, and `judgments` /
`rules` the entity judgments and rule-table rows (looked up before each step with `--map`:
`Journey.map_steps`; else on the stored record, a note). `Pairs` / `PairsStore` (`pairs`,
docs/artifacts.md "Pairs"): `pairs.lmdb` with `equivs` / `diffs` (canonical URI -> partners, both
ways) and `origins` (`pair_key` -> `[{artifact, row|line|file}]`), from members' `pairs(files)`
(`(which, a, b[, origin])`); a pair not two http(s) URIs, with a LUX URI, or not canonical is left
out (`left_out`), the same record on both sides counted, same-and-different a warning (different
wins). Members: the sheet and `artifacts/pairs.py` `PairFile` (a `CopiedFile`,
`artifacts/copied.py`, whose copying `UriJudgments` shares: a list of URIs each given the record's
`judgment`, an entity judgments member, `unidentified_people_ulan` `{"id": null}`, now generated by
`artifacts/getty.py` `SparqlUriJudgments` (`query` selecting `?uri`, `judgment`; ULAN's
`gvp:broaderPreferred ulan:500355043`), writing the list `UriJudgments` reads, both
`GivesJudgments`; stopgap for a CSV
made outside: `relation` sameAs|differentFrom, `files` copied from `<data_dir>/<file>` or `from`
{file: path}, a path that may be `package:<package>/<path>` (`package_path`: `yul-wiki-recon.csv`,
matched by hand, lives in `lux_pipeline/sources/yale/library/data/`, package data in pyproject),
`note`; a source changed or gone since the copy (md5) is a warning: a generator's `changed(entry)`,
asked by `Artifact.stale` when it checks inputs; `csv_pairs` skips an `s,o` header);
`getty_differents` is generated instead: `artifacts/getty.py` `DistinguishedFrom`, `predicates`
{file: predicate URI}, Getty's `gvp:aat2100_` / `tgn3001_` / `ulan1007_distinguished_from` as sorted
`from,to` CSVs, a predicate with no pair an error; `wikidata_differents` too: `artifacts/pairs.py`
`SparqlPairs`, `relation`, `endpoint` (query-next.wikidata.org, QLever), `queries` {file: SPARQL
selecting ?from ?to} (P1889 between items; the items a disambiguation page lists, pairwise), fetched
as TSV streamed to disk (`SparqlClient.rows`, `tsv_iri`), each pair once either way round, a row not
two IRIs left out with a warning, a query with no pair an error; `wikidata_merged` the same
(`relation` sameAs): every Wikidata redirect (`owl:sameAs`, 5M), which reconcile follows from a
merged item to the current one, the collector dropping the merged one when its record is gone;
`dnb_mappings`: `artifacts/pairs.py` `NtPairs`, a `Download` (so `lux config check` takes its
download keys, `config_checks.ArtifactCheck.downloads`) whose `relations` {predicate URI: sameAs|differentFrom}
make its N-Triples links pairs (`nt_triples`; an IRI with whitespace left out with a warning): DNB's
GND to LCSH / RAMEAU (MACS) and GND to BNE mappings; the DNB mapper reads no `macs.nt` of its own;
`bnf_links`: `NtPairs` over a tar of N-Triples (`tar_triples`, read in place; `include` globs pick
members, one unmatched a warning; `rewrites` {regex: replacement} mend URIs first): BnF's external
references, the live `include` only the Wikidata, GeoNames and ORCID `exactMatch` members;
`wikidata_source_differents`: `artifacts/wikidata.py` `SourceDifferents`, `properties` {file:
Wikidata property}, one `query` with `{property}`, each answer's literal values made URIs by
`sources/wikidata/base.property_uri`: two items Wikidata says are different with identifiers in one
authority make those identifiers different). Read by `GlobalReconciler.reconcile` (`uri`, `diffs`;
`trash_different_from` through it) and identify's `load_diff_pairs` via
`artifacts/stores/pairs.PairsStore`; with no `pairs` record there are none (a warning).
`records.Journey` `pairs`. A generator's `record_problems(record)` adds its own `lux config check`
problems. `stores.base.store_path` remembers a store's path per configuration for a minute
(`artifact_path` reads the manifest). The manifest keeps the first 100 `left_out` and
`left_out_count`. `lux build`'s record has `artifacts` (`build.artifact_versions`). Canonical URIs
on a configuration not instantiated use the mapper class's `fix_identifier`
(`Config.class_fix_identifier`)

## `process/network/`

How the pipeline talks to other machines, a module per protocol. Nothing in
it knows of sources, and no source instantiates its classes: a downloader
(`process/base/downloader.py`) decides which files a source needs and an
uploader which go where; a transfer is how one moves.

- `base.py`: `Transfer`, the base of the three (a source key naming its
  entries, `specs` to read and check them, `download`, `upload`,
  `for_configs` for the machine's settings, `newest_first` for an entry that
  names the newest of a set of dated directories, `path_problem(rel)`: why a
  path a listing or a record names below a directory could name a file
  outside it (absolute, a `..` or empty segment, a backslash, a NUL), or
  None; `S3Transfer.listing` raises on one); `transfer_for(dest, cfgs)`, the
  transfer that can write to a URL (`s3://`, `https://www.wikidata.org/`); `entry_transfers()`, the
  transfers a source names entries for, in the downloader's order. The last
  two import their classes when called, since `rsync.py` and `s3.py` import
  this module.
- `http.py`: `HttpTransfer` (one URL streamed to `<path>.part`, checksum,
  decompression as it arrives with `Decompressor`, a big file over several
  connections by byte range) and `DECOMPRESS`.
- `rsync.py`: `RsyncTransfer`, with `RsyncProgress` reading rsync's output.
- `s3.py`: `S3Transfer`, down and up; boto3 is imported only when used. A
  glob in a source's last directory (`s3://lux-prod/yul-ils-????-??-??/`, the
  ILS and ArchivesSpace exports, a new prefix each month) is the newest matching
  prefix (`choose`), but those `skipPrefixes` names (an export LUX does not
  want): one whose newest file is younger than `settleMinutes`
  (60) is still arriving and passed over; one with more than `maxShrink`
  (0.5) fewer files than the one before is refused, so `delete` never puts a
  cut-short export in place of a whole one. The one taken is `chosen`, and
  the downloader's `chosen` reaches the download's `run.json`. A key whose
  path below the prefix fails `path_problem` stops the listing, so the
  download, with a ValueError naming it: nothing is copied.
- `wikidata.py`: `WikidataApi`, the one client of Wikidata's API (an
  `HttpClient` with a session, its `ask` the client's `retrying`; pace shared
  by its threads, `Retry-After` up to `MAX_WAIT` (an hour) an answer, `entities`; `login` with a bot password,
  `post` asking again only when nothing was done, a `maxlag` answer waited out
  as `Retry-After` says for up to `LAG_WAIT` (six hours) without counting as an
  attempt, said once in `LAG_NOTE`; `edit` with `assert=bot`),
  used by the wikidata fetcher, harvester and `BotEdits`; `WikidataTransfer`,
  upload only: rows `(item, action, old, new)` for one property, each item
  read again `BATCH` at a time and only what is still to be made made
  (`decide`: done, skipped or edit, against the revision read), a line a row
  to `log_path`; credentials `~/.lux/wikidata-bot.json`, 0600; `STOP` codes
  (a refused login, a block, six hours of lag) end the run. `dry_run`: read
  with a client that never logged in (`reader`), decide the same, post
  nothing; an edit it would make is `would` in the log (the item's values
  changed as it would change them), tallied in `DRY_TALLY`.

Each module's docstring describes its entry keys. `.part` (`base.PART`) marks
a file still arriving over HTTP or S3.

The clients ask; they move no files:

- `http.py` `HttpClient`: every request to a web server (a test checks that
  nothing else calls `requests` itself). It owns `USER_AGENT`, a default timeout
  (`(10, 60)`), `verify`, and `retrying(ask, what, errors, wait_for)`:
  `attempts` in all, `pause` seconds doubling (or `pause` a sequence of
  waits, its last repeated), or longer when `wait_for` says (a
  `Retry-After`); `TRANSIENT` is what a request raises that is worth
  asking again (a timeout, no connection). `get`/`post` are one request; one request's
  `headers` are added to the client's and its `timeout` replaces it.
  `session=True` keeps one `requests.Session`; without it each request is
  `requests.get`/`post` itself, which is what tests stub. `HttpTransfer`
  holds one (the downloader's `http_client()`); its own retry of a piece
  stays, since a piece is resumed, not asked for again.
- `sparql.py` `SparqlClient(HttpClient)`: one endpoint. `select` (JSON:
  text and bindings), `tsv` and `rows` (TSV streamed to a file), each asked
  again on a bad answer as on a network error; `send` and `update` (one
  POST, the whole JSON answer). A query over `MAX_URL_QUERY` is POSTed.
  Failures are the client's `error` class, worded by `unreachable`,
  `refused` and `malformed`, which `QleverClient` overrides. `tsv_iri` and
  `tsv_literal` read a TSV cell.

A `Fetcher` and a `HarvestProtocol` each hold a client with a session
(`client`; `session` is the client's, and may be given: a harvester gives
its default fetcher its own, and tests give a stand-in). A fetcher's client
carries the source's `fetch_headers` and `Fetcher.user_agent` (None: ours;
`WmFetcher`'s is a browser's). `Fetcher.fetch` keeps its 5 second timeout
(a harvest's fetcher is given the walk's record timeout); a request with
none of its own (the fallbacks in the BnF, DNB, Getty and VIAF fetchers)
has the client's `(10, 60)`. A feed walk's requests go through
`HarvestProtocol.get`: `(CONNECT_TIMEOUT, READ_TIMEOUT[kind])` (10 s to
connect; 120 s for a collection, page or PMH list, 30 s for an item or
record), and a collection, page or list that raises one of `TRANSIENT` is
asked again `RETRIES` times after the `RETRY_WAIT` seconds (10, then 30),
by the protocol client's `retrying`. Whether a URL belongs to the feed
(`site_of`, `on_site`: the collection's registrable domain) is the walk's
rule, checked before a page or record is asked for. Before the client, a
fetcher and a feed walk sent the `requests` library's own `User-Agent`,
which Wikimedia's sites, ORCID and VIAF refuse (403).

Not yet done: the fetchers of BnF, DNB, Getty and VIAF each rewrite
`Fetcher.fetch`'s request and status handling; splitting the base into
hooks they override is the rest of this work.

## `process/base/uploader.py`, `process/tasks/upload_task.py`, `cli/upload.py`

files sent off this machine: a `"type": "upload"` record (`cfgs.uploads`; pipeline-configs
`subs/uploads_cache/`, disableable) is one reason, its uploader (`uploaderClass`, default
`FileUploader`: `from` a directory setting (`DIRECTORIES`), `path`, `include` / `exclude` globs,
`io.wanted`)
decides which files go (`get_uploads`, in the driver; may make them first), as a downloader decides
what a source needs, and the transfer for `dest` (`network.base.transfer_for`: `S3Transfer.upload`, the
machine's own credentials) moves them; `dest` is `s3://bucket/prefix/` with `{name}` / `{machine}`
(the machine alias) / `{host}` / `{date}` / `{token}` filled in once (`destination`); `finish` runs
in the driver once all of an uploader's uploads arrived; `process` returns `(files, bytes)`, and
what else it counts goes in `tally` (`{what: n}`: `WikidataTransfer.upload(tally=)`, its `TALLY`
names, a failed upload's too), summed by `UploadManager.summary` into the run's last line
(`cli/upload.summary_line`); `get_uploads` raising `NothingDue` (all
of it sent already) is logged and succeeds; `check_writable`; `stale`; `reads_build` (refuses while
a build runs by hand, `--force`; with `needs_review`, left out of `--all`);
`config_checks.UploadCheck` (`common_problems`: `after` one of `BUILD_PHASES`, `required`).
`IdmapBackupUploader` (docs/rebuild.md "Backing up the idmap"; pipeline-configs `idmap_backup`,
`dest` `s3://yale-lux-data/backup/{machine}/idmap/`, `after` identify, `required`): reads the map's
`change_marker` (postgres `IdMap.change_marker`: `pg_stat_all_tables` ins/upd/del and the tables'
oid and file node, no cost to writes, errs towards changed), a native backup in
`<backup_dir>/offsite/<name>/<map>-<UTC>/` with the marker and token in its manifest, sent with
`manifest.json` last and `signature.json` (`key_name`: the record's name, a dot and the
machine's alias, so each machine its own key; checked first: a backup it cannot sign is not made)
just before it, then `finish` writes `<dest>latest-<map>.json` and prunes to `keep`
(2); `--file` checks the signature, or signs a backup made before backups were signed;
`verify_backup(cfgs, backup, entry, allow_unsigned)` (what `lux restore` asks of an idmap entry:
signed by any upload record of the class on any machine, `record_names` with `aliased`, one
disabled here too, covering the manifest and the entry's files); `stale` compares the marker with the pointer's; `idmap_backups`, `backup_reminder` (logged by `lux
restore` of a map and `pg-maintain --expire-yuids`). `UploadSignature(name)`: an upload record's
key, `~/.lux/keys/<name>.key` (`lux_home_file`; 32 random bytes in hex, 0600 in a 0700 directory,
made by `sign` the first time, written under a temporary name and linked into place, never
replaced, and on a filesystem without hard links a `RuntimeError` saying so, with no fallback;
`key()` refuses one that is another user's or open to others, or in such a directory),
`sign(dir, token)` writes `signature.json` there (`SIGNATURE`: the version, the key's name, the
directory's name, the token, the SHA-256 of every file below and an HMAC-SHA256 of all of them),
`verify(dir, token, required, keys, allow_unsigned=False, exact=False, aliased=False)` refuses a
wrong or malformed signature always (a `RuntimeError`), a key not accepted (`accepts`: in `keys`,
`BaseUploader.record_names`, the upload records of a class, disabled ones too; with `aliased` also
`<key>.<alias>`), with `exact` a file it does not list, and, unless `allow_unsigned`, a missing
signature or one whose key is not on this machine (allowed, it checks the files and the token
against the signature and returns None, at a warning); the files signed keep their formats (the Wikidata plans, the idmap backups). `lux upload --type NAME|--all [--list]
[--check] [--build-check --phases P,..]`; each upload checks it can write before it makes anything
(`UploadManager.prepare_single`), and `--type NAME --file PATH` sends what a failed upload made
instead of making it again (`BaseUploader.uploads_from`: the idmap backup's directory, its
manifest's marker) (`needs_configs = False`, workers read the configuration uninstantiated:
`TaskManager.instantiate_configs`; `UploadManager`: uploads spread over the workers, a failure
counted, exit non-zero; `--check` also reports stale; `build_check`: no idmap backup or a `required`
upload not writable or stale an error, another the phases run a warning)

## `storage/idmap/abstract.py`

the maps' interfaces, as `AbstractCache` is the caches': `AbstractMap` (required: `get`, `set`,
`delete`, `has_item`, `iter_keys`, `clear`, `__len__`; the dict methods, `keys`, `update`, `commit`,
`shutdown`, `close` (nothing), `iter_items` (`iter_keys` + `get`), `is_empty` (a first key) have
defaults; class attributes any map answers: `portable_registry` (True on the memory and Postgres
idmaps: `PortableIdMap`), `master_name` (the subsidiary's master, else None)) and `AbstractIdmap`
(`mint`, `assign_bulk` too; `get_multi(keys, chunk, strict=False)` (`strict` raises on a failed
lookup where a map can fail: Postgres, subsidiary; ignored by default; `lux update` and identify
ask it), `get_cluster`, `has_update_token_multi` (`has_update_token` per key) by default;
`optimize`, `disable_memory_cache`, `enable_memory_cache` do nothing by default; the shortened
keys, `_set_prefixes`; `_typed_key`, `_new_yuid`; `is_token`, `token_date`, `read_update_token`,
`update_token_path`). The member set `get` returns is the caller's
own to change; `get_cluster`'s and `get_multi`'s may be the memory cache's. The Postgres map has
one `get` (the memory cache and that copy); what it looks a key up in is `_resolve(key, ikey)`,
which the subsidiary map overrides to copy the master's class in on a miss. What only some maps can do is not stubbed
(the module docstring lists it, `tests/test_idmap_abstract.py` pins both lists): native backup,
`backup_refused`, `change_marker`, the portable registry's methods, identify's optional hooks
(`dump_registry`, `record_presence`, `record_member_presence`), a queue's, a subsidiary's
`standing`, which callers find with `getattr`; Postgres maintenance, which `pg_maintain` asks
`isinstance` of

The filesystem idmap (`storage/idmap/filesystem.py`) keeps a YUID's member list only through `mint`:
`FsMap.set` stores the value alone, and it has no `assign_bulk` (the abstract one raises) or
`delete_empty_yuids`, so identify cannot run on it. Tests of the whole chain use
`storage.idmap.memory.IdMap`, which persists nothing.

## `storage/postgres/base.py`, `storage/portable.py`

`PostgresStorage`, the second base class of every store kept in Postgres (`PooledCache`, `IdMap`,
`ReferenceMap`, `NetworkOperationMap`): `backup_tables` (the subclass's), `_retrying` and
`_deadlock_wait` (a statement a deadlock stopped is run again; `deadlock_retries` 5,
`deadlock_backoff` 0.05, config keys on the store or the cache defaults, `_read_settings`),
`_own_connection`, `_streaming`, `backup` / `restore` / `backup_size` / `check_files` (`pg-copy`),
`_replace_rows` (indexes dropped, truncated, COPYed, rebuilt in one transaction). Connections:
`connection_settings` (what to connect with, from a cache's record or the cache defaults, a map's
`pg*` keys winning), `shared_connection` (the maps': one in autocommit a process per target and tag)
and `ConnectionPool` (the caches': one to write on, one for server-side cursors;
`storage/cache/postgres.PoolManager` extends it with the writes held back), `usable`. Tables: a
store's `TABLES` and `INDEXES` (SQL formatted with `_schema_names`), run by `_ensure_schema` only
when a table of `backup_tables` is missing, safe with every worker opening the store at once;
`_has_table`, `_has_column`. `PortableCopy` (`of(store, kind, format)`: `PortableMap`,
`PortableCache`, `PortableIdMap` for a map whose `portable_registry` is True; reads through
`iter_items` and the commit hooks of `AbstractCache` / `AbstractMap`; an index has none and is copied as its file, `--portable` or not:
`artifacts.indexes.IndexFile`), the `jsonl` / `idmap-jsonl` formats. The formats, file names and
class paths in a manifest must not change: idmap backups in S3 name them

## `process/backup.py`, `cli/_targets.py`

`Backup`, one directory of stores' files and its `manifest.json` (`new`, `check_space`,
`add`, `finish` writes the manifest last; `open`, `check_restorable`, `restore`, `verify`;
`refused`, `is_finished`, `describe`), shared by `lux backup`, `lux restore` and
`IdmapBackupUploader`; how a store becomes files is the store's (`storage/postgres/base.py`, LMDB)
or `PortableCopy`'s; native `pg-copy` (Postgres caches, idmap, reference maps; restore drops and
rebuilds indexes in one transaction) and `lmdb-copy`, else portable `jsonl` / `idmap-jsonl`;
`backup_refused()` on the subsidiary idmap. `_targets` is the `--source`/`--map`/`--index`
resolution `counts`, `clear` and backup share

## `cli/backup.py`, `restore.py`

`lux backup` / `lux restore` (`BaseHandler`s, sequential): `<dest>/<label>/` + `manifest.json`
written last; `--all`, `--portable`, `--verify`, free-space check; restore resolves and checks
everything first, needs `--force` for the idmap and non-empty stores, and restores the idmap only
from a backup an idmap backup upload signed (`IdmapBackupUploader.verify_backup`; unsigned with
`--allow-unsigned`, a wrong signature never); both refuse while building.
Optional `backup_dir` (falls back to `<data_dir>/backups`)

## `cli/_steps.py`

`StepsHandler`, the base of `lux build` and `lux update`: a command whose steps are `lux` commands,
each a process and a run in the command's directory. It has a step's argv (`lux`: which global
options it is given), the parent it is told (`step_env`), the record's `steps`, the uploads' check
before the first step (`check_uploads`) and the uploads after one (`upload_step`), and the loop
(`run_steps`): a failed step stops it unless `carry_on`, a failed upload does not but the run ends
failed. A subclass gives `steps` and `step_names`, checks what it must in `process` then calls
`start` and `run_steps`, and adds to the loop through `before_step`, `step_ended`, `after_step`,
`finished` and `status`.

## `cli/build.py`

`lux build`, a `StepsHandler`: a whole build as one command. Phases `clear` (`--clear` only: `lux clear --source <the
build's --source, default all>`, `--refs`, `new-token`), `artifacts` (`lux artifact --stale --type
google_sheets`, prefix `P/artifacts`: every stale artifact and the curators' sheet, stale or not,
each store compiled once; no `--type` without a `google_sheets` record (`sheet_configured`); a
failure, the sheet's too, carries on unless an artifact is left unusable), `reconcile`
(`--no-finish`, and `--fresh` after this build's clear), `identify` (the one-shot steps `lux
identify`, `lux metatypes`, `lux write-refs`, prefixes `P/identify`, `P/metatypes`, `P/write-refs`),
`merge`, `portal`, `export`, each a `lux` subprocess (`python -m lux_pipeline.cli._entry`), never a
root script; `--from`/`--to`/`--skip`/`--dry-run`; global options forwarded, `--prefix P` makes
every step the run `P/<phase>` in the build's directory, the one-shot ones too (`P/clear`,
`P/clear-refs`, `P/new-token`, `P/artifacts`, `P/portal`; the export phase is `lux export --type
marklogic`, `--type refs,nt` and `--format lmdb`: `P/export`, `P/export-triples`, `P/export-lmdb`),
so each is a run with a log and a record and `lux watch P` passes from one to the next; the build
itself logs to `P/driver.log`; the phases' own clean-up is theirs (`clear_stale` in the reconcile
and export managers: stale `metatypes-*.json` and `assertions-*.tsv`, the type's
`export_*_<n>.jsonl*`, only on a run over every slice); without a full `--clear` refuses (`--force`)
when a store applied as records are mapped (`MAPPING_STORES`) differs from the versions in the
run.json of the last build that reconciled (`previous_build`, `check_mapped_versions`; compared by
`content`, `stores.base.content_digest` of the entries, which `artifact_versions` adds for them: a
file's md5 changes every compile; before the first phase and after the artifacts phase; no such
record, no check); after a phase, the upload records whose `after` names it, `lux upload --type ...`
in `P/upload-<phase>` (a failure carries on, the build ends failed); before the first phase `lux
upload --build-check` (`P/upload-check`, `run_check`; tests stub it in conftest `_uploads_ready`)
refuses it unless `--force`; appends to `<log_dir>/pipeline_process_status.txt`; at its end (not
when it stops in a step) writes `lux --no-ui timing-report` to `<log_dir>/timing-report.txt`
(`write_timing_report`; a problem is a warning); `needs_configs = False`, so the driver never opens
the idmap

## `cli/update.py`, `process/update/`

docs/update.md. `process/update/work.py` `WorkDir(path)` is
`P/work`, a `WorkFiles` (the assertion logs, metatypes and `reference_uris.txt` named as a build's,
`assertion_files()`): every other file's name (`CHANGES`, `DELETED`, `IDENTITY`, `MERGE_LIST`, `CASCADE*`, `EXPORT`)
and the reading and writing of them (`read(name, missing=)`: no `missing`, no file, an error;
`write`, `merge_list`, `built`, `clusters_left`), `of(prefix)`, `label`. `base.py` `UpdateStep(cfgs,
work, idmap=, graph=)` is one step: `run`, what the records say of it (`own_record(result)` for the
step's own run, `update_record(work)` for the update's, read from the files, since the step ran in
another process; `nothing_more`), and the reads of the dataset the steps share, every one of the map
strict (`yuids_of`, `members_of`, `member_keys`, `merged_rows`, `graph_lines`). A subclass a module,
listed by name in `steps.py` `STEPS`; reconcile has none. A new step is a subclass there, a name in
`cli/update.STEPS` and, when it runs as `lux update --step`, in `OWN_STEPS`.

`lux update`, an incremental update, is a `StepsHandler` like `lux build` (`needs_configs = False`; every step a `lux` child in `P/<step>`,
`run.json` with `steps`, `current`, `changes` per source, `counts`, `change_logs`;
`--from`/`--to`/`--dry-run`). Steps `STEPS`: `changes`, `identify` and `cascade` are `lux update
--step S --work-dir P/work` (`process_step`, a record with `step`), `reconcile` is `lux reconcile
--work-dir P/work` (`ReconcileManager.work_dir`: `changed_records` from `changes.json`, each
source's list sliced across the workers (`[n::max_workers]`) through `select_sources` one source at
a time, `fresh`, no tail, `clear_reference_queues` (release claims, empty `all_refs` and
`done_refs`) first, `clear_stale` of the work dir only), the `identify` step ends with
`ReferenceManager(work_dir=).merge_metatypes(into_existing=True)` (the update's slices folded into
`<data_dir>/metatypes.json`, the build's entries kept, written by rename, slices kept; a build's
call without it unchanged: replaces the file, removes the slices), `merge` is `lux merge --work-dir
P/work --live-idmap` (a worker step; `MergeManager.work_dir`: the driver's `plan` runs
`process/update/merge.py` `MergeStep`, then each worker calls the unchanged `merge_slice` once a
source with its share (`[n::max_workers]`) of that source's internal record list (the `--recid`
path), the last call with `do_references` over `P/work/reference_uris.txt`
(`merge_slice(work_dir=)`, `ReferenceManager(work_dir=)` only when given); refuses
`--recid`/`--only-refs`/`--no-refs`/`--resume`/`--my-worker`); `export` is `lux update --step
export` (`process/update/export.py` `ExportStep`, one process): the built YUIDs (`to_merge.txt`
less `cascade.json`'s `deleted`, a merged row each, else `missing`) and the deleted to six files in
`<exports_dir>/updates/` named for the run's label (`WorkDir.label`, `PatchFiles`):
`update_<label>.jsonl.gz` (the MarkLogic mapper's documents, as `export_slice` writes them),
`_records.jsonl.gz` (the merged rows' `data` as they are, `dumps`, written before either mapper's
copy: the text an LMDB distribution store holds, to upsert into the QLever middle tier's store under
the UUID of `id`), `_deletes.txt` (YUID URIs: MarkLogic's documents and the record store's keys to
delete), `.ru.gz` (SPARQL Update for the discovery QLever, gzipped: DELETE of each subject, `INSERT
DATA` of `QleverMapper.transform`'s triples, `batch_size` records a pair), `_refs.ru.gz` (the
reference graph's, gzipped, the text `ReferenceGraph.remove` / `replace` send, both through
`QleverStorage.remove_updates` / `replace_updates`), each a `Replacing` (`<name>.<pid>.tmp`) renamed once all are written,
then `update_<label>.json` (`manifest`: label, created, each other file's basename and size, the
counts; renamed last, an earlier one removed first); `export.json`, read into the record's `counts`,
`exports` and `change_logs.done`. Refuses before the first step while a build runs, when the
reference graph does not answer or `check` says error (stale is one; `check_ready`; `QLEVER_MISSING` only
when it does not answer), with no update token; `Runs.refuse_while_building` also refuses while
the driver of a `lux build` or `lux update` (`DRIVER_COMMANDS`) is alive with its record unfinished
(`progress.Runs.drivers`; the run this process is a step of, `LUX_PARENT_RUN`, and its own pid
excluded), so build and update refuse each other. The uploads run as a build's (`uploads_after`):
before the first step `lux upload --build-check --phases update` (`P/upload-check`, `run_check`,
stubbed by conftest `_uploads_ready`; refuses unless `--force`), after identify the idmap backups
(`P/upload-identify`), after export the records with `after: update` (`uploader.UPDATE_PHASE`;
`UPLOAD_AFTER` is what `after` may be) through `uploader.UpdatePatchUploader` (`P/upload-export`:
the files `P/work/export.json` names, the update found through `LUX_PARENT_RUN`, or `lux upload
--type NAME --file P` by hand); a failed upload step carries on and the update ends failed.
Everything an update writes is under `P/work`: `reconcile_slice`, `AssertionLog`, `IdentityResolver`,
`ReferenceManager`, `write_refs` and `WorkFiles.for_run` take `work_dir=None` (None: `temp_dir`, a
build's, unchanged); `resolve_identity` reads `temp_dir`'s assertion logs whatever the resolver's
`work_dir`.
`process/update/changes.py` `ChangesStep`: `ChangeLog.take` per internal source (label the run's
time, `_2`... on a clash) plus `taken`, external logs to done unread, `fold` (newest `time` wins,
read order breaks ties), `resolve_deleted` (`member_keys`: `make_qua`, or the namespace plus
identifier with every `ok_record_types` class; `live_cluster`; every update lookup is
`get_multi(..., strict=True)` (`AbstractIdmap`'s parameter, honoured by the Postgres and
subsidiary maps), so a failed query raises instead of reading as no YUID; unknown: `identity` event
`delete_unknown`), `changes.json` / `deleted.json`; an empty set moves the taken files to done and
clears nothing. `process/update/identify.py` `IdentifyStep` ->
`IdentityResolver.apply_incremental(deleted, files=)`: deletes first, `_sort`/`_aggregate_edges`,
expansion with every touched live cluster (unioned before `_constrained_union`, so never split),
`load_diff_pairs` over the whole set, refused links as `diffs` events `via: update`
(`report_conflicts(**fields)`), `_best_claim` winner keeps its YUID, others absorbed, `_mint_free`
mints only where no member held a YUID and never one another cluster holds; writes only
`assign_bulk` and `delete`; `identity.json`, written `state: applying` just before the map
(`before_write`) and `applied` after: `changed_clusters` only the clusters whose members' YUIDs
changed or that lost a deleted member, `touched` the count of the rest too (`clusters` listed up to
`TOUCHED_LISTED`); a rerun keeps the earlier `changed_clusters`, `absorbed`, `deleted_members`,
`new_yuids` (`with_previous`). `process/update/merge.py` `MergeStep` (`affected`:
`changed_clusters`, each changed record's cluster (`changed_record_keys`: its recordcache row's
class, else every class), each `deleted.json` cluster with members left unless absorbed,
`graph.inbound` of each absorbed YUID; a rerun adds the earlier list; memberless and absorbed YUIDs
never built; strict reads, `members_of`): base = `ClusterClaims`'s internal member, else
`external_base` (`ClusterClaims.pref_order`, the order the references pass tries, first in its
recordcache; advisory: the pass also needs it to reidentify into the cluster), `to_merge.txt`
(`<yuid>\t<base>`, `WorkDir.merge_list`) and `P/work/reference_uris.txt` (`0|<yuid>|<base>`) for the
externally based. `process/update/cascade.py` `CascadeStep`: D0 = absorbed + emptied (strict); candidates =
old graph targets a built record (read back from the merged recordcache, `graph_lines` /
`RecordGraph`) no longer references, D0's targets, built records with no internal member;
`cascade-plan.json` written before `graph.remove(D0)` / `graph.replace(built)`; never deleted:
`Config.global_keys` (also used by `cache_globals`) and the `marklogic` record's mapper class's
`NON_GLOBAL_EXTERNALS` (`MlMapper` class attribute, read via `importObject`, never built), looked up
strictly; worklist by `reachable` (its first query also asks whether the record is internal itself,
so no separate `is_internal`); `cascade.jsonl` a decision a line (`DecisionLog`; deletions with their `targets`, so
a rerun takes up a half-applied graph: `EarlierAttempt`); merged recordcache rows of D0 and the
deleted removed, the idmap never touched; `cascade.json`. The taken change logs are moved to
`changes/done/` by the export step once its six files are in place (one already there is fine), so
an update that stops before then leaves them for the next

## `artifacts/ai.py`, `artifacts/ai_links.py`, `artifacts/ai_classes.py`

docs/ai-artifacts.md: AI results from chai-engine, one artifact per task. `AiResults` (record:
`task`, `versions`, optional `chai` (the `LUX_` variable holding the connection string, default
`LUX_CHAI_DSN`, a machine setting in `config_schema.SETTINGS`), `valueSchema`, `processorClass`; one `.lmdb`
file) reads chai's `lux_results` view (`ChaiSource`: one read-only repeatable-read transaction,
`clock`, `current`, `changes(since)`, `rejected(since)`, `newer`; tests stub it by patching
`AiResults.open_chai`): the first make a full pull, later ones copy the published file and apply
what chai made or rejected since the last pull's clock less `OVERLAP` (a correction's `previous_id`
drops what it replaces, a null value is a retraction, a `rejected` flag drops; idempotent), `--full`
(`lux artifact --type NAME --full`) or a changed `basis` (task, versions, valueSchema) a full pull
again. Rows breaking the contract are left out by reason (`REASONS`: `subject_is_yuid`,
`subject_not_a_record`, `subject_not_canonical`, `version`, `empty`, `schema`), kept in the file's
meta until a full pull. The file: `values` (subject -> zlib JSON `[{id, value}]`), `ids` (chai id ->
subject), `meta`; `AiStore` reads it. The manifest's `from` says what a make did. `changed` asks
chai (5 s, silent when it cannot), `blocker_steps` when the setting is unset. `--read FILE`
(`reads_file`) makes it from a JSONL dump of the view's rows (`DumpSource`; `psql -At`, not
`\copy`): the frozen final dump, or a machine with no chai; one made from a dump is made again from
that file (`meta.dump`, `from.file`), never chai, until `--full`, and is stale when the dump is gone
or changed. `AiProcessor` (`combine`, `items`, `origin`, the member methods; `required_keys` /
`optional_keys` / `record_problems`, through `AiResults.extra_keys` for `lux config check`;
`value_schema`, used when the record has no `valueSchema`; `value_problem(value)`, a valid value left
out at pull, its reason one of `REASONS`) is what the values do:
`AiResults.judgments` / `fix_rows` / `table_rows` / `pairs` hand its entries to the stores.
`ai_links.Links` (pipeline-configs `ai_links`, a `pairs` member in place of `llm_matches`):
`{relation: sameAs|differentFrom, other, confidence?}` values as `equivs` / `diffs` pairs, origin
`{artifact, id}`, optional `minConfidence` (0 to 1, as is a value's `confidence`), each relation to
each record once; a `sameAs` whose `other` is not a canonical record of a configured source
(`split_uri` finds one: `canonicalize` alone keeps `other_external_matches` URIs) is left out at
pull (`value_problem`: `other_not_a_record`, `other_not_canonical`). An `AiResults` file's row count
is its values, not its subjects (what `maxShrink` / `maxGrowth` judge).
`ai_classes.ClassOverride` (task `class_override`; no pipeline-configs record until chai has the
task): `{class, was, confidence?}` values, both in `RECORD_CLASSES` (checked by its `value_schema`
as pulled), as `entity_judgments` judgments `{type, replaces: was}`, the newest at or above
`minConfidence` (`ai.at_confidence`, `min_confidence_problems`, shared with `Links`).
`ai_artifacts`, `ai_store`, `values_for`: `records.Journey`'s `ai`, shown by `lux show`

## `sources/japan/`, `artifacts/ndl.py`

Japan's (NDL's) authorities: `japansh`, the subject headings, from the bulk RDF zip
(`JapanShLoader`, container `ndlrdf`: each concept stored as the JSON NDL's site gives, what the
fetcher stores; the `ndlna` places and bodies in the file left out), topical headings only, LCSH
`closeMatch` not an equivalent (`JapanShMapper`). Wikidata's P349 names a name or a subject and does
not say which, so `EQUIVALENT_URIS` always makes the `ndlna` URI and `SubjectRedirects`
(`ndl_subject_redirects`, an `entity_judgments` member, `sources` japansh) renames each id in
japansh's datacache to `ndlsh`.

The names (`japan`, `JapanLoader`, `zip/marc/raw`) are JAPAN/MARC (A), MARC 21 in a zip that NDL
sends on request: `NameRecord` makes each record NDL's JSON too (checked against its site), with the
uncertain dates the site leaves out, and `Loader.record_time` stores NDL's own time of change as the
row's `record_time`. `JapanMapper`: people, families, bodies and places; works and subdivided
headings (`--` in the label) are not mapped. The records of a person's other names (real name, pen
name, ...) are equivalents, a body's earlier and later names are not (`attributed_by`), nor is an
unlabelled link (`related`). The `marc` container is the
base `Loader`'s, for any library's MARC: `process/utils/marc.py` (`records`, `MarcRecord`, parsed
when first read; `json` is MARC-in-JSON, stored under the 001 unless the loader's
`post_process_marc` makes something else).

`lux harvest --source japan` (`harvester.py`, `JapanProtocol`): NDL's weekly files of new, changed
and deleted records, linked from a page of its site for a year. Read newest first, a record's newest
change counting, until one has nothing the datacache lacks (by `record_time`); then applied oldest
first

## `artifacts/rules/`, `artifacts/stores/rule_tables.py`

docs/artifacts.md "Record rules": `"type": "rule"` records (`cfgs.rules`; pipeline-configs
`subs/rules_cache/`): `ruleClass` (`artifacts/rules/base.py` `Rule`: `classes`, `value_kind`,
`keys(data)`, `apply(data, found)`, `table_row` checks a table row when the store is compiled),
`table`, `sources` (required), `classes`, `mode` (`replace` / `add_if_none`);
`config_checks.RuleCheck`. Tables are the `rule_tables` store (`artifacts/stores/rule_tables.py`
`RuleTables` from members' `table_rows` `(table, key, value[, origin])`, keyed `<table>:<key>`;
`TableStore.lookup`). `Mapper.apply_rules` in `post_mapping` after the judgments, before the record
fixes (`RuleSet` per source and class, one `get_many`). `artifacts/rules/places.py`
`ParentheticalPlace`: first primary name else `_label`, the parenthetical (punctuation after it
ignored) looked up whole then by the library parser (`parent_of`), `part_of` set; the LCNAF and
library mappers' own code removed; `ParentheticalPlaceType` adds `classified_as` from table
`parenthetical_place_types` for each piece (`candidates`) it knows (`append` / `add_if_none`). Both
tables are generated by `artifacts/places.py` `PlaceParentheticals` (`place_parentheticals`,
`sources` ils, lcnaf, lcsh, wikidata; before the sheet in `rule_tables`, so a sheet row wins): the
library's Place parentheticals, each piece a type from `artifacts/data/place_types.csv`, else looked
up (as written or via `artifacts/data/place_aliases.csv`, LC abbreviations and ambiguous names ->
headings) in the `reconcile_label` indexes of LCNAF then LCSH, exactly, else the one Place heading
`<piece> (...)` (`Lmdb.items_with_prefix`); the parent the one TGN its LC record links to, else the
one P1667 of its Wikidata items (wikidata datacache), else the LC record; a third file,
`unresolved.tsv`, the parentheticals with no parent. A class's `modes` (first the default;
`replace`, `add_if_none`, `append`) and own keys (`required_keys`, `optional_keys`, `option`; a key
ending `Class` is a class path, so `referenceType`). `artifacts/rules/periods.py`
`PeriodComponents`: the LCSH mapper maps blank-node components as id-less Period placeholders, the
rule fills them from `periods_by_name` by label (lower-cased; `yul:` the library node) or drops
`created_by`, and `LcshMapper.post_mapping` drops any left (`drop_unresolved`).
`artifacts/rules/identifiers.py` `IdentifierLookup` (`prefix`, `referenceType`, `property`):
`ils_ycba_objects` / `ils_ycba_exhibitions` add `about` links from an `ils:yul:` number; the library
mapper reads no CSVs. Tables made outside are `artifacts/copied.py` `TableFile` members (`tables`
{file: table}; JSON object or CSV key, values), or `TableDownload` (the same over `Download`'s
keys): `ils_ycba_links`, YCBA's CSVs from S3, keyed by Alma MMS id as the `ils:yul:` identifiers
are. `periods_by_name` is generated: `artifacts/periods.py` `PeriodsByName` (`sources` ils, lcsh)
reads the library's Period records and LCSH's `madsrdf:Temporal` component labels and period
records, keys each name by the span it says (`process/utils/period_spans.py` `span_key` /
`name_key`: `1800-1900` = `19th century`), writes the table (LCSH labels only, the lowest library
URI, else LCSH's record) and `equivs` pairs of the records with one key; a member of `rule_tables`
and `pairs`

## `process/sheets.py`, `artifacts/sheets.py`

the curators' sheet, made by `lux artifact --type google_sheets` (the
old `google-sames-diffs.py`; nothing is loaded into an index).
`SheetImport` is the process (tabs Same As / Different From / Fixes / Replacements / Parenthetical
Places; `fetch(out_dir, keep)` reads every tab, then writes `SHEET_FILES`
(`sameAs|differentFrom/google.csv`, each pair with its sheet row as a third column,
`xpath_fixes.json`, `replacements.json`: the Replacements tab's checked rows, `parse_replacements`,
A URI, B replace with (URI, `none`, blank), C class, bad rows in the manifest's `left_out`, an
`entity_judgments` member through `SheetArtifact.judgments`; it replaced `stupid_table.json`;
`parenthetical_places.json`: the Parenthetical Places tab, A the text in a place name's parentheses,
B the place URI, the `parenthetical_places` rule table through `SheetArtifact.table_rows`; a record
listing only some `SHEET_FILES` keeps only those tabs), a tab missing keeping the previous file;
`made_from()` says which spreadsheet (and `SheetArtifact.diff` adds `diff`: each file's rows added and
removed against the published one, `row_set`, logged per tab); the files are the `google_sheets` artifact (`ARTIFACT`;
`artifacts/sheets.py` `SheetArtifact`, the sheet is `LUX_GOOGLE_SHEET_ID` (`Config.google_sheet_id`,
a machine setting in `config_schema.SETTINGS`, never in the public configuration) else
`<data_dir>/google_sheet_id.txt` with a warning; read as the service account whose key file
`LUX_GOOGLE_SERVICE_ACCOUNT` names (`sheets.service_account_path`: `~` expanded, relative under
`data_dir`; the sheet shared with its email; a 403/404 says so), else as a person with
`~/.lux/google-token.json` / `google-credentials.json` (`sheets.oauth_paths`; nothing in `data_dir`
is read; a new token always written to `~/.lux`, 0600: `write_secret`); the key file, the token and
the client file must each be their owner's alone, else the read stops with the `chmod 600` to run
(`process/utils/io.check_private`, beside `write_private`; the Wikidata bot's credentials use it too); no `google_sheets` record means no sheet: nothing
fetched (`--read` has no artifact to make), nothing made, and `lux build` does not ask for it
(`build.sheet_configured`); `lux artifact --type google_sheets` makes it, then the stores it is a
member of (`record_fixes`, `pairs`, `entity_judgments`, `rule_tables`: `make_order`), `--read PATH`
passed as the generator's `params` `{"file"}` (only a generator with `reads_file` takes one), the
manifest's `from` the sheet id or the file's path and md5; `lux build`'s artifacts phase makes it
every build, stale or not (the curators change the sheet), does not refuse on it never made when
that phase runs (`build.made_by_phases`), and records its version again after that phase); its files
are read only as members: the Fixes tab of `record_fixes` (`SheetArtifact.fix_rows`, each fix with
its sheet `row`), the two CSVs of `pairs` (`SheetArtifact.pairs`, origin the sheet row)); a format
subclass only implements `read_rows(name, last_col)` (and `open`/`close`/`describe`):
`GoogleSheetImport` (default; `.[google]` extra), `XlsxSheetImport` (`.[xlsx]`, openpyxl),
`CsvSheetImport` (a directory of `<tab name>.csv`). `sheet_import(cfgs, path)` picks one; `lux
artifact --type google_sheets --read` selects a file. Optional libraries are imported in `open`

## `process/phases/portal.py`, `cli/portal.py`

`lux portal`: `post-build-portal.py`, as one class, `PortalTagger(cfgs, workers=None)` (workers
default to two thirds of the cpus; `run(sources=None)` the whole step, returning `(reached,
tagged)`). The portals are configuration, not code: the classmethod `PortalTagger.sources` reads
every internal source with `"portal": true` (tag = the source's name) or `"portal": "<tag>"`; none
set tags nothing. Each portal source's records are distance 0 (their YUIDs from the idmap, looked up
as merge does: `roots`, `source_roots` in the pool, from each record's identifier and type alone,
`iter_keys_with_type`); references walked (`walk`, a classmethod; `distances`) to distance 5; the
tags (several joined with `|`) set as `change` in the merged recordcache metadata (`set_tags`); the
MarkLogic and QLever mappers accept the classmethod `PortalTagger.tags` beside their fixed unit
list. Its own spawn process pools (`parallel`, not a `TaskManager`: its workers have no log or
status files); the three worker entry points (`source_roots`, `process_recids`, `set_portal`) stay
module functions, since a spawned process imports them by name, and each builds a `PortalTagger`
from `runtime.get_configs()` and calls a method (`roots`, `references`, `set_tags`). The loops were
moved verbatim: the names they read are bound at the top of each method

## `process/utils/io.py`

small file helpers. The tables of file names the loader and the sniffer both read
(`COMPRESSION_SUFFIXES`, `JSON_EXTENSIONS`, `LINES_EXTENSIONS`, the OS metadata names;
`strip_compression`, `compression_of`, `is_ignored_name`: a name starting with "." is never a
record); `wanted(rel, include, exclude)` and `matches_any` (a glob matches the name or the path,
`fnmatchcase`: the uploader's and the S3 download's globs, the loader's `include`). Files are read
through `open_compressed(path, comp, mode="rb", **text)` (a name or an open binary file; gz, bz2, or
z inflated whole; `"rt"` with `encoding`) or `open_maybe_compressed` (the compression the name
says): the loader's `file_opener`, the sniffer (a `z` peek is inflated only as far as it reads), the
artifacts; `count_lines(fh)` counts an open file for a progress total (-1 for a stream, a gzip or
bz2 wrapper, or `COUNT_LINES_BELOW` bytes and more); `count_file_lines(path, comp)` reads one whole
(a backup's check, an artifact's `line_rows`). A download's `Decompressor` (`network/http.py`)
streams chunk by chunk and stays apart. `lux_home_file(name)`: `~/.lux/<name>`, a person's own settings and secrets (the `.env`, Google's
token, the Wikidata bot's password). Every file the
pipeline writes whole goes through `Replacing`: written as `<path>.<pid>.tmp` (two processes never
share one; still ends `.tmp`, which the uploader skips), renamed onto `path` by `commit`, removed by
`discard`; as a context manager it is the open file (text UTF-8, `"wb"`, `gz=True` at
`compresslevel`), committed when the block ends and discarded if it raises; `mode=None` opens
nothing (the caller writes `tmp`: a copy, a profile's `dump_stats`); `tmp=` names another (a
download's `.part`). `write_json(path, data, dumps=json.dumps, newline=False, **dumps_args)` makes
the text before it opens the file, so data that cannot be written leaves the file as it was; each
caller keeps its own `dumps` and arguments (ujson with `escape_forward_slashes` for an update's work
files, `WorkDir.write`). `write_lines(path, lines)` writes each line and a newline (its directory
made), and `read_json(path)` reads a JSON file back. `write_private` writes a file its owner's alone (0600,
an existing file made so before anything is written) in place, not renamed (the machine's `.env`
may be a link to `~/.lux/default.env`), as UTF-8. `last_lines(path, n)` / `last_line(path)`: a file's last
non-empty lines, from its last 4 KB (a detached run's error, `--background` and the web runner).
Also `md5_file` (another hashlib `algorithm` too), `sha256_file`, `size_text`, `BACKUP_GZIP_LEVEL`.

## `process/utils/host.py`

the machine a run is on, two classes over `/proc`, `/sys`, sysctl and psutil: `Machine` is what may
be used (cpus and memory, capped by a container's cgroup; the storage under a path), for sizing to
it (`lux pg-tune`); `HostCpu` is one reading of the cumulative cpu counters (`read`, `since` an
earlier one, `window`; `as_dict` / `from_dict` for the timing JSON's `host_cpu`), whose `cpus` is
every cpu of the host, capped or not

## `storage/postgres/pg_tune.py`, `cli/pg_tune.py`

`lux pg-tune` (formerly pg-tune.py): `Tuning.measure` makes a `Tuning` from a `Machine` (detected:
`process/utils/host.py`)
and a `Server` (the one the cache defaults point at, read through `PostgresServer` as the stores
connect, no time limit; None when it cannot be); its
recommendations (`Rec`) are a method per group; `report` (the SQL as lines, a `Report`), `pending`
(what `lux testinstall`'s last step warns about; `--skip-pg-tune`); `--sql DIR` writes the
statements as three scripts (`scripts()`, a `SqlScripts`: settings, after the restart, the
pipeline's database; `write`) and prints how to run them on this machine (`instructions`); the
database is the cache defaults'; `--workers` defaults to `max_workers`,
`--idmap-table` to the `idmap_name` map's `tableName`, else its name; needs no configuration

## `storage/postgres/server.py`

`PostgresServer(settings)`: the Postgres the stores talk to, `settings` as
`PostgresStorage.connection_settings` reads them. `from_cache_defaults(rec)` resolves a cache
defaults record's blanks and the samples' placeholders (`USERNAME`, `PASSWORD`, `DBNAME`) to the
operating-system user, as libpq would; `of(cfgs)` is that over `PostgresStorage.cache_defaults`.
`describe()` (`host:port` or `local socket`, database, user: the dashboard's line), `connect(dbname=None,
timeout=5)` (None: no `connect_timeout`, as `pg_tune.Server.inspect` connects), `version_of(cur)`,
`probe()` (testinstall, initialize), `database_status(name)` and `create_database(name)` (initialize;
each tries the configured database, then `postgres`; the name composed with `psycopg2.sql.Identifier`,
after `lux initialize` refused one `StoreName.problem` rejects). Nothing here is a store: no table, no pool

## `storage/lmdb/distribution.py`

LMDB distribution stores: `data` (key -> zlib JSON), `index` (dupsort, class -> blocks of keys in
key order: 30 UUIDs, or NUL-joined text keys up to 500 bytes), `meta` (`b"store"` -> JSON
description); keys 16-byte UUIDs or `<source>:<identifier>` text; `StoreRunWriter` / `StoreRuns`,
`build_store` (in-order merge, `append=True` checked, built in `<path>.tmp`), `DistributionStore`
(reader)

## `cli/pg_maintain.py`

`lux pg-maintain` (mirrors `pg-tune`): `--bloat`, `--drop-time-indexes`, `--identifier-text`
(`VARCHAR(n)` identifier columns of older cache tables to `text`, no rewrite; new tables declare
`text`; reaches every cache with an identifier, the results' `datacache` too,
`PooledCache.identifier_to_text`), `--idmap-indexes [--keep-old-index]`, `--rewrite` (named sources
and `--cache` only), `--expire-yuids DAYS [--dry-run] [--namespace NAMES]` (the idmap's retention
window, narrowed by `--namespace` to source names / URI prefixes / stored `name:` prefixes
(`IdMap.expiry_prefixes`), never reaching the map record's `keepMissing` (a YUID with a member under
one kept whole): YUIDs with `missing_since` before DAYS days ago, deleted with their member rows,
then member URIs with their own `missing_since` before it, and a YUID left with none;
`IdMap.expire_yuids` / `expiry_token`; first `IdMap.expiry_report`, each table's missing rows split
into outside `--namespace` / too recent / kept by `keepMissing` / expiring, as `expiry_lines` with
dates (`AbstractIdmap.token_date`), all `--dry-run` does), `--vacuum`/`--optimize`, run in that order (each logged
with its duration; the expiry's deletes log their progress, `log.LoopProgress`) over
manage-data.py's tables (sources' datacache/recordcache, results' recordcache) narrowed by
`--source`/`--cache`, plus `--map` for vacuum/bloat; a cache that is not a `PostgresStorage`, or a
map that is not the Postgres idmap, is skipped (`_postgres`, one `isinstance`); all but `--bloat`
refuse while building; always a run (`always_a_run`: `<log_dir>/pg-maintain-<time>/driver.log`
without `--prefix`), its report logged, not printed

## `cli/idmap_report.py`

`lux idmap-report [--map NAME] [--diff [--kind K] | --changes [--since T] [--op OP]] [--out FILE]`:
scripts/idmap-subsidiary-report.py as a command, over a subsidiary idmap
(`storage/idmap/subsidiary.py`; docs/subsidiary-idmap.md): the summary (`divergence_summary`, a full
outer join, so not in `lux counts`, which only labels a map `(subsidiary of <master>)`:
`counts.map_master` / `map_label`), `--diff` (`iter_divergence`), `--changes` (`iter_changes`);
refuses a map that is not a subsidiary (`master_name` None). One key's standing is the subsidiary's `standing(key)`
(master's YUID, this map's, `minted_here`, `state`, its `changes(uri=)`; reads the tables, never the
master), in `records.Journey`'s `subsidiary`, `lux show` and the web record page

## `sources/wikidata/uploader.py`

docs/wikidata-ids.md: the Yale LUX IDs (P13591) on Wikidata, two uploads sharing `LuxIdPlans`
(`check_canonical`, `plan_files`, `check_files`: `plan.json`'s `files` entry, `plan.tsv`'s md5 and
size, not `over_limit`; `read_plan`: every row checked by `row_problem`, five cells, `PLAN_ITEM` (`Q123`, as
the planner writes it), an action of `WikidataTransfer.ACTIONS`, `old`/`new` a `sources/wikidata/base.LUX_ID` or empty as `ROW_SHAPES`
says, a ValueError naming the line; `check_signature`; `prune_plans`). `LuxIdPlanner` (`wikidata_ids_plan`, `dest`
`s3://yale-lux-data/wikidata/{machine}/`, `after: update`, `reads_build`) reads what the
bot uploaded (`read_uploads`, from the `wikidata_lux_id_edits` artifact, required, brought up to
date first: `artifacts/wikidata.py` `BotEdits`, a bot's edits to one property, as every account it
ran as (`users`), from Wikidata's contributions API, `<revision, time, item, action, value>` in a
`.tsv.gz`; the first make reads all, a later one copies the published file and appends the edits
since its last row; `perMinute` / `userAgent` keep to Wikidata's limits, `Retry-After` obeyed;
`api` only https on wikidata.org or a subdomain (`is_wikidata_api`, checked and at make); its
record is disabled but on production, as no build reads it), the published records' items
(`read_lux`: `SnapshotIdMap.iter_members("wikidata")`, the snapshot made first when stale, only YUIDs
in the merged recordcache) and Wikidata's values and merged items (`read_wikidata`,
query-next.wikidata.org, its answers in the plan directory while read) into one `WikidataItem`
each, whose `settle` decides a class at a time (records of different classes are all listed; two of
one class, by the ID's first part, are a merge LUX missed: `same_class`, neither listed; a record
more than one item is in is `shared_record`, and nothing of its class changes on those items), and
`make_plan` writes `plan.tsv` / `review.tsv` / `plan.json` to `<data_dir>/wikidata_ids/plan-<UTC>/`
and signs them (`process/base/uploader.UploadSignature`, the record's own key, made the first time
and read before anything else).
A live record's id that LUX has neither another item for nor another record of that class for the
item is `unlinked` (mostly joined through VIAF, no longer a source): left alone and counted,
removed with `--remove-unlinked` (`BaseUploader.options` / `params`). Never re-adds a value gone
since the bot uploaded it, never touches a live record's value the bot did not upload; over
`maxChange` fails, unsent. The directory goes to `<dest>plan-<UTC>/` (`upload_of`, `plan.json`
last); `finish` writes `<dest>latest-plan.json` (plan, url, token, rows, machine) and keeps `keep`
(7) plans here; `--file` sends one again (`check_files`; its signature checked, or made for a plan
from before signing). `check_canonical`: only where the
machine's own environment sets `LUX_CANONICAL_IDMAP` to the idmap in use (the production machine; a
development build's YUIDs must never reach Wikidata). `LuxIdUploader` (`wikidata_ids`, `dest`
`https://www.wikidata.org/`, `plans` the planner's filled-in `dest`): no idmap, no Postgres;
`fetch_latest` reads the pointer and checks it before anything is copied (`check_pointer`: `plan`
a `PLAN_DIR`, `url` exactly `<plans><plan>/`; not older than `state`'s `newest`, the newest
signed plan this machine has checked, in `<data_dir>/wikidata_ids/sender.json`, `STATE`: an
unsigned one taken with `--allow-unsigned` is `plan` but never `newest`); `NothingDue`, nothing
copied, when that `plan` is marked `sent`; otherwise copies the plan to
`incoming/<pid>/<plan>/` (`incoming_dir`; those of runs gone are removed) and checks it there,
the signature first (`check_signature`: the key of a
`LuxIdPlanner` record, `BaseUploader.record_names`, disabled ones too; `exact`, no file it does not
list; for the pointer's token; unsigned only with `--allow-unsigned`, the `allow_unsigned`
option), then `check_files` and the pointer's token; one that fails is removed, one that passes is
moved to `fetched/<plan>/` and pruned to `KEEP_FETCHED` (2, never the one just fetched:
`prune_plans(current=)`); `sent` is the mark `finish` puts in `sender.json` (every upload arrived,
no `--limit`, still the latest; `--remove` needs a mark made with it; never a file in the plan's
directory; never after `--dry-run`, the `dry_run` option, whose `check_writable` logs in to
nothing and whose uploads go to the transfer's `dry_run`). `--file` (`uploads_from`, the planning
machine): `check_plan` (this
machine, this idmap, the idmap's update token unchanged), `check_files` and `check_signature`. `uploads_of`: the rows by
item, removals only with `--remove`, the first `--limit` edits as whole items, in uploads of
`ITEMS_PER_UPLOAD` items, each naming its published plan; `process` sends nothing once the pointer
names a newer plan (`superseded`), else gives them to the transfer with `SUMMARIES` (each ends
`artifacts.wikidata.PLAN_MARK`), the worker's share of `perMinute` and `Run.edits_path`
(`BaseUploader.run_prefix`). `read_uploads`: a removal a plan made (`BotEdits.planned`) takes the
value out of what the bot gave, so it can be put back; one by hand stays. `check_plan` ends with
`check_published_machine`: the plan's `machine` must be the latest published pointer's (`latest`),
and with nothing published, or no `plans`, a `--file` send is refused; no `--force`.

## `sources/wikidata/harvester.py`

`lux harvest --source wikidata` (docs/rebuild.md 1.4): `WikidataHarvester` (`harvesterClass`,
an `OwnFeedHarvester`) over `WikidataProtocol`: the items the last build used (the recordcache's keys,
`export.used_identifiers`; none: a warning), `BATCH` at a time, asked of query-next.wikidata.org for
`schema:dateModified` and compared with the datacache row's `record_time`, which is Wikidata's own
time (`WdLoader` stores the dump's `modified`, the harvest the API's; naive UTC, whole seconds; a
row with microseconds was loaded without one and counts as `DUMP_AGE` older, or as of `--until`), so
no last-harvest time is kept and a stopped harvest resumes. Changed ones are fetched by
`WdFetcher.fetch_many`; a deleted one, and a merged one's old id, is a `delete` (every `##qua` class
in the recordcache: `HarvestChanges.apply` for raw data with no Linked Art type), the
merge's target stored. One worker's work: in two-phase, all of it in phase 2's worker 0.
Wikidata's API is asked through `process/network/wikidata.WikidataApi` (an `HttpClient` with a session).
`AbstractCache.metadata_multi`: one metadata field of many rows in one query

## `process/tasks/validate_task.py`, `cli/validate.py`

`ValidateManager` and `lux validate` (replaces `manage-data.py --validate`): each worker validates
its slice of each `--source`'s `--cache` (default recordcache; default source internal) with
`cfgs.validator`, one JSON line per error in `<prefix>/errors/validate-w<n>.jsonl`; anyOf/oneOf
errors reported by `best_match`'s sub-error (rule `anyOf>...`); summary groups errors by class, rule
and path with list positions as `*`; `--ignore`, `--max-records`, `--strict` (exit 1 on invalid);
missing schemas stop it before any worker

## `process/tasks/refetch_task.py`, `cli/refetch.py`

`RefetchManager` and `lux refetch` (replaces `manage-data.py --reload` and updateExternal.py, both
of which had become no-ops: they set `acquirer.force_rebuild`, unread since the acquirer took
`refetch=`): `acquirer.do_fetch(id, store=True, refetch=True)` for the identifiers each source's
recordcache used (`##qua` stripped; default) or, with `--all-records`, every datacache key; the
worker enables the source's fetcher; `--source` required (`all` = external sources); counts fetched
/ empty / redirected / failed

## `process/change_log.py`

the change log: `lux harvest` only harvests, and `HarvestChanges.apply` (`process/base/harvester.py`, the
harvester's `changes`; phase 2's fetches too) appends each record stored or deleted to `<data_dir>/changes/<source>.jsonl`
(`ChangeLog.record`: `{change: create|update|delete, identifier, uri, type, time}`; create when not
in the datacache before; a delete's uri / type read before the row goes, null for one never
harvested; one locked `write` a line, so workers append to one file) for `lux update`:
`take(source, label)` renames it to `<source>.<label>.jsonl` under the same lock (appends after go
to a new file), `entries`, `done` (to `changes/done/`), `taken`, `pending`. A harvest never opens
the idmap (`HarvestManager`, `ASHarvester.prepare` take none); its summary counts the entries
(`change_counts`).

## `process/base/file_feed.py`, `tests/update_patterns/`

an Activity Streams feed as files, for tests and a small instance: `FileHarvester`
(`harvesterClass`; `own_feed`, so `HarvestManager.maybe_add` takes it with no `activitystreams`)
over `FileASProtocol` (`ASProtocol`'s walk, `fetch_json` reading `collection.json` / `page-<n>.json`
from `feed_dir`: the source's `feedDir` under `data_dir`, else `<data_dir>/feeds/<name>`; nothing
outside it, `inside`) and `FileFetcher` (`records/<identifier>.json`, never the source's network
fetcher); `write_feed(directory, activities, records)`, `activity(change, uri, type, time)`.
`tests/test_update_patterns.py` runs each `tests/update_patterns/*.json` (README.md there: records,
activities, expected deletions / keeps / creations / clusters, `oracle_xfail`): a full build in
process (`lux reconcile`, `lux merge`), `lux harvest` of the file feeds, `lux update --to cascade`,
all-and-only checks, and the oracle, a full build of the changed records over the first build's
idmap (docs/incremental.md, "Testing")

## `cli/viz.py`

`lux viz --recid <from>,<to>` replays one identity's records with debug on (Reconciler,
Collector, source reconcilers) and draws `Reconciler.debug_graph` with netext (`.[ui-extras]`,
imported inside `process`). Rich is used only under `cli/`: `_view.py`, `_timing_view.py`,
`_artifact_view.py`, `viz.py`, `list.py`, `counts.py` (`--table`), `interactive.py`

## `storage/cache/abstract.py`

`AbstractCache`, the cache API contract: required methods raise `NotImplementedError`, the
rest (`get_multi`, `has_multi`, `get_fresh`, `len_estimate`, `is_empty` (a first key), type
iterators, `iter_keys_with_type` (`PooledCache`: two columns, the record never read whole),
`sample(n, typ, since)` (keys for a look, nothing left open: the iteration closed, `end_read`;
`PooledCache.sample` also rolls back its `iterating_conn`, which `end_read` does not touch, or the
connection stays idle in transaction holding the read lock), commit hooks, `close` (nothing), dict
methods) have defaults; `PooledCache` and `FsCache` inherit it, and callers call them without
probing (a test's stand-in is an `AbstractCache`: `tests/cache_doubles.py`). A method's `_key_type`
(None: the cache's own key) is a column name in `PooledCache`'s SQL, so `_key_column` allows only
`PooledCache.KEY_COLUMNS` (`identifier`, `yuid`) and raises `ValueError` before a statement. Backend-only
capabilities stay out: native `backup`/`restore`/`backup_size`, which `process/backup.py` finds
with `getattr`, and Postgres maintenance, which `pg_maintain` asks of a `PostgresStorage`. `FsCache`
keeps times as file mtimes and `refresh_time`/`valid`/`change` in `<key>.json.meta`

## A run's directory

A run is a directory, `<log_dir>/<command>-<timestamp>/` (its "prefix"; every
path in it is named in `progress`, never built by hand). Worker status, log and
timing files are `w<n>.status|.log|.timing` in it, its event logs
`errors/<kind>-w<n>.jsonl` (`lux_pipeline/log.py`) (a reconcile worker also writes
`w<n>.distance`, `dist<TAB>uri##qua<Class>` per reference dropped for being beyond
`max_distance`, opened on the first drop: `Run.distance_path`), and the
driver's own log is `driver.log` (`Run.log_path()`;
`LogTailer` reads it as the worker `progress.DRIVER`, the web UI as worker
`driver`). The first writer makes the directory (`progress.ensure_run_dir`);
`Runs` looks for runs to `RUN_DEPTH` levels below
`log_dir`, so a build's steps too. Runs written flat in `log_dir` before
(`<prefix>.run`, `<prefix>-w<n>.status`) are not read. Beside them the driver writes `run.json`: the command line, host and
pid, planned and final worker count, sources, `parent` (a `lux build`'s
prefix, from `LUX_PARENT_RUN`), start, finish and exit status (130 for an
interrupt). `CommandHandler.process` writes it for every worker command
(not for one `--my-worker` slice) and `_entry.run` re-finishes it when a
command fails after its workers (`RunRecord.for_command`, `finish_from`); `lux build` writes its own with
`phases`, `current` and `steps`, and makes every step the run
`<build prefix>/<phase>` in its directory. A run the web UI starts also has `stdout.log`
(its output) and `"web": true` / `"stdout"` in its record (passed in
`LUX_RUN_EXTRA`); one started with `lux --background` has `stdout.log`
and `"background": true` / `"stdout"`; a signal's negative exit reads as interrupted. The web
UI's own log of what it changed is `<log_dir>/web_actions.log`.
