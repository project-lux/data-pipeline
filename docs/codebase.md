
## Codebase Notes

Ordered from Easiest to Most Diabolical to understand

### Code Layout

Data source specific code is in lux_pipeline/sources/, one directory per source (plus yale/ for Yale units and lux/ for LUX's own outputs). What the Yale units share is a base beside them: `yale/archive_loader.py` for their loaders, `yale/unit_mapper.py` (`UnitMapper`) for their mappers.

`lux_pipeline` is a namespace package: it has no `__init__.py` (`pyproject.toml`, `namespaces = true`), though `cli/`, `web/`, `web/api/`, `web/routers/`, `process/tasks/` and `process/phases/` have one. Every `lux_pipeline` directory on `sys.path` is a portion of the one package, so the modules of two checkouts (a worktree and the editable install) can mix in one process with no error: in a worktree, set `PYTHONPATH` to it.

The rest of the code is divided according to function:

* config.py: read the configuration records and build the components they name
* runtime.py, log.py, progress.py: the per-process configuration, logging, and the progress protocol (below)
* environment.py: an installation's `.env` (`EnvFile`) and `~/.lux` (`EnvHome`)
* cli/: the `lux` command, one module per command
* process/: the work itself
  * base/: only classes a configuration record names in a `*Class` key: the base classes the sources extend (acquirer, downloader, fetcher, harvester, index_loader, loader, mapper, reconciler); `file_feed.py` (an Activity Streams feed read from files, for tests and small instances) and `uploader.py` (which files an upload record sends where)
  * network/: how we talk to other machines, a module per protocol: the transfers that move files (`http.py`, `rsync.py`, `s3.py`, on `base.py`'s `Transfer`) and the clients that ask (`http.py` `HttpClient`, `sparql.py` `SparqlClient`). Nothing here knows of sources; the classes sources instantiate are in base/
  * collector: follow links in records to collect more records
  * reconciler: given a record, find other records that describe the same entity
  * identity_resolver: each reconcile slice's log of assertions (`AssertionLog`), and the identity map resolved from them (`IdentityResolver`)
  * merger: merge records that describe the same entity down to one record
  * reidentifier: rewrite external URIs in a record to internal identifiers
  * reference_manager: manage the references between records (`ReferenceManager`), and what a merged record says in the reference graph (`RecordGraph`)
  * work_files: the files reconcile, identify and merge hand each other (`WorkFiles`), in `temp_dir` for a build and `P/work` for an update (`update/work.py` `WorkDir`, its subclass)
  * backup: one backup, its files and its manifest (`Backup`), for `lux backup`, `lux restore` and the idmap's upload
  * validator: validate the JSON structure of a record
  * phases/, tasks/: the build phases and the managers that run them (below)
  * update/: `lux update`'s own steps, an incremental update (docs/update.md): `changes` (the change set), `identify` (the assertions applied to the live idmap), `merge` (the clusters to build again, built by `lux merge --work-dir`) and `cascade` (the merged records no longer reachable, deleted)
* storage/: caches (Postgres, filesystem; `cache/abstract.py` is the interface they implement), the identity map and the other maps (Postgres, in-memory, a file; `idmap/abstract.py` has their interfaces). A store kept in Postgres is also a `PostgresStorage` (`postgres/base.py`: connections of its own, the retries after a deadlock, native backup); one with no native backup is copied as JSON Lines (`portable.py`). `postgres/` also has the server's tuning (`pg_tune.py`), `qlever/` a store in a QLever index of its own (`base.py` `QleverStorage`; the reference graph, `refgraph.py`), and `lmdb/` everything only LMDB files need: the store (`base.py`), sorted runs, which many workers write and one merges (`runs.py`), the index and the distribution store built from them (`index.py`, `distribution.py`) and holding files in memory (`pinned.py`)
* `docs/sample_config/` is program data, not documentation: the configuration `lux initialize --samples` installs (`cli/initialize.py` `SAMPLES`), which several loader tests read too. It has drifted from pipeline-configs.
* `old/`, beside the package and not part of it: code the pipeline no longer needs but another user might, the Redis stores and the MarkLogic client (`old/README.md`)

The sources each contain:

* fetcher: retrieve a record over the network
* index_loader: what the source's reconciliation indexes hold, read from its datacache records; the indexes are artifacts `lux artifact` makes (docs/artifacts.md, "Source indexes")
* loader: load a cache with records from a dataset dump file
* mapper: transform from raw data into linked art; what several sources' mappers do the same way is a method of the base (`time_span` and `dated_event`: a birth, death, formation or dissolution from a date; Wikidata overrides `time_span` for its dates with a precision)
* reconciler: dataset specific reconciliation details, called from higher level reconciler

There is also at the sources level:

* mapper_utils: utility functions that mappers use


[modules.md](modules.md) is the reference, a section per module: what it holds and the behaviour that is not obvious.

[security.md](security.md) says what the pipeline trusts, what a record from outside can do, and where each credential lives.

### Where new code goes

New code extends the class whose job it is; it is not a stand-alone module of functions. Most are named by a configuration record (a `*Class` key), so a new one needs a record in pipeline-configs, not a new command.

| It ... | It is | Extends |
|---|---|---|
| gets, reads or maps one source's data | that source's fetcher, loader, mapper, ... in `sources/<name>/` | the base of that name in `process/base/` |
| makes a file a build reads, before the build | an artifact (docs/artifacts.md) | `artifacts/base.py` `ArtifactGenerator` |
| compiles several artifacts into one lookup | a store | `artifacts/stores/base.py` `CompiledStore` |
| changes records as they are mapped, from a table | a rule | `artifacts/rules/base.py` `Rule` |
| decides what leaves the machine after a build | an uploader | `process/base/uploader.py` `BaseUploader` |
| moves files or data to or from a kind of place | a transfer | `process/network/` `Transfer` (`base.py`; a module per protocol) |
| asks a web server or a SPARQL endpoint | a client | `process/network/http.py` `HttpClient`, `sparql.py` `SparqlClient` (never `requests` directly) |
| keeps records | a cache | `storage/cache/abstract.py` `AbstractCache` |
| keeps values by key | a map | `storage/idmap/abstract.py` `AbstractMap` |
| says which YUID a URI has | an identity map | `storage/idmap/abstract.py` `AbstractIdmap` |
| keeps anything in Postgres | that, and a Postgres storage: a second base class | `storage/postgres/base.py` `PostgresStorage` |
| keeps triples in a QLever index of its own | a QLever storage | `storage/qlever/base.py` `QleverStorage` |
| spreads work over the workers | a manager, with its command | `process/tasks/_task_manager.py` `TaskManager`, `cli/_handler.py` `CommandHandler` |
| checks a type of configuration record | that type's check | `config_checks.py` `RecordCheck` |
| is one step in one process | a command | `cli/_handler.py` `BaseHandler` |
| runs other `lux` commands in turn | a command | `cli/_steps.py` `StepsHandler` |
| is a page of the web UI | an area (docs/web.md) | `web/api/<area>.py`, `web/routers/<area>.py` |

If nothing here fits, or two things do, ask the system architect (Rob) before writing it.

**A new source** is a record in pipeline-configs `subs/sources_cache/<name>.json` (`type` `internal` or `external`, `namespace`, `matches`, `merge_order`, `input_files` typed for the loader DSL, optionally `fetch`, and the `*Class` keys) and its classes in `sources/<name>/`, each extending the base of its name in `process/base/`. The type is only a role: code groups sources by it (`config.internal`, `config.external`) and names none. An internal source's records start the walk and can be the base of a merged record; an external record is merged only when an internal one reaches it, so the rest of an authority's records make no LUX records. For Wikidata to link to it, the source needs an entry in each of `sources/wikidata/base.py`'s `PREF_MAP`, `NAMESPACE_PREFIXES` and `EQUIVALENT_URIS`, and `wikidata_property` in its record, which `lux config check` compares with `PREF_MAP`. The Wikidata datacache keeps every claim, so a new property needs no reload of Wikidata, but Wikidata's `reconcile_id` index and recordcache change when the tables do.

A mapper writes only `sameAs` / `skos:exactMatch` links as `equivalent`, never `closeMatch` or `seeAlso`: a close match chains distinct entities into one cluster (`sources/lc/equivalents.py`, `artifacts/pairs.py`). A mapper that cannot map a record raises: `Acquirer.acquire` logs the exception as a `maps` event, with the file and line, and drops the record. A mapper that catches its own exception and returns None hides the failure from the run unless it logs its own `event("maps", ..., failure=...)`.

**Two lifecycles.** The components a source instantiates (`Mapper`, `Acquirer`, `Fetcher`, `Reconciler`) have `__init__` and one verb (`transform`, `acquire`, `fetch`, `reconcile`). The sliced workers (the `Sliced` subclasses: downloader, harvester, loader, index loader, uploader) have `__init__`, `prepare(my_slice, max_slice, ...)` and `process`. `instantiate_all` builds every component of every source in every worker process that needs the configuration (`_run_worker`, unless the manager sets `instantiate_configs = False`, as `UploadManager` does), whether the phase reads the source or not. So a component's `__init__` does no work. Four do some: `Fetcher` opens a `requests.Session`; `Collector` instantiates the networkmap store; `ReferenceManager` instantiates the two reference queues and calls `prepare_queue()`; `Cleaner` reads `metatypes.json` and opens `yuid_personname.lmdb`.

### Harvester

* Purpose: Consume activity streams data, which references records, and download the records into the appropriate data cache
* Background: Uses IIIF Change Discovery standard https://iiif.io/api/discovery/1.0/ 
* Complexity: Relatively self contained code and not too complicated to follow, but does rely on external data
* Entry Point: crawl() is the place to start. It then sets in motion the harvest across multiple collections and pages

For each ActivityStreams collection in the configuration, walk backwards through all of its pages, and retrieve all of the records referenced. This process stops when either it runs out of pages, or it hits the timestamp at which it was last run (fetched from the cache by set_last_harvest()). 

fetch_collection() merely gets the collection JSON and records the reference to the last page.
Then while there are pages, fetch_page() fetches the page JSON and extracts the list of items. It returns them to be fed to process_items() which does most of the work.
process_items() steps through the list of items and determines whether to stop or process the item, mostly consisting of workarounds for poorly constructed feeds. The actual work is at the end of the function where it fetches the record, gets its identifier, and adds it to the data cache in self.storage

Every request the walk makes goes through the protocol's `HttpClient` (`HarvestProtocol.get`: the page and record timeouts, a page asked again after a timeout), and only to URLs on the feed's own site (`site_of`, `on_site`); a source's fetcher asks through its own client (`Fetcher.client`). New network code asks through a client too, so it gets the same User-Agent, timeouts and retries.

A source whose changes do not come as a feed has a protocol of its own and a harvester with `own_feed = True` (`OwnFeedHarvester`), which `lux harvest` then takes without an `activitystreams` key: `sources/wikidata/harvester.py` (the items the last build used, each compared with when Wikidata last changed it), `sources/japan/harvester.py` (NDL's weekly files) and `process/base/file_feed.py` (a feed in files).


### Reconciler

* Purpose: Given a record, find other records that describe the same entity and update the list of equivalents on the input
* Background: 
* Complexity: Wrapper around the reconcilers in sources, so very short
* Entry Point: reconcile() is the only function

reconcile() is given a record, and a flag for what sort(s) of reconciliation to attempt. There are currently two flags: 'name' (exact match on primary name in the target dataset) and 'uri' (the current record's URI is matched against equivalents in the target dataset).
The function continues to attempt to find new equivalents iteratively until no new equivalents are found. This means that on the first iteration, it might find a new URI based on name and then the second round might use the URI found in the first iteration to find another URI in a different dataset.  It finds the URIs by calling reconcile() on each of the configured source datasets that have reconcilers, and then adds them to the `equivalent` property on the given record.

#### Source Reconcilers

* Purpose: Given a record, find other records in the source dataset that describe the same entity
* Background: Called via Reconciler above
* Complexity: Currently quite low, but could be more sophisticated in the future
* Entry Point: reconcile()

Start with lux_pipeline/process/base/reconciler.py and look at LmdbReconciler.

The LMDB indexes interact like dictionaries. The keys are either external URIs (e.g. an LC uri in the wikidata identifier index) or lowercase, strip()ed labels. The values are the identifier of the source's record that matches, and its class (wikidata's and VIAF's identifier indexes, made from their loads' rows, hold the identifier alone). The indexes are artifacts, `<source>.<index>.lmdb` under `<indexes_dir>/artifacts`, read through `Config.index_path`. 

The reconcile() function takes a record and the type of reconciliation to attempt. For either identifier or name it finds the value from the record (primary name in identified_by or id in equivalent) and then looks in the LMDB index for that value. It returns None if there are no matches, or the identifier if there is one.

The should_reconcile() function determines if it is useful to try and reconcile at all. For example, we do not want to try and reconcile a physical object against data that doesn't have physical objects.

In the future, source reconcilers might be significantly more clever... but they would still need to run against local data, as they are called MANY times.




### Base configuration keys

`base.json` (or `system.json`, which is read in preference when present) holds the
machine-specific settings. Besides the `*_dir` paths, which are made absolute against
`base_dir` when relative, two optional keys have defaults:

* `max_workers`: how many workers a parallel phase starts by default. Defaults to three
  fewer than the machine's cores (Postgres and the controlling process need some),
  never fewer than one.
* `temp_dir`: scratch space for sorts and partial downloads. Defaults to `tmp` under
  `base_dir`.

Per-kind defaults for stores can be given as `{"type": "default", "name": "cache" |
"map", ...}` records; keys in them are merged under every store config of that
kind that does not set them itself. An instance without them keeps using the single
`caches.json` record for its caches.


### runtime.py, log.py, progress.py

* `runtime.get_configs()` builds the process's `Config` once (from `LUX_BASEPATH`, read from the environment, `./.env` or `~/.lux/.env`: `environment.EnvFile`, which refuses a file another user owns or can write and reads only `LUX_` variables), and `configure_logging()` sets up the shared `lux_pipeline` logger. Every worker process builds its own; connections are never shared between processes.
* Library code logs through `logging.getLogger("lux_pipeline")` and never prints.
* Components report progress through a `progress=` callable (`progress.null_progress` by default). A worker gets a `StatusWriter`, which rewrites `w<n>.status` in the run's directory, `<log_dir>/<command>-<timestamp>/`; the worker's log goes to the matching `w<n>.log`. `lux watch` and the console view read those files, so no component knows whether, or how, it is being displayed.
* `progress.py` is also the one reader of a run's files: a `Run` (its paths, its record, and `progress()`: every worker's status and the totals, which the console view renders), `Runs` (the ones under `log_dir`) and `LogTailer`. The driver of a run (never a worker) writes `run.json` in the run's directory, the run record: command line, process, worker count, parent build, and how it ended; `Run.state_of` turns it into running / finished / failed / interrupted / killed.


### cli/

* `_entry.py` is the `lux` script (`_`-prefixed like `_introspect.py`, `_handler.py` and the rest: not a command): it parses the global options (`--source`, `--max-workers`, `--my-worker`, `--engine`, `--no-ui`, `--prefix`, ...), finds the command module (`lux foo-bar` is `cli/foo_bar.py`; a dotted name is an extension module), loads the configuration and calls the module's `CommandHandler.process`. The exit status is non-zero on any failure.
* `_handler.py`: `BaseHandler` for commands that do one thing in this process (`counts`, `clear`, `identify`, ...), and `CommandHandler` for the parallel phases, which resolves the sources, builds a manager from `process/tasks/` and runs it on an engine with the console view (`_view.py`, the only user of Rich) watching. What is true of a command is a class attribute of its handler (`needs_configs`, `group`, `runnable`, `confirms`, `guarded`, ...), which `_entry`, `_introspect`, `lux help --json` and the web UI read; there is no table of commands by name.
* `help.py` lists every module with a `CommandHandler`, using the first line of its docstring, and the global options from `_entry.build_parser`.
* `completion.py` prints a bash completion script generated from `_introspect.CommandSpec` (every command's real parser); its `VALUES` table says which options take source, map, artifact, upload or record names (asked of `lux completion --names KIND` and kept in the shell for five minutes) or paths. A new option that takes such a name needs a line there.


### process/tasks/

* `_task_manager.py`: `TaskManager`, the base of every manager, and the engines. A manager's `_distributed(n, cfgs, progress)` is what worker `n` of `max_workers` does; the engine decides where it runs:
  * `mp`: spawned processes (the default)
  * `null`: this process; with `--my-worker i` it is slice `i` of `--max-workers`, so the slices can be started separately (each with `--background`)
  * `ray`: Ray tasks
* One manager per parallel command: `download_task`, `load_task`, `index_task` (index artifacts, run by `lux artifact`), `harvest_task`, `reconcile_task`, `merge_task`, `export_task`. Every record is processed by exactly one worker: sources are split by worker, or records by `seen % max_workers == n`.
* A manager may do work in the driver before or after its workers: `ReconcileManager` runs identify, metatypes and write-refs once every worker has finished; `MergeManager` checks the update token and `reference_uris.txt` before any worker starts.


### process/phases/

The bodies of the build phases, moved out of the old `run-*.py` scripts unchanged: `reconcile.reconcile_slice`, `identify.resolve_identity`, `merge.merge_slice`, `export.export_slice` (and `export_triples_slice`, `export_cache_slice`, `export_used`). Each takes the configuration, the slice (`my_slice`, `max_slice`) and a `progress=` callable; reconcile and merge also take the sources chosen by their `select_sources`. The loops inside them are timed by `process/utils/timing.PhaseTimer`.


### Determinism

A build's output does not depend on the number of workers, the order records are processed in, or the order of a set or a dict. New code keeps to that. The rules that hold it:

* **Identity is assigned in one place.** Each reconcile slice only logs its sameAs assertions, in canonical order (`AssertionLog`); `lux identify` sorts them all and assigns the YUIDs (`process/identity_resolver.py`: a cluster keeps the YUID most of its members had before, a tie going to the smallest). Nothing else writes the idmap: merge and export read a read-only snapshot whose writes refuse (`storage/idmap/snapshot.py`), and a URI the map does not hold is an `identity` event (`IDMAP-GAP`, `process/reidentifier.py`), not a new YUID.
* **A tie has a fixed winner.**
  * A reconciler with several matches returns the one with the most supporting matches, then the smallest URI (`LmdbReconciler`, `process/base/reconciler.py`).
  * Two equivalents known to be different: the smaller URI stays (`process/reconciler.py`).
  * An index key two records claim goes to the smallest record id, compared by its number (`storage/lmdb/index.recid_rank`).
  * Merge takes a cluster's records in order of `merge_order`, then source name, then record identifier (`process/merger.py`), so the first value to win a field is always the same one.
  * The base record of a cluster is chosen from its members sorted (`process/phases/merge.py`), and a record's `equivalent` list is written sorted (`Reidentifier._cap_equivs`).
  * When several internal records share a YUID, the smallest member that is still in its recordcache builds the merged record, whichever slice meets it (`ClusterClaims`, `process/merger.py`).
* **References.** A reference's distance is the smallest found (`ReferenceMap.merge_refs`); one already done that is found again nearer is queued again; and it is marked done only after it was acquired, so a failed fetch does not drop it and everything reached through it (`process/phases/reconcile.py`, `process/reference_manager.py`).

Merge decides a field by the order above only: the first member to give a value wins. Voting exists only in identify, for a cluster's YUID (`_best_claim`).

`tests/test_determinism_fixes.py`, `tests/test_store_hardening.py` and `tests/test_identity.py` hold these, a test per defect. No test shows that the set of references within `max_distance` is the same for every order, and none runs the whole chain across worker counts. Reconcile's assertion files are not byte-identical from run to run: two runs of `lux reconcile --source ycba` on the same code differed by 32 lines in 166k. Compare a change's reconcile output with the spread between two runs of `main`, not for identity.


### The loader's input_files grammar

[loader-dsl.md](loader-dsl.md) is the full reference, for setting up a source; this is a summary.

A source config describes its dump files as `input_files`: a dict of load type (`records` by default) to a list of `{"path"|"url", "type"}` entries, where `type` is a small path language (from `process/base/loader.py`; `lux guess-dump-type` writes it for you):

```
    (container[.compression]/)*format[.compression]

    containers:  dir dirs pair zip tar lines dict array arraylines xmls marc lmdb
    formats:     json raw other tabjson tabtext
    compression: gz bz2 z

    dir         a directory of files
    dirs, pair  a directory hierarchy of files (pair: two-character subdirs)
    zip, tar    an archive of members
    lines       a file where each line is a member
    dict        a JSON file whose top level is an object; each value is a member
    array       a JSON file whose top level is an array; each item is a member
    arraylines  a JSON array written one record per line
    xmls        an XML file; each child of the root is a member
    marc        a file of MARC 21 records; each is a member
    lmdb        an LMDB distribution store (lux export --format lmdb); each value is a member
    json        a JSON record (a file, a member, or an already parsed item)
    tabjson     <identifier><TAB><JSON record>, as lux export --format tabjson writes
    tabtext     <identifier><TAB><text>: the text goes to post_process_other(text, identifier)
    raw         an already parsed item: JSON (from dict / array) or a MARC record, stored as MARC-in-JSON
    other       anything else, kept as text under {"data": ...}
```

For example `tar.gz/lines.bz2/json` is a gzipped tar whose members are bzip2'd JSON Lines files; a datacache export is `zip.bz2/json`; an LMDB store of zlib-compressed records is `lmdb/json.z`. Slicing happens at the format step, so N workers can read the same file; every worker must see the children in the same order, which is why directory listings are sorted. An entry with `"slice": "files"` is sliced by file instead: each worker reads every Nth file of the spec's first directory step (or, with no directory step, every Nth such entry) and all of its records, so a dump of many compressed files is read once rather than once per worker. The library dump is one: `{"path": "yul", "type": "dir/lines.gz/json", "slice": "files"}`. An entry's `"identifier"` says where each record's key comes from: the file or member name (the default, cut at the first `.`), or the record (`"record"`: the last segment of `id` without its extension). The long form is `{"from": "name"|"record", "fields": [...], "form": [...]}`: `fields` are tried in order, and the `form` steps `namespace` (strip the source's namespace; a record outside it is skipped with a warning), `last` (the last path segment) and `extension` (one trailing `.json`, `.xml`, ... after any `.gz`/`.bz2`) are applied in order. So `{"from": "record", "form": ["namespace", "extension"]}` keys `http://example.org/data/class/1.2.3.json` as `class/1.2.3`. For `tabjson` the name is the line's prefix (kept as written when there is no rule), and since that is often a URI `namespace` applies to it: `{"from": "name", "form": ["namespace"]}` keys `http://example.org/data/class/1<TAB>{...}` as `class/1` and skips a line whose prefix is outside the namespace; `"from": "record"` ignores the prefix and keys the line from its record. A source class that overrides `extract_identifier` still decides record keys itself. Sources that still override `load()` keep the legacy path.
