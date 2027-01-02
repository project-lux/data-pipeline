# The `lux` command line

`lux` is the one entry point to the LUX data pipeline. Every step of a
build, every maintenance task and every check is a `lux` command. This is
the reference for all of them: what each one is for, every option it
takes, and how the commands fit together.

The other documents go deeper on particular areas:
[rebuild.md](rebuild.md) (how a build is run, step by step),
[artifacts.md](artifacts.md) (artifacts, indexes and compiled stores),
[web.md](web.md) (the web UI that `lux serve` starts),
[install.md](install.md) (setting up a machine),
[loader-dsl.md](loader-dsl.md) (describing a source's dump files) and
[codebase.md](codebase.md) (a tour of the code).

The options listed here come from the commands' own parsers. `lux help
<command>` (or `lux <command> --help`) prints the same list from the
installed code, and `lux help --json` prints every command and option as
JSON.

**Contents**

1. [Running lux](#1-running-lux)
2. [Global options](#2-global-options)
3. [Which installation: `.env` files and `--env`](#3-which-installation-env-files-and---env)
4. [Runs: prefixes, logs and records](#4-runs-prefixes-logs-and-records)
5. [Choosing sources: `--source`](#5-choosing-sources---source)
6. [Safety: confirmations, `--force` and the build guard](#6-safety-confirmations---force-and-the-build-guard)
7. [Common workflows](#7-common-workflows)
8. [Commands at a glance](#8-commands-at-a-glance)
9. [Phases](#9-phases): download, harvest, load, reconcile, merge, portal, export, upload, build
10. [Steps](#10-steps): identify, metatypes, write-refs, new-token, artifact, refetch, validate
11. [Stores](#11-stores): counts, clear, backup, restore, pg-maintain, idmap-report
12. [Information and tools](#12-information-and-tools): help, list, show, config, watch, timing-report, testinstall, initialize, pg-tune, guess-dump-type, viz, interactive, serve, completion
13. [Environment variables](#13-environment-variables)
14. [Adding commands](#14-adding-commands)

---

## 1. Running lux

```
lux <command> [options]
lux help                    # every command with a one-line summary
lux help <command>          # one command's options (same as lux <command> --help)
```

`lux` is installed as a console script by `pip install -e .` (package
`lux-pipeline`). It runs `lux_pipeline.cli._entry`. Commands are modules
under `lux_pipeline/cli/`, with dashes in a command name standing for
underscores in the module name (`lux pg-tune` is `cli/pg_tune.py`).

`lux install` is another name for `lux initialize`.

**Tab completion.** `lux completion` prints a bash completion script
([below](#lux-completion)); save it where bash-completion looks and Tab
completes commands, options, choices, paths, and source, map and artifact
names.

**Exit status.** Every command exits non-zero when it fails, so shell
scripts can rely on `&&` and `set -e`. A run stopped by Ctrl-C exits
130. Commands that work through a list (download, harvest, upload)
carry on past one failure and exit non-zero at the end if any failed.

**Configuration.** Most commands load the pipeline configuration (from
`LUX_BASEPATH`, section 3) before they start. `initialize`, `testinstall`
and `help` work without a working installation, and several others read
the configuration without connecting to any database (they are noted
below).

---

## 2. Global options

Every command accepts these options, before or after the command name
(`lux --no-ui merge` and `lux merge --no-ui` are the same).

| Option | Meaning |
|---|---|
| `--log LEVEL` | Log level: `DEBUG`, `INFO` (default), `WARNING` or `ERROR`. |
| `--debug` | Log at `DEBUG` and re-raise errors with their traceback instead of printing a one-line message. |
| `--env NAME\|FILE\|DIR` | Use another `.env` (section 3): a bare `NAME` is `~/.lux/NAME.env`; a path (`./x`, `~/x`, `/x`) is that file, or `DIR/.env`. |
| `--source S` | The sources to work on: `all`, `internal`, `external`, `results`, or names separated by commas (section 5). `--sources` is the same. |
| `--max-workers N` | Number of worker processes. Default: `LUX_MAX_WORKERS`, else the system record's `max_workers`, else the number of CPUs less three. |
| `--max-records N` | Stop each worker after N records (default: no limit). Useful for trying a phase on a sample. |
| `--my-worker N` | Run only worker N of `--max-workers`, in this process (the null engine). For running slices from a shell loop or on several machines. |
| `--engine E` | Task engine: `mp` (default, Python multiprocessing), `ray`, or `null` (everything in this process, one worker after another). |
| `--no-ui` | Plain log output instead of the live console view. Also `--no_ui` and `--disable-ui`. Use it in scripts, under `nohup`, and when piping output. |
| `--prefix P` | This run's directory (section 4). Default `<log_dir>/<command>-<timestamp>`. |
| `-b`, `--background` | Start the command in its own process and return at once (section 4). |

Options with underscores (`--max_workers`, `--no_vacuum`, ...) are
accepted as well as the dashed forms.

**Engines.** `mp` starts one process per worker on this machine. `ray`
joins the Ray cluster named by `RAY_ADDRESS`, or starts a private Ray on
this machine (its files under a private `/tmp/lux-ray-*` directory,
removed at exit; no dashboard). `null` runs every worker in turn in this
process, which is slow but easy to debug.

**Slices.** A phase run by workers splits its work into `--max-workers`
slices, and every record is handled by exactly one slice. `--my-worker N`
runs just slice N, so a phase can be spread across machines or shell
jobs:

```
for n in $(seq 0 23); do
  lux reconcile --source all --max-workers 24 --my-worker $n --no-ui --no-finish &
done; wait
lux identify && lux metatypes && lux write-refs
```

---

## 3. Which installation: `.env` files and `--env`

`lux` finds its configuration through `LUX_BASEPATH`, the directory
holding the configuration's system record (for a pipeline-configs
checkout, `<checkout>/system`). A machine's own settings, such as its
directories, worker count and database connection, are `LUX_*` variables
(section 13).

Where they are read from, first match wins:

1. `--env NAME|FILE|DIR`, if given. It replaces the other `.env` files
   and drops any `LUX_*` machine settings set in the shell.
2. The variables already set in the shell.
3. `./.env` in the current directory.
4. `~/.lux/.env`.

There is no search up the directory tree. Only `LUX_` variables are read
from a `.env`, and a `.env` that another user owns or can write to is
ignored (with a warning). If a `.env` names a different `LUX_BASEPATH`
from the one in effect, its machine settings are not used, so one
installation's directories are never mixed with another's configuration.

`lux initialize` writes the `.env` for a new installation:
`~/.lux/default.env` (with `~/.lux/.env` a link to it) on a machine's
first installation, and `~/.lux/<directory name>.env` after that. So with
two installations:

```
lux counts                    # the default installation
lux --env staging counts      # the one whose .env is ~/.lux/staging.env
lux --env /srv/other counts   # /srv/other/.env
```

---

## 4. Runs: prefixes, logs and records

Every command that runs workers, and several one-shot commands, is a
**run**: a directory, its **prefix**, by default
`<log_dir>/<command>-<timestamp>/`. `--prefix P` names it yourself. A run
directory holds:

| File | What it is |
|---|---|
| `run.json` | The run's record: command line, host, pid, planned and final worker count, sources, start, finish and exit status. Written by the driver process. |
| `driver.log` | The driver's log. |
| `w<n>.status`, `w<n>.log` | Each worker's progress and log. |
| `w<n>.timing`, `timing-<phase>-<n>.json` | Per-stage timing (read by `lux timing-report`). |
| `errors/<kind>-w<n>.jsonl` | Frequent problems, one JSON line each, kept out of the main log: `dates`, `diffs`, `merges`, `identity`, `maps`, `exports` (and `validate` for `lux validate`). The driver's are `<kind>-driver.jsonl`. At the end each worker logs one count per kind. |
| `w<n>.distance` | Reconcile only: references dropped for being beyond `max_distance`. |
| `stdout.log` | The output of a run started with `--background` or from the web UI. |
| `profile-<phase>-<n>.prof` | With `--profile`: cProfile output (read by `lux timing-report --profile`). |

A `lux build` is a run whose steps are runs inside it:
`<build prefix>/reconcile`, `<build prefix>/merge`, and so on.

**Watching.** `lux watch <prefix>` shows any run's workers and logs live,
whether it is still running or finished; `lux watch --latest` follows the
newest run. The web UI's Runs page shows the same.

**Background runs.** `--background` (`-b`) starts the same command line
in a new session, with `--no-ui --prefix P` added, output appended to
`P/stdout.log`, and returns once the run has written its record (up to
15 seconds). It replaces `nohup ... &`:

```
lux -b build --clear --max-workers 28
# prints the prefix; then
lux watch <prefix>
```

Logging out does not stop it. To stop it, signal its whole process group
(it runs in a session of its own, so the group id is its pid, which
`P/run.json` gives): `kill -TERM -<pid>`.

---

## 5. Choosing sources: `--source`

Sources come in three groups in the configuration: **internal** (Yale's
units: ycba, yuag, ils, ypm, ...), **external** (authorities: aat, lcnaf,
wikidata, ...), and **results** (merged, marklogic). `--source` takes:

- `all`: every internal and external source;
- `internal`, `external` or `results`: that group;
- names separated by commas: `--source ycba,aat`.

An unknown name stops the command, naming it.

Some commands read `all` or the default differently, as noted under each:
`reconcile` and `merge` take `all` to mean every internal source (the
external records are reached through references), `export` defaults to
`merged`, `validate` to `internal`, and `refetch` requires `--source`.
For `artifact`, `--source` names the sources whose index artifacts to
make.

---

## 6. Safety: confirmations, `--force` and the build guard

**The build guard.** Commands that change what a running build depends on
refuse to start while a `lux` build looks to be running on this machine
(a worker not done, or the driver of a `lux build` or `lux update` alive
with its run unfinished, between its steps too; a step of that run is not
refused): `build` itself, `update`, `identify`, `metatypes`, `write-refs`,
`new-token`, `portal`, `backup`, `restore`, `pg-maintain` (except
`--bloat`), `config set|unset|edit|new|delete|revert`, and making
artifacts. So a build refuses while an update runs, and an update while a
build does.
`lux clear` has no such check: do not clear stores a running build is
using.
`--force` overrides the guard. Use it only when you know the "running"
build is dead.

**`--force` means more on some commands**, as described under each: it
lets `load` read a source that is being downloaded, `clear` delete the idmap, `restore` replace non-empty stores,
`artifact` replace a file that shrank by more than its `maxShrink` (or grew by more than its
`maxGrowth`), and
`build` start despite an unusable artifact.

**Confirmations.** `lux clear` asks before clearing more than one source
when run at a terminal (`--force` skips the question). The web UI asks
for a typed confirmation before starting any command that deletes or
rewrites what a build depends on.

---

## 7. Common workflows

**A new machine.**

```
lux initialize /srv/lux          # clone pipeline-configs, write the .env, create the database
lux testinstall                  # check every part of the installation
lux pg-tune --sql ~/pg-tune      # Postgres settings for this machine; run the SQL it writes
```

**Getting the source data.**

```
lux download --source all --max-workers 10      # dump files
lux load --source wikidata --max-workers 24     # wikidata first, in a run of its own
lux load --source <the others> --max-workers 24 # the rest of the dumps, named
lux harvest --source internal --two-phase --max-workers 12   # Yale's change feeds
lux artifact --stale                            # indexes and other artifacts
```

`lux load --source all` (and `external`) is refused while it includes
both wikidata and viaf: VIAF's load reads wikidata's datacache, so
wikidata is loaded in a run before it. The refusal names the second
command to run (every source the first selected, wikidata left out).

**A whole build.**

```
lux -b build --clear --max-workers 28
lux watch --latest
```

`lux build` runs these phases in order, each its own `lux` process:

```
clear       lux clear --source all --force; lux clear --refs --force; lux new-token   (only with --clear)
artifacts   lux artifact --stale --type google_sheets
reconcile   lux reconcile --source all --no-finish [--fresh]
identify    lux identify; lux metatypes; lux write-refs
merge       lux merge --source all
portal      lux portal
export      lux export --type marklogic; lux export --type refs,nt; lux export --format lmdb
```

**Picking up after a failure.**

```
lux build --from merge --resume           # carry on a merge that stopped
lux build --from identify                 # after a reconcile whose identify failed
lux build --skip portal,export            # leave phases out
lux build --dry-run                       # print the steps, run nothing
```

**One record.**

```
lux show aat:300033618                    # where it is in every cache, its YUID, its members
lux show aat:300033618 --map              # map the stored raw record now, with today's code
lux reconcile --source ycba --recid obj/123 --no-ui
lux merge --source ycba --recid obj/123 --no-ui
lux viz --recid <uri1>,<uri2>             # why two records ended up in one identity
```

**Configuration.**

```
lux config check                          # every record
lux config show aat --effective           # as lux reads it on this machine
lux config set aat merge_order 12 --local # change this machine only
lux config revert aat                     # take the local change out
```

**Backups.**

```
lux upload --type idmap_backup            # back up the idmap and send it to S3
lux backup --map idmap                    # a local backup, before something risky
lux restore <backup dir> --map idmap --force                    # a signed backup from S3
lux restore <backup dir> --map idmap --force --allow-unsigned   # the local one
```

---

## 8. Commands at a glance

| Group | Command | What it does |
|---|---|---|
| Phases | [`download`](#lux-download) | Download the dump files each source's loader reads. |
| | [`harvest`](#lux-harvest) | Harvest each source's change feed into its datacache. |
| | [`load`](#lux-load) | Load dump files into the datacaches. |
| | [`reconcile`](#lux-reconcile) | Map and reconcile records and the references they lead to. |
| | [`merge`](#lux-merge) | Merge each identity's records into one record. |
| | [`portal`](#lux-portal) | Tag the merged records the portals need. |
| | [`export`](#lux-export) | Export records as JSONL, tabjson, N-Triples or LMDB. |
| | [`upload`](#lux-upload) | Send files off this machine (S3), as the upload records say. |
| | [`build`](#lux-build) | Run a whole build, phase by phase. |
| | [`update`](#lux-update) | Apply the harvest's change logs to a built dataset (in progress). |
| Steps | [`identify`](#lux-identify) | Resolve the identity map from reconcile's assertions. |
| | [`metatypes`](#lux-metatypes) | Merge reconcile's metatypes files. |
| | [`write-refs`](#lux-write-refs) | Write the referenced URIs for merge. |
| | [`new-token`](#lux-new-token) | Mint a new idmap update token. |
| | [`artifact`](#lux-artifact) | Make, list and check artifacts (indexes, the curators' sheet, stores). |
| | [`refetch`](#lux-refetch) | Fetch records again from their source. |
| | [`validate`](#lux-validate) | Validate records against the Linked Art schemas. |
| Stores | [`counts`](#lux-counts) | Count records in caches, maps and indexes. |
| | [`clear`](#lux-clear) | Clear caches, maps, indexes and the reference queues. |
| | [`backup`](#lux-backup) | Back up caches, maps and indexes. |
| | [`restore`](#lux-restore) | Restore from a backup. |
| | [`pg-maintain`](#lux-pg-maintain) | Vacuum, bloat report, rewrite, index changes, YUID expiry. |
| | [`idmap-report`](#lux-idmap-report) | Report on a subsidiary identity map. |
| Information and tools | [`help`](#lux-help) | List commands and their options. |
| | [`list`](#lux-list) | List configured sources, maps, indexes, artifacts. |
| | [`show`](#lux-show) | Look a record up through every stage. |
| | [`config`](#lux-config) | Show, check and edit configuration records. |
| | [`watch`](#lux-watch) | Follow a run's progress and logs. |
| | [`timing-report`](#lux-timing-report) | Where a build's time went. |
| | [`testinstall`](#lux-testinstall) | Check an installation. |
| | [`initialize`](#lux-initialize) | Create or complete an installation (also `lux install`). |
| | [`pg-tune`](#lux-pg-tune) | Suggest Postgres settings for this machine. |
| | [`guess-dump-type`](#lux-guess-dump-type) | Describe a source's dump files for its configuration. |
| | [`viz`](#lux-viz) | Draw how two records were connected into one identity. |
| | [`interactive`](#lux-interactive) | A Python console with the configuration loaded. |
| | [`serve`](#lux-serve) | Start the web UI. |
| | [`completion`](#lux-completion) | Print a bash completion script. |

---

## 9. Phases

The phases produce a build's data. Those that run workers (`download`,
`harvest`, `load`, `reconcile`, `merge`, `export`, `upload`) take the
worker options of section 2 and are runs with a live view.

### lux download

Download the files each source's loader reads.

```
lux download --source all --type records --max-workers 10
lux download --source wikidata                 # one file, one worker
lux download --source all --type export        # the published LUX export set
lux download --source ror --no-overwrite       # keep what is already there
```

Which files a source needs comes from its configuration: `remoteDumpFile`
and `dumpFilePath`, or its `input_files` block, or its downloader class
(`rsync` and `s3` keys are supported too). Files are spread over the
workers. A file that fails is logged, the rest still download, and the
command exits non-zero at the end. Files land under `dumps_dir`, replacing
what is there.

One file is one worker's, however many there are. A source's
`download_connections` (wikidata: 3) fetches each big file over several
connections, in pieces that are asked for again if they fail. Set it only
as high as the server allows: Wikimedia's own limit is 3.

A download is not a build: what it replaces, no build step reads, so it
runs beside a build or a load, and nothing that refuses while a build runs
refuses while a download does. A load of the source being downloaded is
the exception: its workers could read two versions of the dump, so `lux
load` refuses it (`--force` loads it anyway). A download started after the
load is not stopped: start the download first, or wait for the load.

| Option | Meaning |
|---|---|
| `--type T` | Which files: `all` (default), or a key of `input_files` such as `records` or `export`. |
| `--no-overwrite` | Keep files that are already downloaded. |

### lux harvest

Harvest each source's change feed (ActivityStreams, or OAI-PMH for a PMH
source) into its datacache.

```
lux harvest --source ycba                               # walk the feed since the last harvest
lux harvest --source all --two-phase --max-workers 12   # list first, then fetch in parallel
lux harvest --source ypm --until 2025-01-01T00:00:00
lux harvest --source ycba --pages --max-workers 24      # fetch feed pages into the page cache
lux harvest --source yuag --two-phase --endpoint https://media.art.yale.edu/discovery/lux-full/collection.json
lux harvest --source wikidata                           # the items the last build used, brought up to date
```

Wikidata has no such feed: its harvest asks when each item the last build
used was last changed, and fetches those changed since the datacache's
copy (docs/rebuild.md, "Fetch the latest records"). `--until` says how old
the copies are, for rows loaded before the loader kept Wikidata's own
time; without it they are taken to be 30 days older than their loading.

Harvesting only harvests: each record stored or deleted is a line in the
change log, `<data_dir>/changes/<source>.jsonl` (create, update or delete,
with its identifier, URI and type), for `lux update` to act on; the
idmap and the merged records are left alone, and the summary at the end
counts the entries written. A source that fails is logged, the rest
still run, and the command exits non-zero at the end.

| Option | Meaning |
|---|---|
| `--two-phase` | First list the records from the feed (one worker per source), then fetch them with every worker. Much faster for a big feed. The records are stored as a one-phase harvest stores them: the feed's change time as their record time, `harvest_overwrite` respected. |
| `--phase 1\|2` | Run only the list (1) or fetch (2) half of a two-phase harvest, for a shell loop on the null engine. |
| `--pages` | Only fetch feed pages into the page cache, each worker taking its share. |
| `--until TIME` | Walk the feed back to this ISO 8601 time instead of to the last harvest. |
| `--no-overwrite` | Keep records already in the datacache. |
| `--endpoint URL` | Harvest this collection (or OAI-PMH endpoint) instead of the configured feed. One `--source` only. |

A walk stays on its feed's site: every page a collection leads to, and every record fetched from a URI
the feed names (a source with no namespace), must share the collection URL's registrable domain, taken
from the Public Suffix List (`publicsuffixlist`, which ships the list). So `as.example.co.uk` may page to
`data.example.co.uk`, but not to `other.co.uk`; an IP address must match exactly. A page on another site
is logged as an error and ends the walk; such a record is skipped. A feed in a directory (`file://`) keeps
its own rule (nothing outside the directory).

Requests give up after 10 seconds to connect, and after 120 seconds with no answer for a collection, a
page or an OAI-PMH list (a server sorting a large table, or under load, can take a while) or 30 seconds
for a record. A collection, page or list that times out is asked again twice, after 10 and 30 seconds,
before the walk gives up on it.

### lux load

Load source dump files into their datacaches.

```
lux load --source ror                          # one process
lux load --source wikidata --max-workers 24    # 24 workers, a slice of the file each
lux load --source all --type export            # LUX exports into the datacaches
lux load --source aat                          # aat has no records files, so its export
lux load --source ycba --no-overwrite --clear
lux load --source wikidata --max-workers 24 --file /data/dumps/latest-all.json.bz2
lux load --source ycba --file extra.jsonl.gz --file-type lines.gz/json
```

How a dump is read is described in the source's configuration
([loader-dsl.md](loader-dsl.md)); `lux guess-dump-type` writes that
description for you. Some sources' loads also write the rows of an index
artifact as they read the dump (wikidata's and VIAF's `reconcile_id`):
the index is then made from those rows by `lux artifact`, with no second
pass over the data.

A source that a `lux download` running on this machine is downloading is
refused: the load's workers could read two versions of its dump. Another
source loads beside the download.

A source's loader may refuse a load it cannot do in this run, before
`--clear` empties anything (`Loader.check`, told the run's sources and
whether `--clear` is set): viaf's while the wikidata datacache is empty,
and when wikidata is in the same run (`--source wikidata,viaf`, `--source
all`). Its load reads each Wikidata link's class from that datacache,
with the network off: load wikidata first, in a run of its own, then
viaf ([rebuild.md](rebuild.md) 1.2).

| Option | Meaning |
|---|---|
| `--type T` | `records` (default): the source's dump; `export`: a LUX export; `lmdb`: an LMDB distribution store (`lux export --format lmdb`). A source with no records files loads its export. |
| `--no-overwrite` | Keep records already in the datacache. |
| `--clear` | Empty each source's datacache first (once, before the workers start). |
| `--force` | Load a source even while it is being downloaded. |
| `--file PATH` | Load this file or directory instead of the configured one. One `--source` only. |
| `--file-type T` | The `--file`'s loader-DSL type, e.g. `lines.gz/json` (default: guessed from the content, else the configured file's). |

### lux reconcile

Map each source's records into Linked Art, reconcile them against the
other sources, and follow the references they make. Then, once every
worker has finished, run the three steps that turn its output into the
identity map: `lux identify`, `lux metatypes` and `lux write-refs`.

```
lux reconcile --source all --max-workers 24             # every internal source, then the three steps
lux reconcile --source all --max-workers 24 --new-token
lux reconcile --source ycba --recid obj/123 --no-ui     # chosen records: one worker, no finishing steps
lux reconcile --source all --no-refs                    # records only, no references pass
lux reconcile --source all --fresh                      # after lux clear: map without looking first
lux reconcile --baseline                                # the global terms a new idmap needs
lux reconcile --source all --my-worker 3 --max-workers 24 --no-ui --no-finish
```

`--source all` means every internal source: the external records are
reached through the references the internal ones make. Before any worker
starts, reconcile checks the index artifacts the reconcilers read. One
that is missing or out of date stops the run, naming the
`lux artifact` command that makes it, unless `--skip-missing-indexes`.
A stand-in index (section 10, `lux artifact --from-file`) is used.

The finishing steps are skipped with `--no-finish`, `--my-worker`,
`--recid` and `--baseline`; run them yourself afterwards.

| Option | Meaning |
|---|---|
| `--recid IDS` | Identifiers to reconcile, separated by commas, from one source. One worker, no finishing steps. |
| `--no-refs` | Records only: skip the references pass. |
| `--new-token` | Mint this build's idmap update token first (as `lux new-token`). |
| `--baseline` | Only the global terms a new idmap needs (aat, then wikidata). Ignores `--source` and `--recid`, skips the finishing steps: run `lux identify` straight after. |
| `--no-finish` | Skip identify, metatypes and write-refs after the workers. |
| `--skip-missing-indexes` | Reconcile without the indexes that are missing or out of date (a partial build). |
| `--fresh` | The recordcaches were just cleared: map each record without first looking for it there. Safe to leave off, only slower. `lux build --clear` passes it. |
| `--work-dir DIR` | An update's reconcile (`lux update` runs it): the changed records `DIR/changes.json` lists, each source's sliced across the workers, mapped again from the datacache; assertions and metatypes in `DIR`, not `temp_dir`; the reference queues emptied first; no finishing steps. Ignores `--source`. |
| `--profile` | Profile every worker with cProfile (section 4). |

### lux merge

Merge the records of each identity into one record, then the records
they refer to (the references pass). Run it after `lux identify`, `lux
metatypes` and `lux write-refs`: the references pass reads
`<temp_dir>/reference_uris.txt`, and merge checks the token and that
file before any worker starts.

```
lux merge --source all --max-workers 24          # every internal source, then the references
lux merge --source all --resume                  # skip what the merged cache already holds
lux merge --source all --live-idmap              # read the idmap in Postgres, not its snapshot
lux merge --source all --no-refs                 # records only
lux merge --only-refs --max-workers 24           # only the references pass
lux merge --source ycba --recid obj/123 --no-ui  # chosen records: one worker, no references pass
```

Merge reads the identity map from its read-only snapshot
(`<indexes_dir>/idmap/<map>.lmdb`, made by `lux identify`), which is much
faster than Postgres. When the snapshot is missing or stale, merge makes
it first.

| Option | Meaning |
|---|---|
| `--recid IDS` | Identifiers to merge, separated by commas, from one source. One worker, no references pass. |
| `--no-refs` | Records only: skip the references pass. |
| `--only-refs` | Only the references pass; ignores `--source`. |
| `--resume` | Skip records and references the merged cache already holds (after a merge that stopped). |
| `--live-idmap` | Read the identity map in Postgres, not its snapshot. |
| `--work-dir DIR` | An update's merge (`lux update` runs it): work out the clusters the update affected from `DIR` (`DIR/to_merge.txt`) and build them, internally based ones as each source's record list sliced across the workers, the rest by the references pass reading `DIR/reference_uris.txt`, not `temp_dir`'s; always the live idmap. Ignores `--source`; not with `--recid`, `--only-refs`, `--no-refs`, `--resume`. |
| `--profile` | Profile every worker with cProfile. |

### lux portal

Tag the merged records the portals need, after merge and before export.

```
lux portal                     # cpu_count * 2 // 3 processes
lux portal --max-workers 16
```

A portal is an internal source whose configuration has `"portal": true`
(tagged with the source's name) or `"portal": "<tag>"`. Every merged
record within a few references of a portal source's records gets the tag
in the merged recordcache's `change` metadata (several tags joined with
`|`), which the MarkLogic export reads. With no portal source configured
it tags nothing. Refuses while a build runs (`--force`).

| Option | Meaning |
|---|---|
| `--force` | Run even though a build looks to be running. |

### lux export

Export records: by default the merged records as they are, or any
source's caches, as JSONL, tabjson, N-Triples or an LMDB store.

```
lux export --max-workers 24                      # merged records: export_merged_recordcache_<n>.jsonl.gz
lux export --type marklogic --max-workers 24     # MarkLogic documents
lux export --type nt --max-workers 24            # N-Triples for QLever, in nt_dir
lux export --type nt --source aat                # one source's Linked Art records as N-Triples
lux export --type refs --max-workers 24          # the merged records' reference graph, in nt_dir
lux export --type refs,nt --max-workers 24       # both, reading the merged records once
lux export --source wikidata --cache datacache --format tabjson --max-workers 24
lux export --source external --cache datacache --used --format tabjson   # the external records the build used
lux export --format lmdb --max-workers 24        # export_merged_recordcache.lmdb in distribution_dir
lux export --type marklogic --my-worker 3 --max-workers 24 --no-ui
```

An export reads the `--cache` caches of each `--source` (default
`merged`), each cache split across the workers. `--type` maps the records
first; without it they are written as they are.

Files are named `export_<source>_<cache>[_used][_<type>][_<n>].<ext>`
(`_<n>` only with several workers), gzipped unless `--no-gz`. They go to
`exports_dir`, N-Triples to `nt_dir` (falling back to `exports_dir`).
A run over every slice first removes the files an earlier run of the
same names left.

`--format lmdb` builds one LMDB distribution store per cache in
`distribution_dir` (falling back to `exports_dir`): every record
compressed under its key, plus an index of keys by class so one class can
be read alone. The workers write sorted runs and the store is built from
them at the end. For slices run with `--my-worker`, finish with the same
command plus `--merge-only`.

| Option | Meaning |
|---|---|
| `--type marklogic\|nt\|refs\|refs,nt` | Map first: `marklogic` (merged records only), `nt` (N-Triples of any Linked Art records, never a datacache) or `refs` (the merged records' reference graph as N-Triples, `export_merged_recordcache_refs[_<n>].nt.gz` in `nt_dir`: each record's type, the merged records it references, its member URIs, whether one is internal). `refs,nt` writes both files of the merged records from one reading of them, as `lux build` does. |
| `--cache C` | The caches to export, separated by commas (default `recordcache`). |
| `--format F` | `jsonl` (default: one record per line), `tabjson` (`<key><TAB>{"data": record}`, which `lux load --file` reads back) or `lmdb`. |
| `--used` | With `--cache datacache`: only the records each source's recordcache was built from. One worker per source. |
| `--lmdb-keys uuid\|text` | LMDB keys: 16-byte UUIDs (default for merged records) or `<source>:<identifier>` text (default otherwise). |
| `--merge-only` | Only build the LMDB stores from runs that `--my-worker` slices wrote. |
| `--no-gz` | Do not gzip. |
| `--gzip-level N` | Compression level (default `LUX_EXPORT_GZIP`, else 5). |
| `--chunk N` | Records per cache query (default `LUX_EXPORT_CHUNK`, else 1000). |
| `--out-dir DIR` | Write everything here instead of `exports_dir` / `nt_dir` / `distribution_dir`. |
| `--profile` | Profile every worker with cProfile. |

### lux upload

Send files off this machine to S3, as the upload records
(`"type": "upload"` in the configuration) say.

```
lux upload --type marklogic_export          # one record's files, over the workers
lux upload --all                            # every upload record
lux upload --type marklogic_export --list   # what would go where; nothing sent
lux upload --all --check                    # can this machine write to each destination?
lux upload --type idmap_backup              # back up the idmap, send it, point latest at it
lux upload --type idmap_backup --file <backup_dir>/offsite/idmap_backup/idmap-<time>
lux upload --type wikidata_ids_plan         # plan the changes to Wikidata's LUX IDs, publish the plan
lux upload --type wikidata_ids --limit 30   # make the latest plan's first 30 edits
lux upload --type wikidata_ids --dry-run    # the edits it would make, nothing posted
```

Each record names an uploader, which decides which files go (and may
make them first, as the idmap backup does), and a `dest`
(`s3://bucket/prefix/`, where `{machine}`, `{name}`, `{host}`, `{date}`
and `{token}` are filled in). Credentials are this machine's own (an
instance role, `~/.aws`, `AWS_*`; `LUX_AWS_PROFILE` names a profile),
never the configuration's. Each upload checks it can write to its
destination before it makes anything. One that fails is logged, the rest
still go, and the command exits non-zero at the end.

`lux build` runs the uploads whose `after` names a phase when that phase
is done (the idmap backup after identify), and checks before it starts
that the idmap is backed up (`--build-check`).

An upload that reads what a build writes (the plan of Wikidata's LUX
IDs, [wikidata-ids.md](wikidata-ids.md)) refuses to start by hand while
a build is running (`--force`), and `--all` leaves it out. One with
nothing new to send (the latest Wikidata plan, sent already) says so and
succeeds.

| Option | Meaning |
|---|---|
| `--type NAMES` | The upload records to run, separated by commas. |
| `--all` | Every upload record, but those that read what a build writes. |
| `--list` | Say what would be sent where, and send nothing. |
| `--check` | Write one small object at each destination to check this machine can, and say whether what each upload sends has changed since it was last sent (the idmap backup's; the others cannot tell). Exit 1 if not writable or stale. |
| `--build-check` | What `lux build` checks before starting: an upload backs up the idmap, and each `required` upload can write and is not stale. Others that `--phases` run are warnings. Exit 1 on an error. |
| `--phases P,...` | With `--build-check`: the build's phases. |
| `--file PATH` | With one `--type`: send what that upload made before (the backup directory a failed upload left) instead of making it again. |
| `--remove-unlinked` | With `--type wikidata_ids_plan`: also remove the IDs whose record LUX still has but no longer links to any Wikidata item ([wikidata-ids.md](wikidata-ids.md)). |
| `--remove` | With `--type wikidata_ids`: also make the plan's removals (left out and counted otherwise). |
| `--limit N` | With `--type wikidata_ids`: make only the plan's first N edits, whole items. |
| `--dry-run` | With `--type wikidata_ids`: read each item and decide each row as a send would, but log in to nothing and post nothing; the edits it would make are the rows marked `would` in the run's `w<n>.edits`. |
| `--allow-unsigned` | With `--type wikidata_ids`: send a plan that is not signed (one published before plans were signed), or one signed with a key this machine does not have (its files still checked against the signature). A wrongly signed plan is never sent ([wikidata-ids.md](wikidata-ids.md)). |
| `--force` | Run an upload that reads what a build writes even though a build looks to be running. |

### lux build

Run a whole build as one command: artifacts, reconcile, identify, merge,
portal, export.

```
lux build                                  # every phase, in order
lux build --clear                          # clear caches and reference queues, new token, then build
lux build --clear --source ycba            # clear only ycba's caches
lux build --max-workers 28 --no-ui         # global options go to the phases
lux build --from merge                     # start at a phase
lux build --skip portal,export             # leave phases out
lux build --skip artifacts                 # build with the artifacts as they are
lux build --dry-run                        # print the steps, run nothing
lux build --skip-missing-indexes           # reconcile without missing or stale indexes
lux build --from merge --resume            # carry on after a merge that stopped
lux build --no-vacuum                      # identify without vacuuming the idmap
```

The phases, in order:

| Phase | Steps |
|---|---|
| `clear` | Only with `--clear`: `lux clear --source <S> --force`, `lux clear --refs --force`, `lux new-token`. |
| `artifacts` | `lux artifact --stale --type google_sheets`: every stale artifact, and the curators' sheet whether stale or not (they change it between builds). No `--type` when there is no `google_sheets` record. |
| `reconcile` | `lux reconcile --source <S> --no-finish` (`--fresh` after a clear). |
| `identify` | `lux identify`, `lux metatypes`, `lux write-refs`. |
| `merge` | `lux merge --source <S>`. |
| `portal` | `lux portal`. |
| `export` | `lux export --type marklogic`. |

Each step is a separate `lux` process with a fresh configuration, and a
run of its own inside the build's directory (`<P>/reconcile`,
`<P>/identify`, `<P>/metatypes`, ...), so `lux watch <P>` follows the
build step by step. The build's record, `<P>/run.json`, lists its
phases, the current step and each step's outcome. The first step that
fails stops the build. Success or failure is also appended to
`--status-file`.

A build that gets to its end writes `lux timing-report` as plain text to
`<log_dir>/timing-report.txt`, in place of the last build's: each phase's
latest run, so after `--from merge` the earlier phases are those of the
build it carries on. A build that stops leaves the file as it was.

**Options passed on.** Reconcile, merge and export get every worker
option (`--max-workers`, `--max-records`, `--engine`, `--no-ui`,
`--profile`). The artifacts phase, portal and the uploads get
`--max-workers`. Every step gets `--log` and `--debug`.

**Checks before starting.** The build refuses to start, unless
`--force`:

- when an artifact is an error that making it again cannot fix (a source
  it is made from not configured or not loaded). Other stale artifacts
  are left to the artifacts phase, and the build stops after that phase
  only if one is still unusable;
- when it reconciles without clearing every source (no `--clear`, or
  `--clear --source` narrower than all) and the stores applied while
  records are mapped (entity judgments, rule tables, record fixes) have
  changed since the last build that reconciled: records already in the
  recordcache would keep the old ones. Checked again after the artifacts
  phase;
- when no upload backs up the idmap, or a `required` upload cannot write
  or is stale (`lux upload --build-check`).

After each phase it runs the uploads whose `after` names it, in
`<P>/upload-<phase>`. A failed upload does not stop the build, but the
build ends failed, naming it.

| Option | Meaning |
|---|---|
| `--clear` | First clear the `--source` sources' computed caches (all by default), the reference queues, and mint a new token. |
| `--from PHASE` | Start at this phase. |
| `--to PHASE` | Stop after this phase. |
| `--skip PHASES` | Phases to leave out, separated by commas. |
| `--profile` | Pass `--profile` to reconcile, merge and export. |
| `--skip-missing-indexes` | Pass it to reconcile, and do not refuse to start on missing indexes. |
| `--no-vacuum` | Pass it to identify. |
| `--resume` | Pass it to merge. |
| `--status-file FILE` | Append the outcome here (default `<log_dir>/pipeline_process_status.txt`). |
| `--dry-run` | Print the steps and run nothing. |
| `--force` | Run despite the checks above, or a build that looks to be running. Passed to new-token, identify and portal. |

### lux update

Apply what `lux harvest` logged to the built dataset, without a full
build: [update.md](update.md) is the full description. The steps, each a
run in `<P>/<step>`: `changes` (take the change logs, fold them, resolve
the deletes), `reconcile` (`lux reconcile --work-dir P/work`), `identify`
(apply the assertions and deletions to the live idmap), `merge` (`lux
merge --work-dir P/work --live-idmap`: build the affected clusters again),
`cascade` (update the reference graph, delete the merged records no
internal record reaches any more), then `export` (the patch files in
`<exports_dir>/updates/`: the built records for MarkLogic, the YUIDs to
delete, SPARQL Update for the discovery QLever and the reference graph;
then the taken change logs moved to done).

```
lux update                                 # every step
lux update --to cascade                    # everything but the export
lux update --dry-run                       # print the steps, run nothing
lux update --from reconcile --prefix P     # take up the update at P again
```

| Option | Meaning |
|---|---|
| `--from STEP` | Start at this step, with the `--prefix` of the update to take up. |
| `--to STEP` | Stop after this step. |
| `--skip-missing-indexes` | Pass it to reconcile. |
| `--profile` | Pass `--profile` to reconcile and merge. |
| `--dry-run` | Print the steps and run nothing. |
| `--force` | Run although a build or another update looks to be running. |

Refuses to start while a build runs, when the reference graph does not
answer or is stale, or when there is no update token.

---

## 10. Steps

The steps between and around the phases. `identify`, `metatypes`,
`write-refs` and `new-token` run in one process.

### lux identify

Resolve the identity map from the assertions reconcile wrote, then
vacuum the map and make its read-only snapshot.

```
lux identify               # after every reconcile slice has finished
lux identify --no-vacuum
lux identify --no-snapshot
```

The first of the three steps between reconcile and merge (then `lux
metatypes`, then `lux write-refs`); `lux reconcile` runs all three itself
unless told not to. It is a streaming `sort` pipeline over every slice's
`assertions-<n>.tsv` in `temp_dir`, never sliced. It is always a run
(`<log_dir>/identify-<time>/` unless `--prefix`): each link it refused
(two clusters with a different-from pair between them) is a `diffs`
event in `errors/diffs-driver.jsonl`.

Last it writes the snapshot `<indexes_dir>/idmap/<map>.lmdb` that
write-refs, merge and portal read instead of Postgres.

The assertion files are deleted only when identify succeeds. If it fails
or is interrupted, run `lux identify` again rather than reconcile.
Stopping it with Ctrl-C or SIGTERM is safe.

| Option | Meaning |
|---|---|
| `--no-vacuum` | Do not vacuum the identity map afterwards. |
| `--no-snapshot` | Do not make the snapshot (merge makes it when it finds none). |
| `--force` | Run even though a build looks to be running. |

### lux metatypes

Merge the reconcile slices' `metatypes-*.json` files (in `temp_dir`)
into `<data_dir>/metatypes.json`, and delete them.

```
lux metatypes              # after lux identify, before lux write-refs
```

With no slice files, writing would replace `metatypes.json` with an
empty one (a second run of the command), so that is refused unless
`--force`.

| Option | Meaning |
|---|---|
| `--force` | Run while a build looks to be running, or with no slice files. |

### lux write-refs

Write every referenced URI, with its YUID, to
`<temp_dir>/reference_uris.txt` for merge's references pass, then clear
the done-refs queue.

```
lux write-refs             # after lux identify and lux metatypes, before merge
```

The YUIDs come from the idmap's snapshot when identify made one, else
the live map. With the queue already empty and the file there, writing
would replace it with an empty one (a second run), so that is refused
unless `--force`.

| Option | Meaning |
|---|---|
| `--force` | Run while a build looks to be running, or with an empty queue. |

### lux new-token

Mint a new idmap update token: `__YYYYMMDD__` (or `__YYYYMMDDa__`, `b`,
... for later builds the same day) in `<data_dir>/idmap_update_token.txt`.

```
lux new-token              # before reconciling a rebuild
```

Every idmap reads the token, and the Postgres one refuses to start
without a well-formed one, so a rebuild needs a new token before
reconcile (`lux build --clear` and `lux reconcile --new-token` mint one).
Needs no database: a missing or broken token file gives today's first
token.

| Option | Meaning |
|---|---|
| `--force` | Run even though a build looks to be running. A new token mid-build splits the build in two. |

### lux artifact

Make, list and check artifacts: the files a build reads that a generator
makes or a download fetches. They include the reconciliation indexes,
the curators' Google Sheet, Getty's replaced ids, AI results, and the
compiled stores made from them. See [artifacts.md](artifacts.md).

```
lux artifact                             # every artifact, as a tree, with the step each needs
lux artifact --type getty_replacement_uris
lux artifact --stale                     # make every stale one again
lux artifact --all
lux artifact --source lcnaf,lcsh         # those sources' reconciliation indexes
lux artifact --check                     # sizes and md5s against the manifest
lux artifact --type getty_replacement_uris --from-file <data_dir>/getty_replacement_uris.json
lux artifact --type google_sheets        # the curators' sheet, then the stores made from it
lux artifact --type google_sheets --read curation.xlsx
lux artifact --type ai_links             # what chai has new since the last pull
lux artifact --type ai_links --full      # every current value again
```

**The listing** shows the compiled stores as a tree with what each is
made from, and marks every artifact:

| Mark | Meaning |
|---|---|
| ✓ | Current. |
| ↻ | Stale; `lux artifact --stale` makes it again. |
| ✗ | Needs a step first (shown under it, e.g. `→ lux load --source wikidata`). Red when the artifact is an error, yellow when it is only a warning (a stand-in waiting for a load, for example). |
| · | In the manifest with no configuration record. |

A stale artifact is a **warning** (older than its `maxAgeDays`, its
record or generator changed, a source loaded since, a stand-in) or an
**error** (never made, a file missing, older than `errorAgeDays`, a
source not configured or not loaded). Making ends with a summary of what
was made, what failed, and what is still stale.

**Indexes.** A source's reconciliation indexes (`lcnaf.reconcile_label`,
`wikidata.reconcile_id`, ...) are artifacts derived from its `indexes`
block. They are made first, all at once over `--max-workers` workers
(run directory `--prefix`, default `<log_dir>/artifact-<time>`), then the
other artifacts one by one. Index files are under
`<indexes_dir>/artifacts`, other artifacts under `artifacts_dir`
(default `<data_dir>/artifacts`).

**Stand-ins.** `--from-file [FILE=]PATH` publishes existing files as the
one `--type` artifact without running its generator, for when what it
reads is down (better old data than none). `FILE=` says which of the
record's files `PATH` is, needed only when it has more than one. The
stores compiled from it are made again. A stand-in stays a warning until
its generator makes it, so `--stale` keeps trying, and reconcile uses a
stand-in index as it is.

**`--read`** runs the generator on a file you give it instead of what it
reads by default, for generators that take one: the `google_sheets`
artifact from an `.xlsx` export or a directory of `<tab name>.csv`
files. Unlike `--from-file`, the artifact is properly made.

Making refuses while a build runs, and refuses to replace a file whose
row count drops by more than its `maxShrink`, or grows by more than its
`maxGrowth` when it has one; `--force` overrides both.
Listing and checking never refuse. A compiled store is made after its
members, and making a member makes its stores again.

| Option | Meaning |
|---|---|
| `--type NAMES` | Make these artifacts (with `--stale`: these and every stale one). |
| `--stale` | Make every stale artifact. |
| `--all` | Make every artifact. |
| `--source NAMES` | Make these sources' index artifacts. |
| `--list` | List the artifacts (the default when nothing else is asked). |
| `--check` | Check file sizes and md5s against the manifest; exit 1 on a mismatch. |
| `--force` | Make them while a build runs, or when a file shrinks past its `maxShrink`. |
| `--json` | `--list` and `--check` as JSON. |
| `--from-file [FILE=]PATH` | Publish this file as the `--type` artifact's file (a stand-in). Once per file. |
| `--read PATH` | Make the `--type` artifact with its generator reading this file. |
| `--full` | An AI artifact: pull every current value from chai again instead of only what is new. |

### lux refetch

Fetch records again from their source over the network, and store the
fresh data in the datacache.

```
lux refetch --source wikidata --max-workers 24      # the records the build used
lux refetch --source tgn,ulan --all-records         # everything in their datacaches
lux refetch --source all --max-workers 24           # every external source with a fetcher
lux refetch --source aat --max-records 100          # try it: 100 per worker
```

By default the identifiers are those in each source's recordcache, the
records a build actually used. Nothing is mapped: run reconcile and
merge afterwards for the new data to reach the records. The workers turn
on the fetchers whatever `allow_network` says. `--source` is required
(re-fetching is a lot of requests to someone else's server). It prints,
per source, how many were fetched, empty, redirected and failed.

| Option | Meaning |
|---|---|
| `--all-records` | Refetch every record in the datacache, not just those the recordcache used. |

### lux validate

Validate records against the Linked Art JSON schemas, and summarise what
is wrong.

```
lux validate --source ycba                          # ycba's recordcache
lux validate --source internal --max-workers 24     # every internal source (the default)
lux validate --source merged --max-workers 24       # the merged records
lux validate --source ycba --max-records 1000       # a sample: 1000 per worker
lux validate --source ypm --ignore "is not valid under any of the given schemas"
```

The schemas are in `<data_dir>/schema` (`lux initialize` fetches them; a
missing one stops the run first). Every error is a JSON line in
`<prefix>/errors/validate-w<n>.jsonl`: source, cache, identifier, class,
path, the rule that failed and the message. The summary gives per source
the records checked, invalid and errors, then the most common kinds of
error grouped by class, rule and path (list positions as `*`), each with
a count and an example. A record whose class has no schema is counted as
unvalidatable.

| Option | Meaning |
|---|---|
| `--cache C` | The caches to validate (default `recordcache`). |
| `--ignore TEXT` | Drop errors whose message contains TEXT. Repeatable. |
| `--out-dir DIR` | Where to write the error files (default `<prefix>/errors`). |
| `--strict` | Exit 1 if any record is invalid or has no schema (otherwise always 0). |

---

## 11. Stores

Commands that count, clear, back up and maintain the caches, maps and
indexes. A store is named by `--source` plus `--cache` (a source's
`datacache`, `recordcache`, ...), `--map NAME` (`idmap`, `all_refs`,
`done_refs`, `networkmap`, ...) or `--index SOURCE`; each takes names
separated by commas, or `all`.

### lux counts

Count records in caches, maps and indexes.

```
lux counts                               # every source's datacache and recordcache
lux counts --source internal --cache all
lux counts --map all
lux counts --index all
lux counts --table                       # as tables
```

Large Postgres tables are counted from the catalogue's estimate (shown
`~`), smaller ones exactly (`=`). The idmap's row also says whether its
snapshot is current, and a subsidiary map is labelled.

| Option | Meaning |
|---|---|
| `--cache C` | Cache types, or `all` (default `datacache,recordcache`). |
| `--map NAMES` | Maps to count, or `all`. |
| `--index SOURCES` | Sources whose index artifacts to count, or `all`. |
| `--table` | Draw tables instead of plain lines. |

### lux clear

Clear caches, maps, index artifacts and the reference queues.

```
lux clear --source ycba                    # the recordcache (NOT the datacache)
lux clear --source ycba --cache datacache  # harvested data must be named to be cleared
lux clear --source all --force             # every computed cache of every source
lux clear --refs                           # the reference queues (all_refs, done_refs)
lux clear --map idmap --force              # the identity map; always needs --force
lux clear --index lcnaf                    # delete the index files (lux artifact --source lcnaf makes them)
```

Clearing more than one source asks for confirmation at a terminal
(`--force` skips it). The idmap is whichever map `idmap_name` names (and
a subsidiary's master, and any map called `idmap`). Clearing it always
needs `--force` and never touches the update token.

| Option | Meaning |
|---|---|
| `--cache C` | Cache types (default `recordcache`). |
| `--map NAMES` | Maps to clear; the idmap needs `--force`. |
| `--refs` | The reference queues (`--map all_refs,done_refs`). |
| `--index SOURCES` | Delete these sources' index artifact files, or `all`. |
| `--force` | Do not ask; required for the idmap. |

### lux backup

Back up caches, maps and index artifacts, whatever backend they are on.

```
lux backup --map idmap                        # before clearing it
lux backup --source aat --cache datacache
lux backup --index all
lux backup --all                              # every cache, map and index (not MarkLogic)
lux backup --all --portable                   # backend-independent, for moving stores
lux backup --map all_refs,done_refs --verify
```

Each run writes `<dest>/<label>/`: one file (or an LMDB copy) per store,
and `manifest.json` last, so an unfinished backup has no manifest and
`lux restore` refuses it. Postgres stores are copied with COPY, an index
as the file it is, the rest (and every cache and map with `--portable`) as
gzipped JSON Lines. Free space is checked first. A store that cannot be backed up
(a subsidiary idmap) is skipped, and the command then fails. For the
off-site idmap backup, use `lux upload --type idmap_backup`.

| Option | Meaning |
|---|---|
| `--cache C` | Cache types (default: every cache the source has). |
| `--map NAMES` | Maps, or `all`. |
| `--index SOURCES` | Index artifacts, or `all`. |
| `--all` | Everything. |
| `--dest DIR` | Where to write (default `backup_dir`, else `<data_dir>/backups`). |
| `--label NAME` | The backup's name (default the time). |
| `--portable` | JSON Lines for every cache and map, restorable into any backend. An index is copied as it is. |
| `--verify` | Re-read every file against the manifest and sample the stores. |
| `--force` | Run even though a build looks to be running. |

### lux restore

Restore caches, maps and index artifacts from a `lux backup`.

```
lux restore <dir> --list                       # show the manifest, restore nothing
lux restore <dir> --map idmap --force
lux restore <dir> --source aat --cache datacache
lux restore <dir> --index aat
lux restore <dir> --force                      # everything in the backup
```

`<dir>` is one backup, the directory holding `manifest.json`. With no
`--source`, `--map` or `--index`, every entry is restored. Each store is
replaced: a Postgres one in a single transaction (a failure leaves what
was there), others emptied and loaded. Everything is checked before
anything is touched. A non-empty store, and the idmap always, need
`--force`. A native copy restores only into the same kind of store (use
`--portable` backups to move between backends). An index restores only from
a copy of its file: one backed up with `--portable` before 2026-12-22 is
refused, before anything is touched, and has to be made again (`lux
artifact`). The idmap is restored only from a backup an idmap backup upload
signed (`signature.json`, checked with the key it names, the signing
machine's, in `~/.lux/keys/<upload>.<alias>.key`): one that has changed
since, or whose signature is wrong, is always refused; an unsigned one (a
`lux backup`) needs `--allow-unsigned`, and so does a signed one whose key
this machine does not have (its files are still checked against the
signature). The update token is not
touched.

| Option | Meaning |
|---|---|
| `backup` | The backup directory (required). |
| `--list` | Show the manifest and stop. |
| `--cache C` | Cache types (default: every cache the source has in the backup). |
| `--map NAMES` | Maps, or `all`. |
| `--index SOURCES` | Index artifacts, or `all`. |
| `--force` | Replace stores that are not empty; required for the idmap. |
| `--allow-unsigned` | Restore the idmap from a backup no idmap backup upload signed, or one signed with a key this machine does not have (its files still checked against the signature). A wrong signature is refused whatever this says. |

### lux pg-maintain

Maintain the Postgres tables: vacuum, bloat report, rewrite, one-off
index and column changes, and the idmap's retention window.

```
lux pg-maintain --bloat                          # what each table holds (read-only)
lux pg-maintain --vacuum                         # VACUUM (ANALYZE, FREEZE) every cache table
lux pg-maintain --vacuum --source ycba --cache datacache
lux pg-maintain --vacuum --map idmap
lux pg-maintain --rewrite --source orcid --cache datacache   # CLUSTER one table: exclusive lock
lux pg-maintain --drop-time-indexes              # one-off: drop unused insert_time indexes
lux pg-maintain --identifier-text                # one-off: VARCHAR(n) identifier columns to text
lux pg-maintain --idmap-indexes [--keep-old-index]
lux pg-maintain --expire-yuids 180 --dry-run     # what expiry would delete
lux pg-maintain --expire-yuids 180               # delete YUIDs no build has seen for 180 days
lux pg-maintain --expire-yuids 0 --namespace https://linkedart.parser.yale.edu/ --dry-run
```

Without `--source` / `--cache`, the tables are every source's
`datacache` and `recordcache` and the results' `recordcache`. `--map`
adds maps to `--vacuum` and `--bloat`. Stores that are not Postgres are
skipped.

**YUID expiry.** When a build assigns a registered YUID to no cluster,
identify marks it missing (with the build it went missing in) and keeps
it, so a record that comes back gets its old identity. The same goes for
a member URI no cluster took. `--expire-yuids DAYS` deletes the YUIDs
missing for more than DAYS days, with their member rows, then the member
URIs missing that long. It first reports where every missing one stands:
outside `--namespace`, too recent, kept by the idmap record's
`keepMissing`, or to be deleted. `--dry-run` stops after the report.
`--namespace` limits expiry to member URIs under the names given (source
names, URI prefixes, or stored prefixes ending `:`); a YUID then expires
only when all its members are under them. `keepMissing` entries are
never expired.

**Order.** Several actions run in this order: `--bloat`, the one-off
changes, `--rewrite`, `--expire-yuids`, `--vacuum`. `--rewrite` locks
each table exclusively for as long as it runs and needs as much free disk
as the table, so it only takes named sources, never a group.

It is always a run (`<log_dir>/pg-maintain-<time>/`), its report in
`driver.log`, so a long expiry can be followed with `lux watch`.
Everything but `--bloat` refuses while a build runs.

| Option | Meaning |
|---|---|
| `--vacuum`, `--optimize` | VACUUM (ANALYZE, FREEZE) the tables. |
| `--bloat` | Report each table's size and the space VACUUM cannot return. |
| `--rewrite` | CLUSTER the named tables (needs `--source` names). |
| `--drop-time-indexes` | Drop the insert_time index from caches that never use it. |
| `--identifier-text` | Make `VARCHAR(n)` identifier columns `text` (no rewrite; a brief lock per table). |
| `--idmap-indexes` | Build the idmap's covering `(yuid, uri)` index concurrently and drop the `(yuid)` one. |
| `--keep-old-index` | With `--idmap-indexes`: keep the old index. |
| `--expire-yuids DAYS` | Delete YUIDs and member URIs no build has seen for more than DAYS days. |
| `--namespace NAMES` | With `--expire-yuids`: only member URIs under these. |
| `--dry-run` | With `--expire-yuids`: report only, delete nothing. |
| `--cache C` | Cache types (default `datacache,recordcache`). |
| `--map NAMES` | Maps for `--vacuum` / `--bloat`, or `all`. |
| `--force` | Run even though a build looks to be running. |

### lux idmap-report

Report on a subsidiary identity map: what it took from its master, and
what it has decided since. See [subsidiary-idmap.md](subsidiary-idmap.md).

```
lux idmap-report                                  # summary of the configured idmap
lux idmap-report --map idmap_sub
lux idmap-report --diff                           # every URI that differs from the master, as TSV
lux idmap-report --diff --kind swapped --out diverged.tsv
lux idmap-report --changes --since 2026-09-01     # the audit trail, oldest first
lux idmap-report --changes --op merge --op remint
```

The summary counts what was copied from the master, what has diverged
(swapped, added, removed, unseen), the YUIDs minted here and the changes
logged. It is read-only; the summary and `--diff` read the whole map, so
they take a while on a large one. A map that is not a subsidiary is
refused. One URI's standing is shown by `lux show`.

| Option | Meaning |
|---|---|
| `--map NAME` | The subsidiary map (default the configured idmap). |
| `--diff` | List every URI whose identity differs from the master's. |
| `--kind K` | With `--diff`: `swapped`, `added`, `removed` or `unseen` only. |
| `--changes` | List the audit trail, oldest first. |
| `--since TIME` | With `--changes`: entries at or after this time. |
| `--op OP` | With `--changes`: only this operation. Repeatable. |
| `-o`, `--out FILE` | Write the TSV to a file. |

---

## 12. Information and tools

### lux help

```
lux help                    # every command
lux help harvest            # one command's options (as lux harvest --help)
lux help --json             # every command and its options as JSON
lux help harvest --json
```

| Option | Meaning |
|---|---|
| `topic` | A command whose options to show. |
| `--json` | Print as JSON, as the web UI reads it. |

### lux list

List what is configured.

```
lux list                     # internal, external and results sources
lux list --source external
lux list --source aat,lcnaf
lux list --maps              # the map stores
lux list --indexes           # each source's index artifacts
lux list --artifacts         # the artifacts and whether each is stale
```

| Option | Meaning |
|---|---|
| `--maps` | List the map stores. |
| `--indexes` | List the index artifacts per source. |
| `--artifacts` | List the artifacts and whether each is stale. |

### lux show

Look a record up through every stage of the pipeline: where it is, under
which key, its identity, and its JSON.

```
lux show http://vocab.getty.edu/aat/300033618
lux show aat:300033618                          # a curie
lux show obj/12345 --source ycba                # a source's own identifier
lux show 7f3a1c2e-...                           # a YUID: its merged record and members
lux show aat:300033618 --cache recordcache      # and print that record
lux show aat:300033618 --map                    # also map the stored raw record now
lux show aat:300033618 --cache merged --validate
lux show aat:300033618 --raw                    # everything, as JSON
lux show --sample aat --cache recordcache --type Type -n 20
```

One line per stage: the datacache, the recordcache, the identity map
(YUID and members, and for a subsidiary map its standing against the
master), the merged record and the MarkLogic document. It also lists the
entity judgments, rule-table rows, record fixes, pairs and AI values that
apply to the record. Keys are tried in every form the pipeline writes.
Nothing is stored or fetched. `--map` runs the source's mapper on the
stored raw record with today's code, storing nothing (it builds every
source first, since mappers read each other).

| Option | Meaning |
|---|---|
| `ref` | A URI, a curie (`source:identifier`), a YUID, or an identifier with `--source`. |
| `--cache STAGE` | Print this stage's record: `datacache`, `recordcache`, `mapped`, `identity`, `merged` or `marklogic`. With `--sample`, the cache to list. |
| `--map` | Also map the stored raw record (stores nothing). |
| `--validate` | Validate the `--cache` record (default recordcache; merged for a YUID); exit 1 if invalid. |
| `--raw` | Print everything as JSON. |
| `--sample SOURCE` | List keys of SOURCE's `--cache` instead of looking one up. |
| `--type CLASS` | With `--sample`: only records of this class (reads every record). |
| `--since TIME` | With `--sample`: only records with a record time from this on. |
| `-n N` | With `--sample`: how many keys (default 50). |

### lux config

Show, check and edit the configuration records in the files they come
from. The configuration is read, never instantiated: nothing connects to
a database.

```
lux config list                          # every record: key, type, name, store, file
lux config list --disabled               # only the records switched off
lux config list --type artifact
lux config show aat                      # the record's file as it is
lux config show aat --path               # only where it is
lux config show aat.reconcile_label      # a source's index, as the artifact record derived from it
lux config check                         # every record; exit 1 if any has an error
lux config check aat ycba
lux config set aat merge_order 12        # a JSON value, or bare text for a string
lux config set aat indexes.reconcile_label.maxAgeDays 30
lux config unset aat merge_order
lux config edit aat                      # $VISUAL / $EDITOR, checked before it is saved
lux config diff aat --file new.json      # what writing new.json would change (or stdin)
lux config new wd2 --type external       # print a template to fill in
lux config new wd2 --store sources --file wd2.json
lux config delete wd2                    # asks for the key to be typed; --force does not
```

A secret (`password`) is printed as `"***"` by `show` and in every diff
`lux config` prints; the file keeps it. A file made with `show` keeps the
`"***"`: `diff --file` reads it as the stored value, and `new --file` (or
`set` to `***`) refuses it: put the secret itself in, or leave the key out.
Better still, keep the Postgres password in the `.env` (`LUX_PG_PASSWORD`,
0600), where `lux initialize` puts it.

Records are written back to the store they came from (the configuration
directory or a sub-config store) as normalized JSON (2-space indent).
Before writing, the record is checked: against the JSON Schema of the
key catalogue (types and required keys), that every `*Class` imports, a
source's name is its key, map names are unique, and more. `set`, `unset`,
`edit`, `new`, `delete` and `revert` refuse while a build runs.

**This machine only: `--local`.** In a pipeline-configs checkout, change
the configuration for this machine without editing the checkout (so `git
pull` still works). The change is a JSON merge patch in the directory
`LUX_LOCAL_CONFIG` names: `<key>.json` for one record, `@<type>.json` for
every record of a type. A `null` removes a key. The change is refused
only if it gives the record an error it did not have already; one the
record already had is a warning, and a record the change disables is not
checked.

```
lux config set system max_distance 2 --local
lux config set @external allow_network false --local   # every external source
lux config set ypm_new disabled true --local           # switch a record off here
lux config unset aat merge_order --local
lux config revert system max_distance                  # the configuration's value again
lux config revert aat                                  # every local change to aat
lux config show system --effective                     # the record as lux reads it here
```

`list` marks records a local override changes, `show` says so, and
`check` checks each as changed and warns of an override that changes
nothing.

| Option | Meaning |
|---|---|
| `action` | `list`, `show`, `check`, `set`, `unset`, `edit`, `diff`, `new`, `delete` or `revert`. |
| `items` | The record key; for `set`, then the key path and the value; for `check`, any number of keys. |
| `--path` | `show`: print only the record's file. |
| `--effective` | `show`: the record as lux reads it here, local overrides applied. |
| `--local` | `set`, `unset`: change this machine only. |
| `--type T` | `new`: the record's type (for the template); `list`: only this type. |
| `--disabled` | `list`: only records with `"disabled": true`. |
| `--store NAME` | `new`: the sub-config store to put it in (default the configuration directory). |
| `--file FILE` | `diff`, `new`: read the record from a file instead of stdin. |
| `--force` | Write while a build looks to be running; `delete` without asking. |

### lux watch

Attach to a running or finished run and show its workers and logs.

```
lux watch <log_dir>/reconcile-2026-11-03-101500    # one run
lux watch <log_dir>/build-2026-11-03-101500        # a build, step by step, to the end
lux watch --latest                                 # the newest run (its build, if in one)
```

The view has a row per worker and tails every log, including the
driver's, so the work after the workers finish (reconcile's identify,
metatypes and write-refs) is shown too. It ends when the run's record
says the run is over. Watching a build follows its steps in turn.
Stopping `lux watch` never stops the run.

| Option | Meaning |
|---|---|
| `prefix` | The run's directory. |
| `--latest` | Watch the newest run in `log_dir`. |
| `--interval S` | Seconds between file reads (default 0.5). |
| `--workers N` | Worker count (default: from the status files). |

### lux timing-report

Add up a build's per-slice timing, stage by stage, and its profiles.

```
lux timing-report                              # each phase's latest run in log_dir
lux timing-report --phase merge
lux timing-report --dir <log_dir>/build-<ts>   # one run, or a build's steps
lux timing-report --compare old/ new/          # two runs side by side
lux timing-report --profile                    # and the top 20 functions
lux timing-report --profile 40 --phase reconcile
lux --no-ui timing-report                      # plain text, for logs and diffs
```

For each phase: records, wall time, worker- and cpu-hours, each stage's
share of the worker time (nested stages under their parent), and the slow
and fast slices. With several phases, a summary follows: start to end, a
timeline, the stages that took the most time, and phases that waited on
a slow slice. It works on a running build (a phase in flight shows
partial numbers) and is read-only.

| Option | Meaning |
|---|---|
| `--dir DIR` | A run's or build's directory, or one holding runs (default `log_dir`). Read without loading the configuration. |
| `--phase P` | Only this phase, e.g. `merge` or `reconcile-refs`. |
| `--compare A B` | Two runs' or builds' directories side by side, changes coloured better or worse. |
| `--profile [N]` | Also the top N (default 20) functions from a `--profile` run's `.prof` files. |

### lux testinstall

Check an installation step by step.

```
cd /srv/lux && lux testinstall
lux testinstall --skip-workers
```

Each check prints OK, WARN or FAIL, and the command stops at the first
failure with a non-zero exit. A WARN is something to act on, not a
failure. In order: a `.env` is found; `LUX_BASEPATH` is set; the
configuration directory exists; the configuration loads; Postgres
answers; the
idmap is reachable; the globals load; every source's components build;
every data directory exists and is writable; the machine alias is set
when an upload needs it; no old index files are left in `indexes_dir`
(WARN naming each and what to do first); the schema files are present;
any bash completion script in `~/.lux/lux.bash` or bash-completion's
directory is the one this lux makes (WARN naming the `lux completion`
command that makes it again); `max_workers` workers can be spawned;
Postgres's settings match `lux pg-tune`'s (WARN); and last, every artifact is made and current (an
unusable one fails, a stale one is a WARN).

| Option | Meaning |
|---|---|
| `--skip-workers` | Do not spawn worker processes to check the engine. |
| `--workers N` | Workers for the engine check and the Postgres sizing (default `max_workers`). |
| `--skip-pg-tune` | Do not compare Postgres's settings with `lux pg-tune`'s. |

### lux initialize

Create or complete an installation: data directories, configuration,
`.env`, schemas, database. Also `lux install`.

```
lux initialize /srv/lux                       # clone project-lux/pipeline-configs into it
lux initialize /srv/lux --configs ~/pipeline-configs   # a local checkout instead
lux initialize /srv/lux --clone URL           # another repository of the same shape
lux initialize /srv/lux --samples             # the samples shipped in docs/sample_config
lux initialize /srv/lux                       # again later: finishes whatever is not done
```

Every step checks its own state, so it can be rerun after a failure and
carries on from where it got to. Nothing already in place is
overwritten.

What it does:

- **Configuration.** Clones pipeline-configs into `<dir>/pipeline-configs/`
  (or copies `--configs`, or installs `--samples` into
  `<dir>/config_cache/`). A checkout is never edited: this machine's
  changes to its records go in `<dir>/local` as local overrides.
- **`.env`.** Writes the machine settings (`LUX_BASEPATH`,
  `LUX_BASE_DIR`, the directories, the database, `LUX_MACHINE_ALIAS`,
  an empty `LUX_GOOGLE_SHEET_ID` to fill in) to `~/.lux/default.env`
  (with `~/.lux/.env` linked to it) on a machine's first installation,
  else `~/.lux/<dir name>.env`; or `<dir>/.env` with `--no-home-dotenv`.
  Mode 0600: it may hold the database password.
- **Directories** named by the configuration and the `.env`.
- **Schemas**: the Linked Art JSON schemas the validator reads, into
  `<data_dir>/schema/` (only missing files).
- **Database**: when Postgres answers and the role may create databases,
  asks for the database name (default `lux`) and whether to create it,
  then creates the idmap's tables and writes a first update token.
- **Bash completion**: with the `.env` in `~/.lux`, writes
  [`lux completion`](#lux-completion)'s script to `~/.lux/lux.bash` when
  there is none. One already there is left as it is (`lux testinstall`
  says when it is out of date).

Finish with `lux testinstall`. For a bash user, the last of the next
steps it prints is the line that sources `~/.lux/lux.bash` from
`~/.bashrc` (`~/.bash_profile` on macOS), unless a startup file already
names it. initialize never edits those files. With `--no-home-dotenv`,
it prints the `lux completion` command that makes a script instead. Asked questions take their defaults when
no one is at the keyboard.

| Option | Meaning |
|---|---|
| `directory` | Where the installation lives (default the current directory). |
| `--configs DIR` | A pipeline-configs checkout to install from instead of cloning. |
| `--clone [URL]` | Clone this configuration repository (default project-lux/pipeline-configs). |
| `--samples` | Install the sample configuration instead. |
| `--no-schemas` | Do not fetch the JSON schemas. |
| `--dbname NAME` | The Postgres database to create or adopt (default `lux`); lower case letters, digits and `_` (a typed name too), else refused. |
| `--create-db` | Create the database and idmap without asking. |
| `--no-create-db` | Never offer to create the database. |
| `--home-dotenv` | Put the `.env` in `~/.lux` without asking. |
| `--no-home-dotenv` | Put the `.env` in `<dir>/.env`. |
| `--machine-alias NAME` | This machine's alias (`LUX_MACHINE_ALIAS`): where its uploads go. Default: asked, suggesting the host name. |

### lux pg-tune

Suggest Postgres settings for this pipeline, sized to this machine and
build. Changes nothing.

```
lux pg-tune                    # inspect the machine and the server, print what to change
lux pg-tune --workers 32       # size for 32 workers
lux pg-tune --measure-io       # add an fsync / sequential-write probe
lux pg-tune --all              # print the settings already right too
lux pg-tune --no-db            # the machine only, without connecting
lux pg-tune --sql ~/pg-tune    # also write the SQL as files, and say how to run them
```

It reads the machine's CPUs, memory and storage and the server the
configuration's cache settings point at, and prints `ALTER SYSTEM`
statements (and the REINDEX, prewarm and table storage statements the
pipeline wants) for a superuser to review and run. `--sql DIR` writes
them as three scripts to run in order (`pg-tune-1-settings.sql`, then,
after the restart, `pg-tune-2-after-restart.sql` and
`pg-tune-3-database.sql`) and prints the commands that run them.
`lux testinstall` ends with the same check.

| Option | Meaning |
|---|---|
| `--workers N` | Worker processes a build will use (default `max_workers`, else 24). |
| `--measure-io` | Probe fsync latency and sequential write throughput. |
| `--io-path DIR` | Where to probe (default the data directory). |
| `--all` | Print settings that are already right too. |
| `--no-db` | Do not connect; size from the machine alone. |
| `--idmap-table T` | The idmap's table, whose size sizes `shared_buffers` (default from its map record); a plain Postgres name (lower case letters, digits, `_`), else refused. |
| `--sql DIR` | Also write the statements as SQL files and print how to run them. |

### lux guess-dump-type

Print the `input_files` block that describes a source's dump files, for
pasting into its configuration ([loader-dsl.md](loader-dsl.md)).

```
lux guess-dump-type --source ror            # scan ror's dumps directory
lux guess-dump-type --source all
lux guess-dump-type --path /data/input/dnb  # a directory or file; no configuration needed
lux guess-dump-type --source ror --explain  # the evidence for each guess
lux guess-dump-type --source ror --type export
```

Only the JSON goes to stdout; notes and the files it could not place go
to stderr, and the exit status is 1 when any file could not be placed.
Nothing is written.

| Option | Meaning |
|---|---|
| `--path PATH` | A dump file or directory to describe. |
| `--type T` | The `input_files` key to put the entries under (default `records`). |
| `--explain` | Print the evidence for each guess on stderr. |

### lux viz

Draw how reconciliation connected two records of one identity.

```
lux viz --recid http://vocab.getty.edu/aat/300033618,http://www.wikidata.org/entity/Q3305213
```

Both URIs must already be in the same identity. The identity's records
are reconciled again in this process with debugging on, recording which
URI led to which (`eq` an equivalent, `uri` an identifier index hit,
`nm` a name index hit). The graph is drawn in the terminal with a key
and the shortest path between the two. Records fetched for this are not
stored. Needs `pip install -e .[ui-extras]`. The web UI's Graph page
draws the same.

| Option | Meaning |
|---|---|
| `--recid FROM,TO` | Two URIs of the same identity (required). |

### lux interactive

A Python console with the configuration loaded.

```
lux interactive
echo 'print(len(cfgs.external))' | lux interactive
```

The namespace holds `cfgs` (the configuration), `idmap` (`None` when the
map cannot be reached), `ref_mgr()` (a reference manager, built on first
call), Rich's `print` and `inspect`, and `setup_for(task, *sources,
**options)`, which returns a one-worker manager for a command:
`setup_for("load", "ror").run_single()` runs a load in this process.
History is kept in `<base_dir>/.python_history`.

### lux serve

Start the web UI: configuration, records, runs and commands in a
browser. See [web.md](web.md).

```
lux serve                                   # http://127.0.0.1:8321/, opens the browser
lux serve --port 9000 --no-open
lux --env staging serve                     # another installation
lux serve --host 0.0.0.0 --token SECRET     # reachable from other machines: needs a token
```

Needs `pip install -e .[web]`. Defaults can be set in the system record's
`web` block (`{"host": ..., "port": ...}`). Listening on an address
other machines can reach is refused without `--token` (or
`LUX_WEB_TOKEN`); a browser then opens a page once with `?token=SECRET`,
and other clients send `Authorization: Bearer SECRET`.

| Option | Meaning |
|---|---|
| `--host ADDR` | Address to listen on (default 127.0.0.1). |
| `--port N` | Port (default 8321). |
| `--token T` | Required of every request; needed for a host other than loopback. |
| `--no-open` | Do not open a browser. |
| `--reload` | Restart when the code changes (development). |

### lux completion

Print a bash completion script for `lux`.

```
lux completion > ~/.local/share/bash-completion/completions/lux   # loaded on first use
lux completion > ~/.lux/lux.bash      # or anywhere, with `source ~/.lux/lux.bash` in ~/.bashrc
lux completion --names sources        # what the script asks for a source name
```

The script is generated from the commands' own parsers, so it knows every
command, option and choice of the installed code; make it again after
upgrading lux. It completes commands; global options anywhere and a
command's own after it; choices (`--log`, `--engine`, `export --format`,
`build --from`, `config`'s action, `help`'s topic); files and directories
for path options (`--prefix`, `--file`, `watch`, `restore`); `~/.lux/NAME.env`
names for `--env`; and names from the configuration: sources (`--source`,
`--index`, `show --sample`), maps (`--map`), artifacts (`artifact --type`),
uploads (`upload --type`) and records (`config show`, `set`, ...). Comma
lists complete their last item and leave out the ones already given
(`--source aat,lc<Tab>`, `build --skip`).

Names are read from the configuration that the command line's `--env` (or
the usual `.env` lookup) selects, through `lux completion --names KIND`,
which reads the configuration without connecting to anything. A shell keeps
the answer for five minutes, so only the first Tab of a kind waits (about
half a second). With no installation, no names are offered. Only names a
configuration key may have (letters, digits, `_`, `.`, `-`) are offered, and
the script matches them itself with globbing off: a name, or an `--env`
file's name, is never expanded or run by the shell. The script needs
bash 3.2 or later (macOS's `/bin/bash` will do) and no bash-completion
package. It does not support zsh.

`lux initialize` writes the script to `~/.lux/lux.bash` when there is none
and prints the line that sources it. It never replaces one. After an
upgrade, `lux testinstall` warns when a script in `~/.lux/lux.bash` or
bash-completion's directory is out of date; a script made before 2026-12-25
expands names it is given, so make it again:

```
lux completion > ~/.lux/lux.bash      # then start a new shell
```

| Option | Meaning |
|---|---|
| `--names KIND` | Print the configuration's `sources`, `maps`, `artifacts`, `uploads` or `records`, one a line. |

---

## 13. Environment variables

**Machine settings** live in the `.env` (see `env.template` in the
repository for every one, with comments). They win over the system
record, which wins over the code's defaults.

| Variable | Meaning |
|---|---|
| `LUX_BASEPATH` | The configuration directory (required). |
| `LUX_BASE_DIR` | The installation's root; relative directories resolve under it. |
| `LUX_DATA_DIR`, `LUX_EXPORTS_DIR` | Data files and exports (required, here or in the system record). |
| `LUX_DUMPS_DIR`, `LUX_INDEXES_DIR`, `LUX_LOG_DIR`, `LUX_TEMP_DIR` | Dumps, indexes and every LMDB (a fast disk), run directories, scratch (a fast disk). |
| `LUX_NT_DIR`, `LUX_DISTRIBUTION_DIR`, `LUX_BACKUP_DIR`, `LUX_ARTIFACTS_DIR` | Optional directories with fallbacks. |
| `LUX_MAX_WORKERS` | Default worker count. |
| `LUX_IDMAP_NAME` | The map record that is the identity map. |
| `LUX_MACHINE_ALIAS` | This machine's short name, used in upload destinations. |
| `LUX_CANONICAL_IDMAP` | On the production machine only: the idmap LUX is published from (`lux upload --type wikidata_ids_plan`). |
| `LUX_AWS_PROFILE` | The `~/.aws` profile for S3 reads and writes. |
| `LUX_PG_HOST`, `LUX_PG_PORT`, `LUX_PG_USER`, `LUX_PG_PASSWORD`, `LUX_PG_DBNAME` | The Postgres connection. |
| `LUX_LOCAL_CONFIG` | The local override directory (`lux config --local`). |
| `LUX_GOOGLE_SHEET_ID`, `LUX_GOOGLE_SERVICE_ACCOUNT` | The curators' sheet and the service account key that reads it. |
| `LUX_CHAI_DSN` | The connection string for AI results (chai). |

**Tuning and behaviour**, usually set in the shell for one run:

| Variable | Meaning |
|---|---|
| `LUX_PROFILE=1` | Profile workers with cProfile (as `--profile`). |
| `LUX_EXPORT_GZIP`, `LUX_EXPORT_CHUNK` | Export compression level and query size. |
| `LUX_SORT_BUFFER`, `LUX_SORT_PARALLEL` | Identify's `sort` memory (default 25%) and parallelism (default the cores, up to 16). |
| `LUX_PIN_FILES=0` | Read LMDB files into memory but do not lock them there. |
| `LUX_WEB_TOKEN` | The web UI's token. |
| `RAY_ADDRESS` | A Ray cluster for `--engine ray` to join. |

---

## 14. Adding commands

A command is a module under `lux_pipeline/cli/` that defines
`CommandHandler` (see `cli/_handler.py`: `BaseHandler` for a one-shot
command, `CommandHandler` for one run by workers). Its module docstring
is its `lux help` text, the first line the summary. What else is true of
it is a class attribute of the handler: `group` and `position` (where the
web UI lists it), `runnable` (False: never started from a form),
`confirms` (why a run needs a typed confirmation, with
`confirm_unless(values)`), `guarded` (refuses while a build runs; adds
`--force`), `needs_configs` (False: entry does not load the
configuration; `read_configs()` reads it when needed).

A dotted command name is imported as it is, so a deployment can add
private commands without changing this package: `lux mypackage.mycommand`
imports `mypackage.mycommand` and runs its `CommandHandler`.

`lux completion` reads a new command's options from its parser. An option
whose value is a source, map, artifact, upload or record name, or a path
not typed as one, needs a line in `VALUES` in `cli/completion.py`.
