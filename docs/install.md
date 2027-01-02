# Installing the LUX pipeline

From a fresh machine to `lux counts`. The pipeline needs Python 3.11 or
later and PostgreSQL. Redis is no longer used; the stores that used it, and how
to move a configuration off it or bring it back, are in `old/README.md`.


## 1. System packages

### Ubuntu

From a brand new server (e.g. an instance in Spinup if you're at Yale), as
root:

```
apt install postgresql          # or the latest from https://www.postgresql.org/download/linux/ubuntu/
apt install python3-pip python3-venv git
apt install qlever              # the build machine: the reference graph (docs/refgraph.md)
su - postgres
createuser <user>
createdb <user>
```

On Ubuntu the server runs as the systemd unit `postgresql@<version>-main`,
which has `OOMPolicy=stop`: when the kernel's OOM killer takes one Postgres
process, systemd stops the whole server, every worker dies
(`BrokenProcessPool`, or `server closed the connection unexpectedly` in all
of them), and it does not start again by itself: `sudo systemctl start
postgresql@<version>-main`, once the stop has finished. Leave memory for
Postgres when choosing `--max-workers` for a load whose workers each parse a
large file.

### Mac

* Install Postgres: https://postgresapp.com/ works well
* Optionally pgAdmin: https://www.pgadmin.org/download/pgadmin-4-macos/
* Install Homebrew (https://brew.sh/), then `brew update`
* Set Postgres to start at login


## 2. The code

As your own user:

```
mkdir lux
cd lux
python3 -m venv ENV
source ENV/bin/activate
pip install --upgrade pip
git clone https://github.com/project-lux/data-pipeline.git
cd data-pipeline
pip install -e .[dev]           # the lux_pipeline package, the `lux` command, and the test tools
cd ..
```

`pip install -e .[ray]` adds the Ray engine (`--engine ray`); it is not
needed otherwise. `pip install -e .[web]` adds the web UI (`lux serve`:
FastAPI, uvicorn, Jinja2), and `.[ui-extras]` the identity graph (`lux
viz`, and the web UI's graph page). `lux help` lists the commands, and
`lux <command> --help` the options of one.

The web UI's defaults may go in the base (or system) record, as an
optional block; `lux serve`'s options win over it, and a token (for a
bind other than loopback) comes from `--token` or `LUX_WEB_TOKEN` in the
environment or `.env`:

```json
"web": {"host": "127.0.0.1", "port": 8321}
```

See [web.md](web.md).


## 3. An installation

`lux initialize` creates the data directories, installs a configuration,
writes the `.env` that points `lux` at it (in `~/.lux`, below), fetches the Linked Art schemas
the validator reads and creates the database tables. By default the
configuration is the live one, cloned from
[pipeline-configs](https://github.com/project-lux/pipeline-configs) into
`~/lux/data/pipeline-configs` (git must be installed):

```
lux initialize ~/lux/data                                  # clone project-lux/pipeline-configs into it
lux initialize ~/lux/data --configs ~/lux/pipeline-configs # a pipeline-configs checkout you already have
lux initialize ~/lux/data --samples                        # the samples in docs/sample_config instead
```

`lux install` is the same command. A rerun keeps whichever configuration
the directory already has. `LUX_BASEPATH` is the checkout's `system/`
directory (`~/lux/data/pipeline-configs/system`); its sub-config stores
are in `subs/`. The clone is a git checkout, and `lux initialize` never
writes into it: this machine's directories and database go in the `.env`,
and any change to a record in the local override directory (below), so
`git pull` always picks up later configuration changes cleanly. (An
installation made before 2026-12-03 may have edits in the checkout, the
maps moved off Redis: `git checkout -- subs/maps_cache` before pulling;
pipeline-configs makes the same change.)

### This machine's changes to the configuration

A record changed for this machine only (a smaller `max_distance` on a
test machine, `allow_network` on, a source pointed at another file) is a
JSON merge patch in the local override directory, which the `.env`'s
`LUX_LOCAL_CONFIG` names (`lux initialize` makes `<installation>/local`).
`<key>.json` changes the record with that key and leaves the rest of it
as the configuration has it, so later upstream changes still arrive;
`@<type>.json` changes every record of a type; `null` removes a key, and a
file that is just `null` removes the record:

```
lux config set system max_distance 2 --local         # local/system.json: {"max_distance": 2}
lux config set @external allow_network false --local # every external source
lux config unset aat merge_order --local             # local/aat.json: {"merge_order": null}
lux config show system --effective                   # the record as lux reads it here
lux config revert system max_distance                # the configuration's value again
lux config list                                      # marks the records changed here
lux config check                                     # checks them as changed
```

For example, a mirror whose `latest/` directory keeps links to the previous
dump's parts stops `rsync -L` (exit 23, nothing copied); point the source at
the dated directory instead, and delete what the next month's names no
longer match, or the loader reads both months' parts:

```
lux config set wikimedia rsync.source rsync://dumps.wikimedia.your.org/wikimedia-dumps/commonswiki/20261201/ --local
lux config set wikimedia rsync.include '["commonswiki-20261201-pages-articles-multistream[0-9]*.xml-p*.bz2"]' --local
lux config set wikimedia rsync.delete true --local
```

A newer dump means setting all three again with its date.

The `.env`'s machine settings still win over a patch of the system record.
Without `--local`, `lux config set` edits the record's file: in a checkout,
a change to commit and share.

`"disabled": true` switches a record off (a source, map, sub-config
store, artifact or rule; `config_schema.DISABLEABLE`): it is read but
treated as not there, so a source is not loaded, downloaded, reconciled or
built, and its index artifacts are not derived. Unlike removing the
record, `lux config` still shows it (`list` marks it `(disabled)`), so
switching it back on is one command:

```
lux config set pleiades disabled true --local   # off on this machine
lux config revert pleiades disabled             # on again
lux config set pleiades disabled true           # off everywhere (in the checkout)
```

Something else that names a disabled record (an artifact's `sources` or
members) finds it missing, as it would a record that was never there:
`lux config check` says which.

Until 2026-12-02 pipeline-configs had both under a `configs/` directory,
so an older installation's `.env` names `.../pipeline-configs/configs/system`.
After a `git pull` past that change, run `lux initialize` in the
installation again: it points `LUX_BASEPATH` at the new place and keeps
the rest of the `.env`, wherever it is: the installation's own, or the
`~/.lux` file `lux initialize` wrote for it.

Every step checks its own state, so if one fails (Postgres not running,
no network) fix the cause and run the same command again; nothing already
in place is overwritten. Then edit the installation's `.env` for this
machine (directories, `LUX_MAX_WORKERS`, the Postgres connection; see
"This machine's settings" below) if the defaults are not right, and check
everything:

```
lux testinstall                 # lux --env <name> testinstall for a later installation
```

It prints one line per check and stops at the first failure: the `.env`,
the configuration, Postgres, the idmap, the
sources' components, the data directories, the schemas, and that worker
processes can be started.

For Tab completion in bash, initialize writes `~/.lux/lux.bash` and its
last next step is the line that sources it from `~/.bashrc`
(`~/.bash_profile` on macOS). Add it yourself: initialize never edits your
startup files. After upgrading lux, `lux completion > ~/.lux/lux.bash`
makes it again; `lux testinstall` warns when it is out of date.

Files a build reads that a generator makes or a download fetches are
artifacts ([artifacts.md](artifacts.md)), configured as `"type":
"artifact"` records (pipeline-configs has them in
`subs/artifacts_cache/`). `lux build` makes the stale ones in its
`artifacts` phase; to make them before a first build, or to see their
age and whether any is stale:

```
lux artifact --stale            # make every stale one (a store after its members)
lux artifact                    # list them: made when, how many rows, stale or not
```

`lux testinstall` lists them too, and `lux serve` has an *Artifacts*
page. pipeline-configs has eighteen, and the sources' eight indexes:

| Kind | Artifacts | Needs |
|---|---|---|
| Asked of Wikidata's API, on production only (disabled elsewhere; [wikidata-ids.md](wikidata-ids.md)) | `wikidata_lux_id_edits` |
| Asked of a public service (SPARQL) | `getty_replacement_uris`, `getty_differents`, `unidentified_people_ulan`, `type_overrides`, `wikidata_differents`, `wikidata_source_differents`, `wikidata_merged` | the network |
| Downloaded | `bnf_links`, `dnb_mappings`, `ils_ycba_links` | the network |
| Made from the datacaches | `periods_by_name` (ils, lcsh), `place_parentheticals` (ils, lcnaf, lcsh, wikidata) | those sources loaded (section 4) |
| The curators' spreadsheet | `google_sheets` | `LUX_GOOGLE_SHEET_ID` and Google credentials (a service account's key file in `LUX_GOOGLE_SERVICE_ACCOUNT`, or a person's sign-in), or an `.xlsx` or CSV export of the sheet read with `lux artifact --type google_sheets --read PATH` |
| Copied files made outside the pipeline | `yul_wiki_recon` (in the package) | nothing |
| AI results from chai-engine ([ai-artifacts.md](ai-artifacts.md)) | `ai_links` (same-as links predicted by an LLM, once `matches-llm.csv`) | `LUX_CHAI_DSN`, chai's Postgres; or, with no way to reach it, a JSONL dump of its `lux_results` rows read with `lux artifact --type ai_links --read FILE` |
| Stores compiled from the others | `entity_judgments`, `record_fixes`, `rule_tables`, `pairs` | their members made |
| Source indexes, one for each entry of a source's `indexes` block (not records of their own) | `aat.reconcile_label`, `ulan.reconcile_label`, `lcnaf.reconcile_label` / `reconcile_id`, `lcsh.reconcile_label` / `reconcile_id`, `wikidata.reconcile_id`, `viaf.reconcile_id` | the source loaded (section 4); wikidata's and VIAF's from the rows `lux load` writes as it reads their dumps |

A store cannot be made while one of its members cannot, so an
installation with no copy of the spreadsheet, or with neither chai nor a
dump of it for `ai_links`, cannot make `pairs` (nor, without the sheet,
`entity_judgments`, `record_fixes` and `rule_tables`), and a build stops
on them.

`lux testinstall` also compares the server's settings with what `lux
pg-tune` recommends for this machine. To apply them:

```
lux pg-tune --sql ~/pg-tune
```

It writes `pg-tune-1-settings.sql` (`ALTER SYSTEM`, any database),
`pg-tune-2-after-restart.sql` (pg_stat_statements' settings, which exist only
once the restart has loaded it) and `pg-tune-3-database.sql` (the pipeline's
database), and ends with the commands that run them in order on this
machine: psql (Postgres.app's on a Mac), the restart, and pgAdmin's rule of
one statement at a time. Run `lux pg-tune` again after the first build: it
sizes `shared_buffers` from the identity map, which is empty until then.

A source's `name` starts its Postgres table names (`<name>_datacache`, ...),
and so does a map's when it has no `tableName`. Both must be lower case
letters, digits and `_`, starting with a letter or `_`, at most 40
characters: `getty_aat`, not `getty-aat`. A record with any other name stops
the configuration loading, naming the record and its file, so every `lux`
command and the "configuration builds" check fail on it; `lux config check`
and the web editor refuse to write one.

`lux` finds its configuration through `LUX_BASEPATH`: from the
environment, else the `.env` in the current directory, else
`~/.lux/.env` (parent directories are not searched). A `.env` sets only
`LUX_` variables (others are ignored, with a warning), and one owned by
another user or writable by others is not read: the configuration names
the code `lux` runs.

`lux initialize` writes the installation's `.env` in `~/.lux` (made mode
0700; every `.env` it writes is mode 0600), so `lux` works from any
directory:

* the first installation on the machine: `~/.lux/default.env`, with
  `~/.lux/.env` a symlink to it, so plain `lux` and `lux --env default`
  both use it;
* a later one, when either of those exists: `~/.lux/<name>.env`, `<name>`
  the installation directory's name (`lux --env <name>`); `~/.lux/.env`
  is left as it is.

It asks first (`--home-dotenv` answers yes, `--no-home-dotenv` no; with no
one at the keyboard, yes). No puts it in the installation directory,
`<dir>/.env`, read when `lux` runs from there; a `.env` in the current
directory still wins over `~/.lux/.env`. A rerun uses the file it wrote,
and an installation that already has `<dir>/.env` keeps it. Every new
`.env` has `LUX_GOOGLE_SHEET_ID=` with no value: the curators' sheet,
filled in on the machine that makes the `google_sheets` artifact (a build's
artifacts phase).

To switch between installations, give each one a named file in `~/.lux/`
and pick it with the global `--env` option, which wins over the shell's
`LUX_BASEPATH` and both `.env` files:

```
cp ~/lux/data/.env ~/.lux/prod.env        # an installation whose .env is in its directory
cp ~/lux-test/data/.env ~/.lux/test.env
lux --env test counts          # ~/.lux/test.env
lux --env prod counts          # ~/.lux/prod.env
lux --env ~/lux-test/data ...  # a directory's .env, or a file's path
lux --env ./staging ...        # one in the current directory: write ./
```

A bare name is only ever `~/.lux/<name>.env`; a file or directory in the
current directory needs a `/` (`./staging`).

`LUX_BASEPATH=/path lux ...` also works for a single command.

### This machine's settings

What differs from one machine to the next is in the `.env` beside
`LUX_BASEPATH`, not in the configuration, so every machine can use the same
pipeline-configs checkout unchanged. [`env.template`](../env.template)
lists them with what each is for:

| Variable | Setting | With neither it nor the record's key |
|---|---|---|
| `LUX_BASE_DIR` | `base_dir`, the root relative directories resolve under | required |
| `LUX_DATA_DIR` | `data_dir` | required |
| `LUX_EXPORTS_DIR` | `exports_dir` | required |
| `LUX_DUMPS_DIR`, `LUX_LOG_DIR` | `dumps_dir`, `log_dir` | unset |
| `LUX_INDEXES_DIR` | `indexes_dir`: the reconcile indexes and, in `artifacts/`, every artifact that is an LMDB | `data_dir` |
| `LUX_TEMP_DIR` | `temp_dir` | `<base_dir>/tmp` |
| `LUX_NT_DIR`, `LUX_DISTRIBUTION_DIR` | `nt_dir`, `distribution_dir` | `exports_dir` |
| `LUX_BACKUP_DIR` | `backup_dir` | `<data_dir>/backups` |
| `LUX_REFGRAPH_DIR` | `refgraph_dir`: the reference graph's QLever index (`lux refgraph`, docs/refgraph.md) | `<indexes_dir>/refgraph` |
| `LUX_REFGRAPH_URL` | `refgraph_url`: its QLever server | `http://localhost:7019` |
| `LUX_ARTIFACTS_DIR` | `artifacts_dir`: artifacts other than LMDB files, and the manifest | `<data_dir>/artifacts` |
| `LUX_MAX_WORKERS` | `max_workers` | the cores less three |
| `LUX_IDMAP_NAME` | `idmap_name` | the record's |
| `LUX_GOOGLE_SHEET_ID` | `google_sheet_id`: the curators' Google Sheet, for the `google_sheets` artifact | `<data_dir>/google_sheet_id.txt`, with a warning |
| `LUX_PG_HOST`, `_PORT`, `_USER`, `_PASSWORD`, `_DBNAME` | the cache defaults' Postgres connection | the cache defaults' values |

A variable wins over the system (or base) record's key, which wins over the
default; an empty one counts as unset. `lux initialize` writes
`LUX_BASE_DIR` and the directories the configuration does not set, and
with a pipeline-configs checkout `LUX_PG_DBNAME` / `LUX_PG_USER` for the
database it created, leaving any line already there alone. A `.env` whose
`LUX_BASEPATH` names another configuration than the one in use gives none
of these (a warning): `~/.lux/.env` for one installation never lends its
directories to another that `./.env` or `--env` names. Keep the `.env`
readable only by you (`chmod 600`) when it holds `LUX_PG_PASSWORD`.


## 4. Data

Download the sources' own dump files, and the published exports of the
sources that have one, then load the exports into the datacaches:

```
lux download --source all --type records --max-workers 10
lux download --source all --type export --max-workers 10
lux load --source all --type export --max-workers 10
```

Only the Getty vocabularies (`aat`, `tgn`, `ulan`) have a published
export (their datacaches, from the `yale-lux-data` bucket); every other
source is loaded from its own dump (below) or harvested (`lux harvest`,
[rebuild.md](rebuild.md) 1.4).

Use at least 10 workers for the downloads, more if the CPU and network
can take it. A file that fails is logged and the rest carry on; the
command exits non-zero at the end, and running it again with
`--no-overwrite` fetches only what is missing.

To load a source's own dump instead (`--type records`, the default), and
to make the source's reconciliation indexes (artifacts: from its
datacache, or for wikidata and VIAF from the rows the load wrote):

```
lux load --source wikidata --max-workers 24
lux artifact --source wikidata
```

`lux artifact --stale` makes every index not made yet, as a build's
`artifacts` phase does. An installation moved from an older pipeline has
its indexes' old files in `indexes_dir` (`label_to_aat.lmdb`, ...), which
are no longer read: `lux testinstall` lists them, with the `lux artifact
--from-file` command that publishes each as it is until it is made
([rebuild.md](rebuild.md) 1.3).

Then see what is there:

```
lux counts
lux list                    # the configured sources; --maps, --indexes
```


## 5. A first build

A new identity map (a new installation, or after `lux clear --map idmap
--force`) needs an update token and the global terms before the first
reconcile:

```
lux new-token
lux reconcile --baseline
lux identify
```

`--baseline` only writes the global terms' assertions; `lux identify`
gives them their YUIDs. Run it straight away: the build's reconcile
removes assertion files an earlier run left, so a baseline not
identified is lost, and without the global terms (primary name,
alternate name, the languages, ...) every reference to them has no id
and merge fails (`KeyError: 'id'` in the final mapper's names).

and then a build, as described in [rebuild.md](rebuild.md):

```
lux build --max-workers 24 --background
```

`--background` starts it as a process of its own and returns at once,
printing where its output goes and the `lux watch` command that follows
it; without it the build runs in the terminal. It runs the phases in
order, each a `lux` command of its own: `sheets`, `artifacts`,
`reconcile`, `identify`, `merge`, `portal` and `export`. `lux build
--dry-run` prints the steps without running any, and
`--skip-missing-indexes` reconciles without the indexes not built yet.
With no access to the Google Sheet, read an export of it once with `lux
artifact --type google_sheets --read <workbook.xlsx or directory>`; the
build's artifacts phase then cannot fetch the sheet, says so, and carries
on with that copy. A first build needs no `--clear`: there is
nothing to clear yet.

`lux watch --latest` shows a running build from any terminal, and `lux
serve` the same in a browser ([web.md](web.md)), where a build can also be
started: *Commands* → *the build page*.
