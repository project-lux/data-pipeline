# How to Rebuild the Dataset with the Pipeline

Every step is a `lux` command (`lux help` lists them, `lux <command>
--help` gives the options). They need the installation's `.env`, in
`~/.lux/` or the directory they run from (see [install.md](install.md)). Parallel
commands take `--max-workers N` (default: `max_workers` in the base
configuration) and show a console view; `lux watch --latest` attaches to
a running build from another terminal. Any of them takes `--background`
(`-b`): it starts as a process of its own, survives the terminal closing,
and `lux` returns at once with the `lux watch` command that follows it and
the `kill` that stops it; its output goes to `<prefix>/stdout.log`.


## 1. Ensure data caches are up to date

### 1.1. Fetch the latest dump files for sources that have them

* Which files a source needs comes from its configuration
  (`remoteDumpFile` + `dumpFilePath`, or the `input_files` block).
* `lux download --source wikidata` fetches one source's files;
  `lux download --source all --type records --max-workers 10` fetches every
  source's. `--no-overwrite` keeps files already there.
* A file that fails is logged and the rest carry on; the command exits
  non-zero at the end.
* Sources that have datasets in S3 may need special handling
  * Example: `nohup aws s3 --profile <profile> sync <bucket> <directory> &`
* NDL's names (`japan`) have no download: NDL sends the whole file
  (JAPAN/MARC (A), `jma_all_<date>.zip`) when asked. Put it in
  `<dumps_dir>/japan/` and name it in the source's `input_files`.

### 1.2. Load them with the loader for that source

* `lux load --source <name> --clear` empties the source's datacache and
  loads the downloaded dump file into it; big dumps take `--max-workers 24`
  (each worker loads one slice).
* Load **wikidata before viaf**, in a run of its own. VIAF's load keeps a
  cluster's Wikidata link (its identifier index row and, when mapped, its
  equivalent) only when the item in the wikidata datacache has the
  cluster's class; the wikidata fetcher is off while VIAF loads, so an item
  not there is a miss, never a request. `lux load --source viaf` refuses
  while the wikidata datacache is empty, and refuses a run that loads
  wikidata too (`--source wikidata,viaf`, `--source all`): run `lux load
  --source wikidata --max-workers 24` first, then the other sources (the
  refusal names them).
* A slice that failed can be loaded again on its own: give it the failed
  run's own directory name under another parent, so its index rows
  complete the same set (`lux load --source wikidata --max-workers 16
  --my-worker 7 --prefix <log_dir>/retry/<the failed run's directory name>`).
  The same `--max-workers` as the failed run, so the slice is the same.
* When it finishes, check the number of records with `lux counts --source <name>`.
* If it hasn't loaded, check for any errors, and whether the file is in
  the right place with the right name (`lux guess-dump-type --source
  <name>` shows how the files on disk would be described).

### 1.3. Rebuild the reconciliation indexes

* The indexes used for reconciliation are artifacts, one per entry of a
  source's `indexes` block (`lcnaf.reconcile_label`,
  `wikidata.reconcile_id`; docs/artifacts.md, "Source indexes"). Make a
  source's again with `lux artifact --source <name>`, or one with
  `lux artifact --type <source>.<index>`.
* `lux artifact --stale` (and `lux build`'s artifacts phase) makes every
  index that is never made, older than its `maxAgeDays` (default 90) or
  whose source record changed what decides it. New records in a datacache
  do not make an index stale: `lux artifact` notes how much newer the
  datacache is, and you decide when to make it again.
* A source made from its datacache is split across every worker
  (`--max-workers 24`): each writes sorted runs of its slice, then each
  index is merged from them into a new file moved into place, several at
  once. A build that fails leaves the old index as it was.
* Wikidata's and VIAF's identifier indexes are not read from their
  datacaches: `lux load` writes their rows as it reads the dump (1.2),
  into `<indexes_dir>/artifacts/.rows/`, and `lux artifact` only merges
  the newest complete set. A load with newer rows makes the index stale,
  so the next `lux artifact --stale` merges them; until a source is
  loaded once there are no rows and its index cannot be made. The rows are
  kept, and `lux backup --index` takes them with the index, so it can be
  made again without the dump.
* The files the indexes were before they were artifacts
  (`label_to_aat.lmdb`, `id_to_wikidata.lmdb`, `global_equivs.lmdb`, ...,
  directly in `indexes_dir`) are not read. `lux testinstall` lists any
  left, with what to do before deleting each: an index not made yet can
  be published from its old file as it is, `lux artifact --type
  wikidata.reconcile_id --from-file <indexes_dir>/id_to_wikidata.lmdb/data.mdb`
  (a stand-in: a warning until the index is made or merged from load rows).
* `lux reconcile` refuses to start while an index is missing or out of
  date; `--skip-missing-indexes` reconciles without it.
* `lux counts --index <name>` shows their sizes.

### 1.4. Fetch the latest records

* Run the harvesters for the internal sources: `lux harvest --source <name>`
  walks the activity stream back to the last harvest.
* `lux harvest --source all --two-phase --max-workers 12` lists the changed
  records first and then fetches them in parallel.
* A harvest logs every record it stores or deletes in
  `<data_dir>/changes/<source>.jsonl`, for `lux update`; it does not touch
  the idmap. A build with `--clear` does not need the log.
* `lux harvest --source wikidata` brings the Wikidata items the last build
  used (1.5 million of 120 million) up to date without a new dump: the
  changed are fetched from Wikidata's API, and the deleted and merged
  removed, as in the next dump. Run it before the build, not after its
  `lux clear`: the recordcache is the list of what was used. One worker,
  at the rate Wikidata allows. Expect a few hours: looking up 1.5 million
  rows in the datacache takes up to an hour and a half when none is in
  memory, and 100 items a second at best are fetched (27,000 of those used
  changed in a day, 95,000 in a week, 450,000 in a month, December 2026).
  A harvest that is stopped goes on where it was. A new dump is still needed now and then: items no build has used
  and the `wikidata.reconcile_id` index only come from one.
* `lux harvest --source japan` applies NDL's weekly files of names since
  the last one applied, or since the whole file was loaded: a minute or
  so. NDL lists a year of them; a warning says when what is loaded is
  older than that, and a new whole file is needed.
* These can take a long time too. For big change sets, loading a dump file
  is faster.
* As above, use `lux counts` to verify.

### 1.5. Back up the identifier map

* If we lose the identifier map, we have a big problem: every YUID, and so
  every published URI, is in it and nowhere else.
* `lux backup --map idmap` copies it (and `lux backup --all` every cache,
  map and index) to `backup_dir`; `lux restore <dir> --map idmap --force
  --allow-unsigned` puts it back (it is not signed: see below). Check the free space first. That copy is on the same
  machine, so it is not enough on its own: see "Backing up the idmap".

#### Backing up the idmap

The production build server's idmap is the canonical one. Every machine
backs up its own to `s3://yale-lux-data/backup/<machine alias>/idmap/`,
through the upload record `idmap_backup` (pipeline-configs
`subs/uploads_cache/`, `IdmapBackupUploader`):

* **Set up once per machine.** A machine alias, `LUX_MACHINE_ALIAS` in its
  `.env` (`lux initialize` asks for it); AWS credentials that can write to
  the bucket (an instance role, `~/.aws`, `AWS_*`: never the
  configuration), best pinned with `LUX_AWS_PROFILE=<profile>` in the
  `.env`, which every lux process then uses whatever its shell has
  (`AWS_ACCESS_KEY_ID` and `AWS_PROFILE` included); boto3,
  `pip install -e '.[s3]'`. A backup logs where its credentials came from. Then
  `lux upload --type idmap_backup --check` says whether it can write there,
  and `lux upload --type idmap_backup` makes the first backup.
* **Every build.** `lux build` runs `lux upload --type idmap_backup` after
  the identify phase, the only phase that writes the idmap. It makes a
  native backup (both tables, one snapshot, gzipped) in
  `<backup_dir>/offsite/idmap_backup/idmap-<UTC time>/`, sends the
  directory to `<dest>idmap-<UTC time>/` with `manifest.json` last (a
  backup in the bucket without one did not finish), then writes
  `<dest>latest-idmap.json` pointing at it. Two local copies are kept
  (`keep`); the bucket keeps what its own rules say. An upload that fails
  does not stop the build, which carries on and ends failed. It checks it
  can write to the bucket before it makes the backup; one that fails after
  leaves the backup in `<backup_dir>/offsite/idmap_backup/`, and `lux
  upload --type idmap_backup --file <that directory>` sends it as it is
  rather than making another.
* **Signed.** Each backup is signed with the machine's own key for the
  upload record, `~/.lux/keys/idmap_backup.<alias>.key` (`LUX_MACHINE_ALIAS`;
  `idmap_backup.key` on a machine with no alias), made, 0600, by its first
  backup on the machine: `signature.json`, sent just before the manifest,
  names the key and holds the SHA-256 of every file, the directory's name
  and the update token, and an HMAC-SHA256 of them. Keep a copy of the key
  somewhere safe off the machine, but never in the bucket nor on the
  Wikidata sender. A backup whose key cannot be read is not made; `--file`
  checks the signature of what it sends.
* **Before every build.** `lux build` refuses to start (`--force` builds
  anyway) when no upload backs up the idmap, when this machine cannot write
  to the bucket, or when the idmap has changed since its latest backup.
  "Changed" is Postgres's own count of the rows inserted, updated and
  deleted in the two tables, and their file nodes (a TRUNCATE, a restore),
  read as the backup starts and kept in the pointer: it costs the writes
  nothing, and errs only towards "changed" (after a statistics reset or a
  crash). So after `lux restore ... --map idmap` or
  `lux pg-maintain --expire-yuids`, both of which say so, run
  `lux upload --type idmap_backup`.
* **Restoring from the bucket.** Copy a backup's directory down into a
  directory of the backup's own name (`<map>-<UTC time>`, which
  `latest-idmap.json` names for the latest): the signature covers the
  directory's name, so under any other name the restore is refused. For
  example `aws s3 sync s3://yale-lux-data/backup/<alias>/idmap/<backup>/
  /restore/<backup>/`. Put the key of the machine that made it at the
  same path, `~/.lux/keys/idmap_backup.<that alias>.key` (chmod 600, in
  `~/.lux/keys/`, chmod 700), beside this machine's own, then
  `lux restore /restore/<backup> --map idmap --force`. It checks the
  signature first and restores nothing if a file has changed or the
  signature is wrong. An unsigned backup (a local `lux backup`) needs
  `--allow-unsigned`; so does a signed one whose key is lost, which is then
  restored with every file checked against the signature but not who
  signed it.
* A development machine sharing the configuration backs up under its own
  alias. One that should not back up at all disables the record locally:
  `lux config set idmap_backup disabled true --local` (its builds then need
  `--force`; it still restores a signed backup, with the key copied there).

### 1.6. Regenerate sameAs / differentFrom tables as needed

 * Wikidata will have new differentFroms frequently, whereas AAT will not
 * WIKIDATA: `lux artifact --type wikidata_differents` asks Wikidata's SPARQL
   endpoint for its different-from pairs (`P1889`, and every pair of items on a
   disambiguation page) and remakes the `pairs` store after it; no datacache
   needed
 * YALE: `lux artifact --type google_sheets` makes the `google_sheets`
   artifact from the curators' Google Spreadsheet (its same-as and
   different-from pairs, fixes, replacements and parenthetical places), then
   the stores made from it (`record_fixes`, `pairs`, `entity_judgments`,
   `rule_tables`). `lux build` does this in its artifacts phase, every build;
   `--read <workbook.xlsx or directory>` reads an export of the sheet
   instead

### 1.7. Remake the pairs that changed

* The same-as and different-from pairs are the `pairs` store
  (docs/artifacts.md, "Pairs"), made from its members: the sheet, and a
  `PairFile` artifact for each CSV made outside the pipeline
* Put a new version of such a CSV where its record copies it from
  (`<data_dir>/<file>`), then `lux artifact --type <its name>`: it is copied
  in and the `pairs` store made again from every member, so a pair taken out
  of a file is gone from the store too
* `lux artifact` lists a member changed since the store was made as
  stale; `lux artifact --stale` makes it and its stores again

### 1.8. Ready to build!

 * You're now up to date with all the data changes in the environment and ready to build


## 2. Build the Dataset

### 2.1. Re-consider making backups

 * If something goes horribly wrong, how hard will it be to recover? If
   hard ... make a backup (`lux backup`, step 1.5).
   * Especially the identifier map, as everything else isn't a System of Record

### 2.2. The whole build: `lux build`

```
lux build --clear --max-workers 24 --background
```

runs every phase in order, each a `lux` command of its own, and stops at
the first that fails:

* `clear` (only with `--clear`): empties the computed caches of the
  build's sources (`--source`, every source by default) and the reference
  queues, and mints a new update token: `lux clear --source all --force`,
  `lux clear --refs --force`, `lux new-token`
* `sheets`: `lux artifact --type google_sheets`, the curators' spreadsheet,
  made every build whether or not it is stale (1.6); no phase without a
  `google_sheets` record
* `artifacts`: `lux artifact --stale`, every stale artifact made again
* `reconcile`, then `identify` (with metatypes and write-refs), `merge`,
  `portal` and `export`: the steps 2.3 to 2.6 describe

`--background` (`-b`) starts it as a process of its own, which survives
the terminal closing, and returns at once with the `lux watch` command
that follows it. `lux build --dry-run` prints the steps without running
any; `--from merge` picks up again at a phase, `--to` stops after one and
`--skip portal,export` leaves phases out. On an error it exits non-zero
and appends a line to `<log_dir>/pipeline_process_status.txt`
(`--status-file`). `lux build --help` lists the step options it passes
on (`--skip-missing-indexes`, `--no-vacuum`, `--resume`, `--force`).

Without `--clear` (or with `--clear --source` narrower than all), the
recordcaches keep what earlier builds mapped: reconcile maps only records
it does not hold. So the build compares the stores applied as records are
mapped (`entity_judgments`, `rule_tables`, `record_fixes`) with the
versions the last build that reconciled read, as its `run.json` names
them, before the first phase and again after the artifacts phase. One
whose content changed (a judgment, a rule table row or a fix added or
taken away, the sheet's included) stops the build: `lux build --clear`
maps every record again, `--force` builds with the records as they are.
With no earlier build's record under `log_dir` there is nothing to
compare, and the build goes ahead.

A new identity map also needs the global terms before its first build:
`lux new-token`, then `lux reconcile --baseline`, then `lux identify`
straight after (the baseline only writes assertions, and the build's
reconcile removes ones an earlier run left; [install.md](install.md),
"A first build").

The web UI starts the same build: `lux serve`, then *Commands* → *the
build page*, which shows the steps (`lux build --dry-run`) before
starting, and the build's run page with its phases as they go
([web.md](web.md)). Every run, from a shell or the web, is on the *Runs*
page as `lux watch <prefix>` shows it in a terminal: the two read the
same files under `log_dir`.

### 2.3. Or step by step: transform and reconcile

```
lux reconcile --source all --max-workers 24
```

reconciles every internal source and the references they lead to, then,
once every worker has finished, resolves the identity map (`lux
identify`), merges the metatypes (`lux metatypes`) and writes the
referenced URIs (`lux write-refs`). With `--no-finish` those three are
left to run by hand, in that order. After `lux clear` has emptied the
sources' recordcaches, add `--fresh`: each record is mapped without first
being looked for in the recordcache, a lookup that can only miss (`lux
build --clear` passes it). Without it the run is the same, only slower.

Identify's last lines report the identity map's presence changes: YUIDs
no cluster took this build (their records are gone from the sources),
YUIDs that came back, YUIDs registered; then member URIs no cluster took
(a record gone from a cluster whose YUID lives on through its other
members) and ones that came back. A missing YUID keeps its member rows,
and a missing member its row, so a record that returns gets its old
identity (a marked member still answers its YUID, but it is left out of
the YUID's member set, so merge does not write a deleted record's URI into
the merged record); drop the ones that have been missing long enough with `lux
pg-maintain --expire-yuids 180` (`--dry-run` first: for the YUIDs and the
member URIs, how many are missing and how many of those are too recent,
kept by `keepMissing`, or would be deleted). That is what
keeps the map to the records the sources still have: a key with a record
gets its row from identify, one without loses it once its retention
window has passed. `--namespace NAMES` narrows it to member URIs under
some sources or URI prefixes (`--expire-yuids 0 --namespace
https://linkedart.parser.yale.edu/` drops a retired namespace now, its
YUIDs only where every member is under it), and the idmap record's
`keepMissing` lists the sources and prefixes it never expires, a YUID
with any member under one kept whole: records out of the build for now
(another build's records, a source between two versions) that are to
get their YUIDs back. Identify's sorts take `25%` of memory by
default (`LUX_SORT_BUFFER=40G` to say otherwise) and merge the slices'
files, which each slice sorts as it finishes.

Identify's last step copies the map into a read-only snapshot,
`<indexes_dir>/idmap/<map>.lmdb` (`lux_pipeline/storage/idmap/snapshot.py`):
write-refs, merge and portal read it instead of Postgres, a few
microseconds a lookup where Postgres takes milliseconds of random reads.
Merge's and portal's drivers hold it in memory while their workers read it,
as reconcile's driver holds the stores and indexes (`lux_pipeline/storage/lmdb/pinned.py`:
locked with `mlock`, up to `ulimit -l`; `LUX_PIN_FILES=0` only reads them in once):
read in once and left, its pages were evicted part way through merge and
each lookup became a disk read again.
It takes about 9 minutes on the 52M-row map; `lux identify --no-snapshot`
leaves it out. Any write to the map discards it (`lux identify`, `lux
pg-maintain --expire-yuids`, `lux restore`, `lux clear`), and one made
under another update token is not used. `lux counts --map all` says how
it stands.

### 2.4. Reidentify and merge

```
lux merge --source all --max-workers 24
lux portal                                  # tags the records the portals need
```

Merge's driver makes the idmap snapshot when identify did not (or the map
has changed since), then reads it once so the page cache holds it before
the workers start. `--live-idmap` reads Postgres instead; `--recid` and a
single `--my-worker` slice use a snapshot that is there and never make
one. A worker that cannot use it reads the live map and says so.

### 2.5. Move the previous dataset

`lux build`'s last phase, `export` (`lux export --type marklogic`, then
`--type refs,nt` and `--format lmdb`), first removes the previous
`export_merged_recordcache_marklogic*` files (and the older
`export_full_*`) from `exports_dir`, and the previous
`export_merged_recordcache_refs*` from `nt_dir`, so do this before starting the
build (or build `--to portal`, move it, then `lux build --from export`).

 * Copy the current latest dataset (likely in production) to a dated directory
    * YALE: This is /data-export/output/lux/latest (`exports_dir`)
 * Compress the previous dated dataset
    * e.g. `nohup gzip -1 latest-2023-05-02/* &`

### 2.6. Export the data

```
lux export --type marklogic --max-workers 24   # MarkLogic JSONL in exports_dir
lux export --type refs,nt --max-workers 24     # N-Triples in nt_dir: the reference graph, and QLever's
lux export --format lmdb --max-workers 24      # the LMDB distribution store in distribution_dir
```

`lux build`'s export phase runs these three, as the steps `export`,
`export-triples` and `export-lmdb`, and then the upload records
whose `after` is `export` (pipeline-configs `subs/uploads_cache/`:
`nt_export` sends the N-Triples, `lmdb_export` the LMDB store, both to
S3). An incremental update sends only its patch files (docs/update.md,
"The uploads").

An export is the `--cache` caches (default `recordcache`) of each
`--source` (default `merged`), so `lux export` alone writes the merged
records as they are. Every file is
`export_<source>_<cache>[_used][_<type>][_<n>].<jsonl|tabjson|nt>.gz`
(`_<n>` with several workers; `--no-gz` for plain files, `--gzip-level`,
default 5). `lux export --source ycba --cache datacache --format tabjson`
dumps a whole cache (`--max-workers N` splits it), for `lux load --file
<dir> --file-type dir/lines.gz/tabjson` on another instance; `lux export
--source external --cache datacache --used --format tabjson` only the
external records the build used.

`lux export --type refs` writes the merged records' reference graph,
`export_merged_recordcache_refs[_<n>].nt.gz` in `nt_dir`: for each merged
record only its type (`lux:recordType`), the merged records it references
(`lux:refs`, not through `equivalent`, `access_point` or `conforms_to`),
its member source URIs (`lux:member`) and, when a member is in an internal
source's namespace, `lux:internal true` (`lux:` is
`https://lux.collections.yale.edu/ns/`); no labels, no text. It is the
working data for incremental updates: loaded into a QLever index of its
own, it answers which merged records are still reachable from an internal
record once a source record is deleted. `lux build`'s export phase writes
it after the MarkLogic export, in the run `<P>/export-triples`, so every
full build leaves a current copy. That run writes QLever's N-Triples too
(`--type refs,nt`): reading the merged records is most of the time either
takes, so both files come from one reading. `--type refs` or `--type nt`
alone writes one of them again.

`lux export --format lmdb --max-workers 24` builds the LMDB distribution
store (`export_merged_recordcache.lmdb` in `distribution_dir`: every
record under its UUID, an index by class, and in its description the
`baseline`, the label of the build it belongs to (`LUX_PARENT_RUN`'s, else
this run's): every incremental update up to that label is in the store,
so the middle tier's `apply_update` starts after it (docs/update.md, "The
uploads")); any other `--source` /
`--cache` (and `--used`) with `--format lmdb` builds `<source>:<id>`-keyed
stores, one per cache. Run as `--my-worker` slices, finish with the same
command and `--merge-only`.
The workers write sorted runs (`LUX_LMDB_RUN_MB`, default 256, of records
each); the command then merges them into the store, reading every run
through its share of a `LUX_LMDB_READ_MB` budget (default 1024, between 1
and 16 MB a run), so the merge reads in large pieces rather than many
small ones. Its log gives the rate over the last million records as well
as the overall one.


## Choosing an engine

Every parallel command runs its workers on an engine, chosen with
`--engine`:

* `mp` (the default): one process per worker, started and watched by the
  command itself. One command per phase.
* `null`: the worker runs in the command's own process. With
  `--my-worker i --max-workers N` that is one slice of N, so the slices
  can be started separately (each with `--background`), on one machine
  or several.
* `ray`: workers as Ray tasks, on the cluster `RAY_ADDRESS` names or,
  without it, a Ray of the command's own: always a new one (never the one
  `/tmp/ray` names, which any user on the machine can change), its files in
  a directory only this user can enter, no dashboard, and a random token
  every process of it must present, so other users on the machine cannot
  run tasks on it. Needs `pip install -e .[ray]`.

Whatever the engine, a run is the directory
`<log_dir>/<command>-<timestamp>/`: every worker writes `w<n>.status` and
`w<n>.log` in it, and the command itself logs to its `driver.log`; that is what
`lux watch` reads, and the logs are where a worker's errors are. The
command's own log is where its tail is: run alone, `lux reconcile`'s
identify, metatypes and write-refs run after the last worker, and `lux
watch` stays on them until the run's record says it is over. In a `lux
build` they are a phase of their own, `identify` (reconcile runs with
`--no-finish`), so watch and the run page say identify while it runs, and
`lux build --from identify` carries a build on after an identify that
failed. `lux watch <log_dir>/build-<timestamp>`
follows a `lux build` from step to step, the one-shot steps included
(each is a run in the build's directory, `<build prefix>/<phase>/`, with
its own `driver.log`); `lux watch --latest`
picks the build when the newest run is one of its phases.


## Where the time went

Every phase writes `timing-<phase>-<slice>.json` into its run's
directory, beside `w<n>.timing`; `lux timing-report` finds each phase's
latest run under `log_dir` (`--dir` a run's or a build's directory for
that one) and adds the slices up, stage by stage, phase by phase in
build order, and ends with all the phases together: start to end, the time
between phases, and the stages that cost the most elapsed time. Beside the
workers' own cpu it shows what postgres used and how busy the machine was
(iowait on Linux): a worker waiting on postgres looks idle from inside (`--compare
old/ new/` sets two runs side by side; `lux --no-ui timing-report` prints
plain text for a log or a diff). To see which functions inside a
stage are slow, run the phase with `--profile` (or `LUX_PROFILE=1` in the
environment), then
`lux timing-report --profile`. Profiling slows the phase down, so
don't compare a profiled run's timings with an unprofiled one.

`lux build` writes the plain text report to `<log_dir>/timing-report.txt`
when it reaches its end.
