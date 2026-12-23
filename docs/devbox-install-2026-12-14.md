# databox_dev install, 2026-12-14

A record of installing the pipeline on the dev box (`databox_dev`,
ip-10-5-34-67: 16 cores, 62 GB RAM, 1.9 TB disk; Python 3.12 in
`~/lux/ENV`; data-pipeline in `~/lux/dev/data-pipeline`, pipeline-configs
in `~/lux/pipeline/pipeline-configs`, data under `~/lux/pipeline`; the
`.env` is `~/.lux/.env`, local overrides in `~/lux/pipeline/local`).
Each entry says what was run, what happened, and what to fix. Times are
the box's.

## Summary of what needs fixing

| # | Problem | State |
|---|---|---|
| 1 | wikidata's config named `latest-all.json.bz2`; the dump is `.gz` | fixed: pipeline-configs #55 |
| 2 | aat / ulan / tgn have only `export` files; `lux load` looked for `records` | fixed: data-pipeline #510 (a source with no records files loads its export) |
| 3 | wof downloads `latest_wof.db.bz2`, the fetcher reads `latest_wof.db`; nothing decompressed it, and the fetcher fell back to the network silently | fixed: data-pipeline #511 + pipeline-configs #57 (`"decompress": "bz2"`); on the box decompressed by hand (`bunzip2 -k`) |
| 3a | #511 filtered wof's alternate geometries on `is_alternate`; the distribution's column is `is_alt` (5,757,042 places, 700,663 alternates), so the filter was never applied | fixed: data-pipeline #512 |
| 4 | Internal sources (ipch, pmc, ycba, ypm, yuag): `records` names files nobody downloads (ipch, pmc, yuag have no URL; ypm, ycba URLs not fetched here), and no `export` entry, though their exports were on disk | **open**: give each an `export` entry, as gbif got in pipeline-configs #56 |
| 5 | `lux load --type export` for a source with no `export` entry falls to the legacy `load_export2`, which logs an ERROR (`.../input/harvested/export_<src>.jsonl.gz`) and then reports `Loaded <src> via load_export2` and exit 0, having loaded nothing | **open**: a missing file should fail the load |
| 6 | The orcid load lost every Postgres connection at once (20:57:46, `server closed the connection unexpectedly` in all 13 workers) | almost certainly the same as #14: the postmaster now running started ~20:59, and the second crash is a recorded `oom-kill` |
| 14 | **Out of memory takes Postgres down.** The `graph` container parses a whole JSON document in every worker: pleiades' 1.87 GB file is ~10 GB parsed, x12 workers on a 62 GB box. The kernel OOM killer hit a Postgres process, and `postgresql@16-main` has `OOMPolicy=stop`, so systemd stopped the whole server (22:28:26); every worker died (`BrokenProcessPool`) | pipeline-configs #58 (`"slice": "files"`: one worker reads it). **open**: stream `@graph` (and `dict`, `array`) in the loader instead of reading whole files; on the box (sudo) a systemd drop-in with `OOMPolicy=continue` and `OOMScoreAdjust=-900` so a killed process does not stop Postgres and Postgres is not the first victim |
| 16 | There was no way to switch a source off without deleting its record | data-pipeline #514: `"disabled": true` treats a record as not there (`lux config list` marks it, `unset` turns it back on); pipeline-configs #59 disables pleiades until its loader streams the graph (Rob) |
| 17 | lcdgt names no `loaderClass`, so `lux load` used the base Loader's legacy `load()`: `NotImplementedError: is get_identifier_raw or _json implemented for Loader?` | pipeline-configs #60 (`LcLoader`: the dump is lcsh's shape, one JSON-LD record per line; 2,571 records loaded in a local check) |
| 18 | My queue script on the box logged `exit=0` for every load: its `$?` was the `date` in the echo | my mistake; the run records are right, read those |
| 19 | `wikidata.reconcile_id` is load-fed: made only from the rows a wikidata load writes (since #503, 2026-12-11). This box's wikidata datacache was loaded on 2026-12-03, so it has none and the index is blocked; an old datacache cannot give its index | Rob: reload wikidata. Worth considering: building a load-fed index from the datacache when there are no rows |
| 20 | `viaf.reconcile_id` blocks the build (an error) while VIAF is configured but never loaded | viaf disabled on this box (local override, #16's flag) |
| 21 | `"slice": "files"` hands each worker its files up front (every Nth), so a load ends with most workers idle: wikimedia's last two workers ran alone for ~45 min on their final parts while ten had finished | idea: hand the next file to whichever worker is free |
| 22 | The wikidata loader parsed the dump's closing `]` line as a record: the slice that read it (7 of 16) failed at the very end of a 6 h 16 min load, after storing all its records, and never marked its index rows done, so `wikidata.reconcile_id` stayed blocked. Every wikidata load since the loader was written would fail this way on one slice | fixed: data-pipeline #515 (skips blank lines and `]`); slice 7 re-run alone into the same rows set (`--my-worker 7 --prefix …/retry/load-2026-12-15-055057`) |
| 23 | Re-running one failed slice of a load is possible only because the rows set is named for the prefix's last directory; nothing says so outside the code | worth a line in the docs, or a `lux load --retry-slice` |
| 24 | `testinstall`'s pg-tune check reports `random_page_cost (1 -> 1.0)` as a difference: the values are compared as text | fixed: numbers are compared as numbers, and `max_wal_size` (`15729MB -> 16278371kB`, 1% apart) is recommended in whole GBs |
| 25 | Every command still reports the OOM-killed pleiades load (`load-2026-12-14-222803: 12 worker(s) not done, last update 1177 min ago`) | **open**: no way to mark a dead run finished; its run.json should be closed when its pid is gone |
| 26 | `google_sheets` cannot be made on a new machine without a Google credential, and five stores (`entity_judgments`, `pairs`, `record_fixes`, `rule_tables`) wait on it, so the build is blocked | Rob put `~/.lux/google-token.json` on the box (2026-12-15); a new machine still needs one by hand |
| 27 | `llm_matches` copies `<data_dir>/sameAs/matches-llm.csv`, a file made outside the pipeline that a new machine does not have; `pairs` waits on it | Rob: copy it from the build server (or a `from` in a local override) |
| 28 | `matches-llm.csv` put where the artifact's *output* goes (`files/artifacts/sameAs/`) is not found: the error names the source path, but the two look alike | copied to `files/sameAs/`; the error could say "not in artifacts_dir, which is where the made copy goes" |
| 15 | The `other` format (`{"data": "<text>"}`) was read by the cache's `__setitem__` as a whole record with no identifier: all 237 pleiades place types failed to store (`Must give YUID or Identifier or both`) | fixed: data-pipeline #513 |
| 7 | VIAF: `https://viaf.org/api/download/files` answers 403 | left out of this install (Rob); VIAF's `reconcile_id` index is load-fed, so the artifacts step will have to skip it |
| 8 | BNE: every `www.bne.es/media/datosgob/...-JSON.zip` answers 403 | left out of this install (Rob) |
| 9 | wikimedia: the mirror's `commonswiki/latest/` keeps stale links from the previous dump when part ranges change (140 links, 138 parts); `rsync -L` exits 23 on them and nothing is copied | see the wikimedia entry: a local override to the dated directory is waiting |
| 10 | wikipedia: `input_files` has `"url": ""`, so `lux download` fetches nothing | not needed (Rob) |
| 11 | `lux config set --local` refuses while any load runs ("a build is running"), even for a record the load never reads | **open**: worth narrowing the guard for `--local` edits, or for loads |
| 12 | Every command logs `WARNING Couldn't find LLM yuid->name lmdb` | fixed: data-pipeline #516 (the line removed; the index is optional) |
| 13 | `lux load` with no `--max-workers` used 13 workers on a 16-core box (cpus - 3) | note only: `LUX_MAX_WORKERS` in the `.env` sets it |

## What was already in place before this session

`lux initialize` had been run: `.env` with the directories, Postgres
database `rs2668`, the Google sheet id, `LUX_LOCAL_CONFIG=local`.
Downloads from 2026-12-03 under `~/lux/pipeline/input`: aat, dnb,
geonames, ipch, lcnaf, lcsh, orcid, pmc, ror, tgn, ulan, wikidata
(`latest-all.json.gz`, 156 GB), wof (`latest_wof.db.bz2`), ycba, ypm, yuag,
yul (406 files, 16 GB).

## Loads, in order (Rob's runs before this session)

| Run | Command | Result |
|---|---|---|
| load-…-190439 | `load --sources aat,ulan,tgn,lcsh,lcnaf,dnb,wikidata --max-workers 16` | failed after 29 min: wikidata `FileNotFoundError .../latest-all.json.bz2` (#1). The others in the list had loaded before it failed: lcsh, lcnaf, dnb have records |
| load-…-193529, -193547 | `load --sources aat,ulan,tgn` | exit 0 (the second 4 min): after #510 was deployed |
| load-…-194821 | `load --sources geonames,ror` | exit 0, 3 min |
| load-…-195247 | `load --sources wikidata` | failed: still `.bz2` (#1; pipeline-configs not yet pulled) |
| load-…-195534 | `load --source wikidata --max-workers 20` | interrupted; the wikidata datacache holds ~112M records from an earlier load |
| load-…-195639 | `load --sources ipch,pmc,ycba,ypm,yuag` | failed: none of the configured `records` files exist (#4) |
| load-…-195720 | `load --sources ipch` | failed: the same |
| load-…-195759 | `load --source ipch,pmc,ypm,yuag,ycba --type export` | exit 0 but loaded nothing (#5) |
| load-…-195831 | the same with `--file .` | refused: `--file` takes one source (correct) |
| load-…-195848 … -200142 | `load --source <src> --type export --file ./<src>` for ipch, pmc, ycba, yuag, ypm (run from `~/data`) | all exit 0: the loader sniffed `dir/lines.gz/tabjson` from the export files. ypm took 5 min |
| load-…-204702 | `load --source orcid` (13 workers) | failed after 10 min: Postgres closed every connection (#6) |
| load-…-210200 | `load --source orcid` | interrupted by Rob |
| load-…-210822 | `load --source orcid --max-workers 16` | running (see below) |

Datacache counts at 21:30 (`lux counts`): wikidata ~112.0M, geonames
~13.5M, lcnaf ~12.2M, dnb ~9.8M, orcid ~5.7M (loading), tgn ~3.0M, ypm
~2.7M, yuag ~477k, lcsh ~476k, ulan ~410k, pmc ~188k, ror ~149k, ycba
~143k, aat 59,602, ipch 8,848. Empty: ils, activitystreams, bne, bnf,
gbif, getty_museum, lcdgt, pleiades, viaf, wikimedia, wikipedia, wof (wof
has no loader; its fetcher reads the database).

## This session

### 21:34 state

- orcid load: 16 workers over 24 shards (workers 0-7 take two). Shard 0 at
  357k of 1.64M after 26 min, so about 4 hours for the two-shard
  workers. Load average ~19 on 16 cores.
- `bunzip2 latest_wof.db.bz2` running by hand (28 GB written after 18 min).

### 21:35 downloads: `lux download --source bne,bnf,gbif,pleiades,viaf,wikimedia,wikipedia,lcdgt --max-workers 8 -b`

download-…-213557, exit 1 ("5 download(s) failed"), 1 min:

- worked: pleiades (`place-types.ttl`, `pleiades-places-latest.json.gz`
  137 MB), lcdgt (2 MB), bnf (`1.tar.gz` … `4.tar.gz`, 628 MB).
- VIAF: 403 from the discovery URL (#7).
- BNE: 403 on all four zips (#8).
- wikimedia: rsync exit 23, `symlink has no referent:
  commonswiki-latest-pages-articles-multistream6.xml-p201543930p203021837.bz2`
  (#9). The upstream `20261201` dump is `done` (dumpstatus.json: 138
  multistream parts; its last part is now `p201543930p203043929`), so the
  stale links are the previous dump's.
- wikipedia: nothing to download (#10).
- gbif: nothing to download: the box's pipeline-configs predated #56.

### 21:38 wikimedia: point the rsync at the dated directory

Rob: change the rsync config. On this box as a local override (the
shared record keeps `latest/`):

    lux config set wikimedia rsync.source rsync://dumps.wikimedia.your.org/wikimedia-dumps/commonswiki/20261201/ --local
    lux config set wikimedia rsync.include '["commonswiki-20261201-pages-articles-multistream[0-9]*.xml-p*.bz2"]' --local
    lux config set wikimedia rsync.delete true --local

`delete` because the dated names change every month: without it the
next month's parts would sit beside these and the loader would read both.
Refused while the orcid load runs (#11); to be written when it ends, then
`lux download --source wikimedia`. The lasting fix is in the code: skip a
dangling link in `latest/` with a warning (RsyncTransfer), or resolve
`latest/` to the dated directory it points into.

### 21:39 updated the checkouts (`~/lux/update.sh`)

pipeline-configs to #57 (gbif export #56, wof decompress #57),
data-pipeline to #511.

### 21:40 gbif: `lux download --source gbif --type export`

Exit 0: 24 files, ~90 MB. Then `lux load --source gbif --max-workers 4`
(load-…-214037): exit 0 in 2.1 min, ~462k records, no errors. The export
fallback of #510 worked as meant: `gbif: no records files configured;
loading its export (24 file(s))`.

### ~22:05 wof database ready

`bunzip2` finished (without `-k`, so the `.bz2` is gone): `latest_wof.db`,
42 GB. Through `WofFetcher` with the box's configuration: United States,
San Francisco, London, California, about 10 ms each. The table's
alternate flag is `is_alt` (#3a, PR #512); on this database the first row
for an id happened to be the place's own, so nothing wrong was read yet.

### 22:27 orcid done

load-…-210822: exit 0 in 79 min, 16 workers, no errors.

### 22:28 wikimedia override written, download started

The override above, now accepted (no load running): `config check
wikimedia` clean. download-…-222802: 138 files, 131,164,616,729 bytes
from `commonswiki/20261201/`, one rsync worker.

### 22:28 `lux load --sources pleiades,lcdgt,bnf --max-workers 12 -b`

load-…-222803, exit 1 after 24 s: every worker `BrokenProcessPool`.

- Every pleiades place type: `Failed to store abbey for pleiades: Must
  give YUID or Identifier or both` (#15, PR #513).
- Then out of memory (#14): each of the 12 workers parsing the 1.87 GB
  places graph (10.2 GB peak measured for one parse, 26 s). systemd:
  `postgresql@16-main ... Result: oom-kill`, then stuck stopping
  (`deactivating`, shutdown checkpoint) and refusing connections. It
  will not start again on its own: needs `sudo systemctl start
  postgresql@16-main` (after the stop finishes).
- lcdgt and bnf never got going; nothing of theirs is known yet.

### 22:44 wikimedia downloaded

download-…-222802: exit 0 in 16 min, all 138 parts, 131 GB (123 GiB on
disk), from the dated directory. The override works.

### 00:08 Postgres back; the rest queued

Postgres accepted connections at 00:08 (Rob started it; it replayed its
WAL from ~23:37). The remaining loads queued one source per run, detached,
in `~/lux/pipeline/temp/devbox-loads.sh` (log `devbox-loads.log`):

- lcdgt, 2 workers (load-…-001006): failed in 1 s (#17).
- bnf, 8 workers (load-…-001008): exit 0 in 21 min, no errors, 2,880,472
  rows in bnf_data_cache (the workers' counters, 625,721 each, count
  descriptions read, not records stored). Each worker decompresses and parses every
  member of all four tars (largest member 77 MB of XML); memory was fine
  at 8 workers.
- ils, 12 workers (load-…-003124): started 00:31.
- wikimedia, 12 workers: after ils.

### 00:41 checkouts updated; lcdgt loaded

Rob merged every open PR; `~/lux/update.sh`: pipeline-configs to #60,
data-pipeline to #514. `lux config list` marks pleiades `(disabled)`.
`lux load --source lcdgt --max-workers 2` (load-…-004105, again -004117):
exit 0, 2,571 records, with `LcLoader` (#17 fixed).

### 00:45 disk

One filesystem, 1.9 TB: 816 GB used, 1.1 TB free; the Postgres database
400 GB (wikidata 172 GB, orcid 124 GB, lcnaf 27 GB, ils 22 GB at 10.9M of
~35M rows, dnb 20 GB, ...). Expected: ils about +53 GB (2.1 KB a row);
wikimedia: a sample of one part (36,439 file pages) kept 55%
(13,619 no allowed licence, 2,820 not an image, 754 redirects) at ~930
bytes of JSON each, so ~60-66M records and roughly 60-110 GB. About 950
GB left after the loads; the build's recordcaches, merged records and
exports come out of that. Rob: the yul input (16 GB) may be deleted once
loaded if space runs short; the wikimedia (123 GB) and wikidata (156 GB)
dumps are the larger candidates.

### 01:20 ils loaded; wikimedia started

ils (load-…-003124): exit 0 in 49 min, 12 workers, no errors, 40,418,422
records (82 GB), above its configured totalRecords of 35M. Disk then 882
GB used, 1.1 TB free. wikimedia started 01:19:58 (12 workers).

totalRecords updated from `lux counts --cache datacache`: pipeline-configs
#61 (ycba's falls, its export holds fewer than the records dump;
wikimedia to follow).

### 01:45 `lux artifact --list`

14 current (made earlier today), 10 to make (the four stores,
google_sheets, llm_matches, periods_by_name, place_parentheticals,
lcsh.reconcile_label, lcsh.reconcile_id), 2 blocked: viaf.reconcile_id
(#20) and wikidata.reconcile_id (#19). Queued after wikimedia, in
`~/lux/pipeline/temp/devbox-next.sh` (log `devbox-next.log`): `lux config
set viaf disabled true --local`; `lux load --source wikidata
--max-workers 16`; `lux artifact --stale` (output in
`temp/artifact-stale.out`); then testinstall.

### 05:50 wikimedia loaded; wikidata reload started

wikimedia (load-…-011959): exit 0 in 270 min, 12 workers, no errors,
81,418,227 records stored (`lux counts` ~81,702,835), against my estimate
of 60-66M; worker 0's tally: kept 6,756,416 file pages, 1,507,522 not
images, 4,414,848 without an allowed licence. Disk after: 979 GB used,
958 GB free. Its totalRecords added to pipeline-configs #61.

The second queue then: `lux config set viaf disabled true --local` (exit
0, `local/viaf.json`), and `lux load --source wikidata --max-workers 16`
(load-…-055057) from 05:50:57, writing rows to
`indexes/artifacts/.rows/wikidata.reconcile_id/load-2026-12-15-055057/`
(beside the incomplete set of Rob's interrupted run of 2026-12-14 19:55).

### 12:07 wikidata reload failed on its last line

load-…-055057: exit 1 at 12:07:17 after 6 h 16 min. Worker 7: `ujson.JSONDecodeError:
Expected object or value` at `wikidata/loader.py` `json.loads(l)`: the
dump's closing `]` (#22). The other fifteen slices finished and wrote
their `w<n>.done`; slice 7's records are all stored (the deferred commits
land in `finally`), but its rows were never finished, so
`lux artifact --stale` never ran (the queue stops on a failed load).

Fix: data-pipeline #515. `~/lux/pipeline/temp/devbox-retry.sh` (log
`devbox-retry.log`) waits for #515 on main, runs `update.sh`, loads slice
7 alone (`lux load --source wikidata --max-workers 16 --my-worker 7
--prefix ~/lux/pipeline/logs/retry/load-2026-12-15-055057`: the same
rows-set name, so its `w0007.done` completes the set and prunes Rob's
incomplete one), then `lux artifact --stale`. One slice still
decompresses the whole 156 GB dump: expect 4-6 hours. Disk at 12:12:
1.1 TB used, 897 GB free.

### 14:57 #515 merged; slice 7 started

`update.sh` pulled #515 and pipeline-configs #61 (totalRecords). Slice 7
runs alone at ~26k records/min (each slice read about 23k/min during the
full 16-worker load: the gzip decompression bounds it, not Postgres), so
its ~7.6M records take about 5 hours: done near 20:00 UTC. `rows.json`
now names the retry prefix, the same set.

### 18:05 slice 7 loaded; artifacts made, six blocked

Slice 7 (retry): exit 0 at 18:05, 7,616,312 lines, about 3 h 8 min alone;
the rows set complete (16 done markers). `lux artifact --stale`
(artifact-…-180544), exit 1 after 42:44:

* made: `wikidata.reconcile_id` (28,776,094 entries, from 16 runs),
  `lcsh.reconcile_id` (53,734), `lcsh.reconcile_label` (466,766),
  `periods_by_name` (3,566 labels, 1,151 pairs), `place_parentheticals`
  (1,945 parents, 53 types; 89.4% of library places with a parenthetical
  given a parent);
* not made: `google_sheets` (no Google credential on the box, #26), so
  `entity_judgments`, `record_fixes`, `rule_tables`; `llm_matches` (no
  `files/sameAs/matches-llm.csv`, #27), so `pairs`.

`lux testinstall`: every check OK up to the last; pg-tune WARN (#24;
`shared_preload_libraries` and `pg_stat_statements.*` need a restart,
sudo); FAIL on the six artifacts.

### 18:55 Google token in place; the sheet and three stores made

Rob put `~/.lux/google-token.json` on the box. `lux artifact --stale`
(0:06): `google_sheets` (670 same-as, 1,315 different-from, 104 fixes,
129 replacements, 183 place parentheticals), `entity_judgments` (83,382),
`record_fixes` (74 rows; 30 left out, all VIAF's, which is disabled here:
a warning), `rule_tables` (8,421; 3 keys given twice). Still not made:
`llm_matches` and so `pairs` (#27).

### 20:02 matches-llm.csv; every artifact made; testinstall passes

Rob put `matches-llm.csv` in `files/artifacts/sameAs/` (the artifact
store's own directory, where making `llm_matches` writes its copy); the
record copies it from `<data_dir>/sameAs/`, so I copied it to
`files/sameAs/` (#28). `lux artifact --stale` (1:27): `llm_matches`
(79,791 lines; 4 left out in `pairs`: `lod.example.org` blank-node URIs),
`pairs` (874,948 same-as, 1,098,487 different-from; 168 left out; 15
pairs both same and different, different-from kept: 7 llm_matches
against wikidata_lc differents, 2 bnf_links against the sheet, ...).

`lux testinstall`: All checks passed, two warnings: pg-tune (#24) and
`pairs` / `record_fixes` stale for their left-out rows.

Disk: 1.1 TB used, 895 GB free; Postgres 625 GB (wikidata 233, orcid
124, wikimedia 104, ils 82). Reclaimable: the wikidata dump 146 GB,
wikimedia 123 GB, orcid 59 GB, yul 16 GB (Rob: may delete).

## Still to do

1. Rob: consider the OOM drop-in (#14).
2. done: every artifact made, testinstall passes.
3. First build: `lux new-token`, `lux reconcile --baseline`, then `lux build` (install.md §5).
4. Rob, optional: `lux pg-tune --sql DIR` scripts for the settings that
   need a restart.
5. Check disk, then ask Rob before `lux build`.
