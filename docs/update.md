# `lux update`: an incremental update

`lux update` applies what `lux harvest` logged since the last build to the
built dataset, without a full build. The design is
[incremental.md](incremental.md). This page describes the command as it
is now, step by step: all six steps work (PRs 5a, 5b and 5c). What the
design asked for and is not built (an Activity Stream of the changes,
cluster splits) is in [reviews/outstanding.md](reviews/outstanding.md),
`INCS-7`, `INCS-7a` and `INCS-V2`.

```
lux update                                 # every step, in order
lux update --to cascade                    # everything but the export
lux update --dry-run                       # print the steps, run nothing
lux update --from reconcile --prefix P     # take up the update at P again from its reconcile
lux update --max-workers 8 --no-ui         # worker options go to the reconcile and merge steps
```

## The steps

Each step is a `lux` process and a run of its own in `<P>/<step>`, where
`P` is `--prefix` or `<log_dir>/update-<timestamp>`; `lux watch` and the
web UI follow them as they follow a build's. A step refuses to start when
the one before it failed (the update stops), and `--from STEP --prefix P`
takes it up again. Between them run the uploads (below): the idmap's
backup after `identify`, the patch files after `export`.

| Step | Command | What it does |
|---|---|---|
| `changes` | `lux update --step changes --work-dir P/work` | Takes every internal source's change log (`<data_dir>/changes/<source>.jsonl`, renamed to `<source>.<time>.jsonl`), and every log an earlier update took and did not finish. Folds the entries per record: the newest change wins, so a delete after a create or update is a delete, and a create or update after a delete is a changed record. Resolves each deleted record's member key, YUID and the cluster's other members from the live idmap; one the map does not hold is an `identity` event (`failure: delete_unknown`) and is dropped. External sources' logs are taken and moved to `changes/done/` unread, with a count logged. When there is something to do, lets go of the reference queue's claims and empties both reference queues (`all_refs`, `done_refs`). |
| `reconcile` | `lux reconcile --work-dir P/work --no-finish` | Maps each changed record again from its datacache row (the recordcache's copy is the old one), reconciles it, and walks its references to `max_distance` as a build does: new external records are fetched, mapped and reconciled; one already in the recordcache is taken from it. Each source's changed records are sliced across the workers (worker n takes records n, n + `--max-workers`, ...); the references pass shares one queue across them; `--engine null` is one worker. The queues are emptied again first, so a rerun reconciles the references again. No tail: the update's identify replaces it. |
| `identify` | `lux update --step identify --work-dir P/work` | Applies this run's assertions and the deletions to the live idmap (below), then folds the reconcile's metatypes slices into `<data_dir>/metatypes.json`, where the build's tail would merge them: the build's entries kept, new keys added, a key's list extended (`ReferenceManager.merge_metatypes(into_existing=True)`; written whole and renamed into place; the slices stay in `P/work`, so a rerun gives the same file). |
| `merge` | `lux merge --work-dir P/work --live-idmap` | Works out the clusters to build again and builds them into the merged recordcache, as a build does (below). |
| `cascade` | `lux update --step cascade --work-dir P/work` | Puts the built records into the reference graph, then deletes the merged records no internal record reaches any more (below). |
| `export` | `lux update --step export --work-dir P/work` | Writes the patch files for the published dataset into `<exports_dir>/updates/` (below), then moves the taken change logs to `changes/done/`. |

An empty change set (no changed internal record and no deleted record the
map holds) ends the update after `changes`, successfully, with `"result":
"nothing to do"` in its record; the logs it took (deletes of records the
map never held, say) are moved to `done/` then, and nothing else is
written.

## The identify step

The incremental identify (`process/update/identify.py` `IdentifyStep`,
`IdentityResolver.apply_incremental`) is not `lux identify`: that
resolves the whole map from a complete assertion set and records
presence; this applies a partial set to the live map, presence off. Its
rules protect the one store a bad run cannot be rebuilt from:

- the idmap is written through `assign_bulk` and `delete` only; no YUID is
  removed from the registry;
- a deleted member is deleted; its YUID stays, members or none (the next
  full build's presence step marks it missing);
- every node of this run's assertions brings its whole live cluster; the
  live clusters are joined first, then this run's links, most-voted
  first, under the different-from pairs: a link between two clusters a
  pair spans is refused and reported (`diffs`, `failure: refused_link`,
  `via: update`); a live cluster is never split;
- each resulting cluster keeps the YUID most of its members held; the
  others its members held are *absorbed* (their members move to the
  winner, their registry rows stay, empty); a YUID is minted
  (`mint_yuid`) only for a cluster none of whose members held one, and
  never one that another cluster already holds.

Every lookup it makes (and the changes step's, resolving deleted
records) asks the map strictly (`get_multi(..., strict=True)`, a parameter
of `AbstractIdmap.get_multi` that the Postgres map honours): a failed
query raises before anything is written. A build's lookups log a failed
batch and answer None, which here would read as "no YUID", mint, and move
the record out of its live cluster.

A cluster is *changed* when one of its members now has a YUID other than
the one it held (it joined, moved with an absorbed cluster, or is new) or
a deleted member left it; one this run only re-asserted as it is (every
external a changed record reaches, since the references pass asserts
them all) is *touched*, not changed. Only the changed ones are listed for
merge.

Running it twice on the same files changes nothing the second time.
`identity.json` is written just before the map is (`"state":
"applying"`), so an attempt that fails part way through its writes leaves
the clusters it was changing listed for the rerun, which finds them
unchanged. No snapshot is made: every write to the map discards it.

## The merge step

`lux merge --work-dir P/work` (`process/update/merge.py` `MergeStep`, in
the merge driver before any worker starts) lists the clusters to build
again, each once:

- every cluster identify changed (`identity.json` `changed_clusters`);
- the cluster of every changed record, its key looked up in the live map
  now: its content changed even where its cluster did not;
- every cluster a deleted member left that still has members, unless its
  YUID was absorbed;
- every record referencing an absorbed YUID (`ReferenceGraph.inbound`):
  its references now resolve to the winner.

A cluster with no member left is not built (the cascade deletes its
record); an absorbed YUID is never built. Every idmap read is strict. Each
cluster's base record is the one a build would use: the smallest internal
member still in its recordcache (`claim_member`), else the first external
member, by `merge_order`, in its recordcache. The list goes to
`to_merge.txt`; a rerun adds to the earlier attempt's list.

The workers then run `merge_slice` as a build's do, its loops unchanged,
fed through their own inputs: the internally based clusters as each
source's explicit record list (`--recid`'s path, one call a source, worker
n taking records n, n + workers, ...), the externally based ones as lines
of `P/work/reference_uris.txt` (`dist|yuid|uri`, as `lux write-refs`
writes them), which the references pass reads (`merge_slice(work_dir=)`).
Always the live idmap: identify has just written it. The merged records
are written to the merged recordcache as a build writes them; nothing in
`temp_dir` is read or written. `--work-dir` refuses `--recid`,
`--only-refs`, `--no-refs`, `--resume` and `--my-worker`.

## The cascade step

`lux update --step cascade` (`process/update/cascade.py` `CascadeStep`) applies the
orphan rule (incremental.md) to what the update changed:

1. **Gone at once**: the clusters a deletion emptied (no member left in
   the live map) and the absorbed YUIDs.
2. **Candidates**: for every cluster built, the records it referenced in
   the graph that its new merged record (read back from the merged
   recordcache, `RecordGraph`) no longer references; for every record
   gone at once, everything it referenced; and every cluster built that no
   longer has an internal member.
3. **The graph first**: the records gone at once are removed, the built
   records' lines put in place of theirs, so a reference the update added
   protects its target.
4. **Never deleted**: the globals' YUIDs (`Config.global_keys`, looked up
   in the live map), the heavily referenced records the MarkLogic mapper
   leaves out of its reference counts (`NON_GLOBAL_EXTERNALS` of the
   class the `marklogic` results record names, read without building it),
   and any record with an internal member.
5. **The worklist**: each candidate is kept when never deleted, or when
   it is internal itself or reached by an internal record within
   `max_distance` (`ReferenceGraph.reachable`, whose first query asks
   both; one or two queries a record); otherwise it is
   deleted from the graph and the records it referenced become candidates.
6. The merged recordcache rows of everything deleted are deleted. The
   idmap is not touched: the YUIDs stay (retention).

Each decision is a line in the step's log with its reason (`kept:
never-delete`, `kept: reachable` (internal itself, or reached), `deleted:
unreachable`, `deleted: no members left`, `deleted: absorbed into Y`) and
a line of `cascade.jsonl`. The plan (step 1's records and the candidates)
is written before the graph is touched, so a rerun after a failure, which
finds the graph partly changed and the edges it diffed gone, takes it up
with the earlier attempt's plan and deletions and reaches the same result.

A reference to a record the cascade deleted stays in its referrer's
merged record. The update matches a full build here: a full build's
reconcile stops at `max_distance` and never asserts the target, but the
target's URI keeps its YUID in the idmap (retention), and merge's
reidentifier rewrites any reference whose URI has a YUID to that YUID,
whether or not a merged record exists for it. The reference stays, after
an update as after a full build, until `lux pg-maintain --expire-yuids`
drops the YUID.

## The export step

`lux update --step export` (`process/update/export.py` `ExportStep`)
turns what merge built and the cascade deleted into patch files for the
published dataset. *Built* is every YUID in `to_merge.txt` that the
cascade did not delete and whose merged record exists (one listed with no
merged record is logged and counted `missing`); *deleted* is
`cascade.json`'s `deleted`, exactly. One process, no workers: an update
builds thousands of records, not millions.

### The export files

Six files in `<exports_dir>/updates/`, beside the build's exports, all
written every time, empty or not; `<label>` is the update's own label,
the `<label>` of its prefix `<log_dir>/update-<label>` (the time now when
the prefix is named otherwise):

| File | What it holds | What to do with it |
|---|---|---|
| `update_<label>.jsonl.gz` | every built record through the MarkLogic mapper, one document a line, exactly as `lux export --type marklogic` writes them | load into MarkLogic, as a full export's JSONL is |
| `update_<label>_records.jsonl.gz` | every built record as it is, one JSON line each: the merged recordcache row's `data`, exactly the text `lux export` (merged, jsonl) writes and an LMDB distribution store (`lux export --format lmdb`) holds for it, written before either mapper has its copy | upsert into the QLever middle tier's record store: zlib-compress each line and store it under `uuid.UUID(<last path segment of its "id">).bytes` |
| `update_<label>_deletes.txt` | every deleted YUID, one URI a line, sorted | remove these documents from MarkLogic; delete these keys from the record store (each URI's last path segment is the UUID, the key its 16 bytes) |
| `update_<label>.ru.gz` | SPARQL Update for the discovery QLever, gzipped: a `DELETE { ?s ?p ?o } WHERE { VALUES ?s { ... } ?s ?p ?o }` of the deleted records, then, a batch of 1,000 records at a time, a `DELETE` of the built records' subjects and an `INSERT DATA` of their triples from the QLever mapper (`QleverMapper.transform`, as `lux export --type nt`); operations separated by `;` | send to the discovery QLever (an `application/sparql-update` POST with its access token) |
| `update_<label>_refs.ru.gz` | the same patch for the reference graph, gzipped: the requests the cascade sent it (`ReferenceGraph.remove` of the deleted, `replace` of the built records' lines, each request with its `PREFIX`), built by the same functions (`storage/qlever/refgraph.py` `remove_updates`, `replace_updates`) | nothing after a normal update (the cascade already applied it); replay it on a reference graph rebuilt from the last full export's refs files to bring it up to date |
| `update_<label>.json` | the manifest, written last: `{"label", "created" (UTC, ISO 8601), "files": {what: name}, "sizes": {what: bytes}, "records" (the records file's lines), "exported", "export_failures", "discovery_failures", "deleted", "missing"}`, the five other files by their names in this directory, not itself | read it first: once it is there the set is complete, and the sizes say each file arrived whole (an upload sends it last for the same reason) |

A record the MarkLogic mapper cannot transform is an `exports` event
(`failure: record`, `mapper: marklogic`) and is left out of the JSONL
(`export_failures`); one the QLever mapper cannot express is an event
(`mapper: qlever`) whose subject is still deleted from the discovery
graph with nothing inserted, as a full export would leave it out
(`discovery_failures`).

Every triple the QLever mapper writes for a record has the record's own
IRI as its subject (no blank nodes or nested subjects), so deleting the
subject removes everything an earlier export wrote for it. The same holds
for the reference graph's lines (`RecordGraph`).

Each file is written to `<name>.<pid>.tmp` and renamed into place once all five
are complete, then the manifest from their sizes, renamed into place last;
a rerun removes an earlier manifest before it replaces the files, so a
manifest never stands beside files it does not describe. A failure removes
the `.tmp` files and leaves the change logs taken. Only then are the taken change-log files (`changes.json`'s
`taken`) moved to `changes/done/`: an update that stops before this
leaves them for the next update to take up again. A rerun of the step
writes the files again and finds a log an earlier attempt already moved
in `done/`. `P/work/export.json` says what it did.

## The uploads

An update sends files off the machine as a build does (docs/rebuild.md,
"Backing up the idmap"; the upload records in pipeline-configs
`subs/uploads_cache/`), each as a step of its own:

| Step | When | What |
|---|---|---|
| `upload-check` | before the first step | `lux upload --build-check --phases update`: refuses the update, unless `--force`, when no upload backs up the idmap, or a `required` upload cannot write where it sends to or is stale. |
| `upload-identify` | after `identify` | `lux upload --type <the idmap backup records>`: the map changed, so it is backed up again. |
| `upload-export` | after `export` | `lux upload --type <the records whose after is update>`: the patch files this update wrote, through `UpdatePatchUploader` (`lux_pipeline/process/base/uploader.py`), which reads `P/work/export.json` and sends exactly the files it names, each to its name below the record's `dest`. `lux upload --type NAME --file P` sends one update's files again by hand. |

A build's uploads (`after` one of its phases) are not run by an update, nor
an update's (`after: update`) by a build. A full build's LMDB export
(`lux export --format lmdb`, the build's `export-lmdb` step) records the
build's label as `baseline` in the store's description, so the middle
tier's `apply_update` knows which updates the full load already holds
and applies only the later ones. An upload step that fails is
logged, the update carries on, and ends failed once everything else is
done: what the step would have sent is still there to send again.

## Files

Every file an update writes is under `P/work`, never `temp_dir`, so a
build's files and an update's never meet:

| File | Written by | What |
|---|---|---|
| `changes.json` | changes | `{"changed": {source: [identifier]}, "deleted": {source: [{identifier, uri, type}]}, "taken": [paths], "external": {source: entries}, "counts": {...}, "label": ...}` |
| `deleted.json` | changes | `[{qua, yuid, members_left}]`, the deleted members the map holds |
| `assertions-<n>.tsv` | reconcile | each worker's assertion log, as a build's |
| `metatypes-<n>.json` | reconcile | each worker's metatypes |
| `identity.json` | identify | `{"changed_clusters": {yuid: [members]}, "touched": n, "clusters": {yuid: [members]} (every cluster touched, only when at most 1,000), "absorbed": {old: new}, "deleted_members": {qua: yuid}, "new_yuids": [...], "refused": n, "stats": {...}, "state": "applying"|"applied"}`; a rerun keeps the earlier attempt's `changed_clusters` (less any absorbed since), `absorbed`, `deleted_members` and `new_yuids` |
| `to_merge.txt` | merge | the clusters built, `<yuid>\t<base member>` a line (the base empty when no member's record could be found) |
| `reference_uris.txt` | merge | the externally based clusters for the references pass, `0\|<yuid>\|<base member>` |
| `cascade-plan.json` | cascade | `{"d0": [...], "candidates": [...]}`, written before the graph is changed |
| `cascade.jsonl` | cascade | one line a decision: `{yuid, decision: kept\|deleted, reason, targets}` (`targets` for a deletion: what it referenced) |
| `cascade.json` | cascade | `{"deleted": [...], "kept": n, "iterations": n, "candidates": n, "absorbed": n, "emptied": n, "built": n, "not_built": [...]}` |
| `export.json` | export | `{"files": {"marklogic", "records", "deletes", "discovery", "refs", "manifest": path}, "records": n, "exported": n, "export_failures": n, "discovery_failures": n, "deleted": n, "missing": n, "change_logs_done": [paths]}` |

`P/run.json` has the update's `steps` (the upload steps among them, each
with the step it follows as its `phase`) and `current` step as a build's
record does, `changes` (changed and deleted records per source),
`external_changes`, `counts` (changed, deleted, deleted_members, clusters
(changed), touched, new_yuids, absorbed, refused, clusters_built,
cascade_deleted, cascade_kept, cascade_iterations, exported,
export_failures, discovery_failures, export_missing, files), `exports`
(the six files' paths) and `change_logs`: the files taken, which stay in
`<data_dir>/changes/` until the export step moves them to `done/` (an
update that stops before then leaves them for the next to take up again),
and `done`, where the export step moved them.

## Testing it

`tests/test_update_patterns.py` runs `lux harvest` and `lux update --to
cascade` against one small synthetic dataset a pattern
(`tests/update_patterns/`, one JSON file each: the records, the feed's
activities, and which records must be deleted, kept and created), and
compares the result with a full build of the changed dataset
(incremental.md, "Testing"). The feed is a directory of files: a source
whose `harvesterClass` is `lux_pipeline.process.base.file_feed.FileHarvester`
reads `collection.json`, its pages and `records/<identifier>.json` from
its `feedDir` (relative to `data_dir`, default
`<data_dir>/feeds/<source>`) instead of a unit's server, and
`file_feed.write_feed(directory, activities, records)` writes one. The
same feed can drive a small instance by hand:

```
lux harvest --source ycba        # walks <data_dir>/feeds/ycba/
lux update --to cascade
```

## Refusals

Before its first step `lux update` refuses to start:

- while a `lux build` runs: a build's worker not done, or a `lux build`
  driver alive with its record unfinished (between its steps). `lux build`
  refuses while an update runs the same way: one guard,
  `Runs.refuse_while_building`, which every command that changes what
  a build depends on calls. `--force` runs anyway;
- when the reference graph does not answer, was never built, or is stale
  (built from refs files older than the last build's export): `lux
  refgraph build` / `lux refgraph start`, docs/refgraph.md. `qlever` not
  on PATH refuses only when the graph does not answer either: a server on
  another host, or started by hand, needs no executable here;
- when there is no update token (`<data_dir>/idmap_update_token.txt`): an
  update runs only on a built dataset.

The reference queues are shared with a build's reconcile, which is why the
two never run at once.
