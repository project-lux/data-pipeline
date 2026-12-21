# `lux update`: specification for the implementation PRs

The design is `docs/incremental.md`. This is the contract for the two PRs
that implement its steps 1 to 5 (5a: change set, reconcile, incremental
identify; 5b: affected-cluster merge and the cascade) and for 5c (the
patch export). It names the entry points, the invariants, and the tests,
so the code can be written against it and reviewed against it. Where it
says *must*, a test proves it.

Everything here runs against the live idmap, the one store a bad run
cannot be rebuilt out of without a full build. The rules that protect it:

- The update never mints a YUID for a cluster that has one, never removes
  a YUID from the registry, never changes which YUID a member holds except
  by absorbing one whole cluster into another, and never splits a cluster.
- Every write to the idmap goes through the three existing methods:
  `assign_bulk` (members to a YUID), `delete` (one member URI), and
  nothing else. `delete_yuid`, `delete_empty_yuids`, `expire_yuids`,
  `record_presence` and `record_member_presence` are not called.
- An update with nothing to do writes nothing anywhere.
- Every idmap read the update's decisions rest on is strict: a database
  error raises and stops the step; it is never read as "not in the map".
  (The Postgres map's `get_multi` logs an error and answers None for the
  batch by default, which would turn a transient error into a minted YUID
  and a moved member, a split of a live cluster: `get_multi(strict=True)`
  re-raises, and the update asks that way wherever the map supports it.)

## Vocabulary

- *Change set*: the entries of every source's change log taken by this
  run (`ChangeLog.take`, PR #558).
- *Changed record*: an internal record created or updated in the change
  set, as it is now in the datacache.
- *Deleted member*: the `##qua` key of a deleted internal record, from
  the delete entry's `uri` and `type` (`cfgs.make_qua`); an entry with
  `uri` null is resolved by looking up what the identifier would have
  been: `cfgs.internal[source]["namespace"] + identifier` with each class
  in `ok_record_types` tried through `idmap.get_multi`, and skipped with a
  logged `identity` event if none is in the map.
- *Affected cluster*: a YUID whose merged record must be built again.
- *Candidate*: a YUID that may have become an orphan.
- *The graph*: `ReferenceGraph` (`storage/refgraph.py`), QLever, holding
  the dataset as last published.

## Run shape

`lux update` is a `BaseHandler` run like `lux build`: `needs_configs =
False` in the driver, every step a child `lux` process in `P/<step>`,
the record in `P/run.json` with `steps`, `current`, the change set's size
per source, and the counts below. Steps, each refusing to start when the
previous one failed: `changes`, `reconcile`, `identify`, `merge`,
`cascade`, `export`; `reconcile` is `lux reconcile --work-dir P/work`,
the others `lux update --step S --work-dir P/work` (hidden options), each
a run with the step in its record. `--from` / `--to` / `--dry-run` as
`lux build`.
Refuses while a `lux build` runs (`_handler.refuse_while_building`), and
`lux build` refuses while an update runs (extend `refuse_while_building`
to look for both kinds of run; one helper, two command names). Refuses
when the graph is not available (`ReferenceGraph.available()`), when the
graph was built from refs files older than the last build's export (its
`check` says stale), or when the update token file is missing: an update
runs only on a built dataset.

### Where an update's files go

The build's phases hand each other files under `temp_dir` with fixed
names (`assertions-<n>.tsv`, `metatypes-<n>.json`, `reference_uris.txt`)
and share the reference queue (`all_refs` / `done_refs`). An update must
not touch any of them: a reconcile left half done, or the next build's
`clear_stale`, would eat the update's files or the update the build's.
So every file an update writes lives under its own run directory
`P/work/`, and `reconcile_slice`, `IdentityResolver`, `ReferenceManager`
and `write_refs` take the directory as a parameter where today they call
`assertions_pattern(configs)` / `metatypes_path` / `references_path`:
add an optional `work_dir=None` to each, defaulting to the present
behaviour, so no build code path changes. The reference queue is the one
shared store: the update uses it, so an update and a reconcile cannot
run at once (the refusal above covers it), and the update's `changes`
step calls `ReconcileManager.release_claims` and clears both maps
(`ReconcileManager.clear_reference_queues`: `release_claims`, then both
maps emptied as `lux clear --refs` does; `clear_stale` only removes files).
After a finished build both maps are empty anyway (write-refs clears
`done_refs`), so this removes only what a failed build or the previous
update left, and means every reference the changed records lead to is
walked again, to `max_distance`.

## Step 1: `changes`

`lux_pipeline/process/update/changes.py` (a new package
`lux_pipeline/process/update/` holds the update's own code; nothing
under `process/phases/` is edited beyond the `work_dir` parameters).

1. For every internal source, `ChangeLog.take(source, label)` with the
   run's timestamp as label; also every file `ChangeLog.taken(source)`
   lists from an earlier unfinished run. External sources' logs are
   taken and moved to done unread, with a count logged: version 1 does
   not act on them (design, "What version 1 does not do").
2. Fold the entries per identifier, newest `time` last: the last entry
   wins. A delete after a create or update is a delete; a create or
   update after a delete is a changed record (the datacache has it
   again). Write `P/work/changes.json`: `{"changed": {source: [identifier,
   ...]}, "deleted": {source: [{identifier, uri, type}, ...]}, "taken":
   [paths]}`.
3. Resolve each deleted member's YUID and cluster now, from the live map
   (`idmap.get_cluster`): `P/work/deleted.json` as `[{qua, yuid,
   members_left: [...]}, ...]`; a deleted member the map does not know is
   logged as an `identity` event (`failure: delete_unknown`) and dropped.
4. Nothing is taken from the idmap or the caches. The taken change-log
   files are moved to `done/` only by the last step, so a failed run is
   taken up again (`ChangeLog.taken`); an empty change set (nothing
   changed, no deleted record the map holds) moves them to `done/` at
   once, else every update would take them up again. External sources'
   logs go to `done/` as soon as they are counted. A label an earlier
   attempt already used gets `_2`, `_3`... appended.

Tests: folding (create then delete, delete then create, two updates),
external logs skipped and moved, an unknown deleted member, resumption
picking up a taken file, an empty change set ending the run at once with
exit 0 and "nothing to do" in the record.

## Step 2: `reconcile`

`lux update`'s reconcile is `lux reconcile --work-dir P/work`:
`reconcile_slice` with `to_do` built by calling `select_sources(cfgs,
names=[source], recids=...)` once per source (it takes one source's list
at a time, unchanged), each source's list sliced across the workers
(worker `n` takes every `max_workers`th record of every source's list;
the references pass shares the queue as in a build). `ReconcileManager`
reads the lists from `changes.json` (`recids_by_source`), forces `fresh`
and `no_finish`, and clears its own earlier attempt's files in `P/work`
only. Required changes to the phase:

- `fresh` semantics for chosen records: the changed records' recordcache
  rows are stale (the datacache row is newer). Call
  `acquirer.acquire(recid, cached=False)` for them, which maps the
  datacache row again and stores it. `fresh=True` already does exactly
  this for the main loop; pass it.
- `do_references=True`: the references pass runs, so new external
  records the changed records reach are fetched, mapped, reconciled and
  walked to `max_distance` as in a build. An external record already in
  the recordcache is taken from it (`look_in_cache` is only for the main
  loop), as in a build.
- The assertion log goes to `P/work/assertions-<n>.tsv` (the `work_dir`
  parameter); `write_metatypes` to `P/work/metatypes-<n>.json`.
- The tail (`ReconcileManager.finish`) is not run; the update's own
  identify step replaces it.

Tests: a changed record is mapped again from the datacache (its
recordcache row updated), its new reference is fetched and reconciled,
and the assertions land under `P/work/`; `temp_dir`'s `assertions-*`
are untouched.

## Step 3: `identify` (incremental)

`lux_pipeline/process/update/identify.py`, `apply_assertions(cfgs,
idmap, work_dir, deleted)`. Builds on `IdentityResolver` but is not
`resolve_identity`: that resolves the whole map from a complete
assertion set and then diffs presence; this applies a partial set to a
live map. The pieces reused unchanged: `_sort`, `_aggregate_edges`,
`load_diff_pairs`, `_constrained_union` / `_build_clusters`,
`_best_claim`, `mint_yuid`, `report_conflicts`. The resolver gains a
constructor parameter `files=None` (the assertion files to read; default
`assertions_pattern`) and the new method below; `resolve_identity` is not
edited.

`IdentityResolver.apply_incremental(deleted_members)`:

1. **Deleted members out first.** For each deleted member whose YUID has
   other members: `idmap.delete(qua)`. For one whose YUID has no other
   member: also `idmap.delete(qua)`; the YUID stays in the registry
   (retention: `missing_since` is identify's business, and the next full
   build's presence step marks it). Record `{qua: yuid}` for the cascade.
   A deleted member is never one of this run's changed records (the
   change set folded them), but an external record reached this run may
   still assert equivalence with it: a deleted member named in the
   assertions is dropped from the nodes and edges, so nothing re-adds it.
2. **Sort and aggregate** the run's assertion files as `resolve_identity`
   does (`sort_assertions`, `aggregate_edges`, `load_diff_pairs`,
   `cluster` with conflicts reported as `diffs` events). This gives the
   *partial clusters*: the changed records, the externals they assert
   equivalence with, and the new externals' own assertions.
3. **Expand each partial cluster with the live clusters it touches.**
   For every member, `idmap.get_cluster(member)`; every prior YUID found
   contributes *all* of its current members to the partial cluster. This
   is what makes the result the same as a full build would reach when
   the only change is an addition: a full build would have every old
   assertion too, and the live cluster is their closure. Expansion is
   repeated until no new YUID appears (a chain A=B, B in Y2, Y2 has C,
   C in this run's assertions with D in Y3). The live clusters are
   unioned whole first (plain union, so a different-from pair inside one
   can never split it), then this run's edges most-voted first under the
   constrained union with the different-from pairs over the expanded set:
   two live clusters with a pair between them are **not** joined (the
   edge is refused and reported like a conflict, `failure: refused_link`,
   `via: update`). A refused edge is never applied, so nothing has to be
   split back.
4. **Assign.** Per expanded cluster, `_best_claim` over the members'
   prior YUIDs. The winner keeps its YUID; a cluster with no prior at all
   mints with `mint_yuid`, unless that YUID already holds members in the
   live map (a record that was the least member of a cluster when its
   YUID was minted, left it and came back alone would otherwise rejoin
   that cluster with no assertion joining them): then the next member's
   uuid5, then the least member's URI with `#update-<n>` appended
   (`_mint_free`). A prior YUID that lost (its members join the winner)
   is an *absorbed YUID*. Nothing is minted for a cluster that has any
   prior: that is the "never mint when one exists" rule.
5. **Apply.** `idmap.assign_bulk([(yuid, members, prior_map)])` per
   cluster, as `_apply_stream` does. Absorbed YUIDs are left in the
   registry with no members (the retention rule; the next full build's
   sweep handles them). Record them: the cascade deletes their records
   and rebuilds their referrers.
6. Return `{"changed_clusters": {yuid: members}, "touched": n, "absorbed":
   {old_yuid: new_yuid}, "deleted_members": {qua: yuid}, "new_yuids":
   [...], "refused": n, "stats": <assign_bulk's counts>}`, written to
   `P/work/identity.json`. `changed_clusters` are the clusters whose
   membership changed (a member joined or moved, a YUID minted or
   absorbed into), not every cluster the expansion touched: the
   references pass asserts every external the changed records reach,
   whose live clusters are touched and unchanged, and merge must not
   rebuild those. A rerun keeps the earlier attempt's `absorbed`,
   `deleted_members` and `new_yuids` (the map already says them, so the
   rerun does not see them again).

No snapshot is made or refreshed: the snapshot is a build intermediate,
and every `IdMap` write already discards it (`postgres._changes_members`).
Merge in step 4 runs `--live-idmap`. The step also folds the update's
metatypes slices (`P/work/metatypes-*.json`) into the live
`<data_dir>/metatypes.json`, keys added and each key's list extended,
never replaced from the slices alone as a build's tail does
(`ReferenceManager.merge_metatypes(into_existing=True)`): an external
concept the update newly reaches needs its metatypes in its merged record.

Invariants, each a test against the memory `IdMap` and against the
Postgres-shaped fake in `tests/test_identity_streaming.py`:

- A changed record with no new equivalence leaves the map as it was
  (`assign_bulk` reports every member `unchanged`).
- A new record that matches nothing mints exactly one YUID.
- A new record that matches an existing cluster joins it; the cluster's
  YUID is unchanged; the other members are untouched.
- A new equivalence between two live clusters absorbs the smaller-vote
  one whole: every member of the loser now holds the winner's YUID, the
  loser is reported absorbed, no member is left behind.
- A different-from pair between the two clusters prevents the join; both
  keep their YUIDs; a `diffs` event is written.
- A deleted member leaves its cluster; the cluster's YUID and other
  members are unchanged; a cluster emptied keeps its registry row.
- The number of YUIDs in the registry never decreases.
- Running the same step twice on the same files changes nothing the
  second time.

## Step 4: `merge` (affected clusters)

`lux_pipeline/process/update/merge.py`. The clusters to build:

- every cluster in `identity.json`'s `changed_clusters` (membership
  changed: new records' clusters, clusters joined, the winners of
  absorptions);
- the cluster of every changed record in `changes.json` (looked up in
  the live map now): its content changed even where its cluster did not;
- every deleted member's cluster that still has members
  (`members_left`);
- every referrer of an absorbed YUID: `graph.inbound(old_yuid)`: their
  references now resolve to the winner, so they must be built again.

Written to `P/work/to_merge.txt`, `<yuid>\t<base member>` a line (kept
across attempts: a rerun adds to it), the base the member the record is
built from: an internal member if there is one, chosen as `merge_slice`
chooses (`make_claim_member`: the smallest internal member present in
its recordcache), else the first external by `merge_order` whose record
is in its recordcache, as the references pass does (none found: an empty
base, and the references pass reports the cluster as a build would). An
absorbed YUID or one with no member left is not built (the cascade
deletes its record). Every idmap read is strict.

Then `lux merge --work-dir P/work --live-idmap`: no `--yuids` option and
no refactor of `merge_slice`'s loops. The driver (`MergeManager.plan`,
`process/update/merge.py` `plan_merge`) writes the list and feeds the two
existing loops through their own inputs: the internally based YUIDs as
each source's explicit record list (the `--recid` path; `merge_slice`
takes one source's list a call, so a worker calls it once per source with
its `[n::max_workers]` share, the last call also running the references
pass), and the externally based ones as lines of
`P/work/reference_uris.txt` in the format `write_done_refs` writes
(`dist|yuid|uri`), which the references pass reads through
`ReferenceManager(work_dir=)` (`merge_slice(work_dir=)`, its only
change: where the references file is). Always the live idmap
(`use_snapshot=False`): identify has just written it. The merged records
are written to the merged recordcache as a build writes them;
`temp_dir`'s `reference_uris.txt` is neither read nor written.

No `refs-new.nt`: the cascade reads the built records back from the
merged recordcache by YUID (a few thousand at most) and computes their
reference-graph lines with `refgraph_triples` itself.

Tests: the list is built from the four sources above with no
duplicates; a deleted member's cluster is rebuilt without its URI (the
new merged record's `equivalent` does not list it); the referrer of an
absorbed YUID is rebuilt with the winner's YUID in place of the old one;
`temp_dir`'s `reference_uris.txt` is not read or written; a build's call
of `merge_slice` is unchanged.

## Step 5: `cascade`

`lux_pipeline/process/update/cascade.py`, `cascade(cfgs, graph, idmap,
identity, to_merge, deleted, merged_cache, work_dir=)`; pure given the
graph and the cache, so it is tested against the fake SPARQL server from
`tests/test_refgraph.py`.

1. **Gone at once**: `D0` = clusters emptied by deletion (a deleted
   member's YUID with no member left in the live map, asked strictly) +
   absorbed YUIDs.
2. **Edge diff**: for every rebuilt YUID with a merged record, `old =
   graph.outbound(y)`, `new` = the `refs` objects of its new lines;
   `removed = old - new`. For every YUID in `D0`, `removed =
   graph.outbound(y)`. Candidates `C` = the union of all `removed`, minus
   `D0`, **plus every rebuilt YUID whose new lines have no internal
   member** (its only internal member was deleted; nothing else would ask
   whether it is still reached: a cluster of an internal record and an
   external one, the internal deleted and nothing referencing it, must
   go). The plan, `D0` and `C`, is written to `P/work/cascade-plan.json`
   before the graph is touched (see idempotency).
3. **Apply the new state to the graph first**: `graph.remove(D0)`;
   `graph.replace(rebuilt records' lines)`. From here the graph describes
   the new dataset except for orphans not yet found, so a reference an
   update added protects its target in the queries below.
4. **Never-delete set**: the globals' YUIDs (`Config.global_keys`, looked
   up strictly in the live map, plus the YUIDs `cfgs.globals` holds) and
   the MarkLogic mapper's `NON_GLOBAL_EXTERNALS` (a class attribute of the
   class the `marklogic` results record names, read through `importObject`
   without building it; with no `marklogic` record only the globals).
   A record with an internal member is kept by `reachable`'s first query.
5. **Worklist**: pop a candidate `y` not already decided; if in the
   never-delete set, keep; else `graph.reachable(y, cfgs.max_distance)`
   (one query a record, ~60 ms on the full graph; never batched: a VALUES
   batch ran for minutes); kept if true. If false: `y` is deleted:
   `graph.remove([y])`, push `graph.outbound(y)` (read before the remove)
   onto the worklist, add `y` to `D`. Each decision is one line in the
   run's log with the reason (`kept: reachable`, `kept: never-delete`,
   `deleted: unreachable`, `deleted: absorbed into ...`, `deleted: no
   members left`), and a line of `P/work/cascade.jsonl` written as it is
   decided (a deletion with the targets it queued).
6. Delete the merged recordcache rows of every YUID in `D0 ∪ D`.
7. Return `{"deleted": sorted(D0 ∪ D), "kept": n, "iterations": n,
   "candidates": n, "absorbed": n, "emptied": n, "built": n, "not_built":
   [...]}`, written to `P/work/cascade.json`.

Idempotency: a rerun after a failure between 3 and 6 finds the graph
already changed, and the edges step 2 diffs are gone with it, so a rerun
cannot find its candidates again from the graph. It takes them from the
earlier attempt's `cascade-plan.json` (its `D0` and candidates) and
`cascade.jsonl` (the targets its deletions queued), adds them to what it
finds, and proceeds; `remove` of an absent subject and `replace` of a
present one are no-ops in SPARQL, `reachable` gives the same answers,
and the merged-cache deletes are idempotent, so the rerun reaches the
same `D`. A test fails the graph at every request in turn and checks
the rerun's result.

Tests, on a scripted graph: the scenarios in `docs/incremental.md` as
graph shapes (object → work only it references; work with a second
referrer; concept with broader, with and without a second child; mutual
references reached only through a deleted object; a global; distance 3
by the deleted path and 4 by another; an absorbed YUID's referrers; a
cluster whose only internal member was deleted, referenced and not),
each asserting `deleted` exactly; insertion before removal (a reference
added by an update protects a target that lost its other referrer); a
rerun from a half-applied graph reaching the same result; the never-
delete set; the merged recordcache rows of `D0 ∪ D` gone and no other.

A kept record that references a deleted one keeps that reference in its
merged record. This matches a full build: reconcile stops walking at
`max_distance`, so the target is never asserted, but its URI keeps its
YUID under the retention rule, and merge's reidentifier
(`process_entity`) rewrites a reference to any URI with a YUID whether or
not a merged record exists, until `lux pg-maintain --expire-yuids` drops
the YUID. The only such case is the distance edge: a referrer at
distance `max_distance` kept, its target one further deleted.

## Step 6: `export` (5c)

`lux_pipeline/process/update/export.py`. Inputs: `to_merge.txt` (the
YUIDs built) and `cascade.json` (the YUIDs deleted).

- MarkLogic: `export_slice` over the built YUIDs only (a `yuids=` list
  path, the same transform), to `P/export/update_<timestamp>.jsonl.gz`,
  plus `P/export/update_<timestamp>_deletes.txt`, one YUID URI per line.
- Discovery QLever: `P/export/update_<timestamp>.ru`: `DELETE WHERE { <y>
  ?p ?o }` for every built and deleted YUID, then `INSERT DATA { ... }`
  with the QLever mapper's triples for the built ones
  (`QleverMapper.transform`), in batches of a configurable size.
- The reference graph is already current (step 5); write its patch too,
  `P/export/update_<timestamp>_refs.ru`, so it can be replayed if the
  graph is rebuilt from the last full export.
- Move the taken change-log files to `done/` (`ChangeLog.done`); finish
  the run record with the counts: changed, deleted members, clusters
  built, absorbed, records deleted by the cascade, files written.

Tests: the three files for a small run; the deletes file lists exactly
the cascade's YUIDs; the change log is moved only at the end.

## Version 2 note

Carried from the design: recompute every affected cluster from its
members' current assertions (re-reconcile the members, resolve them as a
replacement of the cluster rather than an addition), so a withdrawn
equivalence splits a cluster and a changed external record is matched
afresh. Step 3's expansion is the place it slots in: instead of taking
the live cluster's members as given, re-derive them.
