# Incremental updates

How a day's changes from the source systems become changes to the
published dataset without a full build. Approved 2026-12-21; this
document is the design the PRs implement, and it is updated as they land.

Full builds stay: `lux build --clear` remains the way to take a changed
mapper, store or configuration through every record, and a periodic
full build is the reset that removes any drift this process leaves (see
"What version 1 does not do"). An update run is for what the change
feeds deliver between builds: records created, updated and deleted.

## Why deletes are the hard part

A record coming in is easy: map it, reconcile it, merge its cluster,
export it. A record going away is not. The pipeline builds every
external record because some internal record reaches it: reconcile
starts from the internal sources at distance 0 and walks references to
`max_distance`. When an object is deleted, the work it carried, the
concept it was classified with and that concept's broader concept may
now be reachable from nothing, and the full build would simply not
build them. An update run has to find them and delete them, and it has
to stop where another record still reaches them, or where the deleted
record was one member of a cluster whose other members still exist.

So the update needs to know, for any merged record, what references it
and what it references. That is the reference graph.

## The reference graph

The export phase writes a second, small set of N-Triples beside the
discovery triples: `lux export --type refs`, files
`export_merged_recordcache_refs[_<n>].nt.gz` in `nt_dir`, written by
`lux build`'s export phase as the step `export-refs`. One group of
triples per merged record, no labels, no text (`L` is
`https://lux.collections.yale.edu/ns/`):

| Triple | Meaning |
|---|---|
| `<yuid> L:recordType "Person"` | the record's Linked Art class, a literal |
| `<yuid> L:refs <yuid2>` | every merged record it references: each `id` below the top level under `https://lux.collections.yale.edu/data/`, not under `equivalent`, `access_point` or `conforms_to` (the reference manager's `SKIP_PROPS`), not itself |
| `<yuid> L:member <uri>` | every member of its cluster: the top-level `equivalent` ids |
| `<yuid> L:internal true` | present when any member is in an internal source's namespace |

A separate QLever index is built from these files on the build machine,
distinct from the discovery index: it builds in minutes, and the
update's writes to it never touch the public instance. It is the working
store of an update run, kept current by SPARQL Update as decisions are
made, so at the end of a run it describes the dataset as published. The
pipeline reaches it through one class, `ReferenceGraph`
(`lux_pipeline/storage/refgraph.py`), so the backend is a seam. `lux
refgraph build|check` builds and checks it; `lux testinstall` reports
its state.

## The orphan rule

A merged record is kept when it has a live internal member, or when it
is reachable from a record that has one through `L:refs` edges within
`max_distance`. Everything else is an orphan and is deleted.

This is the full build's own semantic, so an update and a rebuild agree.
It is deliberately not an inbound-reference count: two orphans that
reference only each other have inbound references and would live
forever under a count, and a record kept alive by a referrer at the edge
of the distance would be one hop further than a rebuild allows. The
check is one property-path query per candidate, `ASK { ?root L:internal
true . ?root L:refs{1,N} <candidate> }` with `N = max_distance`, run
after a cheap direct-inbound check.

Never deleted, whatever the graph says: the configuration's `globals`
and the MarkLogic mapper's `ref_ctr_excludes` (heavily referenced
records it already treats specially). The idmap's YUIDs are never
removed by an update: identify's `missing_since` and `lux pg-maintain
--expire-yuids` own that (docs/rebuild.md, "YUID retention").

## The change log

`lux harvest` only harvests. For every change a feed delivers it writes
one line to `<data_dir>/changes/<source>.jsonl`
(`lux_pipeline/process/change_log.py`, `ChangeLog`): `create`, `update`
or `delete`, the identifier, the record's URI and class, and the feed's
change time. A delete still removes the datacache and recordcache rows,
as it always did; it no longer touches the idmap, so a harvest with no
update behind it leaves the cluster state consistent with the merged
record. `pending_deletes.jsonl` is gone; this log replaces it.

An update takes a source's log by renaming it (a harvest appending at
the same time carries on into a fresh file), works through it, and
moves it to `changes/done/`.

## An update run: `lux update`

A stepped run like `lux build`, every step a run directory under the
update's prefix. [update.md](update.md) describes the command as it is
now (steps 1 to 3); [incremental-update-spec.md](incremental-update-spec.md)
is the contract its PRs are written against.

1. **Change set.** Take every source's change log. Creates and updates
   of internal records are the records to rebuild. Deletes are resolved
   against the idmap: the member URI's YUID and the cluster's other
   members, read now rather than at harvest time.
2. **Reconcile the changed records.** Map each created or updated
   record from the datacache again, reconcile it, and walk its
   references as `lux reconcile --recid` does, fetching new external
   records to `max_distance`. Assertions go to the usual files.
3. **Incremental identify.** Apply only these assertions to the live
   map, presence steps off. Clusters gain members; a cluster whose
   member now asserts equivalence with another's is absorbed into it,
   and the absorbed YUID becomes a deletion whose referrers must be
   rebuilt (the graph's inbound query finds them). Deleted members are
   removed from their clusters here.
4. **Merge the affected clusters.** The clusters of changed records,
   of deleted records with members left, and the referrers of absorbed
   YUIDs. For each, the new merged record's outgoing edges are diffed
   against the graph's; edges removed name candidates for deletion, and
   so do the outgoing edges of every cluster with no member left.
5. **Cascade.** Apply every insertion and removal to the graph first,
   so a reference an update added protects its target. Then a worklist:
   a candidate that fails the orphan rule is deleted, its triples
   removed, its own targets queued; stop when the queue is empty. Each
   decision is a line in the run's log, with the reason.
6. **Patch export.** For MarkLogic, JSONL of the new and rebuilt merged
   records plus a file of YUIDs to delete, the streamed patch the
   dropping of the MarkLogic cache anticipated. For the discovery
   QLever, a SPARQL Update file that deletes every triple of the
   subjects touched and inserts their new triples. The LMDB
   distribution stores are a full-build output only.

The run's record carries the change set's size, the clusters rebuilt,
the records deleted and the cascade's iterations. Rerunning an update
after a failure is safe: a change log taken but not finished is taken
again, and every step recomputes from the stores rather than from the
previous attempt.

## What version 1 does not do

- **No cluster splits and no re-reconciling of existing records.** An
  update that withdraws an equivalence leaves the two members in one
  cluster until the next full build; a changed external record is not
  re-reconciled against the others in its cluster. **Version 2** should
  recompute every affected cluster from its members' current
  assertions, which means re-reconciling the members and applying the
  result as a replacement of the cluster rather than an addition to it.
- No portal re-tagging, no distribution stores, no re-export of records
  that merely reference a changed record (the reidentifier keeps the
  referrer's own labels, so nothing of the target is embedded).
- External change feeds (Getty) are logged but version 1 processes
  internal sources' changes.

## Testing: a real dataset and an oracle

`lux dataset extract` (name final when the PR lands) takes seed records
from the internal sources, walks what they reach within `max_distance`,
collects every cluster member's source record, and writes a dataset
that loads into a second, small instance (`lux load --file` of
tabjson). A full build of it takes minutes. A file-backed harvester
protocol then scripts synthetic creates, updates and deletes against
those real records, so `lux harvest` and `lux update` run unmodified.

The oracle: the incremental result must equal a from-scratch full build
of the post-change dataset: the same merged YUIDs, members and
reference edges, and the same set of records in the patch. The
scenarios that dataset must contain:

- delete an object whose work only it references, and the same with a
  second referrer;
- delete an object using a concept with a broader concept, with and
  without another child of the broader;
- delete one internal member of a cluster with another internal
  member; delete the only internal member of a cluster with external
  members, referenced and unreferenced;
- an update that drops one agent and adds a new external one, built to
  `max_distance`; a create referencing existing records;
- two externals referencing each other, reached only through a deleted
  object; a global referenced only by a deleted record;
- a record at distance 3 by the deleted path and at 4 by another;
- an update whose new equivalent merges two clusters;
- a delete and recreate in one change set; the same update run twice.

## Order of work

0. Spike on databox_dev: the graph from the existing merged cache,
   QLever index time and size, query and update latency, feed volumes.
1. `lux export --type refs` and this document.
2. `ReferenceGraph`, a QLever store record, `lux refgraph`.
3. The change log.
4. `lux update` in three parts: changed-record reconcile and
   incremental identify; affected-cluster merge and the cascade; the
   patch export.
5. `lux dataset extract`, the file-backed harvester, the scenario run.

## Spike results

Filled in as the spike completes (2026-12-21).
