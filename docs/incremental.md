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
`lux build`'s export phase in the step `export-triples` (`--type refs,nt`). One group of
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
(`lux_pipeline/storage/qlever/refgraph.py`), so the backend is a seam. `lux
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
check is one query per candidate (or one per batch of candidates, in a
`VALUES` clause): a `UNION` of one explicit chain per distance, written
from the candidate outwards, `{ ?h0 L:refs <candidate> . ?h1 L:refs ?h0
. ?h1 L:internal true }` and so on to `N = max_distance`, after a cheap
direct-inbound check. Not the property path `L:refs{1,N}`: see the spike
results for why.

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
   subjects touched and inserts their new triples; the same patch for
   the reference graph, to replay on one rebuilt from a full export.
   For the QLever middle tier's record store, the built records as they
   are (the text an LMDB distribution store holds) to upsert, with the
   deletes file as the keys to delete. Six files in
   `<exports_dir>/updates/` (docs/update.md, "The export files"), a
   manifest written last; the taken change logs move to `done/` once they
   are written. The LMDB distribution stores themselves are a full-build
   output only.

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

## Testing: synthetic patterns and an oracle

Each way an update can go wrong is a small synthetic dataset of its own,
one file in `tests/update_patterns/` (the format is its README.md): the
source records of two internal sources (`ycba`, `yuag`) and three
external ones (`aat`, `ulan`, `lcnaf`), small Linked Art records whose
references and `equivalent` lists make the shape; the changes a unit's
feed delivers, as Create, Update and Delete activities; and what must
follow, by record: which merged records are deleted, which are kept,
which are created, which members leave the idmap and which clusters
result. `tests/test_update_patterns.py` runs every file, on a W00
installation, through the real commands in one process:

1. the records go into the datacaches and `lux reconcile` (with its
   identify, metatypes and write-refs tail) and `lux merge` build them;
   the reference graph (the fake SPARQL server of the refgraph tests) is
   loaded with the merged records' lines, as `lux refgraph build` loads
   the export;
2. each harvest's activities are written as the sources' file feeds
   (`lux_pipeline/process/base/file_feed.py`, `FileHarvester`: a feed of
   pages and records in a directory, walked by the same `ASProtocol` code
   as an HTTP feed) and `lux harvest` walks them; the change log must hold
   an entry for each;
3. `lux update --to cascade` runs every step;
4. the records the cascade deleted (`cascade.json`), the merged
   recordcache and the graph must show all and only the pattern's
   deletions, every other record still there, the created ones added, and
   the graph exactly the merged records' lines; then the identity
   expectations;
5. the oracle: a second installation is given the records with every
   change applied directly, the idmap as the first build left it (a full
   build keeps the map: `lux build --clear` never starts a new one), and
   a full build. Its merged YUIDs, members, `internal` flags and `refs`
   edges must equal the update's. The globals are left out of the
   comparison: an update never deletes one, and a full build builds one
   only when something reaches it.

What is not the pipeline's in the test: the reconciler passes records
through (a cluster is the records' own `equivalent` lists), the mappers
pass records through (they are Linked Art already), the different-from
store is empty, the idmap is the memory map and the reference queues are
in memory.

The patterns, one each:

- delete an object whose work only it references, and the same with a
  second referrer (`work_only_referrer`, `work_second_referrer`);
- delete an object using a concept with a broader concept, with and
  without another child of the broader (`concept_broader_sibling`,
  `concept_broader_alone`);
- delete one internal member of a cluster with another internal member
  (`cluster_two_internal_lose_one`); delete the only internal member of a
  cluster with external members, referenced and unreferenced
  (`only_internal_member_referenced`, `..._unreferenced`);
- an update that drops one agent and adds a new external one, built to
  `max_distance` (`update_swaps_agent`); a create referencing existing
  records (`create_references_existing`);
- two externals referencing each other, reached only through a deleted
  object (`externals_cycle_via_deleted`); a global referenced only by a
  deleted record (`global_only_from_deleted`);
- a record at distance 3 by the deleted path and at 4 by another
  (`distance_three_and_four`);
- an update whose new equivalent merges two clusters
  (`equivalent_merges_clusters`);
- a delete and recreate in one change set (`delete_and_recreate`: two
  harvests, since a feed's walk takes only a record's newest activity);
  the same update run twice (`same_update_twice`).

Where the update is right and a full build is not, the pattern says so in
`oracle_xfail` and the test still checks everything but the oracle. None
does today. The oracle's first finding was that a full build that keeps
the idmap left a deleted record's member row in its old cluster (identify's
member presence only marks it `missing_since`) and `IdMap.get_cluster`
returned it with the live members, so merge wrote it into the merged
record's `equivalent` and the rebuilt record read as internal in the
reference graph, while the update deletes the member row
(`cluster_two_internal_lose_one`, `only_internal_member_referenced`). The
map's reads were changed to match: a marked member still answers its YUID,
but is not one of the YUID's members (docs/idmap-migration.md).

To add a pattern: write the file, run `python -m pytest
tests/test_update_patterns.py -k <name>`. When the code is wrong, leave
the expectation as it should be and say why in `xfail` (the update) or
`oracle_xfail` (the full build).

## Publishing the changes: an Activity Stream

Decided 2026-12-21. Once updates run, LUX publishes what each one changed
as an Activity Stream, so downstream consumers stay in sync without
re-harvesting the dataset. The update already knows the facts: `Create`
for a built YUID identify minted, `Update` for every other built YUID,
`Delete` for every YUID the cascade removed; a `Delete` of a YUID that was
absorbed into another cluster names the surviving record, so the identity
can be followed, and the survivor is an `Update`. The stream has the shape
the Yale units publish to us (a paged `OrderedCollection`), so our own
`ASHarvester` reads it, as static files under `<exports_dir>/activity-stream/`
that an upload record pushes to S3; the export step appends a page per
update.

A full build is the open question: it re-derives every record, and
nothing records which changed. If an unchanged record hashes the same
across two builds, the export phase can write a hash per record and the
driver merge-join it against the previous build's file, minutes of work,
and the build's own creates, updates and deletes go into the stream.
Otherwise a build publishes one full-refresh activity and only updates
publish real activities. A churn measurement over two consecutive builds'
MarkLogic exports on databox_dev decides which (the spec, "Step 7").

## Order of work

0. Spike on databox_dev: the graph from the existing merged cache,
   QLever index time and size, query and update latency, feed volumes.
1. `lux export --type refs` and this document.
2. `ReferenceGraph`, a QLever store record, `lux refgraph`.
3. The change log.
4. `lux update` in three parts: changed-record reconcile and
   incremental identify; affected-cluster merge and the cascade; the
   patch export (done: PRs #563, #565, #568).
5. The file-backed harvester and the synthetic patterns with their
   oracle (above; PR #567).
6. The churn measurement over two full builds' exports (the spec, 7a).
7. The Activity Stream: the writer, the export step's page per update,
   the upload record; the full-build half as the measurement decides.


## Spike results (databox_dev, 2026-12-21)

The merged records of build-2026-12-19-192554, walked by a standalone
script with the export's rules (12 workers, IO-bound at ~1,150 records a
second each, 53 minutes wall):

| | |
|---|---|
| merged records | 44,213,626 |
| `refs` edges | 761,513,207 |
| `member` links | 51,778,984 |
| records with an internal member | 43,753,122 |
| unusable IRIs | 0 |
| N-Triples, gzipped | 6.4 GB |

So the graph is about 900M triples, and all but ~460k merged records are
internal roots: the cascade's candidates are the external-only records
and the reachability question is asked of those.

### QLever on the full graph

The 901M triples indexed by `qlever index` (QLever 0.7.0 native, 16
threads, `num-triples-per-batch` 10M), then queried on a server with 16 GB
for queries, 4 GB cache; each latency is the client's wall time over
HTTP, the first 200 subjects a random sample of records, "heavy" the
most-referenced records (44M inbound edges at the top), and every
reachability time measured with the server's cache cleared first:

| | |
|---|---|
| index build, wall | 25 min 22 s |
| index build, peak memory | 9.4 GB |
| index on disk | 11 GB |
| `COUNT(*)` over the graph | 0.1 s |
| outbound / inbound / record SELECT, direct-internal ASK | 43 to 47 ms, p95 47 ms |
| the same on the heaviest records | 44 to 72 ms |
| `INSERT DATA` / `DELETE DATA`, 1,000 triples | 190 / 145 ms |
| `DELETE WHERE` 100 subjects, reinsert 1,962 triples | 112 / 165 ms |
| point queries after the updates | unchanged |
| property path `?r L:refs{1,3} <y> . ?r L:internal true`, cold | 8.9 to 9.3 s a record |
| the same, any pattern order, `^L:refs{1,3}` from `<y>`, path alone, or a record that does not exist | 8.9 to 9.1 s |
| explicit chains, one per distance, UNION, from `<y>` outwards, cold | 54 to 68 ms a record |
| the chains on a record with 14M / 44M inbound edges | 36 s / 108 s |
| 100 candidates' chains in one `VALUES` query | stopped after 10 min |

So the point queries and updates are cheap and the graph fits the build
box easily, but the property path is unusable as the per-candidate
check: QLever evaluates `L:refs{1,N}` over the whole `refs` predicate
whichever side is bound, a fixed 9 s a query (a repeat of the same
record is 45 ms from its cache, which hid this in the first comparison).
The explicit union of chains written from the candidate outwards is the
same question answered in about 60 ms, and `ReferenceGraph.reachable`
asks it that way (`reach_pattern`). The chains are expensive only on a
record with millions of referrers, and every such record has a direct
internal referrer (no record with more than 500 inbound edges lacks one),
so the direct check that runs first settles them in 45 ms. Candidates
are checked one at a time: the batched form over a `VALUES` clause
evaluates the chains over the whole predicate first.

At the feeds' volumes (below) a day's cascade is tens of thousands of
checks at most, minutes of queries.

### The feeds, 7 days to 2026-12-21

| source | updates | creates | deletes |
|---|---|---|---|
| ycba | 2,301 | 9 | 0 |
| ypm | 8,413 | | 3,789 |
| yuag | 16,513 (16,143 on 12-21) | | 30 |
| ils | 0 (stream last published 2026-04-05) | | |
| aat | 49,788 (one day, 12-19) | | |
| getty_museum | 0 | | |

## The first live update and the rule on the real graph (databox_dev, 2026-12-22)

The first `lux update` over the harvested changes of ycba, ypm and yuag
(a week of their feeds to 2026-12-14: 1,052 creates, 26,199 updates,
3,819 deletes): changes 6 s; reconcile of 27,251 records 2 min; identify
87 s (1,054 clusters changed, 1,051 YUIDs minted, 1,253 links refused);
the idmap backup 4 min; merge of 27,245 clusters 29 s; cascade 2.5 min
over 117 candidates (93 deleted, all clusters left with no member; 98
kept as reachable; 19 kept as never deleted); export 84 s. The merge
first failed on a Postgres connection the cache's `put_all` had closed
(PR #574). The patch: 24 MB of records, a 45 MB MarkLogic file, 93
deletes, and the two SPARQL Update files at 212 MB and 190 MB plain,
19 MB each gzipped, which is why they are written gzipped (PR #575).

The middle tier's side (qlever-middletier PR #70, `apply_update`): the
distribution store of 44,214,584 records (111 GB) exported in 25 min;
the patch applied to its overlay in 49 s (27,245 records, 93 tombstones,
a 111 MB overlay), and through `LmdbCache` 2,000 sampled records equal
the patch's lines, every deleted key is served as absent, and a record
outside the patch comes from the store. The discovery QLever is not on
the build box, so the SPARQL Update side ran against a stand-in index of
the patch's own `INSERT DATA` triples (994,836) with planted differences:
57 operations in 28 requests took 58 s, the differences came out right,
and the result survived `qlever stop` / `start --persist-updates`.

### The deletion shapes, found in the real graph

Each synthetic pattern's shape was looked for in the reference graph of
build-2026-12-21-023258 (901M triples), and the rule asked of the real
instance as the cascade asks it (`ReferenceGraph.reachable`, then the
same chains with the deleted record excluded from every hop):

| pattern | real instance | now | after the deletion |
|---|---|---|---|
| `work_only_referrer` | an external text with one internal referrer | reachable | gone |
| `work_second_referrer` | none: the graph holds 3 external works in all; the shape is `concept_broader_sibling`'s | | |
| `concept_broader_alone` | a concept with one referrer, its broader referenced by it alone | reachable | both gone |
| `concept_broader_sibling` | the same, the broader with 20 referrers | reachable | the concept gone, the broader kept |
| `externals_cycle_via_deleted` | a person and a group referencing each other, the person's only other referrer internal | reachable | both gone |
| `only_internal_member_unreferenced` | a person cluster of an LC and a ypm record, no referrer | internal | gone once the member goes |
| `only_internal_member_referenced` | the same shape, two internal texts referencing it | internal | kept |
| `distance_three_and_four` | records at exactly distance 3 exist (28 of a 120 sample of unreferenced externals) | reachable | depends on the other paths, as the rule says |

Every query took 10 to 60 ms. Two things the search turned up:

- **The build makes records nothing references.** Of the 460,505
  external records in the graph, 186,099 have no direct internal
  referrer: 133,271 concepts, 45,189 places, 4,364 people, 3,084 groups,
  152 activities. Per type, 40 of each classified: the places, people and
  groups are nearly all reached at two or three hops, but 38 of the 40
  concepts, 5 of the 40 people and 3 of the 40 activities have **no
  referrer at all**, and a search of the whole MarkLogic export found no
  record referencing three of them. They were reached by the reconcile
  walk through references the merged records no longer carry. The
  cascade never meets them: a record with no inbound edge is never a
  candidate, so they stay as a full build leaves them. Where a change
  does make such a record a candidate, the rule deletes what a full build
  would still build from the pre-merge reference; that is the rule
  working as designed, and the only known divergence from the build.
- **The chains on a hub.** The two-hop chains alone on the concept with
  36,351,079 inbound edges ask QLever for 1.3 GB and fail when the
  server has less to give (it had 1.1 GB of its 8 GB left during the
  search). `reachable` never runs them for such a record: its direct
  check answers in 30 ms, and no record with more than 500 referrers
  lacks a direct internal referrer. A broad shape search (every
  person-group cycle, a self-join of `refs`) wanted 6 GB and failed the
  same way: ask the graph about one record at a time, as the cascade does.
