# Incremental updates

How a day's changes from the source systems become changes to the
published dataset without a full build: the design and the reasons for
it. [update.md](update.md) describes the command and its steps.

Full builds stay: `lux build --clear` remains the way to take a changed
mapper, store or configuration through every record, and a periodic
full build is the reset that removes any drift this process leaves (see
"Limits"). An update run is for what the change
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
direct-inbound check. Not the property path `L:refs{1,N}`: see "Why the
reachability check is written this way".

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
change time. A delete removes the datacache and recordcache rows
but does not touch the idmap, so a harvest with no update behind it
leaves the cluster state consistent with the merged record.

An update takes a source's log by renaming it (a harvest appending at
the same time carries on into a fresh file), works through it, and
moves it to `changes/done/`.

## An update run: `lux update`

A stepped run like `lux build`, every step a run directory under the
update's prefix. [update.md](update.md) describes each step as it is
built.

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

## Limits

- **No cluster splits and no re-reconciling of existing records.** An
  update that withdraws an equivalence leaves the two members in one
  cluster until the next full build; a changed external record is not
  re-reconciled against the others in its cluster.
- No portal re-tagging, no distribution stores, and no re-export of
  records that merely reference a changed record (the reidentifier keeps
  the referrer's own labels, so nothing of the target is embedded).
- External change feeds (Getty) are logged; an update processes internal
  sources' changes.
- An update writes no Activity Stream of its changes.

## Testing: synthetic patterns and an oracle

Each way an update can go wrong is a small synthetic dataset of its own,
one file in `tests/update_patterns/` (the format is its README.md): the
source records of two internal sources (`ycba`, `yuag`) and three
external ones (`aat`, `ulan`, `lcnaf`), small Linked Art records whose
references and `equivalent` lists make the shape; the changes a unit's
feed delivers, as Create, Update and Delete activities; and what must
follow, by record: which merged records are deleted, which are kept,
which are created, which members leave the idmap and which clusters
result. `tests/test_update_patterns.py` runs every file, on a test
installation (`tests/webui_fixtures.py`), through the real commands in one process:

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
`oracle_xfail` and the test still checks everything but the oracle. No
pattern does. The oracle is why the identity map's reads are as they are:
a full build that keeps the idmap used to leave a deleted record's member row in its old cluster (identify's
member presence only marks it `missing_since`) and `IdMap.get_cluster`
returned it with the live members, so merge wrote it into the merged
record's `equivalent` and the rebuilt record read as internal in the
reference graph, while the update deletes the member row
(`cluster_two_internal_lose_one`, `only_internal_member_referenced`). So
a marked member still answers its YUID,
but is not one of the YUID's members (docs/idmap-storage.md, "Schema").

To add a pattern: write the file, run `python -m pytest
tests/test_update_patterns.py -k <name>`. When the code is wrong, leave
the expectation as it should be and say why in `xfail` (the update) or
`oracle_xfail` (the full build).

## Why the reachability check is written this way

The reference graph of a full build (44,213,626 merged records,
761,513,207 `refs` edges, 51,778,984 `member` links: about 900M triples,
an 11 GB QLever index built in 25 minutes) has all but ~460k merged
records as internal roots, so the cascade's candidates are the
external-only records, and the reachability question is asked of those.
At the feeds' volumes (the internal units send tens of thousands of
changes a week; `aat` ~50,000 in a day) a day's cascade is tens of
thousands of checks at most, minutes of queries. Point queries and updates
on the graph take about 45 ms; `INSERT DATA` / `DELETE DATA` of 1,000
triples 150 to 190 ms.

- **Explicit chains, not a property path.** QLever evaluates a property
  path such as `?r L:refs{1,3} <y> . ?r L:internal true` over the whole
  `refs` predicate whichever side is bound: a fixed 9 s a query, cold (a
  repeat of the same record is 45 ms from its cache, which hides it). The
  same question written as a union of explicit chains, one per distance,
  from the candidate outwards, takes about 60 ms. `ReferenceGraph.reachable`
  asks it that way (`reach_pattern`).
- **The direct check first.** The chains are expensive only on a record
  with millions of referrers (36 s for 14M inbound edges, 108 s for 44M;
  the two-hop chains alone on the concept with 36M inbound edges ask QLever
  for 1.3 GB and fail when the server has less). Every such record has a
  direct internal referrer (no record with more than 500 inbound edges
  lacks one), so the direct check that runs first settles them in 30 to
  45 ms, and the chains never run on a hub.
- **One candidate at a time.** The batched form, 100 candidates' chains in
  one `VALUES` query, evaluates the chains over the whole predicate first
  (stopped after 10 minutes). A broad shape search over the graph (every
  person-group cycle, a self-join of `refs`) fails the same way: ask the
  graph about one record at a time, as the cascade does.

**The one known divergence from a full build.** The build makes records
nothing references: of 460,505 external records in the graph, 186,099 have
no direct internal referrer (133,271 concepts, 45,189 places, 4,364 people,
3,084 groups, 152 activities). The places, people and groups are nearly all
reached at two or three hops, but some concepts, people and activities have
no referrer at all: they were reached by the reconcile walk through
references the merged records no longer carry. The cascade never meets
them: a record with no inbound edge is never a candidate, so they stay as a
full build leaves them. Where a change does make such a record a
candidate, the rule deletes what a full build would still build from the
pre-merge reference: the rule working as designed.

Each synthetic pattern's shape was also found in the real graph and asked
of it as the cascade asks (`reachable`, then the same chains with the
deleted record excluded from every hop), with the results the patterns
expect; every query took 10 to 60 ms.
