# The reference graph

Which merged records reference which, kept in a QLever index of its own on
the build machine. An incremental update (`lux update`, [update.md](update.md)) reads it
to decide which records a delete leaves orphaned, and writes to it as it
decides, so at the end of an update it describes the dataset as published.
The code is `lux_pipeline/storage/qlever/`: `ReferenceGraph` (`refgraph.py`)
and the class it extends, `QleverStorage` (`base.py`: the client, the
Qleverfile, the token, build, start, stop and check); the command is `lux refgraph`.

## What it holds

The triples `lux export --type refs` writes, one group per merged record,
in `export_merged_recordcache_refs[_<n>].nt.gz` in `nt_dir`. Predicates are
in `https://lux.collections.yale.edu/ns/` (`lux:` below):

| Triple | |
|---|---|
| `<yuid> lux:recordType "Person"` | the record's class |
| `<yuid> lux:refs <yuid2>` | a merged record it references |
| `<yuid> lux:member <uri>` | a member of its cluster |
| `<yuid> lux:internal true` | a member is an internal record |

No labels, no text: it builds in minutes and is not the discovery index.
It is a build intermediate, like the idmap snapshot, not an artifact.

## Settings

Machine settings, in the `.env` (`env.template`):

| Variable | Default | |
|---|---|---|
| `LUX_REFGRAPH_DIR` | `<indexes_dir>/refgraph` | the Qleverfile, the index files, `built.json`, `access_token` |
| `LUX_REFGRAPH_URL` | `http://localhost:7019` | the server; the Qleverfile's port is this URL's |

The access token updates need is generated once into
`<refgraph_dir>/access_token` (mode 0600) and written into the Qleverfile
(also 0600); it is never in the configuration. `lux initialize` makes it
for a graph on this machine (a `LUX_REFGRAPH_URL` on `localhost`,
`127.0.0.1` or `::1`); a graph on another machine has its operator's
token, which goes in that file and is only read. The output of `qlever`
that lux logs has the token as `***`, but the running `qlever-server`
has it in its arguments: anyone with an account on the machine sees it in
`ps`.

## Commands

The build machine needs QLever (`apt install qlever`: `qlever`,
`qlever-index`, `qlever-server`).

    lux refgraph build          # Qleverfile, then qlever index --overwrite-existing
    lux refgraph start          # qlever start --persist-updates
    lux refgraph stop           # qlever stop
    lux refgraph status [--json]
    lux refgraph check [--json] # exit 1 on an error

`build` writes the Qleverfile from the refs files in `nt_dir`, removes the
updates the server persisted against the previous index
(`lux_refgraph.update-triples`: QLever would replay them onto the new
one), runs `qlever index` with its output in the log, and records when and
from which files (name, size, mtime) in `built.json`. A running server is
stopped first and started again after. It refuses while a build runs
(`--force`), and from the web UI asks for confirmation: it drops every
update made since the last build.

The server must be started with `--persist-updates` (`start` does): without
it, QLever keeps SPARQL updates in memory only and they are lost when it
stops.

`check` (and `lux testinstall`'s *reference graph* check, not required)
reports errors, which `lux update` refuses and which make `check` exit 1:
`qlever` not on PATH, no refs files, never built, stale (a refs file newer
than the index, or not the files it was built from: run `lux refgraph
build`), a server listening but not answering; and a warning: server not
running.

## Queries

Over HTTP: a query is a POST with the form field `query` and
`Accept: application/sparql-results+json`; an update is a POST of the
update text as `application/sparql-update` to `<url>/?access-token=<token>`,
several operations separated by `;` in one request. All of it is in
`QleverClient` (a `process/network/sparql.py` `SparqlClient`), so another
SPARQL store could replace QLever.

| Method | Query |
|---|---|
| `outbound(y)` | `SELECT ?o WHERE { <y> lux:refs ?o }` |
| `inbound(y, limit)` | `SELECT ?s WHERE { ?s lux:refs <y> } LIMIT n` |
| `members(y)`, `record_type(y)`, `is_internal(y)`, `exists(y)` | one pattern on `<y>` each |
| `record(y)` | `SELECT ?p ?o WHERE { <y> ?p ?o }`: type, internal, refs, members |
| `reachable(y, N)` | `ASK { { <y> lux:internal true } UNION { ?h0 lux:refs <y> . ?h0 lux:internal true } }`, then one chain a distance 2..N: `ASK { { ?h0 lux:refs <y> . ?h1 lux:refs ?h0 . ?h1 lux:internal true } UNION { ... ?h2 lux:refs ?h1 . ?h2 lux:internal true } }` (`reach_pattern`) |
| `remove(ys)` | `DELETE { ?s ?p ?o } WHERE { VALUES ?s { ... } ?s ?p ?o }`, 1000 subjects a request |
| `replace([(y, lines)])` | the same delete, then `INSERT DATA { lines }`, in one request |
| `stats()` | `SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }` |

`reachable` is the orphan rule, `N` the configuration's `max_distance`: a
record is kept when it is internal itself or an internal record reaches it
within `N` `refs` edges. The bounded path gives exactly that: true at `N`
hops, false at `N + 1`, false for two records that only reference each
other (verified on QLever 0.7.0). It is written as explicit chains, not
the property path `lux:refs{1,N}`: on the full graph (900M triples) QLever
0.7 takes 9 s for the path whichever side is bound and however the
patterns are ordered, a fixed cost the size of the `refs` predicate, and
about 60 ms for the chains from the one record outwards. `reachable_many`
asks one record at a time: with the records in a VALUES clause QLever
evaluates the chains over the whole predicate first and a batch of 100
ran for minutes (docs/incremental.md, "Why the reachability check is written this way"). The direct check comes first
because a record with millions of referrers always has an internal one,
and the chains from it would enumerate them all.

## How `lux update` uses it

After merging the affected clusters, the update `replace`s each rebuilt
record's triples and `remove`s every record with no member left, so a
reference an update added protects its target before anything is judged.
The targets of removed edges and of removed records are the candidates: a
candidate that fails `reachable` is deleted: its `outbound` targets are
queued, then it is `remove`d, until the queue is empty. A full build's
`lux export --type refs` makes the graph stale; `lux refgraph build`
brings it back in line. Each update's export also writes what it sent the
graph as `<exports_dir>/updates/update_<label>_refs.ru.gz` (docs/update.md,
"The export files"), to replay on a graph rebuilt from the last full
export.
