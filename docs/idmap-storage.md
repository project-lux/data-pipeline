# The identity map and reference queues in Postgres

Two things live in Postgres beside the record caches
(`lux_pipeline/storage/idmap/postgres.py`):

* the **identity map** (`IdMap`): the `uri -> yuid` / `yuid -> {uris}`
  union-find behind `cfgs.get_idmap()`;
* the **reference queues** (`ReferenceMap`): `all_refs` and `done_refs`,
  the pending-reference work queue and distance map that reconcile drives.

The identity map is the one thing in the pipeline that cannot be made
again: YUIDs are the published URIs, and they must stay stable. The
reference queues are the opposite, rebuilt from nothing every build. This
file is the schema, the server settings they need, how the queues work
under concurrency, how to read a slow phase, and the cost traps of the
interface. Merge, write-refs and portal read a read-only LMDB snapshot of
the map made after identify, not Postgres (`storage/idmap/snapshot.py`;
`docs/performance.md` §2.3).

## Schema

```sql
CREATE TABLE idmap (
    uri   TEXT PRIMARY KEY,
    yuid  TEXT NOT NULL,
    missing_since TEXT       -- the first build that put it in no cluster; NULL while current
);
CREATE INDEX idmap_yuid_idx ON idmap (yuid);

CREATE TABLE idmap_yuid (
    yuid    TEXT PRIMARY KEY,
    token   TEXT,            -- the build that registered it
    minted  TIMESTAMP DEFAULT now(),
    missing_since TEXT       -- the first build that assigned it to no cluster; NULL while current
);
```

The table names default to the map's name (`idmap`, `idmap_sam`, ...).

`missing_since` is the identity map's retention window. Identify assigns
every YUID its clusters hold; a registered YUID it did not assign has lost
every record that carried it (deleted at the source, usually). Rather than
stamping every registry row with the build token to say "still here" -- 45M
rows rewritten per build -- identify diffs the registry against the clusters
once afterwards and writes only the differences: newly missing YUIDs get the
build token in `missing_since`, YUIDs that came back have it cleared. The
member rows of a missing YUID stay, so a returning record claims the identity
it had. `lux pg-maintain --expire-yuids DAYS` deletes YUIDs missing since
before `DAYS` days ago, member rows and all.

The member table has the same column for a member URI no cluster took while
its YUID lives on through other members (its record gone): marked from the
map dump identify's prior lookup already takes, cleared if it comes back,
deleted by the same `--expire-yuids` (and a YUID left with no member then
goes too; `--namespace` narrows it to some sources or URI prefixes, and the
map record's `keepMissing` names those it never expires). A marked member
still answers its YUID (`get(uri)`, the snapshot's `fwd`), so a returning
record claims the identity it had and a reference to its URI still resolves
to the cluster; but it is left out of the YUID's member set (`get(yuid)`,
`get_cluster`, `get_multi`, the snapshot's `members`), so merge builds the
cluster from the records the sources still have and a deleted record's URI
does not come back into the merged record's `equivalent`: a full build and
an incremental update (`lux update`, which deletes the member's row
outright) agree. A portable (`idmap-jsonl`) backup carries both columns; one
made before 2026-12-23 has only the registry's, and restored from it every
member counts as current until the next identify marks the missing again.
An existing map gets each column the first time the map is opened
(`ALTER TABLE ... ADD COLUMN`, attempted only when the catalog says it is
missing).

The reverse direction is **not stored**. A YUID's members are the rows
carrying it, so the forward pointer and the member set cannot disagree, and
a union is one statement:

```sql
UPDATE idmap SET yuid = $new WHERE yuid = $old;
```

The `idmap_yuid` table keeps `value in idmap` meaningful for a YUID with no
members yet, which `set()` checks before assigning.

The map uses its own connection in autocommit, deliberately not joining the
record caches' deferred batches: identity has to be visible to other workers
the moment it is assigned, and a read must not leave a transaction open
holding a lock. Hot single-row statements are server-side prepared; a
statement that fails to prepare runs as plain SQL. `IdentityResolver` goes
through the interface only (`get_multi()`, `assign_bulk()`,
`delete_empty_yuids()`), never the connection.

## Server settings

**These matter more than anything in the code.** Postgres ships defaults
sized for a laptop; the identity map is a 25 GB table (8.5 GB heap, 5.9 GB
primary key, 3.2 GB reverse index). Run `lux pg-tune`, which reads the
machine and the database and prints the settings; the figures below show
the shape.

```sql
ALTER SYSTEM SET shared_buffers = '32GB';        -- default 128MB
ALTER SYSTEM SET effective_cache_size = '96GB';  -- planner hint, not an allocation
ALTER SYSTEM SET work_mem = '32MB';              -- default 4MB
ALTER SYSTEM SET maintenance_work_mem = '2GB';   -- default 64MB
ALTER SYSTEM SET max_connections = 200;          -- default 100
```

Those figures are for a 128 GB development box. The production build
server is **72 GiB / 36 vCPU** (70,214 MiB visible to the OS) with Postgres
on an AWS io2 volume, where the right numbers are `shared_buffers = '32GB'`
and `effective_cache_size = '54GB'`.

The rule for `shared_buffers` is not a fraction of RAM: size the pool to
hold the identity map with room for merge's own writes to stream past it.
25% of RAM (18 GB on the build server) put the pool just below the size of
the idmap, and merge ran at 12.2% iowait with 58.9% of its active statements
in `IO/DataFileRead` while a third of the machine sat unused
(`docs/performance.md` §2.2). `lux pg-tune` measures the table rather than
applying a percentage.

`shared_buffers` and `max_connections` need a full restart, not a reload.

`max_connections` is a correctness requirement, not an optimisation: each
worker opens **three or four** connections -- two from `PoolManager` (one
read/write, one for server-side cursors), one shared by the idmap, and a
fourth for the reference queues *only when they need `synchronous_commit =
off` as a session setting*. When the server already defaults to off, that
setting is a no-op and the queues share the idmap's connection
(`ReferenceMap._queue_connection()`), so 48 workers need 144 rather than
192. The map stores share connections rather than taking one each; a
connection per map would be six a worker, or 288. `lux pg-tune` reads the
server's `synchronous_commit` and sizes `max_connections` to match.

Connection details come from the caches configuration (the `LUX_PG*`
machine settings), not from the map record; a map record may override them
with `pgHost`/`pgPort`/`pgUser`/`pgDbname` if the map lives elsewhere.

### WAL, for a write-heavy phase on provisioned-IOPS storage

Reconcile commits per record-cache write by design (the "DO NOT defer
commits here" comment in `process/phases/reconcile.py`), so 24 workers
generate a storm of tiny transactions. Each one needs a WAL flush, and on
io2 an fsync is ~0.5-1 ms, so they serialise through `WALWriteLock`.
Measured mid-phase before these settings: `LWLock/WALWriteLock` was 40.9% of
active backend time and `COMMIT` was 51.5% of statements seen running.
After, both effectively vanish.

```sql
ALTER SYSTEM SET synchronous_commit = off;      -- COMMIT stops waiting for the flush
ALTER SYSTEM SET max_wal_size = '32GB';         -- the 1GB default is far too small here
ALTER SYSTEM SET min_wal_size = '2GB';
ALTER SYSTEM SET checkpoint_timeout = '30min';
ALTER SYSTEM SET checkpoint_completion_target = 0.9;
ALTER SYSTEM SET commit_delay = 200;            -- group commit, microseconds
ALTER SYSTEM SET commit_siblings = 10;
ALTER SYSTEM SET wal_compression = on;          -- trade CPU (there is plenty) for WAL volume
ALTER SYSTEM SET wal_buffers = '64MB';
```

**What `synchronous_commit = off` costs.** A crash loses the last ~0.6 s of
commits. Everything reconcile and merge write is reconstructible -- record
caches are caches, the reference queues are rebuilt every build, and
reconcile makes no identity writes at all (measured: zero idmap calls). The
exception is identify, which does write identity: a crash there is
recoverable but not resumable, because identity is deterministic from the
assertion files, so the fix is to run `lux identify` again from the start
rather than continue. Turn it back on around that phase if you would rather
not carry that.

After a restart the buffer pool is empty, so prewarm rather than paying for
it during the first run (`lux pg-tune` prints the call with the real index
names):

```sql
CREATE EXTENSION IF NOT EXISTS pg_prewarm;
SELECT pg_prewarm('idmap_pkey'), pg_prewarm('idmap_yuid_idx'), pg_prewarm('idmap');
```

## The reference queues

`all_refs` and `done_refs` are `ReferenceMap`s: a URI maps to a small record
of `dist` (how far the reference is from a record being processed) and
`type`. `all_refs` is the pending-work queue reconcile drains; `done_refs`
records what has been handled and is flushed to `reference_uris.txt` for
merge. Table names come from the map's `name`, created on first use. Both
are cleared at the start of every build.

```sql
CREATE TABLE all_refs (
    uri    TEXT PRIMARY KEY,
    dist   INTEGER,
    ctype  TEXT,
    claimed BOOLEAN
) WITH (fillfactor = 70,
        autovacuum_vacuum_scale_factor = 0.02,
        autovacuum_vacuum_threshold = 5000,
        autovacuum_vacuum_cost_delay = 0,
        autovacuum_analyze_scale_factor = 0.05);
```

The storage parameters (`REF_STORAGE`) are not decoration. This is a queue
table -- every reference is inserted, updated by later merges, then deleted
when claimed -- and Postgres's defaults (vacuum at 20% dead, throttled) are
wrong for that. They are set in the `CREATE`, not as an `ALTER` at every
instantiation (24 workers issuing DDL against one table at startup is its
own problem); a table created without them needs them applied once:

```sql
ALTER TABLE all_refs, done_refs SET (fillfactor = 70, ...);
VACUUM (ANALYZE) all_refs;
```

### The two operations

**Merging a reference** (`merge_refs`): `dist` becomes `min(existing, new)`,
`type` is set only if not already set -- one upsert. `least()` is the
distance test; `coalesce()` sets the type once. An absent type is stored as
`''` rather than NULL, so a reference first seen without a type keeps the
empty one.

**Claiming references** (`ReferenceMap.popitems`), so exactly one worker
gets each, is a work queue over `FOR UPDATE SKIP LOCKED`: workers step over
each other's claims rather than queueing. Two details:

- **Nearest first, from where the last claim ended.** The claim goes through
  an index on `(dist, uri)` from the `(dist, uri)` of this process's last
  claim, back to the beginning past the end. A `LIMIT` scan from the start
  of the table each time passes every claimed row vacuum has not removed
  yet, slower with every claim (it was 39% of production's refs phase on
  2026-12-19).
- **Marked, not deleted, until done.** A deleted claim would be in neither
  table until the worker wrote `done_refs`, so a worker finding the
  reference meanwhile would queue it as new and it would be done twice. The
  claim sets `claimed`; `ReferenceManager` writes a claim's worth of done
  references at once (`mark_done`, keeping the nearest distance) and then
  deletes the claimed rows still at the distance claimed (`finish_claims`).
  A reference found nearer meanwhile has had `claimed` cleared by
  `merge_refs` and is claimed again there. `lux reconcile` lets go of claims
  an earlier run left (`release_claims`) before its workers start.

`prepare_queue` adds the index and the column to an empty `all_refs` (every
build clears it first); on a full one without them the claim falls back and
says so. `done_refs` gets neither index nor marking: an index on `dist` would
stop its updates being HOT.

### Three things that only appear under real concurrency

**Lock ordering.** `ON CONFLICT DO UPDATE` takes row locks in the order the
VALUES list gives them, so two workers whose batches overlap in opposite
orders each hold a row the other wants. Reference walks produce arbitrary
order, so this is the normal case: unsorted, **575 of 600** overlapping
merges deadlocked in a 24-worker test. `merge_refs` sorts each batch by URI,
so every transaction takes its locks in the same global order and a cycle
cannot form (600 of 600, and 1440 of 1440 on a heavier run). `delete_multi`
sorts for the same reason. Deadlocks are also retried with jittered backoff,
because a concurrent `set()` can still create one; replaying is safe because
`least()`/`coalesce()` make a batch idempotent.

**No-op merges.** References converge on the same few thousand concepts, so
most references a worker finds are already in `all_refs`. Merging one
unconditionally takes a row lock, writes a new tuple version, leaves a dead
one, and blocks every other worker wanting that row: measured, **7,882 live
rows against 173,981 dead (95.7%)**, with **78.7%** of active backend time
waiting on `Lock/transactionid`. So `ReferenceManager.resolve_refs` checks
the record it has already read and skips a merge that cannot change
anything, and `merge_refs` guards the update with `WHERE dist IS DISTINCT
FROM least(...) OR ctype IS DISTINCT FROM coalesce(...)` for the races where
two workers both decide to write. Safe on a stale read because both fields
move one way only -- `dist` is minimised, `ctype` is set once -- so if the
read says no change is needed, a fresher value says so too. Dead tuples go
to 0.0% and `Lock/transactionid` leaves the profile.

**Commit latency holding row locks.** In autocommit every merge is its own
transaction and its row locks are held until the WAL sync completes, so on
storage where fsync costs milliseconds the workers queue behind each other's
*syncs*. The reference maps therefore run with `synchronous_commit = off`
(their own connection when the server's default is on) -- their contents
are rebuilt from nothing every build, so durability is worth nothing. Set
`"asyncCommit": false` in the map record to disable it. The separate
connection exists so the setting cannot leak onto the identity map.

### Queue length, and a trap worth naming

`ReferenceManager._claim_size()` scales the claim batch to what is left in
the queue, so the tail spreads across workers rather than landing on
whoever asked first.

The `reltuples` estimate that works for the idmap's `len()` is *useless*
here: this table is created and filled inside a single run, so autovacuum
never analyses it and the estimate reads 0 for the whole phase. With `len()`
returning 1, `min(ref_batch, remaining // ref_workers)` would make every
worker claim **one reference at a time**.

So `queue_length(ceiling)` counts no further than `ref_batch * ref_workers`,
above which the answer cannot change the decision -- an index-only scan of
a few thousand rows instead of counting a queue of millions on every claim.
`len()` stays exact for reporting; a backend without `queue_length` falls
back to it.

## Diagnosing a slow phase

Sample `pg_stat_activity` while the phase runs (read-only, safe against a
live build), for backend states, what the active ones are waiting on, the
statements running, live/dead ratios per table (`pg_stat_user_tables`) and
ungranted locks (`pg_locks`):

```sql
SELECT state, wait_event_type, wait_event, count(*)
FROM pg_stat_activity WHERE datname = current_database()
GROUP BY 1, 2, 3 ORDER BY 4 DESC;
```

| what you see | what it means |
|---|---|
| `Lock/transactionid` | row-lock contention -- workers writing the same rows |
| `LWLock/WALWriteLock`, `IO/WALSync` | commit storm; see the WAL settings above |
| `IO/DataFileRead` | working set does not fit `shared_buffers` |
| `Client/ClientRead` | Postgres waiting for Python -- the bottleneck is not here |
| high dead-tuple ratio | vacuum is losing; check the storage parameters |

Two figures to read carefully. A wait percentage is a share of the
**active** backends only, so 40% of a 10% active population is 4% of the
whole. And `idle in transaction` is expected to be high: each worker holds a
server-side cursor open for the whole phase while streaming its slice of
record ids, so roughly one connection per worker is legitimately in a
transaction at all times. It matters only because it blocks DDL --
`clear()`, a table rewrite.

## Cost model, if you are changing the backend

The interface (`storage/idmap/abstract.py`) was first written against an
in-memory store, where some operations are O(1) that are O(n) in Postgres;
the traps are those, because callers were never written to avoid them.

The one that bit: the base `Mapper.__init__` tested `len(idmap)` for
truthiness. Implemented literally on Postgres that is `count(*)` over 97M
rows -- **7.5 seconds** -- and `instantiate_all()` builds a mapper per
source, so **3.7 minutes of startup per process** before any work began.
`IdMap.__len__` answers from `pg_class.reltuples` (3 ms), falling back to an
existence check when the estimate is non-positive.

`keys()` has the same shape and is expensive anywhere, but obviously so at
the call site.

The reference queues hit the same class of problem twice more: the
`reltuples` estimate that rescues `len()` for the map is useless on a table
created and filled within one run, and lock *ordering* is a correctness
property a single-threaded store never needed. Both are under "The
reference queues".

The general shape: when swapping a store behind an established interface,
the dangerous operations are not the obviously expensive ones. They are the
ones the old backend made free, because nothing in the calling code was
ever written to avoid them.

An LMDB read tier in front of Postgres, rebuilt every run, was measured and
removed: with `shared_buffers` sized for the machine it made a merge slice
7.5 minutes slower, plus 5.4 minutes to build. The snapshot merge reads now
is different: it is made once after identify, when nothing writes the map
any more, and replaces Postgres reads for the phases after it
(`docs/performance.md` §2.3).
