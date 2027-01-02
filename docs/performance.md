# Pipeline performance: what each phase waits on

What each phase of a build waits on, on the two machines that run builds:
the measurements `lux pg-tune` and the idmap snapshot are sized from.
`pg_tune.py` and `docs/idmap-storage.md` cite §2.1 and §2.2 by number. For
a build's own numbers, `lux timing-report` (`docs/cli.md`).

The rule that follows: the build servers are bound by disk reads in merge
(production ran merge at about 5% cpu against an 8,705 IOPS wall) and
reconcile by round trips to Postgres (§2.1). Rank a change by the reads or
round trips it removes, not by the cpu it saves.

---

## 1. The machines

**Production build server: 36 vCPU, 72 GiB** (70,214 MiB visible), Postgres
on an AWS io2 volume, 24 worker processes. Prefer `lux pg-tune`, which reads
the machine rather than trusting a document.

**databox_dev: m5.4xlarge, 16 cores, 62 GB**, one EBS volume, 13 workers.
`sar` put its disk at a flat ~3,200 tps for the whole of a merge that read
the idmap in Postgres (queue ~16, await ~5 ms, 44% iowait), which reads as a
gp3 volume at its 3,000 IOPS baseline.

---

## 2. What each phase waits on

### 2.1 Reconcile is round-trip bound: neither CPU nor IO bound

`PhaseTimer` measured client CPU only, so it could not say whether "workers
are off-cpu 44% of the time" meant waiting on disk, waiting on a saturated
server, or waiting on nothing in particular. A `top` snapshot during a
reconcile on the production server (24 workers) settled it.

```
%Cpu(s): 60.1 us,  5.9 sy,  0.0 ni, 32.5 id,  1.5 wa
load average: 24.93
```

| | cores | share |
|---|---|---|
| 23 python workers | 12.7 | 53% |
| ~65 postgres backends | 10.9 | 46% |
| **total** | **23.6 of 36** | **66% — a third of the box idle** |

which is exactly top's `us + sy`. `TIME+` is the more reliable cross-check —
a `top -b -n 1` sample quantises %CPU in 6.25% steps — and agrees: 22:45
python against 10:00 + 5:35 postgres per worker, a **59:41 split**.

**So: not IO-bound (1.5% iowait), not CPU-bound (32.5% idle), and no lock
contention (zero ungranted locks). The workers are round-trip bound.**

The right model is not "the server is saturated". It is that each worker's
requests are strictly serialised — compute, send, wait, compute — so
*anything* that shortens postgres' service time or removes a round trip shows
up in worker wall time at close to 1:1, with no saturation required. That is
why the changes that removed round trips paid so much better than the one
that halved the bytes of each write without removing a trip.

**The backend groups map onto the connection accounting** as it was then
(four connections a worker; the reference queues now share the idmap's
connection when the server's `synchronous_commit` is `off`, so three):

| group | count | TIME+ | what it is |
|---|---|---|---|
| A | 24 | ~10:00 | the read/write connection |
| B | 24 | ~5:35 | the **reference queues** |
| — | 24 | ~0% | the iterating cursors |
| — | 24 | ~0% | the idmap — reconcile makes no identity calls |
| autovac | 3 | 1:05–1:23 | all three workers busy |

24 x 4 + a few = the 98 backends the `pg_stat_activity` sample counted. The
reference queues being **36% of all postgres CPU** (5:35 against 10:00)
corroborates their 26.6% share of sampled activity; the two reference
lookups a record made are one statement now (`ReferenceMap.get_multi_pair`).

`autovacuum_max_workers` was at the default 3 on a 36-core box and all three
were busy; `lux pg-tune` recommends 8 there.

`lux pg-tune` prints the server settings this workload wants, sized to the
machine, including the ones that make the next such measurement possible
(`pg_stat_statements`, `track_io_timing`, `log_lock_waits`,
`log_autovacuum_min_duration`). It changes nothing -- it prints SQL to review.

---

### 2.2 Merge reading the idmap in Postgres is read-bound, and §2.1 does not describe it

§2.1's conclusion — round-trip bound, neither CPU nor IO — was measured
during **reconcile**. A `top` and `pg_stat_activity` sample during **merge**,
the longer phase, says something different:

| | reconcile | merge |
|---|---|---|
| python | 12.7 cores | 10.0 |
| postgres | 10.9 cores | 9.1 |
| total | 23.6 / 36 (66%) | **19.1 / 36 (53%)** |
| **iowait** | **1.5%** | **12.2%** |
| `IO/DataFileRead` (of active) | 11.8% | **58.9%** |

**Merge uses less of the machine than reconcile while taking 50% longer**, and
the 8x jump in iowait says the `DataFileRead` waits are real disk reads rather
than page-cache hits. What it is reading is the identity map: `get_cluster`
plus the reidentifier's prefetch are **57.6% of active statements**.

The backend groups make it plain. Two clean sets of 24:

| group | TIME+ | RES | CPU | what |
|---|---|---|---|---|
| A | ~6:40 | 19.5g | 5.75 cores | write connections — jsonb encode, CPU-heavy |
| B | ~2:40 | **20.4g** | 2.6 cores | **idmap connections** |

Group B holds most of the statements, the *most* resident memory on the box,
and less than half of group A's CPU. That is a backend touching an enormous
number of buffer pages and then waiting on the disk for them.

The idmap is ~18 GB against `shared_buffers` of 19.5 GB — which ought to fit,
except merge simultaneously streams the whole of `ils_record_cache` through a
cursor and writes `merged_merged_record_cache` (and, when this was measured,
`ils_rewritten_record_cache`, a copy since removed), evicting the idmap's random-access pages from
the OS page cache and competing for `shared_buffers` from the other side.
Meanwhile **35 GB of the machine is available and postgres is using 19.5**.

So the two phases want different things, and the hardware answer splits:

* **reconcile wants cores** — 12 idle, latency-bound.
* **merge wants its working set in memory.** In order of cost: `REINDEX` the
  idmap (free; identify used to rewrite every member row each build, which
  bloated those indexes), then
  `pg_prewarm` its indexes at the *start of merge* rather than only after a
  restart, then raise `shared_buffers` toward 32 GB. PostgreSQL uses a small
  ring buffer for sequential scans of large tables, so a bigger pool is
  claimed preferentially by the random-access workload — exactly the probes
  that are stalling.

Merge is the longer phase, so if only one thing gets bought, buy RAM.

**`lux pg-tune` emits all three.** It measures `idmap` and `idmap_yuid`
with `pg_total_relation_size` and sizes `shared_buffers` to 1.75x that —
32 GB on this box — instead of the 25% of RAM that produced the 19.5 GB
above; it prints the `REINDEX` and reads the real index names out of
`pg_index` for the `pg_prewarm` call; and it says to prewarm at the start of
merge rather than only after a restart. Pass `--idmap-table` if the map
config sets a non-default `tableName`. With `--no-db` it cannot measure
anything and falls back to 25%, which it labels a floor rather than an
answer.

**Note what a VACUUM cannot do here.** `idmap` is at 6.2% dead, so there is
little to free, and VACUUM never shrinks an index — the files will be exactly
as large afterwards. If merge is still read-bound after identify's vacuum
(`IdMap.optimize`), that is expected rather than a failed experiment.

---

### 2.3 Merge reads a snapshot of the idmap, not Postgres

§2.2 is why. Nothing writes the map after identify, so identify copies it
into a read-only LMDB file, `<indexes_dir>/idmap/<map>.lmdb`
(`lux_pipeline/storage/idmap/snapshot.py`), and write-refs, merge (the
prefetches, reidentifier and final mapper) and portal read that, held in
memory while they run (`docs/rebuild.md`). `lux merge --live-idmap` reads
Postgres, and then §2.2 describes the phase again.

Measured on databox_dev against the 51.8M-row map (2026-12-17):

| | |
|---|---|
| build | 12m 21s: dump 110 s, encode 349 s, sort 96 s, write 185 s |
| file | 4.53 GB (14.0 GB as plain text keys: internal URIs and YUIDs packed) |
| prewarm, page cache dropped | 36 s (128 MB/s) |
| `get_cluster` after prewarm | 25.6 us |
| Postgres, page cache dropped, batches of 500 | 1,578 us forward, 2,271 us with the cluster |
| agreement with Postgres | 49,451 keys, 42,631 YUIDs, 5,000 clusters: no differences |
