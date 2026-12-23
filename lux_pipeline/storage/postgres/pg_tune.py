"""Suggest postgres settings for this pipeline, sized to the machine it runs on.

    lux pg-tune                    # inspect and print what to change
    lux pg-tune --workers 32       # the parallelism a build will use (default max_workers)
    lux pg-tune --measure-io       # add an fsync/throughput probe
    lux pg-tune --all              # print settings already correct too
    lux pg-tune --no-db            # machine only, don't connect
    lux pg-tune --sql DIR          # and the SQL as files to run, with how to run them

A `Machine` (measured) and a `Server` (its settings, read) make a `Tuning`:
the recommendations (`Rec`) for a number of workers. `Tuning.report` is what
`lux pg-tune` prints, `Tuning.pending` the short form `lux testinstall`
checks, and `Tuning.scripts` the ``--sql`` files.

**This changes nothing.** It prints SQL for a superuser to review and
run. ALTER SYSTEM writes postgresql.auto.conf, which overrides
postgresql.conf, so keep that in mind if the server is configuration-managed.

The recommendations are not generic postgres advice -- they are shaped by what
this pipeline does, which is unusual in three ways that matter:

*   **Everything is rebuildable.** Record caches are caches, the reference
    queues are emptied at the start of a build and refilled within it, and
    identity is deterministic from the assertion logs. Durability is worth
    very little here, so the WAL settings trade it away. `lux identify` is
    the one phase where that is not true; see the notes at the end.
*   **N processes, not N threads, and each opens three connections** -- two
    from PoolManager, plus one shared by the idmap and the two reference
    maps. It is four on a server whose `synchronous_commit` is `on`, because
    the reference queues then need a session of their own to turn it off
    (performance-backlog.md §3.7). The server is read to tell which
    applies. max_connections is a correctness requirement, not a tuning knob.
*   **Point lookups plus one big filtered scan per worker.** The workers
    already saturate the box, so per-query parallelism on top makes things
    worse, not better.
*   **The identity map is the working set.** Merge is read-bound on it --
    12.2% iowait and 58.9% of active statements in `IO/DataFileRead` when
    `shared_buffers` was 25% of RAM and the idmap was slightly larger than
    that (performance-backlog.md §2.2). So shared_buffers here is sized from
    the measured idmap, not from the usual fraction.

Sizes are anchored on measurement rather than formula: the 128 GB development
box in docs/idmap-migration.md, and the 72 GiB / 36 vCPU build server whose
`top` and `pg_stat_activity` samples are in docs/performance-backlog.md.
"""

import datetime
import math
import os
import platform
import re
import shlex
import shutil
import subprocess
import sys
import time

import psycopg2

from lux_pipeline.storage.postgres.base import PostgresStorage

KB = 1024
MB = KB * 1024
GB = MB * 1024

# pg_settings reports memory in these multiples and time in these units
_MEM_UNITS = {"B": 1, "kB": KB, "8kB": 8 * KB, "16kB": 16 * KB, "32kB": 32 * KB,
              "64kB": 64 * KB, "MB": MB, "GB": GB, "TB": GB * 1024}
_TIME_UNITS = {"us": 0.001, "ms": 1, "s": 1000, "min": 60000, "h": 3600000,
               "d": 86400000}


# --------------------------------------------------------------- formatting

def pg_bytes(n):
    """Postgres-style size literal, in the largest unit that stays exact."""
    for unit, size in (("GB", GB), ("MB", MB), ("kB", KB)):
        if n >= size and n % size == 0:
            return f"{n // size}{unit}"
    return f"{max(1, n // MB)}MB"


def parse_bytes(text):
    m = re.match(r"^\s*(\d+)\s*([kKMGT]?B?)\s*$", str(text))
    if not m:
        return None
    n, unit = int(m.group(1)), m.group(2).upper().rstrip("B")
    return n * {"": 1, "K": KB, "M": MB, "G": GB, "T": GB * 1024}[unit]


def clamp(n, lo, hi):
    return max(lo, min(hi, n))


def round_to(n, step):
    return int(math.ceil(n / step) * step)


def floor_gb(n):
    """Down to a round size, so the printed literal is readable.

    A whole GB above 1 GB, a whole 128MB below it -- flooring a 548MB figure
    to the GB would give zero. These are all "about this much" numbers; a
    literal like '53924352kB' is exact and unreadable, and nobody sanity-
    checks what they cannot read."""
    step = GB if n >= GB else 128 * MB
    return max(step, (n // step) * step)


# ---------------------------------------------------------------- the machine

def _cgroup_limit(*paths):
    """A container's limit, if one is set and lower than the host's."""
    for p in paths:
        try:
            with open(p) as fh:
                raw = fh.read().strip().split()[0]
        except OSError:
            continue
        if raw in ("max", "-1"):
            return None
        try:
            v = int(raw)
        except ValueError:
            continue
        # cgroup v1 writes a sentinel rather than "max"
        if v > 0 and v < (1 << 62):
            return v
    return None


def _sysctl_int(name):
    try:
        out = subprocess.run(["sysctl", "-n", name], capture_output=True,
                             text=True, timeout=5)
        return int(out.stdout.strip())
    except Exception:
        return None


class Machine:
    """What the settings are sized to: `cpus` (logical) and `physical` cores,
    `ram` in bytes (None when it could not be read), with what capped each
    (a container's cgroup), and the `storage` of the data directory
    (``nvme``, ``ssd``, ``rotational``, ``unknown``) with `storage_why`."""

    def __init__(self, cpus, ram, storage="unknown", physical=None, storage_why="could not tell",
                 cpus_limited_by=None, ram_limited_by=None):
        self.cpus, self.physical, self.cpus_limited_by = cpus, physical, cpus_limited_by
        self.ram, self.ram_limited_by = ram, ram_limited_by
        self.storage, self.storage_why = storage, storage_why

    @classmethod
    def detect(cls, path):
        """This machine, with the storage that holds `path`."""
        cpus, physical, cpus_by = cls._detect_cpus()
        ram, ram_by = cls._detect_ram()
        storage, why = cls._detect_storage(path)
        return cls(cpus, ram, storage, physical=physical, storage_why=why,
                   cpus_limited_by=cpus_by, ram_limited_by=ram_by)

    @staticmethod
    def _detect_cpus():
        """``(logical, physical or None, what capped them or None)``."""
        logical = os.cpu_count() or 1
        physical = None
        limited_by = None

        if sys.platform == "linux":
            try:
                with open("/proc/cpuinfo") as fh:
                    cores = set()
                    phys = core = None
                    for line in fh:
                        if line.startswith("physical id"):
                            phys = line.split(":")[1].strip()
                        elif line.startswith("core id"):
                            core = line.split(":")[1].strip()
                            cores.add((phys, core))
                    if cores:
                        physical = len(cores)
            except OSError:
                pass
            # cgroup v2 "quota period", v1 quota/period
            quota = None
            try:
                with open("/sys/fs/cgroup/cpu.max") as fh:
                    parts = fh.read().split()
                    if parts[0] != "max":
                        quota = int(parts[0]) / int(parts[1])
            except (OSError, ValueError, IndexError):
                q = _cgroup_limit("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
                p = _cgroup_limit("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
                if q and p:
                    quota = q / p
            if quota and quota < logical:
                limited_by = "cgroup"
                logical = max(1, int(quota))
        elif sys.platform == "darwin":
            physical = _sysctl_int("hw.physicalcpu")
            logical = _sysctl_int("hw.logicalcpu") or logical

        return logical, physical, limited_by

    @staticmethod
    def _detect_ram():
        """``(bytes or None, what capped them or None)``."""
        total = None
        limited_by = None
        if sys.platform == "linux":
            try:
                with open("/proc/meminfo") as fh:
                    for line in fh:
                        if line.startswith("MemTotal:"):
                            total = int(line.split()[1]) * KB
                            break
            except OSError:
                pass
            cg = _cgroup_limit("/sys/fs/cgroup/memory.max",
                               "/sys/fs/cgroup/memory/memory.limit_in_bytes")
            if cg and total and cg < total:
                total, limited_by = cg, "cgroup"
        elif sys.platform == "darwin":
            total = _sysctl_int("hw.memsize")
        if total is None:
            try:
                total = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
            except (ValueError, OSError):
                pass
        return total, limited_by

    @staticmethod
    def _detect_storage(path):
        """``(kind, why)``: rotational or solid state, for random_page_cost
        and io_concurrency."""
        unknown = "unknown", "could not tell"
        if sys.platform == "darwin":
            return "ssd", "assumed: apple silicon and recent intel macs are all flash"
        if sys.platform != "linux":
            return unknown
        try:
            dev = os.stat(path).st_dev
            major, minor = os.major(dev), os.minor(dev)
            name = os.path.basename(os.path.realpath(f"/sys/dev/block/{major}:{minor}"))
        except OSError:
            return unknown
        # a partition (nvme0n1p1, sda3) hangs off its parent disk
        for candidate in (name, re.sub(r"p?\d+$", "", name)):
            rot = f"/sys/block/{candidate}/queue/rotational"
            if os.path.exists(rot):
                try:
                    with open(rot) as fh:
                        spinning = fh.read().strip() == "1"
                except OSError:
                    break
                if spinning:
                    return "rotational", f"{candidate} reports rotational=1"
                if candidate.startswith("nvme"):
                    return "nvme", f"{candidate} is nvme, rotational=0"
                return "ssd", f"{candidate} reports rotational=0"
        # device-mapper, LVM, md: the flag lives on the members, not the mapping
        return "unknown", f"{name} is a virtual device; check the underlying disks"


# ------------------------------------------------------------------ the probe

def probe_fsync(path, n=200):
    """Median and p95 fsync latency, which is what a COMMIT waits for.

    Written where the caller points, so run it on the filesystem holding
    pg_wal to get a number that means anything."""
    fn = os.path.join(path, f".pgtune-{os.getpid()}")
    buf = b"\0" * 8192
    lat = []
    fd = None
    try:
        fd = os.open(fn, os.O_CREAT | os.O_WRONLY, 0o600)
        os.write(fd, buf)
        os.fsync(fd)                                   # warm the file up
        for _ in range(n):
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, buf)
            t0 = time.perf_counter()
            os.fsync(fd)
            lat.append((time.perf_counter() - t0) * 1000)
    except OSError as e:
        return {"error": str(e)}
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(fn)
        except OSError:
            pass
    lat.sort()
    return {"median_ms": lat[len(lat) // 2], "p95_ms": lat[int(len(lat) * 0.95)]}


def probe_write(path, mb=256):
    """Rough sequential write throughput, including the final flush."""
    fn = os.path.join(path, f".pgtune-w-{os.getpid()}")
    chunk = b"\0" * MB
    fd = None
    try:
        fd = os.open(fn, os.O_CREAT | os.O_WRONLY, 0o600)
        t0 = time.perf_counter()
        for _ in range(mb):
            os.write(fd, chunk)
        os.fsync(fd)
        el = time.perf_counter() - t0
    except OSError as e:
        return {"error": str(e)}
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(fn)
        except OSError:
            pass
    return {"mb_per_s": mb / el if el else 0}


# ---------------------------------------------------------------- one setting

class Rec:
    """One recommended setting: its value as ALTER SYSTEM writes it and why.
    `kind` says how values compare (``bytes``, ``ms``, ``list``, else as
    numbers, or text when they are not); `restart`: a reload does not apply it."""

    def __init__(self, name, value, why, kind="int", restart=False, quote=False,
                 defer=False):
        self.name, self.value, self.why = name, value, why
        self.kind, self.restart, self.quote = kind, restart, quote
        # ALTER SYSTEM validates against parameters the server knows about, and
        # an extension's `foo.bar` GUCs do not exist until its library is
        # loaded. Setting one before the restart that loads it does not warn --
        # it fails with `unrecognized configuration parameter`. Deferred
        # statements are printed after the restart notice instead of inline.
        self.defer = defer

    def statement(self):
        if self.kind == "list":
            # each element quoted on its own: ALTER SYSTEM SET x = 'a,b' makes
            # ONE element named "a,b", and for shared_preload_libraries a
            # server that will not start ("could not access file
            # "a,b"")
            v = ", ".join(f"'{x.strip()}'" for x in self.value.split(",") if x.strip())
            return f"ALTER SYSTEM SET {self.name} = {v};"
        v = f"'{self.value}'" if self.quote or self.kind in ("bytes", "ms", "str") else self.value
        return f"ALTER SYSTEM SET {self.name} = {v};"

    def wanted(self):
        """The value, normalised as `Server.current` normalises the live one."""
        if self.kind == "bytes":
            return parse_bytes(self.value)
        if self.kind == "ms":
            m = re.match(r"^(\d+)\s*(us|ms|s|min|h|d)?$", self.value)
            return int(float(m.group(1)) * _TIME_UNITS.get(m.group(2) or "ms", 1)) if m else None
        return self.value


# ----------------------------------------------------------------- the server

class Server:
    """A running Postgres, as it was read: every setting, its version and
    data directory, and the sizes the recommendations are made from."""

    def __init__(self, settings, version_num=150000, version="", data_dir=None, ref_tables=None,
                 total_bytes=None, idmap_rels=None, idmap_indexes=()):
        # {name: {"setting", "unit", "context", "source"}}
        self.settings = settings
        self.version_num, self.version, self.data_dir = version_num, version, data_dir
        # {reference queue table: its reloptions}
        self.ref_tables = ref_tables or {}
        self.total_bytes = total_bytes
        # The identity map is the random-access working set that merge is
        # read-bound on, so shared_buffers is sized from its measured size
        # rather than from a fraction of RAM -- see Tuning.shared_buffers and
        # docs/performance-backlog.md §2.2. {table: bytes}, each the heap,
        # every index on it and any toast (pg_total_relation_size), which is
        # the whole of what has to stay resident.
        self.idmap_rels = idmap_rels or {}
        self.idmap_indexes = list(idmap_indexes)

    @classmethod
    def inspect(cls, db, idmap_table="idmap"):
        """The server the pipeline itself talks to -- `db` is the
        configuration's cache settings (``Config.caches``) -- so the current
        settings compared against are the ones that will actually apply.
        ``(server, None)`` or ``(None, why not)``."""
        try:
            conn = psycopg2.connect(**PostgresStorage.connection_settings(db or {}))
        except Exception as e:
            return None, f"could not connect ({str(e).strip().splitlines()[0]})"
        try:
            return cls.read(conn, idmap_table), None
        except Exception as e:
            return None, f"connected, but could not read pg_settings ({e})"
        finally:
            conn.close()

    @classmethod
    def read(cls, conn, idmap_table="idmap"):
        with conn.cursor() as cur:
            cur.execute("SELECT current_setting('server_version_num')::int")
            version_num = cur.fetchone()[0]
            cur.execute("SELECT version()")
            version = cur.fetchone()[0].split(" on ")[0]
            cur.execute("SELECT name, setting, unit, context, source FROM pg_settings")
            settings = {name: {"setting": setting, "unit": unit, "context": context, "source": source}
                        for name, setting, unit, context, source in cur.fetchall()}
            try:
                cur.execute("SELECT setting FROM pg_settings WHERE name = 'data_directory'")
                row = cur.fetchone()
                data_dir = row[0] if row else None
            except Exception:
                data_dir = None
            cur.execute("""SELECT relname, reloptions FROM pg_class
                           WHERE relname IN ('all_refs','done_refs')""")
            ref_tables = {r[0]: (r[1] or []) for r in cur.fetchall()}
            try:
                cur.execute("SELECT sum(pg_total_relation_size(oid)) FROM pg_class "
                            "WHERE relkind = 'r'")
                total_bytes = cur.fetchone()[0] or 0
            except Exception:
                total_bytes = None
            rels, indexes = {}, []
            try:
                cur.execute("""SELECT c.relname, pg_total_relation_size(c.oid)
                                 FROM pg_class c
                                WHERE c.oid IN (to_regclass(%s), to_regclass(%s))""",
                            (idmap_table, f"{idmap_table}_yuid"))
                rels = {r[0]: r[1] for r in cur.fetchall()}
                # read the index names rather than assuming them, so REINDEX and
                # pg_prewarm below name what actually exists
                cur.execute("""SELECT i.indexrelid::regclass::text
                                 FROM pg_index i
                                WHERE i.indrelid IN (to_regclass(%s), to_regclass(%s))
                                ORDER BY 1""",
                            (idmap_table, f"{idmap_table}_yuid"))
                indexes = [r[0] for r in cur.fetchall()]
            except Exception:
                pass
        return cls(settings, version_num, version, data_dir, ref_tables, total_bytes, rels, indexes)

    @property
    def idmap_bytes(self):
        return sum(self.idmap_rels.values())

    def setting(self, name):
        """The live value of `name` as pg_settings has it, or None."""
        return (self.settings.get(name) or {}).get("setting")

    def current(self, rec):
        """The live value of one setting: ``(normalised for comparison, as
        text)``, both None for one the server does not have."""
        s = self.settings.get(rec.name)
        if s is None:
            return None, None
        raw, unit = s["setting"], s["unit"]
        if rec.kind == "bytes" and unit in _MEM_UNITS:
            n = int(raw) * _MEM_UNITS[unit]
            return n, pg_bytes(n)
        if rec.kind == "ms" and unit in _TIME_UNITS:
            n = int(float(raw) * _TIME_UNITS[unit])
            return n, f"{raw}{unit}"
        return raw, raw

    def has(self, rec):
        """Whether the setting is already as recommended."""
        cur, _text = self.current(rec)
        want = rec.wanted()
        if cur is None:
            return False
        try:
            # the server says 1 for a random_page_cost of 1.0
            return float(cur) == float(want)
        except (TypeError, ValueError):
            return str(cur) == str(want)


# ------------------------------------------------------------ recommendations

class Tuning:
    """The settings recommended for `workers` worker processes on a
    `machine`, against the `server` as it is set now. Without a server
    (None; `why` says why it was not read) they are sized from the machine
    alone and nothing counts as already set."""

    def __init__(self, machine, server=None, why=None, workers=24, idmap_table="idmap"):
        self.machine, self.server, self.why = machine, server, why
        self.workers, self.idmap_table = workers, idmap_table

    @classmethod
    def measure(cls, db, workers, idmap_table="idmap", no_db=False, unreadable=None):
        """Measure the machine and, unless `no_db`, read the server the
        pipeline's cache settings `db` point at. `unreadable` says why there
        are no settings, for a configuration that could not be loaded."""
        if no_db or db is None:
            server, why = None, "skipped (--no-db)" if no_db else (unreadable or "no configuration")
        else:
            server, why = Server.inspect(db, idmap_table)
        data_dir = server.data_dir if server else None
        machine = Machine.detect(data_dir if data_dir and os.path.isdir(data_dir) else os.getcwd())
        return cls(machine, server, why, workers, idmap_table)

    # --- the recommendations, a method per group ---------------------------

    def groups(self):
        """``[(title, [Rec])]``. Needs a memory figure."""
        return [("Connections", self.connections()),
                ("Memory", self.memory()),
                ("WAL and checkpoints", self.wal()),
                ("Planner and storage", self.planner()),
                ("Parallelism", self.parallelism()),
                ("Autovacuum", self.autovacuum()),
                ("Observability", self.observability())]

    @property
    def version_num(self):
        return self.server.version_num if self.server else 150000

    def connections_per_worker(self):
        """``(connections, why)``. 2 from PoolManager (read/write, and one for
        server-side cursors) plus 1 for the identity map. The reference
        queues take a fourth only when they need `synchronous_commit = off`
        as a session setting -- if the server already defaults to off they
        share the idmap's connection."""
        sync = self.server.setting("synchronous_commit") if self.server else None
        if sync == "off":
            return 3, ("the reference queues share the idmap's connection because the "
                       "server already defaults to synchronous_commit off")
        return 4, ("the reference queues take a fourth for synchronous_commit = off"
                   + (" (server default not read; assuming they need it)"
                      if sync is None else f" (server default is '{sync}')"))

    def max_connections(self):
        return max(100, round_to(self.workers * self.connections_per_worker()[0] + 20, 25))

    def connections(self):
        """A correctness requirement, not a knob."""
        per_worker, shared = self.connections_per_worker()
        return [Rec("max_connections", str(self.max_connections()),
                    f"{self.workers} workers x {per_worker} connections each: 2 from "
                    f"PoolManager (read/write, and one for server-side cursors), 1 for "
                    f"the identity map, and {shared}. Plus headroom for psql, "
                    f"monitoring and autovacuum. Sized for --workers {self.workers}: a "
                    f"build started with more workers than this was sized for dies "
                    f"partway through, so re-run this before changing the worker "
                    f"count, not after", restart=True)]

    def memory(self):
        """Sized from RAM, and shared_buffers from the measured idmap."""
        ram, max_conn = self.machine.ram, self.max_connections()
        shared_buffers, sb_why = self.shared_buffers()
        return [
            Rec("shared_buffers", pg_bytes(shared_buffers), sb_why,
                kind="bytes", restart=True),
            Rec("effective_cache_size", pg_bytes(floor_gb(ram * 3 // 4)),
                "planner hint, not an allocation: what the OS page cache plus "
                "shared_buffers can hold", kind="bytes"),
            Rec("work_mem", pg_bytes(clamp(ram // 32 // max_conn, 8 * MB, 128 * MB)),
                "per sort/hash node per connection, so it multiplies by "
                f"max_connections ({max_conn}); this workload is point lookups and "
                "filtered scans, which need little", kind="bytes"),
            Rec("maintenance_work_mem", pg_bytes(floor_gb(clamp(ram // 64, 256 * MB, 4 * GB))),
                "VACUUM and CREATE INDEX on tables of this size take repeated "
                "passes at the 64MB default", kind="bytes"),
            Rec("autovacuum_work_mem", pg_bytes(floor_gb(clamp(ram // 128, 256 * MB, GB))),
                "separate from maintenance_work_mem so N autovacuum workers cannot "
                "each take the larger figure", kind="bytes"),
        ]

    def shared_buffers(self):
        """shared_buffers, sized from the measured idmap rather than a fraction.

        The usual advice is 25% of RAM, and for this pipeline that was measured
        wrong. Merge -- the longest phase -- is read-bound on the identity map:
        with shared_buffers at 25% the idmap was marginally *larger* than the
        pool, and merge ran at 12.2% iowait with 58.9% of its active statements
        in `IO/DataFileRead` while 35 GB of the machine sat unused. Reconcile,
        which the earlier round of tuning measured, does not look like this at
        all -- it is latency-bound at 1.5% iowait, which is why 25% survived as
        long as it did (docs/performance-backlog.md §2.1 vs §2.2).

        So: 1.75x the idmap's total size. The headroom is not slack. Merge
        streams the whole of `ils_record_cache` through a cursor while writing
        two more caches, and that eviction pressure is what pushes the idmap's
        random-access pages out. Postgres uses a small ring buffer for
        sequential scans of large tables, so the extra pool is not consumed by
        that streaming -- it is claimed preferentially by exactly the random
        probes that were stalling.

        Bounded below by the old 25% (never recommend *less* than the generic
        answer) and above by half of RAM. Half is higher than the 40% usually
        given, deliberately: the standard warning is about double-buffering
        against the OS page cache, and §2.2's measurement is that the page cache
        is being thrashed by the record-cache streaming anyway, so the memory
        does more good held where the ring buffer cannot evict it. It is a bound
        rather than a target -- it binds only when the idmap is large relative to
        the machine. Returns (bytes, why).
        """
        ram = self.machine.ram
        ceiling = floor_gb(min(ram // 2, 64 * GB))
        floor_ = min(max(128 * MB, floor_gb(ram // 4)), ceiling)
        idmap_bytes = self.server.idmap_bytes if self.server else 0

        if not idmap_bytes:
            return floor_, (
                "25% of RAM -- a FLOOR, not the sized answer. This workload is "
                "read-bound on the identity map and 25% was measured too small on "
                "the build box (performance-backlog.md §2.2), but the idmap could "
                "not be measured here, so there is nothing to size against. Re-run "
                "against the built database before trusting this number. An LMDB "
                "read tier in front of postgres was measured slower than simply "
                "sizing this (docs/idmap-migration.md)")

        target = round_to(idmap_bytes * 7 // 4, GB)
        value = clamp(target, floor_, ceiling)
        rels = ", ".join(sorted(self.server.idmap_rels))
        why = (f"1.75x the measured idmap ({idmap_bytes / GB:.1f} GB of heap and "
               f"indexes across {rels}), NOT the usual 25% of RAM "
               f"({pg_bytes(floor_gb(ram // 4))}). Merge is read-bound on the "
               f"idmap: at 25% it ran at 12.2% iowait with 58.9% of active "
               f"statements in IO/DataFileRead, while a third of the machine sat "
               f"free (performance-backlog.md §2.2). The headroom absorbs merge "
               f"streaming the record caches past it; postgres rings-buffers those "
               f"sequential scans, so the extra pool goes to the random probes that "
               f"were stalling. An LMDB read tier in front of postgres was measured "
               f"slower than simply sizing this (docs/idmap-migration.md)")
        if value == ceiling and target > ceiling:
            why += (f". CAPPED at half of RAM -- the idmap wants "
                    f"{pg_bytes(target)}, which this machine cannot give it "
                    f"without starving the page cache; merge will stay read-bound")
        return value, why

    def wal(self):
        """Durability is worth little here."""
        vnum = self.version_num
        # whole GBs: the memory Linux reports changes a little with the kernel
        max_wal = clamp(floor_gb(self.machine.ram // 4), 4 * GB, 32 * GB)
        return [
            Rec("synchronous_commit", "off",
                "COMMIT stops waiting for the WAL flush. Everything reconcile and "
                "merge write is reconstructible; a crash loses ~0.6s of commits. "
                "See the note about lux identify below", quote=True),
            Rec("max_wal_size", pg_bytes(max_wal),
                "the 1GB default forces constant checkpoints under a build's write "
                "rate", kind="bytes"),
            Rec("min_wal_size", pg_bytes(floor_gb(clamp(max_wal // 16, GB, 4 * GB))),
                "keep recycled segments rather than creating and deleting them",
                kind="bytes"),
            Rec("checkpoint_timeout", "30min",
                "fewer, larger checkpoints; full-page writes after a checkpoint are "
                "a big share of WAL volume", kind="ms", quote=True),
            Rec("checkpoint_completion_target", "0.9",
                "spread the checkpoint's writes over the interval instead of "
                "spiking"),
            Rec("wal_buffers", "64MB",
                f"the -1 default caps at 16MB, which is small for {self.workers} writers",
                kind="bytes"),
            Rec("wal_compression", "zstd" if vnum >= 150000 else "on",
                "trades CPU for WAL volume; these documents compress well"
                + (" (zstd needs PG15+)" if vnum >= 150000 else ""), quote=True),
        ]

    def planner(self):
        """What the storage makes of a random read."""
        kind = self.machine.storage
        io = {"nvme": ("1.0", 300), "ssd": ("1.1", 200),
              "rotational": ("4.0", 2), "unknown": ("1.1", 200)}[kind]
        planner = [
            Rec("random_page_cost", io[0],
                f"storage looks like {kind} ({self.machine.storage_why}); the 4.0 "
                "default describes a disk that has to seek"),
            Rec("effective_io_concurrency", str(io[1]),
                "how many concurrent reads the storage can absorb"),
        ]
        if self.version_num >= 130000:
            planner.append(Rec("maintenance_io_concurrency", str(io[1]),
                               "same, for VACUUM and friends"))
        return planner

    def parallelism(self):
        """Less is more with N worker processes."""
        cpus = self.machine.cpus
        return [
            Rec("max_parallel_workers_per_gather", "0",
                f"DURING A BUILD: {self.workers} worker processes already saturate "
                f"{cpus} vCPUs, and per-query parallelism on top oversubscribes "
                "them. Raise it for ad-hoc analysis afterwards"),
            Rec("max_worker_processes", str(cpus),
                "the pool the ones below are drawn from", restart=True),
            Rec("max_parallel_workers", str(max(2, cpus // 2)),
                "available to parallel query when you do enable it"),
            Rec("max_parallel_maintenance_workers", str(clamp(cpus // 4, 2, 4)),
                "parallel index builds during VACUUM; PooledCache._maintenance "
                "already asks for 4"),
        ]

    def autovacuum(self):
        """The reference queues live and die on this."""
        return [
            Rec("autovacuum_max_workers", str(clamp(self.machine.cpus // 4, 3, 8)),
                "many tables churning at once", restart=True),
            Rec("autovacuum_naptime", "10s",
                "the reference queue is insert-then-delete, so it accumulates dead "
                "tuples in seconds, not minutes; a claim on a bloated queue was "
                "measured at 1.1ms against 0.1ms vacuumed", kind="ms", quote=True),
            Rec("autovacuum_vacuum_cost_delay", "0",
                "do not throttle: there is IO budget, and falling behind on the "
                "reference queue costs far more than the vacuum does", kind="ms",
                quote=True),
        ]

    def observability(self):
        """The open questions in the backlog need these."""
        # if the library is loaded its GUCs are in pg_settings; if it is not, they
        # do not exist and ALTER SYSTEM rejects them. With no server to ask, assume
        # the worse case -- deferring a statement that would have worked costs a
        # line of output, running one that cannot work costs an error.
        pgss_live = bool(self.server) and "pg_stat_statements.track" in self.server.settings
        obs = [
            Rec("pg_stat_statements.track", "all",
                "so the roll-up sees statements inside functions too", quote=True,
                defer=not pgss_live),
            Rec("pg_stat_statements.max", "10000",
                "this build issues a lot of distinct statement shapes; note this "
                "one is set at server start, so it needs its own restart to take "
                "effect -- the default 5000 is survivable if you would rather not",
                restart=True, defer=not pgss_live),
            Rec("track_io_timing", "on",
                "turns pg_stat_statements into something that can answer 'is this "
                "waiting on IO or on CPU' -- the open question in "
                "docs/performance-backlog.md", quote=True),
            Rec("log_lock_waits", "on",
                "one line per lock wait over deadlock_timeout; the batched writes "
                "and the reference queue both depend on locks staying brief",
                quote=True),
            Rec("log_autovacuum_min_duration", "0",
                "every autovacuum, so you can see whether it keeps up with the "
                "reference queue", kind="ms", quote=True),
        ]
        # shared_preload_libraries has to be appended to, never replaced
        cur = (self.server.setting("shared_preload_libraries") if self.server else None) or ""
        libs = [x.strip() for x in cur.split(",") if x.strip()]
        if "pg_stat_statements" not in libs:
            libs.append("pg_stat_statements")
            obs.insert(0, Rec("shared_preload_libraries", ",".join(libs),
                              "appended to what is already loaded -- replacing this "
                              "list would silently unload the rest", kind="list",
                              restart=True))
        return obs

    # --- against the server --------------------------------------------------

    def is_current(self, rec):
        """``(already set as recommended, the current value as text or None)``.
        Never current without a server to compare against."""
        if not self.server:
            return False, None
        return self.server.has(rec), self.server.current(rec)[1]

    def pending(self):
        """The settings the server does not have as recommended:
        ``[(name, current text, recommended as ALTER SYSTEM writes it), ...]``,
        in `report`'s order (pg_stat_statements' deferred ones included).
        Needs a server and a memory figure; ``None`` without them."""
        if self.server is None or not self.machine.ram:
            return None
        out = []
        for _title, recs in self.groups():
            for rec in recs:
                same, cur_txt = self.is_current(rec)
                if not same:
                    out.append((rec.name, cur_txt, rec.value))
        return out

    def plan(self, everything=False):
        """The `Plan` of what to change; `everything` keeps the settings
        already as recommended too."""
        plan = Plan()
        for title, recs in self.groups():
            rows = []
            for rec in recs:
                same, cur_txt = self.is_current(rec)
                if same and not everything:
                    continue
                if rec.defer:
                    plan.deferred.append(rec)
                    continue
                rows.append((rec, cur_txt, same))
                if rec.restart and not same:
                    plan.restart_needed.append(rec.name)
            if rows:
                plan.groups.append((title, rows))
        return plan

    def report(self, everything=False, measure_io=False, io_path=None):
        """What to change, as ``(lines, status)``: status 1 when nothing
        could be sized (no memory figure). `measure_io` probes `io_path`
        (default: the data directory, else the cwd)."""
        report = Report(self, everything)
        return report.lines, report.write(measure_io, io_path)

    def scripts(self, everything=False):
        """The report's SQL as `SqlScripts`."""
        return SqlScripts(self, everything)

    # --- the pipeline's own database ----------------------------------------

    def assumed_idmap_indexes(self):
        """The indexes a postgres idmap is created with,
        for when pg_index could not be read (``--no-db``): the two primary keys
        and the names in `storage.idmap.postgres.IdMap.INDEXES`, read from it so the
        two cannot drift apart (``{table}_yuid_uri_idx``, not the yuid-only
        ``{table}_yuid_idx`` the schema stopped creating)."""
        table = self.idmap_table
        from lux_pipeline.storage.idmap.postgres import IdMap
        made = re.findall(r"INDEX IF NOT EXISTS (\S+)",
                          IdMap.INDEXES.format(idmap=table, yuids=f"{table}_yuid"))
        return [f"{table}_pkey", f"{table}_yuid_pkey", *made]

    def database_sql(self):
        """The statements for the pipeline's own database, as lines (comments
        and SQL only, so they run as a script): the reference queues'
        storage, the idmap's REINDEX and prewarm."""
        from lux_pipeline.storage.idmap.postgres import REF_STORAGE
        srv = self.server
        ref = srv.ref_tables if srv else {}
        lines = []
        out = lines.append
        need = [t for t, opts in ref.items()
                if not any(o.startswith("autovacuum_vacuum_scale_factor") for o in opts)]
        if srv and not ref:
            out("\n-- all_refs / done_refs do not exist yet; they are created with the")
            out("-- right storage parameters (see REF_STORAGE in")
            out("-- lux_pipeline/storage/idmap/postgres.py). Nothing to do.")
        elif need or not srv:
            out("\n-- The reference queues are work queues, not tables: every claim")
            out("-- deletes a row, so they bloat in seconds and the claim is a LIMIT")
            out("-- scan that walks the corpse pile. REF_STORAGE applies these at")
            out("-- CREATE; tables that already exist need this once.")
            for t in (need or ["all_refs", "done_refs"]):
                for line in f"ALTER TABLE {t} SET ({REF_STORAGE});".splitlines():
                    out(line)
        else:
            out("\n-- all_refs / done_refs already carry their storage parameters.")

        tbl = self.idmap_table
        live_idx = srv.idmap_indexes if srv else []
        # connected and pg_class had nothing for it -- as opposed to --no-db, where
        # we simply could not look
        missing = bool(srv) and not srv.idmap_rels
        idx = live_idx or self.assumed_idmap_indexes()
        out("\n-- Merge is read-bound on the identity map, and these are cheaper")
        out("-- than the shared_buffers increase above (performance-backlog.md")
        out("-- §2.2 gives them in this order because that is the order of cost).")

        out("\n-- 1. REINDEX. Free, and the indexes are bloated: identify used to")
        out("--    rewrite ~45M rows to the values they already held, one dead")
        out("--    tuple each (§3.10 -- fixed, but the bloat it left is still")
        out("--    on disk, and VACUUM never shrinks an index).")
        if missing:
            out(f"--    {tbl} does not exist yet; nothing to reindex.")
        else:
            out(f"REINDEX (VERBOSE) TABLE CONCURRENTLY {tbl};")
            out(f"REINDEX (VERBOSE) TABLE CONCURRENTLY {tbl}_yuid;")
            out("--    CONCURRENTLY needs PG12+ and is slower; drop it if the")
            out("--    build is stopped, which is the usual case for this.")

        out("\n-- 2. Prewarm. Do this at the START OF MERGE, not only after a")
        out("--    restart: merge streams ils_record_cache through a cursor while")
        out("--    writing two more caches, and that evicts the idmap's")
        out("--    random-access pages as the phase runs (§2.2).")
        out("CREATE EXTENSION IF NOT EXISTS pg_prewarm;")
        out("CREATE EXTENSION IF NOT EXISTS pg_stat_statements;")
        if missing:
            out(f"--    {tbl} does not exist yet; nothing to prewarm.")
        else:
            targets = [f"pg_prewarm('{n}')" for n in idx] + [f"pg_prewarm('{tbl}')"]
            out("SELECT " + ",\n       ".join(targets) + ";")
            if not live_idx:
                out(f"--    (index names assumed -- {tbl} was not read from")
                out("--     pg_index; check pg_indexes if any of these error)")
        out("--    Verify it took: shared_buffers is only worth raising if")
        out("--    IO/DataFileRead falls. Sample pg_stat_activity mid-merge.")
        return lines


# --------------------------------------------------------------------- output

class Plan:
    """What to change. `groups` is ``[(title, [(rec, current text, already
    set)])]`` without the empty ones; `deferred` the recommendations that can
    only be set after the restart that loads their library (printing them in
    the first block would put a statement that cannot succeed in a block
    meant to be run top to bottom); `restart_needed` the names a reload does
    not apply."""

    def __init__(self):
        self.groups, self.deferred, self.restart_needed = [], [], []


def _wrap(text, width):
    out, line = [], ""
    for word in text.split():
        if len(line) + len(word) + 1 > width:
            out.append(line)
            line = word
        else:
            line = f"{line} {word}".strip()
    if line:
        out.append(line)
    return out


def _explain(out, rec, cur_txt=None, same=False):
    for chunk in _wrap(rec.why, 74):
        out(f"-- {chunk}")
    if cur_txt is not None:
        out(f"--   currently: {cur_txt}" + ("   (already correct)" if same else ""))


NOT_RECOMMENDED = """
  full_page_writes = off
      Only safe on storage that guarantees atomic 8kB writes. A torn page
      after a crash is silent corruption, and the WAL saving is not worth it.

  idle_in_transaction_session_timeout, statement_timeout
      A build holds server-side cursors open for the whole of a source --
      over an hour for ILS. Either of these would kill merge and reconcile
      mid-phase. Leave them at 0 for the pipeline's role.

  commit_delay / commit_siblings
      They group WAL flushes that backends are waiting on. With
      synchronous_commit = off nobody is waiting, so they do nothing. Worth
      setting only if you turn synchronous commit back on.

  synchronous_commit = off, around lux identify
      That phase writes identity, and unlike the others it is not resumable
      after a crash -- it is deterministic from the assertion files, so the
      fix is to re-run it from the start. If you would rather not carry that,
      SET synchronous_commit = on for its session.
"""


class Report:
    """`lux pg-tune`'s output, a section per method, collected in `lines`."""

    def __init__(self, tuning, everything=False):
        self.tuning, self.everything = tuning, everything
        self.lines = []

    @property
    def data_dir(self):
        return self.tuning.server.data_dir if self.tuning.server else None

    def write(self, measure_io=False, io_path=None):
        """Every section; the exit status."""
        out = self.lines.append
        self.found()
        if not self.tuning.machine.ram:
            out("\nCannot size anything without a memory figure. Stopping.")
            return 1
        if measure_io:
            self.probe(io_path)
        out("")
        self.server()
        plan = self.tuning.plan(self.everything)
        self.settings(plan)
        if plan.deferred:
            self.after_restart(plan)
        self.not_alter_system()
        self.not_recommended()
        return 0

    def found(self):
        """The machine."""
        out = self.lines.append
        out("=" * 78)
        out("machine")
        out("=" * 78)
        m, data_dir = self.tuning.machine, self.data_dir
        out(f"  platform     {platform.platform()}")
        out(f"  cpus         {m.cpus} logical"
              + (f", {m.physical} physical" if m.physical else "")
              + (f"  (capped by {m.cpus_limited_by})" if m.cpus_limited_by else ""))
        out(f"  memory       {m.ram / GB:.1f} GB"
              + (f"  (capped by {m.ram_limited_by})" if m.ram_limited_by else "")
              if m.ram else "  memory       unknown")
        out(f"  storage      {m.storage} -- {m.storage_why}")
        if data_dir:
            out(f"  data dir     {data_dir}")

    def probe(self, io_path=None):
        """The fsync and write figures of the storage."""
        out = self.lines.append
        data_dir = self.data_dir
        path = io_path or (data_dir if data_dir and os.access(data_dir, os.W_OK)
                           else os.getcwd())
        out(f"\n  probing {path} ...")
        f = probe_fsync(path)
        w = probe_write(path)
        if "error" in f:
            out(f"  fsync        could not measure: {f['error']}")
        else:
            out(f"  fsync        {f['median_ms']:.3f} ms median, "
                f"{f['p95_ms']:.3f} ms p95")
            if f["median_ms"] > 0.5:
                out(f"               ...slow enough that a COMMIT per write "
                    f"would serialise {self.tuning.workers} workers behind "
                    f"WALWriteLock. synchronous_commit = off matters here.")
        if "error" not in w:
            out(f"  seq write    {w['mb_per_s']:,.0f} MB/s")
        if sys.platform == "darwin":
            out("               (macOS fsync() does not flush the drive "
                "cache; the real number is worse)")
        if path != data_dir:
            out("               (not the data directory -- run with "
                "--io-path pointing at the pg_wal filesystem for a figure "
                "that means something)")

    def server(self):
        """The server, or why there is none."""
        out = self.lines.append
        server = self.tuning.server
        if server:
            out(f"server       {server.version}")
            if server.total_bytes:
                out(f"             {server.total_bytes / GB:.1f} GB in ordinary tables")
        else:
            out(f"server       not inspected: {self.tuning.why}")
            out("             values below are sized from the machine only, and "
                "every setting is printed")
            out("             because there is nothing to compare against. "
                "Version-dependent choices")
            out("             (wal_compression, maintenance_io_concurrency) "
                "assume PG15 or later.")

    def settings(self, plan):
        """The ALTER SYSTEM statements, by group."""
        out = self.lines.append
        printed = 0
        for title, rows in plan.groups:
            out(f"\n{'-' * 78}\n-- {title}\n{'-' * 78}")
            for rec, cur_txt, same in rows:
                _explain(out, rec, cur_txt, same)
                out(rec.statement())
                printed += 1
            out("")

        if printed == 0 and not plan.deferred:
            out("\nNothing to change -- every setting already matches.\n")
        elif printed:
            out(f"{'-' * 78}")
            out("SELECT pg_reload_conf();")
            if plan.restart_needed:
                out("\n-- These need a full restart, not a reload:")
                for n in plan.restart_needed:
                    out(f"--   {n}")
                out("-- pg_ctl restart, or systemctl restart postgresql")

    def after_restart(self, plan):
        """The settings that exist only once their library is loaded."""
        out = self.lines.append
        out(f"\n{'-' * 78}")
        out("-- AFTER that restart, not before")
        out(f"{'-' * 78}")
        out("-- These belong to pg_stat_statements, and its parameters do not")
        out("-- exist until shared_preload_libraries has loaded the library.")
        out("-- Run before the restart, ALTER SYSTEM rejects them outright:")
        out("--   ERROR: unrecognized configuration parameter")
        out("--     \"pg_stat_statements.track\"")
        for rec in plan.deferred:
            out("")
            _explain(out, rec)
            out(rec.statement())
        out("\nSELECT pg_reload_conf();")

    def not_alter_system(self):
        """The database's own statements, and Linux's huge pages."""
        out = self.lines.append
        out(f"\n{'=' * 78}")
        out("not ALTER SYSTEM -- run these too")
        out("=" * 78)
        self.lines += self.tuning.database_sql()
        if sys.platform == "linux":
            # sized from the shared_buffers actually recommended above, which is
            # no longer 25% of RAM -- getting this wrong leaves postgres unable to
            # take the huge pages and silently falling back
            sb, _ = self.tuning.shared_buffers()
            pages = int(sb * 1.1) // (2 * MB)
            out("\n-- Huge pages cut the page-table overhead of a large "
                "shared_buffers across")
            out(f"-- {os.cpu_count()}+ backends. As root, then restart postgres:")
            out(f"--   sysctl -w vm.nr_hugepages={pages}   "
                "(and add it to /etc/sysctl.conf)")
            out("--   ALTER SYSTEM SET huge_pages = 'try';")

    def not_recommended(self):
        out = self.lines.append
        out(f"\n{'=' * 78}")
        out("deliberately NOT recommended")
        out("=" * 78)
        out(NOT_RECOMMENDED)


# ---------------------------------------------------------------- --sql files

SETTINGS_SQL = "pg-tune-1-settings.sql"
AFTER_RESTART_SQL = "pg-tune-2-after-restart.sql"
DATABASE_SQL = "pg-tune-3-database.sql"
POSTGRES_APP_PSQL = "/Applications/Postgres.app/Contents/Versions/latest/bin/psql"


def _psql():
    """psql on a Mac: Postgres.app's when there is none on the PATH."""
    if shutil.which("psql") or not os.path.exists(POSTGRES_APP_PSQL):
        return "psql"
    return POSTGRES_APP_PSQL


class SqlScripts:
    """The report's SQL as scripts that run top to bottom (comments and
    statements only): `texts` is ``{file name: text}``. The server settings
    (none when nothing differs), the settings that exist only after the
    restart, and the statements for the pipeline's database."""

    NAMES = (SETTINGS_SQL, AFTER_RESTART_SQL, DATABASE_SQL)

    def __init__(self, tuning, everything=False):
        self.tuning = tuning
        self.plan = tuning.plan(everything)
        self.head = (f"-- lux pg-tune {datetime.date.today().isoformat()}, sized for "
                     f"--workers {tuning.workers}")
        self.texts = {}
        if self.plan.groups:
            self.texts[SETTINGS_SQL] = self._settings()
        if self.plan.deferred:
            self.texts[AFTER_RESTART_SQL] = self._after_restart()
        self.texts[DATABASE_SQL] = self._text(["-- In the pipeline's own database.",
                                               *tuning.database_sql()])

    def _text(self, lines):
        return "\n".join([self.head, *lines]) + "\n"

    def _settings(self):
        lines = ["-- The server settings: ALTER SYSTEM, run as a superuser in any database."]
        out = lines.append
        for title, rows in self.plan.groups:
            out("")
            out(f"-- {title}")
            for rec, cur_txt, same in rows:
                _explain(out, rec, cur_txt, same)
                out(rec.statement())
        out("")
        out("SELECT pg_reload_conf();")
        if self.plan.restart_needed:
            out("-- These need a full restart, not a reload: " + ", ".join(self.plan.restart_needed))
        return self._text(lines)

    def _after_restart(self):
        lines = ["-- AFTER the restart: these belong to pg_stat_statements, whose",
                 "-- parameters do not exist until shared_preload_libraries has loaded it."]
        for rec in self.plan.deferred:
            lines.append("")
            _explain(lines.append, rec)
            lines.append(rec.statement())
        lines += ["", "SELECT pg_reload_conf();"]
        return self._text(lines)

    def write(self, directory):
        """Write them into `directory` (made if missing), replacing the
        files of an earlier run, including one this run has nothing for.
        ``{file name: path}``."""
        os.makedirs(directory, exist_ok=True)
        paths = {}
        for name in self.NAMES:
            path = os.path.join(directory, name)
            if name in self.texts:
                with open(path, "w") as fh:
                    fh.write(self.texts[name])
                paths[name] = path
            elif os.path.exists(path):
                os.remove(path)
        return paths

    def instructions(self, paths, db, platform_name=None):
        """How to run the files `write` wrote, in order, as lines: psql
        commands for this machine (Postgres.app's psql on a Mac without one on
        the PATH; ``sudo -u postgres`` for a local server on Linux), the
        restart, and pgAdmin's one-statement-at-a-time rule."""
        plat = platform_name or sys.platform
        db = db or {}
        server, restart_needed = self.tuning.server, self.plan.restart_needed
        dbname = db.get("dbname") or os.getenv("USER") or "postgres"
        remote = bool(db.get("host"))
        psql = _psql() if plat == "darwin" else "psql"
        conn = ""
        if remote:
            conn = f" -h {shlex.quote(str(db['host']))} -p {db.get('port') or 5432}"
            conn += f" -U {shlex.quote(db['user'])}" if db.get("user") else ""

        def run(database, path):
            q = shlex.quote(path)
            if plat == "linux" and not remote:
                # as the postgres superuser, the file read by the shell (whose
                # user can read it) rather than by psql
                return f"sudo -u postgres psql -v ON_ERROR_STOP=1 -d {database} < {q}"
            return f"{psql}{conn} -v ON_ERROR_STOP=1 -d {database} -f {q}"

        def show(database, sql):
            if plat == "linux" and not remote:
                return f"sudo -u postgres psql -d {database} -c {shlex.quote(sql)}"
            return f"{psql}{conn} -d {database} -c {shlex.quote(sql)}"

        out = ["", "=" * 78, "the SQL files -- run them in this order", "=" * 78]
        step = 0
        if SETTINGS_SQL in paths:
            step += 1
            out += [f"  {step}. The server settings, as a superuser (ALTER SYSTEM is server-wide,",
                    "     so any database will do):",
                    f"       {run('postgres', paths[SETTINGS_SQL])}"]
            if remote:
                out.append("     (-U must be a superuser there)")
        if restart_needed:
            step += 1
            out += [f"  {step}. Restart Postgres; a reload does not apply "
                    f"{', '.join(restart_needed[:3])}{' ...' if len(restart_needed) > 3 else ''}:"]
            if plat == "darwin":
                out.append("       Postgres.app: Stop, then Start, in its window")
            elif plat == "linux":
                out.append("       sudo systemctl restart postgresql")
            else:
                out.append("       pg_ctl restart -D <data directory>")
            where = (server.data_dir if server else None) or "the data directory"
            out += ["     If it does not start, its log says which setting; they are in",
                    f"     {where}/postgresql.auto.conf -- fix or delete that line, then start it."]
        if AFTER_RESTART_SQL in paths:
            step += 1
            out += [f"  {step}. pg_stat_statements' settings, once the restart has loaded it:",
                    f"       {show('postgres', 'SHOW shared_preload_libraries;')}"]
            if plat == "darwin":
                out += ["     It should list pg_stat_statements. If it shows only auth_permission_dialog,",
                        "     Postgres.app's own startup setting won; skip this step."]
            else:
                out.append("     It should list pg_stat_statements; if not, skip this step.")
            out.append(f"       {run('postgres', paths[AFTER_RESTART_SQL])}")
        if DATABASE_SQL in paths:
            step += 1
            out += [f"  {step}. In the pipeline's database ({dbname}): the reference queues' storage,",
                    "     the idmap's REINDEX and prewarm. The REINDEX takes a while on a large",
                    "     idmap; run it with no build going:",
                    f"       {run(dbname, paths[DATABASE_SQL])}"]
        out += ["  Then run lux pg-tune again: it should have nothing to change.",
                "",
                "  In pgAdmin instead: open each file in the Query Tool, connected as a superuser",
                "  to the database named above, and run its statements ONE AT A TIME (select one,",
                "  then Execute / F5). Run together they are one transaction, which ALTER SYSTEM",
                "  and REINDEX CONCURRENTLY refuse to run inside."]
        return out
