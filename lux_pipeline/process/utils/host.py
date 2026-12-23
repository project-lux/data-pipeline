"""The machine a run is on: what it has (`Machine`) and how busy its cpus
were (`HostCpu`).

`Machine` is what may be used, so a container's cgroup limit caps its cpus
and memory. `HostCpu`'s ``cpus`` is every cpu of the host, limit or not: its
counters are the whole host's. The two are not interchangeable.
"""

import os
import re
import subprocess
import sys
import time

PROC = "/proc"


class Machine:
    """What this machine has, for sizing something to it: `cpus` (logical)
    and `physical` cores, `ram` in bytes (None when it could not be read),
    with what capped each (a container's cgroup), and the `storage` that
    holds a path (``nvme``, ``ssd``, ``rotational``, ``unknown``) with
    `storage_why`."""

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

    @classmethod
    def _detect_cpus(cls):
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
                q = cls._cgroup_limit("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
                p = cls._cgroup_limit("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
                if q and p:
                    quota = q / p
            if quota and quota < logical:
                limited_by = "cgroup"
                logical = max(1, int(quota))
        elif sys.platform == "darwin":
            physical = cls._sysctl_int("hw.physicalcpu")
            logical = cls._sysctl_int("hw.logicalcpu") or logical

        return logical, physical, limited_by

    @classmethod
    def _detect_ram(cls):
        """``(bytes or None, what capped them or None)``."""
        total = None
        limited_by = None
        if sys.platform == "linux":
            try:
                with open("/proc/meminfo") as fh:
                    for line in fh:
                        if line.startswith("MemTotal:"):
                            total = int(line.split()[1]) * 1024
                            break
            except OSError:
                pass
            cg = cls._cgroup_limit("/sys/fs/cgroup/memory.max",
                                   "/sys/fs/cgroup/memory/memory.limit_in_bytes")
            if cg and total and cg < total:
                total, limited_by = cg, "cgroup"
        elif sys.platform == "darwin":
            total = cls._sysctl_int("hw.memsize")
        if total is None:
            try:
                total = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
            except (ValueError, OSError):
                pass
        return total, limited_by

    @staticmethod
    def _detect_storage(path):
        """``(kind, why)``: rotational or solid state (`lux pg-tune`'s
        random_page_cost and io_concurrency)."""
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

    @staticmethod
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

    @staticmethod
    def _sysctl_int(name):
        try:
            out = subprocess.run(["sysctl", "-n", name], capture_output=True,
                                 text=True, timeout=5)
            return int(out.stdout.strip())
        except Exception:
            return None


class HostCpu:
    """A reading of the machine-wide cpu counters at one time (`at`, epoch
    seconds): postgres's (`postgres`), and the host's busy / iowait split
    (`host`).

    `time.process_time()`, which `PhaseTimer` reports, is the CPU of the worker's
    own Python process. The queries it sends are executed by postgres backends,
    separate processes whose CPU it never sees, and a phase waiting on postgres
    looks idle from inside the worker. These counters, read at a phase's start
    and at every snapshot, let a report say what postgres and the machine as a
    whole did over the same window.

    The readings are absolute and only ever increase, they are not rates: every
    slice of a phase reads the same machine, so a report takes the earliest
    reading of the phase and the latest (`window`), and subtracts (`since`) --
    adding up per-slice differences would count postgres once per slice.

    * ``postgres``: CPU seconds (user + system) of every process called
      ``postgres``, plus the postmaster's reaped-children time (``cutime`` /
      ``cstime``), so a backend that has exited still counts. Only postgres on
      this machine: with the database on another host this is None (or another,
      unrelated local cluster's -- the report cannot tell).
    * ``host``: seconds of CPU time across all cpus from ``/proc/stat``, by
      state: ``busy`` (user, nice, system, irq, softirq, steal), ``iowait`` and
      ``idle``; and ``cpus``.

    On Linux both are read from ``/proc``. Elsewhere (macOS) they come from
    psutil, a dependency on those platforms only, with two differences: a
    process's reaped children are not visible, so only live postgres processes
    count (a backend that exited during the phase loses its time), and there is
    no iowait (``iowait`` is None, and ``busy`` is everything but ``idle``).
    Without either, or if nothing can be read, the value is None. Postgres
    processes another user owns are visible in ``/proc``; psutil on macOS can
    only read one's own (Postgres.app runs as the user). Reading walks every
    process: a few milliseconds, done once per progress report
    (`LUX_TIMING_INTERVAL`, a minute by default).
    """

    # Walking every process costs ~25ms on macOS (a few on Linux): fine once a
    # minute, but not for timers created back to back, so a reading is reused
    # for this long -- far below the windows it measures.
    CACHE_SECONDS = 2.0
    _cache = {}

    def __init__(self, at, postgres=None, host=None):
        self.at, self.postgres, self.host = at, postgres, host

    @classmethod
    def read(cls, proc=PROC):
        """The counters now."""
        at, ticks = round(time.time(), 1), cls._ticks()
        postgres, host = cls.postgres_seconds(proc, ticks), cls.host_seconds(proc, ticks)
        if postgres is not None:
            postgres = round(postgres, 2)
        if host is not None:
            host = {k: round(v, 2) if isinstance(v, float) else v for k, v in host.items()}
        return cls(at, postgres, host)

    @classmethod
    def from_dict(cls, d):
        """A reading as a timing JSON holds it (`as_dict`)."""
        return cls(d["at"], d.get("postgres"), d.get("host"))

    def as_dict(self):
        return {"at": self.at, "postgres": self.postgres, "host": self.host}

    @staticmethod
    def window(starts, ends):
        """``(the earliest of starts, the latest of ends)``, or ``(None,
        None)`` when either has none."""
        if not starts or not ends:
            return None, None
        return min(starts, key=lambda r: r.at), max(ends, key=lambda r: r.at)

    def since(self, first):
        """What happened since the reading `first`: ``{"seconds",
        "postgres" (cpu seconds or None), "postgres_cores", "busy_percent",
        "iowait_percent", "cpus"}`` -- or None if they cannot be compared. A
        counter that went backwards (postgres restarted, a reboot) is None."""
        if first is None or self.at <= first.at:
            return None
        secs = self.at - first.at
        out = {"seconds": secs, "postgres": None, "postgres_cores": None,
               "busy_percent": None, "iowait_percent": None, "cpus": None}
        a, b = first.postgres, self.postgres
        if a is not None and b is not None and b >= a:
            out["postgres"] = b - a
            out["postgres_cores"] = (b - a) / secs
        ha, hb = first.host, self.host
        if ha and hb:
            has_iowait = ha.get("iowait") is not None and hb.get("iowait") is not None
            keys = ("busy", "iowait", "idle") if has_iowait else ("busy", "idle")
            d = {k: hb[k] - ha[k] for k in keys}
            total = sum(d.values())
            if total > 0 and min(d.values()) >= 0:
                out["busy_percent"] = d["busy"] / total * 100
                # None on a platform without iowait (macOS)
                out["iowait_percent"] = d["iowait"] / total * 100 if has_iowait else None
                out["cpus"] = hb.get("cpus")
        if out["postgres"] is None and out["busy_percent"] is None:
            return None
        return out

    # ------------------------------------------------------------ the counters

    @classmethod
    def postgres_seconds(cls, proc=PROC, ticks=None):
        """CPU seconds of the local postgres processes, or None if there are
        none (or nothing to read them with). Reused for `CACHE_SECONDS`."""
        now = time.monotonic()
        hit = cls._cache.get(proc)
        if hit is not None and now - hit[0] < cls.CACHE_SECONDS:
            return hit[1]
        value = cls._postgres_seconds(proc, ticks)
        cls._cache[proc] = (now, value)
        return value

    @classmethod
    def _postgres_seconds(cls, proc, ticks):
        if not os.path.isdir(proc):
            return cls._postgres_seconds_psutil()
        ticks = ticks or cls._ticks()
        try:
            pids = [p for p in os.listdir(proc) if p.isdigit()]
        except OSError:
            return None
        total = 0
        found = False
        for pid in pids:
            try:
                with open(os.path.join(proc, pid, "stat")) as fh:
                    comm, rest = cls._stat_fields(fh.read())
            except (OSError, ValueError):
                continue        # gone between the listing and the read, or not ours to read
            if comm != "postgres":
                continue
            # after the comm: state(0) ... utime(11) stime(12) cutime(13) cstime(14)
            try:
                total += sum(int(rest[i]) for i in (11, 12, 13, 14))
            except (IndexError, ValueError):
                continue
            found = True
        return total / ticks if found else None

    @classmethod
    def _postgres_seconds_psutil(cls):
        psutil = cls._psutil()
        if psutil is None:
            return None
        total = 0.0
        found = False
        try:
            # names first: asking every process for its cpu times costs ~30ms
            for p in psutil.process_iter(["name"]):
                if p.info.get("name") != "postgres":
                    continue
                try:
                    ct = p.cpu_times()
                except Exception:
                    continue        # exited meanwhile, or another user's (access denied)
                total += (ct.user + ct.system + getattr(ct, "children_user", 0.0)
                          + getattr(ct, "children_system", 0.0))
                found = True
        except Exception:
            return None
        return total if found else None

    @classmethod
    def host_seconds(cls, proc=PROC, ticks=None):
        """``{"busy", "iowait", "idle", "cpus"}`` in CPU seconds summed across
        cpus (``/proc/stat``, or psutil), or None. ``iowait`` is None where the
        platform has none."""
        if not os.path.isdir(proc):
            return cls._host_seconds_psutil()
        ticks = ticks or cls._ticks()
        try:
            with open(os.path.join(proc, "stat")) as fh:
                lines = fh.read().splitlines()
        except OSError:
            return None
        try:
            vals = [int(v) for v in lines[0].split()[1:]]
        except (IndexError, ValueError):
            return None
        # user nice system idle iowait irq softirq steal [guest guest_nice]
        vals += [0] * (8 - len(vals))
        user, nice, system, idle, iowait, irq, softirq, steal = vals[:8]
        cpus = sum(1 for ln in lines[1:] if ln.startswith("cpu") and ln[3:4].isdigit())
        return {"busy": (user + nice + system + irq + softirq + steal) / ticks,
                "iowait": iowait / ticks, "idle": idle / ticks, "cpus": cpus or None}

    @classmethod
    def _host_seconds_psutil(cls):
        psutil = cls._psutil()
        if psutil is None:
            return None
        try:
            ct = psutil.cpu_times()
            fields = ct._asdict()
            idle = fields.pop("idle")
            iowait = fields.pop("iowait", None)
            # guest time is already counted in user on linux; macOS has none
            fields.pop("guest", None), fields.pop("guest_nice", None)
            return {"busy": sum(fields.values()), "iowait": iowait, "idle": idle,
                    "cpus": psutil.cpu_count()}
        except Exception:
            return None

    @staticmethod
    def _ticks():
        try:
            return os.sysconf("SC_CLK_TCK")
        except (AttributeError, ValueError, OSError):
            return 100

    @staticmethod
    def _stat_fields(text):
        """``(comm, fields after the comm)`` from a ``/proc/<pid>/stat`` line.
        The comm is in parentheses and may itself contain spaces or ``)``."""
        lp, rp = text.index("("), text.rindex(")")
        return text[lp + 1:rp], text[rp + 2:].split()

    @staticmethod
    def _psutil():
        try:
            import psutil
            return psutil
        except ImportError:
            return None
