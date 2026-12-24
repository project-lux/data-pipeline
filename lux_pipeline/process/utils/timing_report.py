"""Roll up the per-slice timing JSON (and cProfile output) a build leaves.

Every `PhaseTimer` writes ``timing-<phase>-<slice>.json`` to its run's
directory (``log_dir`` outside a run), and with profiling on
``profile-<phase>-<slice>.prof`` beside it. Given a run, a build or
``log_dir``, a `TimingReport` finds each phase's latest run below it and
adds its slices up, stage by stage: a `PhaseSummary` a phase, and a
`BuildSummary` of them all. A `Comparison` sets two such directories side by
side. `lux timing-report` and the web's timing page show them.

Works on a running build as well as a finished one: PhaseTimer rewrites its
snapshot on every progress report, so a phase still in flight shows up with
complete=false and partial-but-real numbers.

`lines()` returns a report as text rather than printing it; files that
cannot be read are logged and skipped.
"""

import glob
import json
import logging
import os
import pstats
import time
from collections import defaultdict

from lux_pipeline.process.utils.host import HostCpu
# One definition of "a dotted name is nested inside its prefix", shared with
# the timer that writes the JSON -- see split_stages' docstring for what
# counting them twice did to the unattributed figure.
from lux_pipeline.process.utils.timing import split_stages
from lux_pipeline.progress import RUN_DEPTH

logger = logging.getLogger("lux_pipeline")

DEFAULT_TOP = 20

# The order a build runs its phases in (lux build): the start-up
# steps, reconcile and its references, identify, merge and its references,
# the portal pass, then the exports. Reports list phases in this order; a
# phase not named here comes after them, alphabetically.
PHASE_ORDER = (
    "download", "harvest", "load", "clear", "sheets",
    "reconcile", "reconcile-refs", "identify", "metatypes", "write-refs",
    "merge", "merge-refs", "portal",
    "export", "export-merged", "export-refs", "export-nt", "export-triples",
    "export-sources", "export-external",
)


def phase_key(phase):
    """Sort key putting phases in build order (`PHASE_ORDER`), unknown ones
    last by name."""
    try:
        return (PHASE_ORDER.index(phase), "")
    except ValueError:
        return (len(PHASE_ORDER), phase)


# ------------------------------------------------------------- as text


def fmt_duration(secs):
    """``4d 02h``, ``2h 05m``, ``14m 30s`` or ``45s``."""
    secs = int(round(max(secs, 0)))
    d, rem = divmod(secs, 86400)
    if d:
        return f"{d}d {rem // 3600:02d}h"
    h, rem = divmod(secs, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m:02d}m"
    if m:
        return f"{m}m {s:02d}s"
    return f"{s}s"


def fmt_time(epoch):
    """Local time, to the minute."""
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(epoch))


def cpu_cell(share):
    return "" if share is None else f"{share:.0f}%"


# a cpu percentage (a phase's, the workers', the machine's busy share) is
# good from CPU_GOOD, fair from CPU_FAIR, poor below: both views colour it so
CPU_GOOD, CPU_FAIR = 80, 50


def cpu_grade(percent):
    """``"good"``, ``"fair"`` or ``"poor"`` for a cpu percentage."""
    return "good" if percent >= CPU_GOOD else "fair" if percent >= CPU_FAIR else "poor"


def func_label(func):
    """``name (dir/file.py:line)`` from a pstats key."""
    filename, line, name = func
    if filename == "~":
        return name     # a builtin: "<method 'execute' ...>"
    parts = filename.split(os.sep)
    short = os.sep.join(parts[-2:]) if len(parts) > 1 else filename
    return f"{name} ({short}:{line})"


def host_line(h, python_cpu):
    """Postgres's and the machine's cpu over a window, beside the workers'
    `python_cpu` seconds, as one line; None without readings."""
    if not h:
        return None
    parts = []
    if h["postgres"] is not None:
        parts.append(f"postgres {h['postgres'] / 3600:.1f} cpu-hours "
                     f"({h['postgres_cores']:.1f} cores) beside the workers' "
                     f"{python_cpu / 3600:.1f}")
    if h["busy_percent"] is not None:
        parts.append(f"machine {h['busy_percent']:.0f}% busy"
                     + (f", {h['iowait_percent']:.0f}% iowait"
                        if h["iowait_percent"] is not None else "")
                     + (f" over {h['cpus']} cpus" if h["cpus"] else ""))
    return "; ".join(parts)


# ------------------------------------------------------------- the files


def timing_files(directory, name="timing-*.json"):
    """`name` files in `directory` and in the run directories below it,
    down to `progress.RUN_DEPTH` levels: one run (``<log_dir>/merge-<ts>``),
    a build and its steps, or every run under ``log_dir``."""
    base = glob.escape(directory)
    out = []
    for depth in range(RUN_DEPTH + 1):
        out.extend(glob.glob(os.path.join(base, *(["*"] * depth), name)))
    return sorted(out)


def read_timing(directory, phase=None):
    """``{phase: [timing json, ...]}`` for the ``timing-*.json`` files in
    `directory` and the runs below it (`timing_files`), or only `phase`'s.
    Each gets ``file`` and ``dir``, its path and its run's directory
    relative to `directory` (``"."`` for `directory` itself)."""
    if not os.path.isdir(directory):
        raise FileNotFoundError(f"no such directory: {directory}")
    out = defaultdict(list)
    for fn in timing_files(directory):
        try:
            with open(fn) as fh:
                j = json.load(fh)
        except Exception as e:
            logger.warning(f"skipping {os.path.relpath(fn, directory)}: {e}")
            continue
        if phase and j.get("phase") != phase:
            continue
        if "updated_at" not in j:
            # written before PhaseTimer recorded clock times: the file is
            # rewritten on every progress report and at the end, so its
            # mtime is (about) when the snapshot was taken
            try:
                j["updated_at"] = os.path.getmtime(fn)
            except OSError:
                j["updated_at"] = None
            j["times_estimated"] = True
        if "started_at" not in j and j.get("updated_at") is not None:
            j["started_at"] = j["updated_at"] - j.get("seconds", 0)
        j["file"] = os.path.relpath(fn, directory)
        j["dir"] = os.path.relpath(os.path.dirname(fn), directory)
        out[j.get("phase", "?")].append(j)
    return out


# ------------------------------------------------------------- one phase


class Stage:
    """One stage of a phase, added up across its slices: `calls`, `seconds`
    of worker time, and `cpu_seconds` of it on the cpu, None unless every
    slice gave a cpu figure (timing files from before it was kept have
    none)."""

    def __init__(self, name):
        self.name = name
        self.calls, self.seconds, self.cpu_seconds = 0, 0.0, 0.0

    def add(self, st):
        """A slice's entry for the stage."""
        self.calls += st["calls"]
        self.seconds += st["seconds"]
        cpu = st.get("cpu_seconds")
        self.cpu_seconds = None if cpu is None or self.cpu_seconds is None else self.cpu_seconds + cpu

    @property
    def hours(self):
        return self.seconds / 3600

    @property
    def us_per_call(self):
        return self.seconds / self.calls * 1e6 if self.calls else None

    @property
    def cpu_share(self):
        """The percentage of the stage's time the workers spent on the cpu
        (the rest is waiting), or None when the timing files do not say."""
        if self.cpu_seconds is None or not self.seconds:
            return None
        return min(self.cpu_seconds / self.seconds * 100, 100.0)


class SliceRates:
    """The spread of one phase's per-slice rates: `lowest`, `highest`,
    `median`, `spread` (% of the median), the `slow` (>20% under the median)
    and `fast` (>20% over) slice numbers, and `even` (no slow slice and under
    25% spread)."""

    def __init__(self, runs):
        rates = sorted((r["records_per_second"], r["slice"]) for r in runs)
        median = rates[len(rates) // 2][0]
        self.lowest, self.highest, self.median = rates[0][0], rates[-1][0], median
        self.slow = [sl for rt, sl in rates if median and rt < median * 0.8]
        self.fast = [sl for rt, sl in rates if median and rt > median * 1.2]
        self.spread = (self.highest - self.lowest) / median * 100 if median else 0
        self.even = not self.slow and self.spread < 25


class PhaseSummary:
    """One phase's latest run, added up across its slices.

    `runs` is the timing JSON of the slices, `dir` their run's directory and
    `stale_files` the files beside them that an earlier run left; `profile`
    the phase's `Profile`, if one was asked for and found. `stages` is
    ``{name: Stage}``; `top` the stages that are nobody's child and `nested`
    ``{parent: [Stage]}`` the others, both largest first."""

    def __init__(self, phase, runs):
        """`runs`: what `read_timing` found for `phase`, of any run.

        Every run writes its timing JSON into its own directory, so a phase
        takes the files of the run directory holding its most recently
        updated file; earlier runs' directories are passed over.

        Within one directory, a run rewrites ``timing-<phase>-<slice>.json``
        for the slices it has, so files of an earlier run with the same
        prefix survive beside it when that run had more slices (``-24`` ..
        ``-31`` after a 32-way run, beside a 24-way one) or none (``-all``, a
        ``--recid`` or single-process run). They differ from the latest run in
        ``max_slice``, so a phase keeps the files whose ``max_slice`` is that
        of its most recently updated file."""
        self.phase, self.profile = phase, None
        newest = max(runs, key=lambda r: r.get("updated_at") or 0)
        self.dir = newest["dir"]
        runs = [r for r in runs if r["dir"] == newest["dir"]]
        self.runs = [r for r in runs if r.get("max_slice") == newest.get("max_slice")]
        self.stale_files = sorted(r["file"] for r in runs if r not in self.runs)
        if self.stale_files:
            logger.debug(f"{phase}: ignoring {len(self.stale_files)} file(s) of an earlier run: "
                         f"{', '.join(self.stale_files)}")
        self._add_up()

    def _add_up(self):
        runs = self.runs
        self.slices = len(runs)
        self.complete = sum(1 for r in runs if r.get("complete"))
        self.records = sum(r["records"] for r in runs)
        self.skipped = sum(r.get("skipped", 0) for r in runs)
        # slices run concurrently, so the phase's wall clock is the slowest one,
        # while worker-seconds is what the stage percentages divide into
        self.wall = max(r["seconds"] for r in runs)
        self.worker_seconds = sum(r["seconds"] for r in runs)
        self.cpu_seconds = sum(r["cpu_seconds"] for r in runs)
        self.stages = {}
        for r in runs:
            for name, st in r.get("stages", {}).items():
                self.stages.setdefault(name, Stage(name)).add(st)
        # Only top-level stages are subtracted: a nested one ran inside its
        # parent, and counting both drove this negative (-53.1% on reconcile).
        top, nested = split_stages(self.stages)
        self.top = self._largest_first(top)
        self.nested = {parent: self._largest_first(group) for parent, group in nested.items()}
        self.unattributed = self.worker_seconds - sum(s.seconds for s in top.values())
        # the workers' page faults and context switches, added up (rusage)
        self.rusage = None
        with_rusage = [r["rusage"] for r in runs if r.get("rusage")]
        if with_rusage and len(with_rusage) == len(runs):
            self.rusage = {k: sum(u.get(k, 0) for u in with_rusage) for k in with_rusage[0]}
        self.started_at = min((r["started_at"] for r in runs if r.get("started_at") is not None),
                              default=None)
        self.ended_at = max((r["updated_at"] for r in runs if r.get("updated_at") is not None),
                            default=None)
        self.times_estimated = any(r.get("times_estimated") for r in runs)
        # the earliest start and latest snapshot readings (`HostCpu`), or None
        # for files without them
        readings = [r["host_cpu"] for r in runs if r.get("host_cpu")]
        starts = [HostCpu.from_dict(h["start"]) for h in readings if h.get("start")]
        nows = [HostCpu.from_dict(h["now"]) for h in readings if h.get("now")]
        first, last = self.host_window = HostCpu.window(starts, nows)
        self.host = last.since(first) if last else None

    @staticmethod
    def _largest_first(stages):
        return sorted(stages.values(), key=lambda s: -s.seconds)

    # --- figures -----------------------------------------------------------

    @property
    def finished(self):
        return self.complete == self.slices

    @property
    def rate(self):
        return self.records / self.wall if self.wall else 0

    @property
    def cpu_percent(self):
        return self.cpu_seconds / self.worker_seconds * 100 if self.worker_seconds else 0

    @property
    def rates(self):
        """The `SliceRates`, or None for two slices or fewer."""
        return SliceRates(self.runs) if self.slices > 2 else None

    @property
    def run_dir(self):
        """The run's directory, or None when it is the one reported on."""
        return None if self.dir == "." else self.dir

    @property
    def marks(self):
        """Where the first slice went from one source to the next:
        ``[(source, seconds)]``."""
        return self.runs[0].get("marks") or []

    def share(self, seconds):
        """`seconds` of worker time as a percentage of the phase's."""
        return seconds / self.worker_seconds * 100 if self.worker_seconds else 0

    def overrun(self, parent):
        """Worker-seconds by which `parent`'s nested stages add up to more
        than the parent itself (time attributed from inside other stages),
        or 0."""
        own = self.stages[parent].seconds
        inside = sum(s.seconds for s in self.nested[parent])
        return inside - own if inside > own * 1.001 else 0

    def overrun_text(self, parent):
        """What `overrun` means, for every view, or None when there is none."""
        over = self.overrun(parent)
        if not over:
            return None
        own = self.stages[parent].seconds
        return (f"...totalling {(own + over) / 3600:.2f} worker-hrs against {parent}'s "
                f"{own / 3600:.2f}, so {over / 3600:.2f} of it runs inside other stages -- "
                f"not a breakdown of {parent}")

    def straggler_wait(self):
        """Seconds the phase waited on its slowest slice (its time less the
        median slice's); 0 for two slices or fewer."""
        if self.slices < 3:
            return 0
        secs = sorted(r["seconds"] for r in self.runs)
        return secs[-1] - secs[len(secs) // 2]

    # --- notes, as every view words them -------------------------------------

    def idle_note(self, says):
        """That the workers were mostly waiting, or None when they were not;
        `says` is how the view points at its stages."""
        idle = 100 - self.cpu_percent
        if idle <= 20:
            return None
        meanwhile = ""
        if self.host and self.host.get("postgres_cores") is not None:
            meanwhile = f" (postgres kept {self.host['postgres_cores']:.1f} cores busy meanwhile)"
        return f"workers are off-cpu {idle:.0f}% of the time{says} what they are waiting in{meanwhile}"

    def stale_note(self):
        """The files set aside, or None."""
        files = self.stale_files
        if not files:
            return None
        shown = ", ".join(files[:4]) + (f", ... ({len(files) - 4} more)" if len(files) > 4 else "")
        return (f"{len(files)} file{'s' if len(files) != 1 else ''} of an earlier run with a "
                f"different number of slices: {shown}")

    def host_line(self):
        return host_line(self.host, self.cpu_seconds)

    def rusage_line(self):
        """The workers' major page faults and context switches over the phase
        as one line, with what they point at; None without them."""
        ru = self.rusage
        if not ru:
            return None
        ws = self.worker_seconds or 1
        major, invol = ru.get("major_faults", 0), ru.get("involuntary_switches", 0)
        line = (f"workers: {major:,} major page faults ({major / ws:,.1f}/s a worker), "
                f"{invol:,} involuntary context switches ({invol / ws:,.0f}/s), "
                f"{ru.get('voluntary_switches', 0):,} voluntary")
        notes = []
        if major / ws >= 10:
            notes.append("paging: memory is short")
        if invol / ws >= 100:
            notes.append("the cpu is being taken away: more runnable processes than cores")
        return line + (f" -- {'; '.join(notes)}" if notes else "")

    # --- the plain text --------------------------------------------------------

    def lines(self):
        out = [f"\n=== {self.phase}  ({self.complete}/{self.slices} finished)"]
        if self.run_dir:
            out.append(f"  run {self.run_dir}")
        out.append(f"  {self.records:,} records in {self.wall / 60:.1f} min wall "
                   f"= {self.rate:,.0f}/s aggregate"
                   + (f", {self.skipped:,} skipped" if self.skipped else ""))
        out.append(f"  {self.worker_seconds / 3600:.1f} worker-hours, "
                   f"{self.cpu_seconds / 3600:.1f} cpu-hours = {self.cpu_percent:.0f}% cpu")
        stale = self.stale_note()
        for note in (self.host_line(), stale and f"ignored {stale}",
                     self.idle_note(" -- the stages below say"), self.rusage_line()):
            if note:
                out.append(f"  {note}")
        if self.stages:
            out += self._stage_lines()
        out += self._slice_lines()
        if self.marks:
            out.append(f"  source boundaries (slice {self.runs[0]['slice']}): "
                       + ", ".join(f"{m[0]} at {m[1] / 60:.0f}m" for m in self.marks))
        return out

    def _stage_lines(self):
        # cpu: the share of the stage's time on the cpu; the rest is waiting
        out = [f"\n  {'stage':<20} {'worker-hrs':>11} {'% worker':>9} "
               f"{'calls':>14} {'us/call':>10} {'cpu':>5}"]
        for s in self.top:
            out.append(f"  {s.name:<20} {s.hours:>11.2f} {self.share(s.seconds):>8.1f}% "
                       f"{s.calls:>14,} {s.us_per_call or 0:>10,.1f} {cpu_cell(s.cpu_share):>5}")
        out.append(f"  {'(unattributed)':<20} {self.unattributed / 3600:>11.2f} "
                   f"{self.share(self.unattributed):>8.1f}%")
        # Nested stages, reported but never subtracted. Deliberately not
        # indented under their parent in the same table: timing.stage()
        # attributes to whichever timer is active, so a helper called from
        # two stages puts time here that its nominal parent never contained.
        for parent, group in self.nested.items():
            out.append(f"\n  inside {parent} -- already counted above, not additional:")
            for s in group:
                out.append(f"    {s.name:<18} {s.hours:>11.2f} {'':>9} "
                           f"{s.calls:>14,} {s.us_per_call or 0:>10,.1f} {cpu_cell(s.cpu_share):>5}")
            over = self.overrun_text(parent)
            if over:
                out.append(f"    {over}")
        return out

    def _slice_lines(self):
        sr = self.rates
        if sr is None:
            return []
        out = [f"\n  per-slice rate: {sr.lowest:,.0f} to {sr.highest:,.0f}/s "
               f"(median {sr.median:,.0f}, spread {sr.spread:.0f}%)"]
        if sr.slow:
            out.append(f"  slow slices (>20% under median): {', '.join(map(str, sr.slow))}")
        elif sr.even:
            out.append("  evenly spread -- no straggler, so the work is partitioned well")
        if sr.fast:
            out.append(f"  fast slices (>20% over median): {', '.join(map(str, sr.fast))}")
        return out


# ------------------------------------------------------------- profiles


class Profile:
    """One phase's cProfile output added up across its slices: `slices`,
    `calls`, `cpu_seconds`; `top`, ``{"cumtime": rows, "tottime": rows}``,
    the `n` largest functions as ``(func, calls, tottime, cumtime)``; and
    `matched`, ``[(stage, func, cumtime, [(callee, share %, cumtime), ...]),
    ...]`` for each stage with a function of the same name (the largest),
    and the five callees it spends most in."""

    TITLES = {"cumtime": "cumulative (the function and all it calls)",
              "tottime": "internal (the function's own code)"}

    def __init__(self, slices, stats, stages=(), n=DEFAULT_TOP):
        self.slices, self.n = slices, n
        self.calls, self.cpu_seconds = stats.total_calls, stats.total_tt
        rows = [(f, nc, tt, ct) for f, (cc, nc, tt, ct, _callers) in stats.stats.items()]
        self.top = {key: sorted(rows, key=lambda r: -r[i])[:n]
                    for key, i in (("cumtime", 3), ("tottime", 2))}
        self.matched = self._match(stats, stages)

    @classmethod
    def load(cls, directory, phase, stages=(), n=DEFAULT_TOP):
        """The ``profile-<phase>-<slice>.prof`` files PhaseTimer writes in
        `directory` when profiling; None when there are none, or none can be
        read."""
        stats, paths = None, []
        for fn in sorted(glob.glob(os.path.join(glob.escape(directory), "profile-*.prof"))):
            if os.path.basename(fn)[len("profile-"):-len(".prof")].rsplit("-", 1)[0] == phase:
                paths.append(fn)
        for fn in paths:
            try:
                if stats is None:
                    stats = pstats.Stats(fn)
                else:
                    stats.add(fn)
            except Exception as e:
                logger.warning(f"skipping {os.path.basename(fn)}: {e}")
        return None if stats is None else cls(len(paths), stats, stages, n)

    @staticmethod
    def _match(stats, stages):
        """A stage is a ``with timer.stage(name)`` block, which the profiler
        can't see; where a function has the stage's name (its last dotted
        part: ``acquire.map`` is ``map``), show what it spends on."""
        found = []
        for stage in stages:
            name = stage.rsplit(".", 1)[-1]
            named = [(f, st[3]) for f, st in stats.stats.items() if f[2] == name]
            if named:
                found.append((stage, *max(named, key=lambda x: x[1])))
        if not found:
            return []
        stats.calc_callees()
        out = []
        for stage, f, ct in found:
            callees = stats.all_callees.get(f, {})
            rows = sorted(callees.items(), key=lambda kv: -kv[1][3])[:5]
            out.append((stage, f, ct, [(g, cct / ct * 100 if ct else 0, cct)
                                       for g, (cc, nc, tt, cct) in rows]))
        return out

    def lines(self, phase):
        out = [f"\n=== {phase} profile  ({self.slices} slice{'s' if self.slices != 1 else ''}, "
               f"{self.calls:,} calls, {self.cpu_seconds / 3600:.2f} profiled cpu-hours)"]
        for key, title in self.TITLES.items():
            out.append(f"\n  top {self.n} by {title}")
            out.append(f"  {'calls':>12} {'own s':>10} {'cum s':>10} {'us/call':>9}  function")
            for f, nc, tt, ct in self.top[key]:
                per = (ct if key == "cumtime" else tt) / nc * 1e6 if nc else 0
                out.append(f"  {nc:>12,} {tt:>10,.1f} {ct:>10,.1f} {per:>9,.1f}  {func_label(f)}")
        if self.matched:
            out.append("\n  stages matched to a function of the same name (the largest one):")
            for st, f, ct, callees in self.matched:
                out.append(f"\n  {st}: {func_label(f)}  {ct:,.1f}s cumulative")
                for g, share, cct in callees:
                    out.append(f"      {share:>5.1f}%  {cct:>10,.1f}s  {func_label(g)}")
        return out


# ------------------------------------------------------------- all phases

TOP_BOTTLENECKS = 5
# consecutive phases further apart than this are probably not one build
GAP_WARNING = 6 * 3600
# a phase's wait on its slowest slices worth reporting, as a share of its wall
STRAGGLER_SHARE = 0.10


def _union(intervals):
    """Total length covered by `intervals` ((start, end) pairs)."""
    total = 0.0
    cur_s = cur_e = None
    for s, e in sorted(intervals):
        if cur_e is None or s > cur_e:
            if cur_e is not None:
                total += cur_e - cur_s
            cur_s, cur_e = s, e
        else:
            cur_e = max(cur_e, e)
    if cur_e is not None:
        total += cur_e - cur_s
    return total


class BuildSummary:
    """All the phases (`PhaseSummary`) together.

    * `started_at` / `ended_at` / `elapsed`: first start to last end (None
      without clock times); `in_phases`, the part of it some phase was
      running; `between`, the rest -- untimed steps and waiting
    * `timeline`: ``(phase, start, end, wall, complete)`` in build order
    * `gaps`: ``(after, before, seconds)`` for consecutive phases more than
      `GAP_WARNING` apart, which are likely from different builds
    * `wall`: the phases' wall clocks added up; `worker_seconds`,
      `cpu_seconds`, `cpu_percent` across them all (the workers' own)
    * `host`: `HostCpu.since` from the first phase's start to the last
      phase's end -- postgres's cpu and the machine's -- or None
    * `bottlenecks`: the `TOP_BOTTLENECKS` largest ``(phase, stage, seconds,
      share)``, where seconds is the phase's wall clock apportioned by the
      stage's share of its worker time -- the elapsed time it accounts for --
      and share is that of the summed wall; ``(unattributed)`` competes too
    * `stragglers`: ``(phase, seconds, slow slices)`` where the phase waited
      on its slowest slice for more than `STRAGGLER_SHARE` of its wall clock
    * `spread_out`: ``(phase, span, wall)`` for phases whose slices ran
      across far more time than the phase's wall clock (over three times,
      and more than `GAP_WARNING` longer): slices of different runs, or a
      run restarted slice by slice
    * `incomplete`: phases not every slice of which finished
    * `times_estimated`: some clock times came from file mtimes
    """

    ESTIMATED_TIMES = ("some start and end times are estimated from the files' modification "
                       "times (written before PhaseTimer recorded them)")

    def __init__(self, phases):
        self.phases = phases
        self.wall = sum(p.wall for p in phases)
        self.worker_seconds = sum(p.worker_seconds for p in phases)
        self.cpu_seconds = sum(p.cpu_seconds for p in phases)
        self.cpu_percent = self.cpu_seconds / self.worker_seconds * 100 if self.worker_seconds else 0
        self.host = self._host()
        self.timeline = sorted(((p.phase, p.started_at, p.ended_at, p.wall, p.finished)
                                for p in phases if p.started_at is not None and p.ended_at is not None),
                               key=lambda r: phase_key(r[0]))
        self.started_at = min((r[1] for r in self.timeline), default=None)
        self.ended_at = max((r[2] for r in self.timeline), default=None)
        self.elapsed = self.in_phases = self.between = None
        if self.timeline:
            self.elapsed = self.ended_at - self.started_at
            self.in_phases = _union([(r[1], r[2]) for r in self.timeline])
            self.between = self.elapsed - self.in_phases
        self.gaps = self._gaps()
        self.bottlenecks = self._bottlenecks()
        self.stragglers = sorted(((p.phase, p.straggler_wait(), p.rates.slow) for p in phases
                                  if p.wall and p.straggler_wait() > p.wall * STRAGGLER_SHARE),
                                 key=lambda x: -x[1])
        self.spread_out = [(ph, e - s, w) for ph, s, e, w, _done in self.timeline
                           if e - s > max(3 * w, w + GAP_WARNING)]
        self.incomplete = [p.phase for p in phases if not p.finished]
        self.times_estimated = any(p.times_estimated for p in phases)

    def _host(self):
        """The whole span at once: phases overlap (merge-refs runs while the
        last merge slices finish), so their own windows would count it
        twice."""
        first, last = HostCpu.window([p.host_window[0] for p in self.phases if p.host_window[0]],
                                     [p.host_window[1] for p in self.phases if p.host_window[1]])
        return last.since(first) if last else None

    def _gaps(self):
        gaps = []
        reach = prev = None
        for phase, start, end, _wall, _done in sorted(self.timeline, key=lambda r: r[1]):
            if reach is not None and start - reach > GAP_WARNING:
                gaps.append((prev, phase, start - reach))
            if reach is None or end > reach:
                reach, prev = end, phase
        return gaps

    def _bottlenecks(self):
        found = []
        for p in self.phases:
            if not p.worker_seconds:
                continue
            rows = [(s.name, s.seconds) for s in p.top]
            if p.unattributed > 0:
                rows.append(("(unattributed)", p.unattributed))
            found += [(p.phase, name, secs / p.worker_seconds * p.wall) for name, secs in rows]
        found.sort(key=lambda c: -c[2])
        return [(ph, name, secs, secs / self.wall if self.wall else 0)
                for ph, name, secs in found[:TOP_BOTTLENECKS]]

    def host_line(self):
        return host_line(self.host, self.cpu_seconds)

    @staticmethod
    def spread_note(phase, span, wall):
        return (f"{phase}'s slices span {fmt_duration(span)} but its wall clock is "
                f"{fmt_duration(wall)} -- slices from more than one run?")

    def lines(self):
        out = [f"\n=== all {len(self.phases)} phases"]
        if self.elapsed is not None:
            out.append(f"  {fmt_time(self.started_at)} to {fmt_time(self.ended_at)}: "
                       f"{fmt_duration(self.elapsed)} start to end")
            out.append(f"  {fmt_duration(self.in_phases)} inside a timed phase, "
                       f"{fmt_duration(self.between)} between phases")
        out.append(f"  {fmt_duration(self.wall)} of phase wall clock added up, "
                   f"{self.worker_seconds / 3600:.1f} worker-hours, "
                   f"{self.cpu_percent:.0f}% cpu")
        host = self.host_line()
        if host:
            out.append(f"  start to end: {host}")
        if self.timeline:
            out.append(f"\n  {'phase':<20} {'started':>16} {'finished':>16} {'wall':>9}")
            for ph, s, e, w, done in self.timeline:
                out.append(f"  {ph:<20} {fmt_time(s):>16} {fmt_time(e):>16} "
                           f"{fmt_duration(w):>9}" + ("" if done else "  (not finished)"))
        for a, b, secs in self.gaps:
            out.append(f"  {fmt_duration(secs)} between {a} and {b} -- probably not the same build")
        for row in self.spread_out:
            out.append(f"  {self.spread_note(*row)}")
        if self.bottlenecks:
            out.append("\n  biggest bottlenecks (elapsed time the stage accounts for):")
            for ph, name, secs, share in self.bottlenecks:
                out.append(f"    {ph + ' / ' + name:<36} {fmt_duration(secs):>9} "
                           f"{share * 100:>5.1f}% of all phases")
        for ph, wait, slow in self.stragglers:
            out.append(f"  {ph} waited {fmt_duration(wait)} on its slowest slice"
                       + (f" (slow: {', '.join(map(str, slow))})" if slow else ""))
        if self.incomplete:
            out.append(f"  not finished: {', '.join(self.incomplete)}")
        if self.times_estimated:
            out.append(f"  ({self.ESTIMATED_TIMES})")
        return out


# ------------------------------------------------------------- reports


def read_phases(directory, phase=None):
    """``[PhaseSummary]`` of each phase's (or `phase`'s) latest run in
    `directory` and the runs below it, in build order (`phase_key`)."""
    found = read_timing(directory, phase)
    return [PhaseSummary(ph, found[ph]) for ph in sorted(found, key=phase_key)]


class TimingReport:
    """Every phase (or `phase`) in `directory` and the runs below it:
    `phases`, and `overall`, their `BuildSummary` (None for fewer than two).
    `profile` is the number of top functions to take from the
    ``profile-*.prof`` files, or None for none; `no_profiles`, that they were
    asked for but none found. Raises when there is no timing JSON to report
    on."""

    NO_PROFILES = "no profile-*.prof found -- run the phase with --profile or LUX_PROFILE=1"

    def __init__(self, directory, phase=None, profile=None):
        self.directory = directory
        self.phases = read_phases(directory, phase)
        if not self.phases:
            which = f"timing-{phase}-*.json" if phase else "timing-*.json"
            raise RuntimeError(f"no {which} in {directory} or the runs below it -- "
                               f"has a phase run since timing was added?")
        if profile:
            for p in self.phases:
                # the profiles of the run the numbers come from
                p.profile = Profile.load(os.path.join(directory, p.dir), p.phase, list(p.stages), profile)
        self.no_profiles = bool(profile) and not any(p.profile for p in self.phases)
        self.overall = BuildSummary(self.phases) if len(self.phases) > 1 else None

    def lines(self):
        out = [f"# {self.directory}"]
        if self.no_profiles:
            out.append(f"  ({self.NO_PROFILES})")
        for p in self.phases:
            out += p.lines()
            if p.profile:
                out += p.profile.lines(p.phase)
        if self.overall:
            out += self.overall.lines()
        return out


class PhaseComparison:
    """A phase of two runs. One in only one of them has `only_in` (that
    directory); otherwise `metrics`, ``[(label, before, after, change %),
    ...]``, and `stages`, ``[(name, before hrs, after hrs, change % or None
    for a new stage), ...]`` largest-after first."""

    FORMATS = {"wall minutes": "{:,.1f}", "records": "{:,.0f}",
               "records/s": "{:,.0f}", "cpu %": "{:,.0f}"}
    # whether a fall in a metric is an improvement (None: neither way is);
    # a stage's hours are better lower
    LOWER_IS_BETTER = {"wall minutes": True, "records": None, "records/s": False, "cpu %": False}
    # a change of less than this percentage is no change, in every view
    SIGNIFICANT = 2

    @classmethod
    def better(cls, change, lower_is_better):
        """True when `change` (a percentage) is an improvement, False when
        it is worse; None when it is too small to count (`SIGNIFICANT`),
        neither way is better, or there is no change (a new stage)."""
        if change is None or lower_is_better is None or abs(change) < cls.SIGNIFICANT:
            return None
        return (change < 0) == lower_is_better

    def __init__(self, phase, before, after, only_in=None):
        self.phase, self.only_in = phase, only_in
        self.metrics, self.stages = [], []
        if only_in:
            return
        for label, a, b in (("wall minutes", before.wall / 60, after.wall / 60),
                            ("records", before.records, after.records),
                            ("records/s", before.rate, after.rate),
                            ("cpu %", before.cpu_percent, after.cpu_percent)):
            self.metrics.append((label, a, b, (b / a - 1) * 100 if a else 0))
        none = Stage("")
        # largest after first; ties by name, not by the set's hash order
        for name in sorted({*before.stages, *after.stages},
                           key=lambda n: (-after.stages.get(n, none).seconds, n)):
            a, b = before.stages.get(name, none).hours, after.stages.get(name, none).hours
            self.stages.append((name, a, b, (b / a - 1) * 100 if a else None))

    def lines(self):
        if self.only_in:
            return [f"\n=== {self.phase}: only in {self.only_in}"]
        out = [f"\n=== {self.phase}",
               f"  {'':<20} {'before':>14} {'after':>14} {'change':>10}"]
        for label, a, b, change in self.metrics:
            fmt = self.FORMATS[label]
            out.append(f"  {label:<20} {fmt.format(a):>14} {fmt.format(b):>14} {change:>+9.1f}%")
        out.append(f"\n  {'stage':<20} {'before hrs':>11} {'after hrs':>11} {'change':>10}")
        for name, a, b, change in self.stages:
            changed = f"{change:>+9.1f}%" if change is not None else "       new"
            out.append(f"  {name:<20} {a:>11.2f} {b:>11.2f} {changed}")
        return out


class Comparison:
    """Two directories' timing side by side: `phases`, a `PhaseComparison`
    for each phase in either, in build order."""

    def __init__(self, before, after, phase=None):
        self.before, self.after = before, after
        a, b = ({p.phase: p for p in read_phases(d, phase)} for d in (before, after))
        self.phases = []
        for ph in sorted({*a, *b}, key=phase_key):
            only_in = None if ph in a and ph in b else before if ph in a else after
            self.phases.append(PhaseComparison(ph, a.get(ph), b.get(ph), only_in))

    @property
    def nothing(self):
        return f"no timing json in either {self.before} or {self.after}"

    def lines(self):
        if not self.phases:
            return [f"  {self.nothing}"]
        return [line for p in self.phases for line in p.lines()]
