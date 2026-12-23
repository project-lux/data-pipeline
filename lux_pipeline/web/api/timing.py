"""The timing report as the page shows it: `lux timing-report`'s numbers
(`process/utils/timing_report`: `TimingReport`, `BuildSummary`,
`Comparison`), shaped so the template does no arithmetic: a card per
phase in build order, its stages with their share of worker time, the
nested stages, the slices, the profiles; the all-phases summary with a
timeline; two runs side by side.

The directory read is ``log_dir`` by default, each phase's latest run
below it (a run's timing JSON is in its directory); a run's or a build's
directory reports on that run; another one, for an earlier build's copy,
must be inside the installation (base, data, log,
exports or backup directory).
"""

import os

from fastapi import APIRouter, HTTPException, Request

from lux_pipeline.process.utils.timing_report import Comparison, TimingReport, func_label
from lux_pipeline.web.api.runs import rel_prefix
from lux_pipeline.web.security import under

router = APIRouter(prefix="/api/timing", tags=["timing"])
ROOTS = ("base_dir", "data_dir", "log_dir", "exports_dir", "backup_dir")
# compare: whether a fall is an improvement
LOWER_IS_BETTER = {"wall minutes": True, "records/s": False, "cpu %": False, "records": None}


def timing_dir(state, path=None):
    """`path` (default ``log_dir``) when it is a directory inside the
    installation; 404 otherwise."""
    cfgs = state.configs()
    path = path or getattr(cfgs, "log_dir", None)
    if not path:
        raise HTTPException(status_code=404, detail="no log_dir in the configuration")
    roots = [getattr(cfgs, r, None) for r in ROOTS]
    if not any(under(r, path) for r in roots if r) or not os.path.isdir(path):
        raise HTTPException(status_code=404,
                            detail=f"{path} is not a directory inside the installation")
    return os.path.realpath(path)


def cpu_class(pct):
    return "ok" if pct >= 80 else "warn" if pct >= 50 else "fail"


def profile_view(p):
    if not p:
        return None
    rows = {key: [{"label": func_label(f), "calls": nc, "tottime": tt, "cumtime": ct}
                  for f, nc, tt, ct in p.top[key]] for key in ("cumtime", "tottime")}
    matched = [{"stage": st, "label": func_label(f), "cumtime": ct,
                "callees": [{"label": func_label(g), "share": share, "cumtime": cct}
                            for g, share, cct in callees]}
               for st, f, ct, callees in p.matched]
    return {"slices": p.slices, "calls": p.calls, "cpu_seconds": p.cpu_seconds,
            "top": rows, "titles": p.TITLES, "matched": matched}


def stage_view(stage):
    return {"name": stage.name, "hours": stage.hours, "calls": stage.calls,
            "us_per_call": stage.us_per_call, "cpu": stage.cpu_share}


def phase_view(s):
    """One phase as its card shows it."""
    stages = [{**stage_view(st), "share": s.share(st.seconds)} for st in s.top]
    if s.stages:
        stages.append({"name": "(unattributed)", "hours": s.unattributed / 3600,
                       "share": s.share(s.unattributed), "calls": None,
                       "us_per_call": None, "cpu": None})
    nested = []
    for parent, group in s.nested.items():
        over = s.overrun(parent)
        ptotal = s.stages[parent].seconds
        nested.append({"parent": parent,
                       "rows": [stage_view(st) for st in group],
                       "overrun": (f"{(ptotal + over) / 3600:.2f} worker-hours against {parent}'s "
                                   f"{ptotal / 3600:.2f}: {over / 3600:.2f} of it runs inside other "
                                   f"stages, so this is not a breakdown of {parent}") if over else None})
    sr = s.rates
    slow, fast = (sr.slow, sr.fast) if sr else ([], [])
    slices = [{"slice": r.get("slice"), "records": r.get("records"),
               "seconds": r.get("seconds"), "rate": r.get("records_per_second"),
               "complete": bool(r.get("complete")),
               "class": "slow" if r.get("slice") in slow else "fast" if r.get("slice") in fast else ""}
              for r in sorted(s.runs, key=lambda r: (r.get("slice") is None, r.get("slice") or 0))]
    return {
        "phase": s.phase, "complete": s.complete, "slices": s.slices,
        "finished": s.finished, "records": s.records, "skipped": s.skipped,
        "wall": s.wall, "rate": s.rate, "worker_hours": s.worker_seconds / 3600,
        "cpu_hours": s.cpu_seconds / 3600, "cpu_percent": s.cpu_percent,
        "cpu_class": cpu_class(s.cpu_percent), "started_at": s.started_at,
        "ended_at": s.ended_at, "host": s.host_line(),
        "idle": s.idle_note(": the stages say"), "stale": s.stale_note(),
        "rusage": s.rusage_line(), "dir": s.run_dir,
        "stages": stages, "nested": nested, "rates": vars(sr) if sr else None, "slice_rows": slices,
        "marks": [{"source": m[0], "minutes": m[1] / 60} for m in s.marks],
        "marks_slice": s.runs[0].get("slice"), "profile": profile_view(s.profile),
    }


def summary_view(t):
    """The all-phases summary, with the timeline as positions on a 0-1000
    axis for an SVG."""
    if not t:
        return None
    rows = []
    start, elapsed = t.started_at, t.elapsed
    for i, (ph, s, e, wall, done) in enumerate(t.timeline):
        x = (s - start) / elapsed * 1000 if elapsed else 0
        w = max(2.0, (e - s) / elapsed * 1000) if elapsed else 1000
        rows.append({"phase": ph, "start": s, "end": e, "wall": wall, "done": done,
                     "x": round(x, 1), "w": round(min(w, 1000 - x), 1), "y": i * 22})
    return {
        "phases": len(t.phases), "started_at": start, "ended_at": t.ended_at, "elapsed": elapsed,
        "in_phases": t.in_phases, "between": t.between, "timeline": rows,
        "height": max(22, len(rows) * 22),
        "gaps": [{"after": a, "before": b, "seconds": secs} for a, b, secs in t.gaps],
        "wall": t.wall, "worker_hours": t.worker_seconds / 3600,
        "cpu_percent": t.cpu_percent, "cpu_class": cpu_class(t.cpu_percent),
        "host": t.host_line(),
        "bottlenecks": [{"phase": ph, "stage": st, "seconds": secs, "share": share * 100}
                        for ph, st, secs, share in t.bottlenecks],
        "stragglers": [{"phase": ph, "seconds": secs, "slow": slow} for ph, secs, slow in t.stragglers],
        "spread_out": [{"phase": ph, "span": span, "wall": wall, "note": t.spread_note(ph, span, wall)}
                       for ph, span, wall in t.spread_out],
        "incomplete": t.incomplete,
        "estimated": t.ESTIMATED_TIMES if t.times_estimated else None,
    }


def timing_data(state, phase=None, profile=None, directory=None):
    """``{"directory", "phases": [phase_view], "summary": summary_view,
    "no_profiles", "error"}``; ``error`` says why there is nothing (no
    timing JSON yet)."""
    d = timing_dir(state, directory)
    try:
        report = TimingReport(d, phase or None, profile)
    except (RuntimeError, FileNotFoundError) as e:
        return {"directory": d, "phases": [], "summary": None, "no_profiles": False,
                "error": str(e)}
    views = []
    for s in report.phases:
        v = phase_view(s)
        # the run page of the run its numbers come from
        v["run"] = rel_prefix(state, os.path.join(d, s.dir)) if v["dir"] else None
        views.append(v)
    return {"directory": d, "phases": views,
            "summary": summary_view(report.overall),
            "no_profiles": report.NO_PROFILES if report.no_profiles else None, "error": None}


def compare_view(state, before, after, phase=None):
    a, b = timing_dir(state, before), timing_dir(state, after)
    out = []
    for c in Comparison(a, b, phase or None).phases:
        if c.only_in:
            out.append({"phase": c.phase, "only_in": c.only_in})
            continue
        metrics = []
        for label, ka, kb, chg in c.metrics:
            lower = LOWER_IS_BETTER.get(label)
            better = None if lower is None or abs(chg) < 1 else (chg < 0) == lower
            fmt = c.FORMATS[label]
            metrics.append({"label": label, "before": fmt.format(ka), "after": fmt.format(kb),
                            "change": chg, "better": better})
        stages = [{"name": n, "before": ha, "after": hb, "change": chg,
                   "better": None if chg is None or abs(chg) < 1 else chg < 0}
                  for n, ha, hb, chg in c.stages]
        out.append({"phase": c.phase, "only_in": None, "metrics": metrics, "stages": stages})
    return {"before": a, "after": b, "phases": out}


@router.get("")
def get_timing(request: Request, phase: str = "", profile: int | None = None, dir: str = ""):
    return timing_data(request.app.state.lux, phase, profile, dir or None)


@router.get("/compare")
def get_compare(request: Request, before: str, after: str, phase: str = ""):
    return compare_view(request.app.state.lux, before, after, phase)
