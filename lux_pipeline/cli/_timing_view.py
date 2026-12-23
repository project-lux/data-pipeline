"""Rich rendering of `lux timing-report`.

The numbers come from `lux_pipeline.process.utils.timing_report`
(`TimingReport`, `Comparison`), whose `lines()` are the plain text of
``--no-ui``; this only lays them out: a panel per phase with its summary, a stage table with a bar
for each stage's share of worker time, the nested stages, the slices, and
the profile tables and stage trees.
"""

import os

from rich import box
from rich.bar import Bar
from rich.console import Group
from rich.panel import Panel
from rich.rule import Rule
from rich.table import Table
from rich.text import Text
from rich.tree import Tree

from lux_pipeline.process.utils.timing_report import cpu_cell, fmt_duration, fmt_time

BAR_WIDTH = 20


# --- pieces -----------------------------------------------------------------


def _bar(percent, color):
    """A `BAR_WIDTH` bar filled to `percent` (clamped to 0..100)."""
    return Bar(size=100, begin=0, end=max(0.0, min(100.0, percent)), width=BAR_WIDTH,
               color=color, bgcolor="grey23")


def _cpu_color(percent):
    return "green" if percent >= 80 else "yellow" if percent >= 50 else "red"


def func_text(func):
    """A pstats key as the function's name, then its file and line, dimmed."""
    filename, line, name = func
    if filename == "~":
        return Text(name, style="bold")     # a builtin: "<method 'execute' ...>"
    parts = filename.split(os.sep)
    short = os.sep.join(parts[-2:]) if len(parts) > 1 else filename
    return Text.assemble((name, "bold"), (f"  {short}:{line}", "dim"))


def _table(title=None, **kw):
    return Table(title=title, title_justify="left", title_style="bold", box=box.SIMPLE_HEAD,
                 header_style="bold", pad_edge=False, show_edge=False, **kw)


def _per_call(stage):
    return f"{stage.us_per_call:,.1f}" if stage.calls else "-"


# --- one phase --------------------------------------------------------------


def summary_grid(s):
    cpu = s.cpu_percent
    cpu_cell = Table.grid(padding=(0, 1))
    cpu_cell.add_row(Text(f"{cpu:.0f}%", style=f"bold {_cpu_color(cpu)}"),
                     _bar(cpu, _cpu_color(cpu)))
    grid = Table.grid(padding=(0, 2))
    for _ in range(6):
        grid.add_column()
    label = "dim"
    records = Text(f"{s.records:,}", style="bold")
    if s.skipped:
        records.append(f"  ({s.skipped:,} skipped)", style="yellow")
    grid.add_row(Text("records", label), records,
                 Text("wall", label), Text(f"{s.wall / 60:,.1f} min", style="bold"),
                 Text("rate", label), Text(f"{s.rate:,.0f}/s", style="bold"))
    grid.add_row(Text("worker-hours", label), f"{s.worker_seconds / 3600:,.1f}",
                 Text("cpu-hours", label), f"{s.cpu_seconds / 3600:,.1f}",
                 Text("worker cpu", label), cpu_cell)
    host_row(grid, s.host)
    return grid


def _percent_cell(pct, color):
    cell = Table.grid(padding=(0, 1))
    cell.add_row(Text(f"{pct:.0f}%", style=f"bold {color}"), _bar(pct, color))
    return cell


def host_row(grid, h):
    """Postgres's cpu and the machine's, in a six-column grid; nothing
    without readings. Postgres's cores are the number of cpus its processes
    kept busy on average; iowait is shown where the platform has it."""
    if not h:
        return
    label = "dim"
    pg = (Text.assemble((f"{h['postgres'] / 3600:,.1f}", "bold"),
                        (f"  ({h['postgres_cores']:.1f} cores)", "dim"))
          if h["postgres"] is not None else Text("not local", style="dim"))
    machine = (_percent_cell(h["busy_percent"], _cpu_color(h["busy_percent"]))
               if h["busy_percent"] is not None else Text("-", style="dim"))
    io = h["iowait_percent"]
    iowait = (_percent_cell(io, "red" if io >= 20 else "yellow" if io >= 5 else "green")
              if io is not None else Text("n/a", style="dim"))
    cpus = f" ({h['cpus']} cpus)" if h.get("cpus") else ""
    grid.add_row(Text("postgres cpu-h", label), pg,
                 Text(f"machine{cpus}", label), machine,
                 Text("iowait", label), iowait)


def stage_table(s):
    t = _table("Stages", show_footer=False)
    t.add_column("stage", style="cyan", no_wrap=True)
    t.add_column("worker-hrs", justify="right")
    t.add_column("% worker", justify="right")
    t.add_column("", no_wrap=True)
    t.add_column("calls", justify="right")
    t.add_column("µs/call", justify="right")
    t.add_column("cpu", justify="right")
    for stage in s.top:
        pct = s.share(stage.seconds)
        t.add_row(stage.name, f"{stage.hours:,.2f}", f"{pct:.1f}%", _bar(pct, "cyan"),
                  f"{stage.calls:,}", _per_call(stage), cpu_cell(stage.cpu_share))
    un = s.unattributed
    pct = s.share(un)
    t.add_section()
    t.add_row(Text("(unattributed)", style="italic dim"), Text(f"{un / 3600:,.2f}", "dim"),
              Text(f"{pct:.1f}%", "dim"), _bar(pct, "grey50"), "", "", "")
    return t


def nested_tables(s):
    """A heading and a table per parent (these ran inside it and are not
    additional), preceded by a blank line."""
    out = []
    for parent, group in s.nested.items():
        heading = Text.assemble((f"inside {parent}", "bold"),
                                ("  already counted above, not additional", "dim italic"))
        t = _table()
        t.add_column("stage", style="cyan dim", no_wrap=True)
        t.add_column("worker-hrs", justify="right")
        t.add_column("calls", justify="right")
        t.add_column("µs/call", justify="right")
        t.add_column("cpu", justify="right")
        for stage in group:
            t.add_row(stage.name, f"{stage.hours:,.2f}", f"{stage.calls:,}", _per_call(stage),
                      cpu_cell(stage.cpu_share))
        out += [Text(""), heading, t]
        over = s.overrun(parent)
        if over:
            ptotal = s.stages[parent].seconds
            out.append(Text(f"...totalling {(ptotal + over) / 3600:.2f} worker-hrs against "
                            f"{parent}'s {ptotal / 3600:.2f}, so {over / 3600:.2f} of it runs "
                            f"inside other stages -- not a breakdown of {parent}",
                            style="yellow"))
    return out


def slices_text(s):
    sr = s.rates
    if sr is None:
        return None
    t = Text.assemble(("slices  ", "bold"),
                      f"{sr.lowest:,.0f} to {sr.highest:,.0f}/s",
                      ("  median ", "dim"), f"{sr.median:,.0f}",
                      ("  spread ", "dim"), f"{sr.spread:.0f}%")
    if sr.slow:
        t.append(f"\nslow (>20% under median): {', '.join(map(str, sr.slow))}", style="red")
    elif sr.even:
        t.append("\nevenly spread -- no straggler, so the work is partitioned well",
                 style="green")
    if sr.fast:
        t.append(f"\nfast (>20% over median): {', '.join(map(str, sr.fast))}",
                 style="yellow")
    return t


def phase_panel(s):
    parts = [summary_grid(s)]
    if s.run_dir:
        parts.insert(0, Text(f"run {s.run_dir}", style="dim"))
    if s.stale_files:
        parts.append(Text(f"ignored {s.stale_note()}", style="dim yellow"))
    idle = s.idle_note(" -- the stages say")
    if idle:
        parts.append(Text(idle, style="yellow"))
    rl = s.rusage_line()
    if rl:
        parts.append(Text(rl, style="dim"))
    if s.stages:
        parts += [Text(""), stage_table(s), *nested_tables(s)]
    st = slices_text(s)
    if st is not None:
        parts += [Text(""), st]
    if s.marks:
        parts.append(Text.assemble((f"source boundaries (slice {s.runs[0]['slice']})  ", "dim"),
                                   ", ".join(f"{m[0]} at {m[1] / 60:.0f}m" for m in s.marks)))
    status = Text(f"{s.complete}/{s.slices} finished",
                  style="green" if s.finished else "yellow")
    if not s.finished:
        status.append(" · running or stopped", style="yellow")
    return Panel(Group(*parts), title=Text(s.phase, style="bold cyan"), title_align="left",
                 subtitle=status, subtitle_align="right", border_style="cyan",
                 padding=(0, 1))


# --- profiles ---------------------------------------------------------------


def profile_panel(phase, p):
    parts = []
    for key, title in p.TITLES.items():
        t = _table(f"Top {p.n} by {title}")
        t.add_column("calls", justify="right")
        t.add_column("own s", justify="right", style="magenta" if key == "tottime" else "")
        t.add_column("cum s", justify="right", style="magenta" if key == "cumtime" else "")
        t.add_column("µs/call", justify="right")
        t.add_column("function", overflow="fold")
        for f, nc, tt, ct in p.top[key]:
            per = (ct if key == "cumtime" else tt) / nc * 1e6 if nc else 0
            t.add_row(f"{nc:,}", f"{tt:,.1f}", f"{ct:,.1f}", f"{per:,.1f}", func_text(f))
        if parts:
            parts.append(Text(""))
        parts.append(t)
    if p.matched:
        tree = Tree(Text("Stages matched to a function of the same name (the largest one)",
                         style="bold"), guide_style="dim")
        for st, f, ct, callees in p.matched:
            branch = tree.add(Text.assemble((st, "cyan"), ": ", func_text(f),
                                            (f"  {ct:,.1f}s cumulative", "magenta")))
            for g, share, cct in callees:
                branch.add(Text.assemble((f"{share:5.1f}%", "bold"), f"  {cct:,.1f}s  ",
                                         func_text(g)))
        parts += [Text(""), tree]
    sub = (f"{p.slices} slice{'s' if p.slices != 1 else ''} · {p.calls:,} calls · "
           f"{p.cpu_seconds / 3600:.2f} profiled cpu-hours")
    return Panel(Group(*parts), title=Text(f"{phase} profile", style="bold magenta"),
                 title_align="left", subtitle=Text(sub, style="dim"), subtitle_align="right",
                 border_style="magenta", padding=(0, 1))


# --- all phases together ---------------------------------------------------

TIMELINE_WIDTH = 40


def summary_panel(t):
    """A `BuildSummary`: start to end, a timeline of the phases,
    the biggest bottlenecks and the stragglers."""
    parts = []
    grid = Table.grid(padding=(0, 2))
    for _ in range(4):
        grid.add_column()
    if t.elapsed is not None:
        grid.add_row(Text("start to end", "dim"),
                     Text(fmt_duration(t.elapsed), style="bold"),
                     Text("from", "dim"),
                     f"{fmt_time(t.started_at)}  to  {fmt_time(t.ended_at)}")
        grid.add_row(Text("in phases", "dim"), fmt_duration(t.in_phases),
                     Text("between phases", "dim"),
                     Text(fmt_duration(t.between),
                          style="yellow" if t.between > 0.1 * t.elapsed else ""))
    cpu = t.cpu_percent
    grid.add_row(Text("worker-hours", "dim"), f"{t.worker_seconds / 3600:,.1f}",
                 Text("worker cpu", "dim"), Text(f"{cpu:.0f}%", style=f"bold {_cpu_color(cpu)}"))
    parts.append(grid)
    if t.host:
        hg = Table.grid(padding=(0, 2))
        for _ in range(6):
            hg.add_column()
        host_row(hg, t.host)
        parts.append(hg)

    if t.timeline:
        t0, span = t.started_at, max(t.elapsed, 1)
        tl = _table("Timeline")
        tl.add_column("phase", style="cyan", no_wrap=True)
        tl.add_column("started", no_wrap=True)
        tl.add_column("finished", no_wrap=True)
        tl.add_column("wall", justify="right", no_wrap=True)
        tl.add_column("", no_wrap=True)
        for ph, s, e, w, done in t.timeline:
            bar = Bar(size=span, begin=s - t0, end=e - t0, width=TIMELINE_WIDTH,
                      color="cyan" if done else "yellow", bgcolor="grey23")
            tl.add_row(ph, fmt_time(s), Text(fmt_time(e), style="" if done else "yellow"),
                       fmt_duration(w), bar)
        parts += [Text(""), tl]
    for a, b, secs in t.gaps:
        parts.append(Text(f"{fmt_duration(secs)} between {a} and {b} -- probably not the "
                          f"same build", style="yellow"))
    for ph, span, w in t.spread_out:
        parts.append(Text(t.spread_note(ph, span, w), style="yellow"))

    if t.bottlenecks:
        bt = _table("Biggest bottlenecks")
        bt.add_column("phase", style="cyan", no_wrap=True)
        bt.add_column("stage", no_wrap=True)
        bt.add_column("elapsed", justify="right", style="bold", no_wrap=True)
        bt.add_column("% of phases", justify="right")
        bt.add_column("", no_wrap=True)
        for ph, name, secs, share in t.bottlenecks:
            bt.add_row(ph, Text(name, style="italic dim" if name.startswith("(") else ""),
                       fmt_duration(secs), f"{share * 100:.1f}%",
                       _bar(share * 100, "red" if share >= 0.25 else "magenta"))
        parts += [Text(""), bt,
                  Text("elapsed: each phase's wall clock shared out by its stages' worker "
                       "time; % of every phase's wall clock added up", style="dim italic")]

    notes = []
    for ph, wait, slow in t.stragglers:
        notes.append(Text.assemble((ph, "cyan"), " waited ", (fmt_duration(wait), "bold red"),
                                   " on its slowest slice",
                                   (f" (slow: {', '.join(map(str, slow))})" if slow else "",
                                    "red")))
    if t.incomplete:
        notes.append(Text(f"not finished: {', '.join(t.incomplete)}", style="yellow"))
    if t.times_estimated:
        notes.append(Text(t.ESTIMATED_TIMES, style="dim italic"))
    if notes:
        parts += [Text(""), *notes]
    return Panel(Group(*parts), title=Text(f"all {len(t.phases)} phases", style="bold green"),
                 title_align="left", border_style="green", padding=(0, 1))


# --- whole reports ----------------------------------------------------------


def render_report(console, report):
    console.print(Rule(Text.assemble(("timing report  ", "bold"), (report.directory, "dim")),
                       align="left", style="dim"))
    if report.no_profiles:
        console.print(Text(report.NO_PROFILES, style="yellow"))
    for s in report.phases:
        console.print(phase_panel(s))
        if s.profile:
            console.print(profile_panel(s.phase, s.profile))
    if report.overall:
        console.print(summary_panel(report.overall))


# for these a lower number is better; for records/s a higher one
LOWER_IS_BETTER = {"wall minutes"}
HIGHER_IS_BETTER = {"records/s"}


def _change(chg, lower_better=None):
    """A signed percentage, green when better, red when worse, dim when
    under 2% or when neither direction is better."""
    text = f"{chg:+.1f}%"
    if lower_better is None or abs(chg) < 2:
        return Text(text, style="dim")
    better = chg < 0 if lower_better else chg > 0
    return Text(text, style="green" if better else "red")


def render_compare(console, comparison):
    console.print(Rule(Text.assemble(("timing comparison  ", "bold"), (comparison.before, "dim"),
                                     ("  →  ", "bold"), (comparison.after, "dim")),
                       align="left", style="dim"))
    if not comparison.phases:
        console.print(Text(comparison.nothing, style="yellow"))
    for c in comparison.phases:
        if c.only_in:
            console.print(Text.assemble((c.phase, "bold cyan"),
                                        (f": only in {c.only_in}", "dim")))
            continue
        m = _table()
        m.add_column("", style="dim")
        m.add_column("before", justify="right")
        m.add_column("after", justify="right", style="bold")
        m.add_column("change", justify="right")
        for label, ka, kb, chg in c.metrics:
            fmt = c.FORMATS[label]
            lower = True if label in LOWER_IS_BETTER else False if label in HIGHER_IS_BETTER else None
            m.add_row(label, fmt.format(ka), fmt.format(kb), _change(chg, lower))
        st = _table("Stages")
        st.add_column("stage", style="cyan", no_wrap=True)
        st.add_column("before hrs", justify="right")
        st.add_column("after hrs", justify="right", style="bold")
        st.add_column("change", justify="right")
        for name, ha, hb, chg in c.stages:
            st.add_row(name, f"{ha:.2f}", f"{hb:.2f}",
                       Text("new", style="magenta") if chg is None else _change(chg, True))
        console.print(Panel(Group(m, Text(""), st), title=Text(c.phase, style="bold cyan"),
                            title_align="left", border_style="cyan", padding=(0, 1)))
