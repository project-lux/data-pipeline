"""`lux artifact`'s listing and its summary after making, drawn with Rich:
the nodes `cli/artifact.status_sections` gives as a `rich.tree.Tree` per
section (long states wrap under the guides), coloured by level (red an
error, yellow a warning), the mark by what it needs (✗, a step first, in
its level's colour: a stand-in waiting for a load is a warning, not an
error), the steps under an artifact in cyan; `make_summary` in a panel. ``--no-ui`` prints the same
plain (`status_lines`, `summary_lines`)."""

import sys

from rich.console import Console, Group
from rich.padding import Padding
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.tree import Tree

from .artifact import (BLOCKED, COLUMNS, CURRENT, FAILED, GUIDE, LEFT, MADE, REMAKE, UNKNOWN,
                       duration, mark, name_width, result_mark, status_counts, status_footer,
                       status_sections, summary_head, summary_verdict, walk)

LEVEL_STYLE = {"error": "red", "warning": "yellow"}
MARK_STYLE = {CURRENT: "green", REMAKE: "yellow", BLOCKED: "bold red", UNKNOWN: "dim"}
BLOCKED_WARNING = "bold yellow"
OUTCOME_STYLE = {MADE: "", FAILED: "red", LEFT: "yellow"}
STEP_STYLE = "cyan"
AGE, MAX = 5, 4


def make_console(file=None):
    return Console(file=file or sys.stdout, highlight=False)


def _grid(widths):
    """A borderless row: the name column `widths[0]` wide, the numbers
    right-aligned, the state taking the rest of the line and wrapping."""
    grid = Table.grid(padding=(0, 2))
    grid.add_column(width=widths[0], no_wrap=True)
    for w in widths[1:]:
        grid.add_column(width=w, justify="right", no_wrap=True)
    grid.add_column(ratio=1, overflow="fold")
    return grid


def steps_text(steps, style):
    """`row_steps` as Text lines: the reason in the row's colour, the step
    after an arrow in cyan."""
    out = []
    for why, do in steps:
        if why:
            out.append(Text(why, style=style))
        if do:
            out.append(Text(f"→ {do}", style=STEP_STYLE))
    return out


def mark_style(mark, level):
    """The style of `mark` on a row at `level`: ✗ (a step first) is red
    only for an error, yellow for a warning."""
    if mark == BLOCKED and level == "warning":
        return BLOCKED_WARNING
    return MARK_STYLE.get(mark, "red")


def blocked_style(rows):
    """The style of the ✗ count and footer line: red when any row needing
    a step first is an error, else yellow."""
    errors = any(mark(r) == BLOCKED and r["level"] == "error" for r in rows)
    return MARK_STYLE[BLOCKED] if errors else BLOCKED_WARNING


def node_label(nd, depth, width, rw):
    name = Text(nd["mark"], style=mark_style(nd["mark"], nd["level"]))
    name.append(" ")
    name.append(nd["name"], style="dim" if nd["kind"] == "seen" else "bold")
    if nd.get("tag"):
        name.append(f" ({nd['tag']})", style="dim")
    state_style = "dim" if nd["kind"] == "seen" or not nd["level"] else LEVEL_STYLE[nd["level"]]
    grid = _grid((width - GUIDE * depth, rw, AGE, MAX))
    grid.add_row(name, nd["rows"], nd["age"], nd["max"], Text(nd["text"], style=state_style))
    lines = steps_text(nd["steps"], LEVEL_STYLE.get(nd["level"], ""))
    if not lines:
        return grid
    return Group(grid, *(Padding(line, (0, 0, 0, 2)) for line in lines))


def render_status(console, rows):
    """`ArtifactCache.status` rows: a count, a tree per section, what to run
    next."""
    if not rows:
        console.print("No artifacts configured.")
        return
    c = status_counts(rows)
    head = Text()
    for m, said in ((BLOCKED, "need a step first"), (REMAKE, "to make again"),
                    (CURRENT, "current"), (UNKNOWN, "with no record")):
        if m == UNKNOWN and not c[m]:
            continue
        style = blocked_style(rows) if m == BLOCKED else MARK_STYLE[m]
        head.append(f"{m} {c[m]} {said}", style=style if c[m] else "dim")
        head.append("   ")
    console.print(head)
    sections = status_sections(rows)
    width = name_width(sections)
    rw = max([len(COLUMNS[1])] + [len(nd["rows"]) for _, nodes in sections
                                  for nd, _, _, _ in walk(nodes)])
    for heading, nodes in sections:
        console.print()
        console.print(Text(heading, style="bold underline"))
        columns = _grid((width, rw, AGE, MAX))
        columns.add_row(*COLUMNS)
        console.print(columns, style="dim")
        tree = Tree("", hide_root=True, guide_style="dim")

        def add(parent, nd, depth):
            branch = parent.add(node_label(nd, depth, width, rw))
            for child in nd["children"]:
                add(branch, child, depth + 1)

        for nd in nodes:
            add(tree, nd, 0)
        console.print(tree)
    console.print()
    for line in status_footer(rows):
        style = {BLOCKED: blocked_style(rows).replace("bold ", ""), REMAKE: "yellow",
                 UNKNOWN: "dim"}.get(line[0], "green")
        console.print(Text(line, style=style))


def render_summary(console, summary):
    """`make_summary`: what was made, failed or left, the steps under each,
    then what is still stale, in a panel."""
    results = summary["results"]
    width = max([len(r["name"]) + 2 for r in results] or [0])
    rw = max([len("" if r["rows"] is None else f"{r['rows']:,}") for r in results] or [0])
    body = [Text(summary_head(summary), style="bold"), Text("")]
    for r in results:
        m = result_mark(r)
        name = Text(m, style=mark_style(m, r.get("level", "error")))
        name.append(" " + r["name"], style="bold")
        grid = _grid((width, rw, 7))
        grid.add_row(name, "" if r["rows"] is None else f"{r['rows']:,}",
                     duration(r["seconds"]), Text(r["text"], style=OUTCOME_STYLE[r["outcome"]]))
        body.append(grid)
        body += [Padding(line, (0, 0, 0, 4))
                 for line in steps_text(r["steps"], OUTCOME_STYLE[r["outcome"]])]
    body.append(Text(""))
    for line in summary_verdict(summary):
        body.append(Text(line, style="red" if line.startswith("Still an error") else
                         "yellow" if line.startswith("Still stale") else "green"))
    console.print(Panel(Group(*body), title="lux artifact", title_align="left",
                        border_style="cyan"))
