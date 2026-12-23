"""`lux artifact`'s listing (`_artifact_listing.Listing`) and its summary
after making (`Summary`), drawn with Rich: a `rich.tree.Tree` per section
(long states wrap under the guides), coloured by level (red an error, yellow
a warning), the mark by what it needs (✗, a step first, in its level's
colour: a stand-in waiting for a load is a warning, not an error), the steps
under an artifact in cyan; the summary in a panel. ``--no-ui`` prints the
same plain (their `lines`)."""

from rich.console import Group
from rich.padding import Padding
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich.tree import Tree

from ._artifact_listing import (BLOCKED, COLUMNS, CURRENT, FAILED, GUIDE, LEFT, MADE, REMAKE, UNKNOWN,
                                duration, number)

LEVEL_STYLE = {"error": "red", "warning": "yellow"}
MARK_STYLE = {CURRENT: "green", REMAKE: "yellow", BLOCKED: "bold red", UNKNOWN: "dim"}
BLOCKED_WARNING = "bold yellow"
OUTCOME_STYLE = {MADE: "", FAILED: "red", LEFT: "yellow"}
STEP_STYLE = "cyan"
AGE, MAX = 5, 4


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
    """``[(why, do)]`` as Text lines: the reason in the row's colour, the step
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


def blocked_style(listing):
    """The style of the ✗ count and footer line: red when any row needing
    a step first is an error, else yellow."""
    errors = any(r.mark == BLOCKED and r.level == "error" for r in listing.rows)
    return MARK_STYLE[BLOCKED] if errors else BLOCKED_WARNING


def node_label(node, width, rw):
    seen = node.kind == "seen"
    name = Text(node.mark, style=mark_style(node.mark, node.level))
    name.append(" ")
    name.append(node.name, style="dim" if seen else "bold")
    if node.tag:
        name.append(f" ({node.tag})", style="dim")
    state_style = "dim" if seen or not node.level else LEVEL_STYLE[node.level]
    grid = _grid((width - GUIDE * node.depth, rw, AGE, MAX))
    grid.add_row(name, node.rows, node.age, node.max_age, Text(node.text, style=state_style))
    lines = steps_text(node.steps, LEVEL_STYLE.get(node.level, ""))
    if not lines:
        return grid
    return Group(grid, *(Padding(line, (0, 0, 0, 2)) for line in lines))


def add_node(parent, node, width, rw):
    branch = parent.add(node_label(node, width, rw))
    for child in node.children:
        add_node(branch, child, width, rw)


def render_status(console, listing):
    """A `Listing`: a count, a tree per section, what to run next."""
    if not listing.rows:
        console.print("No artifacts configured.")
        return
    head = Text()
    for m, text in listing.header:
        style = blocked_style(listing) if m == BLOCKED else MARK_STYLE[m]
        head.append(text, style=style if listing.counts[m] else "dim")
        head.append("   ")
    console.print(head)
    width, rw = listing.widths
    for heading, nodes in listing.sections:
        console.print()
        console.print(Text(heading, style="bold underline"))
        columns = _grid((width, rw, AGE, MAX))
        columns.add_row(*COLUMNS)
        console.print(columns, style="dim")
        tree = Tree("", hide_root=True, guide_style="dim")
        for node in nodes:
            add_node(tree, node, width, rw)
        console.print(tree)
    console.print()
    for line in listing.footer:
        style = {BLOCKED: blocked_style(listing).replace("bold ", ""), REMAKE: "yellow",
                 UNKNOWN: "dim"}.get(line[0], "green")
        console.print(Text(line, style=style))


def render_summary(console, summary):
    """A `Summary`: what was made, failed or left, the steps under each,
    then what is still stale, in a panel."""
    width, rw = summary.widths
    body = [Text(summary.head, style="bold"), Text("")]
    for r in summary.results:
        name = Text(r.mark, style=mark_style(r.mark, r.level))
        name.append(" " + r.name, style="bold")
        grid = _grid((width + 2, rw, 7))
        grid.add_row(name, number(r.rows), duration(r.seconds),
                     Text(r.text, style=OUTCOME_STYLE[r.outcome]))
        body.append(grid)
        body += [Padding(line, (0, 0, 0, 4)) for line in steps_text(r.steps, OUTCOME_STYLE[r.outcome])]
    body.append(Text(""))
    for line in summary.verdict:
        body.append(Text(line, style="red" if line.startswith("Still an error") else
                         "yellow" if line.startswith("Still stale") else "green"))
    console.print(Panel(Group(*body), title="lux artifact", title_align="left",
                        border_style="cyan"))
