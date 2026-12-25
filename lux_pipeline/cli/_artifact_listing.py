"""What `lux artifact` shows: `Listing`, every artifact, and `Summary`, what
a run that made some did.

The listing is a tree: each store (or artifact with inputs) that nothing
else is made from, with what it is made from under it, then every artifact
that is neither. Each artifact is marked by what it needs: ✓ current, ↻
`--stale` makes it again, ✗ a step first (its `blocked`), · a manifest entry
with no record; under one that needs a step, why and the step.

Both print themselves plain (`lines`: ``--no-ui``); `_artifact_view` draws
them with Rich.
"""

from dataclasses import dataclass, field

CURRENT, REMAKE, BLOCKED, UNKNOWN = "✓", "↻", "✗", "·"
COLUMNS = ("ARTIFACT", "ROWS", "AGE", "MAX", "STATE")
GUIDE = 4      # the width of one level of the tree ("├── ")

MADE, FAILED, LEFT = "made", "failed", "left"


def step_lines(steps):
    """``[(why, do)]`` as text lines: the reason, then ``→ step``."""
    out = []
    for why, do in steps:
        if why:
            out.append(why)
        if do:
            out.append(f"→ {do}")
    return out


def number(n):
    return "" if n is None else f"{n:,}"


def duration(seconds):
    if seconds is None:
        return ""
    seconds = int(round(seconds))
    return f"{seconds // 3600}:{seconds // 60 % 60:02d}:{seconds % 60:02d}" if seconds >= 3600 \
        else f"{seconds // 60}:{seconds % 60:02d}"


class Row:
    """One artifact as the listing says it: a row of `ArtifactCache.status`."""

    def __init__(self, status):
        self.status = status
        self.name = status["name"]
        self.level = status["level"]

    @property
    def mark(self):
        """What it needs."""
        if not self.status.get("configured", True):
            return UNKNOWN
        if not self.level:
            return CURRENT
        return BLOCKED if self.status.get("blocked") else REMAKE

    @property
    def only_remake(self):
        """Whether making it again is all its step says (`--stale` does it;
        a stand-in's "once its generator can run" too)."""
        remake, do = f"lux artifact --type {self.name}", self.status.get("do") or ""
        return do == remake or do.startswith(remake + ",")

    @property
    def state(self):
        """The STATE column."""
        text = f"{self.level}: {self.status['stale']}" if self.level else (self.status.get("note") or "")
        rows = self.status.get("load_rows")
        if rows:
            text += (" " if text else "") + f"[rows of {rows['run']}: {rows['bytes'] / 2**20:,.1f} MB]"
        return text

    @property
    def steps(self):
        """``[(why, do)]`` under it: why making it again cannot mend it and
        what does (a member's or input's reason once, as waiting for it: the
        reason and step are under it), or a step beyond making it again."""
        blocked = self.status.get("blocked")
        if blocked:
            waits = dict.fromkeys(b["via"] for b in blocked if b.get("via"))
            return [(b["why"], b.get("do")) for b in blocked if not b.get("via")] + \
                [(f"waits for {w}, which needs a step first", None) for w in waits]
        if self.level and self.status.get("do") and not self.only_remake:
            return [(None, self.status["do"])]
        return []

    @property
    def made_from(self):
        """``[(name, tag)]``: its members, then its inputs (tagged)."""
        return [(m, None) for m in self.status.get("artifacts") or []] + \
            [(i, "input") for i in self.status.get("inputs") or []]

    @property
    def rows(self):
        return number(self.status.get("rows"))

    @property
    def age(self):
        days = self.status.get("age_days")
        return "never" if days is None else f"{days:.0f}d"

    @property
    def max_age(self):
        days = self.status.get("max_age_days")
        return "" if days is None else f"{days}d"


@dataclass
class Node:
    """A line of the tree and what is under it: an artifact (`kind`
    ``row``), one shown above (``seen``: what it is made from not again) or
    a member or input with no row (``missing``). `lead` is the guides of
    the nodes it is under, `last` whether it is the last under its parent."""
    kind: str
    name: str
    mark: str
    level: str | None
    text: str
    tag: str | None = None
    rows: str = ""
    age: str = ""
    max_age: str = ""
    steps: list = field(default_factory=list)
    children: list = field(default_factory=list)
    depth: int = 0
    lead: str = ""
    last: bool = True

    @property
    def label(self):
        """The ARTIFACT cell without its guide: mark, name, tag."""
        return f"{self.mark} {self.name}" + (f" ({self.tag})" if self.tag else "")

    @property
    def guide(self):
        return "" if self.depth == 0 else self.lead + ("└── " if self.last else "├── ")

    @property
    def below(self):
        """The guides of what is under it."""
        return "" if self.depth == 0 else self.lead + ("    " if self.last else "│   ")

    def place(self, depth=0, lead="", last=True):
        """Set where it and all under it are in the tree."""
        self.depth, self.lead, self.last = depth, lead, last
        for n, child in enumerate(self.children, 1):
            child.place(depth + 1, self.below, n == len(self.children))
        return self

    def walk(self):
        """It and every node under it, in order."""
        yield self
        for child in self.children:
            yield from child.walk()


class Listing:
    """Every artifact, from `ArtifactCache.status`: a count (`header`), the
    trees (`sections`: ``[(heading, [Node])]``) and what to run next
    (`footer`)."""

    def __init__(self, status):
        self.rows = [Row(s) for s in status]
        self.counts = {CURRENT: 0, REMAKE: 0, BLOCKED: 0, UNKNOWN: 0}
        for row in self.rows:
            self.counts[row.mark] += 1
        self._by_name = {row.name: row for row in self.rows}
        self._shown = set()
        self.sections = self._sections()

    def _sections(self):
        used = {name for row in self.rows for name, _ in row.made_from}
        tops = sorted((r for r in self.rows if r.name not in used), key=lambda r: r.name)
        # the trees first: what is in one is said there, and after it as seen
        trees = [self._node(r.name) for r in tops if r.made_from]
        rest = [self._node(r.name) for r in tops if not r.made_from]
        out = []
        if trees:
            out.append(("Stores, and what they are made from", trees))
        if rest:
            out.append(("Made from nothing else here" if trees else "Artifacts", rest))
        for _, nodes in out:
            for node in nodes:
                node.place()
        return out

    def _node(self, name, tag=None):
        row = self._by_name.get(name)
        if row is None:
            return Node("missing", name, BLOCKED, "error", "error: not configured", tag)
        if name in self._shown:
            return Node("seen", name, row.mark, row.level, "(above)", tag)
        self._shown.add(name)
        return Node("row", name, row.mark, row.level, row.state, tag, rows=row.rows, age=row.age,
                    max_age=row.max_age, steps=row.steps,
                    children=[self._node(n, t) for n, t in row.made_from])

    def nodes(self):
        return [n for _, tops in self.sections for top in tops for n in top.walk()]

    @property
    def widths(self):
        """The widths of the ARTIFACT column, guides included, and of ROWS."""
        nodes = self.nodes()
        return (max([len(COLUMNS[0])] + [GUIDE * n.depth + len(n.label) for n in nodes]),
                max([len(COLUMNS[1])] + [len(n.rows) for n in nodes]))

    @property
    def header(self):
        """``[(mark, text)]``: how many need what."""
        said = {BLOCKED: "need a step first", REMAKE: "to make again", CURRENT: "current",
                UNKNOWN: "with no record"}
        return [(m, f"{m} {self.counts[m]} {text}") for m, text in said.items()
                if m != UNKNOWN or self.counts[m]]

    @property
    def footer(self):
        """What to run next, as lines."""
        c = self.counts
        out = []
        if c[BLOCKED]:
            out.append(f"{BLOCKED} {c[BLOCKED]}: do the step under each first; lux artifact --stale "
                       f"leaves them, and lux build refuses to start on one that is an error")
        if c[REMAKE]:
            out.append(f"{REMAKE} {c[REMAKE]}: lux artifact --stale makes them again")
        if c[UNKNOWN]:
            out.append(f"{UNKNOWN} {c[UNKNOWN]}: in the manifest with no configuration record")
        if not (c[BLOCKED] or c[REMAKE]):
            out.append("Every artifact is current.")
        return out

    def lines(self):
        """It all as plain text."""
        if not self.rows:
            return ["No artifacts configured."]
        width, rw = self.widths
        out = ["   ".join(text for _, text in self.header)]
        for heading, tops in self.sections:
            out += ["", heading, f"{COLUMNS[0]:<{width}}  {COLUMNS[1]:>{rw}}  {COLUMNS[2]:>5}  "
                                 f"{COLUMNS[3]:>4}  {COLUMNS[4]}"]
            for n in (n for top in tops for n in top.walk()):
                out.append(f"{n.guide + n.label:<{width}}  {n.rows:>{rw}}  {n.age:>5}  "
                           f"{n.max_age:>4}  {n.text}".rstrip())
                hang = n.below + ("│   " if n.children else "    ")
                out += [f"{hang}{line}" for line in step_lines(n.steps)]
        return out + [""] + self.footer


@dataclass
class Result:
    """What a run did with one artifact: `outcome` is `MADE`, `FAILED` or
    `LEFT` (stale, and `--stale` cannot mend it: `level` says how stale)."""
    name: str
    outcome: str
    text: str = ""
    rows: int | None = None
    seconds: float | None = None
    steps: list = field(default_factory=list)
    level: str = "error"

    @classmethod
    def made(cls, cache, name):
        """From its manifest entry."""
        entry = cache.artifact(name).entry or {}
        counts = [f["rows"] for f in entry.get("files", []) if f.get("rows") is not None]
        notes = []
        if entry.get("stand_in"):
            notes.append("a stand-in")
        if entry.get("left_out"):
            notes.append(f"{entry.get('left_out_count') or len(entry['left_out']):,} left out")
        return cls(name, MADE, ", ".join(notes), sum(counts) if counts else None,
                   entry.get("seconds"))

    @classmethod
    def failed(cls, name, error, do=None):
        return cls(name, FAILED, error, steps=[(None, do)] if do else [])

    @classmethod
    def left(cls, status):
        """From its row of `ArtifactCache.status`."""
        return cls(status["name"], LEFT, f"left as it is, {status['level']}: {status['stale']}",
                   status["rows"], steps=Row(status).steps, level=status["level"])

    @property
    def mark(self):
        return CURRENT if self.outcome == MADE else BLOCKED


class Summary:
    """What a run that made artifacts did (`results`) and what is left:
    `errors` and `warnings`, the configured artifacts still stale in
    `status` (`ArtifactCache.status` read after making)."""

    def __init__(self, results, status):
        order = (MADE, FAILED, LEFT)
        self.results = sorted(results, key=lambda r: order.index(r.outcome))
        self.counts = {o: sum(r.outcome == o for r in results) for o in order}
        self.seconds = sum(r.seconds or 0 for r in results)
        stale = [s for s in status if s["configured"] and s["level"]]
        self.errors = [s["name"] for s in stale if s["level"] == "error"]
        self.warnings = [s["name"] for s in stale if s["level"] == "warning"]

    @property
    def head(self):
        c = self.counts
        return (f"{c[MADE]} made   {c[FAILED]} failed   {c[LEFT]} left as they were   "
                f"{duration(self.seconds)}")

    @property
    def verdict(self):
        """The last lines: what is still stale, and what that means for a
        build."""
        out = []
        if self.errors:
            out.append(f"Still an error: {', '.join(self.errors)}. lux build stops on these "
                       f"(before it starts when making them again cannot mend them, else after its "
                       f"artifacts phase).")
        if self.warnings:
            out.append(f"Still stale, warnings a build runs with: {', '.join(self.warnings)}.")
        return out or ["Every artifact is current."]

    @property
    def widths(self):
        """The widths of the names and of the row counts."""
        return (max([len(r.name) for r in self.results] or [0]),
                max([len(number(r.rows)) for r in self.results] or [0]))

    def lines(self):
        """It all as plain text."""
        width, rw = self.widths
        out = ["", self.head]
        for r in self.results:
            out.append(f"  {r.mark} {r.name:<{width}}  {number(r.rows):>{rw}}  "
                       f"{duration(r.seconds):>7}  {r.text}".rstrip())
            out += [f"      {line}" for line in step_lines(r.steps)]
        return out + [""] + self.verdict
