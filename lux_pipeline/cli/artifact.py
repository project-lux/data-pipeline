"""Make artifacts again, or list and check them.

    lux artifact                             # every artifact as a tree of stores, with its step
    lux artifact --type getty_replacement_uris
    lux artifact --stale                     # make every stale one again
    lux artifact --all
    lux artifact --source lcnaf,lcsh         # those sources' reconciliation indexes
    lux artifact --check                     # sizes and md5s against the manifest
    lux artifact --type getty_replacement_uris --from-file <data_dir>/getty_replacement_uris.json
    lux artifact --type google_sheets        # the curators' sheet, then the stores made from it
    lux artifact --type google_sheets --read curation.xlsx    # or an export of it
    lux artifact --type ai_links             # an AI artifact: what chai has new since the last pull
    lux artifact --type ai_links --full      # ... or every current value again

An artifact is a file a build reads that a generator makes, or a download
fetches, from a configuration record (``"type": "artifact"``): the Getty
replaced ids, the language type overrides, the Google Sheet's CSVs. Each is
written to ``artifacts_dir`` (default ``<data_dir>/artifacts``) with an
entry in its ``manifest.json`` saying when, by which code and
configuration, and what it should checksum to. A stale artifact is a
warning (older than its record's ``maxAgeDays``, its record changed, a
source it is made from loaded since) or an error (never made, older than
``errorAgeDays``, a source it is made from not loaded). ``lux build``'s
artifacts phase makes the stale ones again; the build refuses to start only
on an error that making it again cannot mend (`ArtifactCache.cannot_make`),
and stops after that phase if one is still an error (docs/artifacts.md).

The listing (docs/artifacts.md, "What lux artifact shows") marks each
artifact by what it needs (current, made again by ``--stale``, or a step
first: `cannot_make`) in a tree of the stores and what they are made from,
with the step that mends each under it; making ends with a summary of what
was made, failed and left, and what is still stale. Drawn with Rich
(`_artifact_view`) unless ``--no-ui``, which prints the same lines plain.

Making one refuses while a build runs (mappers read these files as they
start), and refuses to replace a file whose row count drops by more than
its ``maxShrink``; ``--force`` overrides both. Listing and checking never
refuse. A compiled store (``"artifacts": [members]``) is made after its
members, and making a member makes the stores compiled from it again.
Needs no database, except to check the datacaches of the sources an
artifact names in ``sources``.

A source's reconciliation indexes are artifacts too, derived from its
``indexes`` block: ``lcnaf.reconcile_label``, ``wikidata.reconcile_id``
(docs/artifacts.md, "Source indexes"). They are made first, all at once,
over ``--max-workers`` workers under ``--engine`` (`IndexManager`), with
their workers' logs in the run's directory (``--prefix``, default
``<log_dir>/artifact-<time>``); then the other artifacts, one by one.

``--from-file [FILE=]PATH`` publishes files that exist already as one
artifact (``--type`` naming just it) when its generator cannot make it, the
service it asks being down: a stand-in (`ArtifactCache.stand_in`), better
old data than none. ``FILE=`` says which of the record's files `PATH` is,
needed only when it has more than one; give one for each. The stores
compiled from it are made again. It is a warning until its generator makes
it, so ``lux artifact --stale`` tries again.

``--read PATH`` hands the one ``--type`` artifact's generator a file to read
instead of what it reads by default, for a generator that takes one
(`ArtifactGenerator.reads_file`): the ``google_sheets`` artifact from an
``.xlsx`` workbook or a directory of ``<tab name>.csv`` files, exported
from the sheet, on a machine with no access to it. Unlike ``--from-file``
the generator runs: the artifact is made, not a stand-in, and its manifest
entry's ``from`` names the file and its md5. (``lux sheets --file`` before
2026-12-14.)
"""

import json
import logging
import os

from lux_pipeline import runtime
from lux_pipeline.artifacts.base import ArtifactError, ShrinkError
from lux_pipeline.artifacts.cache import is_index

from ._handler import BaseHandler, default_prefix, ensure_driver_log, refuse_while_building

logger = logging.getLogger("lux_pipeline")


# --- what `lux artifact` shows ----------------------------------------------------------------
#
# The listing is a tree: each store (or artifact with inputs) that nothing else
# is made from, with what it is made from under it, then every artifact that
# is neither. Each artifact is marked by what it needs: ✓ current, ↻
# `--stale` makes it again, ✗ a step first (its `blocked`), · a manifest entry
# with no record; under one that needs a step, why and the step. The nodes
# are data (`status_sections`, `make_summary`), printed plain (`status_lines`,
# `summary_lines`) or by `_artifact_view` with Rich.

CURRENT, REMAKE, BLOCKED, UNKNOWN = "✓", "↻", "✗", "·"
COLUMNS = ("ARTIFACT", "ROWS", "AGE", "MAX", "STATE")
GUIDE = 4      # the width of one level of the tree ("├── ")


def mark(row):
    """What `row` needs, as its mark."""
    if not row.get("configured", True):
        return UNKNOWN
    if not row["level"]:
        return CURRENT
    return BLOCKED if row.get("blocked") else REMAKE


def remakes_only(row):
    """Whether making `row` again is all its step says (`--stale` does it;
    a stand-in's "once its generator can run" too)."""
    remake, do = f"lux artifact --type {row['name']}", row.get("do") or ""
    return do == remake or do.startswith(remake + ",")


def row_text(row):
    """The STATE column of `row`."""
    text = f"{row['level']}: {row['stale']}" if row["level"] else (row.get("note") or "")
    if row.get("load_rows"):
        text += (" " if text else "") + (f"[rows of {row['load_rows']['run']}: "
                                         f"{row['load_rows']['bytes'] / 2**20:,.1f} MB]")
    return text


def row_steps(row):
    """``[(why, do)]`` under `row`: why making it again cannot mend it and
    what does (a member's or input's reason once, as waiting for it: the
    reason and step are under it), or a step beyond making it again."""
    if row.get("blocked"):
        steps, waits = [], []
        for b in row["blocked"]:
            if b.get("via"):
                if b["via"] not in waits:
                    waits.append(b["via"])
            else:
                steps.append((b["why"], b.get("do")))
        return steps + [(f"waits for {w}, which needs a step first", None) for w in waits]
    if row["level"] and row.get("do") and not remakes_only(row):
        return [(None, row["do"])]
    return []


def step_lines(steps):
    """`row_steps` as text lines: the reason, then ``→ step``."""
    out = []
    for why, do in steps:
        if why:
            out.append(why)
        if do:
            out.append(f"→ {do}")
    return out


def _children(row):
    return [(m, None) for m in row.get("artifacts") or []] + \
        [(i, "input") for i in row.get("inputs") or []]


def _cells(row):
    return {"rows": "" if row.get("rows") is None else f"{row['rows']:,}",
            "age": "never" if row.get("age_days") is None else f"{row['age_days']:.0f}d",
            "max": "" if row.get("max_age_days") is None else f"{row['max_age_days']}d"}


def status_sections(rows):
    """`ArtifactCache.status` rows as ``[(heading, [node])]``: the stores
    and what they are made from as trees, then the rest. A node is
    ``{"kind", "name", "tag", "mark", "level", "rows", "age", "max", "text",
    "steps", "children"}``, `kind` ``row``, ``seen`` (shown above: its
    children not again) or ``missing`` (a member or input with no row);
    `steps` is `row_steps`."""
    by = {r["name"]: r for r in rows}
    used = {c for r in rows for c, _ in _children(r)}
    roots = sorted((r for r in rows if r["name"] not in used and _children(r)),
                   key=lambda r: r["name"])
    rest = sorted((r for r in rows if r["name"] not in used and not _children(r)),
                  key=lambda r: r["name"])
    shown = set()

    def node(name, tag, path):
        row = by.get(name)
        base = {"name": name, "tag": tag, "rows": "", "age": "", "max": "", "steps": [],
                "children": []}
        if row is None:
            return {**base, "kind": "missing", "mark": BLOCKED, "level": "error",
                    "text": "error: not configured"}
        if name in shown or name in path:
            return {**base, "kind": "seen", "mark": mark(row), "level": row["level"],
                    "text": "(above)"}
        shown.add(name)
        out = {**base, **_cells(row), "kind": "row", "mark": mark(row), "level": row["level"],
               "text": row_text(row), "steps": row_steps(row)}
        out["children"] = [node(c, t, path | {name}) for c, t in _children(row)]
        return out

    sections = []
    if roots:
        sections.append(("Stores, and what they are made from",
                         [node(r["name"], None, frozenset()) for r in roots]))
    if rest:
        sections.append(("Made from nothing else here" if roots else "Artifacts",
                         [node(r["name"], None, frozenset()) for r in rest]))
    return sections


def walk(nodes, depth=0):
    """``(node, depth, lead, last)`` for every node in `nodes` and below,
    in order: `lead` the guides of its ancestors."""
    def go(nodes, depth, lead):
        for n, nd in enumerate(nodes):
            last = n == len(nodes) - 1
            yield nd, depth, lead, last
            below = "" if depth == 0 else lead + ("    " if last else "│   ")
            yield from go(nd["children"], depth + 1, below)
    yield from go(nodes, depth, "")


def name_label(nd):
    """The ARTIFACT cell of node `nd`, without its guide: mark, name, tag."""
    tag = f" ({nd['tag']})" if nd.get("tag") else ""
    return f"{nd['mark']} {nd['name']}{tag}"


def name_width(sections):
    """The width of the ARTIFACT column, guides included."""
    return max([len(COLUMNS[0])] + [GUIDE * depth + len(name_label(nd))
                                    for _, nodes in sections
                                    for nd, depth, _, _ in walk(nodes)])


def status_counts(rows):
    """``{mark: count}`` of `rows`."""
    counts = {CURRENT: 0, REMAKE: 0, BLOCKED: 0, UNKNOWN: 0}
    for r in rows:
        counts[mark(r)] += 1
    return counts


def status_header(rows):
    c = status_counts(rows)
    parts = [f"{BLOCKED} {c[BLOCKED]} need a step first", f"{REMAKE} {c[REMAKE]} to make again",
             f"{CURRENT} {c[CURRENT]} current"]
    if c[UNKNOWN]:
        parts.append(f"{UNKNOWN} {c[UNKNOWN]} with no record")
    return "   ".join(parts)


def status_footer(rows):
    """What to run next, as lines."""
    c = status_counts(rows)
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


def status_lines(rows):
    """`ArtifactCache.status` rows as plain text: a count, each section's
    tree (`status_sections`), then what to run next."""
    if not rows:
        return ["No artifacts configured."]
    sections = status_sections(rows)
    width = name_width(sections)
    rw = max([len(COLUMNS[1])] + [len(nd["rows"]) for _, nodes in sections
                                  for nd, _, _, _ in walk(nodes)])
    out = [status_header(rows)]
    for heading, nodes in sections:
        out += ["", heading,
                f"{COLUMNS[0]:<{width}}  {COLUMNS[1]:>{rw}}  {COLUMNS[2]:>5}  {COLUMNS[3]:>4}  "
                f"{COLUMNS[4]}"]
        for nd, depth, lead, last in walk(nodes):
            guide = "" if depth == 0 else lead + ("└── " if last else "├── ")
            out.append(f"{guide + name_label(nd):<{width}}  {nd['rows']:>{rw}}  "
                       f"{nd['age']:>5}  {nd['max']:>4}  {nd['text']}".rstrip())
            below = "" if depth == 0 else lead + ("    " if last else "│   ")
            hang = below + ("│   " if nd["children"] else "    ")
            out += [f"{hang}{line}" for line in step_lines(nd["steps"])]
    return out + [""] + status_footer(rows)


# --- after making -----------------------------------------------------------------------------

MADE, FAILED, LEFT = "made", "failed", "left"


def made_result(cache, name):
    """A `MADE` result for artifact `name`, from its manifest entry."""
    entry = cache.entry(name) or {}
    counts = [f.get("rows") for f in entry.get("files", []) if f.get("rows") is not None]
    notes = []
    if entry.get("stand_in"):
        notes.append("a stand-in")
    if entry.get("left_out"):
        notes.append(f"{entry.get('left_out_count') or len(entry['left_out']):,} left out")
    return {"name": name, "outcome": MADE, "rows": sum(counts) if counts else None,
            "seconds": entry.get("seconds"), "text": ", ".join(notes), "steps": []}


def failed_result(name, error, do=None):
    return {"name": name, "outcome": FAILED, "rows": None, "seconds": None,
            "text": error, "steps": [(None, do)] if do else []}


def left_result(row):
    """A `LEFT` result: a stale artifact `--stale` cannot mend (`mendable`),
    with its `level`."""
    return {"name": row["name"], "outcome": LEFT, "level": row["level"],
            "rows": row["rows"], "seconds": None,
            "text": f"left as it is, {row['level']}: {row['stale']}",
            "steps": row_steps(row)}


def make_summary(results, rows):
    """What a run that made artifacts did and what is left: ``{"results",
    "counts", "errors", "warnings", "seconds"}``, `errors` / `warnings` the
    configured artifacts still stale afterwards (`rows`,
    `ArtifactCache.status` read after making), by level."""
    counts = {MADE: 0, FAILED: 0, LEFT: 0}
    for r in results:
        counts[r["outcome"]] += 1
    stale = [r for r in rows if r["configured"] and r["level"]]
    order = (MADE, FAILED, LEFT)
    return {"results": sorted(results, key=lambda r: order.index(r["outcome"])),
            "counts": counts,
            "errors": [r["name"] for r in stale if r["level"] == "error"],
            "warnings": [r["name"] for r in stale if r["level"] == "warning"],
            "seconds": sum(r["seconds"] or 0 for r in results)}


def result_mark(result):
    return CURRENT if result["outcome"] == MADE else BLOCKED


def duration(seconds):
    if seconds is None:
        return ""
    seconds = int(round(seconds))
    return f"{seconds // 3600}:{seconds // 60 % 60:02d}:{seconds % 60:02d}" if seconds >= 3600 \
        else f"{seconds // 60}:{seconds % 60:02d}"


def summary_head(summary):
    c = summary["counts"]
    return (f"{c[MADE]} made   {c[FAILED]} failed   {c[LEFT]} left as they were   "
            f"{duration(summary['seconds'])}")


def summary_verdict(summary):
    """The last lines: what is still stale, and what that means for a build."""
    out = []
    if summary["errors"]:
        out.append(f"Still an error: {', '.join(summary['errors'])}. lux build stops on these "
                   f"(before it starts when making them again cannot mend them, else after its "
                   f"artifacts phase).")
    if summary["warnings"]:
        out.append(f"Still stale, warnings a build runs with: {', '.join(summary['warnings'])}.")
    if not out:
        out.append("Every artifact is current.")
    return out


def summary_lines(summary):
    """`make_summary` as plain text."""
    results = summary["results"]
    out = ["", summary_head(summary)]
    if results:
        width = max(len(r["name"]) for r in results)
        rw = max(len("" if r["rows"] is None else f"{r['rows']:,}") for r in results)
        for r in results:
            rows = "" if r["rows"] is None else f"{r['rows']:,}"
            out.append(f"  {result_mark(r)} {r['name']:<{width}}  {rows:>{rw}}  "
                       f"{duration(r['seconds']):>7}  {r['text']}".rstrip())
            out += [f"      {line}" for line in step_lines(r["steps"])]
    return out + [""] + summary_verdict(summary)


class CommandHandler(BaseHandler):
    # --stale: the stale artifacts left as they are, errors making again
    # cannot mend (`mendable`)
    unmendable = ()
    # --stale: every stale artifact left as it is, warnings too
    left = ()
    # what making did, one result per artifact (`made_result`,
    # `failed_result`, `mendable`'s `LEFT`): the summary after it
    results = ()

    # the configuration is read, not instantiated: no source, cache or idmap
    # is needed to make or list an artifact
    needs_configs = False

    def add_args(self, ap):
        which = ap.add_mutually_exclusive_group()
        # --type is outside the group: with --stale it is "the stale ones and
        # these" (lux build's artifacts phase: every stale one and the sheet)
        ap.add_argument("--type", metavar="NAME[,NAME...]",
                        help="Make these artifacts again (with --stale: these and every "
                             "stale one)")
        which.add_argument("--stale", action="store_true",
                           help="Make every stale artifact again")
        which.add_argument("--all", action="store_true", help="Make every artifact again")
        which.add_argument("--source", metavar="NAME[,NAME...]",
                           help="Make these sources' reconciliation indexes again")
        ap.add_argument("--list", action="store_true",
                        help="List the artifacts (the default with nothing else to do)")
        ap.add_argument("--check", action="store_true",
                        help="Check the files' sizes and md5s against the manifest; "
                             "exit 1 on a mismatch")
        ap.add_argument("--force", action="store_true",
                        help="Make them even while a build runs, or when a file shrinks "
                             "by more than its maxShrink")
        ap.add_argument("--json", action="store_true", help="--list and --check as JSON")
        ap.add_argument("--from-file", dest="from_file", action="append", metavar="[FILE=]PATH",
                        help="Publish this existing file as the --type artifact's file FILE "
                             "instead of running its generator (a stand-in, when what it asks "
                             "is down); once for each of its files")
        ap.add_argument("--read", metavar="PATH",
                        help="Make the --type artifact with its generator reading this file "
                             "instead of what it reads by default (google_sheets: an .xlsx "
                             "workbook or a directory of <tab name>.csv files)")
        ap.add_argument("--full", action="store_true",
                        help="An AI artifact (AiResults): pull every current value from chai "
                             "again instead of updating the copy with what is new")

    def process(self, args, rest):
        super().process(args, rest)
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        cache = cfgs.artifacts_cache
        making = bool(args.type or args.stale or args.all or args.source or args.from_file
                      or args.read)
        rich = not (getattr(args, "no_ui", False) or args.json)
        if making:
            self.results = []
            try:
                self.make(cfgs, cache, args)
            finally:
                try:
                    if self.results:
                        self.show_summary(make_summary(self.results, cache.status()), rich)
                finally:
                    cache.close()
        if args.list or not (making or args.check):
            rows = cache.status()
            if args.json:
                print(json.dumps(rows, indent=2))
            elif rich:
                from ._artifact_view import render_status
                from ._view import make_console
                render_status(make_console(), rows)
            else:
                print("\n".join(status_lines(rows)))
        if args.check:
            problems = cache.check()
            if args.json:
                print(json.dumps(problems, indent=2))
            elif problems:
                for p in problems:
                    print(f"{p['artifact']}: {p['path'] or ''} {p['problem']}".replace("  ", " "))
            else:
                print(f"Every file matches {cache.manifest_path}.")
            if problems:
                raise SystemExit(1)

    @staticmethod
    def show_summary(summary, rich):
        if rich:
            from ._artifact_view import render_summary
            from ._view import make_console
            render_summary(make_console(), summary)
        else:
            print("\n".join(summary_lines(summary)))

    def make(self, cfgs, cache, args):
        if args.type and (args.all or args.source):
            raise ArtifactError(f"--type goes with --stale, not with "
                                f"{'--all' if args.all else '--source'}")
        if args.stale and (args.from_file or args.read):
            raise ArtifactError(f"{'--from-file' if args.from_file else '--read'} makes the "
                                f"one --type artifact, not --stale")
        if args.from_file:
            if args.read:
                raise ArtifactError("--read makes the artifact from a file; --from-file "
                                    "publishes its files as they are: give one")
            return self.from_files(cfgs, cache, args)
        params = self.read_params(cache, args) if args.read else {}
        if getattr(args, "full", False):
            params = self.full_params(cache, args, params)
        if args.type:
            names = [n.strip() for n in args.type.split(",") if n.strip()]
            unknown = [n for n in names if n not in cache.records]
            if unknown:
                raise ArtifactError(f"no artifact record {', '.join(unknown)}; configured: "
                                    f"{', '.join(sorted(cache.records)) or 'none'}")
            if args.stale:
                # one make order, so a store of both is compiled once
                names = [n for n in self.mendable(cache) if n not in names] + names
                self.left = [n for n in self.left if n not in names]
        elif args.source:
            names = []
            for source in (s.strip() for s in args.source.split(",") if s.strip()):
                if source not in cfgs.internal and source not in cfgs.external \
                        and source not in cfgs.results:
                    raise ValueError(f"Unknown source: {source}")
                found = list(cfgs.source_index_names(source).values())
                if not found:
                    raise ArtifactError(f"source {source} has no indexes block")
                names += found
        elif args.stale:
            names = self.mendable(cache)
        else:
            names = sorted(cache.records)
        unmendable = list(getattr(self, "unmendable", []))
        if not names:
            if unmendable:
                raise ArtifactError(f"not made: {', '.join(unmendable)}")
            logger.info("No artifacts to make" + (": none is stale" if args.stale else ""))
            return
        refuse_while_building(cfgs, "artifact", args.force)
        # a store of what is made is made again, but not one --stale left:
        # making it cannot mend it (`mendable`)
        left = set(getattr(self, "left", ()))
        order = [n for n in cache.make_order(names) if n not in left]
        added = [n for n in order if n not in names]
        if added:
            logger.info(f"Also making {', '.join(added)}: made from what is made")
        indexes = [n for n in order if is_index(cache.record(n))]
        failed = self.make_indexes(cfgs, cache, indexes, args) if indexes else []
        self.make_all(cache, [n for n in order if n not in indexes], args.force,
                      unmendable + failed, params)

    @staticmethod
    def read_params(cache, args):
        """``--read PATH``: ``{name: {"file": path}}`` for the one ``--type``
        artifact, whose generator must take a file (`reads_file`)."""
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if len(names) != 1:
            raise ArtifactError("--read needs --type naming the one artifact to make from it")
        name = names[0]
        if name not in cache.records:
            raise ArtifactError(f"no artifact record {name}; configured: "
                                f"{', '.join(sorted(cache.records)) or 'none'}")
        if not getattr(cache.generator_class(name), "reads_file", None):
            raise ArtifactError(f"artifact {name}'s generator reads no file it is given: "
                                f"--read does not apply")
        if not os.path.exists(args.read):
            raise ArtifactError(f"--read {args.read}: no such file or directory")
        return {name: {"file": os.path.abspath(args.read)}}

    @staticmethod
    def full_params(cache, args, params):
        """``--full``: ``{"full": True}`` added to the params of each
        ``--type`` artifact, every one an AI artifact (`AiResults`)."""
        from lux_pipeline.artifacts.ai import AiResults
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if not names:
            raise ArtifactError("--full needs --type naming the AI artifacts to pull again")
        params = dict(params)
        for name in names:
            if name not in cache.records:
                raise ArtifactError(f"no artifact record {name}; configured: "
                                    f"{', '.join(sorted(cache.records)) or 'none'}")
            if not issubclass(cache.generator_class(name), AiResults):
                raise ArtifactError(f"artifact {name} is not an AI artifact: --full does not apply")
            params[name] = {**params.get(name, {}), "full": True}
        return params

    def mendable(self, cache):
        """``--stale``: the stale artifacts making again can mend. One it
        cannot (`ArtifactCache.cannot_make`: a stand-in index fed by a load
        that has not written rows yet) is logged and left; one of those that
        is an error is a failure once the rest are made."""
        names, unmendable, self.left = [], [], []
        for r in cache.status():
            if not (r["configured"] and r["level"]):
                continue
            why = cache.cannot_make(r["name"])
            if not why:
                names.append(r["name"])
                continue
            say = logger.error if r["level"] == "error" else logger.warning
            say(f"artifact {r['name']} left as it is ({r['level']}: {r['stale']}): making it "
                f"again cannot mend it: {'; '.join(why)}")
            self.left.append(r["name"])
            self.record_results([left_result(r)])
            if r["level"] == "error":
                unmendable.append(r["name"])
        self.unmendable = unmendable
        return names

    def make_indexes(self, cfgs, cache, names, args):
        """Make the index artifacts `names` at once, over every worker
        (`IndexManager`); the names not made."""
        from lux_pipeline.process.tasks.index_task import IndexManager
        workers = args.max_workers if getattr(args, "max_workers", 0) > 0 else cfgs.max_workers
        prefix = args.prefix or default_prefix(cfgs, "artifact")
        ensure_driver_log(prefix, getattr(args, "log", "INFO"))
        logger.info(f"index workers' logs: {prefix} (lux watch {prefix})")
        manager = IndexManager(cfgs, workers, args, names=names, force=args.force)
        result = manager.process(cache, getattr(args, "engine", None) or "mp", prefix, None)
        if result["made"]:
            logger.info(f"indexes made: {', '.join(result['made'])}")
        self.record_results([made_result(cache, n) for n in result["made"]] +
                            [failed_result(n, why) for n, why in result["failed"].items()])
        return list(result["failed"])

    def record_results(self, results):
        if isinstance(getattr(self, "results", None), list):
            self.results += results

    def from_files(self, cfgs, cache, args):
        """``--from-file``: publish the files as the one ``--type`` artifact
        (`ArtifactCache.stand_in`), then make the stores compiled from it."""
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if len(names) != 1:
            raise ArtifactError("--from-file needs --type naming the one artifact the files are")
        name = names[0]
        if name not in cache.records:
            raise ArtifactError(f"no artifact record {name}; configured: "
                                f"{', '.join(sorted(cache.records)) or 'none'}")
        want = cache.files(name)
        paths = {}
        for given in args.from_file:
            rel, sep, path = given.partition("=")
            if not sep:
                if len(want) != 1:
                    raise ArtifactError(f"artifact {name} has the files {', '.join(want)}: say "
                                        f"which {given} is, as FILE=PATH")
                rel, path = want[0], given
            if rel not in want:
                raise ArtifactError(f"artifact {name} has no file {rel}; its files: "
                                    f"{', '.join(want)}")
            if rel in paths:
                raise ArtifactError(f"--from-file gives {rel} twice")
            paths[rel] = path
        refuse_while_building(cfgs, "artifact", args.force)
        cache.stand_in(name, paths, force=args.force)
        self.record_results([made_result(cache, name)])
        stores = cache.make_order([name])[1:]
        # a store with another member not made yet waits for it, as making
        # that member makes the store (stand-ins given one after the other);
        # so does an artifact reading another input not made yet
        waiting = [s for s in stores if cache.needed_problems(s)]
        for s in waiting:
            logger.warning(f"artifact {s} not made yet: {'; '.join(cache.needed_problems(s))}")
        stores = [s for s in stores if s not in waiting]
        if stores:
            logger.info(f"Also making {', '.join(stores)}: made from {name}")
            self.make_all(cache, stores, args.force)

    def make_all(self, cache, order, force, failed=(), params=None):
        """Make each of `order` in turn; raise naming those not made (and
        `failed`, made before and not). What a failed one is a member or
        input of is made from the files it has from before, when it has any
        that can be used (`ArtifactCache.needed_problem`), else not made.
        `params` is ``{name: generator params}`` (``--read``)."""
        failed = list(failed)
        for name in order:
            without = [(kind, m) for kind, names in
                       (("member", cache.members(name)), ("input", cache.inputs(name)))
                       for m in names if m in failed]
            blocked = [f"its {kind} {m}" for kind, m in without
                       if cache.needed_problem(kind, m, name)]
            if blocked:
                logger.error(f"artifact {name} not made: {', '.join(blocked)} was not made")
                failed.append(name)
                self.record_results([failed_result(name, f"{', '.join(blocked)} was not made")])
                continue
            for kind, m in without:
                logger.warning(f"artifact {name}: its {kind} {m} was not made again; using the "
                               f"one of {cache.entry(m)['generated_at'][:10]}")
            try:
                cache.make(name, force=force, params=(params or {}).get(name))
            except Exception as e:
                logger.error(f"artifact {name} not made: {type(e).__name__}: {e}")
                failed.append(name)
                do = (f"check why it shrank; if that is right: lux artifact --type {name} --force"
                      if isinstance(e, ShrinkError) else None)
                self.record_results([failed_result(name, f"{type(e).__name__}: {e}", do)])
            else:
                self.record_results([made_result(cache, name)])
        if failed:
            raise ArtifactError(f"not made: {', '.join(failed)}")
