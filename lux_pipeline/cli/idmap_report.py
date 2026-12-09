"""Report on a subsidiary identity map: what it took from its master, and what it has decided since.

    lux idmap-report                                  # summary of the configured idmap
    lux idmap-report --map idmap_sub                  # another map
    lux idmap-report --diff                           # every URI that differs from the master, TSV
    lux idmap-report --diff --kind swapped --out diverged.tsv
    lux idmap-report --changes --since 2026-09-01     # the audit trail, oldest first
    lux idmap-report --changes --op merge --op remint

scripts/idmap-subsidiary-report.py as a command. A subsidiary map
(`lux_pipeline.storage.idmap.subsidiary`) starts from its master's
identities and keeps every decision made on top of them in its own tables;
this says what those decisions are. The summary counts what was copied in
from the master, what has diverged (swapped, added, removed, and any key
with no baseline), the YUIDs minted here and the changes logged. ``--diff``
lists each diverged URI with the master's YUID and this map's, derived from
the snapshot of what the master said, so it is right whatever happened to
the audit trail; ``--changes`` lists that trail itself, in order.

Read-only, and the master is read-only always. Both the summary and
``--diff`` read the whole map: on a large one they take a while. One URI's
standing is ``lux show <ref>``'s; ``lux counts --map`` marks which maps are
subsidiaries; ``lux pg-maintain --vacuum --map NAME`` vacuums the map's
tables, its snapshot and trail included. A map that is not a subsidiary is
refused, saying what it is.
"""

import sys

from lux_pipeline import runtime

from . import _targets as targets
from ._handler import BaseHandler

DIFF_COLS = ("kind", "uri", "master_yuid", "local_yuid")
CHANGE_COLS = ("id", "ts", "op", "uri", "old_yuid", "new_yuid")
KINDS = ("swapped", "added", "removed", "unseen")


def write_tsv(rows, cols, fh):
    """A header and one line per row; returns the row count. A tab inside a
    value would shift every column after it, so it becomes a space."""
    fh.write("\t".join(cols) + "\n")
    n = 0
    for row in rows:
        fh.write("\t".join("" if row.get(c) is None else str(row[c]).replace("\t", " ")
                           for c in cols) + "\n")
        n += 1
    return n


def summary_lines(name, store, s):
    """The summary as lines, from `IdMap.divergence_summary`."""
    return [
        f"{name}: subsidiary identity map in {store.table} (master: {store.master_name})",
        f"  copied in : {s['uris_asked']:,} URIs asked ({s['master_misses']:,} unknown to "
        f"the master), {s['classes_copied']:,} classes",
        f"  diverged  : {s['swapped']:,} swapped, {s['added']:,} added, "
        f"{s['removed']:,} removed" + (f", {s['unseen']:,} with no baseline"
                                       if s["unseen"] else ""),
        f"  new YUIDs : {s['yuids_minted_here']:,}",
        f"  logged    : {s['logged']:,} changes",
    ]


def subsidiary_store(cfgs, name):
    """Map `name`'s store; ``ValueError`` when there is no such map or it is
    not a subsidiary."""
    if name not in cfgs.map_stores:
        raise ValueError(f"No map called {name!r} (maps: {', '.join(sorted(cfgs.map_stores))})")
    store = targets.map_store(cfgs, name)
    if not hasattr(store, "iter_divergence"):
        raise ValueError(f"{name!r} is not a subsidiary identity map: it is "
                         f"{type(store).__module__}.{type(store).__name__}")
    return store


class CommandHandler(BaseHandler):
    # only the one map is built
    needs_configs = False

    def add_args(self, ap):
        ap.add_argument("--map", dest="map_name", default=None,
                        help="The subsidiary map (default the configured idmap, idmap_name)")
        ap.add_argument("--diff", action="store_true",
                        help="List every URI whose identity differs from the master's (TSV)")
        ap.add_argument("--kind", choices=KINDS,
                        help="With --diff: only this kind of divergence")
        ap.add_argument("--changes", action="store_true",
                        help="List the audit trail, oldest first (TSV)")
        ap.add_argument("--since", default=None,
                        help="With --changes: only entries at or after this time")
        ap.add_argument("--op", action="append", default=None,
                        help="With --changes: only this operation; repeatable")
        ap.add_argument("-o", "--out", default=None,
                        help="Write the TSV here instead of to the terminal")

    def process(self, args, rest):
        super().process(args, rest)
        if args.diff and args.changes:
            raise ValueError("--diff and --changes are two reports: ask for one")
        if args.kind and not args.diff:
            raise ValueError("--kind applies to --diff")
        if (args.since or args.op) and not args.changes:
            raise ValueError("--since and --op apply to --changes")
        if args.out and not (args.diff or args.changes):
            raise ValueError("--out writes --diff or --changes")
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        name = args.map_name or cfgs.idmap_name
        store = subsidiary_store(cfgs, name)
        if not (args.diff or args.changes):
            s = store.divergence_summary()
            # print is the command's result
            print("\n".join(summary_lines(name, store, s)))
            return s
        if args.diff:
            rows = store.iter_divergence()
            if args.kind:
                rows = (r for r in rows if r["kind"] == args.kind)
            cols, what = DIFF_COLS, "divergences"
        else:
            rows = store.iter_changes(since=args.since, ops=args.op)
            cols, what = CHANGE_COLS, "changes"
        if not args.out:
            return write_tsv(rows, cols, sys.stdout)
        with open(args.out, "w") as fh:
            n = write_tsv(rows, cols, fh)
        print(f"{n:,} {what} -> {args.out}")
        return n
