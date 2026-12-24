"""Build, run and check the reference graph, the QLever store incremental updates read.

    lux refgraph build          # qlever index from the refs files (lux export --type refs)
    lux refgraph start          # qlever start --persist-updates
    lux refgraph stop
    lux refgraph status [--json]
    lux refgraph check [--json] # exit 1 on an error

The reference graph (`lux_pipeline.storage.qlever.refgraph`, docs/refgraph.md)
is a QLever index of ``export_merged_recordcache_refs[_<n>].nt.gz`` in
``nt_dir``, in ``LUX_REFGRAPH_DIR`` (default ``<indexes_dir>/refgraph``),
served at ``LUX_REFGRAPH_URL`` (default ``http://localhost:7019``). It
needs ``qlever`` on PATH (``apt install qlever``).

``build`` writes the Qleverfile and runs ``qlever index``, dropping the
updates the server persisted against the previous index; a running server
is stopped first and started again after. It refuses while a build runs
(``--force``). ``check`` reports what stops the graph being used (an
error, exit 1: no qlever, no refs files, never built, stale, a server that
does not answer: what `lux update` refuses) and a server not running (a
warning).
"""

import json
import logging

from lux_pipeline.progress import Runs
from lux_pipeline.storage.qlever.refgraph import ReferenceGraph

from ._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")

ACTIONS = ("build", "start", "stop", "status", "check")


def status_lines(st):
    """`ReferenceGraph.status` as lines of text."""
    lines = [f"qlever:      {st['qlever'] or 'not on PATH (apt install qlever)'}",
             f"directory:   {st['directory']}",
             f"url:         {st['url']}",
             f"refs files:  {len(st['input_files'])} in {st['nt_dir']}"]
    if st["built_at"]:
        lines.append(f"built:       {st['built_at']} from {len(st['built_from'])} file(s)")
    else:
        lines.append("built:       never (lux refgraph build)")
    if st["built_at"]:
        lines.append(f"stale:       {st['stale'] or 'no'}")
    if not st["running"]:
        lines.append("server:      not running (lux refgraph start)")
    elif st["answering"]:
        lines.append(f"server:      answering, {st['triples']:,} triples")
    else:
        lines.append(f"server:      listening, not answering: {st.get('error', '')}")
    return lines


class CommandHandler(BaseHandler):
    group = "stores"
    position = 7
    confirms = ("rebuilds the reference graph from the refs files, dropping every update "
                "made to it since it was last built")

    @classmethod
    def confirm_unless(cls, values):
        return values.get("action") != "build"

    # the configuration is read, nothing built: the graph needs no idmap
    # or cache
    needs_configs = False

    def add_args(self, ap):
        ap.add_argument("action", choices=ACTIONS, help="What to do")
        ap.add_argument("--json", action="store_true",
                        help="status, check: print JSON instead of text")
        ap.add_argument("--force", action="store_true",
                        help="build: run even though a build looks to be running")

    def process(self, args, rest):
        super().process(args, rest)
        cfgs = self.read_configs()
        graph = ReferenceGraph(cfgs)
        action = args.action
        if action == "build":
            Runs.of(cfgs).refuse_while_building("refgraph build", args.force)
            was_running = graph.running()
            if was_running:
                logger.info("reference graph: stopping the server to build")
                graph.stop()
            info = graph.build()
            if was_running:
                graph.start()
            return info
        if action == "start":
            return graph.start()
        if action == "stop":
            return graph.stop()
        if action == "status":
            st = graph.status()
            print(json.dumps(st, indent=2) if args.json else "\n".join(status_lines(st)))
            return st
        problems = graph.check()
        if args.json:
            print(json.dumps([{"level": lvl, "message": msg} for lvl, msg in problems], indent=2))
        elif problems:
            print("\n".join(f"{'ERROR' if lvl == 'error' else 'WARN '} {msg}"
                            for lvl, msg in problems))
        else:
            print(f"reference graph: built, current and answering at {graph.url}")
        if any(lvl == "error" for lvl, _ in problems):
            raise SystemExit(1)
        return problems
