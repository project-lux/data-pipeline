"""Resolve the identity map from the reconcile assertions, then vacuum it.

    lux identify               # after every reconcile slice has finished
    lux identify --no-vacuum
    lux identify --no-snapshot

The first of the three steps between reconcile and merge that `lux
reconcile` runs itself unless told not to (``--no-finish``,
``--my-worker``): ``lux identify``, then ``lux metatypes``, then ``lux
write-refs``. ``lux build`` runs them as its ``identify`` phase. The
assertions are read from ``temp_dir``, so it may be run from any directory.
It is always a run with a directory of its own (``<log_dir>/identify-<time>/``
unless ``--prefix`` names one; `always_a_run`): its log, timing and the links
it refused, each a ``diffs`` event in ``errors/diffs-driver.jsonl``, go there
and never to the working directory.

Runs in this process, never sliced: it is a streaming unix ``sort``
pipeline over every slice's assertions. It refuses while a ``lux`` build is
running (``--force`` overrides): identity resolved from part of the
assertions would rewrite the map from part of the evidence.

Last, it copies the map into its read-only snapshot
(``<indexes_dir>/idmap/<map>.lmdb``, `lux_pipeline.storage.idmap.snapshot`),
which write-refs, merge and portal read instead of Postgres.

The assertion files are deleted only when identify succeeds: one that
fails or is interrupted leaves them, so run ``lux identify`` again rather
than reconcile. (Stop a running one with SIGTERM or Ctrl-C; either is safe.)
"""

import logging

from lux_pipeline.process.phases.identify import (make_snapshot, report_lines, resolve_identity,
                                                  vacuum_idmap)
from lux_pipeline.progress import Runs

from ._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")


class CommandHandler(BaseHandler):
    always_a_run = True

    def add_args(self, ap):
        ap.add_argument("--no-vacuum", "--no_vacuum", dest="no_vacuum", action="store_true",
                        help="Do not vacuum the identity map afterwards")
        ap.add_argument("--no-snapshot", dest="no_snapshot", action="store_true",
                        help="Do not make the idmap's read-only snapshot afterwards "
                             "(merge makes it when it finds none)")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running")

    def process(self, args, rest):
        super().process(args, rest)
        cfgs = self.configs
        Runs.of(cfgs).refuse_while_building("identify", args.force)
        idmap = cfgs.get_idmap()
        stats = resolve_identity(cfgs, idmap)
        # logged, not printed: the step's log is what `lux watch` and the
        # run page show for a build's identify phase
        for line in report_lines(stats):
            logger.info(line)
        if not args.no_vacuum:
            logger.info("Vacuuming the identity map")
            vacuum_idmap(idmap)
            logger.info("Vacuumed")
        if not args.no_snapshot:
            logger.info("Making the idmap snapshot")
            make_snapshot(cfgs, idmap)
        return stats
