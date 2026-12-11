"""Build each source's reconciliation indexes from its datacache.

    lux load-index --source lcnaf,lcsh,aat,ulan,wikidata,viaf
    lux load-index --source all            # every source with an indexLoader
    lux load-index --source aat --no-overwrite   # merge over the existing entries
    lux load-index --source lcnaf --my-worker 3 --max-workers 8   # one slice's runs
    lux load-index --source lcnaf --merge-only --max-workers 8    # then merge them

Replaces `manage-data.py --load-index`. A source built from its datacache
is split across every worker: each writes sorted runs of its slice, and
the indexes are then merged from them into new files moved into place,
several at once (process/tasks/index_load_task.py). Viaf and wikidata,
whose loaders read files their ``lux load`` left, are built whole, one
worker each. A source that fails is logged and the rest still build; the
command exits non-zero at the end if any failed.
"""

import logging

from lux_pipeline.process.tasks.index_load_task import IndexLoadManager

from ._handler import CommandHandler as CH

logger = logging.getLogger("lux_pipeline")


class CommandHandler(CH):
    def add_args(self, ap):
        ap.add_argument("--no-overwrite", dest="overwrite", action="store_false",
                        help="Keep the existing index entries and merge the new ones over them")
        ap.add_argument("--merge-only", dest="merge_only", action="store_true",
                        help="Only merge the runs earlier --my-worker runs wrote (same "
                             "--max-workers) into the indexes")
        self.extra_args = {"overwrite": "overwrite", "merge_only": "merge_only"}

    def make_manager(self, wks, args):
        return IndexLoadManager(self.configs, wks, args)

    def process(self, args, rest):
        manager = super().process(args, rest)
        if manager is None:
            return None
        s = manager.summary()
        logger.info(f"indexed {s['sources']} source(s): {s['names']} names, {s['uris']} uris, "
                    f"{s['failed']} failed")
        if s["failed"]:
            raise RuntimeError(f"{s['failed']} index build(s) failed; see the worker logs")
        return manager
