"""Plan the changes that would bring Wikidata's Yale LUX IDs up to date.

    lux wikidata-ids                      # after a build, on the production machine
    lux wikidata-ids --uploads FILE       # another log of what the bot uploaded

Compares the LUX record each Wikidata item is in (the idmap's snapshot and
the merged records) with the Yale LUX ID (P13591) it has on Wikidata, and
writes to the run's directory ``plan.tsv`` (item, add / replace / remove,
old, new, why), ``review.tsv`` (what a person should look at) and
``plan.json`` (the counts). It only reads: nothing is sent to Wikidata.

It refuses unless this machine's ``.env`` has ``LUX_CANONICAL_IDMAP`` set to
the name of the idmap LUX is published from: another machine's YUIDs mean
nothing outside it. Run it once the build it reads is the one LUX serves.
See docs/wikidata-ids.md.
"""

import logging
import os

from lux_pipeline.process import wikidata_ids as ids

from ._handler import BaseHandler, refuse_while_building

logger = logging.getLogger("lux_pipeline")


def uploads_path(cfgs):
    """The bot's log of what it has uploaded: ``<data_dir>/wikidata_ids/uploaded.csv``."""
    return os.path.join(cfgs.data_dir, "wikidata_ids", "uploaded.csv")


class CommandHandler(BaseHandler):
    always_a_run = True

    def add_args(self, ap):
        ap.add_argument("--uploads", default=None,
                        help="The bot's log of the LUX ids it has uploaded "
                             "(default <data_dir>/wikidata_ids/uploaded.csv)")
        ap.add_argument("--max-change", dest="max_change", type=float, default=25,
                        help="The percentage of the values on Wikidata the plan may replace or "
                             "remove before it is marked over the limit (default 25)")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running")

    def process(self, args, rest):
        super().process(args, rest)
        cfgs = self.configs
        ids.check_canonical(cfgs)
        refuse_while_building(cfgs, "wikidata-ids", args.force)
        path = args.uploads or uploads_path(cfgs)
        if not os.path.exists(path):
            raise ids.PlanError(f"no upload log at {path}: without it an id a person removed "
                                f"cannot be told from one never added")
        s = ids.plan(cfgs, cfgs.get_idmap(), cfgs.results["merged"]["recordcache"],
                     ids.read_uploads(path), args.prefix, max_change=args.max_change / 100)
        for line in ids.summary_lines(s, args.prefix):
            logger.info(line)
        if s["over_limit"]:
            raise ids.PlanError(
                f"the plan changes {s['altered_share']:.0%} of the values on Wikidata, more than "
                f"{args.max_change:g}%: check the build and the idmap before using it")
        return s
