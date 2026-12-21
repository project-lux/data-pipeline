"""Merge the sources' records into one record per identity, then the references.

    lux merge --source all --max-workers 24          # every internal source, then the references
    lux merge --source all --resume                  # skip what the merged cache already holds
    lux merge --source all --live-idmap              # read the idmap in Postgres, not its snapshot
    lux merge --source all --no-refs                 # records only, no references pass
    lux merge --only-refs --max-workers 24           # only the references pass
    lux merge --source ycba --recid obj/123 --no-ui  # chosen records: one worker, no references pass
    lux merge --source all --my-worker 3 --max-workers 24 --no-ui   # one slice, shell-orchestrated
    lux merge --work-dir P/work --live-idmap         # an update's clusters (lux update runs it)

Replaces `run-merge.py` and `merge_parallel.sh`. `--source all` is every
internal source, as `run-merge.py --all`. Run it after `lux identify`,
`lux metatypes` and `lux write-refs` (or a `lux reconcile` that ran them):
the references pass reads ``<temp_dir>/reference_uris.txt``. See
`lux_pipeline.process.tasks.merge_task` for what is checked before the
workers start, and for ``--work-dir``, the merge step of `lux update`.
"""

from lux_pipeline.process.tasks.merge_task import MergeManager

from ._handler import CommandHandler as CH
from ._handler import add_profile_arg, enable_profiling


class CommandHandler(CH):
    def add_args(self, ap):
        ap.add_argument("--recid", help="Comma-separated identifiers to merge, from one source; "
                                        "runs one worker and no references pass")
        ap.add_argument("--no-refs", "--norefs", dest="no_refs", action="store_true",
                        help="Records only: skip the references pass")
        ap.add_argument("--only-refs", "--onlyrefs", dest="only_refs", action="store_true",
                        help="Only the references pass; ignores --source")
        ap.add_argument("--resume", action="store_true",
                        help="Skip records and references the merged cache already holds")
        ap.add_argument("--live-idmap", dest="live_idmap", action="store_true",
                        help="Read the identity map in Postgres, not its snapshot "
                             "(which is otherwise made first when missing or stale)")
        ap.add_argument("--work-dir", "--work_dir", dest="work_dir",
                        help="An update's work directory (lux update runs this): work out "
                             "the clusters the update affected (DIR/to_merge.txt) and build "
                             "them, the references pass reading DIR/reference_uris.txt "
                             "instead of temp_dir's; always the live idmap; ignores --source")
        add_profile_arg(ap)
        self.extra_args = {"recid": "recid", "no_refs": "no_refs", "only_refs": "only_refs",
                           "resume": "resume", "live_idmap": "live_idmap",
                           "work_dir": "work_dir"}

    def resolve_sources(self, args):
        """``all`` is every internal source; the rest as for every
        command. With ``--work-dir``, every internal source (the update's
        list says which records)."""
        if getattr(args, "work_dir", None):
            return list(self.configs.internal.keys())
        if (args.source or self.default_source) == "all":
            return list(self.configs.internal.keys())
        return super().resolve_sources(args)

    def make_manager(self, wks, args):
        enable_profiling(args)
        return MergeManager(self.configs, wks, args)
