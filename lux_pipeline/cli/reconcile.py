"""Reconcile the sources' records and the references they lead to.

    lux reconcile --source all --max-workers 24           # every internal source; then identify, metatypes, write-refs
    lux reconcile --source all --max-workers 24 --new-token
    lux reconcile --source ycba --recid obj/123 --no-ui   # chosen records: one worker, no finishing steps
    lux reconcile --source all --no-refs                  # records only, no references pass
    lux reconcile --source all --fresh                    # after lux clear: map without looking in the recordcache
    lux reconcile --baseline                              # the global terms a new idmap needs;
                                                          # then lux identify, before anything else
    lux reconcile --source all --my-worker 3 --max-workers 24 --no-ui --no-finish   # one slice, shell-orchestrated
    lux reconcile --work-dir P/work                       # an update's changed records (lux update runs it)

Replaces `run-reconcile.py` and `reconcile_parallel.sh`, and, once every
worker has finished, `run-identify.py`, `merge-metatypes.py` and
`manage-data.py --write-refs`. `--source all` is every internal source, as
`run-reconcile.py --all`: the external records are reached through
references. See `lux_pipeline.process.tasks.reconcile_task` for when the
finishing steps are skipped, and for ``--work-dir``, the reconcile step
of `lux update`.
"""

from lux_pipeline.process.tasks.reconcile_task import ReconcileManager, changed_records

from ._handler import CommandHandler as CH
from ._handler import add_profile_arg, enable_profiling


class CommandHandler(CH):
    def add_args(self, ap):
        ap.add_argument("--recid", help="Comma-separated identifiers to reconcile, from one "
                                        "source; runs one worker and skips the finishing steps")
        ap.add_argument("--no-refs", "--norefs", dest="no_refs", action="store_true",
                        help="Records only: skip the references pass")
        ap.add_argument("--new-token", "--new_token", dest="new_token", action="store_true",
                        help="Mint this build's idmap update token before starting")
        ap.add_argument("--baseline", action="store_true",
                        help="Only the global terms a new idmap needs (aat, then wikidata); "
                             "ignores --source and --recid, skips the finishing steps: "
                             "run `lux identify` straight after it")
        ap.add_argument("--no-finish", "--no_finish", dest="no_finish", action="store_true",
                        help="Skip identify, metatypes and write-refs after the workers")
        ap.add_argument("--skip-missing-indexes", dest="skip_missing_indexes", action="store_true",
                        help="Reconcile without the indexes missing or out of date (a "
                             "partial build); otherwise one stops the run before it starts")
        ap.add_argument("--fresh", action="store_true",
                        help="The sources' recordcaches were just cleared: map each record "
                             "without looking for it in the recordcache first (lux build "
                             "--clear passes it). Safe without, only slower: a record "
                             "already there is mapped again")
        ap.add_argument("--work-dir", "--work_dir", dest="work_dir",
                        help="An update's work directory (lux update runs this): reconcile "
                             "the changed records its changes.json lists, each mapped again "
                             "from the datacache, with the assertions and metatypes written "
                             "there instead of temp_dir; empties the reference queues first, "
                             "ignores --source, never runs the finishing steps")
        add_profile_arg(ap)
        self.extra_args = {"recid": "recid", "no_refs": "no_refs", "new_token": "new_token",
                           "baseline": "baseline", "no_finish": "no_finish",
                           "skip_missing_indexes": "skip_missing_indexes", "fresh": "fresh",
                           "work_dir": "work_dir"}

    def resolve_sources(self, args):
        """``all`` is every internal source; the rest as for every
        command. With ``--work-dir``, the sources whose records changed."""
        if getattr(args, "work_dir", None):
            return list(changed_records(args.work_dir))
        if (args.source or self.default_source) == "all":
            return list(self.configs.internal.keys())
        return super().resolve_sources(args)

    def make_manager(self, wks, args):
        enable_profiling(args)
        return ReconcileManager(self.configs, wks, args)
