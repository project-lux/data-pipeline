"""Apply the change logs to a built dataset: an incremental update.

    lux update                                 # every step, in order
    lux update --to cascade                    # every step but the export
    lux update --dry-run                       # print the steps, run nothing
    lux update --from reconcile --prefix P     # take up the update at P again from its reconcile
    lux update --max-workers 8 --no-ui         # worker options go to the reconcile and merge steps

What `lux harvest` logged (`<data_dir>/changes/<source>.jsonl`) becomes
changes to the identity map and the merged records, and patch files for the
published exports, without a full build (docs/incremental.md,
docs/update.md). The steps, in order, each a `lux` process and a run of
its own in ``<P>/<step>``:

    changes    lux update --step changes: take every internal source's change
               log (and any an earlier update took and did not finish), fold
               it per record, resolve the deleted records' YUIDs from the
               idmap, empty the reference queues; P/work/changes.json and
               P/work/deleted.json. External sources' logs are moved to done
               unread. Nothing to do ends the update here, successfully.
    reconcile  lux reconcile --work-dir P/work: map the changed records again
               from the datacache, reconcile them and the references they
               lead to; assertions and metatypes in P/work
    identify   lux update --step identify: apply those assertions and the
               deletions to the live idmap (assign_bulk and delete only);
               P/work/identity.json; then fold the reconcile's metatypes
               into <data_dir>/metatypes.json
    merge      lux merge --work-dir P/work --live-idmap: work out the clusters to
               build again (changed, a changed record's, a deleted member's with
               members left, an absorbed YUID's referrers), P/work/to_merge.txt,
               and build them into the merged recordcache as a build does
    cascade    lux update --step cascade: apply the built records to the
               reference graph, then delete the merged records no internal
               record reaches any more; P/work/cascade.jsonl, cascade.json
    export     lux update --step export: the patch files in <exports_dir>/updates/
               (the built records through the MarkLogic mapper, the deleted
               YUIDs, SPARQL Update for the discovery QLever and for the
               reference graph); then the taken change logs moved to done;
               P/work/export.json

``P`` is ``--prefix`` or ``<log_dir>/update-<timestamp>``; every file the
update writes is under ``P/work``, never ``temp_dir``, so a build's files
and an update's never meet. ``P/run.json`` names the steps, the one running
(``current``), the change set's size per source and the counts. Each step
refuses to start when the one before it failed; ``--from`` takes up the
update at ``--prefix`` again.

Refuses to start while a ``lux build`` runs (and ``lux build`` refuses while
an update does; ``--force`` runs anyway), when the reference graph does not
answer or is stale (``lux refgraph build|start``), or when there is no
update token: an update runs only on a built dataset.

Uploads (`lux_pipeline.process.base.uploader`), as ``lux build`` runs them:
after the identify step the idmap's backup uploads (`idmap_backups`: the
map changed), as ``<P>/upload-identify``; after the export step the upload
records whose ``after`` is ``update`` (an `UpdatePatchUploader`: this
update's patch files), as ``<P>/upload-export``. Before the first step
``lux upload --build-check --phases update`` (``<P>/upload-check``)
refuses the update, unless ``--force``, when no upload backs up the idmap
or a ``required`` upload cannot write or is stale. An upload step that
fails is reported, the update carries on, and ends failed.
"""

import logging
import os

from lux_pipeline import runtime
from lux_pipeline.progress import RunRecord

from ._handler import (PARENT_RUN_ENV, add_profile_arg, command_argv, default_prefix,
                       finish_record, refuse_while_building, run_extra)
from ._steps import StepsHandler

logger = logging.getLogger("lux_pipeline")

STEPS = ("changes", "reconcile", "identify", "merge", "cascade", "export")
# the steps `lux update --step` runs in its own process (reconcile is `lux
# reconcile --work-dir`, merge `lux merge --work-dir`)
OWN_STEPS = ("changes", "identify", "cascade", "export")

WORK = "work"
CHANGE_LOG_NOTE = ("the taken change-log files stay in <data_dir>/changes/ until the "
                   "update's export step, its last, has written its files and moves them "
                   "to done/; an update that stops before then leaves them for the next "
                   "to take up again")


def work_dir(prefix):
    """``<prefix>/work``: every file an update writes."""
    return os.path.join(prefix, WORK)


# `ReferenceGraph.check`'s error when the qlever executable is missing:
# needed to build or start the graph, not to query one that answers
QLEVER_MISSING = "qlever is not on PATH"


def check_ready(cfgs):
    """Refuse (RuntimeError) an update of a dataset it cannot update: the
    reference graph not answering, not built, stale (built from refs files
    older than the last build's export) or otherwise unusable
    (`ReferenceGraph.check` errors; ``qlever`` not on PATH only when the
    graph does not answer either), or no update token (no built
    dataset)."""
    from lux_pipeline.process.phases.merge import read_update_token
    from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
    problems = []
    graph = ReferenceGraph(cfgs)
    answers = graph.available()
    for level, msg in graph.check():
        if answers and msg.startswith(QLEVER_MISSING):
            # the server answers: it runs on another host, or was started
            # by hand; an update only queries it
            logger.info(f"reference graph: {msg}; it answers at {graph.url}, so not needed")
            continue
        if level == "error" or msg.startswith("stale"):
            problems.append(f"reference graph: {msg}")
    if not answers and not any(graph.url in p for p in problems):
        problems.append(f"reference graph: it does not answer at {graph.url} "
                        f"(lux refgraph start)")
    try:
        read_update_token(cfgs)
    except (OSError, ValueError) as e:
        problems.append(f"no usable update token ({type(e).__name__}: {e}): an update runs "
                        f"only on a built dataset")
    if problems:
        raise RuntimeError("not updating: " + "; ".join(problems))


class CommandHandler(StepsHandler):
    command = "update"

    def add_args(self, ap):
        ap.add_argument("--from", dest="start", choices=STEPS,
                        help="Start at this step (with the --prefix of the update to take up)")
        ap.add_argument("--to", dest="stop", choices=STEPS, help="Stop after this step")
        ap.add_argument("--skip-missing-indexes", dest="skip_missing_indexes",
                        action="store_true",
                        help="Pass --skip-missing-indexes to reconcile")
        ap.add_argument("--dry-run", "--dry_run", dest="dry_run", action="store_true",
                        help="Print the steps and run nothing")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build or another update looks to be running")
        add_profile_arg(ap)
        # what the update runs as its own steps; not for typing
        ap.add_argument("--step", choices=OWN_STEPS,
                        help="(lux update runs this) Run one step of an update in this "
                             "process, with --work-dir")
        ap.add_argument("--work-dir", "--work_dir", dest="work_dir",
                        help="(with --step) The update's work directory, <prefix>/work")

    # --- planning ----------------------------------------------------------

    def step_names(self, args):
        """The steps to run, in order, from --from and --to."""
        start = STEPS.index(args.start) if args.start else 0
        stop = STEPS.index(args.stop) if args.stop else len(STEPS) - 1
        if start > stop:
            raise ValueError(f"--from {args.start} comes after --to {args.stop}")
        return list(STEPS[start:stop + 1])

    def uploads_after(self, step):
        """The upload records the update runs when `step` is done, by name:
        after identify the idmap's backups (the map changed), after export
        the records whose ``after`` is ``update``."""
        from lux_pipeline.process.base.uploader import UPDATE_PHASE, idmap_backups
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        if step == "identify":
            return sorted(idmap_backups(cfgs))
        return super().uploads_after(UPDATE_PHASE) if step == "export" else []

    def upload_phases(self, args):
        from lux_pipeline.process.base.uploader import UPDATE_PHASE
        return [UPDATE_PHASE]

    def steps(self, args, prefix):
        """``[(step, argv)]`` for the run, the upload steps included."""
        work = work_dir(prefix)
        out = []
        for step in self.step_names(args):
            here = os.path.join(prefix, step)
            if step == "reconcile":
                indexes = ["--skip-missing-indexes"] if args.skip_missing_indexes else []
                argv = self.lux(args, here, "reconcile", "--work-dir", work, "--no-finish",
                                *indexes, workers=True)
            elif step == "merge":
                argv = self.lux(args, here, "merge", "--work-dir", work, "--live-idmap",
                                workers=True)
            else:
                argv = self.lux(args, here, "update", "--step", step, "--work-dir", work)
            out += [(step, argv), *self.upload_step(args, prefix, step)]
        return out

    def upload_again(self, prefix):
        return f"lux upload --type ... --file {prefix} again"

    # --- running -----------------------------------------------------------

    def after_step(self, step, prefix):
        """What a finished step left for the record; True when the update
        has nothing more to do."""
        work = work_dir(prefix)
        from lux_pipeline.process.update.cascade import CASCADE_FILE
        from lux_pipeline.process.update.changes import CHANGES_FILE, DELETED_FILE, read_json
        from lux_pipeline.process.update.identify import IDENTITY_FILE
        from lux_pipeline.process.update.merge import read_merge_list
        rec = self.run_record
        if step == "changes":
            data = read_json(os.path.join(work, CHANGES_FILE))
            deleted = read_json(os.path.join(work, DELETED_FILE))
            sizes = {src: {"changed": len(data["changed"].get(src) or ()),
                           "deleted": len(data["deleted"].get(src) or ())}
                     for src in sorted(set(data["changed"]) | set(data["deleted"]))}
            counts = dict(rec.data.get("counts") or {})
            counts.update(changed=sum(s["changed"] for s in sizes.values()),
                          deleted=sum(s["deleted"] for s in sizes.values()),
                          deleted_members=len(deleted))
            rec.update(changes=sizes, external_changes=data.get("external") or {},
                       counts=counts, change_logs={"taken": data.get("taken") or [],
                                                   "note": CHANGE_LOG_NOTE})
            if not data["changed"] and not deleted:
                rec.update(result="nothing to do", current=None)
                logger.info("nothing to do: the change logs hold no change to act on")
                print("Nothing to do")
                return True
        elif step == "identify":
            ident = read_json(os.path.join(work, IDENTITY_FILE))
            counts = dict(rec.data.get("counts") or {})
            counts.update(clusters=len(ident.get("changed_clusters") or {}),
                          touched=ident.get("touched", 0),
                          new_yuids=len(ident.get("new_yuids") or ()),
                          absorbed=len(ident.get("absorbed") or {}),
                          refused=ident.get("refused", 0))
            rec.update(counts=counts)
        elif step == "merge":
            counts = dict(rec.data.get("counts") or {})
            counts.update(clusters_built=len(read_merge_list(work)))
            rec.update(counts=counts)
        elif step == "cascade":
            casc = read_json(os.path.join(work, CASCADE_FILE))
            counts = dict(rec.data.get("counts") or {})
            counts.update(cascade_deleted=len(casc.get("deleted") or ()),
                          cascade_kept=casc.get("kept", 0),
                          cascade_iterations=casc.get("iterations", 0))
            rec.update(counts=counts)
        elif step == "export":
            from lux_pipeline.process.update.export import EXPORT_FILE
            exp = read_json(os.path.join(work, EXPORT_FILE))
            files = exp.get("files") or {}
            counts = dict(rec.data.get("counts") or {})
            counts.update(exported=exp.get("exported", 0),
                          export_failures=exp.get("export_failures", 0),
                          discovery_failures=exp.get("discovery_failures", 0),
                          export_missing=exp.get("missing", 0),
                          files=len(files))
            change_logs = dict(rec.data.get("change_logs") or {})
            change_logs.update(done=exp.get("change_logs_done") or [],
                               note="moved to done/ by the export step")
            rec.update(counts=counts, exports=files, change_logs=change_logs)
        return False

    def process(self, args, rest):
        super().process(args, rest)
        if args.step:
            return self.process_step(args)
        if args.work_dir:
            raise ValueError("--work-dir goes with --step; the update's is <prefix>/work")
        if args.my_worker > -1:
            raise ValueError("lux update runs every step itself; --my-worker does not apply")
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        prefix = args.prefix or default_prefix(cfgs, "update")
        work = work_dir(prefix)
        steps = self.steps(args, prefix)
        if args.dry_run:
            self.print_steps(args, prefix, steps)
            return steps
        if steps[0][0] != "changes" and not os.path.exists(os.path.join(work, "changes.json")):
            raise ValueError(f"--from {steps[0][0]}: {work} has no changes.json; give the "
                             f"--prefix of the update to take up")

        refuse_while_building(cfgs, "update", args.force)
        check_ready(cfgs)
        self.check_uploads(args, prefix)
        self.start(args, prefix, steps, ["internal"], work_dir=work, changes=None, counts={},
                   change_logs={"taken": [], "note": CHANGE_LOG_NOTE})
        return self.run_steps(args, prefix, steps)

    # --- one step, in this process ----------------------------------------------

    def process_step(self, args):
        """``--step``: run one of the update's own steps here, as a run of
        its own at ``--prefix`` (its record names the step)."""
        step = args.step
        if not args.work_dir:
            raise ValueError("--step needs --work-dir (the update's <prefix>/work)")
        if args.prefix:
            self.run_prefix = args.prefix
            self.run_record = RunRecord(args.prefix, "update", command_argv(args), workers=0,
                                        parent=os.environ.get(PARENT_RUN_ENV) or None,
                                        extra={**run_extra(), "step": step}).start()
        try:
            result = self.run_own_step(step, args.work_dir)
        except BaseException as e:
            finish_record(self.run_record, e)
            raise
        finish_record(self.run_record)
        return result

    def run_own_step(self, step, work):
        cfgs = self.configs or runtime.get_configs()
        if step == "changes":
            from lux_pipeline.process.tasks.reconcile_task import ReconcileManager
            from lux_pipeline.process.update.changes import collect_changes
            queues = ReconcileManager(cfgs, 1)
            result = collect_changes(cfgs, cfgs.get_idmap(), work,
                                     clear_queues=queues.clear_reference_queues)
            if self.run_record is not None:
                self.run_record.update(counts=result["counts"], external=result["external"],
                                       nothing_to_do=result["nothing_to_do"])
            return result
        if step == "identify":
            from lux_pipeline.process.update.changes import DELETED_FILE, read_json
            from lux_pipeline.process.update.identify import apply_assertions, report_lines
            path = os.path.join(work, DELETED_FILE)
            deleted = read_json(path) if os.path.exists(path) else []
            result = apply_assertions(cfgs, cfgs.get_idmap(), work, deleted)
            for line in report_lines(result):
                logger.info(line)
            # where a build's tail merges the metatypes: the update's
            # slices folded into the build's file, its entries kept
            from lux_pipeline.process.reference_manager import ReferenceManager
            ReferenceManager(cfgs, cfgs.get_idmap(), work_dir=work).merge_metatypes(
                into_existing=True)
            return result
        if step == "cascade":
            from lux_pipeline.process.update.cascade import run_cascade
            from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
            result = run_cascade(cfgs, ReferenceGraph(cfgs), cfgs.get_idmap(), work)
            if self.run_record is not None:
                self.run_record.update(counts={"deleted": len(result["deleted"]),
                                               "kept": result["kept"],
                                               "iterations": result["iterations"]})
            return result
        if step == "export":
            from lux_pipeline.process.update.export import export_update
            result = export_update(cfgs, work)
            if self.run_record is not None:
                self.run_record.update(exports=result["files"],
                                       counts={k: result[k] for k in
                                               ("exported", "export_failures",
                                                "discovery_failures", "deleted", "missing")},
                                       change_logs_done=result["change_logs_done"])
            return result
        raise ValueError(f"unknown update step {step}")
