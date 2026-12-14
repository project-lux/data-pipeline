"""Run a whole build: sheets, artifacts, reconcile, identify, merge, portal, export.

    lux build                                  # every phase, in order
    lux build --clear                          # clear the caches and refs, new token, then build
    lux build --clear --source ycba            # clear only ycba's caches (refs, token as above)
    lux build --max-workers 24 --no-ui         # global options go to every phase
    lux build --from merge                     # pick up again at a phase
    lux build --from identify                  # after a reconcile whose identify failed
    lux build --skip sheets,portal             # leave phases out
    lux build --skip artifacts                 # build with the artifacts as they are
    lux build --dry-run                        # print the steps, run nothing
    lux build --skip-missing-indexes           # reconcile without indexes missing or out of date
    lux build --from merge --resume            # carry on after a merge that stopped
    lux build --no-vacuum                      # identify without vacuuming the idmap

What `run-all.sh` did, as one command. The phases, in order:

    clear      only with --clear: lux clear --source <S> --force (the build's
               --source, default all), lux clear --refs --force, lux new-token [--force]
    sheets     lux artifact --type google_sheets: the curators' sheet, fetched every build
               (they change it between builds), and the stores compiled from it; left out
               when the configuration has no google_sheets record
    artifacts  lux artifact --stale: make every stale artifact again
    reconcile  lux reconcile --source <S> --no-finish [--skip-missing-indexes]
    identify   lux identify [--force] [--no-vacuum], lux metatypes, lux write-refs:
               resolve the identity map from reconcile's assertions (and vacuum it),
               merge the metatypes, write the referenced URIs for merge
    merge      lux merge --source <S> [--resume]
    portal     lux portal [--force]: tag the records the portals need
    export     lux export --type marklogic: the MarkLogic documents

Each step is a separate ``lux`` process, so each phase loads a fresh
configuration and is a run of its own for ``lux watch``, a directory in
the build's: ``<P>/<phase>`` (the clear phase's three steps:
``<P>/clear``, ``<P>/clear-refs``, ``<P>/new-token``; the identify phase's:
``<P>/identify``, ``<P>/metatypes``, ``<P>/write-refs``), where ``P`` is
``--prefix`` or the build's own ``<log_dir>/build-<timestamp>``. A
one-shot step logs to ``<P>/<phase>/driver.log`` and has a record too, so
``lux watch <P>`` follows the build from step to step. The build writes
``<P>/run.json``: its
command line, its phases, the one running now (``current``) and each
step's command, prefix, start, end and exit status (``steps``); every
phase's own record names the build as its ``parent``. Each phase's
command removes what an earlier build left behind (metatypes slice
files, done flags, old export slices) before its workers start. The first step to fail stops the
build. The files the phases hand to each other (``metatypes-*.json``,
``reference_uris.txt``) live under ``temp_dir``, so it may be run from any
directory. Success and failure are appended to
``--status-file`` (default ``<log_dir>/pipeline_process_status.txt``).

Before the first phase the build checks the artifacts (docs/artifacts.md):
one stale enough to be an error (never made, older than its
``errorAgeDays``, a source it is made from not loaded) stops the build from
starting, unless ``--force``; a warning is logged. With the artifacts phase
in the build, only an error making it again cannot mend stops it there (a
source it is made from not configured or not loaded: `ArtifactCache.cannot_make`);
the rest are left to that phase. It comes after sheets, which makes the
sheet and the stores compiled from it, so those are not compiled twice. An
artifact the phase could not make (a service down, a file shrinking by
more than its ``maxShrink``, another build looking to be running) does not
stop the build while what is there is usable: the build checks again, and
stops only on an error (``--force`` carries on even then).
"""

import logging
import os
import shlex
import subprocess
import time
from datetime import datetime

from lux_pipeline import runtime
from lux_pipeline.progress import RunRecord

from ._handler import (PARENT_RUN_ENV, RUN_EXTRA_ENV, BaseHandler, command_argv, default_prefix,
                       ensure_driver_log, finish_record, lux_argv, refuse_while_building,
                       run_extra)

logger = logging.getLogger("lux_pipeline")

# identify is a phase of its own, not reconcile's tail (`lux reconcile`
# without --no-finish): it runs for hours after the last reconcile worker,
# and `lux watch` and the run page should say identify while it does. Run
# alone, `lux build --from identify` is also how a build carries on after
# an identify that failed: the assertions are kept for exactly that.
PHASES = ("clear", "sheets", "artifacts", "reconcile", "identify", "merge", "portal", "export")


# the artifacts a phase makes before anything in the build reads them; the
# artifacts phase (`lux artifact --stale`) makes every stale one
PHASE_ARTIFACTS = {"sheets": ("google_sheets",)}
ALL_ARTIFACTS = "artifacts"
# the sheets phase's artifact: with no record of it, there is no phase
SHEET_ARTIFACT = PHASE_ARTIFACTS["sheets"][0]


def made_by_phases(cfgs, phases):
    """The configured artifacts the build's `phases` make (`PHASE_ARTIFACTS`),
    with the compiled stores made again after them. With the artifacts
    phase, every configured artifact but those making cannot mend
    (`ArtifactCache.cannot_make`)."""
    names = [a for p in phases for a in PHASE_ARTIFACTS.get(p, ()) if a in cfgs.artifacts]
    if ALL_ARTIFACTS in phases:
        names += list(cfgs.artifacts)
    if not names:
        return []
    cache = cfgs.artifacts_cache
    order = cache.make_order(names)
    if ALL_ARTIFACTS in phases:
        order = [a for a in order if not cache.cannot_make(a)]
    return order


def check_artifacts(cfgs, force=False, made_here=(), skip_indexes=False):
    """Log every configured artifact that is stale, and refuse (ValueError)
    when one is an error, unless `force`. An artifact in `made_here` is made
    by one of the build's phases first (the sheets phase makes
    ``google_sheets``), so is only noted. With `skip_indexes`
    (``--skip-missing-indexes``) a source's index that is an error is only
    a warning: reconcile runs without it. Returns the stale rows. The
    datacaches opened to check the artifacts' sources are closed again.
    Making an artifact refuses while a build runs, so every record of the
    build reads the versions the build's record names (`artifact_versions`;
    the sheets phase's are recorded again after it)."""
    cache = cfgs.artifacts_cache
    try:
        rows = [r for r in cache.status() if r["configured"] and r["level"]]
    finally:
        cache.close()
    for r in [r for r in rows if r["name"] in made_here]:
        logger.info(f"artifact {r['name']} ({r['stale']}) is made by this build before it is read")
    rows = [r for r in rows if r["name"] not in made_here]
    for r in rows:
        if r["level"] == "warning":
            logger.warning(f"artifact {r['name']} is stale: {r['stale']}")
        elif skip_indexes and r.get("derived_from"):
            logger.warning(f"index {r['name']} is not usable ({r['stale']}); reconciling without "
                           f"it (--skip-missing-indexes)")
    errors = [r for r in rows if r["level"] == "error"
              and not (skip_indexes and r.get("derived_from"))]
    if errors:
        shown = "; ".join(f"{r['name']} ({r['stale']})" for r in errors)
        if not force:
            raise ValueError(f"artifacts not usable: {shown}. lux artifact --stale makes them "
                             f"again; --force builds without them")
        logger.warning(f"building with --force although artifacts are not usable: {shown}")
    return rows


def artifact_versions(cfgs):
    """``{name: {"generated_at", "md5"}}`` of every configured artifact made,
    for the build's record: which version of each store its records were
    mapped with. ``{}`` when the manifest cannot be read."""
    try:
        return cfgs.artifacts_cache.versions()
    except Exception as e:
        logger.warning(f"artifact versions not recorded: {type(e).__name__}: {e}")
        return {}


class CommandHandler(BaseHandler):
    # the phases load their own configuration; this process only needs the
    # directories, and must not hold the idmap open while identify rewrites it
    needs_configs = False
    # writes its own record, with its phases and steps
    own_record = True

    def add_args(self, ap):
        ap.add_argument("--clear", action="store_true",
                        help="First clear the computed caches of the --source sources "
                             "(every source by default), clear the reference queues and mint "
                             "a new update token")
        ap.add_argument("--from", dest="start", choices=PHASES,
                        help="Start at this phase")
        ap.add_argument("--to", dest="stop", choices=PHASES,
                        help="Stop after this phase")
        ap.add_argument("--skip", default="",
                        help=f"Phases to leave out, separated by commas: {', '.join(PHASES)}")
        ap.add_argument("--profile", action="store_true",
                        help="Pass --profile to reconcile, merge and export")
        ap.add_argument("--skip-missing-indexes", dest="skip_missing_indexes",
                        action="store_true",
                        help="Pass --skip-missing-indexes to reconcile: reconcile without "
                             "the indexes missing or out of date (and do not refuse to start "
                             "on them)")
        ap.add_argument("--no-vacuum", "--no_vacuum", dest="no_vacuum", action="store_true",
                        help="Pass --no-vacuum to identify: do not vacuum the identity map")
        ap.add_argument("--resume", action="store_true",
                        help="Pass --resume to merge: skip what the merged cache already holds "
                             "(after a merge that stopped: --from merge --resume)")
        ap.add_argument("--status-file", dest="status_file",
                        help="Append the outcome here "
                             "(default <log_dir>/pipeline_process_status.txt)")
        ap.add_argument("--dry-run", "--dry_run", dest="dry_run", action="store_true",
                        help="Print the steps and run nothing")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running, or an artifact "
                             "is not usable (and carry on when the artifacts phase leaves "
                             "one so); passed to the steps whose --force only means the "
                             "first (new-token, identify, portal)")

    # --- planning ----------------------------------------------------------

    def phases(self, args):
        """The phases to run, in order, from --clear, --from, --to and --skip."""
        skip = [s.strip() for s in (args.skip or "").split(",") if s.strip()]
        for s in skip:
            if s not in PHASES:
                raise ValueError(f"Unknown phase in --skip: {s} (phases: {', '.join(PHASES)})")
        start = PHASES.index(args.start) if args.start else 0
        stop = PHASES.index(args.stop) if args.stop else len(PHASES) - 1
        if start > stop:
            raise ValueError(f"--from {args.start} comes after --to {args.stop}")
        out = []
        for p in PHASES[start:stop + 1]:
            if p in skip or (p == "clear" and not args.clear):
                continue
            if p == "sheets" and not self.sheet_configured():
                continue
            out.append(p)
        if args.clear and "clear" not in out:
            raise ValueError("--clear, but the clear phase is outside --from / --to / --skip")
        return out

    def sheet_configured(self):
        """Whether the configuration has the sheets phase's artifact record
        (``google_sheets``): none, no sheet, so no sheets phase."""
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        return SHEET_ARTIFACT in (getattr(cfgs, "artifacts", None) or {})

    def lux(self, args, command, *opts, phase=None, workers=True, prefix=None, name=None):
        """argv for one ``lux`` step, with the global options passed on:
        all of them to a phase run by workers, only the log level to a
        one-shot step, and to ``portal`` (its own process pool) the
        worker count too. Every step is a run, the directory
        ``<prefix>/<name>`` in the build's (`name` defaults to the phase,
        then the command), so each is a run to follow: a worker phase's
        workers write their files in it, and every step's driver logs to
        its ``driver.log`` and has a record. `prefix` is the build's own
        (default ``--prefix``)."""
        prefix = prefix or args.prefix
        argv = [*lux_argv(), command, *opts]
        if args.log:
            argv += ["--log", args.log]
        if args.debug:
            argv.append("--debug")
        if workers == "count":
            if args.max_workers > 0:
                argv += ["--max-workers", str(args.max_workers)]
        elif workers:
            if args.max_workers > 0:
                argv += ["--max-workers", str(args.max_workers)]
            if args.max_records > -1:
                argv += ["--max-records", str(args.max_records)]
            if args.engine:
                argv += ["--engine", args.engine]
            if args.no_ui:
                argv.append("--no-ui")
            if args.profile:
                argv.append("--profile")
        if prefix:
            argv += ["--prefix", os.path.join(prefix, name or phase or command)]
        return argv

    def steps(self, args, prefix=None):
        """``[(phase, argv)]`` for the whole run; `prefix` is the build's
        status/log prefix (default ``--prefix``)."""
        source = args.source or "all"
        # --force goes only where it means nothing but "even though a build
        # looks to be running": artifact's, metatypes' and write-refs' also
        # override checks of their own output
        force = ["--force"] if getattr(args, "force", False) else []
        out = []
        for phase in self.phases(args):
            if phase == "clear":
                out += [
                    (phase, self.lux(args, "clear", "--source", source, "--force", workers=False,
                                     prefix=prefix)),
                    (phase, self.lux(args, "clear", "--refs", "--force", workers=False,
                                     prefix=prefix, name="clear-refs")),
                    (phase, self.lux(args, "new-token", *force, workers=False, prefix=prefix)),
                ]
            elif phase == "sheets":
                # made whether or not it is stale: the curators change the sheet
                # between builds. Not --force, as for the artifacts phase
                out.append((phase, self.lux(args, "artifact", "--type", SHEET_ARTIFACT,
                                            workers=False, prefix=prefix, name="sheets")))
            elif phase == "artifacts":
                # not --force: lux artifact's also replaces a file that shrank
                # by more than its maxShrink. A refusal is judged by the build
                # (artifacts_usable), which --force carries past
                out.append((phase, self.lux(args, "artifact", "--stale", workers=False,
                                            prefix=prefix, name="artifacts")))
            elif phase == "reconcile":
                opts = ["--source", source, "--no-finish"]
                if getattr(args, "skip_missing_indexes", False):
                    opts.append("--skip-missing-indexes")
                out.append((phase, self.lux(args, "reconcile", *opts, prefix=prefix)))
            elif phase == "identify":
                opts = [*force]
                if getattr(args, "no_vacuum", False):
                    opts.append("--no-vacuum")
                out += [(phase, self.lux(args, "identify", *opts, workers=False, prefix=prefix))]
                out += [(phase, self.lux(args, command, workers=False, prefix=prefix))
                        for command in ("metatypes", "write-refs")]
            elif phase == "merge":
                opts = ["--source", source]
                if getattr(args, "resume", False):
                    opts.append("--resume")
                out.append((phase, self.lux(args, "merge", *opts, prefix=prefix)))
            elif phase == "portal":
                out.append((phase, self.lux(args, "portal", *force, workers="count",
                                            prefix=prefix)))
            elif phase == "export":
                out.append((phase, self.lux(args, "export", "--type", "marklogic",
                                            prefix=prefix)))
        return out

    @staticmethod
    def step_prefix(argv):
        """The ``--prefix`` a step was given, or None (a one-shot step)."""
        return argv[argv.index("--prefix") + 1] if "--prefix" in argv else None

    # --- running -----------------------------------------------------------

    def step_env(self):
        """The environment a step runs in: this one, plus the build's prefix
        as ``LUX_PARENT_RUN``, which each phase records as its parent."""
        env = dict(os.environ)
        # the build's own record says who started it; its phases' do not
        env.pop(RUN_EXTRA_ENV, None)
        if getattr(self, "build_prefix", None):
            env[PARENT_RUN_ENV] = self.build_prefix
        return env

    def run_step(self, argv):
        """Run one step in the foreground; its exit status."""
        return subprocess.run(argv, env=self.step_env()).returncode

    def record_step(self, phase, argv):
        """Add a step to the build's record as it starts; returns its entry."""
        n = len(lux_argv())            # python -P -m lux_pipeline.cli._entry
        entry = {"phase": phase, "command": argv[n] if len(argv) > n else None,
                 "argv": ["lux", *argv[n:]], "prefix": self.step_prefix(argv),
                 "started": time.time(), "finished": None, "exit": None}
        if self.run_record is not None:
            self.run_record.data["steps"].append(entry)
            self.run_record.update(current=phase)
        return entry

    def end_step(self, entry, code):
        entry["finished"] = time.time()
        entry["exit"] = code
        if self.run_record is not None:
            self.run_record.update()

    def artifacts_usable(self, cfgs, force, step):
        """After an artifacts phase that failed: True when every artifact
        is usable (stale only at the warning level) or `force`, so the
        build carries on with what there is; False to stop it."""
        where = self.step_prefix(step)
        where = f" ({os.path.join(where, 'driver.log')} says why)" if where else ""
        try:
            rows = check_artifacts(cfgs, force,
                                   skip_indexes=getattr(self, "skip_indexes", False))
        except ValueError as e:
            logger.error(f"{e}{where}")
            return False
        why = "--force" if any(r["level"] == "error" for r in rows) else "none is unusable"
        logger.warning(f"not every stale artifact was made again{where}; {why}, so the "
                       f"build carries on with the versions there are")
        return True

    def record(self, path, line):
        if not path:
            return
        try:
            with open(path, "a") as fh:
                fh.write(f"{datetime.now().strftime('%a %b %d %H:%M:%S %Y')} {line}\n")
        except OSError as e:
            logger.warning(f"could not write the status file {path}: {e}")

    def process(self, args, rest):
        super().process(args, rest)
        if args.my_worker > -1:
            raise ValueError("lux build runs every slice itself; --my-worker does not apply")
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        if args.source and args.source not in ("all", "internal"):
            # the phases check the names; catch a typo before clearing anything
            known = set(cfgs.internal) | set(cfgs.external)
            for n in (s.strip() for s in args.source.split(",")):
                if n and n not in known:
                    raise ValueError(f"Unknown source: {n}")
        if not self.sheet_configured() and "sheets" not in (args.skip or ""):
            logger.info(f"no {SHEET_ARTIFACT} record in the configuration: no sheet, so no "
                        f"sheets phase")
        prefix = args.prefix or default_prefix(cfgs, "build")
        steps = self.steps(args, prefix)
        status_file = args.status_file
        if status_file is None and getattr(cfgs, "log_dir", None):
            status_file = os.path.join(cfgs.log_dir, "pipeline_process_status.txt")

        if args.dry_run:
            for phase, step in steps:
                print(f"[{phase}] {shlex.join(step)}")
            return steps

        refuse_while_building(cfgs, "build", args.force)
        self.skip_indexes = bool(getattr(args, "skip_missing_indexes", False))
        check_artifacts(cfgs, args.force, made_by_phases(cfgs, self.phases(args)),
                        skip_indexes=self.skip_indexes)
        self.build_prefix = prefix
        self.run_prefix = None      # a build has no workers of its own to count
        # <prefix>/driver.log: which step is running, and when one failed
        ensure_driver_log(prefix, args.log)
        self.run_record = RunRecord(prefix, "build", command_argv(args), engine=args.engine,
                                    workers=0, sources=[args.source or "all"],
                                    extra={**run_extra(), "phases": self.phases(args),
                                           "current": None, "steps": [],
                                           "artifacts": artifact_versions(cfgs)}).start()
        try:
            current = None
            for phase, step in steps:
                if phase != current:
                    current = phase
                    print(f"=== {phase} ===", flush=True)
                logger.info(f"running: {shlex.join(step)}")
                entry = self.record_step(phase, step)
                code = self.run_step(step)
                if self.run_record is not None and (
                        phase == ALL_ARTIFACTS or (code == 0 and phase in PHASE_ARTIFACTS)):
                    # the versions this phase made are the ones the build reads
                    self.run_record.data["artifacts"] = artifact_versions(cfgs)
                self.end_step(entry, code)
                if code != 0 and phase == ALL_ARTIFACTS and self.artifacts_usable(cfgs, args.force,
                                                                                  step):
                    continue
                if code != 0:
                    self.record(status_file, f"[Error] Error in {phase}")
                    raise RuntimeError(f"build stopped in {phase}: {shlex.join(step)} "
                                       f"exited with {code}")
        except BaseException as e:
            finish_record(self.run_record, e)
            raise
        finish_record(self.run_record)
        self.record(status_file, "[Success] Build was successful")
        print("Build finished")
        return steps
