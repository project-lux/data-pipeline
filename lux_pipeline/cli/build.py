"""Run a whole build: artifacts, reconcile, identify, merge, portal, export.

    lux build                                  # every phase, in order
    lux build --clear                          # clear the caches and refs, new token, then build
    lux build --clear --source ycba            # clear only ycba's caches (refs, token as above)
    lux build --max-workers 24 --no-ui         # global options go to every phase
    lux build --from merge                     # pick up again at a phase
    lux build --from identify                  # after a reconcile whose identify failed
    lux build --skip portal,export             # leave phases out
    lux build --skip artifacts                 # build with the artifacts as they are
    lux build --dry-run                        # print the steps, run nothing
    lux build --skip-missing-indexes           # reconcile without indexes missing or out of date
    lux build --from merge --resume            # carry on after a merge that stopped
    lux build --no-vacuum                      # identify without vacuuming the idmap

What `run-all.sh` did, as one command. The phases, in order:

    clear      only with --clear: lux clear --source <S> --force (the build's
               --source, default all), lux clear --refs --force, lux new-token [--force]
    artifacts  lux artifact --stale --type google_sheets: make every stale artifact
               again, and the curators' sheet whether or not it is stale (they change it
               between builds; no --type when the configuration has no google_sheets
               record), each store compiled from them once
    reconcile  lux reconcile --source <S> --no-finish [--fresh] [--skip-missing-indexes]
               (--fresh with --clear: the recordcaches are empty, so map without looking)
    identify   lux identify [--force] [--no-vacuum], lux metatypes, lux write-refs:
               resolve the identity map from reconcile's assertions (and vacuum it),
               merge the metatypes, write the referenced URIs for merge
    merge      lux merge --source <S> [--resume]
    portal     lux portal [--force]: tag the records the portals need
    export     lux export --type marklogic, --type refs,nt, --format lmdb:
               the MarkLogic documents, the merged records' reference graph
               (N-Triples in nt_dir, the data an incremental update reads), the
               discovery QLever's N-Triples and the LMDB distribution store (what
               the uploads after this phase send)

Each step is a separate ``lux`` process, so each phase loads a fresh
configuration and is a run of its own for ``lux watch``, a directory in
the build's: ``<P>/<phase>`` (the clear phase's three steps:
``<P>/clear``, ``<P>/clear-refs``, ``<P>/new-token``; the identify phase's:
``<P>/identify``, ``<P>/metatypes``, ``<P>/write-refs``; the export
phase's: ``<P>/export``, ``<P>/export-triples``, ``<P>/export-lmdb``), where ``P`` is
``--prefix`` or the build's own ``<log_dir>/build-<timestamp>``. A
one-shot step logs to ``<P>/<phase>/driver.log`` and has a record too, so
``lux watch <P>`` follows the build from step to step. The build writes
``<P>/run.json``: its
command line, its phases, the one running now (``current``) and each
step's command, prefix, start, end and exit status (``steps``); every
phase's own record names the build as its ``parent``. Each phase's
command removes what an earlier build left behind (metatypes slice
files, old export slices) before its workers start. The first step to fail stops the
build. The files the phases hand to each other (``metatypes-*.json``,
``reference_uris.txt``) live under ``temp_dir``, so it may be run from any
directory. Success and failure are appended to
``--status-file`` (default ``<log_dir>/pipeline_process_status.txt``). A
build that gets to its end writes ``lux timing-report``, as plain text, to
``<log_dir>/timing-report.txt``, in place of the last one's.

Before the first phase the build checks the artifacts (docs/artifacts.md):
one stale enough to be an error (never made, older than its
``errorAgeDays``, a source it is made from not loaded) stops the build from
starting, unless ``--force``; a warning is logged. With the artifacts phase
in the build, only an error making it again cannot mend stops it there (a
source it is made from not configured or not loaded: `ArtifactCache.cannot_make`);
the rest are left to that phase. An
artifact the phase could not make (a service down, a file shrinking by
more than its ``maxShrink``, another build looking to be running) does not
stop the build while what is there is usable: the build checks again, and
stops only on an error (``--force`` carries on even then).

A build that reconciles without clearing every source's caches (no
``--clear``, or ``--clear --source`` narrower than all) is refused, unless
``--force``, when the stores applied as records are mapped
(`MAPPING_STORES`: entity_judgments, rule_tables, record_fixes) differ from
the versions the last build that reconciled read, as its record names them:
reconcile maps only the records its recordcache does not hold, so the rest
would keep the old judgments, rules and fixes. Checked before the first
phase and again after the artifacts phase. With no earlier build's record
under ``log_dir``, or one naming no versions, nothing is compared.

Uploads (`lux_pipeline.process.base.uploader`): when a phase is done, the
build runs the upload records whose ``after`` names it, as one step,
``lux upload --type A,B`` in ``<P>/upload-<phase>`` (the idmap's backup
after identify). One that fails is logged and the build carries on (what
it built is still good), then ends failed, naming it. Before the first
phase, ``lux upload --build-check --phases ...`` (``<P>/upload-check``)
refuses the build, unless ``--force``, when no upload backs up the idmap,
or a ``required`` upload cannot write to its destination or is stale (the
idmap changed since its latest backup: ``lux upload --type idmap_backup``
first); another upload the build runs that cannot write is a warning.
"""

import glob
import logging
import os
from datetime import datetime

from lux_pipeline import runtime
from lux_pipeline.process.utils import timing_report
from lux_pipeline.progress import RUN_DEPTH, read_run

from ._handler import default_prefix, refuse_while_building
from ._steps import StepsHandler

logger = logging.getLogger("lux_pipeline")

# identify is a phase of its own, not reconcile's tail (`lux reconcile`
# without --no-finish): it runs for hours after the last reconcile worker,
# and `lux watch` and the run page should say identify while it does. Run
# alone, `lux build --from identify` is also how a build carries on after
# an identify that failed: the assertions are kept for exactly that.
PHASES = ("clear", "artifacts", "reconcile", "identify", "merge", "portal", "export")


# where a build that reached its end leaves `lux timing-report`, in log_dir
TIMING_REPORT = "timing-report.txt"
# the phase that makes the artifacts (`lux artifact --stale`) before anything
# in the build reads them
ALL_ARTIFACTS = "artifacts"
# the curators' sheet, which that phase makes every build, stale or not
SHEET_ARTIFACT = "google_sheets"


def made_by_phases(cfgs, phases):
    """The configured artifacts the build's `phases` make: with the
    artifacts phase, every one but those making cannot mend
    (`ArtifactCache.cannot_make`), in the order they are made."""
    if ALL_ARTIFACTS not in phases or not cfgs.artifacts:
        return []
    cache = cfgs.artifacts_cache
    return [a for a in cache.make_order(list(cfgs.artifacts)) if not cache.cannot_make(a)]


def check_artifacts(cfgs, force=False, made_here=(), skip_indexes=False):
    """Log every configured artifact that is stale, and refuse (ValueError)
    when one is an error, unless `force`. An artifact in `made_here` is made
    by the build's artifacts phase first, so is only noted. With `skip_indexes`
    (``--skip-missing-indexes``) a source's index that is an error is only
    a warning: reconcile runs without it. Returns the stale rows. The
    datacaches opened to check the artifacts' sources are closed again.
    Making an artifact refuses while a build runs, so every record of the
    build reads the versions the build's record names (`artifact_versions`;
    recorded again after the artifacts phase)."""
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
    mapped with; each of the `MAPPING_STORES` also has ``content``, the
    digest of its entries (`stores.base.content_digest`), which a store
    compiled again from the same members keeps. ``{}`` when the manifest
    cannot be read."""
    try:
        cache = cfgs.artifacts_cache
        out = cache.versions()
        entries = cache.entries()
    except Exception as e:
        logger.warning(f"artifact versions not recorded: {type(e).__name__}: {e}")
        return {}
    from lux_pipeline.artifacts.stores.base import content_digest
    for name in MAPPING_STORES:
        files = [f.get("path") for f in (entries.get(name) or {}).get("files") or []]
        if name not in out or len(files) != 1:
            continue
        try:
            out[name]["content"] = content_digest(cache.file_path(files[0]))
        except Exception as e:
            logger.warning(f"{name}: its entries could not be read for the build's record: "
                           f"{type(e).__name__}: {e}")
    return out


# The stores applied as each record is mapped (`Mapper.post_mapping`:
# judgments, rules, then record fixes), so a record in a recordcache carries
# the versions it was mapped with. Reconcile maps only what its recordcache
# does not hold: without a full --clear a changed store reaches only new
# records. (pairs is read by reconcile and identify, which a build runs
# over every record, and record_fixes again by merge's final transform.)
MAPPING_STORES = ("entity_judgments", "rule_tables", "record_fixes")


def full_clear(args):
    """Whether the build's clear phase empties every source's recordcache:
    --clear with no --source narrower than all."""
    return bool(args.clear) and (args.source or "all") == "all"


def previous_build(log_dir, exclude=None):
    """``(prefix, record)`` of the newest build under `log_dir` (to
    `RUN_DEPTH`; not `exclude`) whose reconcile phase started, or None:
    the last build that mapped records."""
    found = []
    for depth in range(1, RUN_DEPTH + 1):
        pattern = os.path.join(glob.escape(log_dir), *(["*"] * depth), "run.json")
        for fn in glob.glob(pattern):
            prefix = os.path.dirname(fn)
            if exclude and os.path.abspath(prefix) == os.path.abspath(exclude):
                continue
            rec = read_run(prefix)
            if not rec or rec.get("command") != "build":
                continue
            started = [s.get("started") for s in rec.get("steps") or []
                       if s.get("phase") == "reconcile" and s.get("started")]
            if started:
                found.append((max(started), prefix, rec))
    if not found:
        return None
    _, prefix, rec = max(found, key=lambda f: f[0])
    return prefix, rec


def mapping_changes(before, now):
    """The `MAPPING_STORES` whose entries differ between two
    `artifact_versions` (``content``): made, made again with other entries,
    or gone. Not ``generated_at`` or the file's md5: a store compiled again
    from the same members (the sheet is fetched every build) has not
    changed. None when either names a store without its ``content`` (a
    record from before builds kept it, or a file that could not be read):
    nothing to compare."""
    for versions in (before, now):
        if any(v and "content" not in v for n, v in versions.items() if n in MAPPING_STORES):
            return None
    def content(versions, name):
        return (versions.get(name) or {}).get("content")
    return [n for n in MAPPING_STORES if content(before, n) != content(now, n)]


def check_mapped_versions(cfgs, args, versions, exclude=None):
    """Refuse (ValueError, unless --force) a build that would reconcile
    over recordcaches mapped with other versions of the `MAPPING_STORES`
    than `versions`, the ones it reads: the stored records would keep the
    old judgments, rules and fixes. Compared with the last build's record
    (`previous_build`); with no such record, or one naming no versions,
    there is nothing to compare and the build goes ahead. Returns the
    changed stores."""
    if full_clear(args):
        return []
    log_dir = getattr(cfgs, "log_dir", None)
    prev = previous_build(log_dir, exclude) if log_dir and os.path.isdir(log_dir) else None
    if prev is None or not prev[1].get("artifacts"):
        logger.info("no earlier build's artifact versions to compare: not checking that the "
                    "records were mapped with the stores this build reads")
        return []
    prefix, rec = prev
    changed = mapping_changes(rec["artifacts"], versions)
    if changed is None:
        logger.info(f"the build {prefix} did not record its stores' entries: not checking "
                    f"that the records were mapped with the stores this build reads")
        return []
    if not changed:
        return []
    msg = (f"{', '.join(changed)} changed since the build {prefix} mapped the records the "
           f"recordcaches hold; reconcile maps only records it does not have, so those would "
           f"keep the old versions")
    if not args.force:
        cleared = (" (--clear with --source clears only those sources)" if args.clear else "")
        raise ValueError(f"{msg}. lux build --clear maps every record again{cleared}; "
                         f"--force builds with them as they are")
    logger.warning(f"{msg}; building with --force")
    return changed


class CommandHandler(StepsHandler):
    command = "build"
    # where success and failure are appended, once it runs
    status_file = None
    skip_indexes = False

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
                        help="Run even though a build looks to be running, an artifact "
                             "is not usable (and carry on when the artifacts phase leaves "
                             "one so), or the stores applied as records are mapped changed "
                             "since the last build mapped them; passed to the steps whose "
                             "--force only means the first (new-token, identify, portal)")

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
            out.append(p)
        if args.clear and "clear" not in out:
            raise ValueError("--clear, but the clear phase is outside --from / --to / --skip")
        return out

    def sheet_configured(self):
        """Whether the configuration has the sheet's artifact record
        (``google_sheets``): none, no sheet, so the artifacts phase makes
        only what is stale."""
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        return SHEET_ARTIFACT in (getattr(cfgs, "artifacts", None) or {})

    def upload_phases(self, args):
        return self.phases(args)

    step_names = upload_phases

    def steps(self, args, prefix):
        """``[(phase, argv)]`` for the whole run. Each step runs in the
        directory of its name in the build's, the phase's unless the phase
        has several."""
        source = args.source or "all"
        # --force goes only where it means nothing but "even though a build
        # looks to be running": artifact's, metatypes' and write-refs' also
        # override checks of their own output
        force = ["--force"] if getattr(args, "force", False) else []
        out = []

        def add(phase, command, *opts, name=None, workers=False):
            out.append((phase, self.lux(args, os.path.join(prefix, name or command), command,
                                        *opts, workers=workers)))

        for phase in self.phases(args):
            if phase == "clear":
                add(phase, "clear", "--source", source, "--force")
                add(phase, "clear", "--refs", "--force", name="clear-refs")
                add(phase, "new-token", *force)
            elif phase == "artifacts":
                # the sheet whether or not it is stale: the curators change it
                # between builds. One lux artifact, so a store compiled from the
                # sheet and from something stale is compiled once.
                # Not --force: lux artifact's also replaces a file that shrank
                # by more than its maxShrink. A refusal is judged by the build
                # (artifacts_usable), which --force carries past. The worker
                # count: index artifacts are made over every worker
                # (IndexManager)
                sheet = ["--type", SHEET_ARTIFACT] if self.sheet_configured() else []
                add(phase, "artifact", "--stale", *sheet, name="artifacts", workers="count")
            elif phase == "reconcile":
                # identify is the next phase, a process of its own
                opts = ["--source", source, "--no-finish"]
                if args.clear:
                    # the clear phase emptied the recordcaches: map without
                    # looking a record up first
                    opts.append("--fresh")
                if getattr(args, "skip_missing_indexes", False):
                    opts.append("--skip-missing-indexes")
                add(phase, "reconcile", *opts, workers=True)
            elif phase == "identify":
                vacuum = ["--no-vacuum"] if getattr(args, "no_vacuum", False) else []
                add(phase, "identify", *force, *vacuum)
                add(phase, "metatypes")
                add(phase, "write-refs")
            elif phase == "merge":
                resume = ["--resume"] if getattr(args, "resume", False) else []
                add(phase, "merge", "--source", source, *resume, workers=True)
            elif phase == "portal":
                add(phase, "portal", *force, workers="count")
            elif phase == "export":
                add(phase, "export", "--type", "marklogic", workers=True)
                # the reference graph an incremental update reads, and the
                # discovery QLever's N-Triples, from one reading of the
                # merged records
                add(phase, "export", "--type", "refs,nt", name="export-triples", workers=True)
                # the LMDB distribution store: with the N-Triples, what the
                # uploads after this phase send
                add(phase, "export", "--format", "lmdb", name="export-lmdb", workers=True)
            out += self.upload_step(args, prefix, phase)
        return out

    def artifacts_usable(self, cfgs, force, step):
        """After an artifacts phase that failed: True when every artifact
        is usable (stale only at the warning level) or `force`, so the
        build carries on with what there is; False to stop it."""
        where = f" ({os.path.join(self.step_prefix(step), 'driver.log')} says why)"
        try:
            rows = check_artifacts(cfgs, force, skip_indexes=self.skip_indexes)
        except ValueError as e:
            logger.error(f"{e}{where}")
            return False
        why = "--force" if any(r["level"] == "error" for r in rows) else "none is unusable"
        logger.warning(f"not every stale artifact was made again{where}; {why}, so the "
                       f"build carries on with the versions there are")
        return True

    def status(self, line):
        """Append `line` to the status file."""
        if not self.status_file:
            return
        try:
            with open(self.status_file, "a") as fh:
                fh.write(f"{datetime.now().strftime('%a %b %d %H:%M:%S %Y')} {line}\n")
        except OSError as e:
            logger.warning(f"could not write the status file {self.status_file}: {e}")

    # --- as the steps run --------------------------------------------------

    def cfgs(self):
        return self.configs or runtime.get_configs(instantiate=False)

    def before_step(self, args, step):
        """Before reconcile, the stores' versions again when the artifacts
        phase may have made them again."""
        if step != "reconcile" or ALL_ARTIFACTS not in self.phases(args):
            return
        try:
            check_mapped_versions(self.cfgs(), args, self.run_record.data.get("artifacts") or {},
                                  exclude=self.own_prefix)
        except ValueError:
            self.status("[Error] Stores changed since the last build mapped the records")
            raise

    def step_ended(self, step):
        # the versions the artifacts phase made are the ones the build reads
        if step == ALL_ARTIFACTS and self.run_record is not None:
            self.run_record.data["artifacts"] = artifact_versions(self.cfgs())

    def carry_on(self, args, step, argv):
        return step == ALL_ARTIFACTS and self.artifacts_usable(self.cfgs(), args.force, argv)

    def finished(self):
        log_dir = getattr(self.cfgs(), "log_dir", None)
        if log_dir:
            self.write_timing_report(log_dir)

    def write_timing_report(self, log_dir):
        """What ``lux --no-ui timing-report`` prints, to `TIMING_REPORT` in
        `log_dir`, in place of the last build's. A build is as good without
        it: a problem is a warning."""
        path = os.path.join(log_dir, TIMING_REPORT)
        try:
            lines = timing_report.directory_report(log_dir)
            with open(f"{path}.tmp", "w", encoding="utf-8") as fh:
                fh.write("\n".join(lines) + "\n")
            os.replace(f"{path}.tmp", path)
        except Exception as e:
            logger.warning(f"could not write the timing report {path}: {e}")
            return
        logger.info(f"timing report: {path}")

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
        if not self.sheet_configured() and ALL_ARTIFACTS in self.phases(args):
            logger.info(f"no {SHEET_ARTIFACT} record in the configuration: no sheet to fetch")
        prefix = args.prefix or default_prefix(cfgs, "build")
        steps = self.steps(args, prefix)

        if args.dry_run:
            self.print_steps(args, prefix, steps)
            return steps

        refuse_while_building(cfgs, "build", args.force)
        self.status_file = args.status_file
        if self.status_file is None and getattr(cfgs, "log_dir", None):
            self.status_file = os.path.join(cfgs.log_dir, "pipeline_process_status.txt")
        self.skip_indexes = bool(getattr(args, "skip_missing_indexes", False))
        check_artifacts(cfgs, args.force, made_by_phases(cfgs, self.phases(args)),
                        skip_indexes=self.skip_indexes)
        # before anything runs, and again before reconcile when the artifacts
        # phase may have made the stores again
        if "reconcile" in self.phases(args):
            check_mapped_versions(cfgs, args, artifact_versions(cfgs), exclude=prefix)
        self.check_uploads(args, prefix)
        self.start(args, prefix, steps, [args.source or "all"], artifacts=artifact_versions(cfgs))
        return self.run_steps(args, prefix, steps)
