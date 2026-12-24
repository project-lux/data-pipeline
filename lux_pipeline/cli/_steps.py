"""`StepsHandler`: a command that runs others, `lux build` and `lux update`.

Such a command plans its steps, each an ordinary ``lux`` command run as a
process of its own in a directory of the command's (``<P>/<step>``), and
runs them in turn. What is the same for every one of them is here: the argv
of a step, the environment that names its parent, the record with each
step's start, end and exit status, the uploads run after a step and checked
before the first, and what a failure does. A subclass says which steps
(`steps`), what it checks before it starts (`process`), and what it does as
a step ends (`step_ended`, `carry_on`, `after_step`, `finished`).
"""

import logging
import os
import shlex
import subprocess
import time

from lux_pipeline import runtime
from lux_pipeline.log import send_driver_log_to
from lux_pipeline.progress import PARENT_RUN_ENV, RUN_EXTRA_ENV, RunRecord

from ._handler import BaseHandler, lux_argv

logger = logging.getLogger("lux_pipeline")


class StepsHandler(BaseHandler):
    # the steps load their own configuration; the driver reads it, never
    # instantiates it, and must not hold the idmap open while a step
    # rewrites it
    needs_configs = False
    # writes its own record, with its steps
    own_record = True
    # the command's name
    command = None
    # its own prefix, once it runs: the steps' parent
    own_prefix = None

    # --- planning ----------------------------------------------------------

    def steps(self, args, prefix):
        """``[(step, argv)]`` for the whole run, the uploads included."""
        raise NotImplementedError

    def lux(self, args, prefix, command, *opts, workers=False):
        """argv of one step, ``lux <command> <opts>`` run in the directory
        `prefix`, with the global options passed on: the log level to every
        step; to one run by workers (`workers` True) all of them; to one
        with a pool of its own (`workers` ``"count"``) the worker count."""
        argv = [*lux_argv(), command, *opts]
        if args.log:
            argv += ["--log", args.log]
        if args.debug:
            argv.append("--debug")
        if workers and args.max_workers > 0:
            argv += ["--max-workers", str(args.max_workers)]
        if workers and workers != "count":
            if args.max_records > -1:
                argv += ["--max-records", str(args.max_records)]
            if args.engine:
                argv += ["--engine", args.engine]
            if args.no_ui:
                argv.append("--no-ui")
            if args.profile:
                argv.append("--profile")
        return argv + ["--prefix", prefix]

    def uploads_after(self, step):
        """The upload records run when `step` is done (their ``after``), by
        name."""
        cfgs = self.configs or runtime.get_configs(instantiate=False)
        return sorted(name for name, rec in (getattr(cfgs, "uploads", None) or {}).items()
                      if rec.get("after") == step)

    def upload_step(self, args, prefix, step):
        """``[(step, argv)]`` of the uploads after `step`, ``[]`` for none."""
        names = self.uploads_after(step)
        if not names:
            return []
        return [(step, self.lux(args, os.path.join(prefix, f"upload-{step}"), "upload",
                                "--type", ",".join(names), workers="count"))]

    def upload_phases(self, args):
        """What the uploads are checked for before the first step: the
        ``after`` values this run reaches (`cli/upload.build_check`)."""
        raise NotImplementedError

    def upload_check(self, args, prefix):
        """argv of that check."""
        return self.lux(args, os.path.join(prefix, "upload-check"), "upload", "--build-check",
                        "--phases", ",".join(self.upload_phases(args)))

    @staticmethod
    def is_upload(argv):
        n = len(lux_argv())
        return len(argv) > n and argv[n] == "upload"

    @staticmethod
    def step_prefix(argv):
        """The directory a step runs in."""
        return argv[argv.index("--prefix") + 1]

    def print_steps(self, args, prefix, steps):
        """``--dry-run``: the check and the steps, as they would run."""
        print(f"[check] {shlex.join(self.upload_check(args, prefix))}")
        for step, argv in steps:
            print(f"[{step}] {shlex.join(argv)}")

    # --- running one ---------------------------------------------------------

    def step_env(self):
        """The environment a step runs in: this one, plus this run's prefix
        as ``LUX_PARENT_RUN``, which each step records as its parent."""
        env = dict(os.environ)
        env.pop(RUN_EXTRA_ENV, None)
        if self.own_prefix:
            env[PARENT_RUN_ENV] = self.own_prefix
        return env

    def run_step(self, argv):
        """Run one step in the foreground; its exit status."""
        return subprocess.run(argv, env=self.step_env()).returncode

    def run_check(self, argv):
        """Run the uploads' check (`upload_check`); its exit status."""
        return subprocess.run(argv, env=self.step_env()).returncode

    def check_uploads(self, args, prefix):
        """Refuse to start, unless ``--force``, when the uploads are not
        ready (`cli/upload.build_check`)."""
        check = self.upload_check(args, prefix)
        logger.info(f"checking the uploads: {shlex.join(check)}")
        if self.run_check(check) == 0:
            return
        where = os.path.join(self.step_prefix(check), "driver.log")
        if not args.force:
            self.status("[Error] The uploads are not ready (the idmap backup)")
            raise RuntimeError(f"the uploads are not ready for this {self.command} ({where} says "
                               f"why: no upload backs up the idmap, the idmap changed since its "
                               f"latest backup, or a required upload cannot write to its "
                               f"destination); --force runs it anyway")
        logger.warning(f"the uploads are not ready for this {self.command} ({where}); --force, "
                       f"so it goes on")

    def record_step(self, step, argv):
        """Add a step to the record as it starts; returns its entry."""
        n = len(lux_argv())            # python -P -m lux_pipeline.cli._entry
        entry = {"phase": step, "command": argv[n] if len(argv) > n else None,
                 "argv": ["lux", *argv[n:]], "prefix": self.step_prefix(argv),
                 "started": time.time(), "finished": None, "exit": None}
        if self.run_record is not None:
            self.run_record.data["steps"].append(entry)
            self.run_record.update(current=step)
        return entry

    def end_step(self, entry, code):
        entry["finished"] = time.time()
        entry["exit"] = code
        if self.run_record is not None:
            self.run_record.update()

    # --- running them all ----------------------------------------------------

    def start(self, args, prefix, steps, sources, **extra):
        """Become the run at `prefix`: its log, and its record with the
        steps to run and the `extra` fields."""
        self.own_prefix = prefix
        self.run_prefix = None      # no workers of its own to count
        # <prefix>/driver.log: which step is running, and when one failed
        send_driver_log_to(prefix, args.log)
        # parent=None: a build's or an update's record names no parent
        self.run_record = RunRecord.for_command(prefix, args, command=self.command, engine=args.engine,
                                                workers=0, sources=sources, parent=None,
                                                extra={"phases": self.step_names(args),
                                                       "current": None, "steps": [], **extra}).start()

    def step_names(self, args):
        """The steps this run goes through, in order, uploads not named."""
        raise NotImplementedError

    def run_steps(self, args, prefix, steps):
        """Run `steps`, stopping at the first to fail, and finish the
        record. An upload that fails does not stop them (what the step
        before it made is good, and can be sent again), but the run ends
        failed."""
        try:
            self._run_steps(args, prefix, steps)
        except BaseException as e:
            if self.run_record is not None:
                self.run_record.finish_from(e)
            raise
        if self.run_record is not None:
            self.run_record.finish_from()
        self.status(f"[Success] {self.command.capitalize()} was successful")
        print(f"{self.command.capitalize()} finished")
        return steps

    def _run_steps(self, args, prefix, steps):
        failed_uploads = []
        current = None
        for step, argv in steps:
            upload = self.is_upload(argv)
            if step != current:
                self.before_step(args, step)
            if step != current or upload:
                print(f"=== {step}{' uploads' if upload else ''} ===", flush=True)
            current = step
            logger.info(f"running: {shlex.join(argv)}")
            entry = self.record_step(step, argv)
            code = self.run_step(argv)
            if not upload:
                self.step_ended(step)
            self.end_step(entry, code)
            if code == 0:
                if not upload and self.after_step(step, prefix):
                    break
                continue
            said = f"{shlex.join(argv)} exited with {code}"
            if upload:
                logger.error(f"the uploads after {step} failed ({said}); the {self.command} "
                             f"carries on and will end failed")
                self.status(f"[Error] Upload after {step} failed")
                failed_uploads.append(step)
            elif not self.carry_on(args, step, argv):
                self.status(f"[Error] Error in {step}")
                raise RuntimeError(f"{self.command} stopped in {step}: {said}")
        self.finished()
        if failed_uploads:
            raise RuntimeError(f"{self.command} finished, but the uploads after "
                               f"{', '.join(failed_uploads)} failed: {self.upload_again(prefix)} "
                               f"(see each upload-<step>/driver.log)")

    # --- what a subclass adds ------------------------------------------------

    def before_step(self, args, step):
        """Before the first command of `step`; raising stops the run."""

    def step_ended(self, step):
        """A command of `step` ended, well or not, before that is
        recorded."""

    def carry_on(self, args, step, argv):
        """Whether a `step` that failed leaves the run able to go on."""
        return False

    def after_step(self, step, prefix):
        """A command of `step` succeeded; True when there is nothing more
        to do."""
        return False

    def finished(self):
        """Every step has run (some uploads may have failed)."""

    def upload_again(self, prefix):
        """The command that sends a failed upload again."""
        return "lux upload --type ... again"

    def status(self, line):
        """A line for whoever watches the command from outside."""
