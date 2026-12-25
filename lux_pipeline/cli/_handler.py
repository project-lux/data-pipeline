"""Base classes for `lux` commands.

A command is a module in `lux_pipeline.cli` with a `CommandHandler` class.
`_entry.main` builds it with the process's `Config` (or ``None`` for the few
commands that run before an installation exists) and calls
``process(args, rest)``.

`BaseHandler` is for commands that do one thing in this process (`help`,
`counts`, `clear`, ...). `CommandHandler` is for the phase commands: it
resolves the sources, builds the command's manager (`make_manager`) and
runs it under an engine with the console view watching.
"""

import logging
import os
import subprocess
import sys
from argparse import ArgumentParser

from lux_pipeline import runtime
from lux_pipeline.config_schema import SOURCE_TYPES
from lux_pipeline.log import send_driver_log_to
from lux_pipeline.progress import RunRecord, Runs, ensure_run_dir

logger = logging.getLogger("lux_pipeline")

# a form's words for true and false (a ticked box is "on"; `_introspect.Option.coerce`)
TRUE_WORDS = {"1", "true", "yes", "on", "y", "t"}
FALSE_WORDS = {"0", "false", "no", "off", "n", "f", ""}


def lux_argv(python=None):
    """The command line that runs `lux` in a child process (a build's steps,
    a ``--background`` run, a run the web UI starts). ``-P``: the child's
    ``sys.path`` does not begin with the current directory, as ``python -m``
    alone would make it, so an ``argparse.py`` (or any module name) another
    user left in a directory the operator runs `lux` from is never imported."""
    return [python or sys.executable, "-P", "-m", "lux_pipeline.cli._entry"]


def start_detached(argv, out, env=None, cwd=None):
    """Start `argv` as a process that outlives this one, as ``nohup ... &``
    would: in a session of its own (no controlling terminal, so closing
    the terminal sends it no SIGHUP, and its pid is its process group, so
    ``kill -- -<pid>`` stops its workers too), stdin from ``/dev/null``,
    stdout and stderr appended to `out` (its directory made: a run's
    output is the first of its files). Returns the `subprocess.Popen`."""
    with open(ensure_run_dir(out), "ab") as fh:
        return subprocess.Popen(argv, stdout=fh, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                start_new_session=True, env=env, cwd=cwd)


def add_profile_arg(ap):
    """``--profile`` for the phase commands; see `enable_profiling`."""
    ap.add_argument("--profile", action="store_true",
                    help="Profile every worker with cProfile (as LUX_PROFILE=1): "
                         "profile-<phase>-<slice>.prof beside the timing JSON in the run's directory; "
                         "read with lux timing-report --profile")


def enable_profiling(args):
    """``--profile`` sets ``LUX_PROFILE=1`` in this process, which the
    workers it starts inherit, and every PhaseTimer reads it. The phase
    functions take no parameter for it."""
    if getattr(args, "profile", False):
        os.environ["LUX_PROFILE"] = "1"


class BaseHandler:
    # False for a command that does not need the pipeline configuration at
    # all (entry then passes cfgs=None without trying to load one)
    needs_configs = True
    # False for a command that may run without a working installation
    # (initialize, testinstall, help): `lux --background` starts it even
    # when the configuration cannot be read
    needs_installation = True
    # Given --prefix, a command logs to <prefix>/driver.log and (unless it writes
    # its own record: the worker commands, lux build) entry writes
    # <prefix>/run.json for it, so a one-shot step of a build -- sheets,
    # identify by hand, portal -- is a run `lux watch` and the web UI can
    # follow like any other. False for the commands that take the option
    # to mean something else (watch) or are not runs (serve, help).
    uses_prefix = True
    own_record = False
    # True: the command is always a run with a directory of its own, given
    # `Runs.free_prefix` when no --prefix is (`_entry.run`): its reports go
    # there, never to the working directory (`lux identify`)
    always_a_run = False

    # What `lux help --json`, the web UI and completion say of the command
    # (`_introspect.CommandSpec`):
    # its group in the listing (phases, steps, stores or info), and its
    # place in that group (the web UI's catalogue lists each group in this
    # order)
    group = "info"
    position = 100
    # False: described, never started from a form (interactive, long-lived,
    # or about the terminal)
    runnable = True
    # Why a run needs a typed confirmation, for a command that deletes,
    # replaces or rewrites something a build depends on, or starts a whole
    # build from scratch; None when no run does. `confirm_unless` says
    # which runs of it do not
    confirms = None
    # option destinations a form never shows: ones the command sets for
    # itself (`_introspect.HIDDEN` adds the global ones the runner sets)
    hidden = ()
    # True: the command refuses while a build is running
    # (`Runs.refuse_while_building`) as soon as its options are parsed, and
    # takes `--force` to run anyway (added unless it has its own). A command
    # that refuses only on some paths, or after other checks, calls the
    # guard itself
    guarded = False

    def __init__(self, cfgs):
        self.configs = cfgs
        self.default_source = "all"
        # the RunRecord of this run, if the command writes one (the worker
        # commands and `lux build`); entry.run finishes it again if the
        # command fails after its own finish
        self.run_record = None
        self.run_prefix = None

    def add_args(self, ap):
        """Add this command's own options to `ap` (an ArgumentParser)."""
        return None

    def add_all_args(self, ap):
        """Every option of the command on `ap`: its own (`add_args`), and
        ``--force`` for a `guarded` command that has none of its own. What
        every parser of a command is built with (its run, ``--help``,
        `_introspect`)."""
        self.add_args(ap)
        if self.guarded and "--force" not in ap._option_string_actions:
            ap.add_argument("--force", action="store_true",
                            help="Run even though a build looks to be running")

    @classmethod
    def command_name(cls):
        """The command's name, as ``lux`` takes it: its module's, ``_`` as
        ``-``."""
        return cls.__module__.rsplit(".", 1)[-1].replace("_", "-")

    @staticmethod
    def truthy(value):
        """`value` as a form gives it (``"on"``, ``"1"``, ``True``) read as
        true or false."""
        if isinstance(value, str):
            return value.strip().lower() in TRUE_WORDS
        return bool(value)

    @classmethod
    def confirm_unless(cls, values):
        """True when this run (`values`: ``{dest: value}`` from a form) of a
        command that `confirms` does not need confirming."""
        return False

    @classmethod
    def confirm_reason(cls, values):
        """Why this run (`values`) needs a typed confirmation, or None."""
        if cls.confirms is None or cls.confirm_unless(values):
            return None
        return cls.confirms

    def read_configs(self):
        """The configuration: the one the command was given, else (a command
        with `needs_configs = False`) read, not instantiated, and kept."""
        if not self.configs:
            self.configs = runtime.get_configs(instantiate=False)
        return self.configs

    def resolve_sources(self, args):
        """The source names this run covers, from ``--source``.

        ``all`` is every internal and external source; ``internal``,
        ``external`` and ``results`` are that group; anything else is a
        comma-separated list of names. An unknown name raises ``ValueError``
        naming it.
        """
        cfgs = self.configs
        which = args.source or self.default_source
        if which == "all":
            return [*cfgs.internal.keys(), *cfgs.external.keys()]
        if which in SOURCE_TYPES:
            return list(getattr(cfgs, which).keys())
        names = [s.strip() for s in which.split(",") if s.strip()]
        known = set(cfgs.internal) | set(cfgs.external) | set(cfgs.results)
        for n in names:
            if n not in known:
                raise ValueError(f"Unknown source: {n}")
        return names

    def parse_args(self, args, rest):
        """Parse the command's own options in `rest` into `args`; a mistake
        exits 2 (argparse)."""
        ap = ArgumentParser(prog=f"lux {getattr(args, 'command', '')}".strip())
        self.add_all_args(ap)
        ap.parse_args(rest, namespace=args)

    def process(self, args, rest):
        # Always parse: a command may have options with defaults even when
        # nothing was passed on the command line
        self.parse_args(args, rest)
        if self.guarded:
            Runs.of(self.read_configs()).refuse_while_building(self.command_name(), args.force)


class CommandHandler(BaseHandler):
    # start_record writes the run's record itself: it knows the manager
    own_record = True

    def make_manager(self, workers, args):
        """Build the manager that runs this command's phase over `workers`
        workers. Every worker command overrides this."""
        raise NotImplementedError(f"{type(self).__name__} has no manager yet")

    def start_record(self, prefix, args, manager, workers):
        """Write ``<prefix>/run.json`` for this run and return its `RunRecord`;
        ``None`` for one ``--my-worker`` slice of a larger run, which is one
        of many processes sharing the prefix (each slice would overwrite
        the others' record). Never raises."""
        if getattr(args, "my_worker", -1) > -1:
            return None
        try:
            hidden = set()
            if getattr(manager, "hide_idle_workers", False):
                hidden = set(range(len(manager.sources), workers))
            # the null engine runs worker 0 only; otherwise the manager's
            # count, which RunDescription replaces by the status files' once
            # there are any (some managers run fewer than they were given)
            planned = 1 if args.engine == "null" else max(1, int(manager.max_workers))
            names = []
            for s in manager.sources:
                name = s[1] if isinstance(s, (tuple, list)) else s
                if name not in names:
                    names.append(name)
            record = RunRecord.for_command(prefix, args, engine=args.engine, workers=planned,
                                           visible_workers=[n for n in range(planned) if n not in hidden],
                                           sources=names)
            return record.start()
        except Exception as e:
            logger.debug(f"could not write the run record for {prefix}: {e}")
            return None

    def make_view(self, prefix, workers, args):
        """The console view for a build, or ``None`` for plain output."""
        from lux_pipeline.cli._view import BuildView
        return BuildView(prefix, workers, getattr(args, "log", "INFO"))

    def process(self, args, rest):
        super().process(args, rest)
        wks = args.max_workers if args.max_workers > 0 else self.configs.max_workers
        sources = self.resolve_sources(args)
        prefix = args.prefix or Runs.of(self.configs).default_prefix(args.command)

        try:
            manager = self.make_manager(wks, args)
        except NotImplementedError:
            # a command with no manager (every worker command has one):
            # report what would run
            print(f"{args.command}: {len(sources)} source(s) over {wks} worker(s), "
                  f"engine {args.engine}: {', '.join(sources)}")
            return None

        for s in sources:
            manager.prepare_single(s)

        # <prefix>/run.json: the command, its options and its outcome, beside the
        # workers' status and log files (lux_pipeline.progress.Runs);
        # <prefix>/driver.log: what this process logs before, between and after
        # the workers (a defaulted prefix: entry attached one given)
        self.run_prefix = prefix
        send_driver_log_to(prefix, getattr(args, "log", "INFO"))
        self.run_record = self.start_record(prefix, args, manager, wks)
        try:
            view = None if args.no_ui else self.make_view(prefix, wks, args)
            if view is None:
                manager.process(args.engine, prefix, None)
            else:
                if getattr(manager, "hide_idle_workers", False):
                    for n in range(len(manager.sources), wks):
                        view.set_visible(n, False)
                with view:
                    manager.process(args.engine, prefix, view)
        except BaseException as e:
            if self.run_record is not None:
                self.run_record.finish_from(e)
            raise
        if self.run_record is not None:
            self.run_record.finish_from()
        # so a build can be re-attached with `lux watch`
        print(f"status/log prefix: {prefix}")
        return manager
