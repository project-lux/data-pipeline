"""Check an installation step by step: .env, the configuration, the databases, the directories, the workers.

    cd /srv/lux && lux testinstall
    lux testinstall --skip-workers           # everything but the spawn check

Each check prints one line, OK, WARN or FAIL, and the command stops at
the first failure with a non-zero exit status. A WARN is something to act
on, never a failure. In order: .env found; LUX_BASEPATH set; the
configuration directory exists; the Config builds; Postgres answers with
the cache defaults' settings; the idmap is
reachable; the globals load; every source's components build and the first
datacache answers; every data directory exists and is writable; no old
index files (``label_to_aat.lmdb``, ...) are left in ``indexes_dir``, which
nothing reads since the indexes became artifacts (a WARN naming each, with
what to do first: publish it, make its index, or nothing); the
validator's schema files are present; ``max_workers`` worker processes can
be spawned and report back (``--skip-workers`` leaves it out); Postgres's
settings match what ``lux pg-tune`` recommends for this machine and
``max_workers`` (a WARN naming the settings that differ; ``--skip-pg-tune``
leaves it out). Last, every configured artifact is made and current: one
not usable fails, a stale one is a WARN.
"""

import io
import logging
import os
import sys
import tempfile
import time
from pathlib import Path

from lux_pipeline import runtime
from lux_pipeline.config_schema import SETTINGS, SOURCE_TYPES
from lux_pipeline.environment import EnvFile
from lux_pipeline.process.tasks._task_manager import TaskManager
from lux_pipeline.process.utils.io import size_text
from lux_pipeline.progress import Run, read_status
from lux_pipeline.storage.postgres.server import PostgresServer

from ._handler import BaseHandler
from .initialize import base_record_path

logger = logging.getLogger("lux_pipeline")

# The directory settings (`config_schema.SETTINGS`) the data directories
# check reads: every one but those the command that first writes there makes,
# whose defaults need not exist before it runs. backup_dir (`lux backup`; its
# default is under data_dir), distribution_dir (`lux export --format lmdb`),
# artifacts_dir (`lux artifact`), refgraph_dir (`lux refgraph`)
MADE_WHEN_FIRST_WRITTEN = ("backup_dir", "distribution_dir", "artifacts_dir", "refgraph_dir")
DIR_KEYS = tuple(s.key for s in SETTINGS if s.directory and s.key not in MADE_WHEN_FIRST_WRITTEN)


def schema_names(validator):
    from lux_pipeline.process.validator import schema_file_names
    return schema_file_names()


class SpawnCheckManager(TaskManager):
    """Each worker reports done and returns its number; module-level so
    the spawn context can pickle it, and needs no configuration."""

    needs_configs = False

    def _distributed(self, n, cfgs, progress):
        progress(phase="testinstall", total=1, completed=1)
        return n


class Advice(Exception):
    """Raised by a check to say WARN with its message: something to act
    on, not a failure, whether or not the check is required."""


class Check:
    """Runs one check at a time: a line per check written to `out`, and
    the same as data in `results`, ``[{"label", "state": "OK" | "WARN" |
    "FAIL", "detail", "required"}]``. A check fails by raising."""

    def __init__(self, out=None, on_result=None):
        self.out = out or sys.stdout
        self.failed = False
        self.detail = ""
        self.results = []
        # called with each result as it is recorded (the web UI streams them)
        self.on_result = on_result

    def record(self, label, state, detail="", required=True, line=None):
        result = {"label": label, "state": state, "detail": detail, "required": required}
        self.results.append(result)
        if self.on_result is not None:
            self.on_result(result)
        if state == "FAIL":
            self.failed = True
        if line is None:
            line = f"{state:<5} {label}" + (f": {detail}" if detail else "")
        self.out.write(line + "\n")

    def run(self, label, fn, required=True):
        """True to carry on: always after OK, and after a failure of a
        check that is not `required` (printed as WARN)."""
        try:
            detail = fn()
        except Advice as e:
            self.record(label, "WARN", str(e), required)
            return True
        except Exception as e:
            if required:
                self.record(label, "FAIL", f"{type(e).__name__}: {e}", required)
                return False
            self.record(label, "WARN", f"{type(e).__name__}: {e}", required,
                        line=f"WARN  {label}: {type(e).__name__}: {e} (not required)")
            return True
        self.record(label, "OK", detail or "", required)
        return True


class CommandHandler(BaseHandler):
    position = 4

    needs_configs = False
    # diagnoses an installation, a broken one too
    needs_installation = False

    def add_args(self, ap):
        ap.add_argument("--skip-workers", action="store_true",
                        help="Do not spawn worker processes to check the task engine")
        ap.add_argument("--workers", type=int, default=0,
                        help="Spawn this many workers in the engine check, and size the "
                             "Postgres check for them (default: max_workers)")
        ap.add_argument("--skip-pg-tune", dest="skip_pg_tune", action="store_true",
                        help="Do not compare Postgres's settings with lux pg-tune's")

    # --- the checks ----------------------------------------------------------------

    def check_dotenv(self):
        if os.getenv("LUX_ENV_FILE"):
            return f"{os.environ['LUX_ENV_FILE']} (--env)"
        fns = [str(env.path) for env in EnvFile.found()]
        if not fns and not os.getenv("LUX_BASEPATH"):
            raise FileNotFoundError("no ./.env or ~/.lux/.env found and LUX_BASEPATH is not set")
        return ", ".join(fns) or "LUX_BASEPATH from the environment"

    def check_basepath(self):
        bp = runtime.get_basepath()
        if not bp:
            raise ValueError("LUX_BASEPATH is not set in .env or the environment")
        self.basepath = bp
        return bp

    def check_config_dir(self):
        cc = Path(self.basepath) / "config_cache"
        if not cc.is_dir():
            raise FileNotFoundError(f"{cc} does not exist")
        if base_record_path(cc) is None:
            raise FileNotFoundError(f"{cc} has no system.json or base.json")
        return str(cc)

    def check_config(self):
        cfgs = getattr(self, "given_configs", None)
        if cfgs is None:
            runtime.reset_configs()
            cfgs = runtime.get_configs(instantiate=False, basepath=self.basepath)
        self.cfgs = cfgs
        return (f"{len(cfgs.internal)} internal, {len(cfgs.external)} external, "
                f"{len(cfgs.results)} results, {len(cfgs.map_stores)} maps, max_workers {cfgs.max_workers}")

    def check_postgres(self):
        return PostgresServer.of(self.cfgs).probe()

    def check_idmap(self):
        idmap = self.cfgs.get_idmap()
        n = len(idmap)
        return f"{type(idmap).__module__}.{type(idmap).__name__}, {n:,} entries"

    def check_globals(self):
        self.cfgs.cache_globals()
        return f"{len(self.cfgs.globals)} globals"

    def check_components(self):
        """Build every source, as instantiate_all() does, but carry on past a failure so one run names every source
        that cannot be built, not just the first."""
        cfgs = self.cfgs
        failures = []
        built = 0
        for group in SOURCE_TYPES:
            for name in list(getattr(cfgs, group)):
                try:
                    cfgs.instantiate(name, group)
                    built += 1
                except Exception as e:
                    failures.append(f"{name}: {type(e).__name__}: {e}")
        if failures:
            raise RuntimeError(f"{len(failures)} of {built + len(failures)} failed to build -- "
                               + "; ".join(failures))
        for group in ("internal", "external"):
            for name, cfg in getattr(cfgs, group).items():
                dc = cfg.get("datacache")
                if dc is not None and hasattr(dc, "len_estimate"):
                    return f"{built} sources built; {name} datacache has ~{dc.len_estimate():,} records"
        return f"{built} sources built"

    def check_directories(self):
        missing, unwritable = [], []
        for key in DIR_KEYS:
            path = getattr(self.cfgs, key, None)
            if not path:
                continue
            if not os.path.isdir(path):
                missing.append(f"{key}={path}")
            elif not os.access(path, os.W_OK):
                unwritable.append(f"{key}={path}")
        if missing or unwritable:
            raise FileNotFoundError("missing: " + ", ".join(missing) + ("; not writable: " + ", ".join(unwritable) if unwritable else ""))
        return ", ".join(k for k in DIR_KEYS if getattr(self.cfgs, k, None))

    def check_machine_alias(self):
        """This machine's alias (``LUX_MACHINE_ALIAS``): a failure when it
        is not an alias, or when it is not set and an upload's ``dest``
        names ``{machine}`` (it could go nowhere)."""
        from lux_pipeline.config_schema import SETTING
        alias = getattr(self.cfgs, "machine_alias", None)
        if alias:
            problem = SETTING["machine_alias"].problem(alias)
            if problem:
                raise ValueError(f"{problem}: fix LUX_MACHINE_ALIAS in the .env")
            return alias
        needing = sorted(name for name, rec in (getattr(self.cfgs, "uploads", None) or {}).items()
                         if "{machine}" in str(rec.get("dest") or ""))
        if needing:
            raise ValueError(f"not set, and the uploads {', '.join(needing)} go under it: set "
                             f"LUX_MACHINE_ALIAS in the .env (lux initialize asks for it)")
        return "not set (no upload needs it yet): lux initialize asks for it"

    def check_old_indexes(self):
        """The index files left in ``indexes_dir`` from before the indexes
        were artifacts (`artifacts.indexes.old_index_files`): an `Advice`
        naming each and what to do before deleting it."""
        from lux_pipeline.artifacts.indexes import old_index_files
        found = old_index_files(self.cfgs)
        if not found:
            return f"none in {self.cfgs.indexes_dir}"
        shown = []
        for f in found:
            name = os.path.basename(f["path"])
            if f["artifact"] is None:
                why = "nothing reads it"
            elif f["published"]:
                why = f"{f['artifact']} was published from it"
            elif f["made"]:
                why = f"{f['artifact']} is made"
            else:
                why = (f"{f['artifact']} is not made: make it, or publish this as it is with "
                       f"lux artifact --type {f['artifact']} --from-file {f['from_file']}")
            shown.append(f"{name} ({size_text(f['bytes'])}; {why})")
        total = size_text(sum(f["bytes"] for f in found))
        raise Advice(f"{len(found)} old index file{'s' if len(found) != 1 else ''} in "
                     f"{self.cfgs.indexes_dir}, {total}, no longer read: {'; '.join(shown)}. "
                     f"Delete each once its index is made or published")

    def check_refgraph(self):
        """The reference graph incremental updates read
        (`storage.qlever.refgraph.ReferenceGraph.check`): an error (no qlever,
        no refs files, never built, stale, a server not answering) fails, a
        warning (not running) is an `Advice`. Not required: a
        machine that only runs full builds has no use for it."""
        from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
        graph = ReferenceGraph(self.cfgs)
        problems = graph.check()
        errors = [msg for level, msg in problems if level == "error"]
        if errors:
            raise RuntimeError("; ".join(errors))
        if problems:
            raise Advice("; ".join(msg for _, msg in problems))
        return f"built, current and answering at {graph.url}"

    def check_schemas(self):
        v = getattr(self.cfgs, "validator", None)
        if v is None:
            return "no validatorClass configured"
        if not hasattr(v, "missing"):
            return f"{type(v).__name__}"
        missing = v.missing()
        if missing:
            from lux_pipeline.process.validator import SCHEMA_BASE_URL
            raise FileNotFoundError(f"{', '.join(missing)} missing from {v.schema_dir} "
                                    f"(fetch from {SCHEMA_BASE_URL}, or rerun lux initialize)")
        v.load()
        return f"{len(schema_names(v))} schemas under {v.schema_dir}"

    def check_artifacts(self):
        """Every configured artifact made and current (docs/artifacts.md):
        an error-level stale one fails the check (a build would have to make
        it again before reading it), a warning-level one is an `Advice`."""
        rows = [r for r in self.cfgs.artifacts_cache.status() if r["configured"]]
        if not rows:
            return "no artifacts configured"
        errors = [r for r in rows if r["level"] == "error"]
        warnings = [r for r in rows if r["level"] == "warning"]
        if errors:
            shown = "; ".join(f"{r['name']} ({r['stale']})" for r in errors)
            raise RuntimeError(f"{len(errors)} of {len(rows)} not usable: {shown}. "
                               f"lux artifact --stale makes them again")
        if warnings:
            shown = "; ".join(f"{r['name']} ({r['stale']})" for r in warnings)
            raise Advice(f"{len(warnings)} of {len(rows)} stale: {shown}. "
                         f"lux artifact --stale makes them again")
        return f"{len(rows)} current in {self.cfgs.artifacts_dir}"

    def check_workers(self, n):
        prefix = os.path.join(tempfile.mkdtemp(prefix="testinstall-", dir=getattr(self.cfgs, "temp_dir", None) or None),
                              "spawn")
        start = time.time()
        m = SpawnCheckManager(None, max_workers=n)
        results = m.process("mp", prefix, None)
        if results != list(range(n)):
            raise RuntimeError(f"expected {n} workers to report, got {results}")
        for i in range(n):
            st = read_status(Run(prefix).status_path(i))
            if not st or not st.get("done"):
                raise RuntimeError(f"worker {i} wrote no status file under {prefix}")
        return f"{n} workers spawned and reported in {time.time() - start:.1f}s"

    def check_completion(self):
        """The bash completion scripts found (`completion.stale_scripts`:
        ``~/.lux/lux.bash``, bash-completion's directory) are the one this
        lux makes: an older lux's is an `Advice` naming the command that
        makes it again. None found is fine."""
        from lux_pipeline.cli import completion
        stale, found = completion.stale_scripts()
        if not found:
            return f"none (lux completion > {completion.shown(completion.home_script())} makes one)"
        if stale:
            remake = "; ".join(f"lux completion > {completion.shown(p)}" for p in stale)
            raise Advice(f"{', '.join(completion.shown(p) for p in stale)} out of date (not the "
                         f"script this lux makes). {remake} makes it again (then start a new "
                         f"shell)")
        return f"{', '.join(completion.shown(p) for p in found)} current"

    def check_pg_tune(self, workers=0):
        """Postgres's settings against `lux pg-tune`'s recommendations for
        this machine and `workers` (default max_workers). Settings that
        differ are an `Advice`; a server that cannot be read is an error,
        which the step reports as a warning."""
        from lux_pipeline.storage.postgres.pg_tune import Tuning
        from .pg_tune import pipeline_settings
        db, max_workers, table = pipeline_settings(self.cfgs)
        workers = workers or max_workers
        tuning = Tuning.measure(db, workers, table)
        if tuning.server is None:
            raise RuntimeError(f"server not inspected: {tuning.why}")
        pending = tuning.pending()
        if pending is None:
            raise RuntimeError("could not size anything without a memory figure")
        if pending:
            shown = ", ".join(f"{name} ({cur} -> {want})" if cur is not None else name
                              for name, cur, want in pending[:6])
            more = f" and {len(pending) - 6} more" if len(pending) > 6 else ""
            raise Advice(f"{len(pending)} setting{'s' if len(pending) != 1 else ''} differ "
                         f"from the recommendation for {workers} workers: {shown}{more}. "
                         f"lux pg-tune prints the SQL")
        return f"{tuning.server.version}: every setting as recommended for {workers} workers"

    # --- the command -------------------------------------------------------------

    def checks(self, args):
        """``[(label, check, required, needs)]`` in the order they run.
        `needs` is what the check cannot run without: ``"basepath"`` (an
        earlier check found LUX_BASEPATH), ``"configs"`` (the configuration
        built), or None. A check that is not `required` reports a failure
        as WARN."""
        workers = getattr(args, "workers", 0) or 0
        steps = [
            (".env", self.check_dotenv, True, None),
            ("LUX_BASEPATH", self.check_basepath, True, None),
            ("configuration directory", self.check_config_dir, True, "basepath"),
            ("configuration builds", self.check_config, True, "basepath"),
            ("postgres reachable", self.check_postgres, True, "configs"),
            ("idmap reachable", self.check_idmap, True, "configs"),
            ("globals load", self.check_globals, True, "configs"),
            ("source components build, caches reachable", self.check_components, True, "configs"),
            ("data directories exist and are writable", self.check_directories, True, "configs"),
            ("machine alias", self.check_machine_alias, True, "configs"),
            ("no old index files", self.check_old_indexes, False, "configs"),
            ("reference graph", self.check_refgraph, False, "configs"),
            ("validator schemas present", self.check_schemas, True, "configs"),
            ("bash completion current", self.check_completion, False, None),
        ]
        if not getattr(args, "skip_workers", False):
            steps.append(("worker processes spawn",
                          lambda: self.check_workers(workers or self.cfgs.max_workers), True,
                          "configs"))
        if not getattr(args, "skip_pg_tune", False):
            steps.append(("postgres tuned for the build",
                          lambda: self.check_pg_tune(workers), False, "configs"))
        steps.append(("artifacts made and current", self.check_artifacts, True, "configs"))
        return steps

    def run_checks(self, args, out=None, stop_on_fail=True, cfgs=None, on_result=None):
        """Run the checks and return their results, ``[{"label", "state",
        "detail", "required"}]`` (`Check.results`), writing a line per
        check to `out` (None: nowhere).

        `stop_on_fail` stops at the first failure, as the command does;
        without it every check gets a row, and one that needs what an
        earlier failure left missing reports that instead of running.
        `cfgs`, when given, is the configuration to check (the web UI's
        own) instead of one built afresh through `lux_pipeline.runtime`.
        `on_result` is called with each result as it is recorded."""
        self.basepath = ""
        self.cfgs = None
        self.given_configs = cfgs
        check = Check(out if out is not None else io.StringIO(), on_result)
        missing = {"basepath": "LUX_BASEPATH was not found",
                   "configs": "the configuration did not build"}
        for label, fn, required, needs in self.checks(args):
            if (needs == "basepath" and not self.basepath) or \
                    (needs == "configs" and self.cfgs is None):
                ok = not required
                check.record(label, "FAIL" if required else "WARN", missing[needs], required)
            else:
                ok = check.run(label, fn, required)
            if not ok and stop_on_fail:
                break
        return check.results

    def process(self, args, rest):
        super().process(args, rest)
        results = self.run_checks(args, out=sys.stdout, stop_on_fail=True)
        if any(r["state"] == "FAIL" for r in results):
            print(f"Stopped at the first failure. Fix it and run lux testinstall again.")
            sys.exit(1)
        print("All checks passed.")
        return True
