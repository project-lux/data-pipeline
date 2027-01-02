"""Create or complete an installation: the data directories, a configuration, the .env, the schemas, the database.

    lux initialize /srv/lux                       # git clone project-lux/pipeline-configs into it
    lux initialize /srv/lux --configs ~/pipeline-configs   # a local pipeline-configs checkout instead
    lux initialize /srv/lux --clone URL           # another repository of the same shape
    lux initialize /srv/lux --samples             # the sample configuration shipped in docs/sample_config
    lux initialize /srv/lux                       # again, later: finishes whatever is not done yet
    lux install /srv/lux                          # the same command

Every step checks its own state, so the command can be run again after a
failure (Postgres not up yet, no network for the schemas, a wrong
setting) and carries on from where it got to; nothing already in place
is overwritten, and your edits to the installed records are kept.

A pipeline-configs checkout is never written: ``git pull`` must find it
as git left it. What this machine changes in its records (each sub-config
store's ``base_dir``, the idmap switched to Postgres) goes in the local override directory, ``<dir>/local``
(``LUX_LOCAL_CONFIG`` in the .env), as merge patches over the records
(`config.LocalOverrides`, `Installation.change_record`). The samples' copy in
``<dir>/config_cache`` is the installation's own and is edited in place,
in the stores' normalized JSON (`write_json`).

A directory with no configuration yet gets the live one: pipeline-configs
is cloned into ``<dir>/pipeline-configs/`` (git must be installed and
github.com reachable; ``--samples`` installs the shipped samples instead,
``--configs`` a checkout already on disk). A rerun keeps whichever
configuration the directory already has.

With the shipped samples, ``<dir>/config_cache/`` holds a copy of every
sample record (missing ones are added on a rerun), ``base_dir`` is set
to ``<dir>``, and the installation's ``.env`` (below) points
``LUX_BASEPATH`` at ``<dir>``. With a
pipeline-configs checkout, it is copied (less ``.git``) or cloned to
``<dir>/pipeline-configs/`` the first time and reused after, each
sub-config store's relative ``base_dir`` becomes ``../subs`` (resolved
against the configuration directory; a local override), and the ``.env`` points at
``<dir>/pipeline-configs/system`` (``.../configs/system`` for a checkout
from before 2026-12-02, which had a ``configs/`` level: `configs_dir`;
after a ``git pull`` past that change, a rerun points the ``.env`` at the new
place, as it does for any ``LUX_BASEPATH`` with no ``config_cache``).
The checkout's records stay as
they are: this machine's settings go in the ``.env`` (env.template),
``LUX_BASE_DIR=<dir>`` and each directory of `ENV_LAYOUT` the system
record does not set, then (with the database) ``LUX_PG_DBNAME`` and
``LUX_PG_USER``; a line already there is kept. Every ``.env`` it writes or
changes, here or ``~/.lux/.env``, is left mode 0600, its owner's alone
(`EnvFile.write`): it may hold the database's password. A rerun with no flags finds
whichever is installed. Every ``*_dir`` the base record or the ``.env``
names is created under ``<dir>``. The sample ``caches.json``
placeholders (``USERNAME``, ``DBNAME``) become the current user and
``PASSWORD`` empty, the local-socket defaults of a development machine.
The Linked Art JSON schemas the validator reads are fetched into
``<data_dir>/schema/`` unless ``--no-schemas`` is given; only missing
files are fetched.

Postgres is then probed with the installed settings and reported.
When it answers and the role may create databases, you
are asked for the name of the database (default ``lux``, or the one
already configured) and whether to create it (``--dbname`` to give the
name up front; ``--create-db`` answers yes without asking, for a script;
``--no-create-db`` never asks): the cache defaults are pointed at it, the
idmap record is switched to the Postgres store, a dated
``idmap_update_token.txt`` is written, and the idmap's empty tables are
created. Each of those is skipped when already done, and a database
already configured is only verified.

The installation's ``.env`` (its ``LUX_BASEPATH``, its machine settings,
``LUX_MACHINE_ALIAS``, this machine's alias, which uploads name their
place by (``{machine}``: backups under ``backup/<alias>/``), asked for
with the host name suggested, ``--machine-alias`` to give it, a script
getting the host name, one already there kept; and ``LUX_GOOGLE_SHEET_ID``
with no value, to fill in) is in ``~/.lux``
(`choose_env_file`), so ``lux`` works from any directory: on the first
install ``~/.lux/default.env``, with ``~/.lux/.env`` a symlink to it, so
``lux --env default`` names it too; a later installation, when one of
those exists, ``~/.lux/<name>.env`` (``<name>`` the directory's name),
for ``lux --env <name>``. You are asked first (``--home-dotenv`` answers
yes, ``--no-home-dotenv`` no; with no one at the keyboard, yes); no puts
it in ``<dir>/.env`` instead, read when ``lux`` runs from ``<dir>``. A
rerun uses the one it wrote: ``<dir>/.env`` when there is one (as every
installation had before 2026-12-03), else the ``~/.lux`` file whose
``LUX_BASEPATH`` is in ``<dir>``. ``~/.lux`` is created mode 0700.
Finish with ``lux testinstall``.
"""

import json
import logging
import os
import re
import shutil
import socket
import subprocess
import sys
from datetime import date
from pathlib import Path

import requests

from lux_pipeline.config import Config, LocalOverrides
from lux_pipeline.process.utils.merge_patch import patch_between
from lux_pipeline.config_schema import MACHINE_VARIABLES, SETTING, SETTINGS, StoreName
from lux_pipeline.environment import DEFAULT_ENV, HOME_ENV, EnvFile, EnvHome
from lux_pipeline.process.base.downloader import USER_AGENT
from lux_pipeline.process.validator import SCHEMA_BASE_URL, missing_schema_files, schema_file_names
from lux_pipeline.storage.idmap.abstract import AbstractIdmap
from lux_pipeline.storage.postgres.server import PostgresServer

from ._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")

SAMPLES = Path(__file__).resolve().parent.parent.parent / "docs" / "sample_config"
PIPELINE_CONFIGS_URL = "https://github.com/project-lux/pipeline-configs.git"
POSTGRES_IDMAP = "storage.idmap.postgres.IdMap"
# The directories made when the base record or the .env names them: every
# directory setting (`config_schema.SETTINGS`), and the local override
# directory, which is not one (`Config.read_local_overrides` resolves it)
DIR_KEYS = tuple(s.key for s in SETTINGS if s.directory) + ("local_config_dir",)
# The directories a pipeline-configs installation gets in its .env, under
# LUX_BASE_DIR (the layout its system.json named before the machine
# settings moved to the .env); one its system record sets is left to it
ENV_LAYOUT = {
    "LUX_DATA_DIR": "files",
    "LUX_DUMPS_DIR": "input",
    "LUX_EXPORTS_DIR": "output",
    "LUX_NT_DIR": "output/nt",
    "LUX_INDEXES_DIR": "indexes",
    "LUX_LOG_DIR": "logs",
    "LUX_TEMP_DIR": "temp",
    "LUX_BACKUP_DIR": "backups",
    # this machine's changes to the checkout's records (config.LocalOverrides)
    "LUX_LOCAL_CONFIG": "local",
}
# a .env every installation gets, to fill in (env.template)
BLANK_ENV_VALUES = {"LUX_GOOGLE_SHEET_ID": ""}
DEFAULT_DBNAME = "lux"


def configs_dir(checkout):
    """The directory of a pipeline-configs checkout holding
    ``system/config_cache`` and ``subs``: the checkout itself (its layout
    since 2026-12-02), else its ``configs/`` (the layout before), else
    None."""
    checkout = Path(checkout)
    for d in (checkout, checkout / "configs"):
        if (d / "system" / "config_cache").is_dir():
            return d
    return None


def read_json(path):
    with open(path) as fh:
        return json.load(fh)


def write_json(path, data):
    """`data` to `path` as the configuration stores write records
    (normalized: 2-space indent, non-ASCII as it is), so a diff shows
    only what changed."""
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def base_record_path(config_cache):
    """The file of the ``system`` or ``base`` record in a config_cache, not
    read; None when there is neither (`lux testinstall` checks this too)."""
    for name in ("system", "base"):
        p = Path(config_cache) / f"{name}.json"
        if p.exists():
            return p
    return None


def find_base_record(config_cache):
    """``(path, record)`` of the ``system`` or ``base`` record in a config_cache."""
    p = base_record_path(config_cache)
    if p is None:
        raise ValueError(f"No system.json or base.json in {config_cache}")
    return p, read_json(p)


def suggest_machine_alias(host=None):
    """A machine alias made from the host name (`socket.gethostname`):
    its first label, lower-cased, anything but letters, digits, ``-`` and
    ``_`` made ``-``; ``lux`` when nothing is left."""
    host = (host if host is not None else socket.gethostname()).split(".", 1)[0].lower()
    alias = re.sub(r"[^a-z0-9_-]+", "-", host).strip("-_")[:40]
    return alias if alias and not SETTING["machine_alias"].problem(alias) else "lux"


class Prompter:
    """How `lux initialize` asks its questions. `assume` True/False answers
    every yes/no question no flag has settled, without asking (a script's
    answer); with None a person at the keyboard is asked, and with no one
    there each question takes its default. A question's own `assume` (from
    its flag) wins over the prompter's."""

    def __init__(self, assume=None):
        self.assume = assume

    def at_keyboard(self):
        """Whether questions are put to a person: nothing is assumed, and
        stdin is a terminal."""
        return self.assume is None and sys.stdin.isatty()

    def read(self, prompt):
        """The person's answer to `prompt`, as typed."""
        return input(prompt)

    def _assumed(self, assume):
        return self.assume if assume is None else assume

    def yes(self, question, assume=None):
        """Yes unless the person says no: `assume` decides without asking,
        no one at the keyboard (or Enter) is yes."""
        assume = self._assumed(assume)
        if assume is not None:
            return assume
        if not self.at_keyboard():
            return True
        return self.read(f"{question} [Y/n] ").strip().lower() not in ("n", "no")

    def no_by_default(self, question, assume=None):
        """No unless the person says yes: `assume` decides without asking,
        no one at the keyboard (or Enter) is no."""
        assume = self._assumed(assume)
        if assume is not None:
            return assume
        if not self.at_keyboard():
            return False
        return self.read(f"{question} [y/N] ").strip().lower() in ("y", "yes")

    def name(self, question, default):
        """A name from the keyboard, `default` when empty or when no person
        is there."""
        if not self.at_keyboard():
            return default
        answer = self.read(f"{question} [{default}]: ").strip()
        return answer or default


def check_database_name(name, what="the database name"):
    """ValueError when `name` is not a plain Postgres name (`StoreName`:
    lower case letters, digits and _), before anything connects; the
    statement that creates it composes it as an identifier too."""
    problem = StoreName.problem(name, what)
    if problem:
        raise ValueError(problem)


class Installation:
    """One installation at `root` being created or completed (the module
    docstring), step by step; each step checks its own state, so a rerun
    carries on. Questions go through `prompter` (a `Prompter`), progress
    lines to `out`.

    What the steps find is kept here: `basepath` (the configuration
    directory) and `base` (its base record, then with the .env's settings
    over it), `checkout` (a pipeline-configs checkout, not the samples) and
    its `wiring` (the store records to point at ``../subs``), `env` (the
    `EnvFile`) and `env_name` (the ``--env`` name a later command needs),
    `local` (a checkout's `LocalOverrides`, None for the samples, whose
    files are edited in place), `cfgs` (the `Config` the services are
    checked with) and `problems` (what the last lines say to fix)."""

    def __init__(self, root, prompter, out=print):
        self.root = Path(root)
        self.prompter = prompter
        self.out = out
        self.basepath = None
        self.base = None
        self.checkout = False
        self.wiring = []
        self.env = None
        self.env_name = None
        self.local = None
        self.cfgs = None
        self.problems = []

    # --- the shipped samples ---------------------------------------------------

    def install_samples(self):
        """``<root>/config_cache`` from docs/sample_config: created, or
        completed with any sample missing from it; records already there
        are kept as they are (your edits survive a rerun)."""
        root, out = self.root, self.out
        cc = root / "config_cache"
        fresh = not cc.exists()
        cc.mkdir(parents=True, exist_ok=True)
        added = []
        for fn in sorted(SAMPLES.glob("*.json")):
            if not (cc / fn.name).exists():
                shutil.copy(fn, cc / fn.name)
                added.append(fn.name)
        if fresh:
            out(f"  configuration: created {cc} from the shipped samples ({len(added)} records)")
        elif added:
            out(f"  configuration: {cc} exists; added the missing samples {', '.join(added)}")
        else:
            out(f"  configuration: {cc} exists, kept")
        path, base = find_base_record(cc)
        if base.get("base_dir") != str(root):
            base["base_dir"] = str(root)
            write_json(path, base)
            out(f"  base_dir: set to {root} in {path.name}")
        caches = cc / "caches.json"
        if caches.exists():
            rec = read_json(caches)
            resolved = {k: v for k, v in PostgresServer.from_cache_defaults(rec).settings.items()
                        if k in ("user", "dbname")}
            # no password in a record (a secret: the .env's LUX_PG_PASSWORD);
            # the sample's placeholder, or a blank, is taken out
            blank_password = "password" in rec and (not rec["password"] or
                                                    rec["password"] in PostgresServer.PLACEHOLDERS)
            if blank_password or any(rec.get(k) != v for k, v in resolved.items()):
                rec.update(resolved)
                if blank_password:
                    del rec["password"]
                write_json(caches, rec)
                out(f"  cache defaults: placeholders in caches.json -> user {rec['user']}, dbname {rec['dbname']}")
        self.basepath, self.base = root, base

    # --- a pipeline-configs checkout -------------------------------------------

    def checkout_configs(self):
        """The installed checkout's configuration directory (the one with
        ``system/config_cache`` and ``subs``, `configs_dir`), or None."""
        return configs_dir(self.root / "pipeline-configs")

    def install_checkout(self, source):
        source = Path(source).resolve()
        configs = configs_dir(source)
        if configs is None:
            raise ValueError(f"{source} has no system/config_cache (nor configs/system/config_cache); "
                             f"not a pipeline-configs checkout")
        installed = self.checkout_configs()
        target = self.root / "pipeline-configs"
        if installed is not None:
            self.out(f"  configuration: {target} exists, kept (not re-copied from {source})")
        elif source == target.resolve():
            installed = configs
            self.out(f"  configuration: using the checkout at {target}")
        else:
            # the configuration's files, not the repository's history
            installed = target / configs.relative_to(source)
            shutil.copytree(source, target, ignore=shutil.ignore_patterns(".git"))
            self.out(f"  configuration: copied {source} to {target}")
        self.wire_checkout(installed)

    def clone(self, url):
        root = self.root
        installed = self.checkout_configs()
        if installed is not None:
            self.out(f"  configuration: {installed.parent} exists, kept (not cloned again)")
        else:
            target = root / "pipeline-configs"
            root.mkdir(parents=True, exist_ok=True)
            hint = f"; or lux initialize {root} --samples for the shipped sample configuration"
            try:
                # "--": a url starting with "-" is not an option to git
                result = subprocess.run(["git", "clone", "--", url, str(target)], capture_output=True,
                                        text=True)
            except FileNotFoundError:
                raise RuntimeError(f"git is not installed, so {url} cannot be cloned: install git{hint}") from None
            if result.returncode != 0:
                raise RuntimeError(f"git clone of {url} failed: "
                                   f"{result.stderr.strip() or result.stdout.strip()}{hint}")
            installed = configs_dir(target)
            if installed is None:
                raise RuntimeError(f"{url} has no system/config_cache: not a pipeline-configs repository")
            self.out(f"  configuration: cloned {url} to {target}")
        self.wire_checkout(installed)

    def wire_checkout(self, configs):
        """Point the checkout's sub-config stores at it: each relative
        base_dir made relative to the system directory. The changes are
        written later, as local overrides (`write_wiring`), once the
        local override directory is known: the checkout itself stays as
        git has it, and so do the installation's directories, which are
        its .env's (`ensure_machine_settings`)."""
        self.checkout = True
        system_dir = configs / "system"
        cc = system_dir / "config_cache"
        path, base = find_base_record(cc)
        self.wiring = []
        for fn in sorted(cc.glob("*.json")):
            rec = read_json(fn)
            if rec.get("type") != "config":
                continue
            bd = rec.get("base_dir")
            if bd and not os.path.isabs(bd) and bd != "../subs" and (configs / "subs").is_dir():
                self.wiring.append((fn, {**rec, "base_dir": "../subs"}))
        if not self.wiring:
            self.out("  wiring: already pointed at this installation")
        self.basepath, self.base = system_dir, base

    def write_wiring(self):
        """`wire_checkout`'s changes as local overrides (`change_record`)."""
        changed = []
        for fn, rec in self.wiring:
            self.change_record(fn, rec)
            changed.append(f"{fn.name} base_dir -> ../subs")
        if changed:
            self.out("  wiring: " + "; ".join(changed) + f" (local overrides in {self.local.directory})")

    # --- the records ----------------------------------------------------------------

    def change_record(self, fn, rec):
        """Make the record in file `fn` into `rec` (None: remove it). With
        a `local` (a checkout's `LocalOverrides`) the file is never written: the
        change is the record's local override, a merge patch over the file
        that keeps any change already there; else the file itself is written
        (or removed). Returns the path written."""
        if self.local is None:
            if rec is None:
                fn.unlink()
            else:
                write_json(fn, rec)
            return fn
        return Path(self.local.write(fn.stem, patch_between(read_json(fn), rec)))

    def record_file(self, predicate, local=None):
        """The file of the first configuration record `predicate` accepts,
        in the main directory or any sub-config store of `cfgs`; ``(path,
        record)`` or ``(None, None)``. With `local` (`LocalOverrides`) the
        record is as the local overrides make it (applied before
        `predicate` sees it), and one they remove is not found."""
        cfgs = self.cfgs
        dirs = [Path(cfgs.config_dir) / "config_cache"]
        for store in cfgs.subconfig_stores.values():
            dc = store.get("datacache")
            if dc is not None and getattr(dc, "directory", None):
                dirs.append(Path(dc.directory))
        for d in dirs:
            for fn in sorted(d.glob("*.json")):
                try:
                    rec = read_json(fn)
                except ValueError:
                    continue
                if local is not None and isinstance(rec, dict):
                    rec = local.apply(fn.stem, rec)[0]
                if isinstance(rec, dict) and predicate(rec):
                    return fn, rec
        return None, None

    # --- the steps -----------------------------------------------------------------

    def ensure_configuration(self, args):
        """Install or find the configuration: what ``--clone``, ``--configs``
        or ``--samples`` asks for; else whichever the directory already has
        (a checkout, the samples); else, for a new installation, a clone of
        pipeline-configs."""
        if args.samples and (args.clone or args.configs):
            raise ValueError("--samples installs the shipped samples; it cannot go with --clone or --configs")
        if args.clone:
            return self.clone(args.clone)
        if args.configs:
            return self.install_checkout(args.configs)
        installed = self.checkout_configs()
        samples = (self.root / "config_cache").is_dir()
        if installed is not None and not samples and not args.samples:
            return self.wire_checkout(installed)
        if installed is not None:
            self.out(f"  note: both {installed.parent} and {self.root / 'config_cache'} exist; "
                     f".env decides which is used")
        if samples or args.samples:
            return self.install_samples()
        return self.default_configuration()

    def default_configuration(self):
        """A new installation: the live configuration, cloned."""
        return self.clone(PIPELINE_CONFIGS_URL)

    def choose_env_file(self, args):
        """The `EnvFile` the installation's settings go in (module docstring),
        kept as `env`: a rerun's file, else ``~/.lux/default.env``
        (``~/.lux/.env`` linked to it) on the first install,
        ``~/.lux/<name>.env`` after, or, when the user says no to
        ``~/.lux``, ``<root>/.env``. Sets `env_name`, the ``--env`` name a
        later command needs (None when ``lux`` finds the file by itself)."""
        self.env_name = None
        self.env = self._env_file(args)
        return self.env

    def _env_file(self, args):
        root, out = self.root, self.out
        here, home = EnvFile(root / ".env"), EnvHome()
        if here.exists():
            return here
        earlier = home.find(root)
        if earlier is not None:
            if earlier.path.name not in (DEFAULT_ENV, HOME_ENV):
                self.env_name = earlier.path.stem
            return earlier
        if getattr(args, "no_home_dotenv", False):
            assume = False
        elif getattr(args, "home_dotenv", False):
            assume = True
        else:
            assume = None
        if not self.prompter.yes(f"Keep this installation's settings in {home}, so lux works from any "
                                 f"directory?", assume):
            out(f"  .env: in {root}, not {home}: run lux from there")
            return here
        home.make()
        env = home.add_default()
        if env is not None:
            out(f"  ~/.lux/.env: a link to {DEFAULT_ENV} (lux reads it from anywhere; "
                f"lux --env default names it too)")
            return env
        env = home.add(root)
        self.env_name = env.path.stem
        out(f"  ~/.lux/.env: kept (another installation's); this one is {env}: "
            f"lux --env {self.env_name}")
        return env

    def ensure_dotenv(self):
        """`env` (`choose_env_file`) points at `basepath`, and has the
        variables every installation gets to fill in (`BLANK_ENV_VALUES`).
        One pointing at another installation is left alone."""
        env, basepath, out = self.env, self.basepath, self.out
        if env.exists():
            current = env.basepath
            if current == str(basepath):
                out(f"  {env}: kept (LUX_BASEPATH={basepath})")
            elif current and (Path(current) / "config_cache").is_dir():
                out(f"  {env}: kept; it points at {current}, not {basepath} -- edit it to switch")
                return
            else:
                out(f"  {env}: rewritten (was LUX_BASEPATH={current or '<unset>'}, which has no "
                    f"config_cache)")
                env.set({"LUX_BASEPATH": basepath}, replace=True)
        else:
            out(f"  {env}: written (LUX_BASEPATH={basepath})")
            env.write(f"LUX_BASEPATH={EnvFile.quote(basepath)}\n")
        added = env.set(BLANK_ENV_VALUES)
        if added:
            out(f"  {env}: {', '.join(added)} added with no value, to fill in (env.template)")

    def ensure_machine_alias(self, args):
        """This machine's alias in the .env at `env` (``LUX_MACHINE_ALIAS``):
        ``--machine-alias``, else one already set (there or in the base
        record) kept, else asked for, suggesting the host name (a script
        gets it). One that is not an alias is asked for again; a bad
        ``--machine-alias`` raises. A .env pointing at another
        installation than `basepath` is left alone. Returns the alias
        (None when nothing was settled)."""
        env, out = self.env, self.out
        current_bp = env.basepath
        if self.basepath is not None and current_bp and current_bp != str(self.basepath):
            return (env.values.get("LUX_MACHINE_ALIAS") or "").strip() or None
        given = getattr(args, "machine_alias", None)
        if given:
            problem = SETTING["machine_alias"].problem(given)
            if problem:
                raise ValueError(f"--machine-alias: {problem}")
            if env.set({"LUX_MACHINE_ALIAS": given}, replace=True):
                out(f"  {env}: LUX_MACHINE_ALIAS={given}")
            else:
                out(f"  machine alias: {given} (kept)")
            return given
        current = (env.values.get("LUX_MACHINE_ALIAS") or "").strip() \
            or self.base.get("machine_alias") or ""
        if current and not SETTING["machine_alias"].problem(current):
            out(f"  machine alias: {current} (kept)")
            return current
        if current:
            out(f"  machine alias: {SETTING["machine_alias"].problem(current)}")
        suggested = suggest_machine_alias()
        while True:
            alias = self.prompter.name("A short name for this machine, where its uploads go "
                                       "(backups under backup/<alias>/)", suggested)
            problem = SETTING["machine_alias"].problem(alias)
            if not problem:
                break
            out(f"  {problem}")
            if not self.prompter.at_keyboard():
                raise ValueError(f"no alias for this machine: {problem}; rerun with "
                                 f"--machine-alias NAME")
        env.set({"LUX_MACHINE_ALIAS": alias}, replace=True)
        out(f"  {env}: LUX_MACHINE_ALIAS={alias}"
            + ("" if self.prompter.at_keyboard() else " (the host name: --machine-alias to choose one)"))
        return alias

    def ensure_machine_settings(self):
        """A pipeline-configs installation's machine settings, in its .env:
        ``LUX_BASE_DIR`` (`root`) and the directories of `ENV_LAYOUT` the
        system record does not set. A variable the .env already sets is
        kept. Then this process reads them (`EnvFile.use`), and `base`
        becomes the settings as `Config` will see them."""
        env = self.env
        if self.checkout:
            wanted = {"LUX_BASE_DIR": str(self.root)}
            wanted.update({var: rel for var, rel in ENV_LAYOUT.items()
                           if not self.base.get(MACHINE_VARIABLES[var].key)})
            added = env.set(wanted)
            self.out(f"  {env}: " + (f"machine settings added: {', '.join(added)}" if added
                                     else "machine settings kept"))
        env.use()
        self.base = env.settings(self.base)

    def under_base_dir(self, value):
        """`value`, a directory setting, as a path: under the base record's
        ``base_dir`` (else `root`) when it is relative."""
        return Path(value) if os.path.isabs(value) else Path(self.base.get("base_dir") or self.root) / value

    def make_directories(self):
        """Every ``*_dir`` of `DIR_KEYS` `base` names (the base record's
        settings, with the .env's over them: `EnvFile.settings`), resolved
        under its ``base_dir`` (else `root`) when relative; ``(created,
        existing)`` paths."""
        created, existing = [], []
        for key in DIR_KEYS:
            value = self.base.get(key)
            if not value:
                continue
            p = self.under_base_dir(value)
            (existing if p.is_dir() else created).append(p)
            p.mkdir(parents=True, exist_ok=True)
        return created, existing

    def use_local_overrides(self):
        """A checkout's `local`, the `LocalOverrides` of the directory the
        .env names (``LUX_LOCAL_CONFIG``), with the wiring written into it.
        The samples have none: their records are edited in place."""
        if not self.checkout:
            return
        local_dir = self.base.get("local_config_dir")
        if not local_dir:
            raise ValueError(f"{self.env} sets no LUX_LOCAL_CONFIG: the checkout's records are "
                             f"never written, so this machine's changes need it")
        self.local = LocalOverrides(str(self.under_base_dir(local_dir)))
        self.write_wiring()

    def fetch_schemas(self):
        """Download the validator's schema files into ``<data_dir>/schema/``
        (`missing_schema_files`: files already present are kept);
        ``(present, fetched, failed)`` file counts and names, or None when
        the base record names no data_dir."""
        data_dir = self.base.get("data_dir")
        if not data_dir:
            return None
        sdir = self.under_base_dir(data_dir) / "schema"
        missing = missing_schema_files(str(sdir))
        present = len(schema_file_names()) - len(missing)
        sdir.mkdir(parents=True, exist_ok=True)
        fetched, failed = [], []
        for fn in missing:
            try:
                r = requests.get(SCHEMA_BASE_URL + fn, timeout=(10, 60), headers={"User-Agent": USER_AGENT})
                r.raise_for_status()
                json.loads(r.text)
                (sdir / fn).write_text(r.text)
                fetched.append(fn)
            except Exception as e:
                logger.warning(f"could not fetch {SCHEMA_BASE_URL}{fn}: {e}")
                failed.append(fn)
        return present, fetched, failed

    def probe_postgres(self):
        """``(ok, detail)`` for the Postgres the cache defaults name."""
        server = PostgresServer.of(self.cfgs)
        try:
            return True, server.probe()
        except Exception as e:
            return False, f"{server.describe()}: {type(e).__name__}: {str(e).strip()}"

    def write_env(self, env, values):
        """Set `values` in `env` (`EnvFile.set`, replacing) and use it; False,
        having said why, for a value a .env cannot hold (`EnvFile.quote`),
        with nothing written."""
        try:
            env.set(values, replace=True)
        except ValueError as e:
            self.out(f"  database: not configured ({', '.join(values)}): {e}; change it and rerun")
            return False
        env.use()
        return True

    def setup_database(self, name=None, assume=None):
        """Create (or adopt) Postgres database `name` for this installation and
        configure an empty idmap in it, asking first (`assume` answers for
        ``--create-db``); every part is skipped when already done, so a
        rerun only completes and verifies. With no `name`, a person at the
        keyboard is asked for one (default ``lux``, or the database already
        configured); a script gets ``lux``. In a checkout the database is
        named in its .env (``LUX_PG_DBNAME``, ``LUX_PG_USER``), not in the
        cache defaults record, and the idmap record's switch is a local
        override (`change_record`)."""
        cfgs, out = self.cfgs, self.out
        env_file = self.env if self.checkout else None
        server = PostgresServer.of(cfgs)
        pg = server.settings
        configured_db = (cfgs.defaults.get("cache") or {}).get("dbname")

        cache_fn, cache_rec = self.record_file(lambda r: r.get("type") == "caches" or
                                               (r.get("type") == "default" and r.get("name") == "cache"))
        idmap_name = getattr(cfgs, "idmap_name", None)
        if not idmap_name:
            # what an installation from the samples before they set it has
            base = cfgs.record_origins.get(cfgs.base_record_key or "", {}).get("path") or "the base record"
            raise ValueError(f'{base} has no idmap_name; add "idmap_name": "idmap" (the name of the '
                             f"idmap's map record) and rerun")
        map_fn, map_rec = self.record_file(lambda r: r.get("type") == "map" and r.get("name") == idmap_name,
                                           self.local)
        token_fn = Path(AbstractIdmap.update_token_path(cfgs))
        if cache_fn is None:
            raise ValueError("no cache defaults record (caches.json or default_cache.json) to point at the database")
        if map_fn is None:
            raise ValueError(f"no map record named {idmap_name!r} to configure")

        if not name:
            # the token is written only when a database was set up here (or by
            # a real build), so with it the cache defaults name that database
            configured = configured_db if (map_rec.get("storeClass") == POSTGRES_IDMAP
                                           and token_fn.exists()) else None
            default = configured or DEFAULT_DBNAME
            name = default if assume is not None else \
                self.prompter.name("Name of the Postgres database for the pipeline", default)
        check_database_name(name)
        exists, can_create = server.database_status(name)

        todo = []
        if not exists:
            todo.append("create the database")
        if configured_db != name:
            todo.append("point the cache defaults at it")
        if map_rec.get("storeClass") != POSTGRES_IDMAP:
            todo.append("switch the idmap to Postgres")
        if not token_fn.exists():
            todo.append("write the update token")

        if not exists and not can_create:
            where = "LUX_PG_DBNAME in the .env" if env_file else f"dbname in {cache_fn.name}"
            out(f"  database: '{name}' does not exist and {pg['user']} may not create databases; "
                f"create it, or set {where} to one that exists, and rerun")
            return False
        if todo:
            verb = "Use the existing" if exists else "Create a"
            if not self.prompter.no_by_default(f"{verb} Postgres database '{name}' for the pipeline and "
                                               f"set up an empty idmap in it?", assume):
                out(f"  database: skipped (rerun with --create-db to {'adopt' if exists else 'create'} '{name}')")
                return False
            if not exists:
                server.create_database(name)
                out(f"  database: created '{name}'")
            else:
                out(f"  database: using existing '{name}'")
        else:
            out(f"  database: '{name}' already configured")

        # a password in the cache defaults record (the sample's placeholder
        # was taken out by `make`): moved to the .env on any run, not only one
        # that points the record at a new database
        recorded_password = cache_rec.get("password") not in (None, "", *PostgresServer.PLACEHOLDERS)
        if configured_db != name and env_file is not None:
            values = {"LUX_PG_DBNAME": name}
            if pg["user"]:
                values["LUX_PG_USER"] = pg["user"]
            if pg["password"]:
                values["LUX_PG_PASSWORD"] = pg["password"]
            if not self.write_env(env_file, values):
                return False
            out(f"  cache defaults: {env_file.path.name} -> LUX_PG_DBNAME={name}")
        elif env_file is None and (configured_db != name or recorded_password):
            # a secret is never written to a record (config_schema.SECRET_KEYS):
            # the password goes in the installation's .env, its owner's alone.
            # The .env first: if it cannot be written the record is left as it
            # was, and the password is still in one of the two
            if pg["password"]:
                if not self.write_env(self.env, {"LUX_PG_PASSWORD": pg["password"]}):
                    return False
                out(f"  cache defaults: {self.env.path.name} -> LUX_PG_PASSWORD (not in {cache_fn.name})")
            if configured_db != name:
                cache_rec["dbname"] = name
                cache_rec["user"] = pg["user"]
            cache_rec.pop("password", None)
            write_json(cache_fn, cache_rec)
            if configured_db != name:
                out(f"  cache defaults: {cache_fn.name} -> dbname {name}")
        if map_rec.get("storeClass") != POSTGRES_IDMAP:
            map_rec["storeClass"] = POSTGRES_IDMAP
            written = self.change_record(map_fn, map_rec)
            out(f"  idmap: {map_fn.name} -> {POSTGRES_IDMAP}"
                + (f" (local override {written})" if self.local is not None else ""))
        if not token_fn.exists():
            token_fn.parent.mkdir(parents=True, exist_ok=True)
            token_fn.write_text(f"__{date.today().strftime('%Y%m%d')}__\n")
            out(f"  update token: {token_fn}")

        # the empty tables: building the idmap creates them (IF NOT EXISTS), and
        # on a rerun this is the verification. A Config of its own, not `cfgs`:
        # the records and the .env written just above (the database's name,
        # the idmap's store) are what it must be built from
        fresh = Config(basepath=str(self.basepath))
        idmap = fresh.get_idmap()
        out(f"  idmap tables: {'verified' if not todo else 'created'} in '{name}' "
            f"({type(idmap).__name__}, {len(idmap):,} entries)")
        return True

    def ensure_refgraph_token(self):
        """The local reference graph's access token (`ReferenceGraph`,
        ``<refgraph_dir>/access_token``, 0600), made now rather than at its
        first build; kept when there is one. A graph served from another
        machine (``LUX_REFGRAPH_URL``) has its operator's token: none is
        made, the line says where it goes. Returns the path."""
        from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
        graph = ReferenceGraph(self.cfgs)
        path = graph.token_path()
        if not graph.is_local():
            state = "there" if graph.read_token() else "not there yet"
            self.out(f"  reference graph: {graph.url} is not on this machine: its operator's "
                     f"access token goes in {path} ({state})")
        elif graph.read_token():
            self.out(f"  reference graph: access token kept in {path}")
        else:
            graph.token()
            self.out(f"  reference graph: access token written to {path}")
        return path

    def ensure_completion(self):
        """Bash completion (`completion`): ``~/.lux/lux.bash`` written when
        the installation's .env is in ``~/.lux`` and there is no script
        there; one that is there is left as it is (``lux completion >``
        makes it again; `lux testinstall` says when it is out of date).
        Returns where the script is or would go: ``~/.lux/lux.bash``, or
        ``<root>/lux.bash`` when the .env is not in ``~/.lux``."""
        from lux_pipeline.cli import completion
        if self.env.path.parent != EnvHome().path:
            return self.root / "lux.bash"
        try:
            path = completion.write_home_script()
        except Exception as e:     # Tab completion is never worth stopping for
            self.out(f"  bash completion: not written: {type(e).__name__}: {e}")
            return completion.home_script()
        if path is not None:
            self.out(f"  bash completion: {completion.shown(path)} written")
        return completion.home_script()

    def completion_steps(self, script):
        """The "Next:" lines that turn on Tab completion: make `script` when
        it is not there, else source it from bash's startup file unless that
        is done already. Nothing for a shell that is not bash."""
        from lux_pipeline.cli import completion
        if not completion.uses_bash():
            return []
        startup = completion.shown(completion.startup_file())
        if not script.is_file():
            return [f"  lux completion > {completion.shown(script)}   # Tab completion for lux: "
                    f"source it from {startup}"]
        if completion.sourced(script):
            return []
        return [f"  echo 'source {completion.shown(script)}' >> {startup}   "
                f"# Tab completion for lux"]

    # --- the whole -------------------------------------------------------------------

    def run(self, args):
        """Every step in turn, for the options `args`; returns `basepath`."""
        root, out = self.root, self.out
        root.mkdir(parents=True, exist_ok=True)
        out(f"Installation at {root}")
        self.ensure_configuration(args)
        self.choose_env_file(args)
        self.ensure_dotenv()
        script = self.ensure_completion()
        self.ensure_machine_settings()
        alias = self.ensure_machine_alias(args)
        if alias:
            self.base["machine_alias"] = alias
            os.environ["LUX_MACHINE_ALIAS"] = alias
        created, existing = self.make_directories()
        out(f"  directories: {len(created)} created, {len(existing)} existing"
            + (" (" + ", ".join(str(p.relative_to(root)) if str(p).startswith(str(root)) else str(p)
                                for p in created) + ")" if created else ""))
        self.use_local_overrides()
        schemas = None if getattr(args, "no_schemas", False) else self.fetch_schemas()
        if schemas is not None:
            present, fetched, failed = schemas
            sdir = self.under_base_dir(self.base["data_dir"]) / "schema"
            out(f"  schemas: {present} present, {len(fetched)} fetched into {sdir}"
                + (f"; FAILED: {', '.join(failed)} (rerun when {SCHEMA_BASE_URL} is reachable)" if failed else ""))
        out("Services, with the installed settings:")
        self.cfgs = Config(basepath=str(self.basepath))
        self.problems = []
        pg_ok, detail = self.probe_postgres()
        if pg_ok:
            out(f"  postgres: OK: {detail}")
        else:
            out(f"  postgres: NOT REACHABLE: {detail}")
            self.problems.append("postgres")
        if pg_ok and not getattr(args, "no_create_db", False):
            try:
                self.setup_database(args.dbname, True if getattr(args, "create_db", False) else None)
            except Exception as e:
                out(f"  database: FAILED: {type(e).__name__}: {e}")
                self.problems.append("the database")
        try:
            self.ensure_refgraph_token()
        except Exception as e:
            out(f"  reference graph: FAILED: {type(e).__name__}: {e}")
        out("Next:")
        if self.problems:
            out(f"  start or configure {' and '.join(self.problems)} (the cache defaults and the map "
                f"records in {self.basepath}/config_cache), then run lux initialize {root} again: it "
                f"carries on from here")
        lux = (f"cd {root} && lux" if self.env.path == root / ".env"
               else f"lux --env {self.env_name}" if self.env_name else "lux")
        if getattr(self.cfgs, "artifacts", None):
            out(f"  {lux} artifact --stale   # the files a build reads (docs/artifacts.md)")
        out(f"  {lux} testinstall")
        for line in self.completion_steps(script):
            out(line)
        return self.basepath


class CommandHandler(BaseHandler):
    position = 10
    runnable = False

    needs_configs = False
    # makes the installation: runs before one exists
    needs_installation = False

    def add_args(self, ap):
        ap.add_argument("--no-schemas", action="store_true",
                        help="Do not fetch the Linked Art JSON schemas the validator reads")
        ap.add_argument("--dbname",
                        help="The Postgres database to create or adopt for the pipeline "
                             "(default: asked, lux; a script gets lux)")
        ap.add_argument("--create-db", action="store_true",
                        help="Create the database and the idmap without asking (for scripts)")
        ap.add_argument("--no-create-db", action="store_true",
                        help="Never offer to create the database")
        ap.add_argument("--home-dotenv", action="store_true",
                        help="Keep a new installation's .env in ~/.lux (default.env, with ~/.lux/.env "
                             "linked to it, on the first install; else <name>.env) without asking")
        ap.add_argument("--no-home-dotenv", action="store_true",
                        help="Keep a new installation's .env in its directory, <dir>/.env, "
                             "not in ~/.lux; read when lux runs from there")
        ap.add_argument("--machine-alias", metavar="NAME",
                        help="This machine's alias, LUX_MACHINE_ALIAS in its .env: where its "
                             "uploads go (backups under backup/<alias>/); default: asked, "
                             "suggesting the host name (a script gets the host name)")
        ap.add_argument("directory", nargs="?", default=".",
                        help="Where the installation lives (default: the current directory)")
        ap.add_argument("--configs", metavar="PATH",
                        help="A pipeline-configs checkout (or any directory with system/config_cache) "
                             "to install from instead of cloning one")
        ap.add_argument("--clone", nargs="?", const=PIPELINE_CONFIGS_URL, metavar="URL",
                        help=f"git clone a configuration repository into the directory (default "
                             f"{PIPELINE_CONFIGS_URL}, which a new installation gets anyway)")
        ap.add_argument("--samples", action="store_true",
                        help="Install the sample configuration shipped in docs/sample_config "
                             "instead of cloning pipeline-configs")

    def process(self, args, rest):
        super().process(args, rest)
        if args.dbname is not None:
            check_database_name(args.dbname, "--dbname")
        return Installation(Path(args.directory).resolve(), Prompter()).run(args)
