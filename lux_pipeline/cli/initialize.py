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
store's ``base_dir``, the maps moved off Redis, the idmap switched to
Postgres) goes in the local override directory, ``<dir>/local``
(``LUX_LOCAL_CONFIG`` in the .env), as merge patches over the records
(`config.LocalOverrides`, `change_record`). The samples' copy in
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
(`write_private`): it may hold the database's password. A rerun with no flags finds
whichever is installed. Every ``*_dir`` the base record or the ``.env``
names is created under ``<dir>``. The sample ``caches.json``
placeholders (``USERNAME``, ``DBNAME``) become the current user and
``PASSWORD`` empty, the local-socket defaults of a development machine.
The Linked Art JSON schemas the validator reads are fetched into
``<data_dir>/schema/`` unless ``--no-schemas`` is given; only missing
files are fetched.

Postgres and Redis are then probed with the installed settings and
reported. When map records keep maps in Redis (the samples' networkmap and
redirects), you are asked whether to keep using Redis for them
(``--redis`` answers yes, ``--no-redis`` no; with no one at the keyboard
the configuration is left as it is): no moves each to its Postgres store
(``storage.idmap.postgres.IdMap``, ``ReferenceMap``,
``NetworkOperationMap``, Redis's host / port / db dropped) and removes
the records of Redis multimaps nothing in the pipeline reads (redirects,
record_refs), so Postgres is the only server the pipeline needs. Maps
left in a Redis that does not answer are reported as something to fix.
When Postgres answers and the role may create databases, you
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

from lux_pipeline.config import ENV_POSTGRES, ENV_SETTINGS, Config, LocalOverrides, \
    machine_alias_problem, patch_between
from lux_pipeline.process.validator import SCHEMA_BASE_URL, schema_file_names

from . import _services
from ._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")
USER_AGENT = "lux-pipeline/0.1 (+https://github.com/project-lux/data-pipeline)"

SAMPLES = Path(__file__).resolve().parent.parent.parent / "docs" / "sample_config"
PIPELINE_CONFIGS_URL = "https://github.com/project-lux/pipeline-configs.git"
POSTGRES_IDMAP = "storage.idmap.postgres.IdMap"
DIR_KEYS = ("data_dir", "dumps_dir", "exports_dir", "nt_dir", "backup_dir", "indexes_dir", "log_dir",
            "temp_dir", "local_config_dir")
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
MACHINE_VARS = {**ENV_SETTINGS, **ENV_POSTGRES}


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


def change_record(fn, rec, local=None):
    """Make the record in file `fn` into `rec` (None: remove it). With
    `local` (a checkout's `LocalOverrides`) the file is never written: the
    change is the record's local override, a merge patch over the file
    that keeps any change already there; else the file itself is written
    (or removed). Returns the path written."""
    if local is None:
        if rec is None:
            fn.unlink()
        else:
            write_json(fn, rec)
        return fn
    return Path(local.write(fn.stem, patch_between(read_json(fn), rec)))


def find_base_record(config_cache):
    """``(path, record)`` of the ``system`` or ``base`` record in a config_cache."""
    for name in ("system", "base"):
        p = config_cache / f"{name}.json"
        if p.exists():
            return p, read_json(p)
    raise ValueError(f"No system.json or base.json in {config_cache}")


def make_directories(root, base):
    """Every ``*_dir`` `base` names (the base record's settings, with the
    .env's over them: `machine_settings`), resolved under its ``base_dir``
    (else `root`) when relative; ``(created, existing)`` paths."""
    created, existing = [], []
    top = Path(base.get("base_dir") or root)
    for key in DIR_KEYS:
        value = base.get(key)
        if not value:
            continue
        p = Path(value) if os.path.isabs(value) else top / value
        (existing if p.is_dir() else created).append(p)
        p.mkdir(parents=True, exist_ok=True)
    return created, existing


def read_env_file(env_file):
    """The ``LUX_`` variables a .env sets, ``{}`` when there is none."""
    from dotenv import dotenv_values
    if not Path(env_file).is_file():
        return {}
    return {k: v for k, v in dotenv_values(env_file).items() if k.startswith("LUX_") and v is not None}


# the settings of the first installation in ~/.lux, and the name of the
# symlink to it lux reads from anywhere (runtime.dotenv_paths)
DEFAULT_ENV = "default.env"
HOME_ENV = ".env"
# a .env every installation gets, to fill in (env.template)
BLANK_ENV_VALUES = {"LUX_GOOGLE_SHEET_ID": ""}


def lux_home():
    """``~/.lux``, where `choose_env_file` keeps an installation's .env."""
    return Path.home() / ".lux"


def env_name(root, home):
    """A name for `root`'s file in `home`, ``<name>.env`` for ``lux --env
    <name>``: the directory's name, made safe, never ``default``, with a
    number added when another installation has it."""
    base = re.sub(r"[^A-Za-z0-9_.-]+", "-", root.name).strip(".-") or "lux"
    if base == "default":
        base = "lux-default"
    name, n = base, 1
    while (home / f"{name}.env").exists() or (home / f"{name}.env").is_symlink():
        n += 1
        name = f"{base}-{n}"
    return name


def env_for_installation(root, home):
    """The .env in `home` an earlier run wrote for the installation at
    `root`: the one whose LUX_BASEPATH is `root` or under it (a layout
    change since moves it: `ensure_dotenv` points it back). None for none."""
    if not home.is_dir():
        return None
    found = []
    for fn in sorted(home.iterdir()):
        if fn.name == HOME_ENV or not fn.name.endswith(".env") or not fn.is_file():
            continue
        bp = dotenv_basepath(fn)
        if bp and (Path(bp) == root or root in Path(bp).parents):
            found.append(fn)
    # the plain ~/.lux/.env of an installation from before default.env
    plain = home / HOME_ENV
    if not found and plain.is_file() and not plain.is_symlink():
        bp = dotenv_basepath(plain)
        if bp and (Path(bp) == root or root in Path(bp).parents):
            found.append(plain)
    return found[0] if found else None


def shown(env):
    """`env` as initialize reports it: ``~/.lux/<file>`` in ``~/.lux``,
    ``.env`` in the installation."""
    env = Path(env)
    if env.parent == lux_home():
        return f"~/.lux/{env.name}"
    return env.name


def ask_yes(question, assume=None):
    """``assume`` True/False decides without asking; otherwise ask when a
    person is at the keyboard, and answer yes when not (or on Enter)."""
    if assume is not None:
        return assume
    if not sys.stdin.isatty():
        return True
    return input(f"{question} [Y/n] ").strip().lower() not in ("n", "no")


# a .env's mode: its owner's alone. It may hold the database's password
# (LUX_PG_PASSWORD), and runtime.dotenv_problem refuses one others can write
ENV_MODE = 0o600


def write_private(path, text):
    """Write `text` to the file at `path`, readable and writable by its
    owner only (`ENV_MODE`): a new file is created so, an existing one is
    made so before anything is written to it."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, ENV_MODE)
    try:
        os.fchmod(fd, ENV_MODE)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def set_env_values(env_file, values, replace=False):
    """Write `values` (``{variable: value}``) into the .env at `env_file`:
    a variable it does not set yet is appended; one it sets is kept,
    unless `replace`. Every other line stays as it is; the file is left
    its owner's alone (`write_private`). Returns the variables written."""
    path = Path(env_file)
    lines = path.read_text().splitlines() if path.exists() else []
    written = []
    for var, value in values.items():
        line = f"{var}={value}"
        at = [i for i, l in enumerate(lines) if l.strip().split("=", 1)[0].strip() == var]
        if at:
            if not replace or lines[at[0]] == line:
                continue
            lines[at[0]] = line
        else:
            lines.append(line)
        written.append(var)
    if written:
        write_private(path, "\n".join(lines) + "\n")
    return written


def machine_settings(base, env_file):
    """The installation's settings as `Config` will read them: the base
    record's, with those the .env at `env_file` sets over them
    (`config.ENV_SETTINGS`)."""
    out = dict(base)
    for var, value in read_env_file(env_file).items():
        if var in ENV_SETTINGS and value.strip():
            out[ENV_SETTINGS[var]] = value.strip()
    return out


def use_env_file(env_file):
    """Make this process read the installation's machine settings, as a
    ``lux`` started there would: every machine variable (`MACHINE_VARS`)
    taken from the .env at `env_file`, none from elsewhere."""
    for var in MACHINE_VARS:
        os.environ.pop(var, None)
    os.environ.update({k: v for k, v in read_env_file(env_file).items() if k in MACHINE_VARS})


def dotenv_basepath(env_file):
    """The LUX_BASEPATH an existing .env sets, or ``""``."""
    try:
        for line in Path(env_file).read_text().splitlines():
            if line.strip().startswith("LUX_BASEPATH"):
                value = line.split("=", 1)[1].strip().strip("'\"")
                return value
    except OSError:
        pass
    return ""


def record_file(cfgs, predicate, local=None):
    """The file of the first configuration record `predicate` accepts,
    in the main directory or any sub-config store; ``(path, record)`` or
    ``(None, None)``. With `local` (`LocalOverrides`) the record is as
    the local overrides make it, and one they remove is not found."""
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


def probe_postgres(cfgs):
    """``(ok, detail)`` for the Postgres the cache defaults name."""
    pg = _services.postgres_settings(cfgs.defaults.get("cache") or {})
    try:
        return True, _services.probe_postgres(pg)
    except Exception as e:
        return False, f"{_services.describe_postgres(pg)}: {type(e).__name__}: {str(e).strip()}"


def redis_maps(cfgs):
    """The names of the map records kept in Redis, sorted."""
    default = (cfgs.defaults.get("map") or {}).get("storeClass") or ""
    return sorted(n for n, r in cfgs.map_stores.items()
                  if "redis" in str(r.get("storeClass") or default).lower())


def probe_redis(cfgs):
    """``[(ok, detail)]`` for each Redis server a map record names."""
    out = []
    for host, port in _services.redis_targets(cfgs.map_stores.values(), cfgs.defaults.get("map") or {}):
        try:
            out.append((True, _services.probe_redis(host, port)))
        except Exception as e:
            out.append((False, f"{host}:{port}: {type(e).__name__}: {str(e).strip()}"))
    return out


# the Postgres store for each Redis one that has one
REDIS_TO_POSTGRES = {
    "IdMap": "storage.idmap.postgres.IdMap",
    "ReferenceMap": "storage.idmap.postgres.ReferenceMap",
    "NetworkOperationMap": "storage.idmap.postgres.NetworkOperationMap",
}
# Redis-only stores that nothing in the pipeline reads (the redirects and
# record_refs maps): their records are removed rather than moved
REDIS_UNREAD = ("MultiMap", "TransitiveMultiMap")
REDIS_KEYS = ("host", "port", "db")


def move_maps_to_postgres(cfgs, out=print, local=None):
    """Rewrite every map record kept in Redis to use Postgres: the store
    class swapped for the Postgres one and Redis's host / port / db
    dropped (the Postgres maps use the cache defaults' database); a map
    whose Redis store nothing reads is removed. With `local` (a
    checkout's `LocalOverrides`) each change is a local override and the
    checkout is not written (`change_record`). Returns the names left in
    Redis (a store with no Postgres equivalent)."""
    default = (cfgs.defaults.get("map") or {}).get("storeClass") or ""
    left = []
    for name in redis_maps(cfgs):
        fn, rec = record_file(cfgs, lambda r, n=name: r.get("type") == "map" and r.get("name") == n,
                              local)
        if fn is None:
            left.append(name)
            out(f"  {name}: no record file found to change")
            continue
        cls = str(rec.get("storeClass") or default).rsplit(".", 1)[-1]
        if cls in REDIS_TO_POSTGRES:
            rec["storeClass"] = REDIS_TO_POSTGRES[cls]
            for k in REDIS_KEYS:
                rec.pop(k, None)
            written = change_record(fn, rec, local)
            out(f"  {name}: {fn.name} -> {rec['storeClass']}"
                + (f" (local override {written})" if local is not None else ""))
        elif cls in REDIS_UNREAD:
            written = change_record(fn, None, local)
            out(f"  {name}: removed {fn.name} (a Redis {cls}, which nothing in the pipeline reads)"
                + (f" (local override {written})" if local is not None else ""))
        else:
            left.append(name)
            out(f"  {name}: left in Redis ({cls} has no Postgres store)")
    return left


def is_redis_map(rec):
    return (isinstance(rec, dict) and rec.get("type") == "map"
            and "redis" in str(rec.get("storeClass") or "").lower())


def off_redis(directory):
    """Whether the map records in `directory` have been moved off Redis:
    there are some, and none names a Redis store."""
    maps = []
    for fn in directory.glob("*.json"):
        try:
            rec = read_json(fn)
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("type") == "map":
            maps.append(rec)
    return bool(maps) and not any(is_redis_map(r) for r in maps)


def redis_choice(args, names, reachable):
    """True to keep the maps in Redis, False to move them to Postgres, None
    to leave the configuration as it is (no flag and no one to ask)."""
    if getattr(args, "redis", False):
        return True
    if getattr(args, "no_redis", False):
        return False
    if not sys.stdin.isatty():
        return None
    state = "is running" if reachable else "is not reachable"
    return ask(f"The maps {', '.join(names)} are kept in Redis, which {state}. "
               f"Keep using Redis for them? (no: Postgres instead)")


def ask_name(question, default):
    """A name from the keyboard, `default` when empty or when no person
    is there."""
    if not sys.stdin.isatty():
        return default
    answer = input(f"{question} [{default}]: ").strip()
    return answer or default


def suggest_machine_alias(host=None):
    """A machine alias made from the host name (`socket.gethostname`):
    its first label, lower-cased, anything but letters, digits, ``-`` and
    ``_`` made ``-``; ``lux`` when nothing is left."""
    host = (host if host is not None else socket.gethostname()).split(".", 1)[0].lower()
    alias = re.sub(r"[^a-z0-9_-]+", "-", host).strip("-_")[:40]
    return alias if alias and not machine_alias_problem(alias) else "lux"


def ask(question, assume=None):
    """``assume`` True/False decides without asking; otherwise ask when a
    person is at the keyboard, and answer no when not."""
    if assume is not None:
        return assume
    if not sys.stdin.isatty():
        return False
    return input(f"{question} [y/N] ").strip().lower() in ("y", "yes")


DEFAULT_DBNAME = "lux"


def setup_database(basepath, cfgs, name=None, assume=None, out=print, env_file=None, local=None):
    """Create (or adopt) Postgres database `name` for this installation and
    configure an empty idmap in it, asking first; every part is skipped
    when already done, so a rerun only completes and verifies. With no
    `name`, a person at the keyboard is asked for one (default ``lux``,
    or the database already configured); a script gets ``lux``. With
    `env_file` (a pipeline-configs installation) the database is named in
    that .env (``LUX_PG_DBNAME``, ``LUX_PG_USER``), not in the cache
    defaults record, and with `local` (its `LocalOverrides`) the idmap
    record's switch is a local override (`change_record`)."""
    pg = _services.postgres_settings(cfgs.defaults.get("cache") or {})
    configured_db = (cfgs.defaults.get("cache") or {}).get("dbname")

    cache_fn, cache_rec = record_file(cfgs, lambda r: r.get("type") == "caches" or
                                      (r.get("type") == "default" and r.get("name") == "cache"))
    idmap_name = getattr(cfgs, "idmap_name", None)
    if not idmap_name:
        # what an installation from the samples before they set it has
        base = cfgs.record_origins.get(cfgs.base_record_key or "", {}).get("path") or "the base record"
        raise ValueError(f'{base} has no idmap_name; add "idmap_name": "idmap" (the name of the '
                         f"idmap's map record) and rerun")
    map_fn, map_rec = record_file(cfgs, lambda r: r.get("type") == "map" and r.get("name") == idmap_name,
                                  local)
    token_fn = Path(cfgs.data_dir) / "idmap_update_token.txt"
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
        name = default if assume is not None else ask_name("Name of the Postgres database for the pipeline", default)
    exists, can_create = _services.postgres_database_status(pg, name)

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
        if not ask(f"{verb} Postgres database '{name}' for the pipeline and set up an empty idmap in it?", assume):
            out(f"  database: skipped (rerun with --create-db to {'adopt' if exists else 'create'} '{name}')")
            return False
        if not exists:
            _services.create_database(pg, name)
            out(f"  database: created '{name}'")
        else:
            out(f"  database: using existing '{name}'")
    else:
        out(f"  database: '{name}' already configured")

    if configured_db != name and env_file is not None:
        values = {"LUX_PG_DBNAME": name}
        if pg["user"]:
            values["LUX_PG_USER"] = pg["user"]
        if pg["password"]:
            values["LUX_PG_PASSWORD"] = pg["password"]
        set_env_values(env_file, values, replace=True)
        use_env_file(env_file)
        out(f"  cache defaults: {Path(env_file).name} -> LUX_PG_DBNAME={name}")
    elif configured_db != name:
        cache_rec["dbname"] = name
        cache_rec["user"] = pg["user"]
        cache_rec["password"] = pg["password"]
        write_json(cache_fn, cache_rec)
        out(f"  cache defaults: {cache_fn.name} -> dbname {name}")
    if map_rec.get("storeClass") != POSTGRES_IDMAP:
        map_rec["storeClass"] = POSTGRES_IDMAP
        written = change_record(map_fn, map_rec, local)
        out(f"  idmap: {map_fn.name} -> {POSTGRES_IDMAP}"
            + (f" (local override {written})" if local is not None else ""))
    if not token_fn.exists():
        token_fn.parent.mkdir(parents=True, exist_ok=True)
        token_fn.write_text(f"__{date.today().strftime('%Y%m%d')}__\n")
        out(f"  update token: {token_fn}")

    # the empty tables: building the idmap creates them (IF NOT EXISTS), and
    # on a rerun this is the verification
    fresh = Config(basepath=str(basepath))
    idmap = fresh.get_idmap()
    out(f"  idmap tables: {'verified' if not todo else 'created'} in '{name}' "
        f"({type(idmap).__name__}, {len(idmap):,} entries)")
    return True


def fetch_schemas(data_dir):
    """Download the validator's schema files into ``<data_dir>/schema/``;
    ``(fetched, failed)`` file names. Files already present are kept."""
    sdir = Path(data_dir) / "schema"
    sdir.mkdir(parents=True, exist_ok=True)
    fetched, failed = [], []
    for fn in schema_file_names():
        target = sdir / fn
        if target.exists():
            continue
        try:
            r = requests.get(SCHEMA_BASE_URL + fn, timeout=(10, 60), headers={"User-Agent": USER_AGENT})
            r.raise_for_status()
            json.loads(r.text)
            target.write_text(r.text)
            fetched.append(fn)
        except Exception as e:
            logger.warning(f"could not fetch {SCHEMA_BASE_URL}{fn}: {e}")
            failed.append(fn)
    return fetched, failed


class CommandHandler(BaseHandler):
    needs_configs = False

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
        ap.add_argument("--redis", action="store_true",
                        help="Keep the maps the configuration puts in Redis there, without asking")
        ap.add_argument("--no-redis", action="store_true",
                        help="Move the maps the configuration puts in Redis to Postgres, without asking")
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

    # --- the shipped samples ---------------------------------------------------

    def install_samples(self, root, out=print):
        """``<root>/config_cache`` from docs/sample_config: created, or
        completed with any sample missing from it; records already there
        are kept as they are (your edits survive a rerun). Once the
        installation's maps have moved off Redis (``--no-redis``), the
        samples of Redis maps are not added back."""
        cc = root / "config_cache"
        fresh = not cc.exists()
        cc.mkdir(parents=True, exist_ok=True)
        skip_redis = not fresh and off_redis(cc)
        added = []
        for fn in sorted(SAMPLES.glob("*.json")):
            if not (cc / fn.name).exists():
                if skip_redis and is_redis_map(read_json(fn)):
                    continue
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
            resolved = {k: v for k, v in _services.postgres_settings(rec).items() if k in ("user", "password", "dbname")}
            if any(rec.get(k) != v for k, v in resolved.items()):
                rec.update(resolved)
                write_json(caches, rec)
                out(f"  cache defaults: placeholders in caches.json -> user {rec['user']}, dbname {rec['dbname']}")
        return root, base

    # --- a pipeline-configs checkout -------------------------------------------

    def checkout_configs(self, root):
        """The installed checkout's configuration directory (the one with
        ``system/config_cache`` and ``subs``, `configs_dir`), or None."""
        return configs_dir(root / "pipeline-configs")

    def install_checkout(self, root, source, out=print):
        source = Path(source).resolve()
        configs = configs_dir(source)
        if configs is None:
            raise ValueError(f"{source} has no system/config_cache (nor configs/system/config_cache); "
                             f"not a pipeline-configs checkout")
        installed = self.checkout_configs(root)
        target = root / "pipeline-configs"
        if installed is not None:
            out(f"  configuration: {target} exists, kept (not re-copied from {source})")
        elif source == target.resolve():
            installed = configs
            out(f"  configuration: using the checkout at {target}")
        else:
            # the configuration's files, not the repository's history
            installed = target / configs.relative_to(source)
            shutil.copytree(source, target, ignore=shutil.ignore_patterns(".git"))
            out(f"  configuration: copied {source} to {target}")
        return self.wire_checkout(root, installed, out)

    def clone(self, root, url, out=print):
        installed = self.checkout_configs(root)
        if installed is not None:
            out(f"  configuration: {installed.parent} exists, kept (not cloned again)")
        else:
            target = root / "pipeline-configs"
            root.mkdir(parents=True, exist_ok=True)
            hint = f"; or lux initialize {root} --samples for the shipped sample configuration"
            try:
                result = subprocess.run(["git", "clone", url, str(target)], capture_output=True, text=True)
            except FileNotFoundError:
                raise RuntimeError(f"git is not installed, so {url} cannot be cloned: install git{hint}") from None
            if result.returncode != 0:
                raise RuntimeError(f"git clone of {url} failed: "
                                   f"{result.stderr.strip() or result.stdout.strip()}{hint}")
            installed = configs_dir(target)
            if installed is None:
                raise RuntimeError(f"{url} has no system/config_cache: not a pipeline-configs repository")
            out(f"  configuration: cloned {url} to {target}")
        return self.wire_checkout(root, installed, out)

    def wire_checkout(self, root, configs, out=print):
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
            out("  wiring: already pointed at this installation")
        return system_dir, base

    def write_wiring(self, local, out=print):
        """`wire_checkout`'s changes as local overrides (`change_record`)."""
        changed = []
        for fn, rec in getattr(self, "wiring", []):
            change_record(fn, rec, local)
            changed.append(f"{fn.name} base_dir -> ../subs")
        if changed:
            out("  wiring: " + "; ".join(changed) + f" (local overrides in {local.directory})")

    # --- the steps -----------------------------------------------------------------

    def ensure_configuration(self, root, args, out=print):
        """Install or find the configuration: what ``--clone``, ``--configs``
        or ``--samples`` asks for; else whichever the directory already has
        (a checkout, the samples); else, for a new installation, a clone of
        pipeline-configs."""
        if args.samples and (args.clone or args.configs):
            raise ValueError("--samples installs the shipped samples; it cannot go with --clone or --configs")
        if args.clone:
            return self.clone(root, args.clone, out)
        if args.configs:
            return self.install_checkout(root, args.configs, out)
        installed = self.checkout_configs(root)
        samples = (root / "config_cache").is_dir()
        if installed is not None and not samples and not args.samples:
            return self.wire_checkout(root, installed, out)
        if installed is not None:
            out(f"  note: both {installed.parent} and {root / 'config_cache'} exist; .env decides which is used")
        if samples or args.samples:
            return self.install_samples(root, out)
        return self.default_configuration(root, out)

    def default_configuration(self, root, out=print):
        """A new installation: the live configuration, cloned."""
        return self.clone(root, PIPELINE_CONFIGS_URL, out)

    def choose_env_file(self, root, args, out=print):
        """Where the installation's settings go (module docstring): a
        rerun's file, else ``~/.lux/default.env`` (``~/.lux/.env`` linked
        to it) on the first install, ``~/.lux/<name>.env`` after, or, when
        the user says no to ``~/.lux``, ``<root>/.env``. Sets
        ``self.env_name``, the ``--env`` name a later command needs (None
        when ``lux`` finds the file by itself)."""
        self.env_name = None
        home = lux_home()
        if (root / ".env").exists():
            return root / ".env"
        earlier = env_for_installation(root, home)
        if earlier is not None:
            if earlier.name not in (DEFAULT_ENV, HOME_ENV):
                self.env_name = earlier.name[:-len(".env")]
            return earlier
        if getattr(args, "no_home_dotenv", False):
            assume = False
        elif getattr(args, "home_dotenv", False):
            assume = True
        else:
            assume = None
        if not ask_yes(f"Keep this installation's settings in {home}, so lux works from any "
                       f"directory?", assume):
            out(f"  .env: in {root}, not {home}: run lux from there")
            return root / ".env"
        if not home.exists():
            home.mkdir(mode=0o700, parents=True)
        link = home / HOME_ENV
        default = home / DEFAULT_ENV
        if not default.exists() and not default.is_symlink() \
                and not link.exists() and not link.is_symlink():
            os.symlink(DEFAULT_ENV, link)
            out(f"  ~/.lux/.env: a link to {DEFAULT_ENV} (lux reads it from anywhere; "
                f"lux --env default names it too)")
            return default
        name = env_name(root, home)
        self.env_name = name
        out(f"  ~/.lux/.env: kept (another installation's); this one is ~/.lux/{name}.env: "
            f"lux --env {name}")
        return home / f"{name}.env"

    def ensure_dotenv(self, env, basepath, out=print):
        """`env` (`choose_env_file`) points at `basepath`, and has the
        variables every installation gets to fill in (`BLANK_ENV_VALUES`).
        One pointing at another installation is left alone."""
        label = shown(env)
        wanted = f"LUX_BASEPATH={basepath}\n"
        if env.exists():
            current = dotenv_basepath(env)
            if current == str(basepath):
                out(f"  {label}: kept (LUX_BASEPATH={basepath})")
            elif current and (Path(current) / "config_cache").is_dir():
                out(f"  {label}: kept; it points at {current}, not {basepath} -- edit it to switch")
                return
            else:
                out(f"  {label}: rewritten (was LUX_BASEPATH={current or '<unset>'}, which has no "
                    f"config_cache)")
                set_env_values(env, {"LUX_BASEPATH": basepath}, replace=True)
        else:
            out(f"  {label}: written (LUX_BASEPATH={basepath})")
            write_private(env, wanted)
        added = set_env_values(env, BLANK_ENV_VALUES)
        if added:
            out(f"  {label}: {', '.join(added)} added with no value, to fill in (env.template)")

    def ensure_machine_alias(self, env, base, args, basepath=None, out=print):
        """This machine's alias in the .env at `env` (``LUX_MACHINE_ALIAS``):
        ``--machine-alias``, else one already set (here or in the base
        record) kept, else asked for, suggesting the host name (a script
        gets it). One that is not an alias is asked for again; a bad
        ``--machine-alias`` raises. A .env pointing at another
        installation than `basepath` is left alone. Returns the alias
        (None when nothing was settled)."""
        current_bp = dotenv_basepath(env) if env.exists() else ""
        if basepath is not None and current_bp and current_bp != str(basepath):
            return (read_env_file(env).get("LUX_MACHINE_ALIAS") or "").strip() or None
        given = getattr(args, "machine_alias", None)
        if given:
            problem = machine_alias_problem(given)
            if problem:
                raise ValueError(f"--machine-alias: {problem}")
            if set_env_values(env, {"LUX_MACHINE_ALIAS": given}, replace=True):
                out(f"  {shown(env)}: LUX_MACHINE_ALIAS={given}")
            else:
                out(f"  machine alias: {given} (kept)")
            return given
        current = (read_env_file(env).get("LUX_MACHINE_ALIAS") or "").strip() \
            or base.get("machine_alias") or ""
        if current and not machine_alias_problem(current):
            out(f"  machine alias: {current} (kept)")
            return current
        if current:
            out(f"  machine alias: {machine_alias_problem(current)}")
        suggested = suggest_machine_alias()
        while True:
            alias = ask_name("A short name for this machine, where its uploads go "
                             "(backups under backup/<alias>/)", suggested)
            problem = machine_alias_problem(alias)
            if not problem:
                break
            out(f"  {problem}")
            if not sys.stdin.isatty():
                raise ValueError(f"no alias for this machine: {problem}; rerun with "
                                 f"--machine-alias NAME")
        set_env_values(env, {"LUX_MACHINE_ALIAS": alias}, replace=True)
        out(f"  {shown(env)}: LUX_MACHINE_ALIAS={alias}"
            + ("" if sys.stdin.isatty() else " (the host name: --machine-alias to choose one)"))
        return alias

    def ensure_machine_settings(self, root, base, env, out=print):
        """A pipeline-configs installation's machine settings, in its .env:
        ``LUX_BASE_DIR`` (`root`) and the directories of `ENV_LAYOUT` the
        system record does not set. A variable the .env already sets is
        kept. Then this process reads them (`use_env_file`). Returns the
        settings as `Config` will see them."""
        if getattr(self, "checkout", False):
            wanted = {"LUX_BASE_DIR": str(root)}
            wanted.update({var: rel for var, rel in ENV_LAYOUT.items()
                           if not base.get(ENV_SETTINGS[var])})
            added = set_env_values(env, wanted)
            out(f"  {shown(env)}: " + (f"machine settings added: {', '.join(added)}" if added
                                       else "machine settings kept"))
        use_env_file(env)
        return machine_settings(base, env)

    def ensure_redis(self, cfgs, args, out=print, local=None):
        """Probe the Redis the map records name and settle whether they stay
        there (``--redis``), move to Postgres (``--no-redis``), or, with no
        flag, whatever the person at the keyboard says; with no one there
        the configuration is left alone. Sets ``redis_problem`` when the
        maps stay in a Redis that does not answer. Returns True when
        records were rewritten."""
        self.redis_problem = False
        names = redis_maps(cfgs)
        if not names:
            out("  redis: not used by this configuration")
            return False
        probes = probe_redis(cfgs)
        for ok, detail in probes:
            out(f"  redis: {'OK' if ok else 'NOT REACHABLE'}: {detail}")
        reachable = all(ok for ok, _ in probes)
        keep = redis_choice(args, names, reachable)
        if keep is False:
            out("  maps: moving the maps kept in Redis to Postgres")
            move_maps_to_postgres(cfgs, out, local)
            return True
        if not reachable:
            out(f"  redis: the maps {', '.join(names)} need it; start it, "
                f"or rerun with --no-redis to keep them in Postgres")
            self.redis_problem = True
        return False

    def ensure_completion(self, root, env, out=print):
        """Bash completion (`completion`): ``~/.lux/lux.bash`` written when
        the installation's .env is in ``~/.lux`` and there is no script
        there; one that is there is left as it is (``lux completion >``
        makes it again; `lux testinstall` says when it is out of date).
        Returns where the script is or would go: ``~/.lux/lux.bash``, or
        ``<root>/lux.bash`` when the .env is not in ``~/.lux``."""
        from lux_pipeline.cli import completion
        if Path(env).parent != lux_home():
            return root / "lux.bash"
        try:
            path = completion.write_home_script()
        except Exception as e:     # Tab completion is never worth stopping for
            out(f"  bash completion: not written: {type(e).__name__}: {e}")
            return completion.home_script()
        if path is not None:
            out(f"  bash completion: {completion.shown(path)} written")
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

    # --- the command -------------------------------------------------------------

    def process(self, args, rest):
        super().process(args, rest)
        root = Path(args.directory).resolve()
        root.mkdir(parents=True, exist_ok=True)
        print(f"Installation at {root}")
        self.checkout = False
        self.wiring = []
        basepath, base = self.ensure_configuration(root, args)
        env = self.choose_env_file(root, args)
        self.ensure_dotenv(env, basepath)
        script = self.ensure_completion(root, env)
        base = self.ensure_machine_settings(root, base, env)
        alias = self.ensure_machine_alias(env, base, args, basepath)
        if alias:
            base["machine_alias"] = alias
            os.environ["LUX_MACHINE_ALIAS"] = alias
        created, existing = make_directories(root, base)
        print(f"  directories: {len(created)} created, {len(existing)} existing"
              + (" (" + ", ".join(str(p.relative_to(root)) if str(p).startswith(str(root)) else str(p)
                                  for p in created) + ")" if created else ""))
        local_dir = base.get("local_config_dir") if self.checkout else None
        if self.checkout and not local_dir:
            raise ValueError(f"{shown(env)} sets no LUX_LOCAL_CONFIG: the checkout's records are "
                             f"never written, so this machine's changes need it")
        if local_dir:
            local_dir = Path(local_dir) if os.path.isabs(local_dir) else Path(base.get("base_dir") or root) / local_dir
            self.write_wiring(LocalOverrides(str(local_dir)))
        data_dir = base.get("data_dir")
        if data_dir and not getattr(args, "no_schemas", False):
            data_dir = Path(data_dir) if os.path.isabs(data_dir) else Path(base.get("base_dir") or root) / data_dir
            present = len(schema_file_names()) - len([f for f in schema_file_names() if not (data_dir / "schema" / f).exists()])
            fetched, failed = fetch_schemas(data_dir)
            print(f"  schemas: {present} present, {len(fetched)} fetched into {data_dir / 'schema'}"
                  + (f"; FAILED: {', '.join(failed)} (rerun when {SCHEMA_BASE_URL} is reachable)" if failed else ""))
        print("Services, with the installed settings:")
        cfgs = Config(basepath=str(basepath))
        problems = []
        pg_ok, detail = probe_postgres(cfgs)
        if pg_ok:
            print(f"  postgres: OK: {detail}")
        else:
            print(f"  postgres: NOT REACHABLE: {detail}")
            problems.append("postgres")
        if self.ensure_redis(cfgs, args, local=cfgs.local if self.checkout else None):
            # records were rewritten
            cfgs = Config(basepath=str(basepath))
        elif self.redis_problem:
            problems.append("redis")
        if pg_ok and not getattr(args, "no_create_db", False):
            assume = True if getattr(args, "create_db", False) else None
            try:
                setup_database(basepath, cfgs, args.dbname, assume,
                               env_file=env if self.checkout else None,
                               local=cfgs.local if self.checkout else None)
            except Exception as e:
                print(f"  database: FAILED: {type(e).__name__}: {e}")
                problems.append("the database")
        print("Next:")
        if problems:
            print(f"  start or configure {' and '.join(problems)} (the cache defaults and the map records in "
                  f"{basepath}/config_cache), then run lux initialize {root} again: it carries on from here")
        lux = (f"cd {root} && lux" if env == root / ".env"
               else f"lux --env {self.env_name}" if self.env_name else "lux")
        if getattr(cfgs, "artifacts", None):
            print(f"  {lux} artifact --stale   # the files a build reads (docs/artifacts.md)")
        print(f"  {lux} testinstall")
        for line in self.completion_steps(script):
            print(line)
        return basepath
