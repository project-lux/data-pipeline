"""Process-wide bootstrap for the pipeline configuration.

One place that turns ``LUX_BASEPATH`` (from the environment, ``./.env`` or
``~/.lux/.env``) into a ready `Config` and caches it for the rest of the process.
The CLI entry point and the worker processes the task engines start both call
`get_configs`; nothing imports the CLI to get at the configuration, and
importing this module has no side effects.

A spawned worker starts with the module global at ``None``, so its first
`get_configs` call rebuilds the configuration in that process. That is the
mechanism the engines rely on.

Misconfiguration is allowed to raise. Swallowing exceptions here and leaving
the configuration as ``None`` only moves the failure somewhere less obvious.
"""

import logging
import os
import sys

from lux_pipeline.config import Config
from lux_pipeline.environment import EnvFile
from lux_pipeline.log import warn_once

logger = logging.getLogger("lux_pipeline")

_cfgs = None


def use_env(value):
    """``--env``: load the file `EnvFile.named` finds over the environment
    (it wins over the shell's variables and over ``./.env`` and
    ``~/.lux/.env``, which `get_basepath` then only fills in around it), and
    record it as ``LUX_ENV_FILE``. Spawned workers and subprocesses inherit
    the result. Only its ``LUX_`` variables are read (`EnvFile.values`).
    Raises ``ValueError`` when the file sets no ``LUX_BASEPATH``, or
    belongs to or can be written by another user (`EnvFile.problem`).
    Returns the file."""
    env = EnvFile.named(value)
    fn = env.path
    problem = env.problem()
    if problem:
        raise ValueError(f"not reading --env {value}: {problem}")
    warn_readable(env)
    values = env.values
    if not values.get("LUX_BASEPATH"):
        raise ValueError(f"{fn} does not set LUX_BASEPATH")
    # the shell's machine settings were for whatever it pointed at
    for k in machine_variables():
        os.environ.pop(k, None)
    os.environ.update(values)
    os.environ["LUX_ENV_FILE"] = str(fn)
    reset_configs()
    return fn


def warn_readable(env):
    """A warning, once per process and file, when `env` (an `EnvFile`
    being read) holds a secret other users can read (`EnvFile.warning`)."""
    warning = env.warning()
    if warning:
        warn_once(warning, key=(".env readable", str(env.path)))


def machine_variables():
    """The variables of the machine settings (`config_schema.SETTINGS`,
    `POSTGRES_SETTINGS`): the directories, workers, idmap and Postgres
    connection of one installation."""
    from lux_pipeline.config_schema import MACHINE_VARIABLES
    return tuple(MACHINE_VARIABLES)


def _same_path(a, b):
    return os.path.realpath(os.path.expanduser(a)) == os.path.realpath(os.path.expanduser(b))


def get_basepath():
    """``LUX_BASEPATH``, after loading ``./.env`` and ``~/.lux/.env``. A
    variable already in the environment wins, then the current directory's
    file, then the one in ``~/.lux``. Empty string when unset. Only ``LUX_``
    variables are read (`EnvFile.values`), and a file another user owns or
    can write is skipped with a warning (`EnvFile.problem`).

    The machine settings (`machine_variables`: directories, workers,
    Postgres) belong to an installation: a file that names another
    ``LUX_BASEPATH`` than the one in effect gives none of them (a warning),
    so ``~/.lux/.env`` for one installation never lends its directories to
    another that ``./.env`` names. A file with no ``LUX_BASEPATH`` gives
    them."""
    files = []
    for env in EnvFile.found():
        fn = env.path
        problem = env.problem()
        if problem:
            warn_once(f"not reading {problem}", key=(".env", str(fn)))
            continue
        warn_readable(env)
        files.append((fn, env.values))
    basepath = os.getenv("LUX_BASEPATH") or next(
        (values["LUX_BASEPATH"] for _, values in files if values.get("LUX_BASEPATH")), "")
    machine = set(machine_variables())
    for fn, values in files:
        other = values.get("LUX_BASEPATH")
        foreign = bool(other and basepath and not _same_path(other, basepath))
        skipped = []
        # never overrides: the first to set a variable keeps it
        for k, v in values.items():
            if foreign and k in machine:
                skipped.append(k)
                continue
            os.environ.setdefault(k, v)
        if skipped:
            warn_once(f"{fn}: its LUX_BASEPATH is {other}, not {basepath}: its machine "
                      f"settings ({', '.join(sorted(skipped))}) are not used",
                      key=(".env", str(fn)))
    return os.getenv("LUX_BASEPATH", "")


def get_configs(instantiate=True, basepath=None):
    """The process's `Config`, built on first call and cached after.

    ``instantiate=True`` also calls ``get_idmap()``, ``cache_globals()`` and
    ``instantiate_all()`` (what every worker needs). Pass
    ``instantiate=False`` for a caller that only needs some of those and
    wants to do them itself. Both arguments matter only on the call that
    builds the configuration.

    Raises ``RuntimeError`` when ``LUX_BASEPATH`` is unset and no
    ``basepath`` is given.
    """
    global _cfgs
    if _cfgs is None:
        bp = basepath or get_basepath()
        if not bp:
            raise RuntimeError("LUX_BASEPATH is not set (no ./.env or ~/.lux/.env found)")
        cfgs = Config(basepath=bp)
        if instantiate:
            cfgs.get_idmap()
            cfgs.cache_globals()
            cfgs.instantiate_all()
        _cfgs = cfgs
    return _cfgs


def reset_configs():
    """Forget the cached configuration, so the next `get_configs` rebuilds it.

    For tests, and for forked workers that want their own connections rather
    than the parent's."""
    global _cfgs
    _cfgs = None


def configure_logging(level="INFO", stream=None):
    """Attach one ``StreamHandler`` to the ``lux_pipeline`` logger at `level`,
    replacing any handlers already there. Returns the handler.

    `stream` defaults to whatever ``sys.stdout`` is *when called*, so a
    redirected stdout (a test capturing output, a shell wrapper) is honoured.
    Other handlers are attached elsewhere: driver.log
    (``log.send_driver_log_to``), each worker's file
    (``_task_manager.make_file_handler``) and the timing file
    (``log.send_timing_to``). The console UI installs its own handler instead
    when it is on.
    """
    if stream is None:
        stream = sys.stdout
    if isinstance(level, str):
        lvl = getattr(logging, level.upper(), None)
        if not isinstance(lvl, int):
            raise ValueError(f"unknown log level: {level}")
    else:
        lvl = level
    logger = logging.getLogger("lux_pipeline")
    for h in list(logger.handlers):
        logger.removeHandler(h)
    handler = logging.StreamHandler(stream=stream)
    handler.setLevel(lvl)
    handler.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(handler)
    logger.setLevel(lvl)
    return handler
