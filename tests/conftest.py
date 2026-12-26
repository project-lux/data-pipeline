"""Fixtures every test gets."""

import logging
import os

import pytest

from lux_pipeline.log import logs_state, restore_logs


@pytest.fixture(autouse=True)
def _restore_loggers():
    """A test that starts a worker or a driver log with a prefix sends
    PhaseTimer's reports and the event logs to files under its tmp_path;
    the next test gets the loggers as they were, the package's own (a
    driver's ``driver.log``) included."""
    saved = logs_state()
    package = logging.getLogger("lux_pipeline")
    handlers, level = list(package.handlers), package.level
    yield
    restore_logs(saved)
    for h in [h for h in package.handlers if h not in handlers]:
        package.removeHandler(h)
        h.close()
    package.setLevel(level)


@pytest.fixture(autouse=True)
def _umask():
    """Files a test makes are its own to write, whatever the shell's umask:
    a ``.env`` others may write is not read, and on Ubuntu (002) every one
    a test wrote was such."""
    was = os.umask(0o022)
    yield
    os.umask(was)


@pytest.fixture(autouse=True)
def _a_new_process(monkeypatch):
    """What is remembered for a process is forgotten between tests:
    `log.warn_once` warns again, and no store is open."""
    monkeypatch.setattr("lux_pipeline.log._warned", set())
    monkeypatch.setattr("lux_pipeline.artifacts.stores.base.OpenStores.readers", {})


from pathlib import Path

from lux_pipeline.config_schema import MACHINE_VARIABLES
from lux_pipeline.environment import EnvFile

# this checkout's own .env (the developer's machine settings): never read by a test
REPO_DOTENV = (Path(__file__).resolve().parent.parent / ".env").resolve()
MACHINE_VARS = tuple(MACHINE_VARIABLES)


@pytest.fixture(scope="session")
def _test_home(tmp_path_factory):
    return tmp_path_factory.mktemp("home")


@pytest.fixture(autouse=True)
def _no_machine_settings(monkeypatch, _test_home):
    """A test's configuration is the one it writes: no machine settings
    (LUX_BASE_DIR, LUX_DATA_DIR, ...) from the shell, this checkout's .env
    or ~/.lux/.env, which point at a real installation. HOME is an empty
    directory unless the test sets its own, the checkout's .env is never
    found, and what a test sets in the environment is gone after it."""
    import os
    saved = {k: os.environ.pop(k) for k in MACHINE_VARS if k in os.environ}
    monkeypatch.setenv("HOME", str(_test_home))
    real = EnvFile.paths
    monkeypatch.setattr(EnvFile, "paths",
                        staticmethod(lambda: [p for p in real() if p.resolve() != REPO_DOTENV]))
    yield
    for k in MACHINE_VARS:
        os.environ.pop(k, None)
    os.environ.update(saved)


@pytest.fixture
def machine_settings(monkeypatch, tmp_path):
    """A machine's .env settings (env.template), as pipeline-configs, whose
    system record names no directories, needs them. Returns the base
    directory."""
    base = tmp_path / "machine"
    for var, value in {"LUX_BASE_DIR": str(base), "LUX_DATA_DIR": "files", "LUX_EXPORTS_DIR": "output",
                       "LUX_DUMPS_DIR": "input", "LUX_INDEXES_DIR": "indexes"}.items():
        monkeypatch.setenv(var, value)
    return base


@pytest.fixture(autouse=True)
def _uploads_ready(monkeypatch):
    """`lux build` checks the uploads before its first phase by running
    ``lux upload --build-check`` (`CommandHandler.run_check`), which no
    test installation passes (none backs up its idmap to S3): ready, in
    every test but those of the check (tests/test_idmap_backup.py), which
    put it back."""
    from lux_pipeline.cli import build, update
    monkeypatch.setattr(build.CommandHandler, "run_check", lambda self, argv: 0)
    # lux update runs the same check before its first step
    monkeypatch.setattr(update.CommandHandler, "run_check", lambda self, argv: 0)


# The modules here whose classes test records name by path, as stand-ins
# (artifact_fixtures.Lines, ...). A *Class path outside lux_pipeline is
# imported only under one of the system record's extension_roots
# (process/utils/objects.py); these are every test's, whatever its
# configuration lists. tests/test_import_object.py tests the roots
# themselves, without them.
TEST_CLASS_ROOTS = ("artifact_fixtures", "test_index_rows", "test_index_artifacts", "test_rules")


@pytest.fixture(autouse=True)
def _test_class_roots(monkeypatch, request):
    if request.node.get_closest_marker("no_test_class_roots"):
        return
    from lux_pipeline.process.utils import objects
    resolve, outside = objects._resolve, objects.outside_root
    monkeypatch.setattr(objects, "_resolve",
                        lambda path, roots=(): resolve(path, (*roots, *TEST_CLASS_ROOTS)))
    monkeypatch.setattr(objects, "outside_root",
                        lambda path, roots=(): outside(path, (*roots, *TEST_CLASS_ROOTS)))


def pytest_configure(config):
    config.addinivalue_line("markers", "no_test_class_roots: resolve *Class paths without "
                                       "conftest's TEST_CLASS_ROOTS")
