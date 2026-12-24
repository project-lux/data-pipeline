"""lux_pipeline.runtime: one bootstrap for the configuration, cached per
process, and one place that sets up logging for the non-UI case."""

import io
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.environment import EnvFile

REAL_FOUND = EnvFile.__dict__["found"]


class StubConfig:
    """Records how it was built and which of the expensive steps ran."""

    instances = []

    def __init__(self, basepath=None):
        self.basepath = basepath
        self.steps = []
        StubConfig.instances.append(self)

    def get_idmap(self):
        self.steps.append("idmap")
        return "idmap"

    def cache_globals(self):
        self.steps.append("globals")

    def instantiate_all(self):
        self.steps.append("all")


@pytest.fixture(autouse=True)
def _isolated(monkeypatch):
    StubConfig.instances = []
    monkeypatch.setattr(runtime, "Config", StubConfig)
    # no ./.env or ~/.lux/.env, and nothing in the environment
    monkeypatch.setattr(EnvFile, "found", staticmethod(lambda: []))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    runtime.reset_configs()
    yield
    runtime.reset_configs()


# --- get_basepath ------------------------------------------------------------


def test_basepath_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv("LUX_BASEPATH", "/inst")
    assert runtime.get_basepath() == "/inst"


@pytest.fixture
def places(monkeypatch, tmp_path):
    """A working directory and a home directory, both without a .env, and
    the real lookup."""
    monkeypatch.setattr(EnvFile, "found", REAL_FOUND)
    cwd, home = tmp_path / "work", tmp_path / "home"
    (cwd / "sub").mkdir(parents=True)
    (home / ".lux").mkdir(parents=True)
    monkeypatch.chdir(cwd)
    monkeypatch.setenv("HOME", str(home))
    # set, then deleted: monkeypatch then removes what load_dotenv sets
    for var in ("LUX_BASEPATH", "LUX_TEST_ONLY"):
        monkeypatch.setenv(var, "")
        monkeypatch.delenv(var)
    return cwd, home


def test_env_file_paths_are_cwd_then_home_lux(places):
    cwd, home = places
    assert EnvFile.paths() == [cwd / ".env", home / ".lux" / ".env"]
    assert EnvFile.found() == []
    assert runtime.get_basepath() == ""


def test_basepath_from_the_cwd_dotenv(places):
    cwd, _ = places
    (cwd / ".env").write_text("LUX_BASEPATH=/from-cwd\n")
    assert runtime.get_basepath() == "/from-cwd"


def test_basepath_from_home_lux_dotenv(places):
    _, home = places
    (home / ".lux" / ".env").write_text("LUX_BASEPATH=/from-home\n")
    assert [e.path for e in EnvFile.found()] == [home / ".lux" / ".env"]
    assert runtime.get_basepath() == "/from-home"


def test_cwd_dotenv_wins_and_home_fills_the_gaps(places):
    cwd, home = places
    (cwd / ".env").write_text("LUX_BASEPATH=/from-cwd\n")
    (home / ".lux" / ".env").write_text("LUX_BASEPATH=/from-home\nLUX_TEST_ONLY=home\n")
    assert runtime.get_basepath() == "/from-cwd"
    assert runtime.os.environ["LUX_TEST_ONLY"] == "home"


def test_the_environment_wins_over_both(places, monkeypatch):
    cwd, home = places
    (cwd / ".env").write_text("LUX_BASEPATH=/from-cwd\n")
    (home / ".lux" / ".env").write_text("LUX_BASEPATH=/from-home\n")
    monkeypatch.setenv("LUX_BASEPATH", "/from-env")
    assert runtime.get_basepath() == "/from-env"


def test_parent_directories_are_not_searched(places, monkeypatch):
    cwd, _ = places
    (cwd / ".env").write_text("LUX_BASEPATH=/from-parent\n")
    monkeypatch.chdir(cwd / "sub")
    assert runtime.get_basepath() == ""


# --- what a .env may set, and whose .env is read --------------------------------------


def test_a_dotenv_sets_only_lux_variables(places, monkeypatch, caplog):
    cwd, _ = places
    for var in ("PYTHONPATH", "LD_PRELOAD"):
        monkeypatch.delenv(var, raising=False)
    (cwd / ".env").write_text("LUX_BASEPATH=/from-cwd\nPYTHONPATH=/elsewhere\nLD_PRELOAD=/x.so\n")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert runtime.get_basepath() == "/from-cwd"
    assert "PYTHONPATH" not in runtime.os.environ and "LD_PRELOAD" not in runtime.os.environ
    assert "only LUX_ variables are read from a .env; ignored LD_PRELOAD, PYTHONPATH" in caplog.text


@pytest.mark.parametrize("mode", [0o666, 0o664, 0o646])
def test_a_dotenv_others_can_write_is_not_read(places, caplog, mode):
    cwd, home = places
    (cwd / ".env").write_text("LUX_BASEPATH=/planted\n")
    (cwd / ".env").chmod(mode)
    (home / ".lux" / ".env").write_text("LUX_BASEPATH=/from-home\n")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert runtime.get_basepath() == "/from-home"
    assert "can be written by other users" in caplog.text


def test_another_users_dotenv_is_not_read(places, monkeypatch, caplog):
    cwd, _ = places
    (cwd / ".env").write_text("LUX_BASEPATH=/planted\n")
    monkeypatch.setattr(runtime.os, "getuid", lambda: runtime.os.stat(cwd / ".env").st_uid + 1)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert runtime.get_basepath() == ""
    assert "belongs to another user" in caplog.text


def test_basepath_is_empty_when_unset():
    assert runtime.get_basepath() == ""


# --- get_configs -------------------------------------------------------------


def test_get_configs_builds_once_and_caches(monkeypatch):
    monkeypatch.setenv("LUX_BASEPATH", "/inst")
    a = runtime.get_configs()
    b = runtime.get_configs()
    assert a is b
    assert len(StubConfig.instances) == 1
    assert a.basepath == "/inst"
    assert a.steps == ["idmap", "globals", "all"]


def test_instantiate_false_skips_the_expensive_steps(monkeypatch):
    monkeypatch.setenv("LUX_BASEPATH", "/inst")
    c = runtime.get_configs(instantiate=False)
    assert c.steps == []


def test_explicit_basepath_wins_over_the_environment(monkeypatch):
    monkeypatch.setenv("LUX_BASEPATH", "/env")
    assert runtime.get_configs(basepath="/given").basepath == "/given"


def test_unset_basepath_raises():
    with pytest.raises(RuntimeError, match="LUX_BASEPATH"):
        runtime.get_configs()
    assert StubConfig.instances == []


def test_a_failed_build_is_not_cached(monkeypatch):
    class Boom(StubConfig):
        def __init__(self, basepath=None):
            raise OSError("no such config dir")

    monkeypatch.setattr(runtime, "Config", Boom)
    monkeypatch.setenv("LUX_BASEPATH", "/inst")
    with pytest.raises(OSError):
        runtime.get_configs()
    monkeypatch.setattr(runtime, "Config", StubConfig)
    assert runtime.get_configs().basepath == "/inst"


def test_reset_configs_forces_a_rebuild(monkeypatch):
    monkeypatch.setenv("LUX_BASEPATH", "/inst")
    a = runtime.get_configs()
    runtime.reset_configs()
    b = runtime.get_configs()
    assert a is not b
    assert len(StubConfig.instances) == 2


# --- configure_logging -------------------------------------------------------


@pytest.fixture
def lux_logger():
    logger = logging.getLogger("lux_pipeline")
    saved = (list(logger.handlers), logger.level)
    yield logger
    for h in list(logger.handlers):
        logger.removeHandler(h)
    for h in saved[0]:
        logger.addHandler(h)
    logger.setLevel(saved[1])


def test_configure_logging_leaves_exactly_one_handler_at_the_level(lux_logger):
    lux_logger.addHandler(logging.NullHandler())
    lux_logger.addHandler(logging.NullHandler())
    h = runtime.configure_logging("WARNING")
    assert lux_logger.handlers == [h]
    assert h.level == logging.WARNING
    h2 = runtime.configure_logging("debug")
    assert lux_logger.handlers == [h2]
    assert h2.level == logging.DEBUG


def test_configure_logging_writes_messages_to_the_stream(lux_logger):
    out = io.StringIO()
    runtime.configure_logging("INFO", stream=out)
    lux_logger.info("hello")
    lux_logger.debug("hidden")
    assert out.getvalue() == "hello\n"


def test_configure_logging_rejects_unknown_levels(lux_logger):
    with pytest.raises(ValueError):
        runtime.configure_logging("LOUD")
