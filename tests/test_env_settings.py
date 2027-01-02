"""A machine's settings from its .env (env.template): the directories,
workers, identity map and Postgres connection as ``LUX_*`` variables, which
win over the system record, which wins over the code's defaults
(`config_schema.SETTINGS`, `POSTGRES_SETTINGS`). With none set, every default is
what it was. On the W00 installation, no database."""

import json
import multiprocessing
import os
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.config import Config
from lux_pipeline.config_schema import MACHINE_VARIABLES, POSTGRES_SETTINGS, SETTING, Setting
from lux_pipeline.environment import EnvFile
from lux_pipeline.process.tasks._task_manager import ray_env_names
from webui_fixtures import make_installation

REPO = Path(__file__).resolve().parent.parent
DIR_KEYS = ("base_dir", "data_dir", "exports_dir", "dumps_dir", "indexes_dir", "temp_dir",
            "log_dir", "nt_dir", "distribution_dir", "backup_dir", "artifacts_dir",
            "max_workers")


def installation(tmp_path, drop=(), **changes):
    """The W00 installation with its base record's `drop` keys removed and
    `changes` made. Returns its configuration directory."""
    root = make_installation(tmp_path)
    fn = root / "config_cache" / "base.json"
    base = json.loads(fn.read_text())
    for k in drop:
        base.pop(k, None)
    base.update(changes)
    fn.write_text(json.dumps(base))
    return root


# --- the cascade with nothing in the environment ------------------------------------------------


def test_with_no_variables_the_code_defaults_are_unchanged(tmp_path):
    root = installation(tmp_path, drop=("nt_dir", "distribution_dir", "backup_dir", "artifacts_dir",
                                        "temp_dir", "indexes_dir", "max_workers"))
    cfgs = Config(basepath=str(root))
    data, exports = str(root / "data/files"), str(root / "data/exports")
    assert cfgs.data_dir == data and cfgs.exports_dir == exports
    assert cfgs.nt_dir == exports and cfgs.distribution_dir == exports
    assert cfgs.backup_dir == os.path.join(data, "backups")
    assert cfgs.artifacts_dir == os.path.join(data, "artifacts")
    assert cfgs.temp_dir == os.path.join(str(root), "tmp")
    assert cfgs.indexes_dir == data
    assert cfgs.max_workers == max(1, multiprocessing.cpu_count() - 3)
    assert cfgs.settings_from_env == {}


def test_with_no_variables_the_record_is_used(tmp_path):
    root = installation(tmp_path, nt_dir="data/nt", backup_dir="/abs/backups")
    cfgs = Config(basepath=str(root))
    assert cfgs.nt_dir == str(root / "data/nt") and cfgs.backup_dir == "/abs/backups"
    assert cfgs.max_workers == 2 and cfgs.idmap_name == "idmap"


# --- the environment over the record ---------------------------------------------------------------


def test_a_variable_wins_over_the_record(tmp_path, monkeypatch):
    root = installation(tmp_path)
    elsewhere = tmp_path / "elsewhere"
    monkeypatch.setenv("LUX_BASE_DIR", str(elsewhere))
    monkeypatch.setenv("LUX_DATA_DIR", "d")
    monkeypatch.setenv("LUX_EXPORTS_DIR", "/abs/exports")
    monkeypatch.setenv("LUX_NT_DIR", "nt")
    monkeypatch.setenv("LUX_MAX_WORKERS", " 7 ")
    cfgs = Config(basepath=str(root))
    # relative values resolve under the environment's base_dir
    assert cfgs.base_dir == str(elsewhere) and cfgs.data_dir == str(elsewhere / "d")
    assert cfgs.exports_dir == "/abs/exports" and cfgs.nt_dir == str(elsewhere / "nt")
    # the record's own relative values resolve under it too
    assert cfgs.log_dir == str(elsewhere / "data/logs")
    # the defaults follow the environment's values
    assert cfgs.backup_dir == str(elsewhere / "d" / "backups")
    assert cfgs.distribution_dir == "/abs/exports"
    assert cfgs.max_workers == 7
    assert cfgs.settings_from_env == {"base_dir": "LUX_BASE_DIR", "data_dir": "LUX_DATA_DIR",
                                      "exports_dir": "LUX_EXPORTS_DIR", "nt_dir": "LUX_NT_DIR",
                                      "max_workers": "LUX_MAX_WORKERS"}


def test_a_record_with_no_directories_reads_them_all_from_the_environment(tmp_path, monkeypatch):
    root = installation(tmp_path, drop=DIR_KEYS)
    monkeypatch.setenv("LUX_BASE_DIR", str(tmp_path / "inst"))
    monkeypatch.setenv("LUX_DATA_DIR", "files")
    monkeypatch.setenv("LUX_EXPORTS_DIR", "output")
    cfgs = Config(basepath=str(root))
    assert cfgs.exports_dir == str(tmp_path / "inst" / "output")
    assert cfgs.temp_dir == str(tmp_path / "inst" / "tmp")
    assert cfgs.indexes_dir == str(tmp_path / "inst" / "files")


def test_an_empty_variable_is_not_set(tmp_path, monkeypatch):
    root = installation(tmp_path)
    monkeypatch.setenv("LUX_DATA_DIR", "  ")
    assert Config(basepath=str(root)).data_dir == str(root / "data/files")


@pytest.mark.parametrize("missing", ["base_dir", "data_dir", "exports_dir"])
def test_a_required_setting_set_nowhere_names_its_variable(tmp_path, missing):
    root = installation(tmp_path, drop=(missing,))
    var = SETTING[missing].variable
    with pytest.raises(ValueError, match=f"not set: {missing} \\({var}\\)"):
        Config(basepath=str(root))


def test_a_number_that_is_not_one_is_an_error(tmp_path, monkeypatch):
    root = installation(tmp_path)
    monkeypatch.setenv("LUX_MAX_WORKERS", "many")
    with pytest.raises(ValueError, match="LUX_MAX_WORKERS='many': a whole number"):
        Config(basepath=str(root))


def test_from_env_reads_only_what_is_set():
    assert Setting.from_env(POSTGRES_SETTINGS, {"LUX_PG_PORT": "5433", "LUX_PG_HOST": "", "OTHER": "x"}) == \
        {"port": 5433}


def test_from_env_strips_a_value_but_not_a_secret():
    """SEC15 review (R15-a): a password's spaces are part of it; any other
    value is stripped, and a blank one is not set."""
    env = {"LUX_PG_PASSWORD": " pw x ", "LUX_PG_USER": " lux ", "LUX_PG_PORT": " 5433 "}
    assert Setting.from_env(POSTGRES_SETTINGS, env) == {"password": " pw x ", "user": "lux", "port": 5433}
    assert Setting.from_env(POSTGRES_SETTINGS, {"LUX_PG_PASSWORD": "   "}) == {}


def test_the_identity_map_name(tmp_path, monkeypatch):
    root = installation(tmp_path)
    monkeypatch.setenv("LUX_IDMAP_NAME", "idmap_sam")
    assert Config(basepath=str(root)).idmap_name == "idmap_sam"


def test_postgres_settings_go_over_the_cache_defaults_not_the_record(tmp_path, monkeypatch):
    root = installation(tmp_path)
    plain = Config(basepath=str(root)).defaults["cache"]
    monkeypatch.setenv("LUX_PG_USER", "someone")
    monkeypatch.setenv("LUX_PG_DBNAME", "lux2")
    monkeypatch.setenv("LUX_PG_PORT", "5433")
    cfgs = Config(basepath=str(root))
    assert cfgs.defaults["cache"] == {**plain, "user": "someone", "dbname": "lux2", "port": 5433}
    assert cfgs.settings_from_env["cache.user"] == "LUX_PG_USER"
    # merged over a copy: the record as read keeps its own values
    for k in ("LUX_PG_USER", "LUX_PG_DBNAME", "LUX_PG_PORT"):
        monkeypatch.delenv(k)
    assert Config(basepath=str(root)).defaults["cache"] == plain


# --- the .env files ----------------------------------------------------------------------------


def dotenv(path, **values):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(f"{k}={v}\n" for k, v in values.items()))
    path.chmod(0o600)
    return path


def test_a_dotenv_for_another_installation_lends_no_machine_settings(tmp_path, monkeypatch, caplog):
    here = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/inst/a/config")
    home = dotenv(tmp_path / "home" / ".env", LUX_BASEPATH="/inst/b/config", LUX_DATA_DIR="/b/files",
                  LUX_PG_DBNAME="b", LUX_PROFILE="1")
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [here, home]))
    for k in ("LUX_BASEPATH", "LUX_PROFILE"):
        monkeypatch.delenv(k, raising=False)
    assert runtime.get_basepath() == "/inst/a/config"
    assert "LUX_DATA_DIR" not in os.environ and "LUX_PG_DBNAME" not in os.environ
    # what is not a machine setting still comes through
    assert os.environ["LUX_PROFILE"] == "1"
    assert "machine settings (LUX_DATA_DIR, LUX_PG_DBNAME) are not used" in caplog.text


def test_a_dotenv_with_no_basepath_or_the_same_one_gives_its_settings(tmp_path, monkeypatch):
    here = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/inst/a/config", LUX_DATA_DIR="/a/files")
    home = dotenv(tmp_path / "home" / ".env", LUX_DATA_DIR="/b/files", LUX_TEMP_DIR="/b/tmp")
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [here, home]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    assert runtime.get_basepath() == "/inst/a/config"
    # the first file to set one keeps it
    assert os.environ["LUX_DATA_DIR"] == "/a/files" and os.environ["LUX_TEMP_DIR"] == "/b/tmp"


def test_the_shell_wins_over_the_dotenv(tmp_path, monkeypatch):
    here = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/inst/a/config", LUX_DATA_DIR="/a/files")
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [here]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setenv("LUX_DATA_DIR", "/shell/files")
    runtime.get_basepath()
    assert os.environ["LUX_DATA_DIR"] == "/shell/files"


def test_env_option_drops_the_shells_machine_settings(tmp_path, monkeypatch):
    fn = dotenv(tmp_path / "other.env", LUX_BASEPATH="/inst/b/config", LUX_DATA_DIR="/b/files")
    monkeypatch.setenv("LUX_BASEPATH", "/inst/a/config")
    monkeypatch.setenv("LUX_TEMP_DIR", "/a/tmp")
    monkeypatch.setenv("LUX_DATA_DIR", "/a/files")
    # set, then deleted: monkeypatch then removes what use_env sets
    monkeypatch.setenv("LUX_ENV_FILE", "")
    monkeypatch.delenv("LUX_ENV_FILE")
    runtime.use_env(str(fn))
    try:
        assert os.environ["LUX_BASEPATH"] == "/inst/b/config"
        assert os.environ["LUX_DATA_DIR"] == "/b/files" and "LUX_TEMP_DIR" not in os.environ
    finally:
        runtime.reset_configs()


def test_a_dotenv_of_ones_own_not_writable_by_others_is_read(tmp_path):
    assert EnvFile(dotenv(tmp_path / ".env", LUX_BASEPATH="/inst")).problem() is None


def test_a_dotenv_another_user_owns_is_refused(tmp_path, monkeypatch, caplog):
    fn = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/theirs", LUX_DATA_DIR="/their/files")
    monkeypatch.setattr(os, "getuid", lambda: fn.stat().st_uid + 1)
    assert EnvFile(fn).problem() == f"{fn} belongs to another user"
    # not read at a command's start, with a warning
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [fn]))
    for k in ("LUX_BASEPATH", "LUX_DATA_DIR"):
        monkeypatch.delenv(k, raising=False)
    assert runtime.get_basepath() == ""
    assert "LUX_DATA_DIR" not in os.environ
    assert f"not reading {fn} belongs to another user" in caplog.text
    # nor named by --env
    with pytest.raises(ValueError, match=re.escape(f"not reading --env {fn}: {fn} belongs to another user")):
        runtime.use_env(str(fn))
    assert "LUX_ENV_FILE" not in os.environ


@pytest.mark.parametrize("mode", [0o620, 0o602, 0o666])
def test_a_dotenv_others_can_write_is_refused(tmp_path, monkeypatch, caplog, mode):
    fn = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/theirs")
    fn.chmod(mode)
    assert EnvFile(fn).problem() == f"{fn} can be written by other users (chmod go-w {fn})"
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [fn]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    assert runtime.get_basepath() == ""
    assert f"not reading {fn} can be written by other users" in caplog.text
    with pytest.raises(ValueError, match="can be written by other users"):
        runtime.use_env(str(fn))


def test_a_refused_dotenv_does_not_stop_the_next_one(tmp_path, monkeypatch):
    here = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/theirs")
    here.chmod(0o664)
    home = dotenv(tmp_path / "home" / ".env", LUX_BASEPATH="/mine")
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [here, home]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    assert runtime.get_basepath() == "/mine"


# --- a readable .env holding a secret is reported (SEC37) ------------------------------------


@pytest.mark.parametrize("secret", ["LUX_PG_PASSWORD", "LUX_QLEVER_TOKEN", "LUX_CHAI_DSN"])
def test_a_readable_dotenv_with_a_secret_is_read_with_one_warning(tmp_path, monkeypatch, caplog, secret):
    fn = dotenv(tmp_path / "cwd" / ".env", LUX_BASEPATH="/inst", **{secret: "s3cret"})
    fn.chmod(0o644)
    assert EnvFile(fn).problem() is None
    assert EnvFile(fn).warning() == (f"{fn} sets {secret} and other users can read it: "
                                     f"chmod 600 {fn}")
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [fn]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    assert runtime.get_basepath() == "/inst"            # still read
    runtime.get_basepath()
    assert caplog.text.count(f"chmod 600 {fn}") == 1 and "s3cret" not in caplog.text
    runtime.use_env(str(fn))
    try:
        assert caplog.text.count(f"chmod 600 {fn}") == 1     # once per process
    finally:
        runtime.reset_configs()


def test_no_warning_for_a_private_dotenv_or_one_with_no_secret(tmp_path, caplog):
    private = dotenv(tmp_path / "a" / ".env", LUX_BASEPATH="/inst", LUX_PG_PASSWORD="s3cret")
    assert EnvFile(private).warning() is None
    plain = dotenv(tmp_path / "b" / ".env", LUX_BASEPATH="/inst", LUX_DATA_DIR="/d", LUX_PG_PASSWORD="")
    plain.chmod(0o644)
    assert EnvFile(plain).problem() is None and EnvFile(plain).warning() is None
    assert not caplog.records


def test_a_dotenv_gives_only_lux_variables(tmp_path, monkeypatch, caplog):
    fn = dotenv(tmp_path / ".env", LUX_BASEPATH="/inst", PYTHONPATH="/evil", LD_PRELOAD="x.so")
    assert EnvFile(fn).values == {"LUX_BASEPATH": "/inst"}
    assert f"{fn}: only LUX_ variables are read from a .env; ignored LD_PRELOAD, PYTHONPATH" in caplog.text
    monkeypatch.setattr(EnvFile, "paths", staticmethod(lambda: [fn]))
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.delenv("PYTHONPATH", raising=False)
    assert runtime.get_basepath() == "/inst" and "PYTHONPATH" not in os.environ


# --- workers, the template ---------------------------------------------------------------------


def test_ray_workers_get_every_machine_setting():
    names = ray_env_names()
    assert set(MACHINE_VARIABLES) | {"LUX_BASEPATH"} <= set(names)


def test_the_template_names_every_variable_and_sets_no_secret():
    text = (REPO / "env.template").read_text()
    for var in ("LUX_BASEPATH", *MACHINE_VARIABLES):
        assert f"{var}=" in text, var
    assert "\n#LUX_PG_PASSWORD=\n" in text


def test_the_dotenv_is_ignored_by_git_and_the_template_is_not():
    ignore = (REPO / ".gitignore").read_text().splitlines()
    assert ".env" in ignore and "env.template" not in ignore
