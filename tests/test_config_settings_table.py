"""The table of machine settings (`config_schema.SETTINGS`): what the
environment may set, the defaults `Config.settle_settings` gives, and the
checks a value has."""

import types

from lux_pipeline.config import Config
from lux_pipeline.config_checks import SystemCheck
from lux_pipeline.config_schema import (BASE, MACHINE_VARIABLES, POSTGRES_SETTINGS, SETTING,
                                        SETTINGS, Setting)


def settled(**given):
    cfgs = types.SimpleNamespace(**given)
    Config.settle_settings(cfgs)
    return cfgs


def test_every_variable_is_named_once():
    assert len(MACHINE_VARIABLES) == len(SETTINGS) + len(POSTGRES_SETTINGS)
    assert all(v.startswith("LUX_") for v in MACHINE_VARIABLES)
    assert len(SETTING) == len(SETTINGS)
    assert [s.key for s in POSTGRES_SETTINGS] == ["host", "port", "user", "password", "dbname"]


def test_a_default_names_only_a_setting_above_it():
    seen = set()
    for setting in SETTINGS:
        if isinstance(setting.default, tuple):
            assert setting.default[0] in seen, setting.key
        seen.add(setting.key)


def test_what_must_be_set():
    assert [s.key for s in SETTINGS if s.required] == ["base_dir", "data_dir", "exports_dir"]


def test_the_catalogue_describes_every_setting_a_record_may_carry():
    # only the environment says these (a secret, or one machine's alone)
    only_env = {"canonical_idmap", "chai_dsn", "local_config_dir"}
    assert {s.key for s in SETTINGS} - set(BASE) == only_env


def test_the_defaults():
    cfgs = settled(base_dir="/lux", data_dir="data", exports_dir="/big/exports")
    assert cfgs.data_dir == "/lux/data" and cfgs.exports_dir == "/big/exports"
    assert cfgs.indexes_dir == "/lux/data" and cfgs.temp_dir == "/lux/tmp"
    assert cfgs.nt_dir == "/big/exports" and cfgs.distribution_dir == "/big/exports"
    assert cfgs.backup_dir == "/lux/data/backups" and cfgs.artifacts_dir == "/lux/data/artifacts"
    assert cfgs.refgraph_dir == "/lux/data/refgraph"
    assert cfgs.refgraph_url == "http://localhost:7019"
    assert cfgs.max_workers >= 1
    # no default: left unset
    for key in ("log_dir", "dumps_dir", "idmap_name", "machine_alias", "aws_profile"):
        assert not hasattr(cfgs, key), key


def test_a_default_follows_the_setting_it_names():
    cfgs = settled(base_dir="/lux", data_dir="/d", exports_dir="/e", indexes_dir="fast")
    assert cfgs.indexes_dir == "/lux/fast"
    assert cfgs.refgraph_dir == "/lux/fast/refgraph"


def test_a_relative_directory_is_under_base_dir_and_other_values_are_kept():
    cfgs = settled(base_dir="/lux", data_dir="/d", exports_dir="/e", log_dir="logs",
                   dumps_dir="/dumps", nt_dir="nt", refgraph_dir="rg", max_workers=0,
                   refgraph_url="http://graph:7019", google_service_account="key.json",
                   local_config_dir="local")
    assert (cfgs.log_dir, cfgs.dumps_dir, cfgs.nt_dir) == ("/lux/logs", "/dumps", "/lux/nt")
    assert cfgs.refgraph_dir == "/lux/rg"
    assert cfgs.max_workers == 0 and cfgs.refgraph_url == "http://graph:7019"
    # not directories Config places: read where they are used
    assert cfgs.google_service_account == "key.json" and cfgs.local_config_dir == "local"
    assert cfgs.base_dir == "/lux"


def test_an_empty_value_is_not_set():
    cfgs = settled(base_dir="/lux", data_dir="/d", exports_dir="/e", temp_dir="", nt_dir=None,
                   log_dir="")
    assert cfgs.temp_dir == "/lux/tmp" and cfgs.nt_dir == "/e" and cfgs.log_dir == ""


def test_the_check_names_the_directories_with_a_default():
    assert set(SystemCheck.DEFAULTED_DIRS) == {"temp_dir", "indexes_dir", "nt_dir",
                                               "distribution_dir", "backup_dir", "artifacts_dir",
                                               "refgraph_dir"}


def test_a_settings_problem():
    alias = SETTING["machine_alias"]
    assert alias.problem("prod-build_2") is None
    assert alias.problem("Prod") == ("machine_alias 'Prod' should be lower-case letters, digits, "
                                     "- and _ (at most 40, starting with a letter or digit)")
    assert alias.problem(None) and alias.problem("a" * 41)
    assert SETTING["idmap_name"].problem("anything at all") is None


def test_from_env_reads_what_is_set_and_makes_numbers():
    env = {"LUX_MAX_WORKERS": " 8 ", "LUX_LOG_DIR": "", "LUX_NT_DIR": "nt", "OTHER": "x"}
    assert Setting.from_env(SETTINGS, env) == {"nt_dir": "nt", "max_workers": 8}
    assert Setting.from_env(SETTINGS, {}) == {}
