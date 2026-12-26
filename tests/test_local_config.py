"""This machine's changes to the configuration, kept out of it: the local
override directory ``LUX_LOCAL_CONFIG`` names, JSON merge patches over the
records (`config.LocalOverrides`), and ``lux config set|unset --local``,
``revert``, ``show --effective``, ``list`` and ``check`` over them. On the
W00 installation with a sub-config store; nothing is instantiated."""

import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.config_store import ConfigRecords
from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.config import Config, LocalOverrides
from lux_pipeline.process.utils.merge_patch import merge_patch, patch_between
from webui_fixtures import add_subconfig_store, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")


@pytest.fixture(autouse=True)
def _restore_logger():
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    for h in list(LOGGER.handlers):
        LOGGER.removeHandler(h)
    for h in saved[0]:
        LOGGER.addHandler(h)
    LOGGER.setLevel(saved[1])


@pytest.fixture
def root(tmp_path, monkeypatch):
    root = make_installation(tmp_path / "inst")
    add_subconfig_store(root, "sources", move=("aat",))
    (root / "local").mkdir()
    use_installation(monkeypatch, root)
    monkeypatch.setenv("LUX_LOCAL_CONFIG", str(root / "local"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    return root


def patch(root, key, value):
    (root / "local" / f"{key}.json").write_text(json.dumps(value))


def configs(root):
    return Config(basepath=str(root))


def lux(capsys, *argv):
    runtime.reset_configs()
    code = entry.run(["config", *argv])
    out = capsys.readouterr()
    return code, out.out, out.err


def snapshot(root):
    """Every file of the configuration itself, to see none was written."""
    return {p: p.read_bytes() for p in sorted(root.rglob("*.json")) if "local" not in p.parts}


# --- merge patches ---------------------------------------------------------------------------


def test_merge_patch_is_rfc_7386():
    target = {"a": 1, "b": {"c": 2, "d": 3}, "e": [1, 2]}
    assert merge_patch(target, {"a": 9, "b": {"c": None, "x": 1}, "e": [3]}) == {
        "a": 9, "b": {"d": 3, "x": 1}, "e": [3]}
    assert target == {"a": 1, "b": {"c": 2, "d": 3}, "e": [1, 2]}       # not changed
    assert merge_patch(target, None) is None
    assert merge_patch(target, {}) == target


def test_patch_between_makes_one_into_the_other():
    old = {"a": 1, "b": {"c": 2, "d": 3}, "gone": True}
    new = {"a": 1, "b": {"c": 5, "d": 3}, "added": [1]}
    p = patch_between(old, new)
    assert p == {"gone": None, "b": {"c": 5}, "added": [1]}
    assert merge_patch(old, p) == new
    assert patch_between(old, old) == {} and patch_between(old, None) is None


# --- how Config reads them -------------------------------------------------------------------


def test_a_record_a_type_and_the_system_record(root):
    patch(root, "base", {"max_distance": 1, "allow_network": True})
    patch(root, "@external", {"merge_order": 7})
    patch(root, "aat", {"merge_order": 3, "matches": None})
    before = snapshot(root)
    cfgs = configs(root)
    assert (cfgs.max_distance, cfgs.allow_network) == (1, True)
    # the type's patch, then the record's own
    assert cfgs.external["aat"]["merge_order"] == 3 and "matches" not in cfgs.external["aat"]
    assert all(r["merge_order"] == 7 for k, r in cfgs.external.items() if k != "aat")
    assert cfgs.record_origins["aat"]["local"] == [str(root / "local" / "@external.json"),
                                                   str(root / "local" / "aat.json")]
    assert snapshot(root) == before


def test_the_dotenv_still_wins_over_a_patch_of_the_system_record(root, monkeypatch):
    patch(root, "base", {"max_workers": 2})
    assert configs(root).max_workers == 2
    monkeypatch.setenv("LUX_MAX_WORKERS", "5")
    assert configs(root).max_workers == 5


def test_null_removes_a_record_here(root):
    patch(root, "aat", None)
    cfgs = configs(root)
    assert "aat" not in cfgs.external and "aat" not in cfgs.record_origins
    assert cfgs.local_removed == {"aat": [str(root / "local" / "aat.json")]}


def test_without_the_setting_nothing_is_read_and_a_bad_setting_or_file_stops(root, monkeypatch):
    patch(root, "aat", {"merge_order": 3})
    monkeypatch.delenv("LUX_LOCAL_CONFIG")
    assert configs(root).external["aat"].get("merge_order") != 3
    # relative to base_dir
    monkeypatch.setenv("LUX_LOCAL_CONFIG", "local")
    monkeypatch.setenv("LUX_BASE_DIR", str(root))
    assert configs(root).external["aat"]["merge_order"] == 3
    monkeypatch.setenv("LUX_LOCAL_CONFIG", str(root / "nowhere"))
    with pytest.raises(ValueError, match="nowhere, which is not a directory"):
        configs(root)
    monkeypatch.setenv("LUX_LOCAL_CONFIG", str(root / "local"))
    (root / "local" / "aat.json").write_text("{not json")
    with pytest.raises(ValueError, match="aat.json is not JSON"):
        configs(root)
    (root / "local" / "aat.json").write_text("[1]")
    with pytest.raises(ValueError, match="should be an object"):
        configs(root)
    (root / "local" / "aat.json").unlink()
    patch(root, "base", None)
    with pytest.raises(ValueError, match="removes the base record"):
        configs(root)


# --- lux config --------------------------------------------------------------------------------


def test_set_and_unset_local_write_patches_not_the_record(root, capsys):
    before = snapshot(root)
    code, out, _ = lux(capsys, "set", "base", "max_distance", "2", "--local")
    assert code == 0 and '+  "max_distance": 2' in out and "wrote" in out
    assert json.loads((root / "local" / "base.json").read_text()) == {"max_distance": 2}
    # normalized: 2-space indent, one trailing newline
    assert (root / "local" / "base.json").read_text() == '{\n  "max_distance": 2\n}\n'
    lux(capsys, "set", "aat", "indexLoaderClass", "lux_pipeline.process.base.index_loader.IndexLoader",
        "--local")
    code, out, _ = lux(capsys, "set", "aat", "indexes.reconcile_label.maxAgeDays", "60", "--local")
    assert code == 0
    assert json.loads((root / "local" / "aat.json").read_text()) == {
        "indexLoaderClass": "lux_pipeline.process.base.index_loader.IndexLoader",
        "indexes": {"reconcile_label": {"maxAgeDays": 60}}}
    code, out, _ = lux(capsys, "unset", "aat", "namespace", "--local")
    # a source needs its namespace: refused, nothing written
    assert code != 0 and "not written" in out + _
    assert "namespace" not in json.loads((root / "local" / "aat.json").read_text())
    code, out, _ = lux(capsys, "unset", "aat", "merge_order", "--local")
    assert code == 0 and json.loads((root / "local" / "aat.json").read_text())["merge_order"] is None
    assert "merge_order" not in configs(root).external["aat"]
    assert snapshot(root) == before



def broken_aat(root):
    """aat's own file given an error (`activitystreams` not a list), as a
    record in the live configuration may have."""
    path = Path(ConfigRecords(configs(root)).find("aat").path("aat"))
    rec = json.loads(path.read_text())
    rec["activitystreams"] = 5
    path.write_text(json.dumps(rec))


def test_a_local_change_is_refused_only_for_an_error_it_makes(root, capsys):
    broken_aat(root)
    code, out, err = lux(capsys, "set", "aat", "merge_order", "3", "--local")
    assert code == 0, out + err
    assert "already so before this change: activitystreams should be list" in out + err
    assert json.loads((root / "local" / "aat.json").read_text()) == {"merge_order": 3}
    # a new error is still refused
    code, out, err = lux(capsys, "unset", "aat", "namespace", "--local")
    assert code != 0 and "not written: aat: namespace" in out + err


def test_disabling_a_record_does_not_check_it(root, capsys):
    broken_aat(root)
    code, out, err = lux(capsys, "set", "aat", "disabled", "true", "--local")
    assert code == 0 and "should be list" not in out + err, out + err
    assert json.loads((root / "local" / "aat.json").read_text()) == {"disabled": True}
    assert "aat" in configs(root).disabled

def test_a_type_wide_change(root, capsys):
    code, out, _ = lux(capsys, "set", "@external", "merge_order", "4", "--local")
    assert code == 0 and json.loads((root / "local" / "@external.json").read_text()) == {"merge_order": 4}
    cfgs = configs(root)
    assert cfgs.external and all(r["merge_order"] == 4 for r in cfgs.external.values())


def test_revert_takes_a_local_change_back_out(root, capsys):
    lux(capsys, "set", "aat", "merge_order", "3", "--local")
    lux(capsys, "set", "aat", "indexLoaderClass", "lux_pipeline.process.base.index_loader.IndexLoader",
        "--local")
    lux(capsys, "set", "aat", "indexes.reconcile_label.maxAgeDays", "60", "--local")
    code, _, _ = lux(capsys, "revert", "aat", "indexes.reconcile_label.maxAgeDays")
    assert code == 0 and json.loads((root / "local" / "aat.json").read_text()) == {
        "merge_order": 3, "indexLoaderClass": "lux_pipeline.process.base.index_loader.IndexLoader"}
    code, _, _ = lux(capsys, "revert", "aat")
    assert code == 0 and not (root / "local" / "aat.json").exists()
    code, out, err = lux(capsys, "revert", "aat")
    assert code != 0 and "no local override of aat" in out + err


def test_show_list_and_check(root, capsys):
    lux(capsys, "set", "aat", "merge_order", "3", "--local")
    code, out, err = lux(capsys, "show", "aat")
    assert code == 0 and '"merge_order": 3' not in out and "changed here by" in err
    code, out, _ = lux(capsys, "show", "aat", "--effective")
    assert code == 0 and '"merge_order": 3' in out
    code, out, _ = lux(capsys, "list")
    assert "(local: aat.json)" in next(line for line in out.splitlines() if line.startswith("aat "))
    patch(root, "nothing_here", {"x": 1})
    code, out, _ = lux(capsys, "check")
    assert code == 0 and "nothing_here.json changes no record" in out
    # a hand-written patch that breaks the record is an error in check
    patch(root, "aat", {"merge_order": "first"})
    code, out, _ = lux(capsys, "check", "aat")
    assert code != 0 and "aat: with local overrides:" in out


def test_local_needs_the_directory(root, capsys, monkeypatch):
    monkeypatch.delenv("LUX_LOCAL_CONFIG")
    code, out, err = lux(capsys, "set", "aat", "merge_order", "3", "--local")
    assert code != 0 and "set LUX_LOCAL_CONFIG" in out + err
    code, out, err = lux(capsys, "list", "--local")
    assert code != 0 and "--local goes with set and unset" in out + err


def test_local_overrides_write_removes_an_empty_patch(tmp_path):
    local = LocalOverrides(str(tmp_path))
    local.write("aat", {"a": 1})
    assert local.get("aat") == {"a": 1}
    local.write("aat", {})
    assert not (tmp_path / "aat.json").exists() and local.get("aat") == {}
    local.write("@external", {"b": 2})
    assert local.type_patches["external"][1] == {"b": 2}
    assert ConfigRecords(type("C", (), {"local": local})()).local_overrides() is local


# --- "disabled": true: read, then treated as not there --------------------------


def test_a_disabled_record_is_not_there(root, capsys):
    index = {"indexLoaderClass": "lux_pipeline.process.base.index_loader.IndexLoader",
             "indexes": {"reconcile_label": {}}}
    patch(root, "aat", index)
    assert "aat" in configs(root).external and "aat.reconcile_label" in configs(root).artifacts
    code, out, _ = lux(capsys, "set", "aat", "disabled", "true", "--local")
    assert code == 0 and json.loads((root / "local" / "aat.json").read_text()) == {**index, "disabled": True}
    cfgs = configs(root)
    assert "aat" not in cfgs.external and cfgs.disabled == {"aat": "external"}
    # nothing derived from it either: its index artifacts are gone
    assert not [k for k in cfgs.artifacts if k.startswith("aat.")]
    # lux config still finds it, so it can be shown and switched back on
    assert cfgs.record_origins["aat"]["disabled"] is True
    code, out, _ = lux(capsys, "list")
    assert "(disabled)" in next(line for line in out.splitlines() if line.startswith("aat "))
    code, out, _ = lux(capsys, "show", "aat", "--effective")
    assert code == 0 and '"disabled": true' in out
    code, _, _ = lux(capsys, "revert", "aat")
    assert code == 0 and "aat" in configs(root).external and configs(root).disabled == {}


def test_disabled_in_the_record_itself_and_replacing_an_earlier_one(root):
    path = root / "subs" / "sources" / "aat.json"
    if not path.exists():
        path = next(root.rglob("aat.json"))
    rec = json.loads(path.read_text())
    path.write_text(json.dumps({**rec, "disabled": True}))
    assert "aat" not in configs(root).external
    # a disabled record read after an enabled one of the same key takes it out
    path.write_text(json.dumps(rec))
    cfgs = configs(root)
    cfgs.handle_config_record("aat", {**rec, "disabled": True}, {"store": "sources", "path": str(path)})
    assert "aat" not in cfgs.external and cfgs.disabled == {"aat": "external"}
    # and an enabled one read after a disabled one is there again
    cfgs.handle_config_record("aat", rec, {"store": "sources", "path": str(path)})
    assert "aat" in cfgs.external and cfgs.disabled == {}
    # disabled false is not disabled
    cfgs.handle_config_record("aat", {**rec, "disabled": False}, None)
    assert "aat" in cfgs.external


def test_the_installation_records_cannot_be_disabled(root):
    patch(root, "base", {"disabled": True})
    with pytest.raises(ValueError, match="base record, which cannot be disabled"):
        configs(root)


# --- a local override's key is checked (SEC27) ------------------------------------------------


@pytest.mark.parametrize("key", ["@../x", "@../../x", "@nosuchtype", "../x", "@", "a/b"])
def test_change_local_refuses_a_key_that_is_not_a_record_or_a_type(root, tmp_path, key):
    from lux_pipeline.config_store import ConfigError
    store = ConfigRecords(configs(root))
    before = sorted(p for p in tmp_path.rglob("*.json"))
    with pytest.raises(ConfigError):
        store.change_local(key, {"k": "v"})
    assert sorted(p for p in tmp_path.rglob("*.json")) == before


def test_change_local_still_takes_a_real_type(root):
    store = ConfigRecords(configs(root))
    path, _, _ = store.change_local("@external", {"merge_order": 4})
    assert Path(path) == root / "local" / "@external.json"


@pytest.mark.parametrize("key", ["a/b", "../x", "@../x", "a\\b"])
def test_local_overrides_write_refuses_a_path_separator(tmp_path, key):
    (tmp_path / "local").mkdir()
    local = LocalOverrides(str(tmp_path / "local"))
    with pytest.raises(ValueError, match="path separator"):
        local.write(key, {"a": 1})
    assert list(tmp_path.rglob("*.json")) == []
