"""Web UI item W04: `lux config`, run through the entry point on the W00
installation with a sub-config store. Nothing connects to a database:
the configuration is read, never instantiated."""

import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli._introspect import CommandSpec
from webui_fixtures import add_subconfig_store, make_installation, use_installation, write_fake_run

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
    use_installation(monkeypatch, root)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv("VISUAL", raising=False)
    return root


def lux(capsys, *argv):
    runtime.reset_configs()
    code = entry.run(["config", *argv])
    out = capsys.readouterr()
    return code, out.out, out.err


def aat_file(root):
    return root / "subs" / "sources_cache" / "aat.json"


def test_list_and_show(root, capsys):
    code, out, _ = lux(capsys, "list")
    assert code == 0 and out.splitlines()[0].split() == ["KEY", "TYPE", "NAME", "STORE", "FILE"]
    aat = next(l for l in out.splitlines() if l.startswith("aat "))
    assert aat.split()[:4] == ["aat", "external", "aat", "sources"] and str(aat_file(root)) in aat
    code, out, _ = lux(capsys, "show", "aat")
    assert code == 0 and out == aat_file(root).read_text()
    code, out, _ = lux(capsys, "show", "aat", "--path")
    assert out.strip() == str(aat_file(root))
    code, _, err = lux(capsys, "show", "aatt")
    assert code == 1 and "no configuration record 'aatt'" in err


def test_list_disabled_and_by_type(root, capsys):
    code, out, _ = lux(capsys, "list", "--disabled")
    assert code == 0 and out.strip() == "no disabled records"
    rec = json.loads(aat_file(root).read_text())
    aat_file(root).write_text(json.dumps({**rec, "disabled": True}, indent=2))
    code, out, _ = lux(capsys, "list", "--disabled")
    rows = out.splitlines()[1:]
    assert code == 0 and len(rows) == 1
    assert rows[0].startswith("aat ") and rows[0].endswith("(disabled)")
    code, out, _ = lux(capsys, "list", "--type", "internal")
    rows = out.splitlines()[1:]
    assert rows and all(r.split()[1] == "internal" for r in rows)
    code, out, _ = lux(capsys, "list", "--disabled", "--type", "internal")
    assert out.strip() == "no disabled internal records"


def test_check(root, capsys):
    code, out, _ = lux(capsys, "check")
    assert code == 0 and out.strip().endswith("record(s) checked: 0 error(s), 0 warning(s)")
    text = aat_file(root).read_text().replace('"merge_order": 10', '"merge_order": "ten"')
    aat_file(root).write_text(text)
    code, out, err = lux(capsys, "check", "aat", "ycba")
    assert code == 1
    assert "aat: merge_order should be int, not str ('ten')" in out
    assert "2 record(s) checked: 1 error(s)" in out and "1 error(s) in the configuration" in err


def test_set_and_unset_write_only_what_changed(root, capsys):
    before = aat_file(root).read_text()
    code, out, _ = lux(capsys, "set", "aat", "merge_order", "11")
    assert code == 0 and '-  "merge_order": 10,' in out and '+  "merge_order": 11,' in out
    assert f"wrote {aat_file(root)}" in out
    assert aat_file(root).read_text() == before.replace('"merge_order": 10', '"merge_order": 11')
    code, out, _ = lux(capsys, "set", "aat", "merge_order", "11")
    assert out.strip() == "no change"
    # an indexes block needs an index loader to make them
    code, out, err = lux(capsys, "set", "aat", "indexes.reconcile_label.maxAgeDays", "60")
    assert code == 1 and "indexes: no indexLoaderClass to make" in out + err
    lux(capsys, "set", "aat", "indexLoaderClass", "lux_pipeline.process.base.index_loader.IndexLoader")
    code, out, _ = lux(capsys, "set", "aat", "indexes.reconcile_label.maxAgeDays", "60")
    assert code == 0
    assert json.loads(aat_file(root).read_text())["indexes"] == {"reconcile_label": {"maxAgeDays": 60}}
    code, out, _ = lux(capsys, "unset", "aat", "indexes")
    lux(capsys, "unset", "aat", "indexLoaderClass")
    assert code == 0 and json.loads(aat_file(root).read_text()) == json.loads(
        before.replace('"merge_order": 10', '"merge_order": 11'))


def test_a_bad_value_is_refused_and_nothing_written(root, capsys):
    base = root / "config_cache" / "base.json"
    before = base.read_text()
    code, _, err = lux(capsys, "set", "base", "max_workers", "many")
    assert code == 1 and "max_workers should be int, not str ('many')" in err
    assert base.read_text() == before
    code, _, err = lux(capsys, "set", "aat", "merge_order")
    assert code == 1 and "takes KEY PATH VALUE" in err


def editor(tmp_path, monkeypatch, body):
    """$EDITOR: a python script given the file to edit."""
    script = tmp_path / "editor.py"
    script.write_text("import sys\npath = sys.argv[1]\ntext = open(path).read()\n" + body)
    monkeypatch.setenv("EDITOR", f"{sys.executable} {script}")


def test_edit_saves_the_editors_text_normalized(root, tmp_path, monkeypatch, capsys):
    editor(tmp_path, monkeypatch, "open(path, 'w').write(text.replace('\"merge_order\": 10', '\"merge_order\":12'))\n")
    before = aat_file(root).read_text()
    code, out, _ = lux(capsys, "edit", "aat")
    assert code == 0 and "wrote" in out
    assert aat_file(root).read_text() == before.replace('"merge_order": 10', '"merge_order": 12')


def test_edit_without_a_change_and_with_a_broken_one(root, tmp_path, monkeypatch, capsys):
    editor(tmp_path, monkeypatch, "pass\n")
    code, out, _ = lux(capsys, "edit", "aat")
    assert (code, out.strip()) == (0, "no change")
    before = aat_file(root).read_text()
    editor(tmp_path, monkeypatch, "open(path, 'w').write('{broken')\n")
    code, _, err = lux(capsys, "edit", "aat")
    assert code == 1 and "not JSON" in err and "Your edit is kept in" in err
    kept = err.split("Your edit is kept in ")[1].strip()
    assert Path(kept).read_text() == "{broken"
    os.remove(kept)
    assert aat_file(root).read_text() == before


def test_diff_from_a_file(root, tmp_path, capsys):
    data = json.loads(aat_file(root).read_text())
    data["merge_order"] = 3
    new = tmp_path / "aat-new.json"
    new.write_text(json.dumps(data))
    code, out, _ = lux(capsys, "diff", "aat", "--file", str(new))
    assert code == 0 and '+  "merge_order": 3,' in out
    assert json.loads(aat_file(root).read_text())["merge_order"] == 10    # diff writes nothing


def test_new_prints_a_template_or_writes_a_record(root, tmp_path, capsys):
    code, out, err = lux(capsys, "new", "ulan", "--type", "external")
    assert code == 0 and json.loads(out)["name"] == "ulan" and "Fill in: namespace is empty" in err
    assert not (root / "config_cache" / "ulan.json").exists()
    rec = tmp_path / "ulan.json"
    rec.write_text(json.dumps({"name": "ulan", "type": "external",
                               "namespace": "http://vocab.getty.edu/ulan/",
                               "matches": ["vocab.getty.edu/ulan/"]}))
    code, out, _ = lux(capsys, "new", "ulan", "--store", "sources", "--file", str(rec))
    path = root / "subs" / "sources_cache" / "ulan.json"
    assert code == 0 and f"wrote {path}" in out and path.exists()
    code, _, err = lux(capsys, "new", "ulan", "--file", str(rec))
    assert code == 1 and "already exists in store sources" in err


def test_delete_asks_unless_forced(root, capsys):
    code, _, err = lux(capsys, "delete", "aat")
    assert code == 1 and "without --force" in err and aat_file(root).exists()
    code, out, _ = lux(capsys, "delete", "aat", "--force")
    assert code == 0 and not aat_file(root).exists()


def test_writes_are_refused_while_a_build_runs(root, capsys):
    write_fake_run(root / "data" / "logs", "reconcile", 1)
    code, _, err = lux(capsys, "set", "aat", "merge_order", "12")
    assert code == 1 and "a build is running" in err
    code, out, _ = lux(capsys, "set", "aat", "merge_order", "12", "--force")
    assert code == 0 and "wrote" in out
    # reading is never refused
    assert lux(capsys, "check", "aat")[0] == 0


def test_not_run_from_a_form():
    assert CommandSpec.of("config").runnable is False


def test_show_a_sources_index_derived_from_its_record(root, capsys, monkeypatch):
    """docs/artifacts.md, "Source indexes": an index is no record of its
    own; ``show`` prints the artifact record derived from the source's
    indexes block and says where it comes from."""
    rec = json.loads(aat_file(root).read_text())
    rec["indexes"] = {"reconcile_label": {"maxAgeDays": 30}}
    aat_file(root).write_text(json.dumps(rec, indent=2))
    code, out, err = lux(capsys, "show", "aat.reconcile_label")
    assert code == 0
    shown = json.loads(out)
    assert (shown["name"], shown["derived_from"], shown["index"], shown["maxAgeDays"]) == \
        ("aat.reconcile_label", "aat", "reconcile_label", 30)
    assert shown["files"] == ["aat.reconcile_label.lmdb"]
    assert shown["basis"]["index"] == {"maxAgeDays": 30}
    assert f"derived from source aat's indexes.reconcile_label entry in {aat_file(root)}" in err
    code, out, _ = lux(capsys, "show", "aat.reconcile_label", "--path")
    assert out.strip() == str(aat_file(root))

    # what lux reads here: a local override of the source
    (root / "local").mkdir()
    (root / "local" / "aat.json").write_text(json.dumps(
        {"indexes": {"reconcile_label": {"maxAgeDays": 7}, "reconcile_id": {}}}))
    monkeypatch.setenv("LUX_LOCAL_CONFIG", str(root / "local"))
    code, out, err = lux(capsys, "show", "aat.reconcile_label")
    assert json.loads(out)["maxAgeDays"] == 30 and "--effective shows the index" in err
    code, out, _ = lux(capsys, "show", "aat.reconcile_label", "--effective")
    assert json.loads(out)["maxAgeDays"] == 7
    code, _, err = lux(capsys, "show", "aat.reconcile_id")         # only the override adds it
    assert code == 1 and "source aat's file has no indexes.reconcile_id entry" in err
    code, out, _ = lux(capsys, "show", "aat.reconcile_id", "--effective")
    assert code == 0 and json.loads(out)["maxAgeDays"] == 90

    # checking it checks its source; writing it says where to change it
    code, out, _ = lux(capsys, "check", "aat.reconcile_label")
    assert code == 1 and out.splitlines() == [
        "aat.reconcile_label: indexes: no indexLoaderClass to make reconcile_label (the loader "
        "does not write its rows as it loads)",                 # aat's record, which has none
        "1 record(s) checked: 1 error(s), 0 warning(s)"]
    code, _, err = lux(capsys, "set", "aat.reconcile_label", "maxAgeDays", "3")
    assert code == 1 and "aat.reconcile_label is not a record of its own" in err
    assert "lux config set aat indexes.reconcile_label.<key> <value>" in err
    code, _, err = lux(capsys, "show", "aat.reconcile_labl")
    assert code == 1 and "did you mean aat.reconcile_label" in err


# --- a secret is never shown (SEC15) ---------------------------------------------------------


@pytest.fixture
def secret_root(tmp_path, monkeypatch):
    root = make_installation(tmp_path / "inst", extra={"caches": {"password": "s3cret", "port": 5432}})
    use_installation(monkeypatch, root)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (root / "local").mkdir()
    monkeypatch.setenv("LUX_LOCAL_CONFIG", str(root / "local"))
    return root


def test_show_prints_a_secret_as_stars(secret_root, capsys):
    for argv in (("show", "caches"), ("show", "caches", "--effective")):
        code, out, err = lux(capsys, *argv)
        assert code == 0 and "s3cret" not in out + err, argv
        assert json.loads(out)["password"] == "***"
    # display only: the file and what lux reads still have it
    assert json.loads((secret_root / "config_cache" / "caches.json").read_text())["password"] == "s3cret"
    from lux_pipeline.config import Config
    assert Config(basepath=str(secret_root)).caches["password"] == "s3cret"


def test_the_diffs_printed_show_a_secret_as_stars(secret_root, tmp_path, capsys):
    path = secret_root / "config_cache" / "caches.json"
    code, out, err = lux(capsys, "set", "caches", "port", "5433")
    assert code == 0 and '+  "port": 5433' in out and "s3cret" not in out + err
    code, out, err = lux(capsys, "set", "caches", "port", "5434", "--local")
    assert code == 0 and "s3cret" not in out + err
    data = json.loads(path.read_text())
    data["password"] = "n3w"
    new = tmp_path / "caches-new.json"
    new.write_text(json.dumps(data))
    code, out, err = lux(capsys, "diff", "caches", "--file", str(new))
    assert code == 0 and '-  "password": "***",' in out and '+  "password": "***",' in out
    assert "s3cret" not in out + err and "n3w" not in out + err
    # a record with no secret: the diff as before
    code, out, _ = lux(capsys, "set", "caches", "password", "")
    assert code == 0 and '+  "password": "",' in out


def test_a_shown_record_given_back_keeps_its_secret(secret_root, tmp_path, capsys):
    """SEC15 review: `show > file`, then `diff --file` or `new --file`: the
    "***" printed is not a password. diff takes it as the stored one (no
    change); new, with no stored one, refuses it."""
    lux(capsys, "set", "caches", "port", "5433")      # the file as lux writes it
    code, out, _ = lux(capsys, "show", "caches")
    shown = tmp_path / "shown.json"
    shown.write_text(out)
    code, out, err = lux(capsys, "diff", "caches", "--file", str(shown))
    assert code == 0 and out.startswith("no change") and "error" not in out
    data = json.loads(shown.read_text())
    data["port"] = 5434
    shown.write_text(json.dumps(data))
    code, out, err = lux(capsys, "diff", "caches", "--file", str(shown))
    assert '+  "port": 5434' in out and '+  "password"' not in out and "s3cret" not in out + err
    # a new record has no stored secret: refused, nothing written
    code, out, err = lux(capsys, "new", "caches2", "--file", str(shown))
    assert code == 1 and "password is '***', how lux config shows a secret" in out + err
    assert not (secret_root / "config_cache" / "caches2.json").exists()
    # nor can set write it
    code, out, err = lux(capsys, "set", "caches", "password", "***")
    assert code == 1 and "how lux config shows a secret" in out + err
    assert json.loads((secret_root / "config_cache" / "caches.json").read_text())["password"] == "s3cret"


@pytest.mark.parametrize("value, hidden", [(987654321, ("987654321",)), (-1.5e3, ("1.5e3",)),
                                           (False, ("false",)), (["zq9a", "xkw7"], ("zq9a", "xkw7")),
                                           ({"v": "s3cret"}, ("s3cret", "\"v\""))])
def test_a_secret_of_another_type_is_not_shown(tmp_path, monkeypatch, capsys, value, hidden):
    root = make_installation(tmp_path / "inst", extra={"caches": {"password": value, "port": 5432}})
    use_installation(monkeypatch, root)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    secret = json.dumps(value)
    code, out, err = lux(capsys, "show", "caches")
    assert code == 0 and json.loads(out)["password"] == "***"
    assert not any(h in out + err for h in hidden), secret
    # check, and a refused set, word the type problem without the value
    code, out, err = lux(capsys, "check", "caches")
    assert "password should be str, not" in out + err
    assert not any(h in out + err for h in hidden), secret
    code, out, err = lux(capsys, "set", "caches", "port", "x")
    assert code == 1 and not any(h in out + err for h in hidden), secret


def test_redact_leaves_null_and_empty_and_other_keys():
    from lux_pipeline.config_store import ConfigRecords
    text = '{\n  "password": null,\n  "x": "password",\n  "y": 5\n}\n'
    assert ConfigRecords.redact(text) == text
    assert ConfigRecords.redact('{"password": ""}') == '{"password": ""}'
    assert ConfigRecords.redact('{"password": 12, "a": 1}') == '{"password": "***", "a": 1}'
    assert ConfigRecords.redact('{"a": {"password": "x\\"y"}}') == '{"a": {"password": "***"}}'
