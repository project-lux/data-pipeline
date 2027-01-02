"""Upload records, uploaders and `lux upload` (process/base/uploader.py)."""

import json
import os
import re
from types import SimpleNamespace

import pytest

from lux_pipeline.cli.upload import summary_line
from lux_pipeline.config_checks import UploadCheck
from lux_pipeline.process.base import uploader as uploader_mod
from lux_pipeline.process.base.uploader import BaseUploader, FileUploader, make_uploader
from lux_pipeline.process.tasks.upload_task import UploadManager


class FakeTransfer:
    """Records what it was asked to send; fails for a src in `fail`."""

    def __init__(self, sent, fail=(), writable=True):
        self.sent, self.fail, self.writable = sent, fail, writable

    def upload(self, src, dest, progress, label, last=(), region=None):
        if src in self.fail:
            raise IOError(f"refused {src}")
        self.sent.append((src, dest, tuple(last), region))
        return 1, os.path.getsize(src) if os.path.isfile(src) else 0

    def check_writable(self, dest, region=None):
        return None if self.writable else f"cannot write to {dest}: AccessDenied"


@pytest.fixture
def sent(monkeypatch):
    out = []
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: FakeTransfer(out))
    return out


def exports(tmp_path):
    d = tmp_path / "exports"
    (d / "nt").mkdir(parents=True)
    for rel in ("export_merged_1.jsonl.gz", "export_merged_2.jsonl.gz", "other.txt",
                "nt/a.nt.gz", ".hidden.jsonl.gz", "export_merged_3.jsonl.gz.part"):
        (d / rel).write_text(rel)
    return d


def cfgs_with(tmp_path, **uploads):
    data = tmp_path / "data"
    data.mkdir(exist_ok=True)
    return SimpleNamespace(exports_dir=str(exports(tmp_path)), data_dir=str(data),
                           uploads={k: {"name": k, "type": "upload", **v}
                                    for k, v in uploads.items()},
                           disabled={})


def test_file_uploader_sends_the_matching_files_each_to_its_path(tmp_path):
    cfgs = cfgs_with(tmp_path, ml={"dest": "s3://b/ml/{name}", "from": "exports_dir",
                                   "include": ["*.jsonl.gz", "nt/*"]})
    ups = make_uploader(cfgs, "ml").get_uploads()
    top = cfgs.exports_dir
    assert [(os.path.relpath(u["src"], top), u["dest"]) for u in ups] == [
        ("export_merged_1.jsonl.gz", "s3://b/ml/ml/"),
        ("export_merged_2.jsonl.gz", "s3://b/ml/ml/"),
        ("nt/a.nt.gz", "s3://b/ml/ml/nt/"),
    ]


def test_file_uploader_path_and_exclude(tmp_path):
    cfgs = cfgs_with(tmp_path, nt={"dest": "s3://b/x/", "from": "exports_dir", "path": "nt"},
                     ml={"dest": "s3://b/y", "from": "exports_dir",
                         "exclude": ["export_merged_2*", "nt/*"]})
    assert [os.path.basename(u["src"]) for u in make_uploader(cfgs, "nt").get_uploads()] == \
        ["a.nt.gz"]
    assert [os.path.basename(u["src"]) for u in make_uploader(cfgs, "ml").get_uploads()] == \
        ["export_merged_1.jsonl.gz", "other.txt"]


def test_nothing_matching_or_no_directory_raises(tmp_path):
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/", "from": "exports_dir", "include": ["*.lmdb"]},
                     b={"dest": "s3://b/", "from": "exports_dir", "path": "missing"},
                     c={"dest": "s3://b/", "from": "nt_dir"})
    with pytest.raises(FileNotFoundError, match="no file below"):
        make_uploader(cfgs, "a").get_uploads()
    with pytest.raises(FileNotFoundError, match="no directory"):
        make_uploader(cfgs, "b").get_uploads()
    with pytest.raises(ValueError, match="nt_dir is not set"):
        make_uploader(cfgs, "c").get_uploads()


def test_destination_placeholders_filled_once(tmp_path, monkeypatch):
    cfgs = cfgs_with(tmp_path, u={"dest": "s3://b/{host}/{token}/{date}/{name}", "from": "exports_dir"})
    (tmp_path / "data" / "idmap_update_token.txt").write_text("__20261218__\n")
    monkeypatch.setattr(uploader_mod, "short_host", lambda: "buildbox")
    up = make_uploader(cfgs, "u")
    dest = up.destination()
    assert re.fullmatch(r"s3://b/buildbox/20261218/\d{4}-\d\d-\d\d/u/", dest)
    monkeypatch.setattr(uploader_mod, "short_host", lambda: "other")
    assert up.destination() == dest


def test_destination_problems(tmp_path):
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/{user}/", "from": "exports_dir"},
                     b={"from": "exports_dir"})
    with pytest.raises(ValueError, match=r"\{user\}"):
        make_uploader(cfgs, "a").destination()
    with pytest.raises(ValueError, match="no dest"):
        make_uploader(cfgs, "b").destination()


def test_make_uploader_unknown_disabled_and_not_an_uploader(tmp_path):
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/", "uploaderClass": "lux_pipeline.config.Config"})
    cfgs.disabled = {"off": "upload"}
    with pytest.raises(ValueError, match="no upload record nope"):
        make_uploader(cfgs, "nope")
    with pytest.raises(ValueError, match="upload off is disabled"):
        make_uploader(cfgs, "off")
    with pytest.raises(ValueError, match="not an uploader"):
        make_uploader(cfgs, "a")


def test_process_hands_the_upload_to_the_transfer(tmp_path, sent):
    cfgs = cfgs_with(tmp_path, ml={"dest": "s3://b/ml/", "from": "exports_dir",
                                   "include": ["export_*"], "region": "us-east-1"})
    up = make_uploader(cfgs, "ml")
    for u in up.get_uploads():
        assert up.process(u)[0] == 1
    assert [(os.path.basename(s), d, r) for s, d, _, r in sent] == [
        ("export_merged_1.jsonl.gz", "s3://b/ml/", "us-east-1"),
        ("export_merged_2.jsonl.gz", "s3://b/ml/", "us-east-1")]


def test_check_writable(tmp_path, monkeypatch):
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/a/", "from": "exports_dir"},
                     c={"dest": "ftp://b/", "from": "exports_dir"})
    monkeypatch.setattr(uploader_mod, "transfer_for",
                        lambda dest, cfgs=None: (FakeTransfer([], writable=False) if dest.startswith("s3:")
                                      else uploader_mod.__dict__["_real_transfer_for"](dest)))
    from lux_pipeline.process.network.base import transfer_for
    monkeypatch.setitem(uploader_mod.__dict__, "_real_transfer_for", transfer_for)
    assert make_uploader(cfgs, "a").check_writable() == \
        "upload a: cannot write to s3://b/a/: AccessDenied"
    assert "only s3:// and https://www.wikidata.org/ destinations" in make_uploader(cfgs, "c").check_writable()


# --- the manager ---------------------------------------------------------------------


class Finishing(FileUploader):
    finished = []

    def finish(self, uploads):
        Finishing.finished.append((self.name, len(uploads)))


def test_manager_spreads_uploads_counts_failures_and_finishes_only_whole_ones(tmp_path, monkeypatch):
    path = f"{__name__}.Finishing"
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/a/", "from": "exports_dir", "uploaderClass": path,
                                  "include": ["export_*"]},
                     b={"dest": "s3://b/b/", "from": "exports_dir", "uploaderClass": path,
                        "path": "nt"})
    monkeypatch.setattr(uploader_mod, "resolve_object", None, raising=False)
    import lux_pipeline.process.utils.objects as config_mod
    real = config_mod.resolve_object
    monkeypatch.setattr(config_mod, "resolve_object",
                        lambda p, roots=(): (Finishing, None) if p == path else real(p, roots))
    sent = []
    bad = os.path.join(cfgs.exports_dir, "export_merged_2.jsonl.gz")
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: FakeTransfer(sent, fail=(bad,)))
    Finishing.finished = []
    m = UploadManager(cfgs, max_workers=2)
    m.prepare_single("a")
    m.prepare_single("b")
    assert len(m.sources) == 3
    m.results = [m._distributed(n, cfgs, lambda **kw: None) for n in range(2)]
    m.finish()
    assert len(sent) == 2
    assert m.summary()["failed"] == 1 and m.summary()["uploaded"] == 2
    assert Finishing.finished == [("b", 1)]


class Tallying(FileUploader):
    """Counts something of its own for each upload, and fails one of them
    after counting."""

    def process(self, upload):
        self.tally["things"] = self.tally.get("things", 0) + 2
        if upload["src"].endswith("_2.jsonl.gz"):
            raise IOError("refused")
        return 1, 0


def test_the_summary_adds_up_each_uploaders_tally(tmp_path, monkeypatch):
    path = f"{__name__}.Tallying"
    cfgs = cfgs_with(tmp_path, a={"dest": "s3://b/a/", "from": "exports_dir", "uploaderClass": path,
                                  "include": ["export_*"]})
    import lux_pipeline.process.utils.objects as config_mod
    real = config_mod.resolve_object
    monkeypatch.setattr(config_mod, "resolve_object",
                        lambda p, roots=(): (Tallying, None) if p == path else real(p, roots))
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: FakeTransfer([]))
    m = UploadManager(cfgs, max_workers=2)
    m.prepare_single("a")
    m.results = [m._distributed(n, cfgs, lambda **kw: None) for n in range(2)]
    s = m.summary()
    # the failed upload's count too: what it did before it failed was done
    assert (s["uploaded"], s["failed"], s["tally"]) == (1, 1, {"things": 4})
    assert UploadManager(cfgs, max_workers=1).summary()["tally"] == {}
    assert summary_line({**s, "tally": {"edits made": 1234, "rows skipped": 2}}) == \
        "uploaded 1 (1 file(s), 0 bytes), failed 1; 1,234 edits made; 2 rows skipped"
    assert summary_line({**s, "tally": {}}) == "uploaded 1 (1 file(s), 0 bytes), failed 1"


def test_manager_refuses_with_nothing_to_send(tmp_path):
    with pytest.raises(RuntimeError, match="nothing to upload"):
        UploadManager(cfgs_with(tmp_path), max_workers=1).process("null")


# --- the record's checks -------------------------------------------------------------


def test_upload_problems():
    ok = {"name": "u", "type": "upload", "dest": "s3://b/{host}/", "from": "exports_dir",
          "include": ["*.gz"]}
    assert UploadCheck("u", ok).own_problems() == []
    assert "must be its key" in UploadCheck("v", ok).own_problems()[0]
    assert "{who}" in " ".join(UploadCheck("u", {**ok, "dest": "s3://b/{who}/"}).own_problems())
    assert "s3://bucket/prefix/" in " ".join(UploadCheck("u", {**ok, "dest": "/tmp/x"}).own_problems())
    assert "from is required" in " ".join(UploadCheck("u", {**ok, "from": None}).own_problems())
    assert "from should be one of" in " ".join(UploadCheck("u", {**ok, "from": "home"}).own_problems())
    assert "include should be a list" in " ".join(UploadCheck("u", {**ok, "include": "*.gz"}).own_problems())
    assert "path should be a directory" in " ".join(UploadCheck("u", {**ok, "path": "../x"}).own_problems())
    assert UploadCheck("u", {**ok, "incldue": []}).own_problems() == [
        "warning: incldue is not a key of FileUploader or of every upload: a typo is ignored"]
    assert "not an uploader" in " ".join(
        UploadCheck("u", {**ok, "uploaderClass": "lux_pipeline.config.Config"}).own_problems())


def test_config_files_upload_records_and_disables_them(tmp_path):
    from lux_pipeline.config import Config
    from test_config_records import todays_layout
    cfgs = Config(basepath=todays_layout(tmp_path))
    rec = {"type": "upload", "name": "u", "dest": "s3://b/", "from": "exports_dir"}
    cfgs.handle_config_record("u", dict(rec))
    assert cfgs.uploads["u"]["dest"] == "s3://b/"
    cfgs.handle_config_record("u", {**rec, "disabled": True})
    assert "u" not in cfgs.uploads and cfgs.disabled["u"] == "upload"


# --- lux upload ----------------------------------------------------------------------


@pytest.fixture
def installation(tmp_path, monkeypatch):
    from webui_fixtures import make_installation, use_installation
    root = make_installation(tmp_path / "inst")
    ex = exports(tmp_path)
    rec = {"name": "ml", "type": "upload", "dest": "s3://b/ml/", "from": "exports_dir",
           "include": ["export_*"]}
    (root / "config_cache" / "ml.json").write_text(json.dumps(rec))
    use_installation(monkeypatch, root)
    from lux_pipeline import runtime
    runtime.reset_configs()
    monkeypatch.setattr(runtime.get_configs(), "exports_dir", str(ex))
    monkeypatch.chdir(tmp_path)
    return root


def run(*argv):
    from lux_pipeline.cli import _entry as entry
    return entry.run(["--no-ui", "--engine", "null", "--max-workers", "1", "upload", *argv])


def test_lux_upload_list_check_and_send(installation, sent, capsys, monkeypatch):
    assert run("--type", "ml", "--list") == 0
    out = capsys.readouterr().out
    assert "ml: 2 upload(s)" in out and "export_merged_1.jsonl.gz -> s3://b/ml/" in out
    assert sent == []

    assert run("--all", "--check") == 0
    assert "✓ ml: can write to s3://b/ml/" in capsys.readouterr().out

    assert run("--type", "ml") == 0
    assert sorted(os.path.basename(s) for s, *_ in sent) == \
        ["export_merged_1.jsonl.gz", "export_merged_2.jsonl.gz"]


def test_lux_upload_names_must_be_given_and_known(installation, capsys):
    assert run("--list") != 0
    assert run("--type", "nope", "--list") != 0
    err = capsys.readouterr().err
    assert "--type NAME" in err and "no upload record nope" in err


def test_lux_upload_file_goes_with_one_upload_and_only_to_send(installation, sent, capsys):
    assert run("--all", "--file", "x") != 0
    assert "--file goes with one upload: --type NAME" in capsys.readouterr().err
    assert run("--type", "ml", "--check", "--file", "x") != 0
    assert "--file sends; it does not go with --list" in capsys.readouterr().err
    # a FileUploader makes nothing, so it has nothing to send again
    assert run("--type", "ml", "--file", "x") != 0
    assert "FileUploader makes nothing to send again" in capsys.readouterr().err
    assert sent == []

def test_upload_command_is_listed_and_confirmed():
    from lux_pipeline.cli._introspect import CommandSpec, groups
    assert "upload" in groups()["phases"]
    spec = CommandSpec.of("upload")
    assert spec.confirm_reason({"type": "ml"}) is not None
    assert spec.confirm_reason({"type": "ml", "list": True}) is None
    assert spec.confirm_reason({"all": True, "check": True}) is None


# --- {machine} -------------------------------------------------------------------------


def test_machine_placeholder_is_the_machine_alias(tmp_path):
    from lux_pipeline.config_schema import SETTING
    machine_alias_problem = SETTING["machine_alias"].problem
    cfgs = cfgs_with(tmp_path, b={"dest": "s3://yale-lux-data/backup/{machine}/idmap/",
                                  "from": "backup_dir"})
    with pytest.raises(ValueError, match="has no alias: set LUX_MACHINE_ALIAS"):
        make_uploader(cfgs, "b").destination()
    cfgs.machine_alias = "Not OK"
    with pytest.raises(ValueError, match="should be lower-case"):
        make_uploader(cfgs, "b").destination()
    cfgs.machine_alias = "prod-build"
    assert make_uploader(cfgs, "b").destination() == "s3://yale-lux-data/backup/prod-build/idmap/"
    assert machine_alias_problem("a" * 40) is None and machine_alias_problem("a" * 41)
    assert machine_alias_problem("-x") and machine_alias_problem("x/y")


def test_machine_alias_comes_from_the_env(tmp_path, monkeypatch):
    from lux_pipeline.config import Config
    from test_config_records import todays_layout
    monkeypatch.setenv("LUX_MACHINE_ALIAS", "prod-build")
    assert Config(basepath=todays_layout(tmp_path)).machine_alias == "prod-build"


def test_lux_upload_build_check(installation, capsys, caplog):
    with pytest.raises(SystemExit) as e:
        run("--build-check", "--phases", "identify")
    assert e.value.code == 1
    assert "no upload backs up idmap" in caplog.text
    assert run("--build-check", "--phases", "identfy") != 0
    assert "identfy not a build phase" in capsys.readouterr().err


# --- the update's patch files ---------------------------------------------------------


from lux_pipeline.process.base.uploader import PARENT_RUN_ENV, UpdatePatchUploader  # noqa: E402


def update_run(tmp_path, missing=False):
    """An update's prefix with its ``work/export.json`` naming four files."""
    prefix = tmp_path / "logs" / "update-2026-12-21-101010"
    (prefix / "work").mkdir(parents=True)
    out = tmp_path / "exports" / "updates"
    out.mkdir(parents=True)
    files = {}
    for what, name in (("manifest", "update_2026-12-21-101010.json"),
                       ("marklogic", "update_2026-12-21-101010.jsonl.gz"),
                       ("deletes", "update_2026-12-21-101010_deletes.txt"),
                       ("discovery", "update_2026-12-21-101010.ru.gz"),
                       ("refs", "update_2026-12-21-101010_refs.ru.gz")):
        files[what] = str(out / name)
        if not (missing and what == "refs"):
            (out / name).write_text(name)
    (prefix / "work" / "export.json").write_text(json.dumps(
        {"files": files, "exported": 2, "deleted": 1}))
    return prefix, files


def patch_uploader(tmp_path):
    cfgs = cfgs_with(tmp_path, update_export={
        "uploaderClass": "lux_pipeline.process.base.uploader.UpdatePatchUploader",
        "dest": "s3://b/exports/updates/", "after": "update"})
    return make_uploader(cfgs, "update_export")


def test_update_patch_uploader_sends_the_export_files(tmp_path, monkeypatch):
    prefix, files = update_run(tmp_path)
    up = patch_uploader(tmp_path)
    # every file export.json names, in name order, the manifest last
    expected = [files[k] for k in ("deletes", "discovery", "marklogic", "refs", "manifest")]
    for where in (prefix, prefix / "work", prefix / "work" / "export.json"):
        got = up.uploads_from(str(where))
        assert [u["src"] for u in got] == expected
        assert {u["dest"] for u in got} == {"s3://b/exports/updates/"}
        assert got[0]["label"] == "update_export/update_2026-12-21-101010_deletes.txt"
    # run by lux update, the parent run names the update
    monkeypatch.delenv(PARENT_RUN_ENV, raising=False)
    with pytest.raises(ValueError, match=r"run by lux update .*--file"):
        up.get_uploads()
    monkeypatch.setenv(PARENT_RUN_ENV, str(prefix))
    assert [u["src"] for u in up.get_uploads()] == expected


def test_update_patch_uploader_refuses_a_missing_file_or_record(tmp_path):
    prefix, _files = update_run(tmp_path, missing=True)
    up = patch_uploader(tmp_path)
    with pytest.raises(FileNotFoundError, match=r"names refs as .* not there"):
        up.uploads_from(str(prefix))
    with pytest.raises(FileNotFoundError, match=r"no export.json"):
        up.uploads_from(str(tmp_path / "nowhere"))
    bad = tmp_path / "bad.json"
    bad.write_text("[1, 2]")
    with pytest.raises(ValueError, match=r"not an update's export.json"):
        up.uploads_from(str(bad))


def test_after_update_is_a_phase_and_the_bad_value_names_it():
    rec = {"name": "u", "type": "upload", "dest": "s3://b/p/", "from": "exports_dir",
           "after": "update"}
    assert UploadCheck("u", rec).own_problems() == []
    rec["after"] = "updates"
    assert any("'update', not 'updates'" in p for p in UploadCheck("u", rec).own_problems())


def test_lux_upload_build_check_takes_the_update_phase(installation, caplog):
    with pytest.raises(SystemExit) as e:
        run("--build-check", "--phases", "update")
    assert e.value.code == 1 and "no upload backs up" in caplog.text


# --- signing what an upload sends (UploadSignature) ---------------------------

@pytest.fixture
def signed(tmp_path, monkeypatch):
    """A directory signed by upload ``up``, its key in this test's own
    ~/.lux; returns the directory."""
    from lux_pipeline.process.base.uploader import UploadSignature
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    d = tmp_path / "out-1"
    (d / "sub").mkdir(parents=True)
    (d / "a.txt").write_text("a\n")
    (d / "sub" / "b.txt").write_text("b\n")
    UploadSignature("up").sign(str(d), "__20261225__")
    return d


def test_a_signed_directory_checks(signed):
    from lux_pipeline.process.base.uploader import UploadSignature
    up = {"up"}
    assert UploadSignature.verify(str(signed), "__20261225__", ("a.txt", "sub/b.txt"),
                                  up) == "up"
    with pytest.raises(RuntimeError, match="signed with the key 'up', and only 'other' is "
                                           "accepted here"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"other"})
    with pytest.raises(RuntimeError, match="no upload record here signs"):
        UploadSignature.verify(str(signed), "__20261225__", (), set())
    with pytest.raises(RuntimeError, match="signed for token"):
        UploadSignature.verify(str(signed), "__20270101__", (), up)
    with pytest.raises(RuntimeError, match="does not cover c.txt"):
        UploadSignature.verify(str(signed), "__20261225__", ("c.txt",), up)
    (signed / "sub" / "b.txt").write_text("c\n")
    with pytest.raises(RuntimeError, match="sub/b.txt is not the file that was signed"):
        UploadSignature.verify(str(signed), "__20261225__", (), up)


def test_a_file_the_signature_does_not_list_is_refused_when_exact(signed):
    from lux_pipeline.process.base.uploader import UploadSignature
    (signed / "sent.json").write_text("{}")
    assert UploadSignature.verify(str(signed), "__20261225__", (), {"up"}) == "up"
    with pytest.raises(RuntimeError, match="sent.json is there and was not signed"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"up"}, exact=True)


def test_a_signed_directory_under_another_name_is_refused(signed):
    from lux_pipeline.process.base.uploader import UploadSignature
    moved = signed.with_name("out-2")
    signed.rename(moved)
    with pytest.raises(RuntimeError, match="signed as the directory 'out-1', and this one is "
                                           "'out-2': a signed directory keeps the name"):
        UploadSignature.verify(str(moved), "__20261225__", (), {"up"})


def test_a_key_name_is_a_name(signed):
    from lux_pipeline.process.base.uploader import UploadSignature
    for bad in ("../x", "a/b", ".hidden", ""):
        with pytest.raises(ValueError, match="cannot name a signing key"):
            UploadSignature(bad)
    sig = json.loads((signed / "signature.json").read_text())
    (signed / "signature.json").write_text(json.dumps({**sig, "key": "../../etc/x"}))
    with pytest.raises(RuntimeError, match="cannot name a signing key"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"../../etc/x"})


def test_the_version_and_the_key_name_are_signed(signed):
    """Neither can be changed in signature.json: the key copied under
    another name signs nothing for that name."""
    import shutil
    from lux_pipeline.process.base.uploader import UploadSignature
    path = signed / "signature.json"
    sig = json.loads(path.read_text())
    keys = signed.parent / "home" / ".lux" / "keys"
    shutil.copy(keys / "up.key", keys / "other.key")
    path.write_text(json.dumps({**sig, "key": "other"}))
    with pytest.raises(RuntimeError, match="the signature is wrong"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"up", "other"})
    path.write_text(json.dumps({**sig, "version": 2}))
    with pytest.raises(RuntimeError, match="not a signature this code reads"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"up"})


@pytest.mark.parametrize("change", [
    lambda sig: [sig], lambda sig: "text", lambda sig: {**sig, "key": ["up"]},
    lambda sig: {**sig, "key": {"up": 1}}, lambda sig: {**sig, "hmac": "é" * 64},
    lambda sig: {**sig, "hmac": 7}, lambda sig: {**sig, "files": ["a.txt"]},
    lambda sig: {**sig, "files": {"a.txt": 1}}, lambda sig: {k: v for k, v in sig.items()
                                                             if k != "hmac"},
])
def test_a_malformed_signature_is_a_refusal(signed, change):
    from lux_pipeline.process.base.uploader import UploadSignature
    path = signed / "signature.json"
    path.write_text(json.dumps(change(json.loads(path.read_text()))))
    with pytest.raises(RuntimeError, match="not a signature|signature is wrong"):
        UploadSignature.verify(str(signed), "__20261225__", (), {"up"})


def test_a_key_is_made_once_whole_and_never_again(tmp_path, monkeypatch):
    from lux_pipeline.process.base.uploader import UploadSignature
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    sig = UploadSignature("up")
    assert sig.make_key() is True
    first = open(sig.path).read()
    # one made by another process first: this one's is thrown away
    assert sig.make_key() is False
    assert open(sig.path).read() == first
    assert os.listdir(os.path.dirname(sig.path)) == ["up.key"]      # no half-made key left
    assert sig.key() == bytes.fromhex(first.strip())


def test_a_key_needs_hard_links_and_says_so(tmp_path, monkeypatch):
    """No fallback to a plain create: the link is what makes two processes
    agree on one key. The error names the remedy; no temporary file is left."""
    from lux_pipeline.process.base.uploader import UploadSignature
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    sig = UploadSignature("up")

    def no_links(src, dst, *a, **kw):
        raise PermissionError(1, "Operation not permitted")
    monkeypatch.setattr(os, "link", no_links)
    with pytest.raises(RuntimeError, match="cannot make the signing key .* without hard links"):
        sig.make_key()
    assert os.listdir(os.path.dirname(sig.path)) == []
    with pytest.raises(RuntimeError, match="without hard links"):
        sig.key(make=True)


def test_a_key_or_its_directory_open_to_others_is_refused(tmp_path, monkeypatch):
    from lux_pipeline.process.base.uploader import UploadSignature
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    sig = UploadSignature("up")
    sig.key(make=True)
    keys = os.path.dirname(sig.path)
    os.chmod(keys, 0o755)
    with pytest.raises(RuntimeError, match=f"{re.escape(keys)} can be read by others: chmod 700"):
        sig.key()
    os.chmod(keys, 0o700)
    real = os.stat

    def another_owner(path, *a, **kw):
        st = real(path, *a, **kw)
        if os.fspath(path) == sig.path:
            return os.stat_result((st.st_mode, st.st_ino, st.st_dev, st.st_nlink,
                                   st.st_uid + 1, *tuple(st)[5:]))
        return st
    monkeypatch.setattr(os, "stat", another_owner)
    with pytest.raises(RuntimeError, match="belongs to another user"):
        sig.key()


def test_the_records_of_a_class_include_those_disabled(installation):
    """What a signature may be made with: a machine that only checks has
    the record that signs disabled."""
    from lux_pipeline import runtime
    from lux_pipeline.process.base.uploader import IdmapBackupUploader
    from lux_pipeline.sources.wikidata.uploader import LuxIdPlanner
    plan = {"name": "wd_plan", "type": "upload", "dest": "s3://b/wd/", "disabled": True,
            "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdPlanner"}
    backup = {"name": "bk", "type": "upload", "dest": "s3://b/bk/",
              "uploaderClass": "lux_pipeline.process.base.uploader.IdmapBackupUploader"}
    for rec in (plan, backup):
        (installation / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    runtime.reset_configs()
    cfgs = runtime.get_configs()
    assert "wd_plan" in cfgs.disabled and "wd_plan" not in cfgs.uploads
    assert LuxIdPlanner.record_names(cfgs) == {"wd_plan"}
    assert IdmapBackupUploader.record_names(cfgs) == {"bk"}
    assert BaseUploader.record_names(cfgs) == {"wd_plan", "bk", "ml"}
