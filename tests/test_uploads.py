"""Upload records, uploaders and `lux upload` (process/base/uploader.py)."""

import json
import os
import re
from types import SimpleNamespace

import pytest

from lux_pipeline.config_store import upload_problems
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
    from lux_pipeline.process.base.transfers import transfer_for
    monkeypatch.setitem(uploader_mod.__dict__, "_real_transfer_for", transfer_for)
    assert make_uploader(cfgs, "a").check_writable() == \
        "upload a: cannot write to s3://b/a/: AccessDenied"
    assert "only s3:// destinations" in make_uploader(cfgs, "c").check_writable()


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
    import lux_pipeline.config as config_mod
    real = config_mod.resolve_object
    monkeypatch.setattr(config_mod, "resolve_object",
                        lambda p: (Finishing, None, None) if p == path else real(p))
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


def test_manager_refuses_with_nothing_to_send(tmp_path):
    with pytest.raises(RuntimeError, match="nothing to upload"):
        UploadManager(cfgs_with(tmp_path), max_workers=1).process("null")


# --- the record's checks -------------------------------------------------------------


def test_upload_problems():
    ok = {"name": "u", "type": "upload", "dest": "s3://b/{host}/", "from": "exports_dir",
          "include": ["*.gz"]}
    assert upload_problems("u", ok) == []
    assert "must be its key" in upload_problems("v", ok)[0]
    assert "{who}" in " ".join(upload_problems("u", {**ok, "dest": "s3://b/{who}/"}))
    assert "s3://bucket/prefix/" in " ".join(upload_problems("u", {**ok, "dest": "/tmp/x"}))
    assert "from is required" in " ".join(upload_problems("u", {**ok, "from": None}))
    assert "from should be one of" in " ".join(upload_problems("u", {**ok, "from": "home"}))
    assert "include should be a list" in " ".join(upload_problems("u", {**ok, "include": "*.gz"}))
    assert "path should be a directory" in " ".join(upload_problems("u", {**ok, "path": "../x"}))
    assert upload_problems("u", {**ok, "incldue": []}) == [
        "warning: incldue is not a key of FileUploader or of every upload: a typo is ignored"]
    assert "not an uploader" in " ".join(
        upload_problems("u", {**ok, "uploaderClass": "lux_pipeline.config.Config"}))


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
    from lux_pipeline.cli._introspect import GROUPS, command_spec, confirm_needed
    assert "upload" in GROUPS["phases"]
    spec = command_spec("upload")
    assert confirm_needed(spec, {"type": "ml"})
    assert not confirm_needed(spec, {"type": "ml", "list": True})
    assert not confirm_needed(spec, {"all": True, "check": True})


# --- {machine} -------------------------------------------------------------------------


def test_machine_placeholder_is_the_machine_alias(tmp_path):
    from lux_pipeline.config import machine_alias_problem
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
