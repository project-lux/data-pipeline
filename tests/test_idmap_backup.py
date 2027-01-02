"""The idmap's backup off the machine (`IdmapBackupUploader`), the checks
`lux build` makes before it starts (`cli/upload.build_check`) and the
uploads it runs after a phase. Postgres and S3 are fakes here; the change
marker against a real Postgres was checked by hand (PR description)."""

import json
import logging
import os
import stat
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline.cli import build
from lux_pipeline.cli.upload import build_check, check_lines
from lux_pipeline.config_checks import UploadCheck
from lux_pipeline.process.backup import Backup
from lux_pipeline.process.base import uploader as uploader_mod
from lux_pipeline.process.base.uploader import (IdmapBackupUploader, backup_reminder,
                                                idmap_backups, make_uploader)
from lux_pipeline.process.tasks.upload_task import UploadManager

IDMAP_BACKUP = "lux_pipeline.process.base.uploader.IdmapBackupUploader"
DEST = "s3://yale-lux-data/backup/{machine}/idmap/"


class FakeIdMap:
    """What the uploader asks of the Postgres idmap."""

    update_token = "__20261218__"

    def __init__(self):
        self.marker = {"idmap": {"oid": 1, "filenode": 1, "ins": 10, "upd": 0, "del": 0}}

    def change_marker(self):
        return json.loads(json.dumps(self.marker))

    def backup(self, dest_dir, stem, progress=None):
        fn = f"{stem}.idmap.copy.gz"
        with open(os.path.join(dest_dir, fn), "w") as fh:
            fh.write("rows\n")
        return {"format": "pg-copy", "files": [fn], "rows": 1}

    def backup_size(self):
        return 10


class FakeS3:
    """`S3Transfer` with a dict for a bucket."""

    def __init__(self, writable=True):
        self.objects, self.uploads, self.writable = {}, [], writable

    def upload(self, src, dest, progress, label, last=(), region=None):
        names = sorted(os.listdir(src))
        names = [n for n in names if n not in last] + [n for n in names if n in last]
        for n in names:
            self.objects[dest + n] = open(os.path.join(src, n), "rb").read()
        self.uploads.append((src, dest, names))
        return len(names), 1

    def write_object(self, url, body, region=None):
        self.objects[url] = body.encode() if isinstance(body, str) else body

    def read_object(self, url, region=None):
        return self.objects.get(url)

    def check_writable(self, dest, region=None):
        return None if self.writable else f"cannot write to {dest}: AccessDenied"


class Cfgs:
    def __init__(self, tmp_path, uploads=None, alias="prod"):
        self.idmap_name = "idmap"
        self.machine_alias = alias
        self.backup_dir = str(tmp_path / "backups")
        self.disabled = {}
        self.idmap = FakeIdMap()
        self.uploads = uploads if uploads is not None else {
            "idmap_backup": {"name": "idmap_backup", "type": "upload", "uploaderClass": IDMAP_BACKUP,
                             "dest": DEST, "after": "identify", "required": True}}

    def instantiate_map(self, name):
        assert name == "idmap"
        return {"store": self.idmap}


@pytest.fixture(autouse=True)
def keys(tmp_path, monkeypatch):
    """This test's own ~/.lux, where the signing key is made: never the
    real one. The directory the keys go in."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home / ".lux" / "keys"


@pytest.fixture
def s3(monkeypatch):
    fake = FakeS3()
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: fake)
    return fake


def send(cfgs, *names):
    """`lux upload --type NAMES` in this process: the driver's part, the
    one worker's, the driver's finish."""
    m = UploadManager(cfgs, max_workers=1)
    for n in names:
        m.prepare_single(n)
    m.results = [m._distributed(0, cfgs, lambda **kw: None)]
    m.finish()
    return m


def test_a_backup_is_made_sent_with_its_manifest_last_and_pointed_at(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    m = send(cfgs, "idmap_backup")
    assert m.summary()["failed"] == 0
    (src, dest, names), = s3.uploads
    label = os.path.basename(src)
    assert label.startswith("idmap-") and label.endswith("Z")
    assert src == os.path.join(cfgs.backup_dir, "offsite", "idmap_backup", label)
    assert dest == f"s3://yale-lux-data/backup/prod/idmap/{label}/"
    assert names[-1] == "manifest.json"
    manifest = json.loads(s3.objects[dest + "manifest.json"])
    assert manifest["change_marker"] == cfgs.idmap.marker
    assert manifest["update_token"] == "__20261218__" and manifest["machine"] == "prod"
    assert manifest["entries"][0]["name"] == "idmap" and manifest["entries"][0]["kind"] == "map"
    latest = json.loads(s3.objects["s3://yale-lux-data/backup/prod/idmap/latest-idmap.json"])
    assert latest["url"] == dest and latest["backup"] == label
    assert latest["change_marker"] == cfgs.idmap.marker and latest["token"] == "__20261218__"


def test_a_backup_is_signed_with_its_records_key_for_this_machine_and_sent_before_the_manifest(tmp_path, s3,
                                                                              keys):
    cfgs = Cfgs(tmp_path)
    assert send(cfgs, "idmap_backup").summary()["failed"] == 0
    (src, dest, names), = s3.uploads
    assert names[-2:] == ["signature.json", "manifest.json"]
    key = keys / "idmap_backup.prod.key"
    assert stat.S_IMODE(os.stat(key).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(keys).st_mode) == 0o700
    sig = json.loads(s3.objects[dest + "signature.json"])
    assert sig["key"] == "idmap_backup.prod" and sig["token"] == "__20261218__"
    assert sig["directory"] == os.path.basename(src)
    assert sorted(sig["files"]) == ["idmap.idmap.copy.gz", "manifest.json"]
    backup = Backup.open(src)
    assert IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0]) == "idmap_backup.prod"


def test_a_key_already_there_is_the_one_used(tmp_path, s3, keys):
    keys.mkdir(parents=True, mode=0o700)
    (keys / "idmap_backup.prod.key").write_text("ab" * 32 + "\n")
    os.chmod(keys / "idmap_backup.prod.key", 0o600)
    cfgs, backup = signed_backup(tmp_path, s3)
    assert (keys / "idmap_backup.prod.key").read_text() == "ab" * 32 + "\n"
    assert IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0]) == "idmap_backup.prod"


def test_no_backup_is_made_when_its_key_cannot_be_read(tmp_path, s3, keys):
    cfgs = Cfgs(tmp_path)
    cfgs.idmap.backup = lambda *a, **kw: pytest.fail("no backup it cannot sign")
    keys.mkdir(parents=True, mode=0o700)
    (keys / "idmap_backup.prod.key").write_text("ab" * 32 + "\n")
    os.chmod(keys / "idmap_backup.prod.key", 0o644)
    with pytest.raises(RuntimeError, match="can be read by others: chmod 600"):
        UploadManager(cfgs, max_workers=1).prepare_single("idmap_backup")
    assert not os.path.exists(os.path.join(cfgs.backup_dir, "offsite"))


def signed_backup(tmp_path, s3):
    """``(cfgs, the Backup)`` of one backup made and sent."""
    cfgs = Cfgs(tmp_path)
    send(cfgs, "idmap_backup")
    (src, _, _), = s3.uploads
    return cfgs, Backup.open(src)


@pytest.mark.parametrize("spoil, message", [
    (lambda d, k: (d / "idmap.idmap.copy.gz").write_text("other rows\n"),
     "idmap.idmap.copy.gz is not the file that was signed"),
    (lambda d, k: (d / "signature.json").write_text(
        (d / "signature.json").read_text().replace("__20261218__", "__20990101__")),
     "the signature is wrong"),
    (lambda d, k: (k / "idmap_backup.prod.key").write_text("cd" * 32 + "\n"),
     "the signature is wrong"),
    (lambda d, k: os.chmod(k / "idmap_backup.prod.key", 0o640), "can be read by others"),
])
def test_restore_refuses_a_backup_changed_since_it_was_signed(tmp_path, s3, keys, spoil, message):
    cfgs, backup = signed_backup(tmp_path, s3)
    spoil(Path(backup.directory), keys)
    for allow in (False, True):
        with pytest.raises(RuntimeError, match=message):
            IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0],
                                              allow_unsigned=allow)


def test_restore_takes_only_an_idmap_backup_records_signature(tmp_path, s3):
    cfgs, backup = signed_backup(tmp_path, s3)
    renamed = dict(cfgs.uploads["idmap_backup"], name="other")
    cfgs.uploads = {"other": renamed}
    with pytest.raises(RuntimeError, match="signed with the key 'idmap_backup.prod', and only "
                                           "'other' is accepted here"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0])
    cfgs.uploads = {"idmap_backup": {"name": "idmap_backup", "type": "upload",
                                     "uploaderClass": "lux_pipeline.process.base.uploader."
                                                      "BaseUploader", "dest": DEST}}
    with pytest.raises(RuntimeError, match="no upload record here signs"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0])


def test_an_unsigned_backup_restores_only_when_told(tmp_path, s3, caplog):
    cfgs, backup = signed_backup(tmp_path, s3)
    os.unlink(os.path.join(backup.directory, "signature.json"))
    with pytest.raises(RuntimeError, match="is not signed .*--allow-unsigned takes it anyway"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0])
    assert IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0],
                                             allow_unsigned=True) is None
    assert "is not signed; going on, as --allow-unsigned says" in caplog.text


def test_file_checks_the_signature_of_what_it_sends(tmp_path, monkeypatch, keys):
    cfgs, made, s3 = failed_then_fixed(tmp_path, monkeypatch)
    with open(os.path.join(made, "idmap.idmap.copy.gz"), "a") as fh:
        fh.write("more\n")
    with pytest.raises(RuntimeError, match="idmap.idmap.copy.gz is not the file that was signed"):
        send_file(cfgs, made)
    assert not s3.uploads
    os.rename(keys / "idmap_backup.prod.key", keys / "other.key")
    sig = os.path.join(made, "signature.json")
    with open(sig) as fh:
        text = fh.read()
    with open(sig, "w") as fh:
        fh.write(text.replace('"key": "idmap_backup.prod"', '"key": "other"'))
    with pytest.raises(RuntimeError, match="signed with the key 'other', and only "
                                           "'idmap_backup.prod' is accepted here"):
        send_file(cfgs, made)


def test_file_signs_a_backup_made_before_backups_were_signed(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="lux_pipeline")
    cfgs, made, s3 = failed_then_fixed(tmp_path, monkeypatch)
    os.unlink(os.path.join(made, "signature.json"))
    assert send_file(cfgs, made).summary()["failed"] == 0
    assert "was made before backups were signed: signing it now" in caplog.text
    (src, dest, names), = s3.uploads
    assert names[-2:] == ["signature.json", "manifest.json"]
    backup = Backup.open(made)
    assert IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0]) == "idmap_backup.prod"


def test_stale_until_backed_up_then_again_after_any_write(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    up = make_uploader(cfgs, "idmap_backup")
    assert "has never been backed up to s3://yale-lux-data/backup/prod/idmap/" in up.stale()
    send(cfgs, "idmap_backup")
    assert make_uploader(cfgs, "idmap_backup").stale() is None
    cfgs.idmap.marker["idmap"]["upd"] += 1
    assert "has changed since its latest backup" in make_uploader(cfgs, "idmap_backup").stale()


def test_a_failed_upload_points_at_nothing(tmp_path, monkeypatch):
    cfgs = Cfgs(tmp_path)
    fake = FakeS3()

    def refuse(*a, **kw):
        raise IOError("connection reset")

    fake.upload = refuse
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: fake)
    m = send(cfgs, "idmap_backup")
    assert m.summary()["failed"] == 1
    assert not any(k.endswith("latest-idmap.json") for k in fake.objects)


def failed_then_fixed(tmp_path, monkeypatch):
    """A backup made, its upload failed (no boto3, say): ``(cfgs, its
    directory, the S3 that works now)``."""
    cfgs = Cfgs(tmp_path)
    broken = FakeS3()

    def refuse(*a, **kw):
        raise RuntimeError("boto3 is not installed")
    broken.upload = refuse
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: broken)
    assert send(cfgs, "idmap_backup").summary()["failed"] == 1
    top = os.path.join(cfgs.backup_dir, "offsite", "idmap_backup")
    (made,) = os.listdir(top)
    fixed = FakeS3()
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: fixed)
    return cfgs, os.path.join(top, made), fixed


def send_file(cfgs, path):
    """`lux upload --type idmap_backup --file PATH` in this process."""
    from types import SimpleNamespace
    m = UploadManager(cfgs, max_workers=1, args=SimpleNamespace(file=path))
    m.prepare_single("idmap_backup")
    m.results = [m._distributed(0, cfgs, lambda **kw: None)]
    m.finish()
    return m


def test_file_sends_the_backup_a_failed_upload_left_without_making_another(tmp_path, monkeypatch):
    cfgs, made, s3 = failed_then_fixed(tmp_path, monkeypatch)
    cfgs.idmap.backup = lambda *a, **kw: pytest.fail("--file makes no backup")
    m = send_file(cfgs, made + "/")
    assert m.summary()["failed"] == 0
    label = os.path.basename(made)
    (src, dest, names), = s3.uploads
    assert src == made and dest == f"s3://yale-lux-data/backup/prod/idmap/{label}/"
    assert names[-1] == "manifest.json"
    latest = json.loads(s3.objects["s3://yale-lux-data/backup/prod/idmap/latest-idmap.json"])
    assert latest["backup"] == label and latest["change_marker"] == cfgs.idmap.marker
    assert os.listdir(os.path.dirname(made)) == [label]
    assert make_uploader(cfgs, "idmap_backup").stale() is None


def test_file_of_a_backup_older_than_the_idmap_is_sent_and_still_stale(tmp_path, monkeypatch,
                                                                        caplog):
    cfgs, made, s3 = failed_then_fixed(tmp_path, monkeypatch)
    cfgs.idmap.marker["idmap"]["upd"] += 1
    assert send_file(cfgs, made).summary()["failed"] == 0
    assert "idmap has changed since" in caplog.text
    assert "has changed since its latest backup" in make_uploader(cfgs, "idmap_backup").stale()


def test_file_must_be_a_finished_backup_of_this_map(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    up = make_uploader(cfgs, "idmap_backup")
    empty = tmp_path / "idmap-20261221T000000Z"
    empty.mkdir()
    with pytest.raises(ValueError, match="did not finish"):
        up.uploads_from(str(empty))
    (empty / "manifest.json").write_text(json.dumps({"version": 1, "change_marker": {},
                                                     "entries": [{"name": "other"}]}))
    with pytest.raises(ValueError, match="is not a backup of idmap made by this upload"):
        up.uploads_from(str(empty))


def test_an_upload_that_cannot_write_makes_nothing(tmp_path, monkeypatch):
    """Checked before the backup: minutes, and its size in disk, otherwise
    spent on a copy that cannot be sent."""
    cfgs = Cfgs(tmp_path)
    cfgs.idmap.backup = lambda *a, **kw: pytest.fail("no backup when it cannot be sent")
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: FakeS3(False))
    with pytest.raises(RuntimeError, match="cannot write to s3://yale-lux-data/backup/prod/"):
        UploadManager(cfgs, max_workers=1).prepare_single("idmap_backup")
    assert not os.path.exists(os.path.join(cfgs.backup_dir, "offsite"))


def test_no_boto3_is_found_before_the_backup_is_made(tmp_path, monkeypatch):
    """What happened on prod: the real S3 transfer with boto3 missing. The
    write check says so, and no backup is made."""
    from lux_pipeline.process.network.s3 import S3Transfer
    cfgs = Cfgs(tmp_path)
    cfgs.idmap.backup = lambda *a, **kw: pytest.fail("no backup when it cannot be sent")
    monkeypatch.setitem(sys.modules, "boto3", None)
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: S3Transfer())
    with pytest.raises(RuntimeError, match=r"boto3 is not installed .*pip install -e '\.\[s3\]'"):
        UploadManager(cfgs, max_workers=1).prepare_single("idmap_backup")
    assert not os.path.exists(os.path.join(cfgs.backup_dir, "offsite"))

def test_local_copies_are_pruned_to_keep(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    top = Path(cfgs.backup_dir) / "offsite" / "idmap_backup"
    for stamp in ("20261201T000000Z", "20261202T000000Z", "20261203T000000Z"):
        (top / f"idmap-{stamp}").mkdir(parents=True)
        (top / f"idmap-{stamp}" / "manifest.json").write_text("{}")
    (top / "idmap-unfinished").mkdir()
    (top / "other").mkdir()
    send(cfgs, "idmap_backup")
    left = sorted(os.listdir(top))
    assert len([d for d in left if d.startswith("idmap-2")]) == 2
    assert "idmap-20261203T000000Z" in left and "idmap-20261201T000000Z" not in left
    assert "idmap-unfinished" in left and "other" in left


def test_a_map_that_cannot_be_backed_up_this_way(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    cfgs.idmap.backup_refused = lambda: "a subsidiary idmap is a partial view of its master"
    with pytest.raises(ValueError, match="partial view"):
        make_uploader(cfgs, "idmap_backup").get_uploads()
    cfgs.idmap = object()
    with pytest.raises(ValueError, match="cannot say what has changed"):
        make_uploader(cfgs, "idmap_backup").get_uploads()


def test_no_alias_no_backup(tmp_path, s3):
    cfgs = Cfgs(tmp_path, alias=None)
    with pytest.raises(ValueError, match="LUX_MACHINE_ALIAS"):
        make_uploader(cfgs, "idmap_backup").get_uploads()


def test_idmap_backups_and_the_reminder(tmp_path):
    cfgs = Cfgs(tmp_path)
    cfgs.uploads["files"] = {"name": "files", "type": "upload", "dest": "s3://b/", "from": "exports_dir"}
    cfgs.uploads["sam"] = {"name": "sam", "type": "upload", "uploaderClass": IDMAP_BACKUP,
                           "dest": DEST, "map": "idmap_sam"}
    assert idmap_backups(cfgs) == ["idmap_backup"]
    assert idmap_backups(cfgs, "idmap_sam") == ["sam"]
    assert "lux upload --type idmap_backup" in backup_reminder(cfgs, "idmap")
    assert backup_reminder(cfgs, "networkmap") is None


def test_upload_record_checks():
    ok = {"name": "idmap_backup", "type": "upload", "uploaderClass": IDMAP_BACKUP, "dest": DEST,
          "after": "identify", "required": True, "keep": 3}
    assert UploadCheck("idmap_backup", ok).own_problems() == []
    assert "after should be a lux build phase" in " ".join(
        UploadCheck("idmap_backup", {**ok, "after": "identfy"}).own_problems())
    assert "required should be true or false" in " ".join(
        UploadCheck("idmap_backup", {**ok, "required": "yes"}).own_problems())
    assert "keep should be a whole number" in " ".join(
        UploadCheck("idmap_backup", {**ok, "keep": 0}).own_problems())


def test_build_phases_are_the_builds():
    assert uploader_mod.BUILD_PHASES == build.PHASES


# --- what lux build checks first -------------------------------------------------------


def test_build_check(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    errors, warnings = build_check(cfgs, ["reconcile", "identify"])
    assert len(errors) == 1 and "has never been backed up" in errors[0] and not warnings
    send(cfgs, "idmap_backup")
    assert build_check(cfgs, ["reconcile", "identify"]) == ([], [])
    # a required upload is checked whatever the phases
    cfgs.idmap.marker["idmap"]["del"] += 5
    errors, _ = build_check(cfgs, ["merge"])
    assert "has changed since its latest backup" in errors[0]


def test_build_check_without_an_idmap_backup_and_other_uploads(tmp_path, monkeypatch):
    fake = FakeS3(writable=False)
    monkeypatch.setattr(uploader_mod, "transfer_for", lambda dest, cfgs=None: fake)
    files = {"name": "ml", "type": "upload", "dest": "s3://b/ml/", "from": "exports_dir",
             "after": "export"}
    cfgs = Cfgs(tmp_path, uploads={"ml": files})
    cfgs.disabled = {"idmap_backup": "upload"}
    errors, warnings = build_check(cfgs, ["merge", "export"])
    assert len(errors) == 1 and "no upload backs up idmap" in errors[0]
    assert "disabled uploads: idmap_backup" in errors[0]
    assert warnings == ["upload ml: cannot write to s3://b/ml/: AccessDenied"]
    # an upload this build does not run is not checked
    assert build_check(cfgs, ["merge"])[1] == []
    # nor is a required one that cannot write asked whether it is stale
    cfgs = Cfgs(tmp_path)
    errors, _ = build_check(cfgs, ["identify"])
    assert errors == ["upload idmap_backup: cannot write to s3://yale-lux-data/backup/prod/idmap/: "
                      "AccessDenied"]


def test_check_lines_report_stale_as_a_failure(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    lines, failed = check_lines(cfgs, ["idmap_backup"])
    assert failed == 1 and lines[0].startswith("✓ idmap_backup: can write to")
    assert "never been backed up" in lines[1]


def test_check_lines_say_a_current_backup_needs_no_upload(tmp_path, s3):
    cfgs = Cfgs(tmp_path)
    latest = {"url": "s3://b/x/", "uploaded": "2026-12-18T10:00:00+00:00",
              "change_marker": cfgs.idmap.marker}
    url = make_uploader(cfgs, "idmap_backup").latest_url()
    s3.objects[url] = json.dumps(latest)
    lines, failed = check_lines(cfgs, ["idmap_backup"])
    assert failed == 0 and len(lines) == 2
    assert lines[1] == ("✓ idmap_backup: idmap has not changed since its latest backup, "
                        "s3://b/x/ (2026-12-18T10:00:00+00:00): nothing to upload")


# --- the build ---------------------------------------------------------------------------


from test_cli_build import make, name_of, run  # noqa: E402


def with_uploads(hdlr, **uploads):
    hdlr.configs.uploads = uploads
    return hdlr


def test_the_build_runs_the_uploads_after_their_phase(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = with_uploads(make(tmp_path),
                        idmap_backup={"after": "identify"}, ml={"after": "export"},
                        manual={})
    run(hdlr, ["--prefix", str(tmp_path / "b")])
    names = [name_of(a) for a in hdlr.ran]
    assert names == ["artifact", "reconcile", "identify", "metatypes", "write-refs", "upload",
                     "merge", "portal", "export", "export", "export", "upload"]
    first, second = [a for a in hdlr.ran if name_of(a) == "upload"]
    assert first[first.index("--type") + 1] == "idmap_backup"
    assert first[first.index("--prefix") + 1] == str(tmp_path / "b" / "upload-identify")
    assert second[second.index("--type") + 1] == "ml"


def test_a_failed_upload_does_not_stop_the_build_but_fails_it(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = with_uploads(make(tmp_path, results={"upload": 1}), idmap_backup={"after": "identify"})
    with pytest.raises(RuntimeError, match="the uploads after identify failed"):
        run(hdlr, ["--prefix", str(tmp_path / "b")])
    assert name_of(hdlr.ran[-1]) == "export"
    status = open(os.path.join(hdlr.configs.log_dir, "pipeline_process_status.txt")).read()
    assert "[Error] Upload after identify failed" in status and "[Success]" not in status


def test_the_build_refuses_when_the_uploads_are_not_ready_unless_forced(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    checked = []
    monkeypatch.setattr(build.CommandHandler, "run_check",
                        lambda self, argv: checked.append(argv) or 1)
    hdlr = make(tmp_path)
    with pytest.raises(RuntimeError, match="the uploads are not ready for this build"):
        run(hdlr, ["--prefix", str(tmp_path / "b")])
    assert hdlr.ran == []
    argv = checked[0]
    assert argv[argv.index("upload") + 1:argv.index("upload") + 4] == \
        ["--build-check", "--phases", "artifacts,reconcile,identify,merge,portal,export"]
    hdlr = make(tmp_path / "again")
    run(hdlr, ["--prefix", str(tmp_path / "c"), "--force"])
    assert hdlr.ran


def test_dry_run_shows_the_check(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    hdlr = with_uploads(make(tmp_path), idmap_backup={"after": "identify"})
    run(hdlr, ["--dry-run", "--from", "identify", "--to", "identify"])
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("[check] ") and "--build-check --phases identify" in out[0]
    assert out[-1].startswith("[identify] ") and " upload --type idmap_backup" in out[-1]


# --- the key of the machine that made the backup (Q16), and a lost key (Q15)

def copy_key(keys, name, key="ab" * 32):
    keys.mkdir(parents=True, mode=0o700, exist_ok=True)
    (keys / f"{name}.key").write_text(key + "\n")
    os.chmod(keys / f"{name}.key", 0o600)


def test_each_machine_signs_with_its_own_key_and_no_alias_means_the_records(tmp_path):
    assert make_uploader(Cfgs(tmp_path), "idmap_backup").key_name() == "idmap_backup.prod"
    assert make_uploader(Cfgs(tmp_path, alias="dev"), "idmap_backup").key_name() == "idmap_backup.dev"
    assert make_uploader(Cfgs(tmp_path, alias=None), "idmap_backup").key_name() == "idmap_backup"


def test_a_backup_restores_on_another_machine_with_the_key_it_names(tmp_path, s3, keys):
    cfgs, backup = signed_backup(tmp_path, s3)
    # dev: its own key, and production's copied in beside it
    prod_key = (keys / "idmap_backup.prod.key").read_text().strip()
    (keys / "idmap_backup.prod.key").unlink()
    copy_key(keys, "idmap_backup.dev", "cd" * 32)
    dev = Cfgs(tmp_path, alias="dev")
    with pytest.raises(RuntimeError, match="no signing key .*idmap_backup.prod.key"):
        IdmapBackupUploader.verify_backup(dev, backup, backup.entries[0])
    copy_key(keys, "idmap_backup.prod", prod_key)
    assert IdmapBackupUploader.verify_backup(dev, backup, backup.entries[0]) == "idmap_backup.prod"


def test_a_signed_backup_whose_key_is_lost_restores_only_when_told_with_its_files_checked(
        tmp_path, s3, keys, caplog):
    cfgs, backup = signed_backup(tmp_path, s3)
    (keys / "idmap_backup.prod.key").unlink()
    with pytest.raises(RuntimeError, match="no signing key .*--allow-unsigned takes it"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0])
    assert IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0],
                                             allow_unsigned=True) is None
    assert "who signed it is not checked; going on, as --allow-unsigned says" in caplog.text
    # the files are still checked against the signature
    (Path(backup.directory) / "idmap.idmap.copy.gz").write_text("other rows\n")
    with pytest.raises(RuntimeError, match="idmap.idmap.copy.gz is not the file that was signed"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0], allow_unsigned=True)


def test_a_lost_key_does_not_let_through_a_key_not_accepted_or_a_malformed_signature(
        tmp_path, s3, keys):
    cfgs, backup = signed_backup(tmp_path, s3)
    (keys / "idmap_backup.prod.key").unlink()
    sig = Path(backup.directory) / "signature.json"
    good = sig.read_text()
    sig.write_text(good.replace('"key": "idmap_backup.prod"', '"key": "other.prod"'))
    with pytest.raises(RuntimeError, match="signed with the key 'other.prod'"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0], allow_unsigned=True)
    data = json.loads(good)
    data["hmac"] = "not hex"
    sig.write_text(json.dumps(data))
    with pytest.raises(RuntimeError, match="is not a signature"):
        IdmapBackupUploader.verify_backup(cfgs, backup, backup.entries[0], allow_unsigned=True)


@pytest.mark.parametrize("signer, keys_, aliased, ok", [
    ("idmap_backup", {"idmap_backup"}, False, True),
    ("idmap_backup.prod", {"idmap_backup"}, False, False),
    ("idmap_backup.prod", {"idmap_backup"}, True, True),
    ("idmap_backup.prod.x", {"idmap_backup"}, True, False),
    ("idmap_backup.", {"idmap_backup"}, True, False),
    ("idmap_backupx.prod", {"idmap_backup"}, True, False),
    ("other.prod", {"idmap_backup"}, True, False),
])
def test_which_key_names_a_check_accepts(signer, keys_, aliased, ok):
    from lux_pipeline.process.base.uploader import UploadSignature
    assert UploadSignature.accepts(signer, keys_, aliased) is ok
