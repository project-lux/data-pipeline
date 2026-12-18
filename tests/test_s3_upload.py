"""Uploads to S3 (`process/base/transfers.S3Transfer.upload`): a file or a
directory copied below a prefix, each object with a SHA-256 checksum and
its size read back, the files named ``last`` after the rest; one small
object written and read back; the write check; and credentials required
for any of it. The bucket is a fake boto3 client over a dict: no network,
no credentials."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base import transfers
from lux_pipeline.process.base.transfers import S3Transfer, transfer_for


class ClientError(Exception):
    """botocore's shape: the code in ``response["Error"]["Code"]``."""

    def __init__(self, code, op="PutObject"):
        super().__init__(f"An error occurred ({code}) when calling the {op} operation")
        self.response = {"Error": {"Code": code}}


class Body:
    def __init__(self, data):
        self.data = data

    def read(self):
        return self.data


class WritableS3:
    """`upload_file`, `put_object`, `head_object`, `get_object` over
    ``{bucket: {key: bytes}}``, in the order they were written."""

    def __init__(self, buckets=("lux-backups",), deny=False, short=None):
        self.buckets = {b: {} for b in buckets}
        self.order, self.args = [], []
        self.deny, self.short = deny, short

    def _bucket(self, bucket):
        if self.deny:
            raise ClientError("AccessDenied")
        if bucket not in self.buckets:
            raise ClientError("NoSuchBucket")
        return self.buckets[bucket]

    def upload_file(self, path, bucket, key, Callback=None, ExtraArgs=None):
        objects = self._bucket(bucket)
        data = Path(path).read_bytes()
        if self.short == key:
            data = data[:-1]
        objects[key] = data
        self.order.append(key)
        self.args.append(ExtraArgs)
        if Callback:
            Callback(len(data))

    def put_object(self, Bucket, Key, Body, ChecksumAlgorithm=None):
        self._bucket(Bucket)[Key] = Body
        self.order.append(Key)
        self.args.append({"ChecksumAlgorithm": ChecksumAlgorithm})

    def head_object(self, Bucket, Key):
        return {"ContentLength": len(self._bucket(Bucket)[Key])}

    def get_object(self, Bucket, Key):
        objects = self._bucket(Bucket)
        if Key not in objects:
            raise ClientError("NoSuchKey", "GetObject")
        return {"Body": Body(objects[Key])}


class Bar:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    def advanced(self):
        return sum(c.get("advance", 0) for c in self.calls)


def backup_dir(tmp_path):
    d = tmp_path / "2026-12-18T150000"
    (d / "idmap").mkdir(parents=True)
    (d / "idmap" / "members.copy.gz").write_bytes(b"m" * 5000)
    (d / "idmap" / "registry.copy.gz").write_bytes(b"r" * 300)
    (d / "manifest.json").write_text('{"stores": []}')
    return d


def test_a_directory_goes_up_below_the_prefix_with_the_marker_last(tmp_path):
    s3 = WritableS3()
    bar = Bar()
    files, sent = S3Transfer(s3).upload(str(backup_dir(tmp_path)),
                                        "s3://lux-backups/prod/idmap/2026-12-18T150000",
                                        bar, "idmap backup", last=("manifest.json",))
    assert (files, sent) == (3, 5000 + 300 + 14)
    assert s3.order == ["prod/idmap/2026-12-18T150000/idmap/members.copy.gz",
                        "prod/idmap/2026-12-18T150000/idmap/registry.copy.gz",
                        "prod/idmap/2026-12-18T150000/manifest.json"]
    assert all(a == {"ChecksumAlgorithm": "SHA256"} for a in s3.args)
    assert bar.calls[0]["total"] == sent and bar.advanced() == sent


def test_a_file_keeps_its_name_below_the_prefix(tmp_path):
    s3 = WritableS3()
    f = tmp_path / "token.txt"
    f.write_text("abc")
    S3Transfer(s3).upload(str(f), "s3://lux-backups/prod/", Bar(), "token")
    assert list(s3.buckets["lux-backups"]) == ["prod/token.txt"]


def test_a_short_object_raises(tmp_path):
    s3 = WritableS3(short="p/2026-12-18T150000/idmap/members.copy.gz")
    d = backup_dir(tmp_path)
    with pytest.raises(IOError, match="holds 4,999 bytes, not the 5,000"):
        S3Transfer(s3).upload(str(tmp_path), "s3://lux-backups/p", Bar(), "x")
    assert d.exists()


def test_nothing_to_upload(tmp_path):
    with pytest.raises(FileNotFoundError):
        S3Transfer(WritableS3()).upload(str(tmp_path / "missing"), "s3://lux-backups/p", Bar(), "x")
    (tmp_path / "empty").mkdir()
    with pytest.raises(FileNotFoundError, match="nothing to upload"):
        S3Transfer(WritableS3()).upload(str(tmp_path / "empty"), "s3://lux-backups/p", Bar(), "x")


def test_one_object_written_and_read_back():
    s3 = WritableS3()
    t = S3Transfer(s3)
    t.write_object("s3://lux-backups/prod/idmap/latest.json", '{"label": "x"}')
    assert t.read_object("s3://lux-backups/prod/idmap/latest.json") == b'{"label": "x"}'
    assert t.read_object("s3://lux-backups/prod/idmap/none.json") is None
    assert s3.args == [{"ChecksumAlgorithm": "SHA256"}]
    with pytest.raises(ValueError, match="names no object"):
        t.write_object("s3://lux-backups/prod/", "x")


def test_reading_raises_anything_but_a_missing_object():
    with pytest.raises(ClientError, match="AccessDenied"):
        S3Transfer(WritableS3(deny=True)).read_object("s3://lux-backups/x.json")


def test_the_write_check():
    s3 = WritableS3()
    assert S3Transfer(s3).check_writable("s3://lux-backups/prod/idmap/") is None
    assert list(s3.buckets["lux-backups"]) == ["prod/idmap/.lux-write-check"]
    why = S3Transfer(WritableS3(deny=True)).check_writable("s3://lux-backups/prod/idmap")
    assert why.startswith("cannot write to s3://lux-backups/prod/idmap: ClientError")
    assert "AccessDenied" in why
    why = S3Transfer(WritableS3()).check_writable("s3://elsewhere/prod")
    assert "NoSuchBucket" in why
    assert "is not an s3:// URL" in S3Transfer(WritableS3()).check_writable("/tmp/backups")


def test_writing_needs_credentials(monkeypatch):
    class Session:
        def __init__(self, profile_name=None):
            pass

        def get_credentials(self):
            return None

    boto3 = pytest.importorskip("boto3")
    monkeypatch.setattr(boto3.session, "Session", Session)
    with pytest.raises(RuntimeError, match="no AWS credentials on this machine"):
        S3Transfer.make_client({"source": "s3://lux-backups/p"}, writing=True)
    why = S3Transfer().check_writable("s3://lux-backups/p")
    assert "no AWS credentials" in why


def test_transfer_for():
    assert isinstance(transfer_for("s3://lux-backups/p"), S3Transfer)
    with pytest.raises(ValueError, match="only s3:// destinations"):
        transfer_for("rsync://host/module/")
    with pytest.raises(NotImplementedError, match="RsyncTransfer cannot upload"):
        transfers.RsyncTransfer().upload()


# --- LUX_AWS_PROFILE -----------------------------------------------------------------


@pytest.fixture
def aws_files(tmp_path, monkeypatch):
    """~/.aws as two files with a [default] and a [lux] profile, keys in the
    environment too, and no instance metadata to ask."""
    boto3 = pytest.importorskip("boto3")
    (tmp_path / "credentials").write_text(
        "[default]\naws_access_key_id = DEFAULTKEY\naws_secret_access_key = x\n\n"
        "[lux]\naws_access_key_id = PROFILEKEY\naws_secret_access_key = y\n")
    (tmp_path / "config").write_text("[default]\nregion = us-east-1\n")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ENVKEY")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "z")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "envtoken")
    monkeypatch.setenv("AWS_PROFILE", "default")
    return boto3


def test_the_profile_wins_over_aws_variables_in_the_environment(aws_files, caplog):
    from lux_pipeline.process.base.transfers import S3Transfer
    caplog.set_level("INFO", logger="lux_pipeline")
    client = S3Transfer.make_client({"source": "s3://b/x/"}, writing=True, profile="lux")
    creds = client._request_signer._credentials
    assert creds.access_key == "PROFILEKEY" and creds.token is None
    assert "AWS credentials from shared-credentials-file (LUX_AWS_PROFILE lux)" in caplog.text
    # without it, boto3's chain: the environment's keys
    client = S3Transfer.make_client({"source": "s3://b/x/"}, writing=True)
    assert client._request_signer._credentials.access_key == "ENVKEY"
    assert "AWS credentials from env" in caplog.text


def test_a_profile_that_is_not_there(aws_files):
    from lux_pipeline.process.base.transfers import S3Transfer
    with pytest.raises(RuntimeError, match="LUX_AWS_PROFILE is 'nope'.*no such profile"):
        S3Transfer.make_client({"source": "s3://b/x/"}, writing=True, profile="nope")


def test_the_transfers_take_the_profile_from_the_machine_settings(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from lux_pipeline.process.base import transfers
    from lux_pipeline.process.base.transfers import (HttpTransfer, RsyncTransfer, S3Transfer,
                                                     transfer_for)
    cfgs = SimpleNamespace(aws_profile="lux")
    assert transfer_for("s3://b/x/", cfgs).profile == "lux"
    assert transfer_for("s3://b/x/").profile is None
    assert S3Transfer.for_configs(SimpleNamespace()).profile is None
    assert isinstance(RsyncTransfer.for_configs(cfgs), RsyncTransfer)
    seen = []
    monkeypatch.setattr(S3Transfer, "make_client",
                        staticmethod(lambda spec, writing=False, profile=None:
                                     seen.append((writing, profile)) or WritableS3()))
    transfer_for("s3://lux-backups/x/", cfgs).write_object("s3://lux-backups/x/o", "body")
    assert seen == [(True, "lux")]


def test_a_downloader_s3_entry_uses_the_profile(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from lux_pipeline.process.base.downloader import BaseDownloader
    from lux_pipeline.process.base.transfers import S3Transfer
    used = []

    def download(self, spec, dest, progress, label, overwrite=True):
        used.append(self.profile)
        return 0, 0

    monkeypatch.setattr(S3Transfer, "download", download)
    cfgs = SimpleNamespace(dumps_dir=str(tmp_path), aws_profile="lux")
    dl = BaseDownloader({"name": "src", "all_configs": cfgs, "s3": "s3://b/prefix/"})
    for u in dl.get_urls():
        dl.process(u)
    assert used == ["lux"]


def test_aws_profile_is_a_machine_setting(monkeypatch, tmp_path):
    from lux_pipeline.config import Config, ENV_SETTINGS
    from test_config_records import todays_layout
    assert ENV_SETTINGS["LUX_AWS_PROFILE"] == "aws_profile"
    monkeypatch.setenv("LUX_AWS_PROFILE", "lux-backup")
    assert Config(basepath=todays_layout(tmp_path)).aws_profile == "lux-backup"
