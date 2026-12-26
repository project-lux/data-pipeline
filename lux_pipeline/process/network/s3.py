"""S3: a bucket prefix or one object, down or up (`S3Transfer`).

A bucket prefix is copied, or brought up to date, as ``aws s3 sync``
would. Inside AWS this keeps the transfer in the region (and free), where
the same files over public HTTPS are not::

    "s3": {
        "source": "s3://yale-lux-data/sources/aat/",
        "path": "",
        "include": ["export_aat_datacache_*.jsonl.gz"],
        "exclude": [],
        "delete": false,
        "unsigned": false,
        "region": "us-east-1",
        "type": "export"
    }

With ``"source": "s3://lux-prod/yul-ils-????-??-??/"`` and ``"delete":
true`` a monthly export, a new prefix each time, replaces the last one's
files (``????-??-??``, not ``*``: the bucket has ``yul-ils-2026-04-06-nt/``
beside ``yul-ils-2026-04-06/``).

``source``
    ``s3://bucket/prefix/``: every object under the prefix, keeping the
    key's path below it; or ``s3://bucket/key``, one object. A glob
    (``*``, ``?``, ``[...]``) in the prefix's last directory
    (``s3://lux-prod/yul-ils-????-??-??/``) is the newest of a set of dated
    prefixes: the bucket's prefixes there that
    match, the one that sorts last (ISO dates sort as text) whose files
    have settled (below). Which was taken is logged, and kept in the
    download's ``run.json`` (``chosen``).
``skipPrefixes``
    With a pattern: names (or globs) of prefixes never taken, though they
    match (``["yul-ils-2026-10-05"]``, an export with records LUX does not
    want): the newest of the rest is.
``settleMinutes``
    With a pattern: a prefix whose newest file is younger than this is
    still arriving, and the one before it is taken (default 60).
``maxShrink``
    With a pattern: the prefix taken is refused when it has fewer files the
    globs take than this share below the one before it (default 0.5): an
    export cut short, which ``delete`` would put in place of a whole one.
``path``
    Where the files go, relative to the source's ``dumps_dir`` (default:
    the ``dumps_dir`` itself), as an ``input_files`` path is.
``include`` / ``exclude``
    Globs (`fnmatch`) on a file's name or its path below the prefix. With
    ``include``, only the files matching one are copied; a file matching
    an ``exclude`` is not.
``delete``
    Delete files under ``path`` that the prefix no longer has and the
    globs would have copied (default false).
``unsigned``
    Ask without credentials (a public bucket). Without it the usual AWS
    credentials are used (an instance role, ``~/.aws``, the environment;
    the machine setting ``LUX_AWS_PROFILE`` names a profile of ``~/.aws``
    instead), and a machine with none asks unsigned.
``profile``
    The profile of ``~/.aws`` whose credentials read this bucket (the YUL
    exports: ``ils``), in place of the machine's own (``LUX_AWS_PROFILE``
    or boto3's chain); every machine that downloads the source needs it.
``region``
    The bucket's region, when the default one cannot reach it.
``type``
    The ``lux download --type`` the entry belongs to (default
    ``records``).

A file is fetched when the local copy is missing or differs in size or
modification time from the object (the object's time is given to the
file, as ``aws s3 sync`` does, so a second run, or a directory that
``aws s3 sync`` filled, only fetches what changed). ``lux download
--no-overwrite`` keeps every file already there. Each file is written to
``<name>.part`` and renamed into place when complete.

Uploading
~~~~~~~~~

`S3Transfer.upload` copies a file or a directory to ``s3://bucket/prefix/``
with the machine's own AWS credentials (never unsigned; the configuration
names only the place, never a key): boto3's chain (``AWS_*`` variables,
``AWS_PROFILE`` or ``[default]`` in ``~/.aws``, the instance role), or
the profile the machine setting ``LUX_AWS_PROFILE`` names
(`Transfer.for_configs`), so it does not depend on the shell. Every object is sent with a SHA-256
checksum, which S3 checks as it arrives (and which a bucket with Object
Lock requires), and its size read back after. Files named in ``last`` go
after the rest, so a marker written last (a backup's ``manifest.json``)
is only there once everything before it is. Nothing is deleted: a
bucket's versioning and lifecycle rules decide what is kept.
`check_writable` puts one small object (``.lux-write-check`` under the
prefix), so it needs only the permission an upload does;
`write_object` / `read_object` put and get one small object (a pointer to
the latest backup).

Needs boto3 (``pip install -e '.[s3]'``), imported only when an ``s3``
entry is fetched or an upload made.
"""

import logging
import os
import threading
import time
from pathlib import Path

from lux_pipeline.process.network.base import PART, Transfer
from lux_pipeline.process.utils.io import Replacing, matches_any, wanted

logger = logging.getLogger("lux_pipeline")


class S3Transfer(Transfer):
    """A source's ``s3`` entry, through `client` (a boto3 S3 client; made
    for the entry by `make_client` when not given)."""

    key = "s3"
    spec_keys = frozenset({"source", "path", "include", "exclude", "delete", "unsigned", "region",
                           "type", "settleMinutes", "maxShrink", "profile", "skipPrefixes"})
    list_keys = ("include", "exclude", "skipPrefixes")
    SETTLE_MINUTES = 60
    MAX_SHRINK = 0.5

    def __init__(self, client=None, profile=None):
        self.client = client
        # the AWS profile the credentials come from (LUX_AWS_PROFILE); None:
        # boto3's own chain (AWS_* variables, AWS_PROFILE or [default] in
        # ~/.aws, the instance role)
        self.profile = profile or None
        # the source the last download copied, when its entry named a pattern
        self.chosen = None

    @classmethod
    def for_configs(cls, cfgs):
        return cls(profile=getattr(cfgs, "aws_profile", None))

    @classmethod
    def check_spec(cls, item, name):
        bucket, prefix = cls.split_source(item["source"], name)
        if not bucket:
            raise ValueError(f"{name}: s3 source {item['source']!r} names no bucket")
        if is_glob(bucket) or is_glob(prefix.rstrip("/").rpartition("/")[0]):
            raise ValueError(f"{name}: s3 source {item['source']!r}: a pattern goes only in "
                             f"the prefix's last directory")
        if is_glob(prefix) and not prefix.endswith("/"):
            raise ValueError(f"{name}: s3 source {item['source']!r}: a pattern names "
                             f"directories, so ends /")
        profile = item.get("profile")
        if profile is not None and not (isinstance(profile, str) and profile):
            raise ValueError(f"{name}: s3 profile should be the name of a profile in ~/.aws, "
                             f"not {profile!r}")
        settle, shrink = item.get("settleMinutes"), item.get("maxShrink")
        if settle is not None and (isinstance(settle, bool) or not isinstance(settle, int)
                                   or settle < 0):
            raise ValueError(f"{name}: s3 settleMinutes should be a whole number of minutes, "
                             f"not {settle!r}")
        if shrink is not None and (isinstance(shrink, bool) or not isinstance(shrink, (int, float))
                                   or not 0 <= shrink <= 1):
            raise ValueError(f"{name}: s3 maxShrink should be a share, 0 to 1, not {shrink!r}")

    @classmethod
    def pattern(cls, source):
        """``(bucket, parent prefix, glob)`` when `source` names the newest
        of a set of prefixes (a glob in its last directory), else None."""
        bucket, prefix = cls.split_source(source)
        if not is_glob(prefix):
            return None
        parent, _, glob = prefix.rstrip("/").rpartition("/")
        return bucket, (parent + "/") if parent else "", glob

    @staticmethod
    def directories(client, bucket, parent):
        """The names of the prefixes directly below `parent`."""
        out = []
        for page in client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix=parent, Delimiter="/"):
            for p in page.get("CommonPrefixes") or []:
                out.append(p["Prefix"][len(parent):].rstrip("/"))
        return out

    def choose(self, client, spec, label, now=None):
        """The ``s3://`` source of the newest prefix `spec`'s pattern
        matches that has files the globs take, all older than
        ``settleMinutes``; RuntimeError when there is none, or when it has
        fewer than ``maxShrink`` allows below the one before it."""
        bucket, parent, glob = self.pattern(spec["source"])
        names = self.newest_first(self.directories(client, bucket, parent), glob)
        if not names:
            raise RuntimeError(f"{label}: no prefix in s3://{bucket}/{parent} matches {glob}")
        skip = spec.get("skipPrefixes") or []
        skipped = [n for n in names if matches_any(n, skip)]
        if skipped:
            logger.info(f"{label}: passed over (skipPrefixes): {', '.join(skipped)}")
            names = [n for n in names if n not in skipped]
        settle = spec.get("settleMinutes")
        settle = (self.SETTLE_MINUTES if settle is None else settle) * 60
        now = time.time() if now is None else now
        counted = []                # (source, files the globs take) of each with any
        for name in names:
            source = f"s3://{bucket}/{parent}{name}/"
            objects = [o for o in self.listing(client, source) if self.wanted(o[0], spec)]
            if not objects:
                # an older one looked at only for the shrink check: not news
                logger.log(logging.DEBUG if counted else logging.INFO,
                           f"{label}: {source} has no file the entry takes, passed over")
                continue
            if not counted and now - max(o[3] for o in objects) < settle:
                logger.warning(f"{label}: {source} has files from the last {settle // 60} "
                               f"minutes, still arriving: the one before it is taken")
                continue
            counted.append((source, len(objects)))
            if len(counted) == 2:
                break
        if not counted:
            raise RuntimeError(f"{label}: no prefix matching {spec['source']} has settled files "
                               f"the entry takes" + (" but those skipPrefixes names" if skipped
                                                      else ""))
        (source, n), before = counted[0], counted[1:]
        shrink = spec.get("maxShrink")
        shrink = self.MAX_SHRINK if shrink is None else shrink
        if before and n < (1 - shrink) * before[0][1]:
            raise RuntimeError(f"{label}: {source} has {n:,} files, and {before[0][0]} "
                               f"{before[0][1]:,}: more than maxShrink ({shrink:.0%}) fewer, "
                               f"so an export cut short; nothing copied")
        logger.info(f"{label}: copying {source}, the newest of {len(names)} matching "
                    f"{spec['source']}")
        return source

    @staticmethod
    def split_source(source, name=""):
        """``(bucket, prefix)`` of an ``s3://bucket/prefix`` URL."""
        if not isinstance(source, str) or not source.startswith("s3://"):
            raise ValueError(f"{name}: s3 source {source!r} is not an s3:// URL")
        bucket, _, prefix = source[len("s3://"):].partition("/")
        return bucket, prefix

    @staticmethod
    def wanted(rel, spec):
        """Whether the file at `rel` (its path below the prefix) is copied:
        `include` and `exclude` globs match its name or that path."""
        return wanted(rel, spec.get("include"), spec.get("exclude"))

    @staticmethod
    def make_client(spec, writing=False, profile=None):
        """A boto3 S3 client for `spec`: unsigned when it says so, or when
        there are no credentials on this machine. `writing` needs
        credentials: without any it raises, never asks unsigned. With
        `profile` (``LUX_AWS_PROFILE``) the credentials are that profile's
        in ``~/.aws``, even when ``AWS_ACCESS_KEY_ID`` / ``AWS_SECRET_ACCESS_KEY``
        / ``AWS_SESSION_TOKEN`` or ``AWS_PROFILE`` are in the environment
        (botocore leaves its environment provider out of the chain for a
        profile named explicitly); a profile it does not have raises.
        It logs where the credentials for writing came from (botocore's
        ``method``: ``env``, ``shared-credentials-file``, ``iam-role``,
        ...)."""
        try:
            import boto3
            from botocore import UNSIGNED
            from botocore.config import Config as BotoConfig
        except ImportError as e:
            raise RuntimeError(f"boto3 is not installed ({e}); pip install -e '.[s3]'") from e
        try:
            session = boto3.session.Session(profile_name=profile or None)
        except Exception as e:
            if type(e).__name__ == "ProfileNotFound":
                raise RuntimeError(f"LUX_AWS_PROFILE is {profile!r}, and ~/.aws/config and "
                                   f"~/.aws/credentials have no such profile") from e
            raise
        if writing:
            creds = session.get_credentials()
            if creds is None:
                where = (f"profile {profile!r} gives none" if profile
                         else "an instance role, ~/.aws, AWS_* variables or LUX_AWS_PROFILE")
                raise RuntimeError(f"no AWS credentials on this machine, so nothing can be "
                                   f"written to {spec['source']} ({where})")
            logger.info(f"{spec['source']}: AWS credentials from "
                        f"{getattr(creds, 'method', None) or 'an unknown source'}"
                        + (f" (LUX_AWS_PROFILE {profile})" if profile else ""))
            return session.client("s3", region_name=spec.get("region"))
        unsigned = bool(spec.get("unsigned"))
        if not unsigned and session.get_credentials() is None:
            logger.info(f"no AWS credentials here: asking {spec['source']} unsigned")
            unsigned = True
        cfg = BotoConfig(signature_version=UNSIGNED) if unsigned else None
        return session.client("s3", region_name=spec.get("region"), config=cfg)

    @classmethod
    def listing(cls, client, source):
        """``[(rel, key, size, mtime)]`` of the objects `source` names, by
        `rel`: a key's path below the prefix (one object: its name).
        ValueError for a key whose `rel` could name a file outside the
        directory it is copied to (`Transfer.path_problem`)."""
        bucket, prefix = cls.split_source(source)
        objects = cls._list(client, bucket, prefix)
        exact = [o for o in objects if o["Key"] == prefix]
        if exact and not prefix.endswith("/"):
            # one object: named by its own name
            objects = exact
            base = (prefix.rsplit("/", 1)[0] + "/") if "/" in prefix else ""
        else:
            base = prefix if not prefix or prefix.endswith("/") else prefix + "/"
            objects = [o for o in objects if o["Key"].startswith(base)]
        out = []
        for o in objects:
            rel = o["Key"][len(base):]
            if not rel or rel.endswith("/"):
                continue
            problem = cls.path_problem(rel)
            if problem:
                # raised, not skipped: a prefix holding such a key has been tampered with
                raise ValueError(f"{source}: the key {o['Key']!r} below {base!r} would be "
                                 f"written outside the download's directory ({problem}): "
                                 f"nothing is copied")
            out.append((rel, o["Key"], o["Size"], o["LastModified"].timestamp()))
        return sorted(out)

    @staticmethod
    def _list(client, bucket, prefix):
        found = []
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            found.extend(page.get("Contents") or [])
        return found

    @staticmethod
    def up_to_date(path, size, mtime):
        """Whether the file at `path` is the object: same size, and the same
        modification time to the second."""
        try:
            st = os.stat(path)
        except FileNotFoundError:
            return False
        return st.st_size == size and int(st.st_mtime) == int(mtime)

    def plan(self, client, spec, dest, overwrite=True):
        """``(fetch, all)``: the objects to fetch now, and every object the
        globs take, each ``(rel, key, size, mtime)``."""
        objects = [o for o in self.listing(client, spec["source"]) if self.wanted(o[0], spec)]
        fetch = []
        for rel, key, size, mtime in objects:
            path = os.path.join(dest, rel)
            if os.path.exists(path) and (not overwrite or self.up_to_date(path, size, mtime)):
                continue
            fetch.append((rel, key, size, mtime))
        return fetch, objects

    def delete_missing(self, spec, dest, objects, label):
        """Remove the files under `dest` the globs take that the prefix no
        longer has; returns how many."""
        keep = {rel for rel, *_ in objects}
        gone = 0
        for root, _, names in os.walk(dest):
            for n in names:
                path = os.path.join(root, n)
                rel = os.path.relpath(path, dest).replace(os.sep, "/")
                if rel.endswith(PART) or rel in keep or not self.wanted(rel, spec):
                    continue
                os.remove(path)
                gone += 1
                logger.info(f"{label}: deleted {rel}, no longer in {spec['source']}")
        return gone

    def download(self, spec, dest, progress, label, overwrite=True):
        """Bring the directory `dest` up to date with the entry's objects,
        reporting to `progress`; returns ``(files, bytes)`` fetched. A file
        is written to ``<name>.part`` and renamed into place when complete;
        a failure removes the part."""
        client = self.client or self.make_client(spec, profile=spec.get("profile") or self.profile)
        self.chosen = None
        if self.pattern(spec["source"]):
            self.chosen = self.choose(client, spec, label)
            spec = {**spec, "source": self.chosen}
        bucket, _ = self.split_source(spec["source"])
        Path(dest).mkdir(parents=True, exist_ok=True)
        fetch, objects = self.plan(client, spec, dest, overwrite)
        if spec.get("delete"):
            self.delete_missing(spec, dest, objects, label)
        if not objects:
            logger.warning(f"{label}: {spec['source']} has no object the entry takes")
        total = sum(size for _, _, size, _ in fetch)
        if not fetch:
            logger.info(f"{label}: up to date with {spec['source']}")
            progress(description=f"{label} (up to date)")
            return 0, 0
        logger.info(f"{label}: {len(fetch):,} file(s), {total:,} bytes to fetch from {spec['source']}")
        progress(total=total, completed=0, description=label)
        # boto3 reports from its transfer threads
        lock = threading.Lock()

        def advance(n):
            with lock:
                progress(advance=n)

        done = 0
        for rel, key, size, mtime in fetch:
            path = os.path.join(dest, rel)
            part = path + PART
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            progress(description=f"{label}: {rel}")
            with Replacing(path, mode=None, tmp=part):
                client.download_file(bucket, key, part, Callback=advance)
                got = os.path.getsize(part)
                if got != size:
                    raise IOError(f"{label}: short download of {key}, {got:,} of {size:,} bytes")
                os.utime(part, (mtime, mtime))
            done += size
        logger.info(f"Finished s3 copy of {label}: {len(fetch):,} file(s), {done:,} bytes")
        return len(fetch), done

    # --- writing -------------------------------------------------------------------------

    def _writer(self, url, region=None):
        return self.client or self.make_client({"source": url, "region": region}, writing=True,
                                               profile=self.profile)

    @staticmethod
    def object_key(prefix, rel):
        """The key of `rel` below `prefix` (one ``/`` between)."""
        return f"{prefix.rstrip('/')}/{rel}" if prefix else rel

    @staticmethod
    def local_files(src):
        """``[(rel, path)]`` of the file `src`, or every file below the
        directory `src` (`rel` with ``/``), sorted."""
        if os.path.isfile(src):
            return [(os.path.basename(src), src)]
        if not os.path.isdir(src):
            raise FileNotFoundError(f"nothing to upload at {src}")
        out = []
        for root, _, names in os.walk(src):
            for n in names:
                path = os.path.join(root, n)
                out.append((os.path.relpath(path, src).replace(os.sep, "/"), path))
        return sorted(out)

    def upload(self, src, dest, progress, label, last=(), region=None):
        """Copy the file or directory `src` to `dest`, ``s3://bucket/prefix``
        (a file keeps its name below it; a directory its paths), reporting
        to `progress`; returns ``(files, bytes)`` sent. The files whose
        name or path is in `last` go after the others. Each object is sent
        with a SHA-256 checksum S3 verifies, and its size read back; a
        mismatch raises. Nothing already in the bucket is removed."""
        client = self._writer(dest, region)
        bucket, prefix = self.split_source(dest)
        files = self.local_files(src)
        if not files:
            raise FileNotFoundError(f"{label}: nothing to upload in {src}")
        late = [f for f in files if f[0] in last or f[0].rsplit("/", 1)[-1] in last]
        files = [f for f in files if f not in late] + late
        sizes = {path: os.path.getsize(path) for _, path in files}
        total = sum(sizes.values())
        logger.info(f"{label}: {len(files):,} file(s), {total:,} bytes to {dest}")
        progress(total=total, completed=0, description=label)
        lock = threading.Lock()

        def advance(n):
            with lock:
                progress(advance=n)

        sent = 0
        for rel, path in files:
            key = self.object_key(prefix, rel)
            progress(description=f"{label}: {rel}")
            client.upload_file(path, bucket, key, Callback=advance,
                               ExtraArgs={"ChecksumAlgorithm": "SHA256"})
            got = client.head_object(Bucket=bucket, Key=key)["ContentLength"]
            if got != sizes[path]:
                raise IOError(f"{label}: s3://{bucket}/{key} holds {got:,} bytes, "
                              f"not the {sizes[path]:,} of {path}")
            sent += sizes[path]
        logger.info(f"Finished s3 upload of {label}: {len(files):,} file(s), {sent:,} bytes "
                    f"to {dest}")
        return len(files), sent

    def write_object(self, url, body, region=None):
        """Put `body` (bytes or text) as the one object `url` names."""
        client = self._writer(url, region)
        bucket, key = self.split_source(url)
        if not key or key.endswith("/"):
            raise ValueError(f"{url} names no object")
        if isinstance(body, str):
            body = body.encode("utf-8")
        client.put_object(Bucket=bucket, Key=key, Body=body, ChecksumAlgorithm="SHA256")

    def read_object(self, url, region=None):
        """The bytes of the object `url` names, or None when there is none."""
        client = self._writer(url, region)
        bucket, key = self.split_source(url)
        try:
            return client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except Exception as e:
            if error_code(e) in ("NoSuchKey", "404", "NotFound"):
                return None
            raise

    def check_writable(self, dest, region=None):
        """None when this machine can write below `dest` (``s3://bucket/
        prefix``), else why not: one small object, ``.lux-write-check``, is
        put there (and left: deleting needs a permission uploading does
        not)."""
        try:
            bucket, prefix = self.split_source(dest)
            if not bucket:
                return f"{dest} names no bucket"
            self.write_object(f"s3://{bucket}/{self.object_key(prefix, WRITE_CHECK)}",
                              f"written by lux to check {dest} is writable\n", region=region)
        except Exception as e:
            # a botocore ClientError says its code itself (AccessDenied, ...)
            return f"cannot write to {dest}: {type(e).__name__}: {e}"
        return None


def is_glob(text):
    """Whether `text` has a glob's special characters (`fnmatch`)."""
    return any(c in text for c in "*?[")


# the object `S3Transfer.check_writable` puts below a prefix
WRITE_CHECK = ".lux-write-check"


def error_code(e):
    """The AWS error code of a botocore ``ClientError`` (``AccessDenied``,
    ``NoSuchBucket``, ``NoSuchKey``, ...), else None."""
    response = getattr(e, "response", None)
    if isinstance(response, dict):
        return (response.get("Error") or {}).get("Code")
    return None
