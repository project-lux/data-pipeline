"""Fetching a source's files from Amazon S3, for `BaseDownloader`: a bucket
prefix is copied, or brought up to date, into the source's ``dumps_dir``,
as ``aws s3 sync`` would, and the transfer is reported to the progress bar
like an HTTP download. Inside AWS this keeps the transfer in the region
(and free), where the same files over public HTTPS are not.

A source names what to copy in its ``s3`` key: one entry or a list, each
an ``s3://`` URL or an object::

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

``source``
    ``s3://bucket/prefix/``: every object under the prefix, keeping the
    key's path below it; or ``s3://bucket/key``, one object.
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
    credentials are used (an instance role, ``~/.aws``, the environment),
    and a machine with none asks unsigned.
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
``<name>.part`` and renamed into place when complete, so a loader never
reads a file that is still arriving.

Needs boto3 (``pip install -e '.[s3]'``), imported only when an ``s3``
entry is fetched.
"""

import fnmatch
import logging
import os
import threading
from pathlib import Path

logger = logging.getLogger("lux_pipeline")

SPEC_KEYS = {"source", "path", "include", "exclude", "delete", "unsigned", "region", "type"}
PART = ".part"


def s3_specs(config):
    """The source's ``s3`` entries as dicts with an ``s3://`` ``source``;
    a bad entry raises ValueError naming the source."""
    raw = config.get("s3")
    if not raw:
        return []
    name = config.get("name", "")
    out = []
    for item in raw if isinstance(raw, list) else [raw]:
        if isinstance(item, str):
            item = {"source": item}
        if not isinstance(item, dict) or not item.get("source"):
            raise ValueError(f"{name}: each s3 entry needs a source")
        unknown = set(item) - SPEC_KEYS
        if unknown:
            raise ValueError(f"{name}: unknown s3 keys {sorted(unknown)}")
        bucket, _ = split_source(item["source"], name)
        if not bucket:
            raise ValueError(f"{name}: s3 source {item['source']!r} names no bucket")
        for key in ("include", "exclude"):
            value = item.get(key, [])
            if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
                raise ValueError(f"{name}: s3 {key} should be a list of strings")
        out.append(item)
    return out


def split_source(source, name=""):
    """``(bucket, prefix)`` of an ``s3://bucket/prefix`` URL."""
    if not isinstance(source, str) or not source.startswith("s3://"):
        raise ValueError(f"{name}: s3 source {source!r} is not an s3:// URL")
    bucket, _, prefix = source[len("s3://"):].partition("/")
    return bucket, prefix


def wanted(rel, spec):
    """Whether the file at `rel` (its path below the prefix) is copied:
    `include` and `exclude` globs match its name or that path."""
    name = rel.rsplit("/", 1)[-1]

    def matches(globs):
        return any(fnmatch.fnmatchcase(name, g) or fnmatch.fnmatchcase(rel, g) for g in globs)

    includes = spec.get("include") or []
    if includes and not matches(includes):
        return False
    return not matches(spec.get("exclude") or [])


def make_client(spec):
    """A boto3 S3 client for `spec`: unsigned when it says so, or when
    there are no credentials on this machine."""
    try:
        import boto3
        from botocore import UNSIGNED
        from botocore.config import Config as BotoConfig
    except ImportError as e:
        raise RuntimeError(f"boto3 is not installed ({e}); pip install -e '.[s3]'") from e
    session = boto3.session.Session()
    unsigned = bool(spec.get("unsigned"))
    if not unsigned and session.get_credentials() is None:
        logger.info(f"no AWS credentials here: asking {spec['source']} unsigned")
        unsigned = True
    cfg = BotoConfig(signature_version=UNSIGNED) if unsigned else None
    return session.client("s3", region_name=spec.get("region"), config=cfg)


def listing(client, source):
    """``[(rel, key, size, mtime)]`` of the objects `source` names, by
    `rel`: a key's path below the prefix (one object: its name)."""
    bucket, prefix = split_source(source)
    objects = _list(client, bucket, prefix)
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
        out.append((rel, o["Key"], o["Size"], o["LastModified"].timestamp()))
    return sorted(out)


def _list(client, bucket, prefix):
    found = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        found.extend(page.get("Contents") or [])
    return found


def up_to_date(path, size, mtime):
    """Whether the file at `path` is the object: same size, and the same
    modification time to the second."""
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return False
    return st.st_size == size and int(st.st_mtime) == int(mtime)


def plan(client, spec, dest, overwrite=True):
    """``(fetch, all)``: the objects to fetch now, and every object the
    globs take, each ``(rel, key, size, mtime)``."""
    objects = [o for o in listing(client, spec["source"]) if wanted(o[0], spec)]
    fetch = []
    for rel, key, size, mtime in objects:
        path = os.path.join(dest, rel)
        if os.path.exists(path) and (not overwrite or up_to_date(path, size, mtime)):
            continue
        fetch.append((rel, key, size, mtime))
    return fetch, objects


def delete_missing(spec, dest, objects, label):
    """Remove the files under `dest` the globs take that the prefix no
    longer has; returns how many."""
    keep = {rel for rel, *_ in objects}
    gone = 0
    for root, _, names in os.walk(dest):
        for n in names:
            path = os.path.join(root, n)
            rel = os.path.relpath(path, dest).replace(os.sep, "/")
            if rel.endswith(PART) or rel in keep or not wanted(rel, spec):
                continue
            os.remove(path)
            gone += 1
            logger.info(f"{label}: deleted {rel}, no longer in {spec['source']}")
    return gone


def transfer(spec, dest, progress, label, overwrite=True, client=None):
    """Bring `dest` up to date with the entry's objects, reporting to
    `progress`; returns ``(files, bytes)`` fetched. A file is written to
    ``<name>.part`` and renamed into place when complete; a failure removes
    the part."""
    client = client or make_client(spec)
    bucket, _ = split_source(spec["source"])
    Path(dest).mkdir(parents=True, exist_ok=True)
    fetch, objects = plan(client, spec, dest, overwrite)
    if spec.get("delete"):
        delete_missing(spec, dest, objects, label)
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
        try:
            client.download_file(bucket, key, part, Callback=advance)
            got = os.path.getsize(part)
            if got != size:
                raise IOError(f"{label}: short download of {key}, {got:,} of {size:,} bytes")
            os.utime(part, (mtime, mtime))
            os.replace(part, path)
        except BaseException:
            try:
                os.remove(part)
            except FileNotFoundError:
                pass
            raise
        done += size
    logger.info(f"Finished s3 copy of {label}: {len(fetch):,} file(s), {done:,} bytes")
    return len(fetch), done
