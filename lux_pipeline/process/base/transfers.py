"""Transfers: moving files over one protocol.

A downloader (`lux_pipeline.process.base.downloader`) decides *which*
files a source needs, and an uploader *which* files go where (an idmap
backup, export files, distribution stores, each to its own place); a
transfer is *how* one of them moves, and knows nothing of sources or
uploads:

* `HttpTransfer`: one URL streamed to one file (``remoteDumpFile``,
  ``input_files``);
* `RsyncTransfer`: a directory or files from an rsync mirror (a source's
  ``rsync`` key);
* `S3Transfer`: a bucket prefix or one object, as ``aws s3 sync`` copies
  it (a source's ``s3`` key).

Every transfer's ``download`` brings its destination up to date, reports
to a progress callable as an HTTP download does (``progress(total=,
completed=, advance=, description=)``), and returns ``(files, bytes)``
fetched. Nothing a loader could read is left half written: a file arrives
under a temporary name and is renamed into place when complete.

A transfer that can write gives ``upload`` beside ``download``: S3 so far
(`transfer_for` picks one for a destination URL), for an uploader to hand
its files to.

The entry transfers (`ENTRY_TRANSFERS`) are named by a source key
(`Transfer.key`): `Transfer.specs` reads and checks a source's entries
there, one entry or a list, each a source string or an object.

HTTP
----

The body is streamed to ``<path>.part``. An entry may carry a
``checksum`` (``"md5:<hex>"`` or ``"sha256:<hex>"``; a bare hex is MD5),
verified over the stream before the rename; a short body or a mismatch
raises after removing the part. An entry's ``"decompress": "bz2"`` or
``"gz"`` writes the body decompressed as it arrives (`Decompressor`;
several concatenated streams, as pbzip2 and pigz write, are read in
turn), so ``path`` names the file as it will be read, with no compressed
copy beside it: a SQLite database is read in place, never streamed (the
wof source's ``latest_wof.db``). The checksum and the progress bar are
of the bytes as sent; a body that ends inside a stream raises.

With ``connections`` over 1 (a source's ``download_connections``) a big
file is fetched over that many at once, a piece at a time by byte range,
where the server allows it: one that limits each connection's speed is
then that much faster. A piece that fails is asked for again from where it
stopped. A server without byte ranges, a file with a checksum or to be
decompressed (both read it in order), or one under `HttpTransfer.SPLIT_OVER`
comes over one. Ask no more connections of a server than it allows
(Wikimedia: 3), or it may refuse us altogether.

rsync
-----

A mirror that serves its dumps over rsync (Wikimedia's, many others) is
copied, or brought up to date::

    "rsync": {
        "source": "rsync://mirror.example.org/dumps/commonswiki/latest/",
        "path": "commonswiki",
        "include": ["*-pages-articles*.xml*.bz2"],
        "exclude": [],
        "options": ["--bwlimit=20m"],
        "delete": false,
        "type": "records"
    }

``source``
    Anything rsync accepts: ``rsync://host/module/path``,
    ``host::module/path``, ``user@host:path`` (over ssh, which must not
    need a password) or a local path. As with rsync itself, a directory
    ending in ``/`` copies its contents, without it the directory itself.
``path``
    Where the files go, relative to the source's ``dumps_dir`` (default:
    the ``dumps_dir`` itself), as an ``input_files`` path is.
``include`` / ``exclude``
    rsync patterns. With ``include``, only the files matching one are
    copied, in any subdirectory (empty directories are pruned).
``options``
    Further rsync arguments, as a list.
``delete``
    Delete files under ``path`` that the source no longer has (default
    false).
``type``
    The ``lux download --type`` the entry belongs to (default
    ``records``).

Every transfer is ``-rtL --partial --delay-updates``: times are kept, so
a second run only fetches what changed; symbolic links are followed, so a
mirror's ``latest/`` directory of links into a dated one arrives as the
files themselves; an interrupted file is resumed; and new files stay in
rsync's ``.~tmp~`` directory until the whole transfer is done, so a
loader never reads a file that is still arriving.
``lux download --no-overwrite`` adds ``--ignore-existing``.

The bar's total is the size of what a dry run (``--dry-run
--out-format``) says will be sent, and it advances with rsync's
``--progress`` lines. Only options that rsync 2.6.9 and openrsync (macOS)
understand are used; ``--info=progress2`` is newer.

S3
--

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
    credentials are used (an instance role, ``~/.aws``, the environment;
    the machine setting ``LUX_AWS_PROFILE`` names a profile of ``~/.aws``
    instead), and a machine with none asks unsigned.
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

import bz2
import fnmatch
import hashlib
import logging
import os
import re
import subprocess
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

logger = logging.getLogger("lux_pipeline")

# a file still arriving (HTTP, S3)
PART = ".part"


class Transfer:
    """One protocol. `key` is the source key naming its entries (None: the
    downloader builds its downloads itself, as for HTTP); `spec_keys` the
    keys an entry may have, `list_keys` those that are lists of strings."""

    key = None
    spec_keys = frozenset()
    list_keys = ()

    @classmethod
    def specs(cls, config):
        """The source's entries under `key` as dicts with a ``source``; a
        bad entry raises ValueError naming the source."""
        raw = config.get(cls.key) if cls.key else None
        if not raw:
            return []
        name = config.get("name", "")
        out = []
        for item in raw if isinstance(raw, list) else [raw]:
            if isinstance(item, str):
                item = {"source": item}
            if not isinstance(item, dict) or not item.get("source"):
                raise ValueError(f"{name}: each {cls.key} entry needs a source")
            unknown = set(item) - cls.spec_keys
            if unknown:
                raise ValueError(f"{name}: unknown {cls.key} keys {sorted(unknown)}")
            cls.check_spec(item, name)
            for key in cls.list_keys:
                value = item.get(key, [])
                if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
                    raise ValueError(f"{name}: {cls.key} {key} should be a list of strings")
            out.append(item)
        return out

    @classmethod
    def check_spec(cls, item, name):
        """Raise ValueError when entry `item` of source `name` cannot be
        used; nothing more to check by default."""

    def download(self, *args, **kw):
        """Bring the destination up to date; ``(files, bytes)`` fetched."""
        raise NotImplementedError

    def upload(self, *args, **kw):
        """Copy local files to the destination; ``(files, bytes)`` sent.
        Only a transfer that can write has one (`transfer_for`)."""
        raise NotImplementedError(f"{type(self).__name__} cannot upload")

    @classmethod
    def for_configs(cls, cfgs):
        """The transfer as this machine's settings (`cfgs`, a `Config` or
        None) have it: a plain one here; S3's takes the AWS profile."""
        return cls()


# --- HTTP --------------------------------------------------------------------------------------

DECOMPRESS = ("bz2", "gz")


class Decompressor:
    """Decompress a stream of one compression (`DECOMPRESS`) chunk by
    chunk: `feed(chunk)` returns the bytes it makes, `finish()` raises
    IOError when the data ended inside a stream. A stream's end may be
    followed by another stream, read in turn."""

    def __init__(self, kind):
        if kind not in DECOMPRESS:
            raise ValueError(f"cannot decompress {kind!r}; one of {', '.join(DECOMPRESS)}")
        self.kind = kind
        self.current = None

    def new(self):
        if self.kind == "bz2":
            return bz2.BZ2Decompressor()
        return zlib.decompressobj(16 + zlib.MAX_WBITS)

    def feed(self, data):
        out = []
        while data:
            if self.current is None:
                self.current = self.new()
            out.append(self.current.decompress(data))
            if not self.current.eof:
                break
            data = self.current.unused_data
            self.current = None
        return b"".join(out)

    def finish(self):
        if self.current is not None:
            raise IOError(f"the {self.kind} data ended inside a stream")


class HttpTransfer(Transfer):
    """One URL streamed to one file. `timeout`, `chunk_size`, `verify`
    (TLS certificates) and `headers` are the requests settings;
    `connections` how many to fetch a big file over."""

    # a smaller file comes over one connection
    SPLIT_OVER = 256 * 1024 * 1024
    PIECE = 128 * 1024 * 1024
    # tries at a piece that get nothing more of it, and the seconds between
    ATTEMPTS = 5
    PAUSE = 5

    def __init__(self, timeout=(10, 60), chunk_size=64 * 1024, verify=True, headers=None,
                 connections=1):
        self.connections = connections
        self.timeout = timeout
        self.chunk_size = chunk_size
        self.verify = verify
        self.headers = headers or {}

    @staticmethod
    def parse_checksum(value):
        """``(algorithm, hex)`` from ``"md5:abc..."``, ``"sha256:..."`` or a
        bare hex (MD5); ``None`` for an empty or unknown value."""
        if not value or not isinstance(value, str):
            return None
        algo, _, digest = value.partition(":")
        if not digest:
            algo, digest = "md5", algo
        algo = algo.lower()
        if algo not in hashlib.algorithms_available:
            logger.warning(f"Unknown checksum algorithm {algo!r}; not verifying")
            return None
        return algo, digest.strip().lower()

    def download(self, url, path, progress, label, overwrite=True, checksum=None, decompress=None):
        """Stream `url` to `path`: ``(1, bytes)`` (the bytes received)
        when the file was written, ``(0, 0)`` when an existing file was
        kept because `overwrite` is false. `decompress` (``bz2``, ``gz``)
        writes the body decompressed. Raises on any HTTP or transfer error,
        a `checksum` mismatch or a stream cut short, after removing the
        partial file."""
        checksum = self.parse_checksum(checksum)
        hasher = hashlib.new(checksum[0]) if checksum else None
        unpack = Decompressor(decompress) if decompress else None

        if not overwrite and os.path.exists(path):
            logger.info(f"{label}: exists, not overwriting")
            progress(description=f"{label} (kept)")
            return 0, 0

        Path(path).parent.mkdir(parents=True, exist_ok=True)
        part = path + PART
        whole = None
        if self.connections > 1 and hasher is None and unpack is None:
            whole = self.byte_ranges(url)
        if whole and whole["size"] > self.SPLIT_OVER:
            try:
                self.download_split(url, part, whole, progress, label)
            except BaseException:
                Path(part).unlink(missing_ok=True)
                raise
            os.replace(part, path)
            progress(completed=whole["size"])
            logger.info(f"Finished downloading {label} ({whole['size']:,} bytes, over "
                        f"{self.connections} connections)")
            return 1, whole["size"]
        written = 0
        try:
            with requests.get(url, stream=True, timeout=self.timeout, verify=self.verify,
                              headers=self.headers) as response:
                response.raise_for_status()
                total = int(response.headers.get("content-length") or 0)
                if total:
                    progress(total=total, completed=0, description=label)
                else:
                    progress(description=label)
                with open(part, "wb") as fh:
                    for chunk in response.iter_content(chunk_size=self.chunk_size):
                        if chunk:
                            fh.write(unpack.feed(chunk) if unpack else chunk)
                            written += len(chunk)
                            if hasher is not None:
                                hasher.update(chunk)
                            progress(advance=len(chunk))
                    if unpack:
                        unpack.finish()
                    size = fh.tell()
            if total and written != total:
                raise IOError(f"{label}: short download, {written:,} of {total:,} bytes")
            if hasher is not None and hasher.hexdigest() != checksum[1]:
                raise IOError(f"{label}: {checksum[0]} checksum mismatch, got {hasher.hexdigest()} "
                              f"expected {checksum[1]}")
        except BaseException:
            try:
                os.remove(part)
            except FileNotFoundError:
                pass
            raise
        os.replace(part, path)
        progress(completed=written)
        unpacked = f", {size:,} decompressed" if unpack else ""
        logger.info(f"Finished downloading {label} ({written:,} bytes{unpacked})")
        return 1, written

    def ask_range(self, url, first, last, version=None):
        """The response to a request for bytes `first` to `last` of `url`;
        with `version`, only of that version of the file."""
        headers = {**self.headers, "Accept-Encoding": "identity", "Range": f"bytes={first}-{last}"}
        if version:
            headers["If-Range"] = version
        return requests.get(url, stream=True, timeout=self.timeout, verify=self.verify,
                            headers=headers)

    def byte_ranges(self, url):
        """``{size, version}`` of the file at `url` when its server gives
        parts of it, else None. The version is what tells a file from the
        one that replaces it: its ETag, or when it was last modified. With
        neither, parts of two files could be mixed: None."""
        with self.ask_range(url, 0, 0) as resp:
            size = resp.headers.get("Content-Range", "").rpartition("/")[2]
            if resp.status_code != 206 or not size.isdigit():
                return None
            etag = resp.headers.get("ETag", "")
            # a weak ETag cannot vouch for a byte range
            version = etag if etag.startswith('"') else resp.headers.get("Last-Modified")
            return {"size": int(size), "version": version} if version else None

    def download_split(self, url, part, whole, progress, label):
        """Fetch `url` (`byte_ranges`' `whole`) into the file `part`, its
        pieces shared out over the connections."""
        size = whole["size"]
        progress(total=size, completed=0, description=label)
        lock, stop = threading.Lock(), threading.Event()

        def fetch(first):
            at, end, failed = first, min(first + self.PIECE, size), 0
            while at < end and not stop.is_set():
                before = at
                try:
                    with (self.ask_range(url, at, end - 1, whole["version"]) as resp,
                          open(part, "r+b") as fh):
                        fh.seek(at)
                        resp.raise_for_status()
                        if resp.status_code != 206:
                            stop.set()
                            raise RuntimeError(f"{label}: the file at {url} was replaced while "
                                               f"it was being downloaded; download it again")
                        for chunk in resp.iter_content(chunk_size=self.chunk_size):
                            if at + len(chunk) > end:
                                stop.set()
                                raise RuntimeError(f"{label}: more bytes than were asked for")
                            fh.write(chunk)
                            at += len(chunk)
                            with lock:
                                progress(advance=len(chunk))
                            if stop.is_set():
                                return
                    why = "the connection closed early"
                except requests.RequestException as e:
                    why = f"{type(e).__name__}: {e}"
                if at >= end:
                    return
                failed = 1 if at > before else failed + 1
                if failed >= self.ATTEMPTS:
                    stop.set()
                    raise IOError(f"{label}: {why}, at byte {at:,} of {size:,}")
                logger.warning(f"{label}: {why}, at byte {at:,}; asking again")
                stop.wait(self.PAUSE * failed)

        with open(part, "wb") as fh:
            fh.truncate(size)
        with ThreadPoolExecutor(self.connections) as pool:
            pieces = [pool.submit(fetch, first) for first in range(0, size, self.PIECE)]
            try:
                for piece in pieces:
                    piece.result()
            except BaseException:
                # an interrupt too: leaving the pool waits for its threads
                stop.set()
                pool.shutdown(cancel_futures=True)
                raise


# --- rsync -------------------------------------------------------------------------------------

# a progress line: bytes so far in this file (digits, maybe grouped), percent
_RSYNC_PROGRESS = re.compile(r"^\s*(\d[\d,.']*)\s+(\d{1,3})%")
# the end of a file: "(xfr#3, to-chk=4/9)" (rsync 3) or "(xfer#3, ...)"
_RSYNC_DONE = re.compile(r"\(xfe?r#\d+")
_RSYNC_PLANNED = re.compile(r"^(\d+) (.+)$")


class RsyncProgress:
    """Turns rsync ``--progress`` output into bar steps: `feed` takes one
    line (rsync ends progress updates with ``\\r``) and returns the bytes
    to advance by. File names (the ``--out-format`` lines) go to
    `on_name`; finished files are counted in ``files``."""

    def __init__(self, on_name=None):
        self.on_name = on_name
        self.current = 0
        self.files = 0
        self.bytes = 0

    def feed(self, line):
        m = _RSYNC_PROGRESS.match(line)
        if m is None:
            name = line.strip()
            if name and not name.endswith("/"):
                self.current = 0
                if self.on_name is not None:
                    self.on_name(name)
            return 0
        done = int(re.sub(r"\D", "", m.group(1)))
        if done < self.current:
            # a new file whose name line has not been seen
            self.current = 0
        step = done - self.current
        self.current = done
        self.bytes += step
        if _RSYNC_DONE.search(line):
            self.files += 1
            self.current = 0
        return step


def lines(stream, size=65536):
    """The lines of a binary stream, split at ``\\n`` or ``\\r``, decoded."""
    buf = b""
    while True:
        chunk = stream.read1(size) if hasattr(stream, "read1") else stream.read(size)
        if not chunk:
            break
        buf += chunk
        parts = re.split(rb"[\r\n]", buf)
        buf = parts.pop()
        for p in parts:
            if p:
                yield p.decode("utf-8", "replace")
    if buf:
        yield buf.decode("utf-8", "replace")


class RsyncTransfer(Transfer):
    """A source's ``rsync`` entry, run by the `binary` rsync."""

    key = "rsync"
    spec_keys = frozenset({"source", "path", "include", "exclude", "options", "delete", "type"})
    list_keys = ("include", "exclude", "options")

    BINARY = "rsync"
    BASE_OPTIONS = ("-rtL", "--partial", "--delay-updates")
    # rsync's own working directory under the destination (--delay-updates)
    TEMP_DIR = ".~tmp~"
    # exit 24: some source files vanished during the transfer; the rest arrived
    VANISHED = 24

    def __init__(self, binary=BINARY):
        self.binary = binary

    def command(self, spec, dest, overwrite=True, dry_run=False):
        """The rsync command line for `spec` into the directory `dest`."""
        cmd = [self.binary, *self.BASE_OPTIONS]
        if dry_run:
            cmd += ["--dry-run", "--out-format=%l %n"]
        else:
            cmd += ["--progress", "--out-format=%n"]
        if not overwrite:
            cmd.append("--ignore-existing")
        if spec.get("delete"):
            cmd.append("--delete")
        includes = spec.get("include") or []
        if includes:
            cmd += ["--include=*/", *(f"--include={p}" for p in includes)]
        cmd += [f"--exclude={p}" for p in spec.get("exclude") or []]
        if includes:
            cmd += ["--exclude=*", "--prune-empty-dirs"]
        cmd += list(spec.get("options") or [])
        cmd += [spec["source"], dest.rstrip("/") + "/"]
        return cmd

    @staticmethod
    def _run(cmd, **kw):
        try:
            return subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                  errors="replace", **kw)
        except FileNotFoundError:
            raise RuntimeError(f"{cmd[0]} is not installed (or not on the PATH)")

    def check(self, result, label, cmd):
        """Raise for a failed rsync; exit 24 (files vanished) is a warning."""
        if result.returncode == 0:
            return
        tail = " | ".join((result.stderr or "").strip().splitlines()[-5:])
        if result.returncode == self.VANISHED:
            logger.warning(f"{label}: some source files vanished during the transfer: {tail}")
            return
        raise RuntimeError(f"{label}: rsync exited {result.returncode}: {tail or ' '.join(cmd)}")

    def plan(self, spec, dest, overwrite=True, label=""):
        """``[(name, size)]``: the files a transfer would send now."""
        cmd = self.command(spec, dest, overwrite, dry_run=True)
        result = self._run(cmd)
        self.check(result, label, cmd)
        files = []
        for line in result.stdout.splitlines():
            m = _RSYNC_PLANNED.match(line)
            if m and not m.group(2).endswith("/"):
                files.append((m.group(2), int(m.group(1))))
        return files

    def download(self, spec, dest, progress, label, overwrite=True):
        """Run the transfer into the directory `dest`, reporting to
        `progress`; returns ``(files, bytes)`` sent. Raises on failure, and
        stops rsync when interrupted."""
        Path(dest).mkdir(parents=True, exist_ok=True)
        planned = self.plan(spec, dest, overwrite, label)
        total = sum(size for _, size in planned)
        if not planned and not spec.get("delete"):
            logger.info(f"{label}: up to date with {spec['source']}")
            progress(description=f"{label} (up to date)")
            return 0, 0
        logger.info(f"{label}: {len(planned):,} file(s), {total:,} bytes to fetch from {spec['source']}")
        if total:
            progress(total=total, completed=0, description=label)
        else:
            progress(description=label)

        cmd = self.command(spec, dest, overwrite)
        reader = RsyncProgress(on_name=lambda name: progress(description=f"{label}: {name}"))
        errors = []
        try:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE)
        except FileNotFoundError:
            raise RuntimeError(f"{self.binary} is not installed (or not on the PATH)")
        drain = threading.Thread(target=lambda: errors.extend(lines(proc.stderr)), daemon=True)
        drain.start()
        try:
            for line in lines(proc.stdout):
                step = reader.feed(line)
                if step:
                    progress(advance=step)
            proc.wait()
        except BaseException:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
            raise
        finally:
            drain.join(timeout=5)
        self.check(subprocess.CompletedProcess(cmd, proc.returncode, "", "\n".join(errors)), label, cmd)
        logger.info(f"Finished rsync of {label}: {reader.files:,} file(s), {reader.bytes:,} bytes")
        return reader.files, reader.bytes


# --- S3 ----------------------------------------------------------------------------------------

class S3Transfer(Transfer):
    """A source's ``s3`` entry, through `client` (a boto3 S3 client; made
    for the entry by `make_client` when not given)."""

    key = "s3"
    spec_keys = frozenset({"source", "path", "include", "exclude", "delete", "unsigned", "region",
                           "type"})
    list_keys = ("include", "exclude")

    def __init__(self, client=None, profile=None):
        self.client = client
        # the AWS profile the credentials come from (LUX_AWS_PROFILE); None:
        # boto3's own chain (AWS_* variables, AWS_PROFILE or [default] in
        # ~/.aws, the instance role)
        self.profile = profile or None

    @classmethod
    def for_configs(cls, cfgs):
        return cls(profile=getattr(cfgs, "aws_profile", None))

    @classmethod
    def check_spec(cls, item, name):
        bucket, _ = cls.split_source(item["source"], name)
        if not bucket:
            raise ValueError(f"{name}: s3 source {item['source']!r} names no bucket")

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
        name = rel.rsplit("/", 1)[-1]

        def matches(globs):
            return any(fnmatch.fnmatchcase(name, g) or fnmatch.fnmatchcase(rel, g) for g in globs)

        includes = spec.get("include") or []
        if includes and not matches(includes):
            return False
        return not matches(spec.get("exclude") or [])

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
        Writing logs where the credentials came from (botocore's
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
            logger.info(f"writing to {spec['source']} with AWS credentials from "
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
        `rel`: a key's path below the prefix (one object: its name)."""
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
        client = self.client or self.make_client(spec, profile=self.profile)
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


# the object `S3Transfer.check_writable` puts below a prefix
WRITE_CHECK = ".lux-write-check"


def error_code(e):
    """The AWS error code of a botocore ``ClientError`` (``AccessDenied``,
    ``NoSuchBucket``, ``NoSuchKey``, ...), else None."""
    response = getattr(e, "response", None)
    if isinstance(response, dict):
        return (response.get("Error") or {}).get("Code")
    return None


def transfer_for(dest, cfgs=None):
    """The transfer that can upload to the URL `dest`, as this machine's
    settings (`cfgs`) have it (`Transfer.for_configs`); ValueError for one
    no transfer can write to (only ``s3://`` so far)."""
    if isinstance(dest, str) and dest.startswith("s3://"):
        return S3Transfer.for_configs(cfgs)
    raise ValueError(f"cannot upload to {dest!r}: only s3:// destinations are supported")


# the transfers a source names entries for, in the order the downloader lists them
ENTRY_TRANSFERS = (RsyncTransfer, S3Transfer)
