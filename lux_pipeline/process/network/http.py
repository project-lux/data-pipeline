"""HTTP: one URL streamed to one file (`HttpTransfer`).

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
"""

import bz2
import hashlib
import logging
import os
import threading
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

from lux_pipeline.process.network.base import PART, Transfer

logger = logging.getLogger("lux_pipeline")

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
