"""HTTP: asking a URL (`HttpClient`), and one URL streamed to one file
(`HttpTransfer`).

The client
----------

`HttpClient` is how the pipeline asks anything of a web server, so that who
it says it is (`USER_AGENT`: some hosts, Zenodo among them, refuse a client
that names none), how long it waits, whether it checks certificates and how
it asks again are decided in one place. ``get`` and ``post`` are one
request with those settings; `retrying` asks again, waiting longer each
time. A client made with ``session=True`` keeps its connections open
between requests, for one that asks the same server many times; without
it each request is its own, as a download's is. `sparql.SparqlClient` and
the Wikidata API's client are HTTP clients.

The transfer
------------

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
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

from lux_pipeline.process.network.base import PART, Transfer
from lux_pipeline.process.utils.io import Replacing

logger = logging.getLogger("lux_pipeline")

# who we say we are
USER_AGENT = "lux-pipeline/0.1 (+https://github.com/project-lux/data-pipeline)"

# what a request raises that may well be answered if asked again: it could
# not connect, or the answer did not come in time
TRANSIENT = (requests.Timeout, requests.ConnectionError)


class HttpClient:
    """Requests with one set of settings: `headers` beside the
    ``User-Agent`` (`user_agent`), `timeout` (seconds, or ``(connect,
    read)``), `verify` (whether certificates are checked), and for
    `retrying`, `attempts` in all with `pause` seconds before the second,
    doubling (or `pause` a sequence: the seconds before each attempt after
    the first, its last repeated). A setting left out is the class's. With `session`, one
    `requests.Session` carries every request."""

    user_agent = USER_AGENT
    timeout = (10, 60)
    attempts = 3
    pause = 10

    def __init__(self, timeout=None, verify=True, headers=None, user_agent=None, session=False,
                 attempts=None, pause=None):
        self.timeout = self.timeout if timeout is None else timeout
        self.verify = verify
        self.headers = {"User-Agent": user_agent or self.user_agent, **(headers or {})}
        self.attempts = self.attempts if attempts is None else attempts
        self.pause = self.pause if pause is None else pause
        self.session = None
        if session:
            self.session = requests.Session()
            self.session.headers.update(self.headers)

    def request(self, method, url, headers=None, timeout=None, **kw):
        """One ``get`` or ``post`` of `url`: the response, whatever its
        status. `headers` are added to the client's and `timeout` replaces
        it, for this request; the rest goes to `requests` as it is."""
        if self.session is None:
            kw["headers"] = {**self.headers, **(headers or {})}
        elif headers:
            kw["headers"] = headers
        kw.setdefault("verify", self.verify)
        return getattr(self.session or requests, method)(
            url, timeout=self.timeout if timeout is None else timeout, **kw)

    def get(self, url, **kw):
        return self.request("get", url, **kw)

    def post(self, url, **kw):
        return self.request("post", url, **kw)

    def retrying(self, ask, what, errors=(requests.RequestException,), wait_for=None):
        """``ask()``'s answer. When it raises one of `errors` it is asked
        again, `attempts` times in all, after `pause` seconds doubling each
        time, or the next of a sequence of pauses (or the seconds ``wait_for(error)`` gives, when more: a
        server's ``Retry-After``); the last error is raised. `what` names
        what is being asked in the warning."""
        for attempt in range(1, self.attempts + 1):
            try:
                return ask()
            except errors as e:
                if attempt == self.attempts:
                    raise
                if isinstance(self.pause, (tuple, list)):
                    wait = self.pause[min(attempt, len(self.pause)) - 1]
                else:
                    wait = self.pause * 2 ** (attempt - 1)
                if wait_for is not None:
                    wait = max(wait, wait_for(e) or 0)
                logger.warning(f"{what}: {e}; asking again in {wait}s "
                               f"({attempt} of {self.attempts})")
                time.sleep(wait)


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
    """One URL streamed to one file, asked through `client` (an
    `HttpClient`: its timeout, certificates and headers), `chunk_size`
    bytes at a time; `connections` how many to fetch a big file over."""

    # a smaller file comes over one connection
    SPLIT_OVER = 256 * 1024 * 1024
    PIECE = 128 * 1024 * 1024
    # tries at a piece that get nothing more of it, and the seconds between
    ATTEMPTS = 5
    PAUSE = 5

    def __init__(self, client=None, chunk_size=64 * 1024, connections=1):
        self.client = client or HttpClient()
        self.connections = connections
        self.chunk_size = chunk_size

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
            with Replacing(path, mode=None, tmp=part):
                self.download_split(url, part, whole, progress, label)
            progress(completed=whole["size"])
            logger.info(f"Finished downloading {label} ({whole['size']:,} bytes, over "
                        f"{self.connections} connections)")
            return 1, whole["size"]
        written = 0
        with Replacing(path, mode=None, tmp=part):
            with self.client.get(url, stream=True) as response:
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
        progress(completed=written)
        unpacked = f", {size:,} decompressed" if unpack else ""
        logger.info(f"Finished downloading {label} ({written:,} bytes{unpacked})")
        return 1, written

    def ask_range(self, url, first, last, version=None):
        """The response to a request for bytes `first` to `last` of `url`;
        with `version`, only of that version of the file."""
        headers = {"Accept-Encoding": "identity", "Range": f"bytes={first}-{last}"}
        if version:
            headers["If-Range"] = version
        return self.client.get(url, stream=True, headers=headers)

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
