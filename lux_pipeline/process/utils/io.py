"""Small file helpers: the tables of file names that the loader and the
sniffer both read (a name either places it the same way), which names a
set of include and exclude globs wants (`wanted`), files opened through
their compression (`open_compressed`, `open_maybe_compressed`), files
written whole or not at all (`Replacing`, `write_json`, `write_lines`;
`read_json` reads one back) or for their owner
alone (`write_private`), counts and checksums of files that are
there, and a file's last lines (`last_lines`, for a failed run's error)."""

import bz2
import fnmatch
import gzip
import hashlib
import io
import json
import os
import zlib

COUNT_LINES_BELOW = 100_000_000


# --- file names --------------------------------------------------------------

# a compressed file's suffix and its compression; ".tgz" is a gzipped tar
COMPRESSION_SUFFIXES = {".tgz": "gz", ".gz": "gz", ".bz2": "bz2", ".z": "z"}
# names of JSON: the loader's json step reads a member or a file found in a
# container with one of these, or none (after the compression suffix)
JSON_EXTENSIONS = (".json", ".jsonl", ".ndjson", ".jsonc", ".jsonld")
# one complete object on one line is a record or a one-line JSON Lines file;
# these names say which
LINES_EXTENSIONS = (".jsonl", ".ndjson")

# what an operating system leaves in a directory or archive, never records,
# beside the names that start with a dot (._<name> AppleDouble files,
# Finder's .DS_Store, rsync's .~tmp~ working directory while a transfer is
# under way): macOS's __MACOSX/ tree, Windows' Thumbs.db and desktop.ini
OS_METADATA_DIRS = ("__MACOSX",)
OS_METADATA_FILES = ("Thumbs.db", "desktop.ini")


def strip_compression(name, ignore_case=True):
    """``(name, compression)``: the name without its compression suffix,
    and the compression (``"gz"``, ``"bz2"``, ``"z"``; None for none). A
    ``.tgz`` becomes ``.tar``. The name keeps its case."""
    name = str(name)
    test = name.lower() if ignore_case else name
    for suffix, comp in COMPRESSION_SUFFIXES.items():
        if test.endswith(suffix) and len(test) > len(suffix):
            base = name[: -len(suffix)]
            return (base + ".tar" if suffix == ".tgz" else base), comp
    return name, None


def is_ignored_name(name):
    """Whether a file or member name is never a record: any part of it
    starts with a dot, or is an operating system's metadata. ``./`` and
    ``../`` in a path do not count."""
    parts = [p for p in str(name).replace("\\", "/").split("/") if p and p not in (".", "..")]
    if not parts:
        return False
    return (any(p.startswith(".") for p in parts)
            or any(p in OS_METADATA_DIRS for p in parts[:-1])
            or parts[-1] in OS_METADATA_DIRS or parts[-1] in OS_METADATA_FILES)


def compression_of(name):
    """The compression a file's name says (`strip_compression`): ``"gz"``,
    ``"bz2"``, ``"z"`` or None."""
    return strip_compression(os.fspath(name))[1]


def matches_any(rel, globs):
    """Whether a glob matches `rel` (a path with ``/``) or its last part,
    case and all on every platform (`fnmatch.fnmatchcase`)."""
    name = rel.rsplit("/", 1)[-1]
    return any(fnmatch.fnmatchcase(name, g) or fnmatch.fnmatchcase(rel, g) for g in globs)


def wanted(rel, include=None, exclude=None):
    """Whether `rel` is wanted by `include` globs (every name when there are
    none) and not `exclude`d (`matches_any`): which files an upload sends
    and an S3 download copies."""
    if include and not matches_any(rel, include):
        return False
    return not matches_any(rel, exclude or [])


# --- opening and counting -------------------------------------------------------


def open_compressed(path, comp, mode="rb", **text):
    """`path` (a file name or a binary file object) opened to read through
    its compression `comp` (``"gz"``, ``"bz2"``, ``"z"``, None for none).
    `mode` is ``"rb"`` or ``"rt"``; `text` is what ``open`` takes for text
    (``encoding``, ``errors``, ``newline``). A ``z`` file is one zlib
    stream, inflated whole."""
    if comp == "gz":
        return gzip.open(path, mode, **text)
    if comp == "bz2":
        return bz2.open(path, mode, **text)
    if comp == "z":
        if hasattr(path, "read"):
            raw = path.read()
        else:
            with open(path, "rb") as fh:
                raw = fh.read()
        out = io.BytesIO(zlib.decompress(raw))
        return io.TextIOWrapper(out, **text) if "t" in mode else out
    if comp is not None:
        raise ValueError(f"cannot read {comp!r} compression; one of gz, bz2, z")
    if hasattr(path, "read"):
        return path
    return open(path, mode, **text)


def open_maybe_compressed(path, mode="rb", **text):
    """`path` opened through the compression its name says
    (`compression_of`, `open_compressed`)."""
    return open_compressed(path, compression_of(path), mode, **text)


def count_file_lines(path, comp):
    """The lines in the file at `path`, read whole through `comp`
    (`open_compressed`)."""
    n = 0
    with open_compressed(path, comp) as fh:
        for _ in fh:
            n += 1
    return n


def size_text(n):
    """`n` bytes as GB from 1e9, else MB."""
    n = float(n or 0)
    return f"{n / 1e9:.1f}GB" if n >= 1e9 else f"{n / 1e6:.0f}MB"


def count_lines(fh, limit=COUNT_LINES_BELOW):
    """Count the lines in an open file and seek back to the start.

    Returns -1 when the file cannot be seeked (a stream), is a compressed
    wrapper (whose seek to the end would read it all) or is at least
    ``limit`` bytes, in which case counting would cost as much as reading
    it. A caller then reports progress without a total.
    """
    if isinstance(fh, (gzip.GzipFile, bz2.BZ2File)):
        return -1
    try:
        length = fh.seek(0, os.SEEK_END)
        fh.seek(0)
    except (OSError, AttributeError, ValueError):
        return -1
    if length >= limit:
        return -1
    lines = sum(1 for _ in fh)
    fh.seek(0)
    return lines


# The gzip level of a backup's files (storage/postgres/base, storage/portable).
# The build machine is bound by random reads, not CPU or sequential writes,
# so the fast level: the backup of a data cache is dominated by the size of
# the table either way.
BACKUP_GZIP_LEVEL = 1


def md5_file(path, algorithm="md5"):
    """The MD5 (or another `algorithm` of hashlib's) of the file at
    `path`, in hex, read a megabyte at a time."""
    h = hashlib.new(algorithm)
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def sha256_file(path):
    """The SHA-256 of the file at `path`, in hex (`md5_file`)."""
    return md5_file(path, "sha256")


# --- writing ----------------------------------------------------------------


class Replacing:
    """A file written whole or not at all: `path` is written as
    ``<path>.<pid>.tmp`` (two processes never share one), renamed onto
    `path` by `commit` and removed by `discard`, so a reader of `path` sees
    the last whole file, never half of one. As a context manager it is the
    open file, committed when the block ends and discarded if it raises.

    `mode` is ``"w"`` (text, UTF-8) or ``"wb"``; `gz` writes it gzipped at
    `compresslevel`. With `mode` None nothing is opened, and the caller
    writes the file at `tmp` itself (a copy, a profile's ``dump_stats``).
    `tmp` names the file written in place of the usual (a download's
    ``.part``)."""

    def __init__(self, path, mode="w", gz=False, compresslevel=9, encoding="utf-8", tmp=None):
        self.path = os.fspath(path)
        self.tmp = os.fspath(tmp) if tmp is not None else f"{self.path}.{os.getpid()}.tmp"
        self.fh = None
        if mode is None:
            return
        binary = "b" in mode
        if gz:
            self.fh = gzip.open(self.tmp, mode if binary or "t" in mode else mode + "t",
                                compresslevel=compresslevel,
                                encoding=None if binary else encoding)
        else:
            self.fh = open(self.tmp, mode, encoding=None if binary else encoding)

    def write(self, data):
        return self.fh.write(data)

    def close(self):
        if self.fh is not None and not self.fh.closed:
            self.fh.close()

    def commit(self):
        """Close the file and rename it onto `path`."""
        try:
            self.close()
            os.replace(self.tmp, self.path)
        except BaseException:
            self.discard()
            raise

    def discard(self):
        """Close the file and remove it: `path` is as it was."""
        try:
            self.close()
        finally:
            try:
                os.remove(self.tmp)
            except FileNotFoundError:
                pass

    def __enter__(self):
        return self.fh if self.fh is not None else self

    def __exit__(self, kind, *exc):
        if kind is None:
            self.commit()
        else:
            self.discard()
        return False


def write_json(path, data, dumps=json.dumps, newline=False, **dumps_args):
    """`data` as ``dumps(data, **dumps_args)`` at `path`, whole or not at all
    (`Replacing`), ending in a newline when `newline`. The text is made
    before the file is opened: data that cannot be written leaves `path`
    as it was."""
    text = dumps(data, **dumps_args)
    with Replacing(path) as fh:
        fh.write(text + "\n" if newline else text)


def write_lines(path, lines):
    """`lines` at `path`, a newline after each, its directory made, whole or
    not at all (`Replacing`)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with Replacing(path) as fh:
        for line in lines:
            fh.write(line + "\n")


def read_json(path):
    with open(path) as fh:
        return json.load(fh)


def lux_home_file(name):
    """``~/.lux/<name>``: a person's own settings and secrets (the ``.env``,
    Google's token, the Wikidata bot's password), never in a data directory
    that is copied and backed up."""
    return os.path.join(os.path.expanduser("~"), ".lux", name)


def write_private(path, text, mode=0o600):
    """Write `text` to `path`, readable by its owner alone (`mode`): a new
    file is created so, an existing one is made so before anything is
    written to it. Written in place, not renamed onto `path`: a symbolic
    link there (``.env`` to ``~/.lux/default.env``) stays one. UTF-8,
    whatever the locale (python-dotenv reads a .env so)."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.fchmod(fd, mode)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(text)


def check_private(path):
    """RuntimeError, with the ``chmod`` to run, when the file at `path`
    (one holding a secret: a key, a token, a password) can be read or
    written by anyone but its owner; `write_private` writes such a file.
    FileNotFoundError when there is none."""
    if os.stat(path).st_mode & 0o077:
        raise RuntimeError(f"{path} can be read by others: chmod 600 {path}")


def last_lines(path, n=1, limit=4096):
    """The last `n` non-empty lines of a file (from its last `limit`
    bytes), for a failed run's error; ``[]`` when there are none."""
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - limit))
            lines = [l.strip() for l in fh.read().decode("utf-8", "replace").splitlines() if l.strip()]
    except OSError:
        return []
    return lines[-n:]


def last_line(path, limit=4096):
    """The last non-empty line of a file, or None."""
    lines = last_lines(path, 1, limit)
    return lines[-1] if lines else None
