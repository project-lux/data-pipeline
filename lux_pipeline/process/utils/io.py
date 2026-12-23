"""Small file helpers: the tables of file names that the loader and the
sniffer both read (a name either places it the same way), files written
whole or not at all (`Replacing`, `write_json`) or for their owner alone
(`write_private`), and counts and checksums of files that are there."""

import gzip
import hashlib
import json
import os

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


def size_text(n):
    """`n` bytes as GB from 1e9, else MB."""
    n = float(n or 0)
    return f"{n / 1e9:.1f}GB" if n >= 1e9 else f"{n / 1e6:.0f}MB"


def count_lines(fh, limit=COUNT_LINES_BELOW):
    """Count the lines in an open file and seek back to the start.

    Returns -1 when the file cannot be seeked (a stream or a compressed
    wrapper) or is at least ``limit`` bytes, in which case counting would
    cost as much as reading it. A caller then reports progress without a
    total.
    """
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


def count_gzip_lines(path):
    """Lines in a gzipped file, all of it read."""
    n = 0
    with gzip.open(path, "rb") as fh:
        for _ in fh:
            n += 1
    return n


def md5_file(path):
    """The MD5 of the file at `path`, in hex, read a megabyte at a time."""
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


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


def write_private(path, text, mode=0o600):
    """Write `text` to `path`, readable by its owner alone (`mode`): a new
    file is created so, an existing one is made so before anything is
    written to it. Written in place, not renamed onto `path`: a symbolic
    link there (``.env`` to ``~/.lux/default.env``) stays one."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.fchmod(fd, mode)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w") as fh:
        fh.write(text)
