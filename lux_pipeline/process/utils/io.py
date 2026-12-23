"""Small file helpers shared by the components that read and write files."""

import gzip
import hashlib
import os

import ujson as json

COUNT_LINES_BELOW = 100_000_000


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


def write_lines(path, lines):
    """`lines` at `path`, a newline after each, written whole and then
    renamed into place."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w") as fh:
        for line in lines:
            fh.write(line + "\n")
    os.replace(tmp, path)


def write_json(path, data):
    """`data` as JSON at `path`, written whole and then renamed into place."""
    write_lines(path, [json.dumps(data, indent=1, escape_forward_slashes=False)])


def read_json(path):
    with open(path) as fh:
        return json.load(fh)
