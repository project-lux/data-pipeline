"""The change log: what a harvest changed, for `lux update` to act on.

`lux harvest` only harvests. For every record it stores or deletes it
appends one entry to ``<data_dir>/changes/<source>.jsonl`` (`ChangeLog.record`):

    {"change": "create" | "update" | "delete", "identifier": ...,
     "uri": ..., "type": ..., "time": <the feed's change time>}

and leaves the idmap and the merged records alone. `lux update` (a later
command) consumes the log: it takes a source's file (`take`), works through
its entries (`entries`), and moves it into ``changes/done/`` when it is
finished (`done`).

Taking is a rename, not a read: a harvest may be appending while an update
runs, and the update must act on a fixed set of entries without losing the
ones written meanwhile. After `take` renames ``<source>.jsonl`` to
``<source>.<label>.jsonl``, the next append makes a fresh ``<source>.jsonl``
that the next update takes. Every append opens the file, locks it, checks
it is still the file at the path (not one just taken), writes the whole
line in one ``write`` and closes it, so workers in different processes can
append to one source's file, and `take` holds the same lock while it
renames, so no append lands in a file after it was taken. A taken file not
yet done is one an update did not finish; `taken` lists them.
"""

import fcntl
import logging
import os
import re

import ujson as json

logger = logging.getLogger("lux_pipeline")

CHANGES = ("create", "update", "delete")
NAME_PART = re.compile(r"^[A-Za-z0-9_-]+$")


def _name_part(value, what):
    if not isinstance(value, str) or not NAME_PART.match(value):
        raise ValueError(f"change log {what} must be letters, digits, '_' or '-': {value!r}")
    return value


def _count_entries(path):
    n = 0
    try:
        with open(path, "rb") as fh:
            for line in fh:
                if line.strip():
                    n += 1
    except FileNotFoundError:
        pass
    return n


class ChangeLog:
    """The change log under ``<data_dir>/changes/``; `configs` needs only
    ``data_dir``."""

    def __init__(self, configs):
        self.configs = configs
        self.directory = os.path.join(configs.data_dir, "changes")
        self.done_directory = os.path.join(self.directory, "done")

    def path(self, source):
        """Where `source`'s entries wait to be taken."""
        return os.path.join(self.directory, f"{_name_part(source, 'source')}.jsonl")

    def taken_path(self, source, label):
        return os.path.join(self.directory,
                            f"{_name_part(source, 'source')}.{_name_part(label, 'label')}.jsonl")

    def record(self, source, entry):
        """Append `entry` (a dict) as one line to `source`'s file."""
        line = (json.dumps(entry, escape_forward_slashes=False) + "\n").encode("utf-8")
        path = self.path(source)
        os.makedirs(self.directory, exist_ok=True)
        while True:
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX)
                try:
                    current = os.stat(path).st_ino
                except FileNotFoundError:
                    continue
                if current != os.fstat(fd).st_ino:
                    # taken between the open and the lock: append to the new file
                    continue
                written = os.write(fd, line)
                if written != len(line):
                    raise OSError(f"short write to {path}: {written} of {len(line)} bytes")
                return
            finally:
                os.close(fd)

    def take(self, source, label):
        """Rename `source`'s file to ``<source>.<label>.jsonl`` and return
        that path; None when there is nothing to take. A `label` already
        taken is refused (FileExistsError)."""
        path = self.path(source)
        taken = self.taken_path(source, label)
        if os.path.exists(taken) or os.path.exists(os.path.join(self.done_directory,
                                                                os.path.basename(taken))):
            raise FileExistsError(f"change log {taken} was already taken")
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            return None
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                if os.stat(path).st_ino != os.fstat(fd).st_ino:
                    # another take renamed it first; what is there now is new
                    return None
            except FileNotFoundError:
                return None
            os.rename(path, taken)
        finally:
            os.close(fd)
        if os.path.getsize(taken) == 0:
            os.remove(taken)
            return None
        return taken

    def entries(self, path):
        """The entries of a taken file, in order; blank lines skipped, a
        line that is not a JSON object logged and skipped."""
        with open(path, "rb") as fh:
            for n, line in enumerate(fh, 1):
                if not line.strip():
                    continue
                try:
                    entry = json.loads(line)
                except ValueError as e:
                    logger.error(f"{path} line {n}: not JSON ({e}), skipped")
                    continue
                if not isinstance(entry, dict):
                    logger.error(f"{path} line {n}: not a JSON object, skipped")
                    continue
                yield entry

    def done(self, path):
        """Move a taken file into ``changes/done/``; returns its new path."""
        os.makedirs(self.done_directory, exist_ok=True)
        dest = os.path.join(self.done_directory, os.path.basename(path))
        os.replace(path, dest)
        return dest

    def taken(self, source=None):
        """Taken files not yet done, oldest label first: an update that did
        not finish."""
        if not os.path.isdir(self.directory):
            return []
        out = []
        for name in sorted(os.listdir(self.directory)):
            parts = name.split(".")
            if len(parts) != 3 or parts[2] != "jsonl":
                continue
            if source is None or parts[0] == source:
                out.append(os.path.join(self.directory, name))
        return out

    def pending(self, source=None):
        """``{source: entries}`` waiting for an update, in the file still
        being appended to and in taken files not yet done; with `source`,
        that source only (0 when it has none)."""
        counts = {}
        if source is not None:
            counts[source] = _count_entries(self.path(source))
        elif os.path.isdir(self.directory):
            for name in sorted(os.listdir(self.directory)):
                parts = name.split(".")
                if len(parts) == 2 and parts[1] == "jsonl":
                    counts[parts[0]] = _count_entries(os.path.join(self.directory, name))
        for path in self.taken(source):
            src = os.path.basename(path).split(".")[0]
            counts[src] = counts.get(src, 0) + _count_entries(path)
        return counts
