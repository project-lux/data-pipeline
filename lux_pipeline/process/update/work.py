"""An update's work directory, `WorkDir`: ``P/work``, the files the steps of
one `lux update` hand to each other, by name. They are read and written
here and nowhere else (docs/update.md)."""

import glob
import os
from datetime import datetime

import ujson as json

from lux_pipeline.process.utils.io import read_json, write_json, write_lines


class WorkDir:
    """``<prefix>/work`` of the update at ``<prefix>``: every file an
    update writes but its exports."""

    # its name in the update's prefix
    NAME = "work"
    # what the default prefix starts with: <log_dir>/update-<label>
    RUN_PREFIX = "update-"

    # written by the changes step
    CHANGES = "changes.json"
    DELETED = "deleted.json"
    # by reconcile's workers
    ASSERTIONS = "assertions-*.tsv"
    # by identify
    IDENTITY = "identity.json"
    # by merge
    MERGE_LIST = "to_merge.txt"
    # by the cascade: what it is about to do, each decision, the result
    CASCADE_PLAN = "cascade-plan.json"
    CASCADE_LOG = "cascade.jsonl"
    CASCADE = "cascade.json"
    # by the export
    EXPORT = "export.json"

    def __init__(self, path):
        self.path = str(path)

    @classmethod
    def of(cls, prefix):
        """The work directory of the update at `prefix`."""
        return cls(os.path.join(prefix, cls.NAME))

    def file(self, name):
        return os.path.join(self.path, name)

    def has(self, name):
        return os.path.exists(self.file(name))

    def read(self, name, missing=None):
        """The JSON file `name`; `missing` when there is none, or the error
        when no `missing` is given."""
        if missing is not None and not self.has(name):
            return missing
        return read_json(self.file(name))

    def write(self, name, data):
        """`data` as the JSON file `name`, whole or not at all."""
        os.makedirs(self.path, exist_ok=True)
        write_json(self.file(name), data, dumps=json.dumps, newline=True, indent=1,
                   escape_forward_slashes=False)

    def assertion_files(self):
        """The assertion logs the update's reconcile wrote, sorted."""
        return sorted(glob.glob(os.path.join(glob.escape(self.path), self.ASSERTIONS)))

    def merge_list(self):
        """``[(yuid, base member)]`` of ``to_merge.txt`` (base ``""`` when
        none was found); ``[]`` when there is no file."""
        if not self.has(self.MERGE_LIST):
            return []
        out = []
        with open(self.file(self.MERGE_LIST)) as fh:
            for line in fh:
                line = line.rstrip("\n")
                if not line.strip():
                    continue
                yuid, _, base = line.partition("\t")
                out.append((yuid.strip(), base.strip()))
        return out

    def write_merge_list(self, clusters):
        """``to_merge.txt``: `clusters` are ``(yuid, base member or None)``."""
        write_lines(self.file(self.MERGE_LIST), (f"{y}\t{base or ''}" for y, base in clusters))

    def built(self):
        """The YUIDs the merge was to build, each once, in order."""
        return list(dict.fromkeys(y for y, _base in self.merge_list()))

    def clusters_left(self, identity):
        """The clusters a deleted member left (``deleted.json``), each once:
        by the YUID identify found the member under (`identity`), else the
        one the changes step did; one since absorbed is left out."""
        absorbed = identity.get("absorbed") or {}
        gone = identity.get("deleted_members") or {}
        yuids = (gone.get(d.get("qua")) or d.get("yuid")
                 for d in self.read(self.DELETED, missing=[]) or ())
        return list(dict.fromkeys(y for y in yuids if y and y not in absorbed))

    @staticmethod
    def time_label(now=None):
        """The label of an update started `now`, ``YYYY-MM-DD-HHMMSS``."""
        return (now or datetime.now()).strftime("%Y-%m-%d-%H%M%S")

    @property
    def label(self):
        """The update's label: ``<label>`` of its prefix
        ``.../update-<label>``; the time now, as the prefix would have it,
        when the prefix is named otherwise."""
        name = os.path.basename(os.path.dirname(os.path.abspath(self.path)))
        if name.startswith(self.RUN_PREFIX) and len(name) > len(self.RUN_PREFIX):
            return name[len(self.RUN_PREFIX):]
        return self.time_label()
