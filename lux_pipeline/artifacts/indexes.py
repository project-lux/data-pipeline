"""A source's reconciliation indexes as artifacts (docs/artifacts.md, "Source
indexes").

Each entry of a source's ``indexes`` block is an artifact derived from the
source's record when the configuration is read
(`Config.derive_index_artifacts`): ``<source>.<index>``, one single-file
LMDB, ``<source>.<index>.lmdb`` under ``<indexes_dir>/artifacts``. Its
generator is `SourceIndex`, which drives the source's index loader
(`lux_pipeline.process.base.index_loader.IndexLoader`).

The work is in three functions the generator and the index manager
(`lux_pipeline.process.tasks.index_task.IndexManager`, which makes several
indexes at once across every worker) share:

* `write_slice`: one worker's slice of a source's datacache, as sorted runs
  for each index being made;
* `merge_slices`: an index merged from every worker's runs into one file,
  with its md5;
* `build_whole`: the indexes of a loader that reads files of its own
  (``builds_in_runs = False``), written whole in one worker.

`SourceIndex.generate` is the three in one process. `IndexFile` is an index
artifact as ``lux backup`` and ``lux restore`` see it: the file copied as
it is, with its manifest entry.
"""

import logging
import os
import shutil

from lux_pipeline.config import resolve_object
from lux_pipeline.storage.backup import LMDB_COPY
from lux_pipeline.storage.index_build import index_entries, md5_file, merge_index, open_index

from .base import ArtifactError, ArtifactGenerator

logger = logging.getLogger("lux_pipeline")

RUNS = "runs"


def loader_class(cfg):
    """The index loader class source configuration `cfg` names, imported;
    ArtifactError when it names none or it cannot be imported."""
    path = cfg.get("indexLoaderClass")
    if not path:
        raise ArtifactError(f"source {cfg.get('name')} has indexes but no indexLoaderClass")
    cls, error, _ = resolve_object(path)
    if error:
        raise ArtifactError(f"source {cfg.get('name')}: indexLoaderClass {path}: {error}")
    return cls


def builds_in_runs(cls):
    """Whether an index loader class makes its indexes from the datacache's
    rows, so every worker takes a slice."""
    return bool(getattr(cls, "builds_in_runs", True))


def source_loader(cfgs, source):
    """Source `source`'s index loader, its components built once
    (`records.instantiate_source`)."""
    from lux_pipeline.records import instantiate_source
    ldr = instantiate_source(cfgs, source).get("indexLoader")
    if ldr is None:
        raise ArtifactError(f"source {source} has no indexLoaderClass")
    return ldr


def runs_dir(tmp):
    """Where an index's runs are written in its temporary directory."""
    return os.path.join(tmp, RUNS)


def write_slice(ldr, dirs, worker, workers, progress):
    """Worker `worker` of `workers`: its slice of the loader's datacache as
    sorted runs, each index's into ``dirs[index]``. Returns what
    `IndexLoader.write_runs` returns."""
    ldr.prepare(worker, workers, progress=progress)
    return ldr.write_runs(dirs, worker=worker)


def merge_slices(path, directory, workers, map_size):
    """The index at `path` merged from the runs `workers` workers wrote in
    `directory`; ``{"entries", "md5", "runs"}``."""
    return merge_index(path, directory, workers, map_size=map_size)


def build_whole(ldr, paths, map_size, progress):
    """A loader that reads files of its own: each index of ``paths``
    (``{index: file}``) written whole in this process. Returns ``{index:
    {"entries", "md5"}}``."""
    ldr.prepare(0, 1, progress=progress)
    ldr.build_whole(paths, map_size)
    out = {}
    for index, path in paths.items():
        if not os.path.isfile(path):
            raise ArtifactError(f"{ldr.name}: {type(ldr).__name__} wrote no {index} index")
        out[index] = {"entries": index_entries(path), "md5": md5_file(path)}
    return out


class SourceIndex(ArtifactGenerator):
    """Makes one of a source's indexes. The record is derived
    (`lux_pipeline.config.index_record`): ``derived_from`` the source,
    ``index`` which, ``mapExponent`` its map size. `generate` builds it in
    this process; ``lux artifact`` makes several at once over every worker
    instead (`IndexManager`)."""

    required_keys = ("derived_from", "index")

    def __init__(self, config, cfgs, **kwargs):
        super().__init__(config, cfgs, **kwargs)
        # {relative path: md5}, taken as the file was written
        # (ArtifactCache.set does not read it again)
        self.md5s = {}

    @property
    def source(self):
        return self.config["derived_from"]

    @property
    def index(self):
        return self.config["index"]

    @property
    def map_size(self):
        return 2 ** int(self.config.get("mapExponent") or 30)

    def generate(self, out_dir):
        rel = self.config["files"][0]
        path = self.out_path(out_dir, rel)
        ldr = source_loader(self.configs, self.source)
        if builds_in_runs(type(ldr)):
            runs = runs_dir(out_dir)
            written = write_slice(ldr, {self.index: runs}, 0, 1, self.progress)
            logger.info(f"{self.source}: {written.get('records', 0):,} records, "
                        f"{written.get(self.index, 0):,} {self.index} rows")
            result = merge_slices(path, runs, 1, self.map_size)
        else:
            result = build_whole(ldr, {self.index: path}, self.map_size, self.progress)[self.index]
        self.md5s[rel] = result["md5"]
        return {rel: result["entries"]}


class IndexFile:
    """An index artifact as ``lux backup`` / ``lux restore`` see it. Its
    file is never written once made, so the backup is a copy of it as it is
    (``<stem>.lmdb/data.mdb``, the layout of an LMDB copy), and keeps the
    artifact's manifest entry, which a restore writes back with the file:
    the restored index is current when the entry is."""

    def __init__(self, cfgs, name):
        self.configs = cfgs
        self.name = name
        self.cache = cfgs.artifacts_cache
        self.path = self.cache.file_path(self.cache.files(name)[0])

    def __len__(self):
        # 0 for one never made: restore asks before replacing anything
        return index_entries(self.path) if os.path.isfile(self.path) else 0

    def iter_items(self):
        """Every entry, for a portable backup (`storage.backup.iter_items`)."""
        idx = open_index(self.path)
        try:
            yield from idx.items()
        finally:
            idx.close()

    def get(self, key):
        """One entry, for `storage.backup.verify`'s sample."""
        idx = open_index(self.path)
        try:
            return idx.get(key)
        finally:
            idx.close()

    def backup_size(self):
        return os.path.getsize(self.path)

    def backup(self, dest_dir, stem, progress=None):
        rel = f"{stem}.lmdb"
        target = os.path.join(dest_dir, rel)
        os.makedirs(target, exist_ok=True)
        shutil.copyfile(self.path, os.path.join(target, "data.mdb"))
        n = len(self)
        if progress is not None:
            progress(advance=n)
        return {"format": LMDB_COPY, "files": [rel], "rows": n,
                "extra": {"path": self.path, "artifact": self.name,
                          "entry": self.cache.entry(self.name)}}

    def restore(self, src_dir, entry, progress=None):
        """Put the copy back where the index is read, and its manifest
        entry; the entries restored."""
        if entry.get("format") != LMDB_COPY:
            raise ArtifactError(f"index {self.name} is restored from a copy of its file, not "
                                f"{entry.get('format')}; or make it again: lux artifact "
                                f"--type {self.name}")
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        tmp = f"{self.path}.tmp-{os.getpid()}"
        shutil.copyfile(os.path.join(src_dir, entry["files"][0], "data.mdb"), tmp)
        os.replace(tmp, self.path)
        kept = (entry.get("extra") or {}).get("entry")
        if kept:
            self.cache._write_entry(self.name, kept)
        else:
            logger.warning(f"index {self.name} restored without its manifest entry: it counts "
                           f"as never made until it is made again")
        n = entry.get("rows") or 0
        if progress is not None:
            progress(advance=n)
        return n

    def close(self):
        pass
