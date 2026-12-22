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

**Fed by the load** ("Read the big files once"): a source whose loader
lists an index in its ``index_rows`` (wikidata's and VIAF's
``reconcile_id``) writes that index's rows while ``lux load`` reads the
dump, each slice through a `LoadRows`, into ``<indexes_dir>/artifacts/
.rows/<source>.<index>/<load run>/`` (`rows_root`). The index is merged
from the newest complete set (`storage.lmdb.index_build.latest_rows`), with no
datacache read and no index loader; none is an error naming ``lux load``
(`SourceIndex.blockers`), and a newer complete set than the one an index
was merged from makes it stale (`SourceIndex.changed`, a warning: Rob,
2026-12-11). The rows stay until a newer complete set replaces them.

`SourceIndex.generate` is these in one process. `IndexFile` is an index
artifact as ``lux backup`` and ``lux restore`` see it: the file copied as
it is, with its manifest entry.

`old_index_files` lists the files the indexes were before they were
artifacts, left in ``indexes_dir`` and read by nothing (``lux
testinstall`` warns of them).
"""

import fnmatch
import logging
import os
import shutil

from lux_pipeline.config import index_artifact_name, resolve_object
from lux_pipeline.storage.lmdb.base import LMDB_COPY
from lux_pipeline.storage.lmdb.index_build import (IndexRunWriter, index_entries, latest_rows,
                                                   md5_file, merge_index, open_index, prune_rows,
                                                   rows_complete, rows_size, write_rows_record)

from .base import ArtifactError, ArtifactGenerator

logger = logging.getLogger("lux_pipeline")

RUNS = "runs"
# the directory of <indexes_dir>/artifacts the loads' index rows are in
ROWS_DIR = ".rows"
# LMDB keys are limited to 511 bytes; a load's rows at or above this are dropped
MAX_KEY_BYTES = 499


def rows_root(cfgs, source, index):
    """Where the loads of `source` write `index`'s rows, a directory per
    load run."""
    return os.path.join(cfgs.artifacts_cache.lmdb_directory, ROWS_DIR,
                        index_artifact_name(source, index))


def source_loader_class(cfg):
    """The class of source configuration `cfg`'s loader (``loaderClass``),
    or None when it names none or it cannot be imported."""
    path = cfg.get("loaderClass")
    if not path:
        return None
    cls, error, _ = resolve_object(path)
    return None if error else cls


def load_fed(cfg, index):
    """Whether source configuration `cfg`'s `index` is made from the rows its
    loader writes as it loads (its ``index_rows``), not by an index loader."""
    return index in (getattr(source_loader_class(cfg), "index_rows", ()) or ())


def latest_load_rows(cfgs, source, index):
    """``(directory, record)`` of the newest complete set of `index` rows
    the loads of `source` wrote, or None."""
    return latest_rows(rows_root(cfgs, source, index))


def load_rows_status(cfgs, record):
    """``{"run", "bytes", "slices"}`` of the load rows index artifact
    `record` would be merged from, None for an index not fed by the load
    or with no complete set."""
    from lux_pipeline.artifacts.cache import source_group
    source, index = record.get("derived_from"), record.get("index")
    group = source_group(cfgs, source) if source else None
    if group is None or not load_fed(getattr(cfgs, group)[source], index):
        return None
    found = latest_load_rows(cfgs, source, index)
    if found is None:
        return None
    return {"run": found[1].get("run"), "bytes": rows_size(found[0]),
            "slices": found[1].get("slices")}


class LoadRows:
    """The index rows one slice of a load writes, for each of `indexes`
    (``{index: ...}`` or a list): a sorted-runs writer each, into the load
    run's directory under `rows_root`, beside the record of the run
    (`run`: ``{"run", "prefix", "started"}``, and ``slices``, ``max_records``
    added). A context manager: leaving it normally writes the slice's done
    marker, and the slice that completes the set removes the sets before
    it; an exception leaves no done marker, so the set is never complete
    and the previous one stays the one indexes are merged from."""

    def __init__(self, cfgs, source, indexes, run, slice_n=0, slices=1, max_records=None):
        self.source = source
        self.writers = {}
        self.dropped = 0
        record = dict(run, slices=slices, source=source)
        if max_records not in (None, -1):
            record["max_records"] = max_records
        for index in indexes:
            root = rows_root(cfgs, source, index)
            directory = os.path.join(root, run["run"])
            write_rows_record(directory, dict(record, index=index))
            self.writers[index] = (root, directory, IndexRunWriter(directory, slice_n))

    def add(self, index, key, recid, typ=""):
        """One row of `index`, when this load writes it: `key` to `recid`
        (and class `typ`; none for an index of bare ids). A key too long
        for LMDB is dropped."""
        writer = self.writers.get(index)
        if writer is None or not key:
            return
        if len(key.encode("utf-8")) >= MAX_KEY_BYTES:
            self.dropped += 1
            return
        writer[2].add(key, recid, typ)

    def close(self):
        """The slice is done: its last run and its done marker written; the
        sets before this one removed when this completes it. ``{index:
        rows}``."""
        out = {}
        for index, (root, directory, writer) in self.writers.items():
            out[index] = writer.close()["rows"]
            if rows_complete(directory):
                removed = prune_rows(root, directory)
                logger.info(f"{self.source}: {index_artifact_name(self.source, index)} rows "
                            f"complete in {directory} ({rows_size(directory):,} bytes)"
                            + (f"; {len(removed)} older set(s) removed" if removed else ""))
        if self.dropped:
            logger.warning(f"{self.source}: {self.dropped:,} index rows dropped: keys too long "
                           f"for LMDB")
        return out

    def __enter__(self):
        return self

    def __exit__(self, kind, value, tb):
        if kind is None:
            self.close()
        return False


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


def merge_rows(path, found, map_size):
    """The index at `path` merged from a load's complete set of rows
    (`found`, ``(directory, record)``), which stay; ``{"entries", "md5",
    "runs"}``."""
    directory, record = found
    return merge_index(path, directory, record["slices"], map_size=map_size, remove_runs=False)


def rows_made_from(found):
    """What an index merged from a load's rows says it was made from (its
    manifest entry's ``from``): the load run, its prefix, when it started,
    its slices."""
    record = found[1]
    out = {"rows": record.get("run"), "load": record.get("prefix"),
           "loaded": record.get("started"), "slices": record.get("slices")}
    if record.get("max_records") is not None:
        out["max_records"] = record["max_records"]
    return out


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
        # an index fed by the load: which load's rows (the entry's ``from``)
        self.made_from = None

    @property
    def source(self):
        return self.config["derived_from"]

    @property
    def index(self):
        return self.config["index"]

    @property
    def map_size(self):
        return 2 ** int(self.config.get("mapExponent") or 30)

    def source_config(self):
        from lux_pipeline.artifacts.cache import source_group
        group = source_group(self.configs, self.source)
        return getattr(self.configs, group)[self.source] if group else {}

    def load_fed(self):
        """Whether this index is merged from the rows the source's loads
        write (`load_fed`)."""
        return load_fed(self.source_config(), self.index)

    def rows(self):
        """``(directory, record)`` of the newest complete set of load rows,
        or None."""
        return latest_load_rows(self.configs, self.source, self.index)

    def blocker_steps(self):
        if self.load_fed() and self.rows() is None:
            return [(f"no complete {self.index} rows from a load of {self.source}",
                     f"lux load --source {self.source}")]
        return []

    def changed(self, entry):
        """For an index fed by the load, a newer complete set of rows than
        the one it was merged from (Rob, 2026-12-11: fresh load rows make
        it stale)."""
        if not self.load_fed():
            return None
        found = self.rows()
        if found is None:
            return None
        run = found[1].get("run")
        if run != ((entry or {}).get("from") or {}).get("rows"):
            return f"the load {run} wrote newer {self.index} rows since it was made"
        return None

    def generate(self, out_dir):
        rel = self.config["files"][0]
        path = self.out_path(out_dir, rel)
        if self.load_fed():
            found = self.rows()
            if found is None:
                raise ArtifactError(self.blockers()[0])
            result = merge_rows(path, found, self.map_size)
            self.made_from = rows_made_from(found)
            self.md5s[rel] = result["md5"]
            return {rel: result["entries"]}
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
    the restored index is current when the entry is. An index fed by the
    load takes the newest complete set of the load's rows with it
    (``<stem>.rows/<run>/``), so it can be made again without the dump."""

    def __init__(self, cfgs, name):
        self.configs = cfgs
        self.name = name
        self.cache = cfgs.artifacts_cache
        self.path = self.cache.file_path(self.cache.files(name)[0])
        rec = self.cache.record(name)
        self.source, self.index = rec.get("derived_from"), rec.get("index")

    def rows(self):
        """``(directory, record)`` of the load's newest complete rows, for an
        index fed by the load; else None."""
        from lux_pipeline.artifacts.cache import source_group
        group = source_group(self.configs, self.source)
        if group is None or not load_fed(getattr(self.configs, group)[self.source], self.index):
            return None
        return latest_load_rows(self.configs, self.source, self.index)

    def __len__(self):
        # 0 for one never made: restore asks before replacing anything
        return index_entries(self.path) if os.path.isfile(self.path) else 0

    def iter_items(self):
        """Every entry, for a portable backup (`storage.portable`)."""
        idx = open_index(self.path)
        try:
            yield from idx.items()
        finally:
            idx.close()

    def get(self, key):
        """One entry, for `process.backup.Backup.verify`'s sample."""
        idx = open_index(self.path)
        try:
            return idx.get(key)
        finally:
            idx.close()

    def backup_size(self):
        rows = self.rows()
        return os.path.getsize(self.path) + (rows_size(rows[0]) if rows else 0)

    def backup(self, dest_dir, stem, progress=None):
        rel = f"{stem}.lmdb"
        target = os.path.join(dest_dir, rel)
        os.makedirs(target, exist_ok=True)
        shutil.copyfile(self.path, os.path.join(target, "data.mdb"))
        files = [rel]
        extra = {"path": self.path, "artifact": self.name, "entry": self.cache.entry(self.name)}
        rows = self.rows()
        if rows is not None:
            run = os.path.basename(rows[0])
            files.append(f"{stem}.rows")
            shutil.copytree(rows[0], os.path.join(dest_dir, f"{stem}.rows", run))
            extra["rows"] = run
        n = len(self)
        if progress is not None:
            progress(advance=n)
        return {"format": LMDB_COPY, "files": files, "rows": n, "extra": extra}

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
        run = (entry.get("extra") or {}).get("rows")
        if run and len(entry["files"]) > 1:
            root = rows_root(self.configs, self.source, self.index)
            dest = os.path.join(root, run)
            shutil.rmtree(dest, ignore_errors=True)
            shutil.copytree(os.path.join(src_dir, entry["files"][1], run), dest)
            prune_rows(root, dest)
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


# The index files ``indexes_dir`` held before the indexes were artifacts
# (2026-12-11), as pipeline-configs' index entries named them, with the
# artifact each became: ``(pattern, index)``, None for one nothing replaces
# with an index (the merged source's, now the ``pairs`` store; the
# library's headings, gone).
OLD_INDEX_FILES = (
    ("label_to_*.lmdb", "reconcile_label"),
    ("id_to_*.lmdb", "reconcile_id"),
    ("global_equivs.lmdb", None),
    ("global_diffs.lmdb", None),
    ("yul_headings.lmdb", None),
)


def _disk_bytes(path):
    """The bytes `path` (a file, or an LMDB directory) takes on disk."""
    paths = [path]
    if os.path.isdir(path):
        paths = [os.path.join(path, name) for name in os.listdir(path)]
    total = 0
    for p in paths:
        try:
            st = os.stat(p)
        except OSError:
            continue
        blocks = getattr(st, "st_blocks", None)
        total += blocks * 512 if blocks is not None else st.st_size
    return total


def old_index_files(cfgs):
    """The old index files left in ``indexes_dir`` (`OLD_INDEX_FILES`),
    which nothing reads (docs/artifacts.md, "Moving the files"), sorted by
    name: ``[{"path", "bytes", "artifact", "made", "published",
    "from_file"}]``.
    `artifact` is the index artifact it was (``aat.reconcile_label``) when
    the source still configures that index, else None; `made` whether
    that artifact has a manifest entry; `published` whether that entry is
    a stand-in published from this file (``--from-file``, which copies
    it). `from_file` is the path to give ``--from-file``: an LMDB
    directory's ``data.mdb``."""
    directory = getattr(cfgs, "indexes_dir", None)
    if not directory or not os.path.isdir(directory):
        return []
    entries = cfgs.artifacts_cache.entries()
    found = []
    for name in sorted(os.listdir(directory)):
        index = next((ix for pattern, ix in OLD_INDEX_FILES if fnmatch.fnmatchcase(name, pattern)),
                     False)
        if index is False:
            continue
        path = os.path.join(directory, name)
        data = os.path.join(path, "data.mdb") if os.path.isdir(path) else path
        artifact = None
        if index is not None:
            source = name[:-len(".lmdb")].split("_to_", 1)[1]
            candidate = index_artifact_name(source, index)
            if getattr(cfgs, "derived_artifacts", {}).get(candidate) == source:
                artifact = candidate
        entry = entries.get(artifact) if artifact else None
        sources = {os.path.abspath(f.get("path") or "")
                   for f in ((entry or {}).get("from") or {}).get("files", {}).values()}
        found.append({"path": path, "bytes": _disk_bytes(path), "artifact": artifact,
                      "made": entry is not None, "from_file": data,
                      "published": bool(entry and entry.get("stand_in")
                                        and os.path.abspath(data) in sources)})
    return found
