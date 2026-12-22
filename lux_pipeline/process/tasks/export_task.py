"""`ExportManager`: write the records of some caches out, one file per worker
and cache. The manager behind `lux export`; replaces `run-export.py`,
`manage-data.py --nt`, export-source.py and exportExternal.py.

An export is one selection: the ``caches`` (``--cache``, default
``recordcache``) of each selected source (``--source``, default the merged
results), so ``lux export`` alone writes the merged records. Then:

* ``mapper`` (``--type``) maps each record first: ``marklogic`` the merged
  records into MarkLogic documents (`export_slice`; nothing stores them),
  ``nt`` any Linked Art records into
  N-Triples, ``refs`` the merged records' reference
  graph as N-Triples (what each references, its
  members, whether one is internal; for incremental updates);
  ``refs,nt`` both, from one reading of the merged records
  (`export_triples_slice`). No mapper
  writes the records as they are (`export_cache_slice`).
* ``format`` (``--format``): ``jsonl`` (the record per line, the default),
  ``tabjson`` (``<key><TAB>{"data": <record>}``, what ``lux load``'s
  ``tabjson`` format reads back) or ``lmdb`` (a distribution store). A
  mapper's output is its own: MarkLogic's JSONL, N-Triples.
* ``used`` (``--used``) narrows a datacache to the records its source's
  recordcache was built from (`export_used`): the external records a build
  used, for another instance to load instead of whole dumps.

Every file is named by `phases.export.export_path`::

    export_<source>_<cache>[_used][_<mapper>][_<slice>].<jsonl|tabjson|nt>[.gz]

gzipped unless ``gz`` is off (``--no-gz``), at ``gzip_level``
(``--gzip-level``, ``LUX_EXPORT_GZIP``, else 5). ``_<slice>`` only with
several workers: each cache is sliced by worker number and worker count, so
every record is written by exactly one worker. ``used`` cannot share a
source between workers (each identifier once, from a recordcache that has
it once per type): worker ``n`` takes every ``max_workers``-th source
starting at the ``n``-th, and there are never more workers than sources.

Files go to ``exports_dir``, N-Triples (``nt``, ``refs``) to ``nt_dir``
(which falls back to ``exports_dir``); ``out_dir`` sends everything a run
writes to one place.

``format = "lmdb"`` builds one LMDB distribution store per cache
(`lux_pipeline.storage.lmdb.distribution`) instead of files,
``export_<source>_<cache>[_used].lmdb`` for one source or
``export_<cache>[_used].lmdb`` for several. Keys are 16-byte UUIDs for a
store of one results source (the merged records), ``<source>:<id>`` text
otherwise; ``lmdb_keys`` overrides. They go to ``distribution_dir`` (falling
back to ``exports_dir``), or ``out_dir``. The workers write sorted runs into
``<store>.runs/``; the driver tail merges them into the store in key order
once every worker is done. A ``--my-worker`` slice writes its runs only,
and ``merge_only`` runs just the tail, over the runs every slice left. That
tail is the only one.
"""

import shutil

import logging
import os
import re
from datetime import datetime

from lux_pipeline.process.phases.export import (CHUNK, GZIP_LEVEL, _estimate, cache_records,
                                                export_cache_slice, export_lmdb_runs,
                                                export_slice, export_stem,
                                                export_triples_slice, export_used, stale_patterns, used_records)
from lux_pipeline.storage.lmdb.distribution import KEY_FORMATS, build_store, missing_workers
from ._task_manager import TaskManager, remove_stale

# a run's label at the end of its prefix: <log_dir>/<command>-<label>
RUN_LABEL = re.compile(r"-(\d{4}-\d{2}-\d{2}-\d{6})$")
# the build a step belongs to (cli/_handler.PARENT_RUN_ENV, not imported: the
# cli is not read by the process layer)
PARENT_RUN_ENV = "LUX_PARENT_RUN"


def run_label(prefix):
    """The label of the run at `prefix` (``<command>-<label>``), or None."""
    m = RUN_LABEL.search(os.path.basename((prefix or "").rstrip(os.sep)))
    return m.group(1) if m else None


def baseline_label(prefix=None, now=None):
    """The ``baseline`` an LMDB store records: the label of the full build
    it belongs to (`PARENT_RUN_ENV`, a ``lux build``'s prefix), else this
    run's (`prefix`), else the time now in the same form. Every update
    (``lux update``) whose label is at or before it is already in the
    store, so a reader applying updates starts after it."""
    for candidate in (os.environ.get(PARENT_RUN_ENV), prefix):
        label = run_label(candidate)
        if label:
            return label
    return (now or datetime.now()).strftime("%Y-%m-%d-%H%M%S")

logger = logging.getLogger("lux_pipeline")

# --type: the mapper the records go through, if any
MAPPERS = ("marklogic", "nt", "refs")

# The mappers whose output is N-Triples, written to nt_dir
NT_MAPPERS = ("nt", "refs")

# What --type takes: a mapper, or the two whose files one reading can make
TYPES = (*MAPPERS, "refs,nt")

# The mappers that take only the merged records
MERGED_ONLY = ("marklogic", "refs")

FORMATS = ("jsonl", "tabjson", "lmdb")

DEFAULT_CACHE = "recordcache"

# The merged records, the only ones the MarkLogic mapper takes
MERGED = ("results", "merged")

# What the MarkLogic export wrote before every file had the one name: a load
# of the directory would read them as well as this run's
LEGACY_MARKLOGIC = ("export_full_*.jsonl", "export_full_*.jsonl.gz")


def parse_caches(value):
    """The cache types ``--cache`` names (separated by commas), default
    ``recordcache``."""
    return [c.strip() for c in (value or "").split(",") if c.strip()] or [DEFAULT_CACHE]


class ExportManager(TaskManager):
    """Options, read from `args` in ``__init__``: ``mapper`` (``--type``),
    ``caches`` (``--cache``), ``format``, ``used``, ``gz`` (off with
    ``--no-gz``), ``gzip_level`` (``LUX_EXPORT_GZIP``, else 5), ``chunk``
    (records per cache query; ``LUX_EXPORT_CHUNK``, else 1000),
    ``out_dir``, ``lmdb_keys`` and ``merge_only``. The combinations that
    cannot work raise ``ValueError`` here; the sources are checked as they
    are added and in `check`."""

    def __init__(self, configs, max_workers=0, args=None):
        super().__init__(configs, max_workers, args)
        self.mapper = None
        self.caches = [DEFAULT_CACHE]
        self.format = "jsonl"
        self.used = False
        self.gz = True
        self.gzip_level = None
        self.chunk_size = None
        self.out_dir = None
        self.lmdb_keys = None
        self.merge_only = False
        self.stores = []
        self.store_stats = []
        if args is not None:
            self.mapper = getattr(args, "export_type", None) or None
            self.caches = parse_caches(getattr(args, "cache", None))
            self.format = getattr(args, "format", None) or "jsonl"
            self.used = bool(getattr(args, "used", False))
            self.gz = not getattr(args, "no_gz", False)
            self.gzip_level = getattr(args, "gzip_level", None)
            self.chunk_size = getattr(args, "chunk", None)
            self.out_dir = getattr(args, "out_dir", None)
            self.lmdb_keys = getattr(args, "lmdb_keys", None)
            self.merge_only = bool(getattr(args, "merge_only", False))
        self.validate()
        if self.chunk_size is None:
            self.chunk_size = int(os.getenv("LUX_EXPORT_CHUNK", str(CHUNK)))
        if self.gzip_level is None:
            self.gzip_level = int(os.getenv("LUX_EXPORT_GZIP", str(GZIP_LEVEL)))

    def validate(self):
        """Refuse the options that do not go together, before anything
        else is looked at."""
        m, fmt, caches = self.mapper, self.format, self.caches
        if m is not None and m not in TYPES:
            raise ValueError(f"Unknown export type: {m} (one of {'; '.join(TYPES)})")
        if fmt not in FORMATS:
            raise ValueError(f"Unknown format: {fmt} (one of {', '.join(FORMATS)})")
        if self.lmdb_keys is not None and self.lmdb_keys not in KEY_FORMATS:
            raise ValueError(f"Unknown key form: {self.lmdb_keys} (one of {', '.join(KEY_FORMATS)})")
        if (self.lmdb_keys or self.merge_only) and fmt != "lmdb":
            raise ValueError("--lmdb-keys and --merge-only apply to --format lmdb")
        if fmt == "lmdb" and (not self.gz or self.gzip_level is not None):
            raise ValueError("--no-gz and --gzip-level apply to files: an LMDB store compresses "
                             "each record with zlib")
        if self.used and caches != ["datacache"]:
            raise ValueError("--used exports the datacache records a source's recordcache was "
                             "built from: it takes --cache datacache and no other cache")
        if m is None:
            return
        if "datacache" in caches:
            raise ValueError(f"--type {m} maps Linked Art records; a datacache holds the "
                             f"source's own records")
        if m == "marklogic":
            if fmt != "jsonl":
                raise ValueError(f"--type marklogic writes JSONL, not --format {fmt}")
        elif fmt != "jsonl":
            raise ValueError(f"--type {m} writes N-Triples; --format {fmt} does not apply")
        if self.merged_only and caches != [DEFAULT_CACHE]:
            raise ValueError(f"--type {m} maps the merged records: --source merged "
                             f"--cache recordcache")

    @property
    def mappers(self):
        """The mappers ``--type`` names, in order; none without it."""
        return self.mapper.split(",") if self.mapper else []

    @property
    def merged_only(self):
        return any(m in MERGED_ONLY for m in self.mappers)

    @property
    def triples(self):
        return any(m in NT_MAPPERS for m in self.mappers)

    @property
    def lmdb(self):
        return self.format == "lmdb"

    @property
    def hide_idle_workers(self):
        return self.used

    # ----------------------------------------------------------- sources

    def maybe_add(self, which, cfg):
        """Any source, but only the merged records for ``--type
        marklogic`` and ``--type refs``, and never the marklogic results
        (the MarkLogic mapper's configuration, no records) for ``--type
        nt``. What each
        has is checked in `check`."""
        name = cfg["name"]
        if self.merged_only and (which, name) != MERGED:
            raise ValueError(f"--type {self.mapper} maps the merged records, not {name}")
        if self.mapper == "nt" and (which, name) == ("results", "marklogic"):
            raise ValueError("--type nt maps Linked Art records; the marklogic results are "
                             "the MarkLogic mapper's configuration and hold none")
        if (which, name) not in self.sources:
            self.sources.append((which, name))

    @property
    def names(self):
        return [name for _, name in self.sources]

    @property
    def targets(self):
        """``[(group, source name, cache type)]``: every cache this run reads."""
        return [(which, name, c) for which, name in self.sources for c in self.caches]

    def check(self):
        """Raised in the driver before any worker starts: nothing selected,
        or a source without one of the caches (or, for ``used``, without
        the recordcache that says which records were used). For ``used``,
        no more workers than sources."""
        if not self.sources:
            raise ValueError("No source selected")
        needed = [*self.caches, *(["recordcache"] if self.used else [])]
        missing = [f"{name} has no {c}" for which, name in self.sources for c in needed
                   if getattr(self.configs, which)[name].get(c) is None]
        if missing:
            raise ValueError("; ".join(missing))
        if self.used and self.max_workers > len(self.sources):
            self.max_workers = len(self.sources)
        if self.lmdb:
            self.stores = self.plan_stores()

    def plan_stores(self):
        """The stores this run builds, one per cache: ``{"name", "path",
        "runs", "keys", "cache", "sources"}``, with plain-string paths so
        they travel to the workers. Read in the driver, where the
        configuration is."""
        out_dir = self.out_dir or getattr(self.configs, "distribution_dir", None) \
            or self.configs.exports_dir
        stores = []
        for c in self.caches:
            if len(self.sources) == 1:
                name = export_stem(self.names[0], c, used=self.used)
            else:
                name = "_".join(["export", c, *(["used"] if self.used else [])])
            path = os.path.join(out_dir, f"{name}.lmdb")
            one_result = len(self.sources) == 1 and self.sources[0][0] == "results"
            stores.append({"name": name, "path": path, "runs": f"{path}.runs", "cache": c,
                           "sources": [list(s) for s in self.sources],
                           "keys": self.lmdb_keys or ("uuid" if one_result else "text")})
        return stores

    def outputs(self):
        """``[(directory, stem, format)]``: the files a run over every
        slice writes, for `clear_stale`."""
        if self.triples:
            out_dir = self.out_dir or getattr(self.configs, "nt_dir", None) \
                or self.configs.exports_dir
        else:
            out_dir = self.out_dir or self.configs.exports_dir
        fmt = "nt" if self.triples else self.format
        return [(out_dir, export_stem(name, c, m, self.used), fmt)
                for _, name, c in self.targets for m in self.mappers or [None]]

    # ----------------------------------------------------------- workers

    def sources_for(self, n):
        """The ``(group, name)`` sources worker `n` exports for ``used``."""
        return self.sources[n::self.max_workers]

    def _gzip_kw(self):
        return {"gz": self.gz, "gzip_level": self.gzip_level}

    def _distributed(self, n, cfgs, progress):
        """Worker `n`'s share of the export; returns what the phase
        function returns (a list of them for ``used``)."""
        mx = self.max_workers
        if self.lmdb:
            return self._lmdb_runs(n, cfgs, progress)
        if self.used:
            mine = self.sources_for(n)
            if not mine:
                progress(done=True)
                return []
            return [export_used(cfgs, name, group=group, fmt=self.format, out_dir=self.out_dir,
                                chunk_size=self.chunk_size, progress=progress, **self._gzip_kw())
                    for group, name in mine]
        if self.mapper == "marklogic":
            return export_slice(cfgs, n, mx, chunk_size=self.chunk_size, out_dir=self.out_dir,
                                progress=progress, **self._gzip_kw())
        # one worker reads each cache whole, unsliced
        sl, ms = (n, mx) if mx > 1 else (-1, -1)
        if self.triples:
            out_dir = self.out_dir or getattr(cfgs, "nt_dir", None)
            return export_triples_slice(cfgs, sl, ms, mappers=self.mappers, targets=self.targets,
                                        out_dir=out_dir, progress=progress, **self._gzip_kw())
        return export_cache_slice(cfgs, self.targets, sl, ms, fmt=self.format,
                                  out_dir=self.out_dir, progress=progress, **self._gzip_kw())

    def _lmdb_runs(self, n, cfgs, progress):
        """Worker `n`'s sorted runs for every store this run builds."""
        mx = self.max_workers
        sl, ms = (n, mx) if mx > 1 else (-1, -1)
        out = []
        for st in self.stores:
            sources = [tuple(s) for s in st["sources"]]
            if self.used:
                mine = sources[n::mx]
                if not mine:
                    continue
                recs = used_records(cfgs, mine, self.chunk_size)
                total = sum(_estimate(getattr(cfgs, g)[nm]["recordcache"]) for g, nm in mine)
            else:
                targets = [(g, nm, st["cache"]) for g, nm in sources]
                recs = cache_records(cfgs, targets, sl, ms)
                total = sum(_estimate(getattr(cfgs, g)[nm][c]) for g, nm, c in targets) \
                    // max(mx, 1)
            out.append(export_lmdb_runs(cfgs, recs, st["runs"], n, st["keys"], total=total,
                                        progress=progress, description=st["name"]))
        if not out:
            progress(done=True)
        return out

    def build_stores(self):
        """The driver tail: merge each store's runs into it, in key order."""
        self.store_stats = []
        for st in self.stores:
            if not os.path.isdir(st["runs"]):
                raise RuntimeError(f"no runs to merge in {st['runs']}: run the export's "
                                   f"workers first")
            missing = missing_workers(st["runs"], self.max_workers)
            if missing:
                shown = ", ".join(map(str, missing[:10])) + (" ..." if len(missing) > 10 else "")
                raise RuntimeError(f"{st['name']}: worker(s) {shown} of {self.max_workers} have "
                                   f"not finished their runs in {st['runs']}; run those "
                                   f"slices (same --max-workers), then --merge-only")
            logger.info(f"Merging the runs into {st['path']}")
            meta = {"sources": sorted(name for _, name in st["sources"]), "cache": st["cache"],
                    "baseline": baseline_label(self.prefix)}
            if self.used:
                meta["used"] = True
            self.store_stats.append(build_store(st["path"], st["runs"], st["keys"], meta=meta))
        return self.store_stats

    # ----------------------------------------------------------- driver

    def clear_stale(self):
        """Before a run over every slice: every file of this run's names in
        the directory it writes to, unsliced or any slice, compressed or
        not (an earlier run with more workers leaves its higher slices
        behind, and a load of the directory would read them), and, for the
        MarkLogic export, the files it wrote under its old name. For an
        LMDB build, instead, an earlier attempt's runs: each store's
        ``<store>.runs/`` directory. A single slice leaves them."""
        if self.my_slice > -1:
            return 0
        if self.lmdb:
            # an earlier attempt's runs would be merged in with this one's
            removed = 0
            for st in self.stores:
                if os.path.isdir(st["runs"]):
                    shutil.rmtree(st["runs"])
                    removed += 1
            if removed:
                logger.info(f"removed the runs of {removed} earlier, unmerged store build(s)")
            return removed
        pats = [p for out_dir, stem, fmt in self.outputs()
                for p in stale_patterns(out_dir, stem, fmt)]
        if self.mapper == "marklogic":
            out_dir = self.out_dir or self.configs.exports_dir
            pats += [os.path.join(out_dir, p) for p in LEGACY_MARKLOGIC]
        return remove_stale(*pats)

    def process(self, engine="mp", prefix=None, view=None):
        """Check the run, clear what an earlier run left, then run every
        worker. Returns the workers' results."""
        self.check()
        if self.lmdb and self.merge_only:
            return self.build_stores()
        self.clear_stale()
        results = super().process(engine, prefix, view)
        if self.lmdb:
            # the null engine runs one worker: --my-worker i, or worker 0
            if self.my_slice > -1 or (engine == "null" and self.max_workers > 1):
                logger.info(f"worker {max(self.my_slice, 0)} of {self.max_workers}: runs "
                            f"written; when every slice is done, merge them with the same "
                            f"command and --merge-only")
            else:
                self.build_stores()
        return results
