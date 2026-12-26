"""`ArtifactCache`: the artifacts directory and its manifest (docs/artifacts.md).

``artifacts_dir`` holds every artifact's files and ``manifest.json``, one
entry per artifact made at least once, except LMDB files (the compiled
stores), which are in ``<indexes_dir>/artifacts`` (`ArtifactCache.home`): the
indexes may be on a faster disk::

    {"getty_replacement_uris": {
        "generator": "lux_pipeline.artifacts.getty.ReplacementUris",
        "generated_at": "2026-11-18T14:02:11+00:00", "seconds": 4.2,
        "files": [{"path": "getty_replacement_uris.json", "size": 8226003,
                   "md5": "...", "rows": 40606}],
        "code": {"commit": "...", "dirty": false, "version": "0.1.0"},
        "config": {"commit": "...", "dirty": false, "path": "...",
                   "record_sha256": "..."}}}

`ArtifactCache` is the only thing that writes there, and every write
(`set`, which `Artifact.make` ends with) updates the artifact's entry in
the same call, so the manifest cannot drift from the files. Readers go
through `Artifact.path`, or `Config.artifact_path`, which adds the fallback to a file still
in ``data_dir`` and a warning when an artifact is stale.

What concerns one artifact (its files, whether it is stale and what mends
it, what stops it being made, making it) is its `Artifact`
(`artifacts/artifact.py`), which `artifact(name)` builds; the cache keeps
what concerns the directory, the manifest and the sources' datacaches.
"""

import datetime
import fcntl
import json
import logging
import os
import shutil

from lux_pipeline.log import warn_once
from lux_pipeline.process.utils.checkout import code_version
from lux_pipeline.process.utils.io import Replacing, md5_file, write_json

from .artifact import ERROR, WARNING, Artifact, now_utc
from .base import ArtifactError, GrowthError, ShrinkError
from .record import ArtifactRecord

logger = logging.getLogger("lux_pipeline")

MANIFEST = "manifest.json"
LMDB_SUFFIX = ".lmdb"
# the manifest keeps the first of what a generator left out, and the count
LEFT_OUT_KEPT = 100
# An artifact's LMDB files (the compiled stores) are made in this directory
# of ``indexes_dir``, which may be a faster disk than ``artifacts_dir``; its
# other files and the manifest are in ``artifacts_dir``.
LMDB_SUBDIR = "artifacts"
DEFAULT_MAX_SHRINK = 0.5


def _latest_time(text):
    """A datacache's `latest()` as an aware time; None for an empty cache
    (``0000-01-01T00:00:00``). Caches write local naive times
    (``datetime.now()``, file mtimes)."""
    if not text or text.startswith("0000-"):
        return None
    try:
        t = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    return t if t.tzinfo else t.astimezone()


def file_problem(rel):
    """Why `rel` cannot be one of an artifact's files (absolute, empty, or
    leaving the artifacts directory), or None."""
    if not isinstance(rel, str) or not rel.strip():
        return f"{rel!r} is not a file name"
    if os.path.isabs(rel):
        return f"{rel} is absolute; files are relative to artifacts_dir"
    norm = os.path.normpath(rel)
    if norm == "." or norm.startswith("..") or norm == MANIFEST or rel.endswith("/"):
        return f"{rel} is not a file inside artifacts_dir"
    return None


def is_lmdb(rel):
    """Whether an artifact's file `rel` is an LMDB file, made under
    ``indexes_dir`` (`ArtifactCache.home`)."""
    return isinstance(rel, str) and rel.endswith(LMDB_SUFFIX)


def _move(src, dest):
    """Move `src` to `dest`, replacing it atomically: a rename on the same
    filesystem, else a copy beside `dest` then a rename."""
    try:
        os.replace(src, dest)
    except OSError:
        with Replacing(dest, mode=None) as out:
            shutil.copyfile(src, out.tmp)
        os.remove(src)


class ArtifactCache:
    """The artifacts of configuration `cfgs`: its ``artifacts`` records and
    the files and manifest in its ``artifacts_dir``. Building one reads and
    creates nothing."""

    def __init__(self, cfgs, directory=None, lmdb_directory=None):
        self.configs = cfgs
        self.directory = directory or cfgs.artifacts_dir
        # where its LMDB files are: <indexes_dir>/artifacts (the same as the
        # default artifacts_dir when indexes_dir is not set); with a
        # `directory` given and no `lmdb_directory`, that directory
        indexes = getattr(cfgs, "indexes_dir", None)
        if lmdb_directory is None:
            lmdb_directory = (os.path.join(indexes, LMDB_SUBDIR) if indexes and directory is None
                              else self.directory)
        self.lmdb_directory = lmdb_directory
        self.manifest_path = os.path.join(self.directory, MANIFEST)
        # {source: (latest insert time or None, problem or None)}, read once
        self._source_states = {}
        # {source: datacache} built here for a source that is not built
        self._datacaches = {}

    # --- records and the manifest -----------------------------------------------------

    @property
    def records(self):
        return getattr(self.configs, "artifacts", {}) or {}

    def record(self, name):
        rec = self.records.get(name)
        if rec is None:
            raise ArtifactError(f"no artifact record {name!r} in the configuration")
        return rec

    def artifact(self, name, entry=None, check_sources=True, now=None):
        """The `Artifact` of configured artifact `name` (`ArtifactError`
        when there is no record of it): its manifest `entry` read from the
        manifest unless given, its ages counted to `now` (default: when
        asked), its sources' datacaches not read without `check_sources`.
        Reads nothing until asked."""
        return Artifact(self, name, self.record(name), entry=entry, check_sources=check_sources,
                        now=now)

    def entries(self, strict=False):
        """The manifest: ``{name: entry}``; ``{}`` before anything was made.
        A manifest that is not JSON is an `ArtifactError` when `strict`,
        else a warning and ``{}``."""
        try:
            with open(self.manifest_path, encoding="utf-8") as fh:
                data = json.load(fh)
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as e:
            if strict:
                raise ArtifactError(f"{self.manifest_path} cannot be read: {e}")
            warn_once(f"{self.manifest_path} cannot be read ({e}); every artifact counts as never made")
            return {}
        if not isinstance(data, dict):
            if strict:
                raise ArtifactError(f"{self.manifest_path} is not a JSON object")
            return {}
        return data

    def home(self, rel):
        """The directory an artifact's file `rel` is in: ``lmdb_directory``
        (under ``indexes_dir``) for an LMDB file, else ``artifacts_dir``."""
        return self.lmdb_directory if is_lmdb(rel) else self.directory

    def file_path(self, rel):
        """Where an artifact's file `rel` is (`home`)."""
        return os.path.join(self.home(rel), rel)

    def old_copy(self, rel):
        """An LMDB file's copy in ``artifacts_dir``, where it was made before
        LMDB files went under ``indexes_dir``, when there is one and it is
        not where the file is now; else None."""
        if not is_lmdb(rel):
            return None
        old = os.path.join(self.directory, rel)
        if os.path.realpath(old) == os.path.realpath(self.file_path(rel)):
            return None
        return old if os.path.isfile(old) else None

    # --- the sources an artifact is made from ----------------------------------------

    def datacache(self, source):
        """Source `source`'s datacache: the built one when the source is
        built, else just its datacache, built here (no other component, no
        idmap) and kept."""
        cfg = self.configs.source_config(source)
        if cfg.get("datacache") is not None:
            return cfg["datacache"]
        if source not in self._datacaches:
            self._datacaches[source] = self.configs.build_component(cfg, "datacache")
        return self._datacaches[source]

    def close(self):
        """Shut the datacaches built to check sources, and forget what was
        read from them."""
        for cache in self._datacaches.values():
            try:
                cache.shutdown()
            except Exception as e:
                logger.debug(f"closing a datacache: {type(e).__name__}: {e}")
        self._datacaches = {}
        self._source_states = {}

    def source_state(self, source):
        """``(latest, level, problem)`` for source `source`: when its
        datacache was last written to (an aware time, None when empty), and
        why an artifact cannot be made from it, or ``(.., None, None)``: an
        error when it is not configured or its datacache is empty, a
        warning when the datacache cannot be read (the check is unknown).
        Read once per `ArtifactCache`."""
        if source not in self._source_states:
            if self.configs.source_config(source) is None:
                state = (None, ERROR, f"source {source} is not configured")
            else:
                try:
                    latest = _latest_time(self.datacache(source).latest())
                except Exception as e:
                    state = (None, WARNING, f"source {source}'s datacache cannot be read: "
                                            f"{type(e).__name__}: {e}")
                else:
                    state = (latest, None, None) if latest else \
                        (None, ERROR, f"source {source}'s datacache is empty")
            self._source_states[source] = state
        return self._source_states[source]

    def source_step(self, source, name=None):
        """What mends `source_state`'s problem for artifact `name`: loading
        an empty datacache, configuring a source (or taking it out of the
        record's ``sources``), checking one that cannot be read; None when
        there is none."""
        latest, level, why = self.source_state(source)
        if not why:
            return None
        if self.configs.source_config(source) is None:
            edit = f" (lux config edit {name})" if name else ""
            return f"configure source {source}, or take it out of the artifact's sources{edit}"
        if level == ERROR:
            return f"lux load --source {source}"
        return f"check source {source}'s datacache: lux testinstall"

    # --- the members a store is compiled from ------------------------------------------

    def disabled(self, name):
        """Whether `name` is a record switched off with ``"disabled": true``
        (`Config.disabled`): read, then treated as not there."""
        return name in (getattr(self.configs, "disabled", None) or {})

    def make_order(self, names):
        """`names` with the members and inputs among them before what is made
        from them, and every configured artifact with a member or input among
        them added after it: making a member makes its stores again, and an
        input what reads it. Members and inputs not in `names` are not
        added."""
        wanted = list(dict.fromkeys(names))
        added = True
        while added:
            added = False
            for store in sorted(self.records):
                if store not in wanted and \
                        set(ArtifactRecord(self.records[store]).needed) & set(wanted):
                    wanted.append(store)
                    added = True
        order, visiting = [], set()

        def visit(n):
            if n in order or n in visiting:
                return
            visiting.add(n)
            for m in ArtifactRecord(self.records.get(n)).needed:
                if m in wanted:
                    visit(m)
            order.append(n)
        for n in wanted:
            visit(n)
        return order

    def versions(self, names=None, entries=None):
        """``{name: {"generated_at", "md5"}}`` of artifacts `names` (default:
        every configured one made) as the manifest has them now (or as
        `entries`, the manifest already read, has them): which version of
        each a store was compiled from, or a build read."""
        if entries is None:
            entries = self.entries()
        if names is None:
            names = [n for n in sorted(self.records) if n in entries]
        out = {}
        for n in names:
            e = entries.get(n) or {}
            out[n] = {"generated_at": e.get("generated_at"),
                      "md5": [f.get("md5") for f in e.get("files", [])]}
        return out

    def status(self, now=None):
        """A row per configured artifact, then per manifest entry with no
        record (`Artifact.status_row`): ``{"name", "configured", "files",
        "rows", "generated_at", "age_days", "max_age_days",
        "error_age_days", "sources", "level", "stale", "do", "blocked"}``;
        `level` is ``error``, ``warning`` or None (current), `stale` why and
        `do` what mends it (`Artifact.stale_step`); `blocked` is ``[{"why",
        "do", "via"}]``, why making a stale one again cannot mend it
        (`Artifact.cannot_make_steps`; ``[]`` when it can, or it is
        current), `via` the member or input it comes from, or None. The
        manifest is read once, and each artifact built once."""
        entries = self.entries()
        now = now or now_utc()
        artifacts = {}
        for name in sorted(set(self.records) | set(entries)):
            artifacts[name] = Artifact(self, name, self.records.get(name), now=now,
                                       manifest=entries, others=artifacts)
        return [a.status_row() for a in list(artifacts.values())]

    def check(self, name=None):
        """``[{"artifact", "path", "problem"}]``: every file of the manifest's
        entries (or `name`'s) whose size or md5 no longer matches, or that is
        missing. ``[]`` when all match."""
        entries = self.entries(strict=True)
        names = [name] if name else sorted(entries)
        problems = []
        for n in names:
            entry = entries.get(n)
            if entry is None:
                problems.append({"artifact": n, "path": None, "problem": "not in the manifest"})
                continue
            for f in entry.get("files", []):
                path = self.file_path(f.get("path", ""))
                if not os.path.isfile(path):
                    problem = "missing"
                elif os.path.getsize(path) != f.get("size"):
                    problem = f"size {os.path.getsize(path):,}, the manifest says {f.get('size'):,}"
                elif md5_file(path) != f.get("md5"):
                    problem = "md5 differs from the manifest's"
                else:
                    continue
                problems.append({"artifact": n, "path": f.get("path"), "problem": problem})
        return problems

    # --- writing -------------------------------------------------------------------

    def set(self, name, files, generator=None, seconds=None, force=False, members=None,
            made_from=None, left_out=None, stand_in=False, md5s=None, inputs=None):
        """Publish `files`, ``{relative path: (path written, row count or
        None)}``, as artifact `name`: check them (every file the record
        lists, and no row count down by more than its ``maxShrink``, nor up
        by more than its ``maxGrowth`` when it has one, unless `force`;
        a file the entry has no row count for is not judged, a file that
        had 0 rows is judged as from 1), move each into place and update
        the artifact's manifest entry. A store's `members`
        (`Artifact.member_versions`) go into the entry as ``artifacts``, and
        the `inputs` it read (`Artifact.input_versions`) as ``inputs``;
        `made_from` (what the generator read, when the run
        chose it: the sheet, or a file instead) as ``from``; `left_out`
        (what the generator read and did not use, and why) as ``left_out``
        (the first `LEFT_OUT_KEPT`, with ``left_out_count`` when there were
        more), a warning (`Artifact.stale`) until it is made without any;
        `stand_in` marks files its generator did not make
        (`Artifact.stand_in`); `md5s`
        (``{relative path: md5}``) are the files' md5s when what wrote them
        took them, so a file of tens of gigabytes is not read again here (a
        source's index: `storage.lmdb.index.merge_index`). Returns the
        entry. Raises `ArtifactError`,
        leaving the previous files and entry, when a check fails."""
        artifact = self.artifact(name)
        rec, want = artifact.record, artifact.files
        if set(files) != set(want):
            raise ArtifactError(f"artifact {name} has the files {', '.join(want)}, "
                                f"not {', '.join(sorted(files))}")
        for rel in want:
            problem = file_problem(rel)
            if problem:
                raise ArtifactError(f"artifact {name}: {problem}")
            if not os.path.isfile(files[rel][0]):
                raise ArtifactError(f"artifact {name}: {rel} was not written ({files[rel][0]})")

        old = {f.get("path"): f for f in (self.entries().get(name) or {}).get("files", [])}
        shrink = rec.get("maxShrink")
        shrink = DEFAULT_MAX_SHRINK if shrink is None else shrink
        # no default: a file may grow as it likes unless its record says
        growth = rec.get("maxGrowth")
        for rel in want:
            rows = files[rel][1]
            before = old.get(rel, {}).get("rows")
            if not force and rows is not None and before and rows < before * (1 - shrink):
                raise ShrinkError(
                    f"artifact {name}: {rel} has {rows:,} rows, down from {before:,}, more than "
                    f"its maxShrink of {shrink:.0%}; --force replaces it anyway")
            # a file published empty is judged as if it had one row, so any
            # real growth from it needs --force; a file never published is not
            if (not force and growth is not None and rows is not None and before is not None
                    and rows > max(before, 1) * (1 + growth)):
                raise GrowthError(
                    f"artifact {name}: {rel} has {rows:,} rows, up from {before:,}, more than "
                    f"its maxGrowth of {growth:.0%}; --force replaces it anyway")

        md5s = md5s or {}
        described = [{"path": rel, "size": os.path.getsize(files[rel][0]),
                      "md5": md5s.get(rel) or md5_file(files[rel][0]), "rows": files[rel][1]}
                     for rel in want]
        os.makedirs(self.directory, exist_ok=True)
        for rel in want:
            dest = self.file_path(rel)
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            _move(files[rel][0], dest)
            old = self.old_copy(rel)
            if old:
                os.remove(old)
                logger.info(f"artifact {name}: removed {old}, made before LMDB files went in "
                            f"{self.lmdb_directory}")

        entry = {
            "generator": generator or artifact.generator,
            "generated_at": now_utc().isoformat(timespec="seconds"),
            "seconds": None if seconds is None else round(seconds, 1),
            "files": described,
            "code": code_version(),
            "config": artifact.record_version(),
        }
        if members is not None:
            entry["artifacts"] = members
        if inputs is not None:
            entry["inputs"] = inputs
        if made_from is not None:
            entry["from"] = made_from
        if stand_in:
            entry["stand_in"] = True
        if left_out:
            entry["left_out"] = left_out[:LEFT_OUT_KEPT]
            if len(left_out) > LEFT_OUT_KEPT:
                entry["left_out_count"] = len(left_out)
        self._write_entry(name, entry)
        logger.info(f"artifact {name}: " + ", ".join(
            f"{f['path']} ({f['rows']:,} rows)" if f["rows"] is not None else f["path"]
            for f in described))
        return entry

    def _write_entry(self, name, entry):
        """Replace `name`'s manifest entry: under an exclusive lock, read the
        manifest, write it to a temporary file and rename that into place, so
        two artifacts made at once keep both their entries."""
        os.makedirs(self.directory, exist_ok=True)
        with open(self.manifest_path + ".lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                manifest = self.entries(strict=True)
                manifest[name] = entry
                write_json(self.manifest_path, manifest, newline=True, indent=2,
                           sort_keys=True, ensure_ascii=False)
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)
