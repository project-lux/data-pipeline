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
(`set`, which `make` ends with) updates the artifact's entry in the same
call, so the manifest cannot drift from the files. Readers go through
`path`, or `Config.artifact_path`, which adds the fallback to a file still
in ``data_dir`` and a warning when an artifact is stale.

`stale` says whether an artifact is current, or stale at one of two levels
("Stale: warnings and errors"): an **error** (never made, a file missing,
older than its record's ``errorAgeDays``, a source in its ``sources`` not
configured or with an empty datacache), which stops ``lux build`` and fails
``lux testinstall``, or a **warning** (older than ``maxAgeDays``, its record
or generator changed since it was made, a source loaded since, a file it
copies changed: `ArtifactGenerator.changed`, a stand-in), which says to
make it again. A new code commit alone does not make it stale.

A **stand-in** (`stand_in`, ``lux artifact --type NAME --from-file PATH``)
is an artifact published from files that exist already, an old copy kept in
``data_dir``, when its generator cannot make it (the service it asks is
down): better old data than none. Its entry's ``from`` says which files and
when they were last changed, and ``stand_in`` is true; it is a warning
until its generator makes it, so ``lux artifact --stale`` tries again. The
age checks count from when it was published, not from the files' dates:
it would otherwise be an error at once and stop the build it is there for.

A compiled store (`lux_pipeline.artifacts.stores`) lists its member
artifacts in ``artifacts``: it is an error when one is not configured, and
a warning when one changed since the store was compiled (its manifest
entry keeps each member's ``generated_at`` and files' md5s). A member
switched off (``"disabled": true``, `Config.disabled`) is left out: the
store is compiled from the others, and one compiled with it is a warning
until it is compiled again. `make` refuses to build it while a member is
never made or an error, and `make_order` puts members before their stores
and a member's stores after it.

An artifact's ``inputs`` are artifacts its generator reads but is not
compiled from (``place_parentheticals`` reads LCNAF's and LCSH's label
indexes): the same, except that the generator gets their files
(``self.inputs``), not their generators. Not configured is an error; one
made again since the artifact was (its md5s, kept in the entry's
``inputs``) a warning; `make` refuses while one is never made or an error;
`make_order` puts inputs first and adds what reads them after. A
disabled input is not left out (the generator reads its files): it is an
error, as one not configured.
"""

import datetime
import fcntl
import functools
import hashlib
import importlib.metadata
import json
import logging
import os
import shutil
import subprocess
import tempfile
import time

from lux_pipeline.config import importObject
from lux_pipeline.progress import null_progress

from .base import ArtifactError, ShrinkError, file_rows, said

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
# the repository lux_pipeline was imported from (lux_pipeline/artifacts/cache.py)
CODE_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

ERROR, WARNING = "error", "warning"
GROUPS = ("internal", "external", "results")

_warned = set()

def warn_once(message, level=WARNING):
    """Log `message` as a warning (`level` ``error``: an error) once per
    process: several mappers in each of many workers read the same
    artifact."""
    if message not in _warned:
        _warned.add(message)
        if level == ERROR:
            logger.error(message)
        else:
            logger.warning(message)


def generator_path(record):
    """The generator an artifact record names: its ``generatorClass``, else
    `Download` for a record with a download key, else None."""
    from .download import GENERATOR, is_download
    if record.get("generatorClass"):
        return record["generatorClass"]
    return GENERATOR if is_download(record) else None


def _resolve(path):
    """The class at `path`, or None when it cannot be imported."""
    from lux_pipeline.config import resolve_object
    if not path:
        return None
    obj, error, _ = resolve_object(path)
    return None if error else obj


def source_names(record):
    """The sources an artifact record is made from: its ``sources`` (a name
    or a list), else its generator class's `needs_sources`."""
    names = record.get("sources")
    if names is None:
        names = getattr(_resolve(generator_path(record)), "needs_sources", ()) or ()
    if isinstance(names, str):
        names = [names]
    return [n for n in names if isinstance(n, str) and n]


def member_names(record):
    """The member artifacts a store is compiled from: its ``artifacts`` (a
    name or a list), in order."""
    names = (record or {}).get("artifacts") or []
    if isinstance(names, str):
        names = [names]
    return [n for n in names if isinstance(n, str) and n]


def input_names(record):
    """The artifacts an artifact record's generator reads (its
    ``inputs``: a name or a list), in order."""
    names = (record or {}).get("inputs") or []
    if isinstance(names, str):
        names = [names]
    return [n for n in names if isinstance(n, str) and n]


def needed_names(record):
    """What an artifact is made from that must be made first: its members,
    then its inputs."""
    return list(dict.fromkeys(member_names(record) + input_names(record)))


def source_group(cfgs, name):
    """The group (``internal``, ``external``, ``results``) source `name` is
    configured in, or None."""
    for group in GROUPS:
        if name in (getattr(cfgs, group, None) or {}):
            return group
    return None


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


def is_index(record):
    """Whether an artifact record is a source's index, derived from the
    source's ``indexes`` block (`Config.derive_index_artifacts`)."""
    return bool((record or {}).get("derived_from"))


def record_sha256(record):
    """SHA-256 of a configuration record as read: what the manifest compares
    to tell that the record changed since the artifact was made."""
    data = {k: v for k, v in record.items() if k != "all_configs"}
    text = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def md5_file(path):
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _git(directory, *args):
    """``git -C directory args`` output, stripped; None when git fails or
    `directory` is not in a checkout."""
    try:
        out = subprocess.run(["git", "-C", directory, *args], capture_output=True, text=True,
                             timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    return out.stdout.strip()


@functools.lru_cache(maxsize=1)
def code_version():
    """``{"commit", "dirty", "version"}`` of the code making an artifact:
    the commit of the checkout lux_pipeline was imported from (None when it
    was not imported from the top of one: an installed copy), whether a
    tracked file differs from it, and the installed package's version."""
    commit = dirty = None
    top = _git(CODE_ROOT, "rev-parse", "--show-toplevel")
    if top and os.path.realpath(top) == os.path.realpath(CODE_ROOT):
        commit = _git(CODE_ROOT, "rev-parse", "HEAD")
        status = _git(CODE_ROOT, "status", "--porcelain", "--untracked-files=no")
        dirty = None if status is None else bool(status)
    try:
        version = importlib.metadata.version("lux-pipeline")
    except importlib.metadata.PackageNotFoundError:
        version = None
    return {"commit": commit, "dirty": dirty, "version": version}


def config_version(path, record):
    """``{"commit", "dirty", "path", "record_sha256"}`` for an artifact's
    record read from `path`: the commit of the checkout the file is in and
    whether that one file differs from it (None for both outside a
    checkout: a configuration directory that is not a git repository)."""
    commit = dirty = None
    if path:
        directory = os.path.dirname(path)
        commit = _git(directory, "rev-parse", "HEAD")
        if commit:
            status = _git(directory, "status", "--porcelain", "--", os.path.basename(path))
            dirty = None if status is None else bool(status)
    return {"commit": commit, "dirty": dirty, "path": path, "record_sha256": record_sha256(record)}


def _now():
    return datetime.datetime.now(datetime.timezone.utc)


def _parse_time(text):
    try:
        t = datetime.datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


def _move(src, dest):
    """Move `src` to `dest`, replacing it atomically: a rename on the same
    filesystem, else a copy beside `dest` then a rename."""
    try:
        os.replace(src, dest)
    except OSError:
        tmp = f"{dest}.tmp-{os.getpid()}"
        shutil.copyfile(src, tmp)
        os.replace(tmp, dest)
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

    def entry(self, name):
        return self.entries().get(name)

    def files(self, name):
        """The record's files (relative paths)."""
        files = self.record(name).get("files") or []
        return [files] if isinstance(files, str) else list(files)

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

    def sources(self, name):
        """The sources artifact `name` is made from (`source_names`)."""
        return source_names(self.record(name))

    def datacache(self, source):
        """Source `source`'s datacache: the built one when the source is
        built, else just its datacache, built here (no other component, no
        idmap) and kept."""
        group = source_group(self.configs, source)
        cfg = getattr(self.configs, group)[source]
        if cfg.get("datacache") is not None:
            return cfg["datacache"]
        if source not in self._datacaches:
            cls = importObject(cfg.get("datacacheClass", "storage.cache.postgres.DataCache"))
            defaults = (getattr(self.configs, "defaults", {}) or {}).get("cache", {})
            self._datacaches[source] = cls(self.configs.merge_configs(cfg, defaults))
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
            if source_group(self.configs, source) is None:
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
        if source_group(self.configs, source) is None:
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

    def members(self, name):
        """The member artifacts store `name` is compiled from
        (`member_names`), less the disabled ones: a member switched off is
        left out of its stores (`disabled_members`)."""
        return [m for m in member_names(self.record(name)) if not self.disabled(m)]

    def disabled_members(self, name):
        """The members store `name` lists that are disabled, so left out."""
        return [m for m in member_names(self.record(name)) if self.disabled(m)]

    def unconfigured_step(self, kind, other, name):
        """``(why, do)`` for member or input `other` of artifact `name` that
        is not in the configuration: a disabled input (a disabled member is
        left out, never asked about) or a name with no record."""
        if self.disabled(other):
            return (f"{kind} {other} is disabled",
                    f"lux config unset {other} disabled, or take it out of {name}'s {kind}s "
                    f"(lux config edit {name})")
        return (f"{kind} {other} is not configured",
                f"configure {other}, or take it out of {name}'s {kind}s (lux config edit {name})")

    def member_problems(self, name):
        """``[why]`` for each member of store `name` it cannot be built from:
        not configured, or stale at the error level for what is in
        artifacts_dir (never made, a file missing, too old; the member's
        sources are not checked)."""
        return self._needed_problems("member", self.members(name), name)

    def inputs(self, name):
        """The artifacts artifact `name`'s generator reads (`input_names`)."""
        return input_names(self.record(name))

    def input_problems(self, name):
        """``[why]`` for each input of artifact `name` it cannot be made
        from, as `member_problems` for a member."""
        return self._needed_problems("input", self.inputs(name), name)

    def needed_problems(self, name):
        """`member_problems` and `input_problems`: why artifact `name` must
        wait for what it is made from."""
        return self.member_problems(name) + self.input_problems(name)

    def _needed_problems(self, kind, names, name):
        return [why for other in names if (why := self.needed_problem(kind, other, name))]

    def needed_problem(self, kind, other, name):
        """Why artifact `name` cannot be made from its member or input
        (`kind`) `other`, or None."""
        if other not in self.records:
            return self.unconfigured_step(kind, other, name)[0]
        # only its files are read: its sources are its own business
        state = self.stale(other, check_sources=False)
        return f"{kind} {other}: {state[1]}" if state and state[0] == ERROR else None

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
                if store not in wanted and set(needed_names(self.records[store])) & set(wanted):
                    wanted.append(store)
                    added = True
        order, visiting = [], set()

        def visit(n):
            if n in order or n in visiting:
                return
            visiting.add(n)
            for m in needed_names(self.records.get(n)):
                if m in wanted:
                    visit(m)
            order.append(n)
        for n in wanted:
            visit(n)
        return order

    def source_problems(self, name):
        """``[(level, why)]`` for artifact `name`'s sources that it cannot be
        made from (`source_state`), each with what mends it (`said`)."""
        return [(level, said(why, do)) for level, why, do in self.source_steps(name)]

    def source_steps(self, name):
        """`source_problems` as ``[(level, why, do)]`` (`source_step`)."""
        out = []
        for s in self.sources(name):
            _, level, why = self.source_state(s)
            if why:
                out.append((level, why, self.source_step(s, name)))
        return out

    def cannot_make(self, name):
        """`cannot_make_steps` as text: ``[why]``, each with what mends it
        (`said`)."""
        return [said(why, do) for why, do in self.cannot_make_steps(name)]

    def cannot_make_steps(self, name, _seen=None):
        """``[(why, do)]`` making artifact `name` again would fail whatever its
        generator does: a source it is made from not configured or not
        loaded, a member or input not configured, what its generator says
        only something else can mend (`ArtifactGenerator.blockers`: an index
        fed by a load with no rows), or the same of a member's or an
        input's (an artifact is not made when what it is made from is
        not). ``lux build`` refuses on these before its first phase, as its
        artifacts phase cannot mend them. `do` is the command or step that
        mends it (`lux artifact` shows it), or None."""
        seen = set() if _seen is None else _seen
        if name in seen:
            return []
        seen.add(name)
        problems = [(why, do) for level, why, do in self.source_steps(name) if level == ERROR]
        try:
            problems += self.generator_class(name)(self.record(name),
                                                   self.configs).blocker_steps()
        except Exception as e:
            logger.debug(f"artifact {name}: its generator's blockers not read: "
                         f"{type(e).__name__}: {e}")
        for kind, names in (("member", self.members(name)), ("input", self.inputs(name))):
            for other in names:
                if other not in self.records:
                    problems.append(self.unconfigured_step(kind, other, name))
                else:
                    problems += [(f"{kind} {other}: {why}", do)
                                 for why, do in self.cannot_make_steps(other, seen)]
        return problems

    # --- reading -------------------------------------------------------------------

    def file_name(self, name, file=None):
        """`file`, checked to be one of artifact `name`'s files; with no
        `file`, its only one."""
        files = self.files(name)
        if file is None:
            if len(files) != 1:
                raise ArtifactError(f"artifact {name} has {len(files)} files; say which")
            return files[0]
        if file not in files:
            raise ArtifactError(f"{file} is not one of artifact {name}'s files ({', '.join(files)})")
        return file

    def path(self, name, file=None):
        """The path of artifact `name`'s file (`file` for one with several),
        None when it has not been made."""
        path = self.file_path(self.file_name(name, file))
        return path if os.path.isfile(path) else None

    def stale(self, name, entry=None, now=None, check_sources=True):
        """`stale_step` without its step: None when artifact `name` is
        current, else ``(level, why)``."""
        state = self.stale_step(name, entry=entry, now=now, check_sources=check_sources)
        return state[:2] if state else None

    def stale_step(self, name, entry=None, now=None, check_sources=True):
        """None when artifact `name` is current, else ``(level, why, do)``,
        `level` ``error`` or ``warning`` (docs/artifacts.md, "Stale:
        warnings and errors"); an error when there is one. Rows its
        generator left out (the manifest's ``left_out``) are a warning. Without
        `check_sources` its sources' datacaches are not read (a worker
        reading the artifact: the build checked them before it started).
        `do` is what mends it: mostly making it again (``lux artifact --type
        NAME``, what ``--stale`` does), else what has to happen first."""
        rec = self.record(name)
        entry = self.entry(name) if entry is None else entry
        now = now or _now()
        remake = f"lux artifact --type {name}"
        if not entry:
            return (ERROR, "never made", remake)
        missing = [f for f in self.files(name) if not os.path.isfile(self.file_path(f))]
        if missing:
            moved = [f for f in missing if self.old_copy(f)]
            why = f"{', '.join(missing)} missing"
            if moved:
                why += (f" ({', '.join(moved)} is still in {self.directory}: LMDB files are made in "
                        f"{self.lmdb_directory} now, so make it again)")
            return (ERROR, why, remake)
        made = _parse_time(entry.get("generated_at"))
        if made is None:
            return (ERROR, "the manifest does not say when it was made", remake)
        age = (now - made).total_seconds() / 86400
        error_age = rec.get("errorAgeDays")
        if error_age is not None and age > error_age:
            return (ERROR, f"made {age:.0f} days ago, more than its errorAgeDays of {error_age}",
                    remake)
        source_steps = self.source_steps(name) if check_sources else []
        errors = [(why, do) for level, why, do in source_steps if level == ERROR]
        errors += [self.unconfigured_step(kind, m, name)
                   for kind, names in (("member", self.members(name)),
                                       ("input", self.inputs(name)))
                   for m in names if m not in self.records]
        if errors:
            return (ERROR, "; ".join(why for why, _ in errors),
                    "; ".join(dict.fromkeys(do for _, do in errors if do)) or None)

        if entry.get("stand_in"):
            return (WARNING, stand_in_why(entry), f"{remake}, once its generator can run")
        max_age = rec.get("maxAgeDays")
        if max_age is not None and age > max_age:
            return (WARNING, f"made {age:.0f} days ago, more than its maxAgeDays of {max_age}",
                    remake)
        generator = generator_path(rec)
        if generator != entry.get("generator"):
            return (WARNING, f"its generator is now {generator}, not {entry.get('generator')}",
                    remake)
        if record_sha256(rec) != (entry.get("config") or {}).get("record_sha256"):
            return (WARNING, "its configuration record changed since it was made", remake)
        dropped = self.members_dropped(name, entry)
        if dropped:
            return (WARNING, f"compiled with {', '.join(dropped)}, disabled since", remake)
        changed = self.members_changed(name, entry)
        if changed:
            return (WARNING, f"{', '.join(changed)} changed since it was compiled", remake)
        changed = self.inputs_made_since(name, entry)
        if changed:
            return (WARNING, f"input {', '.join(changed)} made again since it was made",
                    remake)
        if check_sources:
            why = self.made_from_changed(name, entry)
            if why:
                return (WARNING, why, remake)
        left_out = entry.get("left_out")
        if left_out:
            first = left_out[0]
            count = entry.get("left_out_count") or len(left_out)
            return (WARNING, f"{count:,} left out when it was made, the first "
                             f"{first.get('origin')}: {first.get('problem')}",
                    f"mend them where they come from (left_out in {self.manifest_path}), "
                    f"then {remake}")
        if source_steps:
            return source_steps[0]
        # a source's index is not stale for newer records: every harvest
        # would make every index again, hours each (Rob, 2026-12-11); `note`
        # says so instead
        if check_sources and not is_index(rec):
            newer = self.newer_sources(name, made)
            if newer:
                return (WARNING, f"{', '.join(newer)} loaded since it was made", remake)
        return None

    def newer_sources(self, name, made):
        """The sources of artifact `name` whose datacaches were written to
        after `made`."""
        return [s for s in self.sources(name) if (self.source_state(s)[0] or made) > made]

    def note(self, name, entry=None):
        """What `lux artifact` says of a current artifact without counting
        it stale: for an index, how much newer its source's datacache is."""
        rec = self.record(name)
        entry = self.entry(name) if entry is None else entry
        made = _parse_time((entry or {}).get("generated_at"))
        if not is_index(rec) or made is None:
            return None
        notes = []
        for s in self.newer_sources(name, made):
            days = (self.source_state(s)[0] - made).total_seconds() / 86400
            notes.append(f"{s}'s datacache {days:.0f} days newer")
        return "; ".join(notes) or None

    def made_from_changed(self, name, entry):
        """Its generator's `changed`: why what artifact `name` was made from
        (a file copied in) changed since `entry`, or None (also when the
        generator cannot be built: the record check says why)."""
        try:
            gen = self.generator_class(name)(self.record(name), self.configs)
            return gen.changed(entry)
        except Exception as e:
            logger.debug(f"artifact {name}: its inputs not checked: {type(e).__name__}: {e}")
            return None

    def versions(self, names=None):
        """``{name: {"generated_at", "md5"}}`` of artifacts `names` (default:
        every configured one made) as the manifest has them now: which
        version of each a store was compiled from, or a build read."""
        entries = self.entries()
        if names is None:
            names = [n for n in sorted(self.records) if n in entries]
        out = {}
        for n in names:
            e = entries.get(n) or {}
            out[n] = {"generated_at": e.get("generated_at"),
                      "md5": [f.get("md5") for f in e.get("files", [])]}
        return out

    def member_versions(self, name):
        """`versions` of store `name`'s members: what the store's entry keeps
        of the members it was compiled from."""
        return self.versions(self.members(name))

    def members_changed(self, name, entry):
        """The members of store `name` whose files changed since the store
        was compiled: their md5s are not the ones the store's `entry` kept
        (in an entry without them, made later than the store). A member made
        again with the same content has not changed."""
        return self._changed_since(self.members(name), entry, "artifacts")

    def members_dropped(self, name, entry):
        """The disabled members of store `name` it was compiled with (in
        `entry`'s ``artifacts``): their rows are in it until it is compiled
        again without them."""
        kept = entry.get("artifacts")
        if not isinstance(kept, dict):
            return []
        return [m for m in self.disabled_members(name) if m in kept]

    def input_versions(self, name):
        """`versions` of artifact `name`'s inputs: what its entry keeps of
        the inputs it was made from."""
        return self.versions(self.inputs(name))

    def inputs_made_since(self, name, entry):
        """The inputs of artifact `name` whose files changed since it was
        made (as `members_changed`, from the entry's ``inputs``)."""
        return self._changed_since(self.inputs(name), entry, "inputs")

    def _changed_since(self, names, entry, key):
        if not names:
            return []
        kept = entry.get(key) if isinstance(entry.get(key), dict) else None
        changed = []
        for m, now in self.versions(names).items():
            if now["generated_at"] is None:
                continue
            if kept is not None:
                if (kept.get(m) or {}).get("md5") != now["md5"]:
                    changed.append(m)
            elif (_parse_time(now["generated_at"]) or _now()) > \
                    (_parse_time(entry.get("generated_at")) or _now()):
                changed.append(m)
        return changed

    def status(self, now=None):
        """A row per configured artifact, then per manifest entry with no
        record: ``{"name", "configured", "files", "rows", "generated_at",
        "age_days", "max_age_days", "error_age_days", "sources", "level",
        "stale", "do", "blocked"}``; `level` is ``error``, ``warning`` or None
        (current), `stale` why and `do` what mends it (`stale_step`);
        `blocked` is ``[{"why", "do", "via"}]``, why making a stale one again
        cannot mend it (`cannot_make_steps`; ``[]`` when it can, or it is
        current), `via` the member or input it comes from, or None."""
        entries = self.entries()
        now = now or _now()
        rows = []
        for name in sorted(set(self.records) | set(entries)):
            entry = entries.get(name)
            rec = self.records.get(name)
            made = _parse_time((entry or {}).get("generated_at"))
            counts = [f.get("rows") for f in (entry or {}).get("files", [])]
            row = {
                "name": name, "configured": rec is not None,
                "files": self.files(name) if rec is not None
                else [f.get("path") for f in (entry or {}).get("files", [])],
                "rows": sum(c for c in counts if c is not None) if any(c is not None for c in counts)
                else None,
                "generated_at": (entry or {}).get("generated_at"),
                "age_days": round((now - made).total_seconds() / 86400, 1) if made else None,
                "max_age_days": (rec or {}).get("maxAgeDays"),
                "error_age_days": (rec or {}).get("errorAgeDays"),
                "sources": source_names(rec) if rec is not None else [],
                "artifacts": self.members(name) if rec is not None else [],
                "inputs": input_names(rec),
            }
            if rec is None:
                state = (WARNING, "no configuration record",
                         f"configure it, or take its entry out of {self.manifest_path}")
            else:
                try:
                    state = self.stale_step(name, entry=entry or {}, now=now)
                except ArtifactError as e:
                    state = (ERROR, str(e), f"lux config check {name}")
            row["level"], row["stale"], row["do"] = state if state else (None, None, None)
            row["blocked"] = []
            if rec is not None and row["level"]:
                row["blocked"] = [{"why": why, "do": do, "via": self._via(name, why)}
                                  for why, do in self.cannot_make_steps(name)]
            row["derived_from"] = (rec or {}).get("derived_from")
            row["load_rows"] = None
            if rec is not None and is_index(rec):
                from .indexes import load_rows_status
                try:
                    row["load_rows"] = load_rows_status(self.configs, rec)
                except Exception as e:
                    logger.debug(f"artifact {name}: its load rows not read: "
                                 f"{type(e).__name__}: {e}")
            row["note"] = None
            if rec is not None and entry and row["level"] is None:
                try:
                    row["note"] = self.note(name, entry)
                except Exception as e:
                    logger.debug(f"artifact {name}: no note: {type(e).__name__}: {e}")
            rows.append(row)
        return rows

    def _via(self, name, why):
        """The member or input of artifact `name` a `cannot_make_steps`
        reason comes from (``member <m>: ...``), or None for its own."""
        for kind, names in (("member", self.members(name)), ("input", self.inputs(name))):
            for other in names:
                if why.startswith(f"{kind} {other}: "):
                    return other
        return None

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
        lists, and no row count down by more than its ``maxShrink`` unless
        `force`), move each into place and update the artifact's manifest
        entry. A store's `members` (`member_versions`) go into the entry as
        ``artifacts``, and the `inputs` it read (`input_versions`) as
        ``inputs``; `made_from` (what the generator read, when the run
        chose it: the sheet, or a file instead) as ``from``; `left_out`
        (what the generator read and did not use, and why) as ``left_out``
        (the first `LEFT_OUT_KEPT`, with ``left_out_count`` when there were
        more), a warning (`stale`) until it is made without any; `stand_in`
        marks files its generator did not make (`stand_in`); `md5s`
        (``{relative path: md5}``) are the files' md5s when what wrote them
        took them, so a file of tens of gigabytes is not read again here (a
        source's index: `storage.lmdb.index_build.merge_index`). Returns the
        entry. Raises `ArtifactError`,
        leaving the previous files and entry, when a check fails."""
        rec = self.record(name)
        want = self.files(name)
        if set(files) != set(want):
            raise ArtifactError(f"artifact {name} has the files {', '.join(want)}, "
                                f"not {', '.join(sorted(files))}")
        for rel in want:
            problem = file_problem(rel)
            if problem:
                raise ArtifactError(f"artifact {name}: {problem}")
            if not os.path.isfile(files[rel][0]):
                raise ArtifactError(f"artifact {name}: {rel} was not written ({files[rel][0]})")

        old = {f.get("path"): f for f in (self.entry(name) or {}).get("files", [])}
        shrink = rec.get("maxShrink")
        shrink = DEFAULT_MAX_SHRINK if shrink is None else shrink
        for rel in want:
            rows = files[rel][1]
            before = old.get(rel, {}).get("rows")
            if not force and rows is not None and before and rows < before * (1 - shrink):
                raise ShrinkError(
                    f"artifact {name}: {rel} has {rows:,} rows, down from {before:,}, more than "
                    f"its maxShrink of {shrink:.0%}; --force replaces it anyway")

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

        # a source's index: the source record's file
        origins = getattr(self.configs, "record_origins", {}) or {}
        origin = origins.get(name) or origins.get(rec.get("derived_from")) or {}
        entry = {
            "generator": generator or generator_path(rec),
            "generated_at": _now().isoformat(timespec="seconds"),
            "seconds": None if seconds is None else round(seconds, 1),
            "files": described,
            "code": code_version(),
            "config": config_version(origin.get("path"), rec),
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
                tmp = f"{self.manifest_path}.tmp-{os.getpid()}"
                with open(tmp, "w", encoding="utf-8") as fh:
                    json.dump(manifest, fh, indent=2, sort_keys=True, ensure_ascii=False)
                    fh.write("\n")
                os.replace(tmp, self.manifest_path)
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    def generator_class(self, name):
        """The class of artifact `name`'s generator, imported."""
        path = generator_path(self.record(name))
        if not path:
            raise ArtifactError(f"artifact {name} has no generatorClass and nothing to download "
                                f"(input_files, remoteDumpFile or downloaderClass)")
        try:
            return importObject(path)
        except Exception as e:
            raise ArtifactError(f"artifact {name}: generatorClass {path}: {type(e).__name__}: {e}")

    def generator(self, name, progress=null_progress, params=None):
        """Artifact `name`'s generator, built (nothing opened). Refuses
        before anything runs when a source it is made from is not
        configured or its datacache is empty, or a member or input is not
        configured, never made or an error; a store's generator gets its
        members' generators (built the same way, their sources not checked:
        only their made files are read) and files, and every generator its
        inputs' files (``{name: {relative path: path}}``)."""
        rec = self.record(name)
        cls = self.generator_class(name)
        names = self.sources(name)
        problems = [why for _, why in self.source_problems(name)]
        if problems:
            raise ArtifactError(f"artifact {name} is made from {', '.join(names)}: "
                                f"{'; '.join(problems)}")
        problems = self.member_problems(name)
        if problems:
            raise ArtifactError(f"store {name} cannot be compiled: {'; '.join(problems)}; make "
                                f"its members first: lux artifact --type "
                                f"{','.join(self.members(name))}")
        problems = self.input_problems(name)
        if problems:
            raise ArtifactError(f"artifact {name} cannot be made: {'; '.join(problems)}; make "
                                f"its inputs first: lux artifact --type "
                                f"{','.join(self.inputs(name))}")
        sources = {s: getattr(self.configs, source_group(self.configs, s))[s] for s in names}
        members = {}
        for m in self.members(name):
            mcls = self.generator_class(m)
            files = {rel: self.file_path(rel) for rel in self.files(m)}
            members[m] = (mcls(self.record(m), self.configs, progress=progress), files)
        inputs = {i: {rel: self.file_path(rel) for rel in self.files(i)} for i in self.inputs(name)}
        return cls(rec, self.configs, progress=progress, sources=sources, members=members,
                   params=params, inputs=inputs)

    def make(self, name, force=False, progress=null_progress, params=None):
        """Make artifact `name` again: run its generator into a temporary
        directory beside its files (``artifacts_dir``, or for one whose files
        are all LMDB, ``lmdb_directory``) and `set` what it wrote. `params` go
        to the generator for this run (``lux artifact --read``). Returns the
        manifest entry. The temporary directory goes, whatever happens."""
        gen = self.generator(name, progress=progress, params=params)
        members = self.member_versions(name) if member_names(self.record(name)) else None
        inputs = self.input_versions(name) if self.inputs(name) else None
        # beside where the files go, so moving them in is a rename: an
        # artifact all LMDB (a store) under indexes_dir
        homes = {self.home(rel) for rel in self.files(name)}
        parent = homes.pop() if len(homes) == 1 else self.directory
        os.makedirs(parent, exist_ok=True)
        tmp = tempfile.mkdtemp(prefix=f".tmp-{name}-{os.getpid()}-", dir=parent)
        try:
            start = time.time()
            logger.info(f"making artifact {name} with {type(gen).__name__}")
            rows = gen.generate(tmp) or {}
            files = {rel: (os.path.join(tmp, rel), rows.get(rel)) for rel in self.files(name)}
            return self.set(name, files, generator=generator_path(self.record(name)),
                            seconds=time.time() - start, force=force, members=members,
                            inputs=inputs, made_from=getattr(gen, "made_from", None),
                            left_out=getattr(gen, "left_out", None),
                            md5s=getattr(gen, "md5s", None))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def stand_in(self, name, paths, force=False):
        """Publish existing files as artifact `name` without running its
        generator (module docstring, "stand-in"): `paths` is ``{relative
        path: file}``, one for each of the record's files. Each is copied
        beside where it goes and `set` (row counts and the shrink check as
        for a made artifact), its entry's ``from`` the files' paths, md5s
        and modification times. Not for a store: compile it from its
        members. Returns the entry; the files given are left as they were."""
        if member_names(self.record(name)):
            raise ArtifactError(f"artifact {name} is a store, compiled from "
                                f"{', '.join(self.members(name))}: make it, not from a file")
        want = self.files(name)
        if set(paths) != set(want):
            raise ArtifactError(f"artifact {name} has the files {', '.join(want)}: give a file "
                                f"for each, not {', '.join(sorted(paths)) or 'none'}")
        for rel, path in paths.items():
            if not os.path.isfile(path):
                raise ArtifactError(f"artifact {name}: {rel}: {path} is not a file")
        homes = {self.home(rel) for rel in want}
        parent = homes.pop() if len(homes) == 1 else self.directory
        os.makedirs(parent, exist_ok=True)
        tmp = tempfile.mkdtemp(prefix=f".tmp-{name}-{os.getpid()}-", dir=parent)
        try:
            files, made_from = {}, {}
            for rel, path in paths.items():
                dest = os.path.join(tmp, rel)
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                shutil.copy2(path, dest)
                files[rel] = (dest, self.stand_in_rows(name, dest))
                made_from[rel] = {
                    "path": os.path.abspath(path), "md5": md5_file(dest),
                    "modified": datetime.datetime.fromtimestamp(
                        os.path.getmtime(path), datetime.timezone.utc).isoformat(timespec="seconds")}
            logger.warning(f"artifact {name}: published from "
                           f"{', '.join(f['path'] for f in made_from.values())}, not made by its "
                           f"generator; a warning until it is")
            return self.set(name, files, generator=generator_path(self.record(name)), force=force,
                            made_from={"files": made_from}, stand_in=True)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def stand_in_rows(self, name, path):
        """The rows of a stand-in's file: an index's entries (which checks it
        is a single-file LMDB: an LMDB directory's ``data.mdb`` is one), else
        `file_rows`."""
        if not is_index(self.record(name)):
            return file_rows(path)
        from lux_pipeline.storage.lmdb.index_build import index_entries
        try:
            return index_entries(path)
        except Exception as e:
            raise ArtifactError(f"index {name}: {path} is not an LMDB file: {type(e).__name__}: {e}")


def stand_in_why(entry):
    """What `ArtifactCache.stale` says of a stand-in's `entry`."""
    files = ((entry.get("from") or {}).get("files") or {}).values()
    said = ", ".join(f"{f.get('path')} (changed {str(f.get('modified') or '?')[:10]})"
                     for f in files) or "files"
    return f"a stand-in, published from {said}, not made by its generator"
