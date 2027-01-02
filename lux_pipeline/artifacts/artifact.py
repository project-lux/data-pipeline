"""`Artifact`: one artifact of an `ArtifactCache`, its record, manifest entry
and state (docs/artifacts.md, "The cache and the manifest").

Built by `ArtifactCache.artifact(name)`: it holds the configuration record,
its `ArtifactRecord` and the manifest entry, each read once, and answers
every question about that one artifact from them: where its files are,
whether it is stale and what mends it, what stops it being made, and making
it. The directory, the manifest and the sources' datacaches stay the
cache's.

`stale` says whether an artifact is current, or stale at one of two levels
("Stale: warnings and errors"): an **error** (never made, a file missing,
older than its record's ``errorAgeDays``, a source in its ``sources`` not
configured or with an empty datacache), which stops ``lux build`` and fails
``lux testinstall``, or a **warning** (older than ``maxAgeDays``, its record
or generator changed since it was made, a source loaded since, a file it
copies changed: `ArtifactGenerator.changed`, a stand-in), which says to
make it again. A new code commit alone does not make it stale. Built with
``check_sources=False`` (a worker reading the artifact: the build checked
them before it started), its sources' datacaches are not read.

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
never made or an error, and `ArtifactCache.make_order` puts members before
their stores and a member's stores after it.

An artifact's ``inputs`` are artifacts its generator reads but is not
compiled from (``place_parentheticals`` reads LCNAF's and LCSH's label
indexes): the same, except that the generator gets their files
(``self.inputs``), not their generators. Not configured is an error; one
made again since the artifact was (its md5s, kept in the entry's
``inputs``) a warning; `make` refuses while one is never made or an error;
`make_order` puts inputs first and adds what reads them after. A
disabled input is not left out (the generator reads its files): it is an
error, as one not configured.

An `Artifact` answers from the manifest as it was when it first read it:
build one for each question (``cache.artifact(name).stale()``), not one to
keep. The members and inputs it asks about share that reading, and each is
built once (`ArtifactCache.status` builds them all over one reading).
`make` and `stand_in` read it again, before and after they write.
"""

import datetime
import logging
import os
import shutil
import tempfile
import time

from lux_pipeline.process.utils.checkout import Checkout
from lux_pipeline.process.utils.io import md5_file
from lux_pipeline.process.utils.objects import importObject, roots_of
from lux_pipeline.progress import null_progress

from .base import ArtifactError, file_rows, said
from .record import ArtifactRecord

logger = logging.getLogger("lux_pipeline")

ERROR, WARNING = "error", "warning"


def now_utc():
    return datetime.datetime.now(datetime.timezone.utc)


def parse_time(text):
    try:
        t = datetime.datetime.fromisoformat(text)
    except (TypeError, ValueError):
        return None
    return t if t.tzinfo else t.replace(tzinfo=datetime.timezone.utc)


class Artifact:
    """Artifact `name` of `cache`: its configuration `record` (None only for
    a manifest entry with no record, which `ArtifactCache.status` lists),
    read once as an `ArtifactRecord`, and its manifest `entry` (read from
    `manifest`, the manifest as `ArtifactCache.entries` read it, when not
    given; that is read on first use when not given either). `now` is the
    time the ages count to (default: when asked); without `check_sources`
    its sources' datacaches are not read. `others` (``{name: Artifact}``)
    is shared by the artifacts asked about together, so each is built once.
    Reads nothing when built."""

    def __init__(self, cache, name, record, entry=None, check_sources=True, now=None,
                 manifest=None, others=None):
        self.cache = cache
        self.configs = cache.configs
        self.name = name
        self.record = record
        self.artifact_record = ArtifactRecord(record, roots_of(self.configs))
        self.check_sources = check_sources
        self.now = now
        self._entry = entry
        self._manifest = manifest
        self._others = {} if others is None else others

    def __repr__(self):
        return f"<Artifact {self.name}>"

    # --- the record and the entry ------------------------------------------------------

    @property
    def manifest(self):
        """The manifest (``{name: entry}``), read once."""
        if self._manifest is None:
            self._manifest = self.cache.entries()
        return self._manifest

    @property
    def entry(self):
        """Its manifest entry, None when it has not been made."""
        return self.manifest.get(self.name) if self._entry is None else self._entry

    @property
    def configured(self):
        return self.record is not None

    @property
    def files(self):
        """The record's files (relative paths)."""
        return self.artifact_record.files

    @property
    def sources(self):
        """The sources it is made from (`ArtifactRecord.sources`)."""
        return self.artifact_record.sources

    @property
    def members(self):
        """The member artifacts a store is compiled from
        (`ArtifactRecord.members`), less the disabled ones: a member switched
        off is left out of its stores (`disabled_members`)."""
        return [m for m in self.artifact_record.members if not self.cache.disabled(m)]

    @property
    def disabled_members(self):
        """The members a store lists that are disabled, so left out."""
        return [m for m in self.artifact_record.members if self.cache.disabled(m)]

    @property
    def inputs(self):
        """The artifacts its generator reads (`ArtifactRecord.inputs`)."""
        return self.artifact_record.inputs

    @property
    def is_index(self):
        return self.artifact_record.is_index

    @property
    def generator(self):
        """The path of its generator (`ArtifactRecord.generator`)."""
        return self.artifact_record.generator

    @property
    def sha256(self):
        return self.artifact_record.sha256

    def _other(self, name, check_sources=None, manifest=None):
        """The `Artifact` of member or input `name`, built once among those
        asked about together; `check_sources` None when what is asked does
        not depend on it. It shares this one's reading of the manifest, or
        `manifest`."""
        known = self._others.get(name)
        if known is not None and check_sources in (None, known.check_sources):
            return known
        other = Artifact(self.cache, name, self.cache.record(name),
                         check_sources=True if check_sources is None else check_sources,
                         manifest=manifest if manifest is not None else self._manifest,
                         others=self._others)
        self._others.setdefault(name, other)
        return other

    def _forget(self):
        """Forget what was read of the manifest: making changes it."""
        self._entry = None
        self._manifest = None
        self._others = {}

    # --- reading -------------------------------------------------------------------

    def file_name(self, file=None):
        """`file`, checked to be one of its files; with no `file`, its only
        one."""
        files = self.files
        if file is None:
            if len(files) != 1:
                raise ArtifactError(f"artifact {self.name} has {len(files)} files; say which")
            return files[0]
        if file not in files:
            raise ArtifactError(f"{file} is not one of artifact {self.name}'s files "
                                f"({', '.join(files)})")
        return file

    def path(self, file=None):
        """The path of its file (`file` for one with several), None when it
        has not been made."""
        path = self.cache.file_path(self.file_name(file))
        return path if os.path.isfile(path) else None

    # --- what it is made from ------------------------------------------------------

    def unconfigured_step(self, kind, other):
        """``(why, do)`` for its member or input `other` that is not in the
        configuration: a disabled input (a disabled member is left out,
        never asked about) or a name with no record."""
        name = self.name
        if self.cache.disabled(other):
            return (f"{kind} {other} is disabled",
                    f"lux config unset {other} disabled, or take it out of {name}'s {kind}s "
                    f"(lux config edit {name})")
        return (f"{kind} {other} is not configured",
                f"configure {other}, or take it out of {name}'s {kind}s (lux config edit {name})")

    def member_problems(self):
        """``[why]`` for each member of a store it cannot be built from: not
        configured, or stale at the error level for what is in artifacts_dir
        (never made, a file missing, too old; the member's sources are not
        checked)."""
        return self._needed_problems("member", self.members)

    def input_problems(self):
        """``[why]`` for each input it cannot be made from, as
        `member_problems` for a member."""
        return self._needed_problems("input", self.inputs)

    def needed_problems(self):
        """`member_problems` and `input_problems`: why it must wait for what
        it is made from."""
        return self.member_problems() + self.input_problems()

    def _needed_problems(self, kind, names):
        return [why for other in names if (why := self.needed_problem(kind, other))]

    def needed_problem(self, kind, other):
        """Why it cannot be made from its member or input (`kind`) `other`,
        or None."""
        if other not in self.cache.records:
            return self.unconfigured_step(kind, other)[0]
        # only its files are read: its sources are its own business
        state = self._other(other, check_sources=False, manifest=self.manifest).stale()
        return f"{kind} {other}: {state[1]}" if state and state[0] == ERROR else None

    def source_problems(self):
        """``[(level, why)]`` for its sources that it cannot be made from
        (`ArtifactCache.source_state`), each with what mends it (`said`)."""
        return [(level, said(why, do)) for level, why, do in self.source_steps()]

    def source_steps(self):
        """`source_problems` as ``[(level, why, do)]``
        (`ArtifactCache.source_step`)."""
        out = []
        for s in self.sources:
            _, level, why = self.cache.source_state(s)
            if why:
                out.append((level, why, self.cache.source_step(s, self.name)))
        return out

    def cannot_make(self):
        """`cannot_make_steps` as text: ``[why]``, each with what mends it
        (`said`)."""
        return [said(why, do) for why, do in self.cannot_make_steps()]

    def cannot_make_steps(self, _seen=None):
        """``[(why, do)]`` making it again would fail whatever its generator
        does: a source it is made from not configured or not loaded, a
        member or input not configured, what its generator says only
        something else can mend (`ArtifactGenerator.blockers`: an index fed
        by a load with no rows), or the same of a member's or an input's (an
        artifact is not made when what it is made from is not). ``lux
        build`` refuses on these before its first phase, as its artifacts
        phase cannot mend them. `do` is the command or step that mends it
        (`lux artifact` shows it), or None."""
        seen = set() if _seen is None else _seen
        if self.name in seen:
            return []
        seen.add(self.name)
        problems = [(why, do) for level, why, do in self.source_steps() if level == ERROR]
        try:
            problems += self.generator_class()(self.record, self.configs).blocker_steps()
        except Exception as e:
            logger.debug(f"artifact {self.name}: its generator's blockers not read: "
                         f"{type(e).__name__}: {e}")
        for kind, names in (("member", self.members), ("input", self.inputs)):
            for other in names:
                if other not in self.cache.records:
                    problems.append(self.unconfigured_step(kind, other))
                else:
                    problems += [(f"{kind} {other}: {why}", do)
                                 for why, do in self._other(other).cannot_make_steps(seen)]
        return problems

    def _via(self, why):
        """The member or input a `cannot_make_steps` reason comes from
        (``member <m>: ...``), or None for its own."""
        for kind, names in (("member", self.members), ("input", self.inputs)):
            for other in names:
                if why.startswith(f"{kind} {other}: "):
                    return other
        return None

    # --- stale -----------------------------------------------------------------------

    def stale(self):
        """`stale_step` without its step: None when it is current, else
        ``(level, why)``."""
        state = self.stale_step()
        return state[:2] if state else None

    def stale_step(self):
        """None when it is current, else ``(level, why, do)``, `level`
        ``error`` or ``warning`` (docs/artifacts.md, "Stale: warnings and
        errors"); an error when there is one. Rows its generator left out
        (the manifest's ``left_out``) are a warning. Without `check_sources`
        its sources' datacaches are not read (a worker reading the artifact:
        the build checked them before it started). `do` is what mends it:
        mostly making it again (``lux artifact --type NAME``, what
        ``--stale`` does), else what has to happen first."""
        name, rec, cache = self.name, self.record, self.cache
        entry = self.entry
        now = self.now or now_utc()
        remake = f"lux artifact --type {name}"
        if not entry:
            return (ERROR, "never made", remake)
        missing = [f for f in self.files if not os.path.isfile(cache.file_path(f))]
        if missing:
            moved = [f for f in missing if cache.old_copy(f)]
            why = f"{', '.join(missing)} missing"
            if moved:
                why += (f" ({', '.join(moved)} is still in {cache.directory}: LMDB files are made "
                        f"in {cache.lmdb_directory} now, so make it again)")
            return (ERROR, why, remake)
        made = parse_time(entry.get("generated_at"))
        if made is None:
            return (ERROR, "the manifest does not say when it was made", remake)
        age = (now - made).total_seconds() / 86400
        error_age = rec.get("errorAgeDays")
        if error_age is not None and age > error_age:
            return (ERROR, f"made {age:.0f} days ago, more than its errorAgeDays of {error_age}",
                    remake)
        source_steps = self.source_steps() if self.check_sources else []
        errors = [(why, do) for level, why, do in source_steps if level == ERROR]
        errors += [self.unconfigured_step(kind, m)
                   for kind, names in (("member", self.members), ("input", self.inputs))
                   for m in names if m not in cache.records]
        if errors:
            return (ERROR, "; ".join(why for why, _ in errors),
                    "; ".join(dict.fromkeys(do for _, do in errors if do)) or None)

        if entry.get("stand_in"):
            return (WARNING, stand_in_why(entry), f"{remake}, once its generator can run")
        max_age = rec.get("maxAgeDays")
        if max_age is not None and age > max_age:
            return (WARNING, f"made {age:.0f} days ago, more than its maxAgeDays of {max_age}",
                    remake)
        generator = self.generator
        if generator != entry.get("generator"):
            return (WARNING, f"its generator is now {generator}, not {entry.get('generator')}",
                    remake)
        if self.sha256 != (entry.get("config") or {}).get("record_sha256"):
            return (WARNING, "its configuration record changed since it was made", remake)
        dropped = self.members_dropped()
        if dropped:
            return (WARNING, f"compiled with {', '.join(dropped)}, disabled since", remake)
        changed = self.members_changed()
        if changed:
            return (WARNING, f"{', '.join(changed)} changed since it was compiled", remake)
        changed = self.inputs_made_since()
        if changed:
            return (WARNING, f"input {', '.join(changed)} made again since it was made",
                    remake)
        if self.check_sources:
            why = self.made_from_changed()
            if why:
                return (WARNING, why, remake)
        left_out = entry.get("left_out")
        if left_out:
            first = left_out[0]
            count = entry.get("left_out_count") or len(left_out)
            return (WARNING, f"{count:,} left out when it was made, the first "
                             f"{first.get('origin')}: {first.get('problem')}",
                    f"mend them where they come from (left_out in {cache.manifest_path}), "
                    f"then {remake}")
        if source_steps:
            return source_steps[0]
        # a source's index is not stale for newer records: every harvest
        # would make every index again, hours each (Rob, 2026-12-11); `note`
        # says so instead
        if self.check_sources and not self.is_index:
            newer = self.newer_sources(made)
            if newer:
                return (WARNING, f"{', '.join(newer)} loaded since it was made", remake)
        return None

    def newer_sources(self, made):
        """Its sources whose datacaches were written to after `made`."""
        return [s for s in self.sources if (self.cache.source_state(s)[0] or made) > made]

    def note(self):
        """What `lux artifact` says of a current artifact without counting
        it stale: for an index, how much newer its source's datacache is."""
        made = parse_time((self.entry or {}).get("generated_at"))
        if not self.is_index or made is None:
            return None
        notes = []
        for s in self.newer_sources(made):
            days = (self.cache.source_state(s)[0] - made).total_seconds() / 86400
            notes.append(f"{s}'s datacache {days:.0f} days newer")
        return "; ".join(notes) or None

    def made_from_changed(self):
        """Its generator's `changed`: why what it was made from (a file
        copied in) changed since its entry, or None (also when the generator
        cannot be built: the record check says why)."""
        try:
            gen = self.generator_class()(self.record, self.configs)
            return gen.changed(self.entry)
        except Exception as e:
            logger.debug(f"artifact {self.name}: its inputs not checked: {type(e).__name__}: {e}")
            return None

    def member_versions(self):
        """`ArtifactCache.versions` of a store's members: what the store's
        entry keeps of the members it was compiled from."""
        return self.cache.versions(self.members, self.manifest)

    def members_changed(self):
        """The members of a store whose files changed since the store was
        compiled: their md5s are not the ones the store's entry kept (in an
        entry without them, made later than the store). A member made again
        with the same content has not changed."""
        return self._changed_since(self.members, "artifacts")

    def members_dropped(self):
        """The disabled members of a store it was compiled with (in its
        entry's ``artifacts``): their rows are in it until it is compiled
        again without them."""
        kept = self.entry.get("artifacts")
        if not isinstance(kept, dict):
            return []
        return [m for m in self.disabled_members if m in kept]

    def input_versions(self):
        """`ArtifactCache.versions` of its inputs: what its entry keeps of
        the inputs it was made from."""
        return self.cache.versions(self.inputs, self.manifest)

    def inputs_made_since(self):
        """Its inputs whose files changed since it was made (as
        `members_changed`, from the entry's ``inputs``)."""
        return self._changed_since(self.inputs, "inputs")

    def _changed_since(self, names, key):
        if not names:
            return []
        entry = self.entry
        kept = entry.get(key) if isinstance(entry.get(key), dict) else None
        changed = []
        for m, now in self.cache.versions(names, self.manifest).items():
            if now["generated_at"] is None:
                continue
            if kept is not None:
                if (kept.get(m) or {}).get("md5") != now["md5"]:
                    changed.append(m)
            elif (parse_time(now["generated_at"]) or now_utc()) > \
                    (parse_time(entry.get("generated_at")) or now_utc()):
                changed.append(m)
        return changed

    def status_row(self):
        """Its row of `ArtifactCache.status`: ``{"name", "configured",
        "files", "rows", "generated_at", "age_days", "max_age_days",
        "error_age_days", "sources", "artifacts", "inputs", "level",
        "stale", "do", "blocked", "derived_from", "load_rows", "note"}``."""
        name, rec, entry = self.name, self.record, self.entry
        now = self.now or now_utc()
        made = parse_time((entry or {}).get("generated_at"))
        counts = [f.get("rows") for f in (entry or {}).get("files", [])]
        row = {
            "name": name, "configured": rec is not None,
            "files": self.files if rec is not None
            else [f.get("path") for f in (entry or {}).get("files", [])],
            "rows": sum(c for c in counts if c is not None) if any(c is not None for c in counts)
            else None,
            "generated_at": (entry or {}).get("generated_at"),
            "age_days": round((now - made).total_seconds() / 86400, 1) if made else None,
            "max_age_days": (rec or {}).get("maxAgeDays"),
            "error_age_days": (rec or {}).get("errorAgeDays"),
            "sources": self.sources,
            "artifacts": self.members if rec is not None else [],
            "inputs": self.inputs,
        }
        if rec is None:
            state = (WARNING, "no configuration record",
                     f"configure it, or take its entry out of {self.cache.manifest_path}")
        else:
            try:
                state = self.stale_step()
            except ArtifactError as e:
                state = (ERROR, str(e), f"lux config check {name}")
        row["level"], row["stale"], row["do"] = state if state else (None, None, None)
        row["blocked"] = []
        if rec is not None and row["level"]:
            row["blocked"] = [{"why": why, "do": do, "via": self._via(why)}
                              for why, do in self.cannot_make_steps()]
        row["derived_from"] = (rec or {}).get("derived_from")
        row["load_rows"] = None
        if self.is_index:
            from .indexes import latest_load_rows
            try:
                loaded = latest_load_rows(self.configs, rec["derived_from"], rec.get("index"))
                if loaded is not None:
                    row["load_rows"] = {"run": loaded.run, "bytes": loaded.size,
                                        "slices": loaded.slices}
            except Exception as e:
                logger.debug(f"artifact {name}: its load rows not read: "
                             f"{type(e).__name__}: {e}")
        row["note"] = None
        if rec is not None and entry and row["level"] is None:
            try:
                row["note"] = self.note()
            except Exception as e:
                logger.debug(f"artifact {name}: no note: {type(e).__name__}: {e}")
        return row

    # --- making --------------------------------------------------------------------

    def record_version(self):
        """``{"commit", "dirty", "path", "record_sha256"}`` of its record: the
        file it was read from (a source's index: the source record's), and
        the commit of the checkout that is in and whether that one file
        differs from it (None for both when the configuration is not in
        one)."""
        origins = getattr(self.configs, "record_origins", {}) or {}
        path = (origins.get(self.name) or origins.get(self.record.get("derived_from"))
                or {}).get("path")
        version = Checkout(os.path.dirname(path)).version(os.path.basename(path)) if path \
            else {"commit": None, "dirty": None}
        return {**version, "path": path, "record_sha256": self.sha256}

    def generator_class(self):
        """The class of its generator, imported."""
        path = self.generator
        if not path:
            raise ArtifactError(f"artifact {self.name} has no generatorClass and nothing to "
                                f"download (input_files, remoteDumpFile or downloaderClass)")
        try:
            return importObject(path, roots_of(self.configs))
        except Exception as e:
            raise ArtifactError(f"artifact {self.name}: generatorClass {path}: "
                                f"{type(e).__name__}: {e}")

    def build_generator(self, progress=null_progress, params=None):
        """Its generator, built (nothing opened). Refuses before anything
        runs when a source it is made from is not configured or its
        datacache is empty, or a member or input is not configured, never
        made or an error; a store's generator gets its members' generators
        (built the same way, their sources not checked: only their made
        files are read) and files, and every generator its inputs' files
        (``{name: {relative path: path}}``)."""
        name = self.name
        cls = self.generator_class()
        names = self.sources
        problems = [why for _, why in self.source_problems()]
        if problems:
            raise ArtifactError(f"artifact {name} is made from {', '.join(names)}: "
                                f"{'; '.join(problems)}")
        problems = self.member_problems()
        if problems:
            raise ArtifactError(f"store {name} cannot be compiled: {'; '.join(problems)}; make "
                                f"its members first: lux artifact --type "
                                f"{','.join(self.members)}")
        problems = self.input_problems()
        if problems:
            raise ArtifactError(f"artifact {name} cannot be made: {'; '.join(problems)}; make "
                                f"its inputs first: lux artifact --type "
                                f"{','.join(self.inputs)}")
        sources = {s: self.configs.source_config(s) for s in names}
        members = {}
        for m in self.members:
            member = self._other(m)
            files = {rel: self.cache.file_path(rel) for rel in member.files}
            members[m] = (member.generator_class()(member.record, self.configs, progress=progress),
                          files)
        inputs = {i: {rel: self.cache.file_path(rel) for rel in self._other(i).files}
                  for i in self.inputs}
        return cls(self.record, self.configs, progress=progress, sources=sources,
                   members=members, params=params, inputs=inputs)

    def _temporary_parent(self):
        """Where its temporary directory goes: beside where the files go, so
        moving them in is a rename (an artifact all LMDB, a store, under
        indexes_dir)."""
        homes = {self.cache.home(rel) for rel in self.files}
        parent = homes.pop() if len(homes) == 1 else self.cache.directory
        os.makedirs(parent, exist_ok=True)
        return parent

    def make(self, force=False, progress=null_progress, params=None):
        """Make it again: run its generator into a temporary directory
        beside its files (``artifacts_dir``, or for one whose files are all
        LMDB, ``lmdb_directory``) and `ArtifactCache.set` what it wrote.
        `params` go to the generator for this run (``lux artifact
        --read``). Returns the manifest entry. The temporary directory goes,
        whatever happens."""
        name = self.name
        self._forget()
        gen = self.build_generator(progress=progress, params=params)
        members = self.member_versions() if self.artifact_record.members else None
        inputs = self.input_versions() if self.inputs else None
        tmp = tempfile.mkdtemp(prefix=f".tmp-{name}-{os.getpid()}-", dir=self._temporary_parent())
        try:
            start = time.time()
            logger.info(f"making artifact {name} with {type(gen).__name__}")
            rows = gen.generate(tmp) or {}
            files = {rel: (os.path.join(tmp, rel), rows.get(rel)) for rel in self.files}
            return self.cache.set(name, files, generator=self.generator,
                                  seconds=time.time() - start, force=force, members=members,
                                  inputs=inputs, made_from=getattr(gen, "made_from", None),
                                  left_out=getattr(gen, "left_out", None),
                                  md5s=getattr(gen, "md5s", None))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
            self._forget()

    def stand_in(self, paths, force=False):
        """Publish existing files as it without running its generator
        (module docstring, "stand-in"): `paths` is ``{relative path:
        file}``, one for each of the record's files. Each is copied beside
        where it goes and `ArtifactCache.set` (row counts and the shrink
        check as for a made artifact), its entry's ``from`` the files'
        paths, md5s and modification times. Not for a store: compile it from
        its members. Returns the entry; the files given are left as they
        were."""
        name = self.name
        if self.artifact_record.members:
            raise ArtifactError(f"artifact {name} is a store, compiled from "
                                f"{', '.join(self.members)}: make it, not from a file")
        want = self.files
        if set(paths) != set(want):
            raise ArtifactError(f"artifact {name} has the files {', '.join(want)}: give a file "
                                f"for each, not {', '.join(sorted(paths)) or 'none'}")
        for rel, path in paths.items():
            if not os.path.isfile(path):
                raise ArtifactError(f"artifact {name}: {rel}: {path} is not a file")
        tmp = tempfile.mkdtemp(prefix=f".tmp-{name}-{os.getpid()}-", dir=self._temporary_parent())
        try:
            files, made_from = {}, {}
            for rel, path in paths.items():
                dest = os.path.join(tmp, rel)
                os.makedirs(os.path.dirname(dest), exist_ok=True)
                shutil.copy2(path, dest)
                files[rel] = (dest, self.stand_in_rows(dest))
                made_from[rel] = {
                    "path": os.path.abspath(path), "md5": md5_file(dest),
                    "modified": datetime.datetime.fromtimestamp(
                        os.path.getmtime(path), datetime.timezone.utc).isoformat(timespec="seconds")}
            logger.warning(f"artifact {name}: published from "
                           f"{', '.join(f['path'] for f in made_from.values())}, not made by its "
                           f"generator; a warning until it is")
            return self.cache.set(name, files, generator=self.generator, force=force,
                                  made_from={"files": made_from}, stand_in=True)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
            self._forget()

    def stand_in_rows(self, path):
        """The rows of a stand-in's file: an index's entries (which checks it
        is a single-file LMDB: an LMDB directory's ``data.mdb`` is one), else
        `file_rows`."""
        if not self.is_index:
            return file_rows(path)
        from lux_pipeline.storage.lmdb.index import index_entries
        try:
            return index_entries(path)
        except Exception as e:
            raise ArtifactError(f"index {self.name}: {path} is not an LMDB file: "
                                f"{type(e).__name__}: {e}")


def stand_in_why(entry):
    """What `Artifact.stale` says of a stand-in's `entry`."""
    files = ((entry.get("from") or {}).get("files") or {}).values()
    said = ", ".join(f"{f.get('path')} (changed {str(f.get('modified') or '?')[:10]})"
                     for f in files) or "files"
    return f"a stand-in, published from {said}, not made by its generator"
