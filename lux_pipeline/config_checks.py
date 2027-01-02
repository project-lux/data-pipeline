"""What ``lux config check`` finds in a record beyond the catalogue's schema.

`config_schema` says which keys a record of each type has and what they
hold. What a schema cannot say is checked here, by a class per type of
record: `SourceCheck` (its indexes, its ``matches``, its Wikidata
properties), `ArtifactCheck`, `RuleCheck`, `UploadCheck`, `MapCheck`,
`SystemCheck` (base and system) and, for any other type, `RecordCheck`,
which every one of them extends (its classes import; a url fetched over
plain http is a warning)::

    check_for("aat", data, cfgs).problems()     # [] or sentences

A problem starting ``warning:`` does not stop a write. A class a record
names adds what it alone knows through a `record_problems` of its own
(`ArtifactGenerator`, `Rule`, `BaseUploader`).

`config_store.ConfigCache.validate` runs the schema, then these, then what
needs the other records of the stores (a key or a name already used).
"""

from lux_pipeline import config as _config
from lux_pipeline import config_schema as schema
from lux_pipeline.artifacts.record import ArtifactRecord
from lux_pipeline.process.utils.objects import resolve_object, roots_of

WIKIDATA_LISTS = "lux_pipeline/sources/wikidata/base.py"


class RecordCheck:
    """The checks of record `data`, to be kept as `key`. `cfgs`, the
    `Config` it belongs to, may be None: what needs the other records is
    then not checked."""

    def __init__(self, key, data, cfgs=None):
        self.key = key
        self.data = data
        self.cfgs = cfgs

    def problems(self):
        """Everything found, as sentences."""
        return self.class_problems() + self.url_problems() + self.own_problems()

    def own_problems(self):
        """What the checks of this type of record find."""
        return []

    def class_problems(self):
        """Each ``*Class`` value has to import. A path outside
        ``lux_pipeline`` is imported to see only under one of the system
        record's ``extension_roots``; any other is an error (lux refuses to
        import it), found without importing it: a check has no side
        effects."""
        problems = []
        roots = roots_of(self.cfgs)
        for k, value in self.data.items():
            if not k.endswith("Class") or not isinstance(value, str):
                continue
            if not value:
                problems.append(f"{k} is empty (null switches the component off)")
                continue
            _, error = resolve_object(value, roots)
            if error:
                problems.append(f"{k}: {error}")
        return problems

    def url_problems(self):
        """A ``fetch`` template, ``remoteDumpFile`` or ``input_files`` url
        over plain http is a warning: what comes back is read as data, and
        http lets anyone on the way change it."""
        urls = [(k, self.data.get(k)) for k in ("fetch", "remoteDumpFile")]
        files = self.data.get("input_files")
        if isinstance(files, dict):
            for which, entries in files.items():
                for i, entry in enumerate(entries if isinstance(entries, list) else []):
                    if isinstance(entry, dict):
                        urls.append((f"input_files.{which}[{i}].url", entry.get("url")))
        return [f"warning: {k} {url} is http: fetch it over https"
                for k, url in urls
                if isinstance(url, str) and url.lower().startswith("http://")]

    # --- what more than one type checks

    def name_problems(self, what):
        """The record's name is its key; `what` is how the type is said
        (``an artifact``)."""
        name = self.data.get("name")
        if name == self.key:
            return []
        return [f"name is {name!r}: {what}'s name must be its key {self.key!r}"]

    def source_list_problems(self):
        """``sources`` is a list of names."""
        sources = self.data.get("sources")
        if sources is None or (isinstance(sources, list)
                               and all(isinstance(s, str) and s for s in sources)):
            return []
        return [f"sources should be a list of source names, not {sources!r}"]

    def required_problems(self, cls):
        """The keys `cls`, the class the record names, requires."""
        return [f"{k} is required by {cls.__name__}" for k in getattr(cls, "required_keys", None) or ()
                if self.data.get(k) in schema.EMPTY]

    def unknown_key_problems(self, cls, common, of_every, extra=()):
        """Warnings for the keys that are neither in `common`, the type's,
        nor `cls`'s own (or in `extra`): a typo would be ignored."""
        known = {*common, *(getattr(cls, "required_keys", None) or ()),
                 *(getattr(cls, "optional_keys", None) or ()), *extra}
        return [f"warning: {k} is not a key of {cls.__name__} or of every {of_every}: a typo is ignored"
                for k in self.data if k not in known]


class GlobalsCheck(RecordCheck):
    """The globals record: its values are terms, and one is a taxonomic
    rank called Class."""

    def class_problems(self):
        return []


class MapCheck(RecordCheck):
    """A map: Postgres can name its table (`config_schema.StoreName`:
    Config refuses to load a record it cannot)."""

    def own_problems(self):
        found = []
        if self.data.get("name"):
            found.append(schema.StoreName.problem(self.data["name"]))
        if "tableName" in self.data:
            found.append(schema.StoreName.problem(self.data["tableName"], "tableName"))
        return [p for p in found if p]


class SystemCheck(RecordCheck):
    """The base and system records: ``max_workers``, the machine's alias,
    and the directories ``path_types`` names."""

    # path_types may name these even when base does not set them: Config
    # gives them defaults
    DEFAULTED_DIRS = tuple(s.key for s in schema.SETTINGS if s.directory and s.default is not None)

    def own_problems(self):
        problems = []
        workers = self.data.get("max_workers")
        # (a value that is not an integer at all is the schema's)
        if isinstance(workers, int) and not isinstance(workers, bool) and workers < 1:
            problems.append(f"max_workers should be at least 1, not {workers}")
        if self.data.get("machine_alias") is not None:
            problem = schema.SETTING["machine_alias"].problem(self.data["machine_alias"])
            if problem:
                problems.append(problem)
        return problems + self.extension_root_problems() + self.directory_problems()

    def extension_root_problems(self):
        """``extension_roots`` lists bare top-level package names."""
        roots = self.data.get("extension_roots")
        if isinstance(roots, str):
            return [f"extension_roots should be a list of package names ([{roots!r}]), not a "
                    f"string: lux reads none from it"]
        if not isinstance(roots, list):
            return []       # absent, or not a list (the schema's)
        return [f"extension_roots: {r!r} is not a top-level package name (a bare name, as "
                f"mypackage)" for r in roots
                if not (isinstance(r, str) and r.isidentifier() and r != "lux_pipeline")]

    def directory_problems(self):
        """Every directory ``path_types`` names is set: here, by default,
        or in this machine's .env (``LUX_*``)."""
        from_env = schema.Setting.from_env(schema.SETTINGS)
        problems = []
        for kind, name in (self.data.get("path_types") or {}).items():
            if name in self.data or name in self.DEFAULTED_DIRS or name in from_env:
                continue
            problems.append(f"path_types maps {kind} to {name}, which this record does not set"
                            + (f", nor {schema.SETTING[name].variable} in the .env" if name in schema.SETTING
                               else ""))
        return problems


class SourceCheck(RecordCheck):
    """An internal or external source."""

    def own_problems(self):
        problems = self.name_problems("a source")
        problems.extend(self.matches_problems())
        external = getattr(self.cfgs, "external", None) or {}
        if "wikidata_property" in self.data or "wikidata" in external:
            problems.extend(self.wikidata_problems())
        problem = schema.StoreName.problem(self.data.get("name"))
        if problem:
            problems.append(problem)
        return problems + self.index_problems()

    def matches_problems(self):
        """A source's first ``matches`` entry found in a URI of its own
        namespace has to end where the namespace does.

        `Config.split_uri` takes the identifier as what follows the entry and
        `Config.canonicalize` puts the namespace back in front of it, so an
        entry that stops short (``data.example.org/source-records`` for the
        namespace ``https://data.example.org/source-records/``) keeps the rest
        of the namespace in the identifier: every reference becomes
        ``.../source-records//x``, which no record is registered under, and
        the identifier ``/x`` is no key in the source's caches. An error,
        unless the source's mapper has its own ``fix_identifier`` (which may
        put it right): then a warning."""
        ns, ms = self.data.get("namespace"), self.data.get("matches")
        if isinstance(ms, str):
            ms = [ms]
        if not isinstance(ns, str) or not ns or not isinstance(ms, list):
            return []
        uri = ns + "ID"
        entries = [m for m in ms if isinstance(m, str) and m and m in uri]
        # split_uri matches an entry only where a URI's host starts
        problems = [f"matches entry {m!r} is inside the path of the namespace {ns!r}: an entry "
                    f"names a URI only where its host starts (a scheme, slashes and whole host "
                    f"labels before it), so this one never names the source's records"
                    for m in entries if not _config.match_at_start(uri, m)]
        # split_uri: the first entry found in the URI, the identifier after its last occurrence
        m = next((m for m in entries if _config.match_at_start(uri, m)), None)
        if m is None:
            return problems
        ident = uri.rsplit(m, 1)[1]
        if ident == "ID":
            return problems
        rest = ident[: -len("ID")]
        problem = (f"matches entry {m!r} stops short of the namespace {ns!r}: "
                   f"{uri} splits to the identifier {ident!r} and canonicalizes to "
                   f"{ns + ident}, so references never reach the records; write {m + rest!r}")
        if self.fixes_identifiers():
            return problems + [f"warning: {problem} (unless {self.data['mapperClass']}.fix_identifier "
                               f"removes {rest!r})"]
        return problems + [problem]

    def fixes_identifiers(self):
        """Whether the source's mapper has its own ``fix_identifier``."""
        path = self.data.get("mapperClass")
        if not isinstance(path, str) or not path:
            return False
        cls, error = resolve_object(path, roots_of(self.cfgs))
        if error or cls is None:
            return False
        from lux_pipeline.process.base.mapper import Mapper
        return getattr(cls, "fix_identifier", Mapper.fix_identifier) is not Mapper.fix_identifier

    def wikidata_problems(self):
        """Warnings where a source's ``wikidata_property`` and the wikidata
        source's lists (`WIKIDATA_LISTS`: ``PREF_MAP``, a property to the key
        prefix its values are indexed under, and its inverse
        ``NAMESPACE_PREFIXES``) disagree: a property listed that is not
        indexed, or whose prefix no namespace inside this source's leads to (so
        the reconciler never looks this source's URIs up by it), and a property
        indexed for URIs in this namespace that is not listed."""
        from lux_pipeline.sources.wikidata.base import NAMESPACE_PREFIXES, PREF_MAP
        ns, props = self.data.get("namespace"), self.data.get("wikidata_property")
        if props is None:
            props = []
        elif isinstance(props, str):
            props = [props]
        if not isinstance(ns, str) or not ns or not isinstance(props, list):
            return []
        prefixes = {pre for n, pre in NAMESPACE_PREFIXES.items() if n.startswith(ns)}
        problems = []
        for p in props:
            if p not in PREF_MAP:
                problems.append(f"warning: wikidata_property {p} is not in PREF_MAP ({WIKIDATA_LISTS}): "
                                f"Wikidata's {p} values are not indexed, so no record is reconciled "
                                f"to Wikidata through them")
            elif PREF_MAP[p] not in prefixes:
                problems.append(f"warning: wikidata_property {p} is indexed as {PREF_MAP[p]}:, but "
                                f"NAMESPACE_PREFIXES ({WIKIDATA_LISTS}) has no namespace for "
                                f"{PREF_MAP[p]} inside {ns}, so this source's URIs are never looked "
                                f"up by it")
        missing = [p for p, pre in PREF_MAP.items() if pre in prefixes and p not in props]
        if missing:
            problems.append(f"warning: PREF_MAP ({WIKIDATA_LISTS}) indexes {', '.join(missing)} for "
                            f"URIs in {ns}: add {'it' if len(missing) == 1 else 'them'} to "
                            f"wikidata_property")
        return problems

    def index_problems(self):
        """What a source record's ``indexes`` block's checks find
        (docs/artifacts.md, "Source indexes"): an object whose keys are index
        names (`config_schema.INDEX`) and whose entries are objects of the keys
        `Index.ENTRY_KEYS`, ages not negative; the retired ``path`` and
        ``indexClass`` (the index is an artifact now) an error; an
        ``indexLoaderClass`` to make those the source's loader does not write
        as it loads (its ``index_rows``)."""
        data = self.data
        block = data.get("indexes")
        if block is None:
            return []
        if not isinstance(block, dict):
            return [f"indexes should be an object of index name -> settings, not {block!r}"]
        problems = []
        for name, entry in block.items():
            if name not in schema.INDEX:
                problems.append(f"indexes: {name} is not an index name "
                                f"({', '.join(schema.INDEX)})")
                continue
            if entry is None or entry is False:
                continue
            if not isinstance(entry, dict):
                problems.append(f"indexes.{name} should be an object, not {entry!r}")
                continue
            artifact = schema.INDEX[name].artifact_name(data.get("name"))
            for k, v in entry.items():
                if k in ("path", "indexClass"):
                    problems.append(f"indexes.{name}.{k} is retired: the index is the artifact "
                                    f"{artifact} (<indexes_dir>/artifacts/{artifact}.lmdb)")
                elif k not in schema.Index.ENTRY_KEYS:
                    problems.append(f"warning: indexes.{name}.{k} is not an index setting "
                                    f"({', '.join(schema.Index.ENTRY_KEYS)})")
                elif v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))
                                        or v < 0):
                    problems.append(f"indexes.{name}.{k} should be a number not below 0, not {v!r}")
        from lux_pipeline.artifacts.indexes import load_fed
        configured = [n for n, v in block.items() if v is not None and v is not False
                      and n in schema.INDEX]
        need = [n for n in configured if not load_fed(data, n, roots_of(self.cfgs))]
        if need and not data.get("indexLoaderClass"):
            problems.append(f"indexes: no indexLoaderClass to make {', '.join(need)} (the "
                            f"loader does not write its rows as it loads)")
        elif data.get("indexLoaderClass") and configured and not need:
            problems.append("warning: indexLoaderClass is not used: the loader writes every "
                            "index's rows as it loads")
        return problems


class ArtifactCheck(RecordCheck):
    """An artifact (docs/artifacts.md)."""

    def __init__(self, key, data, cfgs=None):
        super().__init__(key, data, cfgs)
        self.record = ArtifactRecord(data, roots_of(cfgs))

    def own_problems(self):
        problems = self.name_problems("an artifact") + self.derived_problems()
        problems += self.file_problems() + self.limit_problems() + self.source_list_problems()
        problems += self.maker_problems()
        cls = self.record.generator_class
        if cls is None:
            return problems     # the *Class check reports it
        problems += self.member_problems(cls) + self.input_problems() + self.required_problems(cls)
        own = getattr(cls, "record_problems", None)
        if callable(own):
            problems.extend(own(self.data))
        # a part the record names (an AI processor), resolved with the
        # extension roots: what it finds wrong (record_problems has those of
        # one inside lux_pipeline already), and the keys it reads
        roots = roots_of(self.cfgs)
        parts = getattr(cls, "part_problems", None)
        if callable(parts):
            problems.extend(p for p in parts(self.data, roots) if p not in problems)
        extra = getattr(cls, "extra_keys", None)
        return problems + self.unknown_key_problems(cls, schema.ARTIFACT, "artifact",
                                                    extra(self.data, roots) if callable(extra) else ())

    def derived_problems(self):
        """Its name is not that of a source's index, which would replace
        it."""
        derived = getattr(self.cfgs, "derived_artifacts", None) or {}
        if self.key not in derived or self.data.get("derived_from"):
            return []
        return [f"{self.key} is the name of source {derived[self.key]}'s index, an artifact "
                f"derived from its indexes block: this record is replaced by it"]

    def file_problems(self):
        """``files`` are relative paths inside artifacts_dir, none listed
        twice nor by another artifact."""
        from lux_pipeline.artifacts.cache import file_problem
        files = self.data.get("files")
        if not isinstance(files, list):
            return []
        problems = [f"files: {p}" for p in map(file_problem, files) if p]
        names = {f for f in files if isinstance(f, str)}
        twice = sorted(f for f in names if files.count(f) > 1)
        if twice:
            problems.append(f"files: {', '.join(twice)} listed more than once")
        for other, rec in (getattr(self.cfgs, "artifacts", None) or {}).items():
            shared = sorted(names & {f for f in (rec.get("files") or []) if isinstance(f, str)})
            if shared and other != self.key:
                problems.append(f"files: {', '.join(shared)} also written by artifact {other}")
        return problems

    def limit_problems(self):
        """``maxShrink`` is a fraction, ``maxGrowth`` a share not below 0;
        ``maxAgeDays`` and ``errorAgeDays`` are not negative, and the
        warning comes before the error."""
        problems = []
        shrink = self.data.get("maxShrink")
        if shrink is not None and (isinstance(shrink, bool) or not isinstance(shrink, (int, float))
                                   or not 0 <= shrink <= 1):
            problems.append(f"maxShrink should be a fraction from 0 to 1, not {shrink!r}")
        growth = self.data.get("maxGrowth")
        if growth is not None and (isinstance(growth, bool) or not isinstance(growth, (int, float))
                                   or growth < 0):
            problems.append(f"maxGrowth should be a share, 0 or more (0.25: a quarter more), "
                            f"not {growth!r}")
        ages = {}
        for k in ("maxAgeDays", "errorAgeDays"):
            age = self.data.get(k)
            if isinstance(age, (int, float)) and not isinstance(age, bool):
                if age < 0:
                    problems.append(f"{k} should not be negative, not {age}")
                ages[k] = age
        if len(ages) == 2 and ages["errorAgeDays"] < ages["maxAgeDays"]:
            problems.append(f"warning: errorAgeDays ({ages['errorAgeDays']}) is less than maxAgeDays "
                            f"({ages['maxAgeDays']}): it is an error before it is a warning")
        return problems

    def maker_problems(self):
        """A generator or something to download (and a download's files its
        ``files``, `download_problems`), and each of its ``sources``
        configured."""
        from lux_pipeline.artifacts.download import download_problems, is_download
        problems = []
        if not self.record.generator:
            if self.data.get("generatorClass") != "":    # an empty one: the schema says so
                problems.append("generatorClass is missing, and there is nothing to download "
                                "(input_files, remoteDumpFile or downloaderClass): nothing makes it")
        elif is_download(self.data) and self.data.get("generatorClass") and not self.downloads():
            problems.append("warning: both a generatorClass and something to download: the "
                            "generator makes it and the download is not used (one record doing both "
                            "waits for publishing, docs/artifacts.md)")
        elif is_download(self.data):
            problems.extend(download_problems(self.data))
        if self.cfgs is not None:
            missing = [s for s in self.record.sources if self.cfgs.source_config(s) is None]
            if missing:
                problems.append(f"made from {', '.join(missing)}, which this configuration does not "
                                f"have: lux artifact will refuse to make it")
        return problems

    def downloads(self):
        """Whether an artifact record's generatorClass is a `Download`: a
        download with more to it (`artifacts.pairs.NtPairs`), whose download
        keys are used."""
        from lux_pipeline.artifacts.download import Download
        cls, error = resolve_object(self.data.get("generatorClass"), roots_of(self.cfgs))
        return not error and isinstance(cls, type) and issubclass(cls, Download)

    def member_problems(self, cls):
        """What a compiled store's record (docs/artifacts.md, "Compiling")
        gets wrong: ``artifacts`` given to a generator that compiles nothing; a
        member listed twice, itself, not configured, or whose generator does not
        give what the store compiles (`ArtifactGenerator.judgments`, ...); a
        member that is, through its own members, compiled from this store. A
        disabled member is no problem: the store is compiled without it."""
        key, data, cfgs = self.key, self.data, self.cfgs
        from lux_pipeline.artifacts.base import ArtifactGenerator
        members = data.get("artifacts")
        compiles = getattr(cls, "compiles", None)
        if members is None:
            return []
        if not (isinstance(members, list) and all(isinstance(m, str) and m for m in members)):
            return [f"artifacts should be a list of artifact names, not {members!r}"]
        if not compiles:
            return [f"artifacts: {cls.__name__} is not a compiled store, so its members are not read"]
        problems = []
        twice = sorted({m for m in members if members.count(m) > 1})
        if twice:
            problems.append(f"artifacts: {', '.join(twice)} listed more than once")
        if key in members:
            problems.append("artifacts: a store cannot be compiled from itself")
        if cfgs is None:
            return problems
        records = getattr(cfgs, "artifacts", {}) or {}
        disabled = getattr(cfgs, "disabled", None) or {}
        for m in dict.fromkeys(members):
            if m == key or m in disabled:
                continue
            rec = records.get(m)
            if rec is None:
                problems.append(f"artifacts: {m} is not an artifact of this configuration")
                continue
            mcls = ArtifactRecord(rec, roots_of(cfgs)).generator_class
            if mcls is not None and getattr(mcls, compiles, None) is getattr(ArtifactGenerator, compiles):
                problems.append(f"artifacts: {m}'s generator {mcls.__name__} gives no {compiles}: "
                                f"it is not a member {cls.__name__} can read")
        seen, stack = set(), [m for m in members if m != key]
        while stack:
            m = stack.pop()
            if m in seen:
                continue
            seen.add(m)
            inner = ArtifactRecord(records.get(m)).members
            if key in inner:
                problems.append(f"artifacts: {m} is compiled from {key}: a cycle")
                break
            stack.extend(inner)
        return problems

    def input_problems(self):
        """What an artifact record's ``inputs`` (docs/artifacts.md, "`inputs`")
        gets wrong: not a list of names; one listed twice, or itself; not an
        artifact of the configuration (a source's derived index is one); one
        that reads, through its own members and inputs, this artifact."""
        key, cfgs = self.key, self.cfgs
        inputs = self.data.get("inputs")
        if inputs is None:
            return []
        if not (isinstance(inputs, list) and all(isinstance(i, str) and i for i in inputs)):
            return [f"inputs should be a list of artifact names, not {inputs!r}"]
        problems = []
        twice = sorted({i for i in inputs if inputs.count(i) > 1})
        if twice:
            problems.append(f"inputs: {', '.join(twice)} listed more than once")
        if key in inputs:
            problems.append("inputs: an artifact cannot read itself")
        if cfgs is None:
            return problems
        records = getattr(cfgs, "artifacts", {}) or {}
        disabled = getattr(cfgs, "disabled", None) or {}
        for i in dict.fromkeys(inputs):
            if i != key and i in disabled:
                problems.append(f"warning: inputs: {i} is disabled, and this artifact's generator "
                                f"reads it: it cannot be made until {i} is enabled")
            elif i != key and i not in records:
                problems.append(f"inputs: {i} is not an artifact of this configuration")
        seen, stack = set(), [i for i in inputs if i != key]
        while stack:
            i = stack.pop()
            if i in seen:
                continue
            seen.add(i)
            inner = ArtifactRecord(records.get(i)).needed
            if key in inner:
                problems.append(f"inputs: {i} is made from {key}: a cycle")
                break
            stack.extend(inner)
        return problems


class UploadCheck(RecordCheck):
    """An upload (process/base/uploader.py): ``dest`` a URL its uploader
    sends to with only known placeholders, ``uploaderClass`` an uploader,
    and what that uploader checks."""

    def own_problems(self):
        from lux_pipeline.process.base.uploader import COMMON_KEYS, uploader_class
        cls, error = uploader_class(self.data, roots_of(self.cfgs))
        problems = self.name_problems("an upload") + self.dest_problems(cls)
        if cls is None:
            if self.data.get("uploaderClass") and "is not an uploader" in (error or ""):
                problems.append(f"uploaderClass: {error}")
            return problems
        problems += self.required_problems(cls)
        problems += cls.common_problems(self.data) + cls.record_problems(self.data)
        return problems + self.unknown_key_problems(cls, COMMON_KEYS, "upload")

    def dest_problems(self, cls):
        from lux_pipeline.process.base.uploader import placeholder_problem
        dest, start = self.data.get("dest"), getattr(cls, "dest_prefix", "s3://")
        if not isinstance(dest, str) or not dest:
            return []
        problem = placeholder_problem(dest)
        if problem:
            return [problem]
        if start == "s3://" and (not dest.startswith(start) or dest == start):
            return [f"dest should be s3://bucket/prefix/, not {dest!r}"]
        if not dest.startswith(start):
            return [f"dest should start {start} for {cls.__name__}, not {dest!r}"]
        return []


class RuleCheck(RecordCheck):
    """A record rule (docs/artifacts.md, "Record rules")."""

    def own_problems(self):
        from lux_pipeline.artifacts.rules.base import MODES, rule_class
        problems = self.name_problems("a rule")
        problems += self.source_list_problems() or self.source_problems()
        problems += self.linked_art_class_problems()
        table = self.data.get("table")
        if table is not None and not (isinstance(table, str) and table.strip()):
            problems.append(f"table should be a table name, not {table!r}")
        cls, error = (rule_class(self.data, roots_of(self.cfgs)) if self.data.get("ruleClass")
                      else (None, None))
        if "is not a Rule" in (error or ""):
            problems.append(f"ruleClass: {error}")
        modes = cls.modes if cls is not None else MODES
        mode = self.data.get("mode")
        if mode is not None and mode not in modes:
            problems.append(f"mode should be one of {', '.join(modes)}, not {mode!r}")
        if cls is not None:
            problems += self.required_problems(cls)
            problems += self.unknown_key_problems(cls, schema.RULE, "rule")
        problems += self.table_problems(cls)
        if cls is not None:
            problems.extend(cls.record_problems(self.data))
        return problems

    def source_problems(self):
        """A warning for a source that is not configured."""
        if self.cfgs is None:
            return []
        missing = [s for s in self.data.get("sources") or () if self.cfgs.source_config(s) is None]
        if not missing:
            return []
        return [f"warning: sources {', '.join(missing)} not configured: the rule runs in no mapper "
                f"of theirs"]

    def linked_art_class_problems(self):
        """``classes`` is a list of Linked Art classes."""
        from lux_pipeline.artifacts.stores.base import class_problem
        classes = self.data.get("classes")
        if classes is None:
            return []
        if not isinstance(classes, list):
            return [f"classes should be a list of class names, not {classes!r}"]
        return [f"classes: {p}" for p in map(class_problem, classes) if p]

    def table_problems(self, cls):
        """Warnings: no ``rule_tables`` store to read the table from (the
        rule then changes nothing), and another rule reading the same table
        with another class (the store checks the rows by the first's)."""
        from lux_pipeline.artifacts.rules.base import rule_class
        if self.cfgs is None:
            return []
        problems = []
        if "rule_tables" not in (getattr(self.cfgs, "artifacts", None) or {}):
            problems.append("warning: no rule_tables artifact in the configuration: the rule's "
                            "table is never compiled, so it changes nothing")
        table = self.data.get("table")
        if cls is None or not isinstance(table, str):
            return problems
        for name, rec in sorted((getattr(self.cfgs, "rules", None) or {}).items()):
            if name == self.key or rec.get("table") != table:
                continue
            other, _ = rule_class(rec, roots_of(self.cfgs))
            if other is not None and other is not cls:
                problems.append(f"warning: rule {name} reads table {table} too, as a "
                                f"{other.__name__}: its rows are checked as the first rule's by name")
        return problems


# the check of each type of record; any other's is RecordCheck
CHECKS = {**dict.fromkeys(schema.SOURCE_TYPES, SourceCheck), "globals": GlobalsCheck, "map": MapCheck,
          "base": SystemCheck, "system": SystemCheck, "artifact": ArtifactCheck, "rule": RuleCheck,
          "upload": UploadCheck}


def check_for(key, data, cfgs=None):
    """The check of record `data` by its ``type``."""
    return CHECKS.get(data.get("type"), RecordCheck)(key, data, cfgs)
