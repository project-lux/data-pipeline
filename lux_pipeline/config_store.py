"""Configuration records, read, checked and written in the stores they came from.

`Config` reads its records from caches: the configuration directory
(``Config.configcache``) and then each sub-config store (a ``"config"``
record), a later store's record replacing an earlier one with the same key;
``Config.record_origins`` remembers where each came from. Each of those
caches is a `ConfigCache`: an `FsCache`, which already reads, checks and
writes JSON records as files (`FsCache.read`, `validate`, `check`, `diff`,
`write`, `write_text`, `create`, `delete`), with the configuration's own
checks added. The functions here find the cache a record is in:

    from lux_pipeline import config_store as store
    cache = store.find(cfgs, "aat")           # the store the record Config uses is in
    cache.read("aat")                         # the file's JSON, not the live dict
    cache.validate("aat", data)               # problems; "warning: ..." ones do not block
    cache.diff("aat", data)                   # what write() would change, as a diff
    cache.write("aat", data)                  # -> (path, warnings)
    cache.write_text("aat", text)             # an editor's text, once it parses and validates
    store.store_cache(cfgs, "sources").create("wd2", data)
    cache.delete("aat")
    store.locations(cfgs, "aat")              # every store holding "aat", the winner last
    store.records(cfgs)                       # every record: key, type, name, store, file

**Never the live dict.** ``cfgs.external["aat"]`` holds resolved absolute
paths, built components and ``all_configs``; the file holds what a person
wrote. Everything here reads and writes the file.

**Normalized files.** A `ConfigCache` writes ``json_format`` ``normalized``
(2-space indent, "/" and non-ASCII as written) unless its store record
says otherwise, so a record written here is laid out like every other and
a diff in git shows what changed. A hand-formatted file is reformatted the
first time it is written.

**Checked.** Each `ConfigCache` checks against the JSON Schema generated
from `lux_pipeline.config_schema` (a store record may add its own with
``json_schema``), worded from the catalogue (`schema_problem`), then what a
schema cannot say: classes that import, a source named as its key, map
names unique, indexes that resolve, a source's ``matches`` ending where its
namespace does.

**Local overrides.** A machine's own changes are not written into the
configuration (a git checkout, which a ``git pull`` must find as git left
it) but kept as merge patches in the local override directory
(``LUX_LOCAL_CONFIG``, `config.LocalOverrides`), which `Config` applies as
it reads each record. `effective` is a record as Config sees it;
`local_change` writes a patch, checked against the record it makes (only an
error it adds refuses it).

**Reload after writing.** Nothing here changes `cfgs`' records: a process
that goes on using the configuration must build it again
(``runtime.reset_configs()``). Writing while a build runs is the caller's
decision (`lux config` refuses without ``--force``): its workers read the
configuration when they start.
"""

import difflib
import json
import re

from lux_pipeline import config as _config
from lux_pipeline import config_schema as schema
from lux_pipeline.storage.cache.filesystem import (FsCache, RecordError, errors_only,  # noqa: F401
                                                   text_problems, warnings_only)

KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
# path_types may name these even when base does not set them: Config gives
# them defaults
DEFAULTED_DIRS = ("temp_dir", "indexes_dir", "nt_dir", "distribution_dir", "backup_dir",
                  "artifacts_dir")


class ConfigError(RecordError):
    """A configuration record that cannot be read or written; `problems`
    lists why."""


# ``(class or None, error or None, modern path or None)`` for a ``*Class``
# value, resolved exactly as Config resolves it (`config.importObject`),
# without logging or raising
resolve_class = _config.resolve_object


def matches_problems(data):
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
    ns, ms = data.get("namespace"), data.get("matches")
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
    if _overrides_fix_identifier(data.get("mapperClass")):
        return problems + [f"warning: {problem} (unless {data['mapperClass']}.fix_identifier "
                           f"removes {rest!r})"]
    return problems + [problem]


WIKIDATA_LISTS = "lux_pipeline/sources/wikidata/base.py"


def wikidata_problems(data):
    """Warnings where a source's ``wikidata_property`` and the wikidata
    source's lists (`WIKIDATA_LISTS`: ``PREF_MAP``, a property to the key
    prefix its values are indexed under, and its inverse
    ``NAMESPACE_PREFIXES``) disagree: a property listed that is not
    indexed, or whose prefix no namespace inside this source's leads to (so
    the reconciler never looks this source's URIs up by it), and a property
    indexed for URIs in this namespace that is not listed."""
    from lux_pipeline.sources.wikidata.base import NAMESPACE_PREFIXES, PREF_MAP
    ns, props = data.get("namespace"), data.get("wikidata_property")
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


def _overrides_fix_identifier(path):
    if not isinstance(path, str) or not path:
        return False
    cls, error, _ = resolve_class(path)
    if error or cls is None:
        return False
    from lux_pipeline.process.base.mapper import Mapper
    return getattr(cls, "fix_identifier", Mapper.fix_identifier) is not Mapper.fix_identifier


def schema_problem(error, data):
    """A jsonschema error from the catalogue's schema as sentences."""
    keys = schema.keys_for(data)
    path = list(error.path)
    if error.validator == "required":
        have = error.instance if isinstance(error.instance, dict) else {}
        return [f"{k} is missing ({keys[k].help})" if k in keys else f"{k} is missing"
                for k in error.validator_value if k not in have]
    if len(path) == 1:
        k = path[0]
        spec = keys.get(k) or keys.get("*")
        if spec is not None and error.validator == "not":
            return [f"{k} is empty ({spec.help})"]
        if spec is not None and error.validator == "type":
            v = error.instance
            return [f"{k} should be {'null or ' if spec.nullable else ''}{spec.type}, "
                    f"not {type(v).__name__} ({v!r})"]
        if k == "name" and data.get("type") == "default" and error.validator == "enum":
            return [f"a default record's name is one of {', '.join(schema.DEFAULT_KINDS)}, "
                    f"not {data.get('name')!r}"]
    return [f"{'.'.join(str(p) for p in path) or 'record'}: {error.message}"]


_catalogue_validator = None


def catalogue_validator():
    """The validator for `config_schema.json_schema`."""
    global _catalogue_validator
    if _catalogue_validator is None:
        from jsonschema import Draft202012Validator
        _catalogue_validator = Draft202012Validator(schema.json_schema())
    return _catalogue_validator


class ConfigCache(FsCache):
    """A directory of configuration records: the configuration directory
    (``Config.configcache``) or a sub-config store. An `FsCache` (which
    reads, checks and writes JSON records as files) that writes normalized
    JSON (``json_format`` in its configuration overrides it) and checks
    against the catalogue's JSON Schema, plus the store's own
    ``json_schema`` when it names one; words schema errors from the catalogue, and adds the checks
    that need the configuration: classes that import, a source named as its
    key, unique map names, indexes that resolve, a new key free in every
    store, a record that shadows one in an earlier store.

    ``all_configs`` in its configuration is the `Config` it belongs to;
    ``store_key`` is the sub-config store's key (None: the configuration
    directory)."""

    error_class = ConfigError

    def __init__(self, config):
        config = dict(config)
        config.setdefault("json_format", "normalized")
        if "json_schema" not in config:
            config["json_schema"] = schema.json_schema()
        super().__init__(config)
        self.configs = config.get("all_configs")
        self.store_key = config.get("store_key")

    @property
    def where(self):
        return store_label(self.store_key)

    def get(self, key, _key_type=None, raw=False):
        """`FsCache.get`, but a file that is not JSON is a `ConfigError`
        naming the file and where the JSON breaks: FsCache would hand it
        back as ``{"data": <text>}``, which Config can only report as a
        record with no type."""
        text = self.read_text(key)
        if text is not None:
            broken = errors_only(text_problems(text))
            if broken:
                raise ConfigError(f"configuration record {key} ({self.path(key)}) is {broken[0]}")
        return super().get(key, _key_type, raw)

    def schema_validators(self):
        """The catalogue's schema always; a store that names its own adds it."""
        own = super().schema_validators()
        return [catalogue_validator()] + [v for v in own if v.schema is not schema.json_schema()]

    def describe_error(self, error, data):
        return schema_problem(error, data)

    def validate(self, key, data, *, new=False):
        """Problems with writing `data` as record `key` here (a new record
        when `new`), as sentences; ``[]`` when there are none. One starting
        ``warning:`` does not stop a write.

        The schemas (`schema_validators`) check the record's type, the keys
        its type needs, filled in, and the type of every key the catalogue
        knows. Then:
        ``name`` equal to the key for a source (the caches are named after
        it) and unique among its type's records for a map or a MarkLogic
        store (they are looked up by name); every ``*Class`` value
        importable, with a warning for a pre-rename path; ``indexes``
        resolving; a source's ``matches`` ending where its namespace
        does (`matches_problems`) and its ``wikidata_property`` agreeing
        with the wikidata source's lists (`wikidata_problems`, warnings); for base / system, the directories ``path_types`` names
        and a positive ``max_workers``; for an artifact, `artifact_problems`;
        for a new record, a key free in every store. A key the catalogue
        does not know never stops a write (for an artifact, one its
        generator does not know either is a warning)."""
        problems = []
        if not KEY_RE.match(key or ""):
            problems.append(f"{key!r} is not a usable record key (letters, digits, _ . -)")
        if not isinstance(data, dict):
            return problems + [f"a record is a JSON object, not {type(data).__name__}"]
        typ = data.get("type")
        if typ not in schema.RECORD_TYPES:
            return problems + [f"type {typ!r} is not one of {', '.join(schema.RECORD_TYPES)}"]

        # the schemas (FsCache.validate: the catalogue's and the store's
        # own); whether a new key is free is decided across every store below
        problems.extend(p for p in super().validate(key, data) if p not in problems)

        if typ in schema.SOURCE_TYPES and data.get("name") != key:
            problems.append(f"name is {data.get('name')!r}: a source's name must be its key {key!r}")
        if typ in schema.SOURCE_TYPES:
            problems.extend(matches_problems(data))
            external = getattr(self.configs, "external", None) or {}
            if "wikidata_property" in data or "wikidata" in external:
                problems.extend(wikidata_problems(data))
        if typ in (*schema.SOURCE_TYPES, "map"):
            # Config refuses to load a record with one of these (store_name_problem)
            found = []
            if typ != "map" or data.get("name"):
                found.append(_config.store_name_problem(data.get("name")))
            if typ == "map" and "tableName" in data:
                found.append(_config.store_name_problem(data["tableName"], "tableName"))
            problems.extend(p for p in found if p)
        if typ in ("map", "marklogic", "config") and data.get("name") and self.configs is not None:
            clash = [row["key"] for row in records(self.configs)
                     if row["key"] != key and row["type"] == typ and row["name"] == data["name"]]
            if clash:
                problems.append(f"name {data['name']!r} is also the name of {', '.join(clash)}")

        # globals' values are terms (it has a taxonomic rank called Class)
        if typ != "globals":
            for k, value in data.items():
                if not k.endswith("Class") or not isinstance(value, str):
                    continue
                if not value:
                    problems.append(f"{k} is empty (null switches the component off)")
                    continue
                _, error, modern = resolve_class(value)
                if error:
                    problems.append(f"{k}: {error}")
                elif modern:
                    problems.append(f"warning: {k} uses the old path {value}; write {modern}")

        if typ == "artifact":
            problems.extend(artifact_problems(key, data, self.configs))
        if typ == "rule":
            problems.extend(rule_problems(key, data, self.configs))
        if typ == "upload":
            problems.extend(upload_problems(key, data))

        if "indexes" in data:
            problems.extend(index_problems(data))

        if typ in ("base", "system"):
            mw = data.get("max_workers")
            # (a value that is not an integer at all is the schema's)
            if isinstance(mw, int) and not isinstance(mw, bool) and mw < 1:
                problems.append(f"max_workers should be at least 1, not {mw}")
            if data.get("machine_alias") is not None:
                problem = _config.machine_alias_problem(data["machine_alias"])
                if problem:
                    problems.append(problem)
            # a directory may come from this machine's .env instead (LUX_*)
            from_env = _config.env_values(_config.ENV_SETTINGS)
            env_var = {key: var for var, key in _config.ENV_SETTINGS.items()}
            for pkey, dir_key in (data.get("path_types") or {}).items():
                if dir_key not in data and dir_key not in DEFAULTED_DIRS and dir_key not in from_env:
                    problems.append(f"path_types maps {pkey} to {dir_key}, which this record "
                                    f"does not set" + (f", nor {env_var[dir_key]} in the .env"
                                                       if dir_key in env_var else ""))

        if new:
            origins = self.configs.record_origins if self.configs is not None else {}
            if key in origins:
                problems.append(f"record {key!r} already exists in "
                                f"{store_label(origins[key].get('store'))}")
            elif key in self:
                problems.append(f"record {key!r} already exists in {self.where}")
        return problems

    def check(self, key):
        """`FsCache.check`, and a warning when the record replaces one of
        the same key in an earlier store."""
        problems = super().check(key)
        if errors_only(problems) or self.configs is None:
            return problems
        stores = locations(self.configs, key)
        if len(stores) > 1:
            replaced = ", ".join(store_label(s) for s in stores[:-1])
            problems.append(f"warning: {key} in {store_label(stores[-1])} replaces the "
                            f"record of the same key in {replaced}")
        return problems


def index_problems(data):
    """What a source record's ``indexes`` block's checks find
    (docs/artifacts.md, "Source indexes"): an object whose keys are index
    names (`config.INDEX_NAMES`) and whose entries are objects of the keys
    `config.INDEX_ENTRY_KEYS`, ages not negative; the retired ``path`` and
    ``indexClass`` (the index is an artifact now) an error; an
    ``indexLoaderClass`` to make those the source's loader does not write
    as it loads (its ``index_rows``)."""
    block = data.get("indexes")
    if block is None:
        return []
    if not isinstance(block, dict):
        return [f"indexes should be an object of index name -> settings, not {block!r}"]
    problems = []
    for name, entry in block.items():
        if name not in _config.INDEX_NAMES:
            problems.append(f"indexes: {name} is not an index name "
                            f"({', '.join(_config.INDEX_NAMES)})")
            continue
        if entry is None or entry is False:
            continue
        if not isinstance(entry, dict):
            problems.append(f"indexes.{name} should be an object, not {entry!r}")
            continue
        artifact = _config.index_artifact_name(data.get("name"), name)
        for k, v in entry.items():
            if k in ("path", "indexClass"):
                problems.append(f"indexes.{name}.{k} is retired: the index is the artifact "
                                f"{artifact} (<indexes_dir>/artifacts/{artifact}.lmdb)")
            elif k not in _config.INDEX_ENTRY_KEYS:
                problems.append(f"warning: indexes.{name}.{k} is not an index setting "
                                f"({', '.join(_config.INDEX_ENTRY_KEYS)})")
            elif v is not None and (isinstance(v, bool) or not isinstance(v, (int, float))
                                    or v < 0):
                problems.append(f"indexes.{name}.{k} should be a number not below 0, not {v!r}")
    from lux_pipeline.artifacts.indexes import load_fed
    configured = [n for n, v in block.items() if v is not None and v is not False
                  and n in _config.INDEX_NAMES]
    need = [n for n in configured if not load_fed(data, n)]
    if need and not data.get("indexLoaderClass"):
        problems.append(f"indexes: no indexLoaderClass to make {', '.join(need)} (the "
                        f"loader does not write its rows as it loads)")
    elif data.get("indexLoaderClass") and configured and not need:
        problems.append("warning: indexLoaderClass is not used: the loader writes every "
                        "index's rows as it loads")
    return problems


def artifact_problems(key, data, cfgs=None):
    """What an artifact record's checks find beyond the schema's
    (docs/artifacts.md): its name is its key; ``files`` relative paths
    inside artifacts_dir, none listed twice nor by another artifact;
    ``maxShrink`` a fraction, ``maxAgeDays`` and ``errorAgeDays`` not
    negative (and the warning age before the error age); a generator or
    something to download, and a download's files its ``files``
    (`download_problems`); the keys its generator requires are there, and a
    key neither the catalogue nor the generator knows is a warning (a typo
    would be ignored); each of its ``sources`` configured; a store's
    ``artifacts`` (`store_problems`); its ``inputs`` (`input_problems`)."""
    from lux_pipeline.artifacts.cache import file_problem, generator_path, source_group, \
        source_names
    from lux_pipeline.artifacts.download import download_problems, is_download
    problems = []
    if data.get("name") != key:
        problems.append(f"name is {data.get('name')!r}: an artifact's name must be its key {key!r}")
    derived = (getattr(cfgs, "derived_artifacts", None) or {}) if cfgs is not None else {}
    if key in derived and not data.get("derived_from"):
        problems.append(f"{key} is the name of source {derived[key]}'s index, an artifact "
                        f"derived from its indexes block: this record is replaced by it")
    files = data.get("files")
    if isinstance(files, list):
        for rel in files:
            problem = file_problem(rel)
            if problem:
                problems.append(f"files: {problem}")
        twice = sorted({f for f in files if isinstance(f, str) and files.count(f) > 1})
        if twice:
            problems.append(f"files: {', '.join(twice)} listed more than once")
        if cfgs is not None:
            for other, rec in (getattr(cfgs, "artifacts", {}) or {}).items():
                if other == key:
                    continue
                shared = sorted(set(f for f in files if isinstance(f, str))
                                & set(f for f in (rec.get("files") or []) if isinstance(f, str)))
                if shared:
                    problems.append(f"files: {', '.join(shared)} also written by artifact {other}")
    shrink = data.get("maxShrink")
    if shrink is not None and (isinstance(shrink, bool) or not isinstance(shrink, (int, float))
                               or not 0 <= shrink <= 1):
        problems.append(f"maxShrink should be a fraction from 0 to 1, not {shrink!r}")
    ages = {}
    for k in ("maxAgeDays", "errorAgeDays"):
        age = data.get(k)
        if isinstance(age, (int, float)) and not isinstance(age, bool):
            if age < 0:
                problems.append(f"{k} should not be negative, not {age}")
            ages[k] = age
    if len(ages) == 2 and ages["errorAgeDays"] < ages["maxAgeDays"]:
        problems.append(f"warning: errorAgeDays ({ages['errorAgeDays']}) is less than maxAgeDays "
                        f"({ages['maxAgeDays']}): it is an error before it is a warning")
    sources = data.get("sources")
    if sources is not None and not (isinstance(sources, list)
                                    and all(isinstance(s, str) and s for s in sources)):
        problems.append(f"sources should be a list of source names, not {sources!r}")

    if not generator_path(data):
        if data.get("generatorClass") != "":    # an empty one: the schema says so
            problems.append("generatorClass is missing, and there is nothing to download "
                            "(input_files, remoteDumpFile or downloaderClass): nothing makes it")
    elif data.get("generatorClass") and is_download(data) and not _downloads(data):
        problems.append("warning: both a generatorClass and something to download: the "
                        "generator makes it and the download is not used (one record doing both "
                        "waits for publishing, docs/artifacts.md)")
    elif is_download(data):
        problems.extend(download_problems(data))
    if cfgs is not None:
        missing = [s for s in source_names(data) if source_group(cfgs, s) is None]
        if missing:
            problems.append(f"made from {', '.join(missing)}, which this configuration does not "
                            f"have: lux artifact will refuse to make it")

    cls, error, _ = resolve_class(generator_path(data)) if generator_path(data) \
        else (None, None, None)
    if cls is None or error:
        return problems     # the *Class check reports it
    problems.extend(store_problems(key, data, cls, cfgs))
    problems.extend(input_problems(key, data, cfgs))
    required = tuple(getattr(cls, "required_keys", ()) or ())
    known = set(schema.ARTIFACT) | set(required) | set(getattr(cls, "optional_keys", ()) or ())
    extra = getattr(cls, "extra_keys", None)
    if callable(extra):
        known |= set(extra(data))     # what a part the record names reads (an AI processor)
    for k in required:
        if data.get(k) in schema.EMPTY:
            problems.append(f"{k} is required by {cls.__name__}")
    own = getattr(cls, "record_problems", None)
    if callable(own):
        problems.extend(own(data))
    for k in data:
        if k not in known:
            problems.append(f"warning: {k} is not a key of {cls.__name__} or of every artifact: "
                            f"a typo is ignored")
    return problems


def upload_problems(key, data):
    """What an upload record's checks find beyond the schema's
    (process/base/uploader.py): its name is its key; ``dest`` a URL its
    uploader sends to (`dest_prefix`) with only known placeholders;
    ``uploaderClass`` an uploader, the keys it requires there, and its own
    `record_problems`; a key neither the catalogue's common keys nor the
    uploader knows is a warning (a typo would be ignored)."""
    from lux_pipeline.process.base.uploader import COMMON_KEYS, placeholder_problem, \
        uploader_class
    problems = []
    if data.get("name") != key:
        problems.append(f"name is {data.get('name')!r}: an upload's name must be its key {key!r}")
    cls, error = uploader_class(data)
    dest, start = data.get("dest"), getattr(cls, "dest_prefix", "s3://")
    if isinstance(dest, str) and dest:
        problem = placeholder_problem(dest)
        if problem:
            problems.append(problem)
        elif start == "s3://" and (not dest.startswith(start) or dest == start):
            problems.append(f"dest should be s3://bucket/prefix/, not {dest!r}")
        elif not dest.startswith(start):
            problems.append(f"dest should start {start} for {cls.__name__}, not {dest!r}")
    if cls is None:
        if data.get("uploaderClass") and "is not an uploader" in (error or ""):
            problems.append(f"uploaderClass: {error}")
        return problems
    for k in cls.required_keys:
        if data.get(k) in schema.EMPTY:
            problems.append(f"{k} is required by {cls.__name__}")
    problems.extend(cls.common_problems(data))
    problems.extend(cls.record_problems(data))
    known = set(COMMON_KEYS) | set(cls.required_keys) | set(cls.optional_keys)
    for k in data:
        if k not in known:
            problems.append(f"warning: {k} is not a key of {cls.__name__} or of every upload: "
                            f"a typo is ignored")
    return problems


def rule_problems(key, data, cfgs=None):
    """What a rule record's checks find beyond the schema's (docs/artifacts.md,
    "Record rules"): its name is its key; ``ruleClass`` a `Rule`;
    ``sources`` a list of source names, each configured; ``classes`` Linked
    Art classes; ``mode`` one of the class's `Rule.modes` (of
    `artifacts.rules.base.MODES` without one); the class's `required_keys` given and
    no key it does not know (a warning); and, with the
    configuration, a ``rule_tables`` store to read its table from (a
    warning: without it the rule changes nothing), another rule reading the
    same table with another class (a warning: the store checks the rows by
    the first's), and the rule's own `Rule.record_problems`."""
    from lux_pipeline.artifacts.stores.base import class_problem
    from lux_pipeline.artifacts.rules.base import MODES, rule_class
    problems = []
    if data.get("name") != key:
        problems.append(f"name is {data.get('name')!r}: a rule's name must be its key {key!r}")
    sources = data.get("sources")
    if sources is not None and not (isinstance(sources, list)
                                    and all(isinstance(s, str) and s for s in sources)):
        problems.append(f"sources should be a list of source names, not {sources!r}")
    elif isinstance(sources, list) and cfgs is not None:
        missing = [s for s in sources if not any(
            s in (getattr(cfgs, g, None) or {}) for g in ("internal", "external", "results"))]
        if missing:
            problems.append(f"warning: sources {', '.join(missing)} not configured: the rule "
                            f"runs in no mapper of theirs")
    classes = data.get("classes")
    if classes is not None:
        if not isinstance(classes, list):
            problems.append(f"classes should be a list of class names, not {classes!r}")
        else:
            problems.extend(f"classes: {class_problem(c)}" for c in classes if class_problem(c))
    table = data.get("table")
    if table is not None and not (isinstance(table, str) and table.strip()):
        problems.append(f"table should be a table name, not {table!r}")
    cls, error = rule_class(data) if data.get("ruleClass") else (None, None)
    if data.get("ruleClass") and cls is None and "is not a Rule" in (error or ""):
        problems.append(f"ruleClass: {error}")
    modes = cls.modes if cls is not None else MODES
    mode = data.get("mode")
    if mode is not None and mode not in modes:
        problems.append(f"mode should be one of {', '.join(modes)}, not {mode!r}")
    if cls is not None:
        for k in cls.required_keys:
            if data.get(k) in schema.EMPTY:
                problems.append(f"{k} is required by {cls.__name__}")
        known = set(schema.RULE) | set(cls.required_keys) | set(cls.optional_keys)
        for k in data:
            if k not in known:
                problems.append(f"warning: {k} is not a key of {cls.__name__} or of every rule: "
                                f"a typo is ignored")
    if cfgs is not None:
        if "rule_tables" not in (getattr(cfgs, "artifacts", None) or {}):
            problems.append("warning: no rule_tables artifact in the configuration: the rule's "
                            "table is never compiled, so it changes nothing")
        if cls is not None and isinstance(table, str):
            for other, rec in sorted((getattr(cfgs, "rules", None) or {}).items()):
                if other == key or rec.get("table") != table:
                    continue
                ocls, _ = rule_class(rec)
                if ocls is not None and ocls is not cls:
                    problems.append(f"warning: rule {other} reads table {table} too, as a "
                                    f"{ocls.__name__}: its rows are checked as the first rule's "
                                    f"by name")
    if cls is not None:
        problems.extend(cls.record_problems(data))
    return problems


def _downloads(data):
    """Whether an artifact record's generatorClass is a `Download`: a
    download with more to it (`artifacts.pairs.NtPairs`), whose download
    keys are used."""
    from lux_pipeline.artifacts.download import Download
    cls, error, _ = resolve_class(data.get("generatorClass"))
    return not error and isinstance(cls, type) and issubclass(cls, Download)


def store_problems(key, data, cls, cfgs=None):
    """What a compiled store's record (docs/artifacts.md, "Compiling")
    gets wrong: ``artifacts`` given to a generator that compiles nothing; a
    member listed twice, itself, not configured, or whose generator does not
    give what the store compiles (`ArtifactGenerator.judgments`, ...); a
    member that is, through its own members, compiled from this store. A
    disabled member is no problem: the store is compiled without it."""
    from lux_pipeline.artifacts.base import ArtifactGenerator
    from lux_pipeline.artifacts.cache import generator_path, member_names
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
        mcls, error, _ = resolve_class(generator_path(rec)) if generator_path(rec) \
            else (None, None, None)
        if mcls is not None and not error and \
                getattr(mcls, compiles, None) is getattr(ArtifactGenerator, compiles):
            problems.append(f"artifacts: {m}'s generator {mcls.__name__} gives no {compiles}: "
                            f"it is not a member {cls.__name__} can read")
    seen, stack = set(), [m for m in members if m != key]
    while stack:
        m = stack.pop()
        if m in seen:
            continue
        seen.add(m)
        inner = member_names(records.get(m))
        if key in inner:
            problems.append(f"artifacts: {m} is compiled from {key}: a cycle")
            break
        stack.extend(inner)
    return problems


def input_problems(key, data, cfgs=None):
    """What an artifact record's ``inputs`` (docs/artifacts.md, "`inputs`")
    gets wrong: not a list of names; one listed twice, or itself; not an
    artifact of the configuration (a source's derived index is one); one
    that reads, through its own members and inputs, this artifact."""
    from lux_pipeline.artifacts.cache import needed_names
    inputs = data.get("inputs")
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
        inner = needed_names(records.get(i))
        if key in inner:
            problems.append(f"inputs: {i} is made from {key}: a cycle")
            break
        stack.extend(inner)
    return problems


# --- the stores of a configuration, and finding a record in them -----------------------------


def store_label(store):
    return f"store {store}" if store else "the configuration directory"


def stores(cfgs):
    """None (the configuration directory), then every sub-config store, in
    the order Config reads them: a later one's record replaces an earlier
    one's with the same key."""
    order = list(getattr(cfgs, "subconfig_order", []))
    return [None] + order + [k for k in sorted(cfgs.subconfig_stores) if k not in order]


def store_cache(cfgs, store=None):
    """The `ConfigCache` of sub-config store `store`, or of the
    configuration directory (None). ConfigError when there is no such
    store, or its class is not a ConfigCache (it can be read, not
    written here)."""
    if store is None:
        cache = getattr(cfgs, "configcache", None)
        if cache is None:
            raise ConfigError("the configuration has no store of its own")
    else:
        if store not in cfgs.subconfig_stores:
            raise ConfigError(f"no sub-config store {store!r} "
                              f"(stores: {', '.join(cfgs.subconfig_stores) or 'none'})")
        try:
            cache = cfgs.instantiate_config(store)["datacache"]
        except ValueError as e:
            raise ConfigError(f"sub-config store {store!r}: {e}") from None
    if not isinstance(cache, ConfigCache):
        raise ConfigError(f"{store_label(store)} is a {type(cache).__name__}, not a ConfigCache: "
                          f"its records cannot be checked or written here")
    return cache


def locations(cfgs, key):
    """Every store holding a record `key`, in reading order: the last is
    the one Config uses, any before it are replaced by it."""
    out = []
    for store in stores(cfgs):
        try:
            cache = store_cache(cfgs, store)
        except ConfigError:
            continue
        if key in cache:
            out.append(store)
    return out


def unknown(cfgs, key):
    """The ConfigError for `key`, which is no record Config read: a
    derived index's name says where it comes from, any other name the
    records (and derived indexes) it is close to."""
    derived = derived_from(cfgs, key)
    if derived is not None:
        source, index = derived
        return ConfigError(f"{key} is not a record of its own: it is source {source}'s {index} "
                           f"index, derived from its indexes block (lux config show {key}); "
                           f"change it there: lux config set {source} indexes.{index}.<key> "
                           f"<value>")
    names = list(cfgs.record_origins) + list(getattr(cfgs, "derived_artifacts", None) or {})
    near = difflib.get_close_matches(key, names, n=3)
    hint = f" (did you mean {', '.join(near)}?)" if near else ""
    return ConfigError(f"no configuration record {key!r}{hint}")


def derived_from(cfgs, key):
    """``(source, index)`` when `key` names an index artifact derived from
    a source's ``indexes`` block (`Config.derive_index_artifacts`,
    docs/artifacts.md "Source indexes"), else None."""
    source = (getattr(cfgs, "derived_artifacts", None) or {}).get(key)
    if source is None:
        return None
    return source, cfgs.artifacts[key]["index"]


def derived_record(cfgs, key, local=False):
    """The artifact record of derived index `key`, as `Config` derives it
    (`config.index_record`) from its source's record: the source's file as
    it is, or with `local` the record as lux reads it here (`effective`,
    which is what ``cfgs.artifacts`` holds). ConfigError when `key` is not
    a derived index, or the source's record (so read) has no such entry."""
    derived = derived_from(cfgs, key)
    if derived is None:
        raise unknown(cfgs, key)
    source, index = derived
    data = effective(cfgs, source) if local else find(cfgs, source).read(source)
    entry = _config.source_index_entries(data).get(index)
    if entry is None:
        raise ConfigError(f"{key}: source {source}'s file has no indexes.{index} entry; a local "
                          f"override adds it (--effective shows the index as lux reads it here)")
    return _config.index_record(data, index, entry)


def find(cfgs, key):
    """The `ConfigCache` holding the record `key` Config uses.
    ConfigError for a key Config did not read."""
    origin = cfgs.record_origins.get(key)
    if origin is None:
        raise unknown(cfgs, key)
    return store_cache(cfgs, origin.get("store"))


def records(cfgs):
    """``[{"key", "type", "name", "store", "path", "local", "error",
    "disabled"}]`` for every record, in the order Config read them (a later
    one with the same key replaced an earlier one, and only it is listed);
    ``local`` is the local override files that change it, ``disabled``
    whether it says ``"disabled": true`` (read, then treated as not there)."""
    out = []
    for key, origin in cfgs.record_origins.items():
        row = {"key": key, "type": None, "name": None, "store": origin.get("store"),
               "path": origin.get("path"), "local": origin.get("local") or [], "error": None,
               "disabled": bool(origin.get("disabled"))}
        try:
            data = find(cfgs, key).read(key)
            row["type"], row["name"] = data.get("type"), data.get("name")
        except (OSError, ConfigError) as e:
            row["error"] = str(e)
        out.append(row)
    return out


# --- local overrides --------------------------------------------------------------------------


def local_overrides(cfgs):
    """The configuration's `LocalOverrides`; ConfigError when it has none."""
    local = getattr(cfgs, "local", None)
    if local is None:
        raise ConfigError("no local override directory: set LUX_LOCAL_CONFIG in the .env "
                          "(lux initialize makes <installation>/local)")
    return local


def effective(cfgs, key, patches=None):
    """Record `key` as Config sees it: its file with the local overrides
    applied (`patches` instead of the files' for the keys it names)."""
    data = find(cfgs, key).read(key)
    local = getattr(cfgs, "local", None)
    if local is None:
        return data
    return local.apply(key, data, patches)[0]


def keys_of_type(cfgs, typ):
    """The keys of the records whose file says they are of type `typ`."""
    out = []
    for key in cfgs.record_origins:
        try:
            if find(cfgs, key).read(key).get("type") == typ:
                out.append(key)
        except (OSError, ConfigError, AttributeError):
            continue
    return out


def disabled_by(record):
    """Whether `record` is disabled, so never filed (`Config.disabled`): a
    record of a type that cannot be disabled is checked as any other."""
    return record.get("disabled") is True and record.get("type") in _config.DISABLEABLE


def local_change(cfgs, key, patch):
    """Make `patch` the local override of `key` (a record key, or
    ``@<type>`` for every record of a type), once every record it changes
    passes the checks; ``{}`` removes the override. Returns ``(path,
    diff, warnings)``: the diff is of the record(s) as Config sees them.
    ConfigError, writing nothing, when the change gives a record an error
    it did not have; one it had already is a warning (a local change
    cannot be refused for what the record's own file says), and a record
    the change disables is not checked (Config never files it)."""
    local = local_overrides(cfgs)
    prefix = _config.TYPE_PATCH_PREFIX
    keys = keys_of_type(cfgs, key[len(prefix):]) if key.startswith(prefix) else [key]
    if not key.startswith(prefix) and key not in cfgs.record_origins:
        raise unknown(cfgs, key)
    diff, warnings, errors = [], [], []
    for k in keys:
        cache = find(cfgs, k)
        before = effective(cfgs, k)
        after = effective(cfgs, k, {key: patch})
        if after is None:
            if before is not None:
                diff.append(f"--- {k}\n+++ {k}: removed here\n")
            continue
        if not disabled_by(after):
            had = set(cache.validate(k, before)) if before is not None else set()
            for p in cache.validate(k, after):
                if p.startswith("warning:"):
                    warnings.append(f"{k}: {p}")
                elif p in had:
                    warnings.append(f"{k}: warning: already so before this change: {p}")
                else:
                    errors.append(f"{k}: {p}")
        a = cache.dumps(before).splitlines(keepends=True) if before is not None else []
        b = cache.dumps(after).splitlines(keepends=True)
        diff.extend(difflib.unified_diff(a, b, f"{k} (now)", f"{k} (with the local override)"))
    if errors:
        raise ConfigError("not written: " + "; ".join(errors))
    path = local.write(key, patch)
    return path, "".join(diff), warnings


def local_problems(cfgs):
    """``[(label, problem)]`` for the local override directory: a file
    that patches no record (a warning), and each record a patch changes,
    checked as Config sees it."""
    local = getattr(cfgs, "local", None)
    if local is None:
        return []
    out = []
    for path, key in local.unused():
        out.append((key, f"warning: {path} changes no record (none has the key or type)"))
    for key, origin in cfgs.record_origins.items():
        if not origin.get("local"):
            continue
        try:
            problems = find(cfgs, key).validate(key, effective(cfgs, key))
        except (OSError, ConfigError) as e:
            problems = [str(e)]
        for p in problems:
            if p.startswith("warning:"):
                out.append((key, f"warning: with local overrides: {p[len('warning:'):].strip()}"))
            else:
                out.append((key, f"with local overrides: {p}"))
    return out


# --- editing values ---------------------------------------------------------------------------


def parse_value(text):
    """A value typed at a prompt: JSON when it parses (``12``, ``true``,
    ``null``, ``["a"]``, ``"12"``), else the text as a string."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def set_key(data, dotted, value):
    """Set ``a.b.c`` in `data` (dicts made on the way). Returns `data`."""
    parts = dotted.split(".")
    node = data
    for p in parts[:-1]:
        nxt = node.get(p)
        if nxt is None:
            nxt = node[p] = {}
        elif not isinstance(nxt, dict):
            raise ConfigError(f"{p} in {dotted} is a {type(nxt).__name__}, not an object")
        node = nxt
    node[parts[-1]] = value
    return data


def unset_key(data, dotted):
    """Remove ``a.b.c`` from `data`; ConfigError if it is not there."""
    parts = dotted.split(".")
    node = data
    for p in parts[:-1]:
        node = node.get(p) if isinstance(node, dict) else None
        if not isinstance(node, dict):
            raise ConfigError(f"no {dotted} in the record")
    if parts[-1] not in node:
        raise ConfigError(f"no {dotted} in the record")
    del node[parts[-1]]
    return data
