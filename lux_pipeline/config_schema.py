"""The keys each kind of configuration record is known to carry.

A catalogue for people and forms: each key's type, what reads it, and the
default a missing class key falls back to. It describes; it never
forbids. A key not listed here is legal (a source's mapper may read keys
only it knows), and `lux_pipeline.config_store.ConfigCache.validate` only
checks the type of a key that is listed.

Written from the live configuration (the pipeline-configs repository)
and the code that reads them. A key no
code reads is marked ``unused``; one the code will read once a planned
item lands is marked ``planned``.
"""

import functools
import multiprocessing
import os
import re
from dataclasses import dataclass, field



@dataclass(frozen=True)
class RecordType:
    """A ``type`` a configuration record may have, and what `Config` does
    with a record of it (`Config.handle_config_record`).

    `filed`: the `Config` attribute, a dict, its records are kept in, by
    their key (`by_name`: by their ``name``); none for the records there is
    one of (base, caches, a default, globals), which `Config` places itself.
    `source`: one of the three source types. `disableable`: a record with
    ``"disabled": true`` is read but treated as not there, so ``lux config
    set <key> disabled true`` (or a local override) switches it off and
    ``unset`` brings it back. `tables`: its name starts Postgres tables
    (`StoreName`)."""
    type: str
    filed: str = ""
    by_name: bool = False
    source: bool = False
    disableable: bool = False
    tables: bool = False

    @staticmethod
    def kind_of(typ):
        """The kind a record of type `typ` is: ``source`` for the three
        source types (a source may move from one to another in a later
        store), else its type. A record's key is shared by every store: one
        in a later store replaces one of the same key read before, but only
        a record of the same kind (a source by a source, an artifact by an
        artifact). Two kinds under one key stop the configuration loading
        (`Config.check_key_clash`): both would be filed, `lux config` would
        find only one, and disabling either would take out both."""
        return "source" if typ in SOURCE_TYPES else typ


# What Config.handle_config_record accepts.
RECORDS = (
    RecordType("base"),
    RecordType("system"),
    RecordType("caches"),
    RecordType("default"),
    RecordType("globals"),
    RecordType("internal", "internal", source=True, disableable=True, tables=True),
    RecordType("external", "external", source=True, disableable=True, tables=True),
    RecordType("results", "results", source=True, disableable=True, tables=True),
    RecordType("map", "map_stores", by_name=True, disableable=True, tables=True),
    RecordType("config", "subconfig_stores", disableable=True),
    RecordType("artifact", "artifacts", disableable=True),
    RecordType("rule", "rules", disableable=True),
    RecordType("upload", "uploads", disableable=True),
)
RECORD = {r.type: r for r in RECORDS}
RECORD_TYPES = tuple(RECORD)
SOURCE_TYPES = tuple(r.type for r in RECORDS if r.source)
DISABLEABLE = tuple(r.type for r in RECORDS if r.disableable)
# default records: name -> the kind of store they hold defaults for
DEFAULT_KINDS = {"cache": "caches", "map": "map"}

# JSON types: str, int, bool, list, dict, any; path and class are strings
# with a meaning; class keys may be null (switches the component off)
TYPES = ("str", "path", "class", "url", "int", "bool", "list", "dict", "any")


@dataclass(frozen=True)
class Key:
    type: str
    help: str
    nullable: bool = False
    required: bool = False
    default: object = None      # a value, or {record type: value}
    unused: bool = False
    planned: bool = False
    roles: tuple = field(default=())   # for source keys: the source types that use it; () = all

    def default_for(self, record_type):
        if isinstance(self.default, dict) and set(self.default) <= set(SOURCE_TYPES):
            return self.default.get(record_type)
        return self.default


@dataclass(frozen=True)
class Component:
    """One of the parts `Config.instantiate` builds for a source, stored in
    its configuration under `name`; its class is the record's
    ``<name>Class`` (`key`), else `default`.

    `default`: a class path, or ``{source type: path}``; a type with none
    has the component only when its record names a class. `cache`: the
    class is given the source's configuration over the cache defaults, not
    the configuration itself. `needs`: a key of the record that must not be
    null for the component to be built at all (nothing is stored under
    `name` otherwise). `types`: the source types that have one (empty:
    all); for another type it is None whatever the record names.
    `required_for`: the source types whose record may not say null, and
    `why`, the end of the error that says so. `after`: a `Config` method
    called with the configuration once the component is built."""

    name: str
    default: object = None
    cache: bool = False
    needs: str = ""
    types: tuple = ()
    required_for: tuple = ()
    why: str = ""
    after: str = ""

    @property
    def key(self):
        return f"{self.name}Class"

    def default_for(self, record_type):
        if isinstance(self.default, dict):
            return self.default.get(record_type)
        return self.default


# A source's components, in the order they are built: a harvester reads the
# datacache, an acquirer everything before it. The one statement of the
# default classes: the catalogue below, the web UI and `Config` read it.
COMPONENTS = (
    Component("datacache", "storage.cache.postgres.DataCache", cache=True,
              required_for=SOURCE_TYPES, why="every source has a datacache"),
    # only null (or no key) says a source has no fetch template
    Component("fetcher", "process.base.fetcher.Fetcher", needs="fetch", after="give_networkmap"),
    Component("reconciler"),
    Component("indexLoader"),
    Component("harvester", {"internal": "process.base.harvester.ASHarvester"},
              types=("internal", "external")),
    # a results record may have no records of its own (marklogic: the
    # MarkLogic mapper's configuration; its documents are made as they are
    # exported)
    Component("recordcache", {"internal": "storage.cache.postgres.InternalRecordCache",
                              "external": "storage.cache.postgres.ExternalRecordCache",
                              "results": "storage.cache.postgres.InternalRecordCache"},
              cache=True, required_for=("internal", "external"),
              why="only a results record can have no recordcacheClass; "
                  "a {type} source keeps its records"),
    Component("mapper", "process.base.mapper.Mapper"),
    Component("loader", "process.base.loader.Loader"),
    # every source gets a downloader: the base class answers get_urls()
    # from remoteDumpFile / input_files, and [] with neither
    Component("downloader", "process.base.downloader.BaseDownloader"),
    Component("acquirer", "process.base.acquirer.Acquirer"),
    Component("tester"),
)
COMPONENT = {c.name: c for c in COMPONENTS}


@dataclass(frozen=True)
class Index:
    """One of a source's reconciliation indexes, named in its ``indexes``
    block:

        "indexes": {"reconcile_label": {}, "reconcile_id": {"maxAgeDays": 60}}

    Each entry is an artifact derived from the source's record when the
    configuration is read (`Config.derive_index_artifacts`, docs/artifacts.md
    "Source indexes"): ``<source>.<index>`` (`artifact_name`), one
    single-file LMDB, ``<source>.<index>.lmdb`` under
    ``<indexes_dir>/artifacts``, made by `GENERATOR`. `INDEXES` is the
    table of them."""
    name: str
    # the short word `lux counts` / `lux list` print for the index
    label: str

    GENERATOR = "lux_pipeline.artifacts.indexes.SourceIndex"
    # an entry's keys, with their defaults (mapExponent: the source's
    # mapSizeExponent, else 30)
    ENTRY_KEYS = {"maxAgeDays": 90, "errorAgeDays": None, "maxShrink": None,
                  "maxGrowth": None, "mapExponent": None}
    # the source's keys that decide what its index holds: a change to one
    # makes the index stale (the derived record's SHA-256 changes)
    BASIS_KEYS = ("indexLoaderClass", "reconcilerClass", "mapperClass", "namespace")

    @classmethod
    def of(cls, name):
        """The index named `name`; one the table does not have is its own
        label."""
        return INDEX.get(name) or cls(name, name)

    @classmethod
    def entries(cls, cfg):
        """``{index name: entry}`` of source record `cfg`'s ``indexes``
        block, the table's names only and in its order; an entry that is
        not a dict but is set counts as ``{}``."""
        block = cfg.get("indexes") or {}
        if not isinstance(block, dict):
            return {}
        out = {}
        for index in INDEXES:
            entry = block.get(index.name)
            if entry is None or entry is False:
                continue
            out[index.name] = dict(entry) if isinstance(entry, dict) else {}
        return out

    def artifact_name(self, source):
        """The artifact this index of source `source` is:
        ``<source>.<index>``."""
        return f"{source}.{self.name}"

    def record(self, cfg, entry):
        """The artifact record derived from source record `cfg`'s entry
        `entry` (a dict) for this index."""
        source = cfg["name"]
        name = self.artifact_name(source)
        exp = entry.get("mapExponent") or cfg.get("mapSizeExponent") or 30
        rec = {"type": "artifact", "name": name, "derived_from": source, "index": self.name,
               "generatorClass": self.GENERATOR, "files": [f"{name}.lmdb"], "sources": [source],
               "mapExponent": int(exp),
               # what decides the index's contents, so the record's SHA-256
               # changes with any of them
               "basis": {"index": entry, **{k: cfg.get(k) for k in self.BASIS_KEYS}}}
        for key in ("maxAgeDays", "errorAgeDays", "maxShrink", "maxGrowth"):
            value = entry.get(key, self.ENTRY_KEYS[key])
            if value is not None:
                rec[key] = value
        return rec


INDEXES = (Index("reconcile_label", "name"), Index("reconcile_id", "id"))
INDEX = {i.name: i for i in INDEXES}


@dataclass(frozen=True)
class Setting:
    """A machine setting: what differs from one machine to the next, kept
    out of the configuration records so one configuration (pipeline-configs)
    serves every machine. It is the environment's `variable` (env.template;
    `runtime` loads ./.env and ~/.lux/.env into the environment before the
    Config is built, and every worker, child lux and Ray task gets the same
    environment), else the system record's `key`, else `default`.

    `directory`: a relative value is under ``base_dir``. `default`: a tuple
    names a directory below another setting's (``("data_dir", "backups")``),
    a function is called, anything else is the value; None: there is none.
    `pattern` and `wants`: what a value must match, and the words for it."""
    key: str
    variable: str
    directory: bool = False
    number: bool = False
    required: bool = False
    default: object = None
    pattern: object = None
    wants: str = ""

    def default_for(self, cfgs):
        """The setting's default on `cfgs` (a `Config` whose earlier
        settings of `SETTINGS` are settled)."""
        default = self.default
        if isinstance(default, tuple):
            return os.path.join(getattr(cfgs, default[0]), *default[1:])
        return default() if callable(default) else default

    def problem(self, value):
        """Why `value` cannot be this setting's, as a sentence; None when
        it can (or the setting has no `pattern`)."""
        if self.pattern is None:
            return None
        if not isinstance(value, str) or not self.pattern.fullmatch(value):
            return f"{self.key} {value!r} should be {self.wants}"
        return None

    @staticmethod
    def from_env(settings, environ=None):
        """``{key: value}`` for the `settings` whose variable is set and
        not empty in `environ` (default ``os.environ``); a number where the
        setting is one. Raises ``ValueError`` naming a variable that is
        not. A value is stripped, except a secret's (`SECRET_KEYS`): a
        password's spaces are part of it."""
        environ = os.environ if environ is None else environ
        out = {}
        for setting in settings:
            value = environ.get(setting.variable)
            if value is None or not value.strip():
                continue
            if setting.key not in SECRET_KEYS:
                value = value.strip()
            if setting.number:
                try:
                    value = int(value)
                except ValueError:
                    raise ValueError(f"{setting.variable}={value!r}: a whole number is wanted")
            out[setting.key] = value
        return out


def _default_workers():
    # three less than the cores (postgres and the controlling process need
    # some), never fewer than one
    return max(1, multiprocessing.cpu_count() - 3)


# In the order `Config` settles them: a default may name a setting above it.
# A value in the environment wins over the system record's.
SETTINGS = (
    # with no default in the code: the environment or the system record says
    Setting("base_dir", "LUX_BASE_DIR", required=True),
    Setting("data_dir", "LUX_DATA_DIR", directory=True, required=True),
    Setting("exports_dir", "LUX_EXPORTS_DIR", directory=True, required=True),
    Setting("dumps_dir", "LUX_DUMPS_DIR", directory=True),
    Setting("indexes_dir", "LUX_INDEXES_DIR", directory=True, default=("data_dir",)),
    Setting("temp_dir", "LUX_TEMP_DIR", directory=True, default=("base_dir", "tmp")),
    Setting("log_dir", "LUX_LOG_DIR", directory=True),
    # where the N-Triples go (`lux export --type nt`): on the build machine
    # a sibling of exports_dir, elsewhere exports_dir itself will do
    Setting("nt_dir", "LUX_NT_DIR", directory=True, default=("exports_dir",)),
    # where the LMDB distribution stores go (`lux export --format lmdb`)
    Setting("distribution_dir", "LUX_DISTRIBUTION_DIR", directory=True, default=("exports_dir",)),
    # where `lux backup` writes (`--dest` overrides): set it on a machine
    # whose data_dir is on a small disk
    Setting("backup_dir", "LUX_BACKUP_DIR", directory=True, default=("data_dir", "backups")),
    # where artifacts and their manifest.json live (docs/artifacts.md)
    Setting("artifacts_dir", "LUX_ARTIFACTS_DIR", directory=True,
            default=("data_dir", "artifacts")),
    # the reference graph (storage/qlever/refgraph.py, docs/refgraph.md): its
    # QLever index, Qleverfile and access token (a build intermediate, like
    # the idmap snapshot); and the server's URL, by default on this machine
    Setting("refgraph_dir", "LUX_REFGRAPH_DIR", directory=True,
            default=("indexes_dir", "refgraph")),
    Setting("refgraph_url", "LUX_REFGRAPH_URL", default="http://localhost:7019"),
    # how many workers a parallel phase may start by default
    Setting("max_workers", "LUX_MAX_WORKERS", number=True, default=_default_workers),
    Setting("idmap_name", "LUX_IDMAP_NAME"),
    # this machine's name where machines share a place: an upload's
    # {machine} (backups under backup/<alias>/); lux initialize asks for it.
    # One segment of a path or an S3 key
    Setting("machine_alias", "LUX_MACHINE_ALIAS",
            pattern=re.compile(r"[a-z0-9][a-z0-9_-]{0,39}"),
            wants="lower-case letters, digits, - and _ (at most 40, starting with a letter "
                  "or digit)"),
    # on the production machine only: the name of the idmap LUX is published
    # from (sources/wikidata/uploader.py, which reads it from the environment
    # alone: the system record is every machine's)
    Setting("canonical_idmap", "LUX_CANONICAL_IDMAP"),
    # the curators' Google Sheet (the google_sheets artifact): not in the
    # configuration, which is public
    Setting("google_sheet_id", "LUX_GOOGLE_SHEET_ID"),
    # ... and the key file of a Google service account to read it as, instead
    # of the OAuth token (process/sheets.py GoogleSheetImport)
    Setting("google_service_account", "LUX_GOOGLE_SERVICE_ACCOUNT"),
    # chai's Postgres, where the AI artifacts are pulled from (a libpq
    # connection string or postgresql:// URL; artifacts/ai.py): a secret
    Setting("chai_dsn", "LUX_CHAI_DSN"),
    # the ~/.aws profile S3 reads and writes use (S3Transfer.for_configs):
    # boto3's own chain otherwise (AWS_* variables, AWS_PROFILE, the
    # instance role), which a .env cannot set (only LUX_ variables)
    Setting("aws_profile", "LUX_AWS_PROFILE"),
    # this machine's changes to the configuration's records (LocalOverrides;
    # relative to base_dir, which `Config.read_local_overrides` sees to)
    Setting("local_config_dir", "LUX_LOCAL_CONFIG"),
)
SETTING = {s.key: s for s in SETTINGS}
# ... and the Postgres connection, over the cache defaults (every Postgres
# cache and map reads them unless its own record says otherwise)
POSTGRES_SETTINGS = (
    Setting("host", "LUX_PG_HOST"),
    Setting("port", "LUX_PG_PORT", number=True),
    Setting("user", "LUX_PG_USER"),
    Setting("password", "LUX_PG_PASSWORD"),
    Setting("dbname", "LUX_PG_DBNAME"),
)
# record keys whose value is a secret: `lux config show` and the diffs it
# prints give "***" for one (`config_store.ConfigRecords.redact`), and
# `lux initialize` writes the Postgres password to the .env, never a record.
# Exact key names, case-sensitive: "Password" or "pg_password" is not one
SECRET_KEYS = ("password",)
# {variable: Setting} of every variable that says something of the machine
MACHINE_VARIABLES = {s.variable: s for s in (*SETTINGS, *POSTGRES_SETTINGS)}


class StoreName:
    """What may name a source or a map's table. A source's name starts each
    of its Postgres tables (<name>_data_cache, <name>_ext_record_cache, ...),
    and a map without a tableName is a table of its name; both go into SQL
    unquoted. So only what Postgres reads unquoted, in lower case (it folds
    the rest, and the table is then not found again by its name), and short
    enough to leave room for the suffixes within its 63-byte names."""

    PATTERN = re.compile(r"[a-z_][a-z0-9_]*")
    MAX = 40

    @classmethod
    def problem(cls, name, what="name"):
        """Why `name` cannot name a source or a map's table, as a sentence;
        None when it can."""
        if not isinstance(name, str) or not name:
            return f"{what} is missing: it names the source's tables"
        if not cls.PATTERN.fullmatch(name):
            bad = sorted({c for c in name
                          if not (c.isascii() and (c.islower() or c.isdigit() or c == "_"))})
            why = (f"it has {', '.join(repr(c) for c in bad)}" if bad
                   else "it starts with a digit")
            return (f"{what} {name!r} cannot name a Postgres table: {why}; use lower case "
                    f"letters, digits and _, starting with a letter or _")
        if len(name) > cls.MAX:
            return f"{what} {name!r} is {len(name)} characters; at most {cls.MAX}"
        return None


def _c(name, help_):
    """The catalogue entry of component `name`'s class key."""
    return _k("class", help_, default=COMPONENT[name].default)


def _k(type_, help_, **kw):
    if type_ == "class":
        kw.setdefault("nullable", True)
    return Key(type_, help_, **kw)


_NAME = _k("str", "The record's name, which the code looks it up by.", required=True)
_TYPE = _k("str", "What the record is; decides where Config files it.", required=True)

# what a cache (storage.cache) reads to write and check its JSON
_JSON_FORMAT = _k("any", "How a filesystem cache writes JSON: \"compact\", \"normalized\" "
                         "(2-space indent), or the ujson.dumps parameters as an object. "
                         "Configuration stores default to normalized, other caches to "
                         "ujson's defaults.")
_JSON_SCHEMA = _k("any", "A JSON Schema (an object, or the path of a file, relative to "
                         "base_dir) every record written is checked against: the pipeline's "
                         "own writes log problems, lux config and the web UI refuse "
                         "errors. Configuration stores default to the schema "
                         "generated from this catalogue.", nullable=True)

# A machine's directories, workers and identity map name: its .env's LUX_*
# variable (env.template, `SETTINGS`) wins over the record's key.
BASE = {
    "type": _TYPE,
    "base_dir": _k("path", "Root of the installation; relative *_dir values resolve under it. "
                           "LUX_BASE_DIR; it or this must be set."),
    "data_dir": _k("path", "Data files: the idmap update token, metatypes.json, the validator's "
                           "schemas, the same/different CSVs. LUX_DATA_DIR; it or this must "
                           "be set."),
    "exports_dir": _k("path", "Where lux export writes its JSONL files. LUX_EXPORTS_DIR; it or "
                              "this must be set."),
    "log_dir": _k("path", "Every run's status, log, record and timing files. LUX_LOG_DIR."),
    "tests_dir": _k("path", "Not read (retired 2026-12-02; experiments/make_test_dataset.py "
                            "takes <data_dir>/tests).", unused=True),
    "temp_dir": _k("path", "Scratch files, and the files the phases hand each other "
                           "(metatypes slices, reference_uris.txt). Default <base_dir>/tmp. "
                           "LUX_TEMP_DIR."),
    "indexes_dir": _k("path", "The LMDB files: the source indexes and the other LMDB "
                              "artifacts in <indexes_dir>/artifacts. Default data_dir. "
                              "LUX_INDEXES_DIR."),
    "dumps_dir": _k("path", "Downloaded dump files; relative dump paths resolve here. "
                            "LUX_DUMPS_DIR."),
    "nt_dir": _k("path", "Where N-Triples exports go. Default exports_dir. LUX_NT_DIR."),
    "distribution_dir": _k("path", "Where lux export --format lmdb builds distribution stores. "
                                   "Default exports_dir. LUX_DISTRIBUTION_DIR."),
    "backup_dir": _k("path", "Where lux backup writes. Default <data_dir>/backups. "
                             "LUX_BACKUP_DIR."),
    "artifacts_dir": _k("path", "Where lux artifact writes artifacts and their manifest.json; "
                                "an artifact's LMDB files go in <indexes_dir>/artifacts. "
                                "Default <data_dir>/artifacts. LUX_ARTIFACTS_DIR."),
    "refgraph_dir": _k("path", "The reference graph's QLever index, Qleverfile and access "
                               "token (lux refgraph). Default <indexes_dir>/refgraph. "
                               "LUX_REFGRAPH_DIR."),
    "refgraph_url": _k("url", "The reference graph's QLever server. Default "
                              "http://localhost:7019. LUX_REFGRAPH_URL."),
    "max_workers": _k("int", "Workers a parallel phase starts by default. Default: the cores "
                             "less three. LUX_MAX_WORKERS."),
    "idmap_name": _k("str", "The name of the map record that is the identity map. "
                            "LUX_IDMAP_NAME."),
    "aws_profile": _k("str", "The ~/.aws profile S3 downloads and uploads use (the idmap "
                             "backup's credentials). LUX_AWS_PROFILE, in the machine's .env; "
                             "unset: boto3's chain (AWS_* variables, AWS_PROFILE or [default], "
                             "the instance role)."),
    "machine_alias": _k("str", "This machine's short name where machines share a place: an "
                               "upload's {machine} (backups go under backup/<alias>/). "
                               "LUX_MACHINE_ALIAS: one per machine, so in its .env (lux "
                               "initialize asks for it)."),
    "google_sheet_id": _k("str", "The curators' Google Sheet, which the google_sheets artifact "
                                 "is made from. LUX_GOOGLE_SHEET_ID: keep it in the .env, not "
                                 "a public configuration."),
    "google_service_account": _k("path", "The key file (JSON) of a Google service account the "
                                         "sheet is read as, instead of the OAuth token in "
                                         "~/.lux; the sheet must be shared with it. "
                                         "LUX_GOOGLE_SERVICE_ACCOUNT: keep it in the .env, not "
                                         "a public configuration."),
    "internal_uri": _k("url", "The namespace of LUX's own records; YUIDs are minted under it."),
    "validatorClass": _k("class", "The record validator (reads <data_dir>/schema)."),
    "extension_roots": _k("list", "Top-level packages outside lux_pipeline whose classes a "
                                  "*Class value may name (a deployment's own code), a list of "
                                  "bare names. Default none: a *Class path outside lux_pipeline "
                                  "is refused, and lux config check does not import it."),
    "validate_allow_underscore_properties": _k("bool", "Whether properties starting with _ pass "
                                                       "validation."),
    "allow_network": _k("bool", "Whether fetchers and harvesters may go to the network."),
    "debug_reconciliation": _k("bool", "Record how reconciliation connected records (lux viz)."),
    "max_distance": _k("int", "How many reference hops from a build's records are built too."),
    "reconcile_min_equivs": _k("int", "Read by the reconciler."),
    "ok_record_types": _k("dict", "Linked Art class -> the kind of record it is stored as."),
    "parent_record_types": _k("dict", "Concept subclass -> the class its identity is kept "
                                      "under."),
    "reconcile_record_types": _k("list", "The classes the reconcilers look at."),
    "do_not_reidentify": _k("list", "URI fragments the reidentifier leaves alone."),
    "other_external_matches": _k("list", "URI fragments of known external namespaces with no "
                                         "configured source; kept rather than dropped."),
    "external_uri_rewrites": _k("dict", "URI prefix -> its canonical form, applied first."),
    "path_types": _k("dict", "Source key holding a path -> the *_dir key it is relative to."),
    "activitystreams_cache_source": _k("str", "The source whose datacache holds harvested "
                                              "activity stream pages."),
    "subconfigs": _k("list", "Not read: sub-config stores are 'config' records.", unused=True),
    "web": _k("dict", "lux serve settings (host, port); --host/--port win."),
}

_DEADLOCK_RETRIES = _k("int", "Postgres stores: how many times a statement is tried when "
                              "Postgres makes it a deadlock's victim (default 5). On the cache "
                              "defaults it is every cache's and map's.")
_DEADLOCK_BACKOFF = _k("any", "Postgres stores: seconds waited after the first deadlock, longer "
                              "after each (default 0.05). On the cache defaults it is every "
                              "cache's and map's.")

CACHES = {
    "name": _k("str", "A label; the caches record is found by its type."),
    "type": _TYPE,
    "host": _k("str", "Postgres host; empty for the local socket."),
    "port": _k("int", "Postgres port."),
    "user": _k("str", "Postgres user; empty for the operating-system user."),
    "password": _k("str", "Postgres password; better LUX_PG_PASSWORD in the .env (0600), where "
                          "lux initialize puts it: lux config show prints it as ***."),
    "dbname": _k("str", "Postgres database; empty for the operating-system user's."),
    "connect": _k("bool", "Not read.", unused=True),
    "overwrite": _k("bool", "Whether a write replaces a record already there."),
    "change_types": _k("bool", "Not read.", unused=True),
    "refresh_delta": _k("any", "Not read.", nullable=True, unused=True),
    "cursor_size": _k("int", "Rows a server-side cursor fetches at a time."),
    "deadlock_retries": _DEADLOCK_RETRIES,
    "deadlock_backoff": _DEADLOCK_BACKOFF,
    "export_path": _k("path", "Not read.", unused=True),
    "base_dir": _k("path", "For filesystem caches: the directory they live under."),
    "json_format": _JSON_FORMAT,
    "json_schema": _JSON_SCHEMA,
}

MAP = {
    "name": _NAME,
    "type": _TYPE,
    "storeClass": _k("class", "The store.", required=True,
                     default="storage.idmap.postgres.IdMap"),
    "tableName": _k("str", "Postgres maps: the table (default the map's name)."),
    "masterMap": _k("str", "A subsidiary idmap: the map it is a partial view of."),
    "keepMissing": _k("list", "Postgres idmap: source names or URI prefixes `lux pg-maintain "
                              "--expire-yuids` never expires; a YUID with any member under "
                              "one is kept whole."),
    "prefix_map_out": _k("dict", "Short prefix -> namespace for the keys the map stores."),
    "base_dir": _k("path", "Filesystem maps: the directory the map's file is in."),
    "memoryCacheSize": _k("int", "Postgres idmap: lookups a worker keeps in memory (default "
                                 "200000)."),
    "asyncCommit": _k("bool", "Reference queues: whether to commit without waiting for the disk "
                              "(default true: they are rebuilt every build)."),
    "copyUpdateToken": _k("bool", "A subsidiary idmap: whether a YUID copied from the master is "
                                  "registered under this build's token (default true)."),
    "logChanges": _k("bool", "A subsidiary idmap: whether to keep the <table>_changes audit "
                             "trail (default true)."),
    "pgHost": _k("str", "Postgres maps: the server, when not the caches'."),
    "pgPort": _k("int", "Postgres maps: its port, when not the caches'."),
    "pgUser": _k("str", "Postgres maps: its user, when not the caches'."),
    "pgDbname": _k("str", "Postgres maps: its database, when not the caches'."),
    "deadlock_retries": _DEADLOCK_RETRIES,
    "deadlock_backoff": _DEADLOCK_BACKOFF,
}

CONFIG = {
    "name": _NAME,
    "type": _TYPE,
    "base_dir": _k("path", "The directory the store's <name>_<tabletype> directory is in; "
                           "relative to the configuration directory.", required=True),
    "tabletype": _k("str", "The directory suffix (default cache: <name>_cache)."),
    "datacacheClass": _k("class", "The store's class.",
                         default="lux_pipeline.config_store.ConfigCache"),
    "json_format": _JSON_FORMAT,
    "json_schema": _JSON_SCHEMA,
}

ARTIFACT = {
    "name": _NAME,
    "type": _TYPE,
    "generatorClass": _k("class", "The generator that makes the artifact's files "
                                  "(lux_pipeline.artifacts); a record with input_files, "
                                  "remoteDumpFile or downloaderClass and none is downloaded "
                                  "(lux_pipeline.artifacts.download.Download)."),
    "files": _k("list", "The artifact's files, relative to artifacts_dir (an .lmdb file: "
                          "to <indexes_dir>/artifacts).",
                required=True),
    "sources": _k("list", "The sources the artifact is made from: each must be configured and "
                          "its datacache loaded before lux artifact makes it."),
    "artifacts": _k("list", "A compiled store's members: the artifacts it is compiled from, in "
                            "order (a later one wins); each configured, and made before lux "
                            "artifact makes the store."),
    "inputs": _k("list", "Artifacts the generator reads but is not compiled from (a source's "
                         "index, <source>.reconcile_label): each configured, and made before "
                         "lux artifact makes this one; one made again since makes it stale."),
    "maxAgeDays": _k("int", "Older than this, the artifact is stale (a warning); absent or null: "
                            "never by age.", nullable=True),
    "errorAgeDays": _k("int", "Older than this, the artifact is an error: lux build makes it "
                              "again in its artifacts phase and stops if that fails; absent "
                              "or null: never by age.", nullable=True),
    "maxShrink": _k("any", "lux artifact refuses to replace a file whose row count drops by more "
                           "than this fraction (default 0.5) unless --force."),
    "maxGrowth": _k("any", "lux artifact refuses to replace a file whose row count grows by more "
                           "than this share (0.25: a quarter more) unless --force; absent or "
                           "null: no limit.", nullable=True),
    "input_files": _k("dict", "A downloaded artifact's files: {type: [{url, path, checksum}]}, "
                              "each path one of files (relative to artifacts_dir)."),
    "remoteDumpFile": _k("url", "A downloaded artifact's one URL, saved to dumpFilePath."),
    "dumpFilePath": _k("path", "Where remoteDumpFile is saved: one of files."),
    "download_verify_ssl": _k("bool", "Verify the download's TLS certificate (default true)."),
    "download_connections": _k("int", "Connections to fetch each big file over (default 1), where "
                                      "the server gives byte ranges and allows several."),
    "downloaderClass": _k("class", "The downloader of a downloaded artifact (default "
                                   "BaseDownloader): a subclass finds the URL behind a splash "
                                   "page. Naming one makes the record a download."),
    "*": _k("any", "The generator's own settings: see its required_keys and optional_keys."),
}

RULE = {
    "name": _NAME,
    "type": _TYPE,
    "ruleClass": _k("class", "The rule (lux_pipeline.artifacts.rules): what it looks for in a record and "
                             "how it changes it.", required=True, nullable=False),
    "table": _k("str", "The table the rule reads: rows the rule_tables store's members give "
                       "under this name (the sheet's Parenthetical Places tab gives "
                       "parenthetical_places).", required=True),
    "sources": _k("list", "The sources whose mappers apply the rule.", required=True),
    "classes": _k("list", "The classes of record it looks at (default: the rule class's)."),
    "mode": _k("str", "One of the rule class's modes, the first its default. replace: the "
                      "rule's value replaces the property's; add_if_none: only a record "
                      "without the property gets it; append: added to the property."),
    "note": _k("str", "What the rule is for, for people."),
    "*": _k("any", "The rule class's own settings: see its required_keys and optional_keys."),
}

UPLOAD = {
    "name": _NAME,
    "type": _TYPE,
    "uploaderClass": _k("class", "The uploader: which files go (lux_pipeline.process.base."
                                 "uploader).",
                        default="lux_pipeline.process.base.uploader.FileUploader"),
    "dest": _k("str", "Where they go: s3://bucket/prefix/. {name}, {machine} (machine_alias), "
                      "{host}, {date} and {token} are filled in when the upload starts. Only the place: credentials are "
                      "the machine's own.", required=True),
    "region": _k("str", "The bucket's region, when the default one cannot reach it."),
    "note": _k("str", "What the upload is for, for people."),
    "after": _k("str", "A lux build phase: the build runs this upload when that phase is done "
                       "(the idmap backup: identify); or update: lux update runs it after "
                       "its export step (its patch files)."),
    "required": _k("bool", "true: lux build refuses to start (--force overrides) when this "
                           "machine cannot write to dest or what it uploads changed since it "
                           "was last uploaded."),
    "map": _k("str", "IdmapBackupUploader: the map backed up (default: idmap_name)."),
    "keep": _k("int", "IdmapBackupUploader: backups kept on this machine, in "
                      "<backup_dir>/offsite/<name>/ (default 2). LuxIdPlanner: plans kept on "
                      "this machine, in <data_dir>/wikidata_ids/ (default 7)."),
    "maxChange": _k("any", "LuxIdPlanner: the share of the LUX ids on Wikidata a plan may "
                             "replace or remove before it is refused (default 0.25)."),
    "edits": _k("str", "LuxIdPlanner: the artifact of the bot's edits (default "
                       "wikidata_lux_id_edits)."),
    "perMinute": _k("int", "LuxIdUploader: requests to Wikidata a minute when a plan is sent, "
                           "shared by every worker (default 60)."),
    "plans": _k("url", "LuxIdUploader: the s3://bucket/prefix/ LuxIdPlanner publishes its "
                       "plans to (its dest, filled in); the latest one there is sent. Without "
                       "it only --file can name a plan."),
    "from": _k("str", "FileUploader: the directory setting the files are below (exports_dir, "
                      "nt_dir, distribution_dir, ...)."),
    "path": _k("str", "FileUploader: a directory below from (default: from itself)."),
    "include": _k("list", "FileUploader: globs on a file's name or path below; only the files "
                          "matching one go (default: every file)."),
    "exclude": _k("list", "FileUploader: globs; a file matching one does not go."),
    "*": _k("any", "The uploader's own settings: see its required_keys and optional_keys."),
}

GLOBALS = {
    "type": _TYPE,
    "*": _k("str", "A name the code uses -> an AAT id (3...), a Wikidata Q-id, or a URI; looked "
                   "up in the idmap when the configuration is built."),
}

SOURCE = {
    "name": _NAME,
    "type": _TYPE,
    "namespace": _k("url", "The namespace of the source's URIs; also its idmap prefix.",
                    required=True),
    "matches": _k("list", "URI fragments that identify the source's URIs."),
    "fetch": _k("url", "URI template for fetching one record ({identifier}); the acquirer "
                       "needs a fetcher, which only this key gives. Null, as left out: no "
                       "fetcher.", nullable=True),
    "merge_order": _k("int", "Precedence when records are merged; lower wins."),
    "activitystreams": _k("list", "Activity stream collections the harvester reads."),
    "activitystreams_cache_source": _k("str", "The source whose datacache holds the harvested "
                                              "pages."),
    "feedDir": _k("path", "The directory of a file feed (harvesterClass "
                          "process.base.file_feed.FileHarvester), relative to data_dir; "
                          "default <data_dir>/feeds/<name>."),
    "wikidata_property": _k("list", "Wikidata properties holding this source's identifiers."),
    "harvesterClass": _c("harvester", "The harvester."),
    "harvestProtocolClass": _k("class", "The harvester's protocol (how pages are read)."),
    "mapperClass": _c("mapper", "The mapper (raw data to Linked Art)."),
    "loaderClass": _c("loader", "The loader (dump files to the datacache)."),
    "downloaderClass": _c("downloader", "The downloader (dump files from the web)."),
    "fetcherClass": _c("fetcher", "The fetcher (one record from the web), when fetch is set."),
    "acquirerClass": _c("acquirer", "The acquirer (a record from the caches, fetching and "
                                    "mapping as needed)."),
    "reconcilerClass": _c("reconciler", "The source's reconciler."),
    "indexLoaderClass": _c("indexLoader", "Builds the source's reconcile indexes."),
    "testerClass": _c("tester", "A tester."),
    "datacacheClass": _c("datacache", "The raw-record cache."),
    "recordcacheClass": _c("recordcache", "The mapped-record cache. null on a results record "
                                          "for none (marklogic: its documents are made as they "
                                          "are exported); a source must have one."),
    "indexes": _k("dict", "The source's reconcile indexes, each an artifact <source>.<index> "
                          "(reconcile_label, reconcile_id) -> {maxAgeDays (default 90), "
                          "errorAgeDays, maxShrink, maxGrowth, mapExponent}; made by lux "
                          "artifact."),
    "mapSizeExponent": _k("int", "LMDB map size of the source's indexes, as a power of two "
                                 "(default 30)."),
    "download_connections": _k("int", "Connections to fetch each big file over (default 1), where "
                                      "the server gives byte ranges and allows several."),
    "dumpFilePath": _k("path", "The dump file the loader reads (relative to dumps_dir)."),
    "dumpFileType": _k("str", "The dump's format, e.g. tar.gz/json."),
    "remoteDumpFile": _k("url", "Where the dump is downloaded from."),
    "rsync": _k("any", "What lux download copies with rsync: a source (rsync://host/module/path/, "
                       "host::module/path, user@host:path) or {source, path, include, exclude, "
                       "options, delete, type}, or a list of them; see "
                       "process/network/rsync.py (RsyncTransfer)."),
    "s3": _k("any", "What lux download copies from Amazon S3, as aws s3 sync would: "
                    "s3://bucket/prefix/ (or one object) or {source, path, include, exclude, "
                    "delete, unsigned, profile, region, type, settleMinutes, maxShrink, skipPrefixes}, or a list of "
                    "them; a glob in the prefix's last directory takes the newest matching "
                    "prefix; see process/network/s3.py (S3Transfer; boto3, the .[s3] extra)."),
    "input_files": _k("dict", "Dump files by load type: [{url, path, type, slice, identifier, include, "
                              "checksum, decompress}] "
                              "(the loader DSL; decompress: bz2 or gz, lux download saves the "
                              "file decompressed; identifier: \"name\", \"record\" or {from, "
                              "fields, form}, see process/base/loader.py)."),
    "dumps_dir": _k("path", "The source's directory under dumps_dir (lux guess-dump-type)."),
    "totalRecords": _k("int", "How many records the dump holds (for progress)."),
    "downloadMdUrl": _k("url", "Read by the ror, oclc and orcid downloaders (orcid: the "
                               "year's figshare article)."),
    "shards": _k("int", "orcid: how many JSON Lines files lux download splits the "
                        "summaries dump into (default 24)."),
    "downloadUrlBase": _k("url", "Read by the oclc downloader."),
    "downloadXPath": _k("str", "Read by the ror and oclc downloaders."),
    "externalLinksPath": _k("path", "LC's external links (external_links.nt, or .nt.zip as downloaded), under data_dir else dumps_dir: the lc loader merges them into the records; loads without them, with a warning, when missing."),
    "networkmap_name": _k("str", "The map that records failed fetches (default networkmap)."),
    "validate_on_acquire": _k("bool", "Validate each record as it is mapped."),
    "raise_on_validation_error": _k("bool", "With validate_on_acquire: fail on an invalid "
                                            "record."),
    "ignore_sources_for_records": _k("list", "Read by the acquirer."),
    "allowed_licenses": _k("list", "wikimedia: the licence codes an image may have (default pd, "
                                   "cc0, cc-by-4.0, cc-by-sa-4.0); read by the mapper and the "
                                   "dump loader."),
    "image_extensions": _k("list", "wikimedia: the file extensions of the images shown (default "
                                   "jpg, jpeg, png, gif, webp, svg); read by the mapper and the "
                                   "dump loader."),
    "debug": _k("any", "The acquirer's debug flag."),
    "idmap_name": _k("str", "Results: the identity map the records are keyed by."),
    "trash_non_yale_images": _k("bool", "merged: drop images that are not Yale's."),
    "portal": _k("any", "lux portal tags the merged records this source's records lead to: "
                        "true tags them with the source's name, a string with that tag "
                        "(e.g. \"ypm\" for a renamed source).", roles=("internal",)),
    "trust_place_hierarchy": _k("bool", "Keep this source's place hierarchy (part_of): merge "
                                        "keeps it beside an external member's instead of "
                                        "deleting it, and the final mapper keeps a place's only "
                                        "parent when the place has a member from this source "
                                        "(default false; ypm, #394).", roles=("internal",)),
}

_DISABLED = _k("bool", "true: the record is read but treated as not there (`DISABLEABLE`): "
                       "lux config set <key> disabled true switches it off (--local on this "
                       "machine only), unset brings it back.")
for _keys in (SOURCE, MAP, CONFIG, ARTIFACT, RULE, UPLOAD):
    _keys["disabled"] = _DISABLED

KEYS = {"base": BASE, "system": BASE, "caches": CACHES, "map": MAP,
        "config": CONFIG, "globals": GLOBALS, "internal": SOURCE, "external": SOURCE,
        "results": SOURCE, "artifact": ARTIFACT, "rule": RULE, "upload": UPLOAD}


def keys_for(record):
    """The catalogue for a record (a dict) or a record type: ``{key: Key}``.
    A default record gets the keys of the kind it holds defaults for."""
    if isinstance(record, dict):
        typ = record.get("type")
        if typ == "default":
            kind = DEFAULT_KINDS.get(record.get("name"))
            keys = dict(KEYS.get(kind, {})) if kind else {}
            keys.update({"name": _k("str", "The kind of store these defaults are for: cache "
                                           "or map.", required=True),
                         "type": _TYPE})
            for k in keys:
                if keys[k].required and k not in ("name", "type"):
                    keys[k] = Key(**{**keys[k].__dict__, "required": False})
            return keys
        return KEYS.get(typ, {})
    return KEYS.get(record, {})


def known(record, key):
    """The `Key` for `key` in `record`'s catalogue, or None."""
    keys = keys_for(record)
    return keys.get(key) or keys.get("*")


def class_defaults(record_type):
    """``{class key: the class used when the key is absent}`` for a record
    type (from Config.instantiate and friends)."""
    out = {}
    for k, spec in keys_for(record_type).items():
        if spec.type == "class":
            d = spec.default_for(record_type)
            if d:
                out[k] = d
    return out


TEMPLATES = {
    "internal": lambda n: {"name": n, "type": "internal", "namespace": "", "matches": [],
                           "fetch": "", "merge_order": 100},
    "external": lambda n: {"name": n, "type": "external", "namespace": "", "matches": [],
                           "fetch": "", "merge_order": 100},
    "results": lambda n: {"name": n, "type": "results", "namespace": "", "acquirerClass": None},
    "map": lambda n: {"name": n, "type": "map", "storeClass": ""},
    "config": lambda n: {"name": n, "type": "config", "base_dir": ""},
    "artifact": lambda n: {"name": n, "type": "artifact", "generatorClass": "",
                           "files": [], "maxAgeDays": 90, "errorAgeDays": 365},
    "rule": lambda n: {"name": n, "type": "rule", "ruleClass": "", "table": n, "sources": []},
    "upload": lambda n: {"name": n, "type": "upload", "dest": "", "from": "exports_dir",
                         "include": []},
    "default": lambda n: {"name": n, "type": "default"},
    "globals": lambda n: {"type": "globals"},
    "caches": lambda n: {"name": "_caches", "type": "caches"},
}


def template(record_type, name):
    """A starting point for a new record: its name and type and the keys
    the record must have, empty where only a person can fill them in
    (`ConfigCache.validate` says which). ValueError for base and
    system (one per installation) and unknown types."""
    if record_type not in TEMPLATES:
        raise ValueError(f"no template for a {record_type!r} record")
    return TEMPLATES[record_type](name)


# --- the catalogue as a JSON Schema ----------------------------------------------------------

_SCHEMA_TYPES = {"str": "string", "path": "string", "class": "string", "url": "string",
                 "int": "integer", "bool": "boolean", "list": "array", "dict": "object"}
EMPTY = ("", None, [], {})


def key_schema(spec, required=False):
    """The JSON Schema of one catalogued key: its type (null too when
    nullable), its help as the description and, when the record needs it,
    not empty."""
    out = {"description": spec.help}
    if spec.type in _SCHEMA_TYPES:
        jtype = _SCHEMA_TYPES[spec.type]
        out["type"] = [jtype, "null"] if spec.nullable else jtype
    if required:
        out["not"] = {"enum": list(EMPTY)}
    return out


def _record_schema(keys):
    props, required = {}, []
    for k, spec in keys.items():
        if k == "*":
            continue
        need = spec.required and k not in ("name", "type")
        props[k] = key_schema(spec, need)
        if spec.required:
            required.append(k)
    out = {"type": "object", "properties": props, "required": required}
    if "*" in keys:
        out["additionalProperties"] = key_schema(keys["*"])
    return out


def _when(**consts):
    return {"properties": {k: {"const": v} for k, v in consts.items()}, "required": list(consts)}


@functools.cache
def json_schema():
    """The catalogue as one JSON Schema (draft 2020-12) for any
    configuration record: ``type`` one of `RECORD_TYPES`, then each
    type's keys (a default record's by its ``name``). Like the catalogue
    it describes and never forbids: a key it does not list is allowed.
    Configuration stores check every record written against it."""
    defs, branches = {}, []
    for typ in RECORD_TYPES:
        if typ == "default":
            continue
        defs[typ] = _record_schema(keys_for(typ))
        branches.append({"if": _when(type=typ), "then": {"$ref": f"#/$defs/{typ}"}})
    branches.append({"if": _when(type="default"),
                     "then": {"properties": {"name": {"enum": list(DEFAULT_KINDS)}},
                              "required": ["name"]}})
    for name in DEFAULT_KINDS:
        defs[f"default-{name}"] = _record_schema(keys_for({"type": "default", "name": name}))
        branches.append({"if": _when(type="default", name=name),
                         "then": {"$ref": f"#/$defs/default-{name}"}})
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "title": "LUX pipeline configuration record",
        "type": "object",
        "required": ["type"],
        "properties": {"type": {"enum": list(RECORD_TYPES)}},
        "allOf": branches,
        "$defs": defs,
    }


@functools.cache
def validator():
    """The validator for `json_schema`."""
    from jsonschema import Draft202012Validator
    return Draft202012Validator(json_schema())
