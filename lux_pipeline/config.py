import copy
import json
import os
import re
import logging
import importlib
import multiprocessing
from .storage.uricache import URICache, _MISSING


logger = logging.getLogger("lux_pipeline")

# What may come before a source's `matches` entry in a URI it names: a
# scheme, slashes, and whole host labels ("https://sws." before
# "geonames.org/", "https:/" before "/orcid.org/"); never a path or a
# query. A match found further in ("http://vocab.getty.edu/ulan/1/https://
# ycba-lux.s3.amazonaws.com/v3/...", from a Wikidata ULAN ID anyone can
# edit) names nothing.
MATCH_PREFIX = re.compile(r"(?:[A-Za-z][A-Za-z0-9+.-]*:)?/*(?:[A-Za-z0-9-]+\.)*")
# characters no identifier has: control characters. A tab or a newline
# would split the assertions, references and other files written a line
# per record into lines nobody wrote (forged identity edges)
CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]")


def match_at_start(uri, m):
    """Whether `uri` names `m` where a source's namespace starts
    (`MATCH_PREFIX`), not somewhere in its path."""
    i = uri.find(m)
    return i >= 0 and MATCH_PREFIX.fullmatch(uri, 0, i) is not None

# Object paths from configs written before the package was renamed from
# `pipeline` to `lux_pipeline` and the category level (`sources.authorities.lc`
# -> `sources.lc`) was removed. Each distinct legacy path is warned about once.
_LEGACY_PACKAGE_PREFIX = "pipeline."
_LEGACY_SOURCE_CATEGORY = re.compile(
    r"^((?:lux_pipeline\.)?sources\.)(?:archives|authorities|general|libraries|museums)\.(.+)$"
)
_warned_legacy_paths = set()


def _warn_legacy_once(old, new):
    if old not in _warned_legacy_paths:
        _warned_legacy_paths.add(old)
        logger.warning(f"Config refers to '{old}'; update it to '{new}'")


def modern_object_path(path):
    """`path` rewritten from the pre-rename layout: ``pipeline.`` became
    ``lux_pipeline.``, and ``sources.<category>.`` lost its category.
    No logging."""
    new = path
    if new.startswith(_LEGACY_PACKAGE_PREFIX):
        new = "lux_pipeline." + new[len(_LEGACY_PACKAGE_PREFIX):]
    m = _LEGACY_SOURCE_CATEGORY.match(new)
    if m:
        new = m.group(1) + m.group(2)
    return new


def _modernize_object_type(objectType):
    """`modern_object_path`, warning once per path when it rewrites."""
    new = modern_object_path(objectType)
    if new != objectType:
        _warn_legacy_once(objectType, new)
    return new


def _resolve(path):
    """``(object, exception, message, modern)`` for a dotted object path,
    without logging or raising: the object or None; when it cannot be
    had, the exception importObject raises and a sentence for people;
    and the path to write instead when `path` uses the pre-rename layout
    (else None). A path not under ``lux_pipeline.`` is tried as given and
    then under it; a module that exists but fails to import (a missing
    dependency, say) is that module's error, not "no module"."""
    modern = modern_object_path(path)
    legacy = modern if modern != path else None
    if "." not in modern:
        return (None, ValueError(f"Need module.class instead of {modern}"),
                f"{path!r} is not a module.Class path", legacy)
    candidates = [modern] if modern.startswith("lux_pipeline.") else [modern, f"lux_pipeline.{modern}"]
    first, message = None, None
    for cand in candidates:
        modname, _, clsname = cand.rpartition(".")
        try:
            module = importlib.import_module(modname)
        except ModuleNotFoundError as e:
            if e.name and (modname == e.name or modname.startswith(e.name + ".")):
                first = first or e
                message = f"no module {modname}"
                continue
            return None, e, f"importing {modname}: {e}", legacy
        except Exception as e:
            return None, e, f"importing {modname}: {type(e).__name__}: {e}", legacy
        if not hasattr(module, clsname):
            return (None, AttributeError(f"module {modname!r} has no attribute {clsname!r}"),
                    f"{modname} has no {clsname}", legacy)
        return getattr(module, clsname), None, None, legacy
    return None, first, message, legacy


def resolve_object(path):
    """``(object or None, error or None, modern path or None)`` for a
    dotted object path, resolved exactly as `importObject` resolves it but
    without logging or raising: for checking a configuration (the error
    is a sentence, the modern path is what to write instead of a
    pre-rename one)."""
    obj, _, message, modern = _resolve(path)
    return obj, message, modern


# c.f. https://github.com/cheshire3/cheshire3/blob/develop/cheshire3/dynamic.py#L43
def importObject(objectType):
    """The object a dotted path names (a ``*Class`` value, say); None for
    an empty one. A pre-rename path works, with a warning once. Raises
    ValueError (no dot), ModuleNotFoundError, AttributeError (no such
    class), or the module's own import error, logged as critical."""
    if not objectType:
        return None
    obj, exc, _, modern = _resolve(objectType)
    if modern:
        _warn_legacy_once(objectType, modern)
    if exc is not None:
        if not isinstance(exc, (ValueError, AttributeError)):
            logger.critical(f"Could not import {modern or objectType}: {exc}")
        raise exc
    return obj


# --- source indexes ------------------------------------------------------------
#
# A source's reconciliation indexes are named in its ``indexes`` block:
#
#     "indexes": {"reconcile_label": {}, "reconcile_id": {"maxAgeDays": 60}}
#
# Each entry is an artifact derived from the source's record when the
# configuration is read (`Config.derive_index_artifacts`, docs/artifacts.md
# "Source indexes"): ``<source>.<index>``, one single-file LMDB,
# ``<source>.<index>.lmdb`` under ``<indexes_dir>/artifacts``, made by
# `lux_pipeline.artifacts.indexes.SourceIndex`.

INDEX_NAMES = ("reconcile_label", "reconcile_id")
# the short words `lux counts` / `lux list` print for each index
INDEX_LABELS = {"reconcile_label": "name", "reconcile_id": "id"}
INDEX_GENERATOR = "lux_pipeline.artifacts.indexes.SourceIndex"
# an index entry's keys, with their defaults (mapExponent: the source's
# mapSizeExponent, else 30)
INDEX_ENTRY_KEYS = {"maxAgeDays": 90, "errorAgeDays": None, "maxShrink": None,
                    "mapExponent": None}
# the source's keys that decide what its index holds: a change to one makes
# the index stale (the derived record's SHA-256 changes)
INDEX_BASIS_KEYS = ("indexLoaderClass", "reconcilerClass", "mapperClass", "namespace")


def index_artifact_name(source, index):
    """The artifact `index` of source `source` is: ``<source>.<index>``."""
    return f"{source}.{index}"


def index_record(cfg, index, entry):
    """The artifact record derived from source record `cfg`'s index
    `index` (its ``indexes`` entry `entry`, a dict)."""
    source = cfg["name"]
    name = index_artifact_name(source, index)
    exp = entry.get("mapExponent") or cfg.get("mapSizeExponent") or 30
    rec = {"type": "artifact", "name": name, "derived_from": source, "index": index,
           "generatorClass": INDEX_GENERATOR, "files": [f"{name}.lmdb"], "sources": [source],
           "mapExponent": int(exp),
           # what decides the index's contents, so the record's SHA-256 changes
           # with any of them
           "basis": {"index": entry, **{k: cfg.get(k) for k in INDEX_BASIS_KEYS}}}
    for key in ("maxAgeDays", "errorAgeDays", "maxShrink"):
        value = entry.get(key, INDEX_ENTRY_KEYS[key])
        if value is not None:
            rec[key] = value
    return rec


def source_index_entries(cfg):
    """``{index: entry}`` of source record `cfg`'s ``indexes`` block, the
    canonical names only, in `INDEX_NAMES` order; an entry that is not a
    dict but is set counts as ``{}``."""
    block = cfg.get("indexes") or {}
    if not isinstance(block, dict):
        return {}
    out = {}
    for name in INDEX_NAMES:
        entry = block.get(name)
        if entry is None or entry is False:
            continue
        out[name] = dict(entry) if isinstance(entry, dict) else {}
    return out


def record_origin(cache, key, store=None):
    """``{"store": store, "path": <the record's file>}`` for record `key`
    of a configuration cache; the path is None for a store that is not a
    directory of files."""
    path_of = getattr(cache, "_path", None)
    path = os.path.abspath(path_of(key)) if path_of is not None else None
    return {"store": store, "path": path}


# A source's name starts each of its Postgres tables (<name>_data_cache,
# <name>_ext_record_cache, ...), and a map without a tableName is a table of
# its name; both go into SQL unquoted. So only what Postgres reads unquoted,
# in lower case (it folds the rest, and the table is then not found again by
# its name), and short enough to leave room for the suffixes within its
# 63-byte names.
STORE_NAME_RE = re.compile(r"[a-z_][a-z0-9_]*")
MAX_STORE_NAME = 40


def store_name_problem(name, what="name"):
    """Why `name` cannot name a source or a map's table, as a sentence; None
    when it can."""
    if not isinstance(name, str) or not name:
        return f"{what} is missing: it names the source's tables"
    if not STORE_NAME_RE.fullmatch(name):
        bad = sorted({c for c in name if not (c.isascii() and (c.islower() or c.isdigit() or c == "_"))})
        why = (f"it has {', '.join(repr(c) for c in bad)}" if bad
               else "it starts with a digit")
        return (f"{what} {name!r} cannot name a Postgres table: {why}; use lower case letters, "
                f"digits and _, starting with a letter or _")
    if len(name) > MAX_STORE_NAME:
        return f"{what} {name!r} is {len(name)} characters; at most {MAX_STORE_NAME}"
    return None


# The class a configuration directory or sub-config store is read with
# (lux_pipeline.config_store.ConfigCache: an FsCache writing normalized JSON
# checked against the catalogue's schema). A "config" record naming plain
# FsCache, or no class, gets it.
CONFIG_CACHE_CLASS = "lux_pipeline.config_store.ConfigCache"
# Machine settings from the environment (env.template): what differs from
# one machine to the next, kept out of the configuration records so one
# configuration (pipeline-configs) serves every machine. `runtime` loads
# ./.env and ~/.lux/.env into the environment before the Config is built,
# and every worker, child lux and Ray task gets the same environment. A
# value here wins over the system record's; with neither, the code's
# default (temp_dir, indexes_dir, nt_dir, ... below) as before.
ENV_SETTINGS = {
    "LUX_BASE_DIR": "base_dir",
    "LUX_DATA_DIR": "data_dir",
    "LUX_EXPORTS_DIR": "exports_dir",
    "LUX_DUMPS_DIR": "dumps_dir",
    "LUX_INDEXES_DIR": "indexes_dir",
    "LUX_TEMP_DIR": "temp_dir",
    "LUX_LOG_DIR": "log_dir",
    "LUX_NT_DIR": "nt_dir",
    "LUX_DISTRIBUTION_DIR": "distribution_dir",
    "LUX_BACKUP_DIR": "backup_dir",
    "LUX_ARTIFACTS_DIR": "artifacts_dir",
    # the reference graph (storage/refgraph.py, docs/refgraph.md): its
    # QLever index, Qleverfile and access token; and the server's URL
    "LUX_REFGRAPH_DIR": "refgraph_dir",
    "LUX_REFGRAPH_URL": "refgraph_url",
    "LUX_MAX_WORKERS": "max_workers",
    "LUX_IDMAP_NAME": "idmap_name",
    # this machine's name where machines share a place: an upload's
    # {machine} (backups under backup/<alias>/); lux initialize asks for it
    "LUX_MACHINE_ALIAS": "machine_alias",
    # on the production machine only: the name of the idmap LUX is published
    # from (sources/wikidata/uploader.py, which reads it from the environment
    # alone: the system record is every machine's)
    "LUX_CANONICAL_IDMAP": "canonical_idmap",
    # the curators' Google Sheet (the google_sheets artifact): not in the
    # configuration, which is public
    "LUX_GOOGLE_SHEET_ID": "google_sheet_id",
    # ... and the key file of a Google service account to read it as, instead
    # of the OAuth token (process/sheets.py GoogleSheetImport)
    "LUX_GOOGLE_SERVICE_ACCOUNT": "google_service_account",
    # chai's Postgres, where the AI artifacts are pulled from (a libpq
    # connection string or postgresql:// URL; artifacts/ai.py): a secret
    "LUX_CHAI_DSN": "chai_dsn",
    # the ~/.aws profile S3 reads and writes use (S3Transfer.for_configs):
    # boto3's own chain otherwise (AWS_* variables, AWS_PROFILE, the
    # instance role), which a .env cannot set (only LUX_ variables)
    "LUX_AWS_PROFILE": "aws_profile",
    # this machine's changes to the configuration's records (LocalOverrides)
    "LUX_LOCAL_CONFIG": "local_config_dir",
}
# ... and the Postgres connection, over the cache defaults (every Postgres
# cache and map reads them unless its own record says otherwise)
ENV_POSTGRES = {
    "LUX_PG_HOST": "host",
    "LUX_PG_PORT": "port",
    "LUX_PG_USER": "user",
    "LUX_PG_PASSWORD": "password",
    "LUX_PG_DBNAME": "dbname",
}
ENV_INTS = {"max_workers", "port"}
# the reference graph's server when LUX_REFGRAPH_URL does not say
DEFAULT_REFGRAPH_URL = "http://localhost:7019"
# with no default in the code: the environment or the system record says
REQUIRED_SETTINGS = ("base_dir", "data_dir", "exports_dir")


# a machine alias: one segment of a path or an S3 key
MACHINE_ALIAS = re.compile(r"[a-z0-9][a-z0-9_-]{0,39}")


def machine_alias_problem(alias):
    """Why `alias` cannot be a machine alias, or None: lower-case letters,
    digits, ``-`` and ``_``, starting with a letter or digit, at most 40."""
    if not isinstance(alias, str) or not MACHINE_ALIAS.fullmatch(alias):
        return (f"machine_alias {alias!r} should be lower-case letters, digits, - and _ "
                f"(at most 40, starting with a letter or digit)")
    return None


def env_values(names, environ=None):
    """``{key: value}`` for the variables of `names` (``{variable: key}``)
    set and not empty in `environ` (default ``os.environ``); a number where
    the key wants one. Raises ``ValueError`` naming a variable that is not."""
    environ = os.environ if environ is None else environ
    out = {}
    for var, key in names.items():
        value = environ.get(var)
        if value is None or not value.strip():
            continue
        value = value.strip()
        if key in ENV_INTS:
            try:
                value = int(value)
            except ValueError:
                raise ValueError(f"{var}={value!r}: a whole number is wanted")
        out[key] = value
    return out


# The record types a "disabled": true takes out of the configuration: the
# record is read but treated as not there (Config.handle_config_record),
# so ``lux config set <key> disabled true`` (or a local override) switches
# a source, map, store, artifact, rule or upload off and ``unset`` brings it back.
DISABLEABLE = ("internal", "external", "results", "map", "marklogic", "config", "artifact", "rule",
               "upload")

# A record's key is shared by every store: one in a later store replaces
# one of the same key read before, but only a record of the same kind (a
# source by a source, an artifact by an artifact). Two kinds under one key
# stop the configuration loading (`Config.handle_config_record`): both
# would be filed, `lux config` would find only one, and disabling either
# would take out both.
SOURCE_TYPES = ("internal", "external", "results")


def record_kind(typ):
    """The kind a record of type `typ` is: ``source`` for the three source
    types (a source may move from one to another in a later store), else
    its type."""
    return "source" if typ in SOURCE_TYPES else typ


# --- local overrides ---------------------------------------------------------------

# a local override file named "@<type>.json" changes every record of that type
TYPE_PATCH_PREFIX = "@"


def merge_patch(target, patch):
    """`target` with the JSON merge patch `patch` applied (RFC 7386): an
    object's keys are merged one by one, ``null`` removes a key, anything
    else replaces the value; a patch that is not an object replaces the
    whole value (``null``: none). `target` is not changed."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    out = dict(target) if isinstance(target, dict) else {}
    for k, v in patch.items():
        if v is None:
            out.pop(k, None)
        else:
            out[k] = merge_patch(out.get(k), v)
    return out


def patch_between(old, new):
    """The merge patch that makes `old` into `new` (``{}``: none needed;
    ``None`` when `new` is None: the record removed)."""
    if new is None:
        return None
    if not isinstance(old, dict) or not isinstance(new, dict):
        return copy.deepcopy(new)
    out = {}
    for k in old:
        if k not in new:
            out[k] = None
    for k, v in new.items():
        if k not in old:
            out[k] = copy.deepcopy(v)
        elif old[k] != v:
            if isinstance(old[k], dict) and isinstance(v, dict):
                out[k] = patch_between(old[k], v)
            else:
                out[k] = copy.deepcopy(v)
    return out


class LocalOverrides:
    """This machine's changes to the configuration, kept out of it: the
    directory ``LUX_LOCAL_CONFIG`` names (``lux initialize`` makes
    ``<installation>/local``). Each ``<key>.json`` in it is a JSON merge
    patch (RFC 7386, `merge_patch`) over the record with that key, in
    whichever store it is: ``system.json`` holding ``{"max_distance": 2}``
    changes only that key, ``null`` removes a key, and a file that is just
    ``null`` removes the record. ``@<type>.json`` patches every record of
    that type (``@external.json``: every external source), before a
    record's own patch. The configuration's files, a git checkout, are
    never written, so a ``git pull`` never meets a machine's edits, and a
    record keeps every upstream change the patch does not touch.

    The .env's machine settings still win over a patch of the system
    record. Read once, when `Config` is built; a file that is not JSON, or
    is not an object (or ``null``), stops it, naming the file."""

    def __init__(self, directory):
        self.directory = directory
        self.patches = {}         # record key -> (path, patch)
        self.type_patches = {}    # record type -> (path, patch)
        self.applied = set()      # the record keys and types a patch was applied to
        for name in sorted(os.listdir(directory)):
            if not name.endswith(".json") or name.startswith("."):
                continue
            path = os.path.join(directory, name)
            try:
                with open(path, encoding="utf-8") as fh:
                    patch = json.load(fh)
            except ValueError as e:
                raise ValueError(f"local override {path} is not JSON: {e}") from None
            key = name[:-len(".json")]
            if key.startswith(TYPE_PATCH_PREFIX):
                if not isinstance(patch, dict):
                    raise ValueError(f"local override {path} should be an object (a merge patch "
                                     f"for every {key[1:]} record)")
                self.type_patches[key[1:]] = (path, patch)
            else:
                if patch is not None and not isinstance(patch, dict):
                    raise ValueError(f"local override {path} should be an object (a merge patch) "
                                     f"or null (no such record here)")
                self.patches[key] = (path, patch)

    def path(self, key):
        return os.path.join(self.directory, f"{key}.json")

    def get(self, key):
        """The patch for `key` (``@<type>`` for a type's), ``{}`` when
        there is none: a copy, to change and `write`."""
        if key.startswith(TYPE_PATCH_PREFIX):
            found = self.type_patches.get(key[len(TYPE_PATCH_PREFIX):])
        else:
            found = self.patches.get(key)
        return copy.deepcopy(found[1]) if found else {}

    def apply(self, key, rec, patches=None):
        """``(record, paths)``: `rec` with the patches for its type and its
        key applied (None: removed here), and the files that changed it.
        `patches` (``{key or @type: patch}``) stands in for what the files
        say, to see a change before it is written."""
        patches = patches or {}
        paths = []
        typ = rec.get("type") if isinstance(rec, dict) else None
        tkey = TYPE_PATCH_PREFIX + str(typ)
        if tkey in patches or typ in self.type_patches:
            patch = patches[tkey] if tkey in patches else self.type_patches[typ][1]
            rec = merge_patch(rec, patch)
            paths.append(self.path(tkey))
            self.applied.add(tkey)
        if key in patches or key in self.patches:
            patch = patches[key] if key in patches else self.patches[key][1]
            rec = merge_patch(rec, patch)
            paths.append(self.path(key))
            self.applied.add(key)
        return rec, paths

    def unused(self):
        """The files that patched nothing: ``[(path, key or @type)]``."""
        out = [(p, k) for k, (p, _) in self.patches.items() if k not in self.applied]
        out += [(p, TYPE_PATCH_PREFIX + t) for t, (p, _) in self.type_patches.items()
                if TYPE_PATCH_PREFIX + t not in self.applied]
        return sorted(out)

    def write(self, key, patch):
        """Write `key`'s patch (normalized JSON; ``{}`` deletes the file,
        nothing left to change); returns the path."""
        path = self.path(key)
        if patch == {}:
            if os.path.exists(path):
                os.remove(path)
            self.patches.pop(key, None)
            self.type_patches.pop(key[len(TYPE_PATCH_PREFIX):], None)
            return path
        tmp = f"{path}.tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(patch, indent=2, ensure_ascii=False) + "\n")
        os.replace(tmp, path)
        if key.startswith(TYPE_PATCH_PREFIX):
            self.type_patches[key[len(TYPE_PATCH_PREFIX):]] = (path, patch)
        else:
            self.patches[key] = (path, patch)
        return path


PLAIN_FS_CACHES = ("storage.cache.filesystem.FsCache", "lux_pipeline.storage.cache.filesystem.FsCache")


class Config(object):
    def __init__(self, configcache=None, basepath=None):
        self.internal = {}
        self.external = {}
        self.caches = {}
        # Per-kind defaults merged under every cache / map / marklogic store
        # config. Populated from {"type": "default", "name": "cache"|"map"|
        # "marklogic"} records; "cache" falls back to a legacy "caches"
        # record when no default record exists.
        self.defaults = {"cache": {}, "map": {}, "marklogic": {}}
        self.results = {}
        self.marklogic_stores = {}
        self.map_stores = {}
        # {record key: record} for "type": "artifact" records: files a build
        # reads that a generator makes (docs/artifacts.md); read, never
        # instantiated. The ArtifactCache over them is built on first use
        self.artifacts = {}
        # {artifact: source} for the artifacts derived from a source's indexes
        # (derive_index_artifacts)
        self.derived_artifacts = {}
        self._artifacts_cache = None
        # {record key: record} for "type": "rule" records: the record rules
        # (lux_pipeline.artifacts.rules) mappers apply, each reading a table of the
        # rule_tables store (docs/artifacts.md, "Record rules")
        self.rules = {}
        # {record key: record} for "type": "upload" records: files sent off
        # this machine, each to its own place (process/base/uploader.py);
        # read, never instantiated
        self.uploads = {}
        self.globals = {}
        self.globals_cfg = {}
        self.validator = None
        self.configcache = None
        # {record key: record} for "type": "config" records: other caches
        # whose records are more configuration. Loaded after the
        # main directory, in key order; see load_subconfig_store()
        self.subconfig_stores = {}
        # the order they were read in: a later store's record replaces an
        # earlier one with the same key (config_store.locations)
        self.subconfig_order = []
        # {record key: {"store": None | sub-config store key, "path": file or
        # None}}: where each record was read from, so it can be written back
        # (lux_pipeline.config_store). A later record with the same key
        # replaces an earlier one here as everywhere else
        self.record_origins = {}
        # "system" or "base": the record the machine settings came from
        self.base_record_key = None
        # this machine's changes to the records (LUX_LOCAL_CONFIG), and the
        # records they removed ({key: [patch files]})
        self.local = None
        self.local_removed = {}
        # records with "disabled": true ({key: type}): read, kept in
        # record_origins (so lux config still shows and edits them), and
        # otherwise treated as not there (DISABLEABLE)
        self.disabled = {}
        # {key: type} of every record filed or disabled: a later record of
        # the same key must be of the same kind (record_kind)
        self.record_types = {}
        # {key: variable} of the settings the environment gave (ENV_SETTINGS,
        # and "cache.<key>" for ENV_POSTGRES): what `lux config show` reports
        self.settings_from_env = {}
        # Flattened (match, source) pairs; built lazily on first split_uri()
        self._match_pairs = None
        # canonicalize() is a pure function of the URI (the fix_identifier
        # implementations it reaches are all plain string manipulation) and
        # gets called tens of times per record on a small set of repeating
        # URIs. Bounded so memory stays predictable across parallel workers;
        # invalidated wherever _match_pairs is.
        self._canon_cache = URICache(capacity=100000)

        # This (thus) needs a directory called 'config_cache'
        if configcache:
            # Just use the one passed in
            pass
        else:
            # Use default filesystem based one
            # Note, at this point we haven't seen base.json yet
            # and hence we don't have any idea of default paths
            if basepath is None:
                basepath = os.path.dirname(__file__)
            bootstrap = {
                "name": "config",
                "datacacheClass": CONFIG_CACHE_CLASS,
                "base_dir": basepath,
                "tabletype": "cache",
                "all_configs": self,
            }
            from .config_store import ConfigCache
            configcache = ConfigCache(bootstrap)
        self.configcache = configcache
        # The directory the configuration was read from: what a sub-config
        # store's relative base_dir resolves against
        self.config_dir = os.path.abspath(
            basepath or getattr(configcache, "config", {}).get("base_dir") or os.getcwd())

        # Machine-specific settings live in a "system" record, else (older
        # installations) in "base". Checked with `in`
        # first so the filesystem cache does not warn about the missing one.
        base = None
        for name in ("system", "base"):
            if name in configcache:
                base = configcache[name]
                self.base_record_key = name
                break
        if base is None:
            raise ValueError(
                f"Could not find the base configuration (system.json or base.json) in {basepath}"
            )
        # the environment's first: process_base keeps what is already set
        by_key = {key: var for var, key in ENV_SETTINGS.items()}
        for key, value in env_values(ENV_SETTINGS).items():
            setattr(self, key, value)
            self.settings_from_env[key] = by_key[key]
        base_data = base["data"]
        self.local = self.read_local_overrides(base_data)
        if self.local is not None:
            base_data, _ = self.local.apply(self.base_record_key, base_data)
            if not isinstance(base_data, dict):
                raise ValueError(f"local override {self.local.path(self.base_record_key)} removes "
                                 f"the {self.base_record_key} record")
        self.process_base(base_data)
        missing = [k for k in REQUIRED_SETTINGS if not getattr(self, k, None)]
        if missing:
            raise ValueError(
                "not set: " + ", ".join(f"{k} ({by_key[k]})" for k in missing)
                + f": set them in the .env (env.template) or in {self.base_record_key}.json")

        if not self.data_dir.startswith("/"):
            self.data_dir = os.path.join(self.base_dir, self.data_dir)
        if not self.exports_dir.startswith("/"):
            self.exports_dir = os.path.join(self.base_dir, self.exports_dir)
        # Where the N-Triples go (`lux export --type nt`). Optional:
        # on the build machine they have always gone to a sibling of
        # exports_dir, elsewhere exports_dir itself will do.
        if not getattr(self, "nt_dir", None):
            self.nt_dir = self.exports_dir
        elif not self.nt_dir.startswith("/"):
            self.nt_dir = os.path.join(self.base_dir, self.nt_dir)
        # Where the LMDB distribution stores go (`lux export --format lmdb`).
        # Optional: falls back to exports_dir.
        if not getattr(self, "distribution_dir", None):
            self.distribution_dir = self.exports_dir
        elif not self.distribution_dir.startswith("/"):
            self.distribution_dir = os.path.join(self.base_dir, self.distribution_dir)
        # Where `lux backup` writes (`--dest` overrides). Optional; set it on
        # a machine whose data_dir is on a small disk.
        if not getattr(self, "backup_dir", None):
            self.backup_dir = os.path.join(self.data_dir, "backups")
        elif not self.backup_dir.startswith("/"):
            self.backup_dir = os.path.join(self.base_dir, self.backup_dir)
        # Where artifacts and their manifest.json live (docs/artifacts.md).
        # Optional: falls back to <data_dir>/artifacts.
        if not getattr(self, "artifacts_dir", None):
            self.artifacts_dir = os.path.join(self.data_dir, "artifacts")
        elif not self.artifacts_dir.startswith("/"):
            self.artifacts_dir = os.path.join(self.base_dir, self.artifacts_dir)
        if hasattr(self, "log_dir") and not self.log_dir.startswith("/"):
            self.log_dir = os.path.join(self.base_dir, self.log_dir)
        if hasattr(self, "temp_dir") and not self.temp_dir.startswith("/"):
            self.temp_dir = os.path.join(self.base_dir, self.temp_dir)
        if hasattr(self, "dumps_dir") and not self.dumps_dir.startswith("/"):
            self.dumps_dir = os.path.join(self.base_dir, self.dumps_dir)
        if hasattr(self, "indexes_dir") and not self.indexes_dir.startswith("/"):
            self.indexes_dir = os.path.join(self.base_dir, self.indexes_dir)

        # How many workers a parallel phase may start by default: three less
        # than the cores (postgres and the controlling process need
        # some), never fewer than one. The base record may set it explicitly.
        if not hasattr(self, "max_workers"):
            self.max_workers = max(1, multiprocessing.cpu_count() - 3)
        if not hasattr(self, "temp_dir"):
            self.temp_dir = os.path.join(self.base_dir, "tmp")
        if not hasattr(self, "indexes_dir"):
            self.indexes_dir = self.data_dir
        # The reference graph's directory (its QLever index, a build
        # intermediate like the idmap snapshot) and its server's URL
        # (storage/refgraph.py). Optional: <indexes_dir>/refgraph, and a
        # server on this machine.
        if not getattr(self, "refgraph_dir", None):
            self.refgraph_dir = os.path.join(self.indexes_dir, "refgraph")
        elif not self.refgraph_dir.startswith("/"):
            self.refgraph_dir = os.path.join(self.base_dir, self.refgraph_dir)
        if not getattr(self, "refgraph_url", None):
            self.refgraph_url = DEFAULT_REFGRAPH_URL

        if hasattr(self, "validatorClass"):
            vcls = importObject(self.validatorClass)
            if vcls is not None:
                self.validator = vcls(self)
            else:
                self.validator = None

        for k in configcache.iter_keys():
            rec = configcache[k]["data"]
            self.handle_config_record(k, rec, origin=record_origin(configcache, k))

        # Sub-config stores, after every record of the main directory so the
        # defaults they may need are complete. A store may itself hold a
        # "config" record; those are queued, each store loaded once
        pending = sorted(self.subconfig_stores)
        loaded = set()
        while pending:
            key = pending.pop(0)
            if key in loaded:
                continue
            loaded.add(key)
            self.load_subconfig_store(key)
            pending.extend(sorted(k for k in self.subconfig_stores
                                  if k not in loaded and k not in pending))

        # A legacy "caches" record is the cache default when no default
        # record exists
        if self.caches and not self.defaults["cache"]:
            self.defaults["cache"] = self.caches
        # the environment's Postgres connection over the cache defaults (a
        # copy: the record stays as it was read)
        pg = env_values(ENV_POSTGRES)
        if pg:
            self.defaults["cache"] = {**self.defaults["cache"], **pg}
            by_key = {key: var for var, key in ENV_POSTGRES.items()}
            self.settings_from_env.update({f"cache.{k}": by_key[k] for k in pg})

        # every source read: its indexes are artifacts too
        self.derive_index_artifacts()

    def read_local_overrides(self, base_data):
        """The `LocalOverrides` of ``LUX_LOCAL_CONFIG`` (relative to
        ``base_dir``), or None when it is not set. One that is set but is
        not a directory is an error."""
        directory = getattr(self, "local_config_dir", None)
        if not directory:
            return None
        if not os.path.isabs(directory):
            top = getattr(self, "base_dir", None) or base_data.get("base_dir") or ""
            directory = os.path.join(top, directory)
        directory = os.path.abspath(directory)
        if not os.path.isdir(directory):
            raise ValueError(f"LUX_LOCAL_CONFIG names {directory}, which is not a directory "
                             f"(lux initialize makes it)")
        self.local_config_dir = directory
        return LocalOverrides(directory)

    def handle_config_record(self, k, rec, origin=None):
        """File one configuration record where the rest of the code looks
        for it, by its `type`. Sub-config stores reuse this.
        `origin` (``{"store", "path"}``) is kept in `record_origins`, with
        ``local``, the local override files that changed it
        (`LocalOverrides`); one they remove is not filed."""
        local = getattr(self, "local", None)
        if local is not None and type(rec) is dict:
            rec, applied = local.apply(k, rec)
            if rec is None:
                self.local_removed[k] = applied
                self.record_origins.pop(k, None)
                return
            if applied and origin is not None:
                origin = {**origin, "local": applied}
        if type(rec) is not dict:
            raise ValueError(f"Config record {k} is a {type(rec).__name__}, not a dict")
        if "type" not in rec:
            raise ValueError(f"Config record {k} has no 'type': {rec}")
        typ = rec["type"]
        self.check_key_clash(k, typ, origin)
        if rec.get("disabled") is True:
            if typ not in DISABLEABLE:
                raise ValueError(f"Config record {k} is a {typ} record, which cannot be disabled "
                                 f"(only {', '.join(DISABLEABLE)})")
            self.forget(k, rec)
            self.disabled[k] = typ
            if origin is not None:
                self.record_origins[k] = {**origin, "disabled": True}
            return
        self.disabled.pop(k, None)
        if typ in ("internal", "external", "results", "map"):
            problems = [store_name_problem(rec.get("name", k))]
            if typ == "map" and "tableName" in rec:
                problems.append(store_name_problem(rec["tableName"], "tableName"))
            problems = [p for p in problems if p]
            if problems:
                where = f" ({origin['path']})" if origin and origin.get("path") else ""
                raise ValueError(f"Config record {k}{where}: {'; '.join(problems)}")
        if origin is not None:
            self.record_origins[k] = origin
        if typ == "internal":
            self.internal[k] = rec
        elif typ == "external":
            self.external[k] = rec
        elif typ == "results":
            self.results[k] = rec
        elif typ == "caches":
            self.caches = rec
        elif typ == "default":
            name = rec.get("name", "")
            if name == "ml":
                name = "marklogic"
            if name not in self.defaults:
                raise ValueError(
                    f"Config record {k} is a default for unknown kind {rec.get('name')!r}; "
                    f"expected one of {sorted(self.defaults)}"
                )
            self.defaults[name] = rec
        elif typ == "globals":
            del rec["type"]
            self.globals_cfg = rec
        elif typ in ("base", "system"):
            pass
        elif typ == "marklogic":
            self.marklogic_stores[rec["name"]] = rec
        elif typ == "map":
            self.map_stores[rec["name"]] = rec
        elif typ == "config":
            self.subconfig_stores[k] = rec
        elif typ == "artifact":
            self.artifacts[k] = rec
        elif typ == "rule":
            self.rules[k] = rec
        elif typ == "upload":
            self.uploads[k] = rec
        else:
            logger.critical(f"Unknown config type: {typ} in {k}")

    def check_key_clash(self, k, typ, origin):
        """Note that key `k` is a record of type `typ`; a `ValueError`
        naming both files when it was a record of another kind
        (`record_kind`) already, from another store. A source of another
        source type replaces the earlier one (`forget`)."""
        before = self.record_types.get(k)
        self.record_types[k] = typ
        if before is None or before == typ:
            return
        if record_kind(before) == record_kind(typ):
            self.forget(k, {"type": before})
            return
        self.record_types[k] = before
        earlier = (self.record_origins.get(k) or {}).get("path")
        where = (origin or {}).get("path")
        def a(t):
            return f"an {t}" if t[0] in "aeiou" else f"a {t}"
        raise ValueError(
            f"Config record {k} is {a(typ)} record{f' ({where})' if where else ''}, but {k} is "
            f"already {a(before)} record{f' ({earlier})' if earlier else ''}: a key names one "
            f"record across every store, so rename one of them")

    def forget(self, k, rec):
        """Drop an earlier record of key `k` (or, for a map or MarkLogic
        store, of `rec`'s name) from where it was filed: a disabled record
        replaces it with nothing."""
        for where in (self.internal, self.external, self.results, self.artifacts, self.rules,
                      self.uploads, self.subconfig_stores):
            where.pop(k, None)
        name = rec.get("name", k)
        if self.map_stores.get(name) is not None and rec.get("type") == "map":
            del self.map_stores[name]
        if self.marklogic_stores.get(name) is not None and rec.get("type") == "marklogic":
            del self.marklogic_stores[name]

    @property
    def artifacts_cache(self):
        """The `ArtifactCache` over ``artifacts_dir`` and the artifact
        records, built on first use (it opens nothing)."""
        if self._artifacts_cache is None:
            from .artifacts.cache import ArtifactCache
            self._artifacts_cache = ArtifactCache(self)
        return self._artifacts_cache

    def artifact_path(self, name, file=None):
        """The path of artifact `name`'s file, for code that reads it; None
        when there is none to read. `file` is the file's name: which one,
        for an artifact with several, and the name it had in ``data_dir``
        before artifacts (an artifact with one file needs it only for that).

        An artifact made by `lux artifact` is read from ``artifacts_dir``,
        with a warning (once per process) when it is stale, logged as an
        error when it is stale enough to be one; never raised. Until it is made,
        or when the configuration has no record for `name`, ``<data_dir>/
        <file>`` is read, with a warning, so nothing breaks before the
        configuration and the artifacts catch up."""
        from .artifacts.cache import ArtifactError, warn_once
        cache = self.artifacts_cache
        if name in self.artifacts:
            try:
                files = cache.files(name)
                rel = cache.file_name(name, None if len(files) == 1 else file)
            except ArtifactError as e:
                warn_once(str(e))
                return None
            path = cache.path(name, rel)
            if path:
                # its sources were checked before the build started; a worker
                # does not open their datacaches to check them again
                state = cache.stale(name, check_sources=False)
                if state:
                    level, why = state
                    warn_once(f"artifact {name} is stale ({level}: {why}): lux artifact --type "
                              f"{name} makes it again", level=level)
                return path
            legacy = os.path.join(self.data_dir, file or rel)
            if os.path.isfile(legacy):
                warn_once(f"artifact {name} has not been made: reading {legacy} instead "
                          f"(lux artifact --type {name} makes it)")
                return legacy
            return None
        if not file:
            return None
        legacy = os.path.join(self.data_dir, file)
        if os.path.isfile(legacy):
            warn_once(f"reading {legacy}: the configuration has no artifact record {name} "
                      f"to make it (docs/artifacts.md)")
            return legacy
        return None

    def process_base(self, rec):
        for k, v in rec.items():
            if k != "type" and not hasattr(self, k):
                setattr(self, k, v)

    ### URI management utility functions

    def is_qua(self, recid):
        return "##qua" in recid

    def make_qua(self, recid, typ):
        concept_subtypes = []
        # No op, don't duplicate
        if "##qua" in recid:
            return recid
        if not typ in self.ok_record_types:
            raise ValueError(f"Unknown type: {typ}")
        if typ in self.parent_record_types:
            typ = self.parent_record_types[typ]
        return f"{recid}##qua{typ}"

    def split_qua(self, recid):
        return recid.split("##qua")

    def split_curie(self, curie):
        # yuag:obj/12345.json --> (yuag config, "obj/12345.json")
        try:
            (src, recid) = curie.split(":", 1)
        except:
            return None
        if src in self.internal:
            source = self.internal[src]
        elif src in self.external:
            source = self.external[src]
        elif src in ["yuid", "final", "merged"]:
            source = self.results["merged"]
        elif src in ["ml", "marklogic"]:
            source = self.results["marklogic"]
        else:
            return None

        okay = True
        if "fetcher" in source and source["fetcher"] is not None:
            okay = source["fetcher"].validate_identifier(recid)
            if not okay:
                return None
        return (source, recid)

    def fix_identifier(self, source, identifier):
        identifier = identifier.strip()
        if CONTROL_CHARS.search(identifier):
            # a tab or newline inside: never an identifier (CONTROL_CHARS)
            logger.debug(f"refused an identifier of {source.get('name')} with a control "
                         f"character: {identifier!r}")
            return None
        identifier = identifier.replace(" ", "")
        identifier = identifier.replace('"', "")
        identifier = identifier.replace("”", "")
        # FIXME: What about open quotes too?
        if identifier.endswith("/"):
            identifier = identifier[:-1]
        elif identifier.endswith(".html"):
            identifier = identifier.replace(".html", "")

        if not "mapper" in source:
            # a configuration read, not instantiated (lux artifact, the web
            # UI): the mapper class's own fix, without building the mapper
            identifier = self.class_fix_identifier(source, identifier)
        elif source["mapper"]:
            identifier = source["mapper"].fix_identifier(identifier)
        return identifier

    def class_fix_identifier(self, source, identifier):
        """`identifier` as source `source`'s mapper class would fix it, for a
        source whose mapper is not built. Every mapper's ``fix_identifier``
        reads only the identifier, so it is called on an instance whose
        ``__init__`` never ran (a mapper's ``__init__`` wants the source's
        caches). A class that cannot be imported, or whose fix needs more,
        leaves the identifier as it is, with one debug line."""
        fixers = self.__dict__.setdefault("_class_fixers", {})
        name = source.get("name")
        if name not in fixers:
            fixers[name] = None
            path = source.get("mapperClass", "process.base.mapper.Mapper")
            try:
                cls = importObject(path) if path else None
            except Exception as e:
                logger.debug(f"{name}: mapperClass {path} not imported to fix identifiers: "
                             f"{type(e).__name__}: {e}")
                cls = None
            if cls is not None:
                fixers[name] = cls.fix_identifier.__get__(object.__new__(cls), cls)
        fix = fixers[name]
        if fix is None:
            return identifier
        try:
            return fix(identifier)
        except AttributeError as e:
            logger.debug(f"{name}: {e}: its mapper's fix_identifier needs the mapper built")
            fixers[name] = None
            return identifier

    def pre_split_fix_uri(self, uri):
        # FIXME: Shouldn't this just be canonicalize?
        if "page/aat" in uri:
            return uri.replace("page/aat", "aat")
        elif "aat/page" in uri:
            return uri.replace("aat/page", "aat")
        else:
            return uri

    def build_match_index(self):
        # Flatten every source's `matches` into one ordered tuple, in exactly
        # the order split_uri() used to walk them: internal sources first,
        # then external, each source's own matches in config order. First
        # match still wins, so selection is unchanged -- this only avoids
        # rebuilding the source list and re-checking `matches` on every call.
        # Call this again (or set _match_pairs = None) if sources or their
        # `matches` are ever changed after config load.
        pairs = []
        for s in [*self.internal.values(), *self.external.values()]:
            ms = s.get("matches", [])
            if type(ms) != list:
                ms = [ms]
            for m in ms:
                pairs.append((m, s))
        self._match_pairs = tuple(pairs)
        # canonicalize()'s answers depend on these pairs, so they go too
        self._canon_cache.clear()
        return self._match_pairs

    def _finish_split(self, uri, m, source):
        try:
            identifier = uri.rsplit(m, 1)[1]
        except:
            logger.error(f"Failed in split_uri() m: {m} source: {source['name']}")
            return None
        if identifier.startswith("http://") or identifier.startswith("https://"):
            # Urgh, fix double wrapping: the source's namespace around one of
            # its own URIs. Around another source's it is not wrapping but a
            # way to name any record from an identifier field ("ULAN ID" =
            # a Yale object's URI), so it names nothing
            inner = self.split_uri(identifier)
            if inner is not None and inner[0].get("name") != source.get("name"):
                logger.debug(f"refused {uri!r}: {source.get('name')}'s namespace around "
                             f"{inner[0].get('name')}'s URI")
                return None
            return inner
        identifier = self.fix_identifier(source, identifier)
        if not identifier:
            return None
        else:
            return source, identifier

    def _split_uri_scan(self, uri, sources):
        # Explicit-sources path: the index doesn't apply, walk what we're given
        source = None
        for s in sources:
            ms = s.get("matches", [])
            if type(ms) != list:
                ms = [ms]
            for m in ms:
                if m in uri and match_at_start(uri, m):
                    source = s
                    break
            if source:
                break
        if not source:
            return None
        return self._finish_split(uri, m, source)

    def split_uri(self, uri, sources=[]):
        uri = self.pre_split_fix_uri(uri)
        if sources:
            return self._split_uri_scan(uri, sources)
        pairs = self._match_pairs
        if pairs is None:
            pairs = self.build_match_index()
        for m, source in pairs:
            if m in uri and match_at_start(uri, m):
                return self._finish_split(uri, m, source)
        return None

    def canonicalize(self, uri):
        # ~7us of string work, called tens of times per record on a heavily
        # repeating set of URIs. The sentinel matters: None is a real result
        # here (an unmatched URI) and is worth caching.
        hit = self._canon_cache.get(uri)
        if hit is not _MISSING:
            return hit
        result = self._canonicalize(uri)
        self._canon_cache.put(uri, result)
        return result

    def rewrite_uri(self, uri):
        """`uri` with the first `external_uri_rewrites` entry it contains
        applied: what `canonicalize` does before `split_uri`."""
        for bad, good in getattr(self, "external_uri_rewrites", {}).items():
            if bad in uri:
                return uri.replace(bad, good)
        return uri

    def _canonicalize(self, uri):
        uri = self.rewrite_uri(uri)
        try:
            source, identifier = self.split_uri(uri)
        except TypeError:
            for ext in self.other_external_matches:
                if ext in uri:
                    return uri
            # Trash them
            return None
        return f"{source['namespace']}{identifier}"

    def merge_configs(self, base, overlay):
        cfg = base.copy()
        for k, v in overlay.items():
            if not k in cfg:
                cfg[k] = v
        return cfg

    def get_idmap(self):
        return self.instantiate_map(self.idmap_name)["store"]

    def cache_globals(self, idmap=None):
        new = {}
        glbs = self.globals_cfg
        idmap_name = self.idmap_name
        if idmap_name == "":
            raise ValueError("No idmap: set idmap_name in the system record or LUX_IDMAP_NAME")

        cfg = self.map_stores[idmap_name]
        if "store" in cfg and cfg["store"] is not None:
            idmap = cfg["store"]
        else:
            cfg = self.instantiate_map(idmap_name)
            idmap = cfg["store"]

        for k, qid in self.global_keys(glbs).items():
            uu = idmap[qid]
            self.globals[k] = uu

    def global_keys(self, glbs=None):
        """``{name: ##qua key}`` of the globals record's entries (`glbs`,
        default ``globals_cfg``), the keys `cache_globals` looks up: an AAT
        id (``3...``), a Wikidata id (``Q...``) or a URI, each a Type; any
        other value is left out. `lux update`'s cascade never deletes
        their records."""
        out = {}
        for k, v in (self.globals_cfg if glbs is None else glbs).items():
            if v[0] == "3":
                qid = self.make_qua(f"http://vocab.getty.edu/aat/{v}", "Type")
            elif v[0] == "Q":
                qid = self.make_qua(f"http://www.wikidata.org/entity/{v}", "Type")
            elif v.startswith("http"):
                qid = self.make_qua(v, "Type")
            else:
                continue
            out[k] = qid
        return out

    def instantiate_all(self):
        for k in self.internal.keys():
            self.instantiate(k, "internal")
        for k in self.external.keys():
            self.instantiate(k, "external")
        for k in self.results.keys():
            self.instantiate(k, "results")
        for k in self.marklogic_stores.keys():
            self.instantiate_ml(k)

    def instantiate_ml(self, key):
        if not key or not key in self.marklogic_stores:
            raise ValueError("No such marklogic store config")
        else:
            cfg = self.marklogic_stores[key]
        if "store" in cfg and cfg["store"] is not None:
            return cfg

        cfg["all_configs"] = self
        tmp_cfg = self.merge_configs(cfg, self.defaults["marklogic"])
        clss = tmp_cfg.get("storeClass", "storage.marklogic.rest.MarkLogicStore")
        clso = importObject(clss)
        cfg["store"] = clso(tmp_cfg)
        return cfg

    def instantiate_map(self, key):
        if not key or not key in self.map_stores:
            raise ValueError("No such map store config")
        else:
            cfg = self.map_stores[key]
        if "store" in cfg and cfg["store"] is not None:
            return cfg

        cfg["all_configs"] = self
        tmp_cfg = self.merge_configs(cfg, self.defaults["map"])
        clss = tmp_cfg.get("storeClass", "storage.idmap.postgres.IdMap")
        clso = importObject(clss)
        cfg["store"] = clso(tmp_cfg)
        return cfg

    def instantiate_config(self, key):
        """Build the cache behind sub-config store `key` as its
        ``datacache``. The store's ``base_dir``, when relative, is taken
        from the directory this configuration was read from
        (``config_dir``), so a checkout can point at a sibling directory
        with ``"base_dir": "../subs"``; an absolute one is left alone. The
        store class defaults to `ConfigCache` (an `FsCache`; a record naming
        plain FsCache gets it too) with ``tabletype`` ``cache``, so
        ``{"name": "sources", "base_dir": "../subs"}`` reads
        ``../subs/sources_cache/*.json``. A directory that does not exist
        is an error (FsCache would otherwise create an empty one)."""
        if not key or key not in self.subconfig_stores:
            raise ValueError(f"No such sub-config store: {key}")
        cfg = self.subconfig_stores[key]
        if cfg.get("datacache") is not None:
            return cfg
        if "name" not in cfg:
            raise ValueError(f"Sub-config store {key} has no 'name'")
        bd = cfg.get("base_dir")
        if bd is not None and not os.path.isabs(bd):
            cfg["base_dir"] = os.path.normpath(os.path.join(self.config_dir, bd))
        cfg.setdefault("tabletype", "cache")
        cfg["all_configs"] = self
        if cfg.get("base_dir") is not None:
            directory = os.path.join(cfg["base_dir"], f"{cfg['name']}_{cfg['tabletype']}")
            if not os.path.isdir(directory):
                raise ValueError(f"Sub-config store {key} points at a directory that "
                                 f"does not exist: {directory}")
        cls_name = cfg.get("datacacheClass")
        if not cls_name or cls_name in PLAIN_FS_CACHES:
            from .config_store import ConfigCache as cls
        else:
            cls = importObject(cls_name)
        tmp_cfg = self.merge_configs(cfg, self.defaults["cache"])
        # how the records are written and checked is the store's to say,
        # not the data caches' defaults
        for k in ("json_format", "json_schema"):
            if k not in cfg:
                tmp_cfg.pop(k, None)
        tmp_cfg["store_key"] = key
        cfg["datacache"] = cls(tmp_cfg)
        return cfg

    def load_subconfig_store(self, key):
        """Read every record of sub-config store `key` through
        `handle_config_record`, so its sources, maps, stores and defaults
        land where the main directory's would. A record with the same key
        as one already read replaces it (later wins). Returns the number of
        records read."""
        cache = self.instantiate_config(key)["datacache"]
        if key not in self.subconfig_order:
            self.subconfig_order.append(key)
        n = 0
        for k in cache.iter_keys():
            rec = cache[k]["data"]
            self.handle_config_record(k, rec, origin=record_origin(cache, k, key))
            n += 1
        logger.debug(f"Read {n} configuration records from sub-config store {key}")
        return n

    def derive_index_artifacts(self):
        """Add an artifact record to ``artifacts`` for each index a source's
        ``indexes`` block names (`index_record`); ``derived_artifacts`` is
        ``{artifact: source}``. A record of ``artifacts_cache`` with a
        derived artifact's name is replaced (``lux config check`` says so:
        `config_store.index_problems`)."""
        self.derived_artifacts = {}
        for group in ("internal", "external", "results"):
            for source, cfg in getattr(self, group).items():
                for index, entry in source_index_entries(cfg).items():
                    rec = index_record(cfg, index, entry)
                    if rec["name"] in self.artifacts:
                        logger.error(f"artifact record {rec['name']} has the name of {source}'s "
                                     f"{index} index; the index replaces it")
                    self.artifacts[rec["name"]] = rec
                    self.derived_artifacts[rec["name"]] = source

    def source_index_names(self, source):
        """``{index: artifact name}`` for each index source `source`
        configures."""
        return {rec["index"]: name for name, rec in self.artifacts.items()
                if rec.get("derived_from") == source and rec.get("index")}

    def index_path(self, source, index, warn=False):
        """Where source `source`'s `index` is read from (the index artifact's
        file, `ArtifactCache.file_path`, made or not), ``""`` when the
        source does not configure it. With `warn`, a stale index is logged
        once per process (as `artifact_path` does), when it exists."""
        name = index_artifact_name(source, index)
        rec = self.artifacts.get(name)
        if not rec or rec.get("derived_from") != source:
            return ""
        cache = self.artifacts_cache
        path = cache.file_path(cache.files(name)[0])
        if warn and os.path.isfile(path):
            from .artifacts.cache import warn_once
            state = cache.stale(name, check_sources=False)
            if state:
                level, why = state
                warn_once(f"index {name} is stale ({level}: {why}): lux artifact --type {name} "
                          f"makes it again", level=level)
        return path

    def instantiate(self, key, which=None):
        # build the set of components for a configured source

        if which and not which in ["internal", "external", "results"]:
            raise ValueError(f"Which should be internal or external, got {which}")
        elif which and not key in getattr(self, which):
            raise ValueError(f"{key} not a valid key in {which}")
        elif which:
            cfg = getattr(self, which)[key]
        else:
            cfg = self.external.get(key, self.internal.get(key, None))
            if not cfg:
                raise ValueError(f"{key} is not a valid key in either internal or external")

        for k, ptype in self.path_types.items():
            if k in cfg:
                pth = cfg[k]
                if pth and not pth.startswith("/"):
                    # put the right type of base directory before it
                    pfx = getattr(self, ptype)
                    if not pfx.startswith("/"):
                        bd = self.base_dir
                        path = os.path.join(bd, pfx, pth)
                    else:
                        path = os.path.join(pfx, pth)
                    cfg[k] = path

        # Add self to config
        cfg["all_configs"] = self

        try:
            # Harvester needs the datacache to be in config
            dcc = cfg.get("datacacheClass", "storage.cache.postgres.DataCache")
            cls3 = importObject(dcc)
            tmp_cfg = self.merge_configs(cfg, self.defaults["cache"])
            cfg["datacache"] = cls3(tmp_cfg)

            # a fetcher for a source with a fetch template; null, as left
            # out, says it has none
            if cfg.get("fetch") is not None:
                cls1 = importObject(cfg.get("fetcherClass", "process.base.fetcher.Fetcher"))
                cfg["fetcher"] = cls1(cfg)

                nmap_name = cfg.get("networkmap_name", "networkmap")
                if nmap_name in self.map_stores:
                    nmap_c = self.map_stores[nmap_name]
                    if "store" in nmap_c and nmap_c["store"] is not None:
                        nmap = nmap_c["store"]
                    else:
                        nmap = self.instantiate_map(nmap_name)["store"]
                else:
                    raise ValueError(f"{cfg['name']} references network map store that does not exist: {nmap_name}")
                cfg["fetcher"].networkmap = nmap

            rcl = cfg.get("reconcilerClass", None)
            if rcl:
                rclcls = importObject(rcl)
                cfg["reconciler"] = rclcls(cfg)
            else:
                cfg["reconciler"] = None

            idx = cfg.get("indexLoaderClass", None)
            if idx:
                idxcls = importObject(idx)
                cfg["indexLoader"] = idxcls(cfg)
            else:
                cfg["indexLoader"] = None

            if cfg["type"] == "external":
                hclsName = cfg.get("harvesterClass", None)
                if hclsName:
                    hcls = importObject(hclsName)
                    cfg["harvester"] = hcls(cfg)
                else:
                    cfg["harvester"] = None

                rcc = cfg.get("recordcacheClass", "storage.cache.postgres.ExternalRecordCache")
            else:
                rcc = cfg.get("recordcacheClass", "storage.cache.postgres.InternalRecordCache")

                if cfg["type"] == "internal":
                    cls1 = importObject(cfg.get("harvesterClass", "process.base.harvester.ASHarvester"))
                    cfg["harvester"] = cls1(cfg)
                else:
                    cfg["harvester"] = None

            # Different default classes for record caches based on internal/external
            cls4 = importObject(rcc)
            if cls4 is None:
                # "recordcacheClass": null: a results record with no records
                # of its own (marklogic: the MarkLogic mapper's
                # configuration; its documents are made as they are exported)
                if cfg["type"] != "results":
                    raise ValueError(f"{cfg['name']}: only a results record can have no "
                                     f"recordcacheClass; a {cfg['type']} source keeps its records")
                cfg["recordcache"] = None
            else:
                tmp_cfg = self.merge_configs(cfg, self.defaults["cache"])
                cfg["recordcache"] = cls4(tmp_cfg)

            # Everything needs a mapper to get from data to record
            cls2 = importObject(cfg.get("mapperClass", "process.base.mapper.Mapper"))
            if cls2:
                cfg["mapper"] = cls2(cfg)
            else:
                cfg["mapper"] = None

            ldr = cfg.get("loaderClass", "process.base.loader.Loader")
            if ldr:
                ldrcls = importObject(ldr)
                cfg["loader"] = ldrcls(cfg)
            else:
                cfg["loader"] = None

            # Every source gets a downloader; the base class answers
            # get_urls() from remoteDumpFile / input_files and returns []
            # when neither is configured. Set downloaderClass to null to
            # opt out
            dldr = cfg.get("downloaderClass", "process.base.downloader.BaseDownloader")
            if dldr:
                dldrcls = importObject(dldr)
                cfg["downloader"] = dldrcls(cfg)
            else:
                cfg["downloader"] = None

            acq = importObject(cfg.get("acquirerClass", "process.base.acquirer.Acquirer"))
            if acq:
                try:
                    cfg["acquirer"] = acq(cfg)
                except:
                    # maybe a config that doesn't need one? e.g. marklogic and merged
                    # then should be null in the config
                    raise
            else:
                cfg["acquirer"] = None

            tstr = cfg.get("testerClass", None)
            if tstr:
                cls6 = importObject(tstr)
                cfg["tester"] = cls6(cfg)
            else:
                cfg["tester"] = None
        except Exception as e:
            logger.error(f"Failed to build component for {cfg['name']}")
            raise

        return cfg
