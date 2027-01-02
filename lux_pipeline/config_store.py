"""Configuration records, read, checked and written in the stores they came from.

`Config` reads its records from caches: the configuration directory
(``Config.configcache``) and then each sub-config store (a ``"config"``
record), a later store's record replacing an earlier one with the same key;
``Config.record_origins`` remembers where each came from. Each of those
caches is a `ConfigCache`: an `FsCache`, which already reads, checks and
writes JSON records as files (`FsCache.read`, `validate`, `check`, `diff`,
`write`, `write_text`, `create`, `delete`), with the configuration's own
checks added. `ConfigRecords` finds the cache a record is in:

    from lux_pipeline.config_store import ConfigRecords
    records = ConfigRecords(cfgs)
    cache = records.find("aat")           # the store the record Config uses is in
    cache.read("aat")                     # the file's JSON, not the live dict
    cache.validate("aat", data)           # problems; "warning: ..." ones do not block
    cache.diff("aat", data)               # what write() would change, as a diff
    cache.write("aat", data)              # -> (path, warnings)
    cache.write_text("aat", text)         # an editor's text, once it parses and validates
    records.cache("sources").create("wd2", data)
    cache.delete("aat")
    records.locations("aat")              # every store holding "aat", the winner last
    records.rows()                        # every record: key, type, name, store, file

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
``json_schema``), worded from the catalogue, then what a schema cannot say
(`config_checks`, a class for each type of record: classes that import, a
source named as its key, indexes that resolve, ...), and names and keys
that another record has.

**Local overrides.** A machine's own changes are not written into the
configuration (a git checkout, which a ``git pull`` must find as git left
it) but kept as merge patches in the local override directory
(``LUX_LOCAL_CONFIG``, `config.LocalOverrides`), which `Config` applies as
it reads each record. `ConfigRecords.effective` is a record as Config sees it;
`change_local` writes a patch, checked against the record it makes (only an
error it adds refuses it).

**Reload after writing.** Nothing here changes `cfgs`' records: a process
that goes on using the configuration must build it again
(``runtime.reset_configs()``). Writing while a build runs is the caller's
decision (`lux config` refuses without ``--force``): its workers read the
configuration when they start.
"""

import copy
import difflib
import json
import re

from lux_pipeline import config as _config
from lux_pipeline import config_schema as schema
from lux_pipeline.config_checks import check_for
from lux_pipeline.storage.cache.filesystem import (FsCache, RecordError, errors_only,  # noqa: F401
                                                   text_problems, warnings_only)

KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
# what a secret's value is shown as (`ConfigRecords.redact`)
REDACTED = "***"
# a JSON member of a secret key with a value: a non-empty string, any other
# scalar but null (a number, true), or an array or object one level deep
_SECRET_MEMBER = re.compile(r'("(?:%s)"\s*:\s*)(?:"(?:[^"\\]|\\.)+"|\[[^\[\]]*\]|\{[^{}]*\}'
                            r'|(?!null\b)[^\s,}\]"\[{][^\s,}\]]*)'
                            % "|".join(re.escape(k) for k in schema.SECRET_KEYS))


def is_secret(path):
    """Whether a value at `path` (keys from the record down) is, or is
    inside, a secret (`config_schema.SECRET_KEYS`)."""
    return any(str(p) in schema.SECRET_KEYS for p in path)


def redacted_values(data, path=()):
    """The paths in `data` where a secret's value is `REDACTED`: what `lux
    config show` printed, given back in its place."""
    if isinstance(data, dict):
        for k, v in data.items():
            if k in schema.SECRET_KEYS and v == REDACTED:
                yield (*path, k)
            else:
                yield from redacted_values(v, (*path, k))
    elif isinstance(data, list):
        for i, v in enumerate(data):
            yield from redacted_values(v, (*path, i))


class ConfigError(RecordError):
    """A configuration record that cannot be read or written; `problems`
    lists why."""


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
        return [schema.validator()] + [v for v in own if v.schema is not schema.json_schema()]

    def describe_error(self, error, data):
        """A jsonschema error worded from the catalogue."""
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
                # a secret's value is never shown (config_schema.SECRET_KEYS)
                shown = "" if is_secret(path) else f" ({v!r})"
                return [f"{k} should be {'null or ' if spec.nullable else ''}{spec.type}, "
                        f"not {type(v).__name__}{shown}"]
            if k == "name" and data.get("type") == "default" and error.validator == "enum":
                return [f"a default record's name is one of {', '.join(schema.DEFAULT_KINDS)}, "
                        f"not {data.get('name')!r}"]
        where = '.'.join(str(p) for p in path) or 'record'
        if is_secret(path):
            # the message quotes the value
            return [f"{where}: not a valid value (not shown: a secret; {error.validator} check)"]
        return [f"{where}: {error.message}"]

    def validate(self, key, data, *, new=False):
        """Problems with writing `data` as record `key` here (a new record
        when `new`), as sentences; ``[]`` when there are none. One starting
        ``warning:`` does not stop a write.

        The schemas (`schema_validators`) check the record's type, the keys
        its type needs, filled in, and the type of every key the catalogue
        knows; then its type's own checks (`config_checks.check_for`); then
        what the other records of the stores say: a map's or a store's name
        used by another, a new record's key. A key the catalogue does not
        know never stops a write (for an artifact, a rule or an upload, one
        its class does not know either is a warning)."""
        problems = []
        if not KEY_RE.match(key or ""):
            problems.append(f"{key!r} is not a usable record key (letters, digits, _ . -)")
        if not isinstance(data, dict):
            return problems + [f"a record is a JSON object, not {type(data).__name__}"]
        typ = data.get("type")
        if typ not in schema.RECORD_TYPES:
            return problems + [f"type {typ!r} is not one of {', '.join(schema.RECORD_TYPES)}"]

        # (whether a new key is free is decided across every store, below)
        problems.extend(p for p in super().validate(key, data) if p not in problems)
        # what `lux config show` printed for a secret, saved as if it were one
        problems.extend(f"{'.'.join(str(p) for p in path)} is {REDACTED!r}, how lux config shows "
                        f"a secret: give the secret itself, or leave the key out"
                        for path in redacted_values(data))
        problems.extend(check_for(key, data, self.configs).problems())
        # looked up by name
        if typ in ("map", "config") and data.get("name") and self.configs is not None:
            clash = [row["key"] for row in ConfigRecords(self.configs).rows()
                     if row["key"] != key and row["type"] == typ and row["name"] == data["name"]]
            if clash:
                problems.append(f"name {data['name']!r} is also the name of {', '.join(clash)}")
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
        stores = ConfigRecords(self.configs).locations(key)
        if len(stores) > 1:
            replaced = ", ".join(store_label(s) for s in stores[:-1])
            problems.append(f"warning: {key} in {store_label(stores[-1])} replaces the "
                            f"record of the same key in {replaced}")
        return problems


# --- the stores of a configuration, and finding a record in them -----------------------------


def store_label(store):
    return f"store {store}" if store else "the configuration directory"


class ConfigRecords:
    """The records of a configuration in the stores they came from, and this
    machine's changes to them (`config.LocalOverrides`). Reads `configs`
    each time it is asked, so it holds nothing to go out of date."""

    def __init__(self, configs):
        self.configs = configs

    @staticmethod
    def redact(text):
        """`text` (a record's JSON, or a diff of it) with the value of every
        key in `config_schema.SECRET_KEYS` shown as ``"***"``: for the
        screen only, never written back. The rest is left as it is, so a
        record's file is shown as it is written, and an empty value (no
        secret) as it is."""
        return _SECRET_MEMBER.sub(lambda m: f'{m.group(1)}"{REDACTED}"', text)

    def with_stored_secrets(self, key, data):
        """`data` with each secret given as `REDACTED` (copied from `lux
        config show`) replaced by the value record `key`'s file has at the
        same place, where it has one: so a shown record diffs as no change.
        One with no stored value is left `REDACTED`, which `validate`
        refuses."""
        paths = list(redacted_values(data))
        if not paths:
            return data
        try:
            stored = self.find(key).read(key)
        except (ConfigError, OSError):
            return data
        data = copy.deepcopy(data)
        for path in paths:
            here, there = data, stored
            try:
                for p in path[:-1]:
                    here, there = here[p], there[p]
                value = there[path[-1]]
            except (KeyError, IndexError, TypeError):
                continue
            if value not in (None, "", REDACTED):
                here[path[-1]] = value
        return data

    def stores(self):
        """None (the configuration directory), then every sub-config store, in
        the order Config reads them: a later one's record replaces an earlier
        one's with the same key."""
        order = list(getattr(self.configs, "subconfig_order", []))
        return [None] + order + [k for k in sorted(self.configs.subconfig_stores) if k not in order]

    def cache(self, store=None):
        """The `ConfigCache` of sub-config store `store`, or of the
        configuration directory (None). ConfigError when there is no such
        store, or its class is not a ConfigCache (it can be read, not
        written here)."""
        if store is None:
            cache = getattr(self.configs, "configcache", None)
            if cache is None:
                raise ConfigError("the configuration has no store of its own")
        else:
            if store not in self.configs.subconfig_stores:
                raise ConfigError(f"no sub-config store {store!r} "
                                  f"(stores: {', '.join(self.configs.subconfig_stores) or 'none'})")
            try:
                cache = self.configs.instantiate_config(store)["datacache"]
            except ValueError as e:
                raise ConfigError(f"sub-config store {store!r}: {e}") from None
        if not isinstance(cache, ConfigCache):
            raise ConfigError(f"{store_label(store)} is a {type(cache).__name__}, not a ConfigCache: "
                              f"its records cannot be checked or written here")
        return cache

    def locations(self, key):
        """Every store holding a record `key`, in reading order: the last is
        the one Config uses, any before it are replaced by it."""
        out = []
        for store in self.stores():
            try:
                cache = self.cache(store)
            except ConfigError:
                continue
            if key in cache:
                out.append(store)
        return out

    def unknown(self, key):
        """The ConfigError for `key`, which is no record Config read: a
        derived index's name says where it comes from, any other name the
        records (and derived indexes) it is close to."""
        derived = self.derived_from(key)
        if derived is not None:
            source, index = derived
            return ConfigError(f"{key} is not a record of its own: it is source {source}'s {index} "
                               f"index, derived from its indexes block (lux config show {key}); "
                               f"change it there: lux config set {source} indexes.{index}.<key> "
                               f"<value>")
        names = [*self.configs.record_origins, *(getattr(self.configs, "derived_artifacts", None) or {})]
        near = difflib.get_close_matches(key, names, n=3)
        hint = f" (did you mean {', '.join(near)}?)" if near else ""
        return ConfigError(f"no configuration record {key!r}{hint}")

    def derived_from(self, key):
        """``(source, index)`` when `key` names an index artifact derived from
        a source's ``indexes`` block (`Config.derive_index_artifacts`,
        docs/artifacts.md "Source indexes"), else None."""
        source = (getattr(self.configs, "derived_artifacts", None) or {}).get(key)
        if source is None:
            return None
        return source, self.configs.artifacts[key]["index"]

    def derived_record(self, key, local=False):
        """The artifact record of derived index `key`, as `Config` derives it
        (`config_schema.Index.record`) from its source's record: the source's file as
        it is, or with `local` the record as lux reads it here (`effective`,
        which is what ``cfgs.artifacts`` holds). ConfigError when `key` is not
        a derived index, or the source's record (so read) has no such entry."""
        derived = self.derived_from(key)
        if derived is None:
            raise self.unknown(key)
        source, index = derived
        data = self.effective(source) if local else self.find(source).read(source)
        entry = schema.Index.entries(data).get(index)
        if entry is None:
            raise ConfigError(f"{key}: source {source}'s file has no indexes.{index} entry; a local "
                              f"override adds it (--effective shows the index as lux reads it here)")
        return schema.INDEX[index].record(data, entry)

    def find(self, key):
        """The `ConfigCache` holding the record `key` Config uses.
        ConfigError for a key Config did not read."""
        origin = self.configs.record_origins.get(key)
        if origin is None:
            raise self.unknown(key)
        return self.cache(origin.get("store"))

    def rows(self):
        """``[{"key", "type", "name", "store", "path", "local", "error",
        "disabled"}]`` for every record, in the order Config read them (a later
        one with the same key replaced an earlier one, and only it is listed);
        ``local`` is the local override files that change it, ``disabled``
        whether it says ``"disabled": true`` (read, then treated as not there)."""
        out = []
        for key, origin in self.configs.record_origins.items():
            row = {"key": key, "type": None, "name": None, "store": origin.get("store"),
                   "path": origin.get("path"), "local": origin.get("local") or [], "error": None,
                   "disabled": bool(origin.get("disabled"))}
            try:
                data = self.find(key).read(key)
                row["type"], row["name"] = data.get("type"), data.get("name")
            except (OSError, ConfigError) as e:
                row["error"] = str(e)
            out.append(row)
        return out

    def local_overrides(self):
        """The configuration's `LocalOverrides`; ConfigError when it has none."""
        local = getattr(self.configs, "local", None)
        if local is None:
            raise ConfigError("no local override directory: set LUX_LOCAL_CONFIG in the .env "
                              "(lux initialize makes <installation>/local)")
        return local

    def effective(self, key, patches=None):
        """Record `key` as Config sees it: its file with the local overrides
        applied (`patches` instead of the files' for the keys it names)."""
        data = self.find(key).read(key)
        local = getattr(self.configs, "local", None)
        if local is None:
            return data
        return local.apply(key, data, patches)[0]

    def keys_of_type(self, typ):
        """The keys of the records whose file says they are of type `typ`."""
        out = []
        for key in self.configs.record_origins:
            try:
                if self.find(key).read(key).get("type") == typ:
                    out.append(key)
            except (OSError, ConfigError, AttributeError):
                continue
        return out

    @staticmethod
    def is_disabled(record):
        """Whether `record` is disabled, so never filed (`Config.disabled`): a
        record of a type that cannot be disabled is checked as any other."""
        return record.get("disabled") is True and record.get("type") in schema.DISABLEABLE

    def change_local(self, key, patch):
        """Make `patch` the local override of `key` (a record key, or
        ``@<type>`` for every record of a type), once every record it changes
        passes the checks; ``{}`` removes the override. Returns ``(path,
        diff, warnings)``: the diff is of the record(s) as Config sees them.
        ConfigError, writing nothing, when the change gives a record an error
        it did not have; one it had already is a warning (a local change
        cannot be refused for what the record's own file says), and a record
        the change disables is not checked (Config never files it)."""
        local = self.local_overrides()
        prefix = _config.LocalOverrides.TYPE_PATCH_PREFIX
        name = key[len(prefix):] if key.startswith(prefix) else key
        if not KEY_RE.match(name or ""):
            raise ConfigError(f"{key!r} is not a usable record key (letters, digits, _ . -)")
        if key.startswith(prefix):
            if name not in schema.RECORD_TYPES:
                raise ConfigError(f"{key!r}: {name!r} is not a record type (one of "
                                  f"{', '.join(schema.RECORD_TYPES)})")
            keys = self.keys_of_type(name)
        elif key not in self.configs.record_origins:
            raise self.unknown(key)
        else:
            keys = [key]
        diff, warnings, errors = [], [], []
        for k in keys:
            cache = self.find(k)
            before = self.effective(k)
            after = self.effective(k, {key: patch})
            if after is None:
                if before is not None:
                    diff.append(f"--- {k}\n+++ {k}: removed here\n")
                continue
            if not self.is_disabled(after):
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

    def local_problems(self):
        """``[(label, problem)]`` for the local override directory: a file
        that patches no record (a warning), and each record a patch changes,
        checked as Config sees it."""
        local = getattr(self.configs, "local", None)
        if local is None:
            return []
        out = []
        for path, key in local.unused():
            out.append((key, f"warning: {path} changes no record (none has the key or type)"))
        for key, origin in self.configs.record_origins.items():
            if not origin.get("local"):
                continue
            try:
                problems = self.find(key).validate(key, self.effective(key))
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
