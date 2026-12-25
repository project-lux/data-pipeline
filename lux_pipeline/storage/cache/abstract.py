"""The interface every record cache implements.

A cache holds one row per record: ``{"data": {...}, "identifier": ...,
"yuid": ..., "insert_time": ..., "record_time": ..., "refresh_time": ...,
"valid": ..., "change": ...}``, keyed by `self.key` (``"identifier"`` or
``"yuid"``). `get()` adds ``"source"``, the source's name. With
``raw=True`` a read returns ``"data"`` as JSON text instead of parsed
objects, for callers that only write it out again.

The methods that raise `NotImplementedError` here are what a backend has to
provide. The rest have working defaults built on those, which a backend
overrides when it can do better (Postgres answers `get_multi` in one
query). Callers may rely on every method below, on any backend built on
AbstractCache (PooledCache, FsCache).

Not part of the interface, and so not defined here: capabilities only some
backends have. Defining a stub for one would make every backend appear to
have it:

* ``backup(dest_dir, stem, progress)``, ``restore(src_dir, entry,
  progress)``, ``backup_size()``: native backup, which a store kept in
  Postgres has from `storage/postgres/base.PostgresStorage` (`process/backup.py`
  falls back to a portable JSONL copy without them, finding them with
  ``getattr``);
* Postgres maintenance: ``optimize``, ``bloat``, ``bloat_line``,
  ``rewrite``, ``drop_time_index``, ``identifier_to_text``, which
  `cli/pg_maintain.py` asks of a cache that is a ``PostgresStorage``;
* `FsCache`'s operations on records as files (``text``, ``read``,
  ``validate``, ``check``, ``diff``, ``write``, ``write_text``,
  ``create``): what configuration, or any directory of JSON records
  people maintain, needs.

Optional on any backend: ``json_schema`` in the cache's configuration (a
JSON Schema object, or the path of a schema file, relative to the cache's
``base_dir``). `record_problems` checks a record against it, and a
backend's `set` may log what it finds (`FsCache` does); the record is
written regardless. Configuration stores (`config_store.ConfigCache`) get
the schema generated from `lux_pipeline.config_schema`.
"""

import datetime
import itertools
import logging
import os

import ujson as json

logger = logging.getLogger("lux_pipeline")

# the metadata fields metadata() reads, and the ones set_metadata() may write
METADATA_FIELDS = ["insert_time", "record_time", "refresh_time", "valid", "change"]
WRITABLE_METADATA_FIELDS = ["record_time", "refresh_time", "valid", "change"]

# iter_*_type("Concept") means any of these
CONCEPT_TYPES = ["Type", "Currency", "Language", "Material", "MeasurementUnit"]


def load_schema_validator(config):
    """The validator for a cache configuration's ``json_schema``: None
    when it has none; ValueError when the schema cannot be read or is not
    a valid schema."""
    schema = config.get("json_schema")
    if not schema:
        return None
    from jsonschema import Draft202012Validator, exceptions, validators
    if isinstance(schema, str):
        path = schema
        if not os.path.isabs(path) and config.get("base_dir"):
            path = os.path.join(config["base_dir"], path)
        try:
            with open(path) as fh:
                schema = json.load(fh)
        except (OSError, ValueError) as e:
            raise ValueError(f"cannot read the JSON Schema {path}: {e}") from None
    cls = validators.validator_for(schema, default=Draft202012Validator)
    try:
        cls.check_schema(schema)
    except exceptions.SchemaError as e:
        raise ValueError(f"not a valid JSON Schema: {e.message}") from None
    return cls(schema)


class AbstractCache(object):
    key = "identifier"

    def __init__(self, config):
        self.config = config
        self.name = config["name"] + "_" + config["tabletype"]

    # --- checking records against a JSON Schema (optional) ---

    def schema_validator(self):
        """A jsonschema validator for ``json_schema`` in the configuration,
        or None when there is none. Built on first use."""
        if "_schema_validator" not in self.__dict__:
            self._schema_validator = load_schema_validator(getattr(self, "config", None) or {})
        return self._schema_validator

    def schema_errors(self, data):
        """`data`'s jsonschema ``ValidationError``s, in path order; ``[]``
        when it is valid or the cache has no schema."""
        validator = self.schema_validator()
        if validator is None:
            return []
        return sorted(validator.iter_errors(data), key=lambda e: [str(p) for p in e.path])

    def record_problems(self, data):
        """`schema_errors` as ``"<path>: <message>"`` sentences."""
        return [f"{'.'.join(str(p) for p in e.path) or 'record'}: {e.message}"
                for e in self.schema_errors(data)]

    def warn_problems(self, key, data):
        """Log `record_problems` as warnings; returns them."""
        problems = self.record_problems(data)
        for p in problems:
            logger.warning(f"{self.name}: {key}: {p}")
        return problems

    # --- connections and write batching ---
    #
    # A backend without transactions writes in set() and these do nothing.

    def path(self, key):
        """The file record `key` is, or would be, kept in; None for a cache
        that is not a directory of files."""
        return None

    def shutdown(self):
        """Close any connections."""

    def close(self):
        """Let go of what the cache holds open: nothing, by default."""

    def commit(self):
        """Land anything written so far."""

    def defer_commits(self, every=100, batch=0):
        """Stop committing in every set(); commit at a checkpoint() once
        `every` writes have accumulated. See PooledCache.defer_commits."""

    def resume_commits(self):
        """Land anything outstanding and go back to committing per set()."""

    def checkpoint(self):
        """The end of a unit of work: commit if enough writes are pending."""

    def flush(self):
        """Commit outstanding writes now."""

    def end_read(self):
        """End a transaction a read left open."""

    # --- size ---

    def len(self):
        """The exact number of records."""
        raise NotImplementedError()

    def len_estimate(self):
        """A fast approximate count; exact where that is just as cheap."""
        return self.len()

    def is_empty(self):
        """Whether the cache holds nothing, without counting it: asked for
        a first key."""
        it = iter(self.iter_keys())
        try:
            next(it)
            return False
        except StopIteration:
            return True
        finally:
            close = getattr(it, "close", None)   # a generator's; a list's iterator has none
            if close is not None:
                close()

    def latest(self):
        """The newest insert_time as an ISO string, or
        ``"0000-01-01T00:00:00"`` for an empty cache."""
        raise NotImplementedError()

    # --- metadata ---

    def metadata(self, key, field="insert_time", _key_type=None):
        """``{field: value}`` for the record, or None if it is not there.
        `field` is one of METADATA_FIELDS (ValueError otherwise)."""
        raise NotImplementedError()

    def metadata_multi(self, keys, field="insert_time", _key_type=None):
        """``{key: value}`` of `metadata`'s one field, for those of `keys`
        the cache holds."""
        out = {}
        for k in keys:
            md = self.metadata(k, field, _key_type=_key_type)
            if md is not None:
                out[k] = md[field]
        return out

    def set_metadata(self, key, field, value, _key_type=None):
        """Set one of WRITABLE_METADATA_FIELDS on an existing record
        (ValueError for any other field)."""
        raise NotImplementedError()

    # --- single records ---

    def get(self, key, _key_type=None, raw=False):
        """The record's row, or None."""
        raise NotImplementedError()

    def get_multi(self, keys, _key_type=None, raw=False):
        """``{key: row}`` for those of `keys` the cache holds."""
        out = {}
        for k in keys:
            row = self.get(k, _key_type=_key_type, raw=raw)
            if row is not None:
                out[k] = row
        return out

    def get_fresh(self, key, since=None, raw=False, _key_type=None):
        """The row only if its insert_time is at least `since` (any row when
        `since` is None), else None."""
        row = self.get(key, _key_type=_key_type, raw=raw)
        if row is None or since is None:
            return row
        md = self.metadata(key, "insert_time", _key_type=_key_type)
        if md is None or md["insert_time"] < since:
            return None
        return row

    def has_item(self, key, _key_type=None, timestamp=None):
        """True if the record is there (with a record_time of at least
        `timestamp`, when given)."""
        raise NotImplementedError()

    def has_multi(self, keys, _key_type=None):
        """The set of those of `keys` the cache holds."""
        return {k for k in keys if self.has_item(k, _key_type=_key_type)}

    def set(self, data, identifier=None, yuid=None, format=None, valid=None,
            record_time=None, refresh_time=None, change=None):
        """Write one record: `data` is the record's JSON, keyed by
        `identifier` or `yuid` (ValueError if neither)."""
        raise NotImplementedError()

    def delete(self, key, _key_type=None):
        """Remove the record, if it is there."""
        raise NotImplementedError()

    def clear(self):
        """Remove every record."""
        raise NotImplementedError()

    # --- iteration ---
    #
    # A slice is one of maxSlice disjoint parts; the same slice must come
    # out in every worker, so every record is seen by exactly one.

    def iter_keys(self):
        raise NotImplementedError()

    def iter_records(self, raw=False):
        raise NotImplementedError()

    def iter_keys_slice(self, mySlice=0, maxSlice=10):
        raise NotImplementedError()

    def iter_records_slice(self, mySlice=0, maxSlice=10, raw=False):
        raise NotImplementedError()

    def iter_keys_since(self, timestamp=None):
        """Keys whose record_time is at least `timestamp` (all when None)."""
        raise NotImplementedError()

    def iter_items(self):
        """``(key, row)`` for every record."""
        for row in self.iter_records():
            yield str(row[self.key]), row

    def iter_keys_with_type(self, mySlice=-1, maxSlice=-1):
        """``(key, type)`` for every record, or slice `mySlice` of
        `maxSlice` (as `iter_records_slice`) when `maxSlice` is over 1:
        the data's top-level ``type``, None when it has none. For a caller
        that needs only the two, such as finding a record's ``##qua`` key
        (`process/phases/portal.PortalTagger.roots`); a backend that can read them
        without the whole record does (`PooledCache`)."""
        rows = (self.iter_records_slice(mySlice, maxSlice) if maxSlice > 1
                else self.iter_records())
        for row in rows:
            if not row:
                continue
            data = row.get("data")
            yield row[self.key], (data.get("type") if isinstance(data, dict) else None)

    def sample(self, n=50, typ=None, since=None):
        """Up to `n` keys, as text: of records of type `typ` (``Concept`` is
        any concept type; this reads records, so it scans the cache), or
        with a record time of at least `since`, or any. Nothing is left
        open afterwards: the iteration is closed and `end_read` called (a
        backend that iterates on a connection of its own ends that too:
        `PooledCache.sample`)."""
        it = None
        try:
            if typ:
                it = self.iter_keys_type(typ)
            elif since:
                it = self.iter_keys_since(since)
            else:
                it = self.iter_keys()
            return [str(k) for k in itertools.islice(it, max(0, int(n)))]
        finally:
            close = getattr(it, "close", None)   # a generator's; a list's iterator has none
            if close is not None:
                close()
            self.end_read()

    @staticmethod
    def _type_matches(row, t):
        typ = row["data"].get("type") if isinstance(row.get("data"), dict) else None
        return typ in CONCEPT_TYPES if t == "Concept" else typ == t

    def iter_records_type(self, t):
        """Rows whose data's top-level type is `t` ("Concept": any of
        CONCEPT_TYPES)."""
        for row in self.iter_records():
            if self._type_matches(row, t):
                yield row

    def iter_keys_type(self, t):
        for row in self.iter_records_type(t):
            yield row[self.key]

    def iter_keys_type_slice(self, t, mySlice=0, maxSlice=10):
        """Every maxSlice-th key of type `t` in key order, from mySlice."""
        if mySlice >= maxSlice:
            raise ValueError(f"{mySlice} cannot be > {maxSlice}")
        for k in sorted(self.iter_keys_type(t))[mySlice::maxSlice]:
            yield k

    # --- write defaults, shared by set() implementations ---

    def _prepare_write_params(self, data, identifier, yuid, format, record_time, refresh_time):
        """Check set()'s arguments and fill in its defaults. Returns
        ``(yuid, insert_time, record_time, refresh_time, format)``."""
        if not identifier and not yuid:
            raise ValueError("Must give YUID or Identifier or both")
        if not type(data) == dict:
            raise ValueError("Data must be a dict()")
        if yuid is not None and not type(yuid) == str:
            yuid = str(yuid)
        insert_time = datetime.datetime.now()
        if record_time is None:
            record_time = insert_time
        if refresh_time is None:
            refresh_time = "9999-12-31T00:00:00Z"
        if format is None:
            format = "JSON-LD"
        return yuid, insert_time, record_time, refresh_time, format

    # --- behave like a dict ---

    def __getitem__(self, what):
        return self.get(what)

    def __setitem__(self, what, value):
        if isinstance(value.get("data"), dict):
            # given a full record; DO NOT MUTATE IT. A record's data is a
            # dict, so {"data": "<text>"} (the loader's `other` format) is
            # the json itself, stored as it is
            d = value["data"]
            params = {}
            if "identifier" in value and what != value["identifier"]:
                raise ValueError("Record's identifier value and key given to set are different")
            for v in ["identifier", "yuid", "format", "valid", "change", "record_time"]:
                if v in value:
                    params[v] = value[v]
            return self.set(d, **params)
        else:
            # given only the json
            if self.key == "identifier":
                return self.set(value, identifier=what)
            elif self.key == "yuid":
                return self.set(value, yuid=what)

    def __delitem__(self, what):
        return self.delete(what)

    def __contains__(self, what):
        return self.has_item(what)

    def __len__(self):
        return self.len()

    def __bool__(self):
        # Don't let it go through to len
        # and warn that the code shouldn't do this
        logger.error(f"*** code somewhere is asking for a cache as a boolean value and shouldn't ***")
        return True
