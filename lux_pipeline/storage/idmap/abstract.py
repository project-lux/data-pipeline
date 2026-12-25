"""The interfaces of the maps: the key-value stores a ``"type": "map"``
record names.

`AbstractMap` is any of them (the reference queues, the fetchers' network
map, a map in a file); `AbstractIdmap` is an identity map, which also gives
every record's URI its YUID. As with the caches
(`storage/cache/abstract.AbstractCache`), the methods that raise
`NotImplementedError` are what a store has to provide, and the rest are
defaults built on those, which a store overrides when it can do better.

A map kept in Postgres is also a `storage/postgres/base.PostgresStorage`.

Declared here with a default, so callers call them on any map: a working
default where every map can answer (`iter_items`, `is_empty`; on an
identity map `get_multi(..., strict=)`, `has_update_token_multi`,
`token_date`), a default that does nothing for what only some maps need
(`close`; on an identity map `optimize`, `disable_memory_cache` /
`enable_memory_cache`), and class attributes for what kind of map it is
(`portable_registry`, `master_name`), asked of any map.

Not declared, and so found by callers with ``getattr``, where a stub would
make every map appear to have something that it has not:

* ``has_update_token`` / ``add_update_token``: the Postgres and file maps
  keep the token, the memory one does not (`has_update_token_multi`'s
  default asks ``has_update_token``, so raises AttributeError on a map
  without it, as asking it directly does);
* the portable backup's ``iter_members``, ``iter_yuid_registry`` and
  ``load_portable`` (`storage/portable.PortableIdMap`, which reads
  `portable_registry`), and the native one (``backup``, ``restore``),
  ``backup_refused``, ``change_marker``: "has no native backup" is what a
  map without them means (`process/backup.py`);
* identify's optional hooks, ``dump_members``, ``dump_registry``,
  ``record_presence`` and ``record_member_presence``
  (`process/identity_resolver.py`), and Postgres maintenance:
  ``expire_yuids``, ``ensure_covering_indexes``, ``index_sizes``
  (`cli/pg_maintain.py` asks ``isinstance`` of the Postgres map);
* a queue's ``popitems``, ``queue_length``, ``release_claims``: a reference
  queue's (``ReferenceMap``), whose waiting rows are not its rows;
* a subsidiary map's ``standing``, ``iter_divergence`` (`master_name` says
  whether a map is one).
"""

import os
import re
import uuid

UPDATE_TOKEN_FILE = "idmap_update_token.txt"


class AbstractMap(object):
    """Keys to values, used as a dict or through the methods the dict
    ones call. `get` answers None for a key the map does not have."""

    # whether the map is an identity map that gives its members and its
    # YUID registry for the portable idmap backup and loads them back
    # (`iter_members`, `iter_yuid_registry`, `load_portable`:
    # `storage/portable.PortableIdMap`); any other map is backed up key by
    # key (`PortableMap`)
    portable_registry = False

    # the name of the map a subsidiary identity map copies its identities
    # from (`storage/idmap/subsidiary`); None for any other map
    master_name = None

    # --- what a store provides ---

    def get(self, key):
        """The key's value, or None."""
        raise NotImplementedError()

    def set(self, key, value):
        raise NotImplementedError()

    def delete(self, key):
        raise NotImplementedError()

    def has_item(self, key):
        raise NotImplementedError()

    def iter_keys(self, **kw):
        """Every key, streamed."""
        raise NotImplementedError()

    def clear(self):
        """Empty the map."""
        raise NotImplementedError()

    def __len__(self):
        """How many keys: exact, or an estimate where counting is slow."""
        raise NotImplementedError()

    # --- defaults ---

    def update(self, values):
        """`set` every pair of a dict."""
        for k, v in values.items():
            self.set(k, v)

    def keys(self, **kw):
        """`iter_keys` as a list: for debugging and small maps."""
        return list(self.iter_keys(**kw))

    def commit(self):
        """Land anything written so far: nothing to do where every write
        lands as it is made."""

    def shutdown(self):
        """Let go of any connection."""

    def close(self):
        """Let go of what the map holds open: nothing, by default."""

    def iter_items(self):
        """``(key, value)`` for every key, streamed: each key of `iter_keys`
        looked up, where a store cannot do it in one pass."""
        for k in self.iter_keys():
            yield k, self.get(k)

    def is_empty(self):
        """Whether the map holds nothing, without counting it: asked for a
        first key."""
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

    def __getitem__(self, key):
        return self.get(key)

    def __setitem__(self, key, value):
        return self.set(key, value)

    def __delitem__(self, key):
        return self.delete(key)

    def __contains__(self, key):
        return self.has_item(key)


class AbstractIdmap(AbstractMap):
    """An identity map: a record's URI, qualified with its class
    (``<uri>##qua<Class>``), to its YUID, and a YUID to the set of its
    members' URIs.

    Callers give and get whole URIs. A store may keep them shortened to
    ``<source>:<identifier>`` (``yuid:`` for the YUIDs): `_set_prefixes`,
    then `_manage_key_in` and `_manage_key_out`."""

    # the build's token (`read_update_token`), which registers the YUIDs
    # the build mints
    update_token = None

    # whether `dump_members` gives every member, for identify to read the
    # map whole; and whether identify records which members are missing
    supports_member_dump = False
    member_presence = False

    # --- what a store provides, besides a map's ---

    def mint(self, key, slug, typ=""):
        """A new YUID for `key`, returned; the one it has already, where
        the store is shared and another worker was first."""
        raise NotImplementedError()

    def assign_bulk(self, items):
        """Assign whole clusters, identify's write path: `items` is
        ``(yuid, members, {member: the YUID it had})`` for each."""
        raise NotImplementedError()

    # --- lookups ---

    def get_multi(self, keys, chunk=1000, strict=False):
        """``{key: value}``, None for a key the map does not have. A store
        with a round trip a lookup asks `chunk` keys at a time.

        `strict`: raise when a lookup fails rather than answer None for its
        keys, as the Postgres map does for a failed batch in a build's hot
        loops. `lux update` and identify ask strictly: there a None means
        "this record has no YUID", and a transient error would mint a YUID
        for a record that has one. A map with no round trip cannot fail
        that way, so the default ignores it."""
        return {k: self.get(k) for k in keys}

    def get_cluster(self, key, typ=""):
        """``(yuid, members)`` for a member's URI, or ``(None, None)`` when
        it is not in the map. Update tokens are not members."""
        yuid = self.get(self._typed_key(key, typ) if typ else key)
        if not isinstance(yuid, str):
            return (None, None)
        return (yuid, {m for m in (self.get(yuid) or ()) if not self.is_token(m)})

    def has_update_token_multi(self, keys, chunk=1000):
        """The set of those of `keys`, YUIDs, that hold the build's update
        token: `has_update_token` asked of each, where a store cannot ask
        `chunk` at a time."""
        return {k for k in keys if self.has_update_token(k)}

    # --- maintenance: nothing to do, by default ---

    def optimize(self):
        """Tidy the map's storage after identify has rewritten it (the
        Postgres map's VACUUM): nothing to do for a map that is not kept
        in a database."""

    def disable_memory_cache(self):
        """Stop keeping what was read in memory (the Postgres map's): for a
        reader that needs every answer from the store."""

    def enable_memory_cache(self):
        """Keep what is read in memory again, where the map can."""

    # --- the update token ---

    @staticmethod
    def is_token(value):
        """Whether `value` is an update token (``__20250101__``), which some
        stores keep among a YUID's members."""
        return value.startswith("__") and value.endswith("__")

    @staticmethod
    def token_date(token):
        """``__20261207__`` (or a second build's ``__20261207a__``) as
        ``2026-12-07``; anything else as it is."""
        m = re.fullmatch(r"__(\d{4})(\d{2})(\d{2})[a-z]*__", token or "")
        return f"{m[1]}-{m[2]}-{m[3]}" if m else token

    @staticmethod
    def update_token_path(configs):
        return os.path.join(configs.data_dir, UPDATE_TOKEN_FILE)

    @classmethod
    def read_update_token(cls, configs):
        """The build's token from ``<data_dir>/idmap_update_token.txt``;
        ValueError when it is not one, and as ``open`` raises when there is
        no file."""
        with open(cls.update_token_path(configs)) as fh:
            token = fh.read().strip()
        if not cls.is_token(token):
            raise ValueError("Idmap Update Token is badly formed, should be 8 character date "
                             "with leading/trailing __")
        return token

    # --- keys and values ---

    def _set_prefixes(self, prefixes):
        """The namespaces the store shortens, ``{prefix: namespace}``, with
        ``yuid`` for the YUIDs'."""
        self.prefix_map_out = prefixes
        self.prefix_map_in = {v: k for k, v in prefixes.items()}

    @staticmethod
    def configured_prefixes(configs):
        """The YUIDs' namespace and every external source's. An internal
        source's URIs are kept whole."""
        return {"yuid": configs.internal_uri,
                **{cf["name"]: cf["namespace"] for cf in configs.external.values()}}

    def _manage_key_in(self, key):
        """A URI as the store keeps it."""
        if key.startswith("http"):
            for (k, v) in self.prefix_map_in.items():
                if key.startswith(k):
                    key = key.replace(k, f"{v}:")
                    break
        return key

    def _manage_key_out(self, key):
        """A stored key as the URI it is."""
        if not key.startswith("http"):
            for (k, v) in self.prefix_map_out.items():
                if key.startswith(f"{k}:"):
                    key = key.replace(f"{k}:", v)
                    break
        return key

    # a store that overrides the two above does this again
    _manage_value_in = _manage_key_in
    _manage_value_out = _manage_key_out

    def _typed_key(self, key, typ=""):
        """`key` qualified with its class, as every write needs it: with
        `typ` when given, else it must be qualified already."""
        if typ in self.configs.ok_record_types:
            return self.configs.make_qua(key, typ)
        if typ:
            raise ValueError(f"Unknown type: {typ}")
        if not self.configs.is_qua(key):
            raise ValueError(f"Need a type: {key}")
        return key

    def _new_yuid(self, slug=""):
        """A YUID nothing has yet: ``<namespace><slug>/<uuid>``."""
        base = self.prefix_map_out["yuid"]
        uu = uuid.uuid4()
        return f"{base}{slug}/{uu}" if slug else f"{base}{uu}"
