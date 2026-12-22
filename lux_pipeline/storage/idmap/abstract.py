"""The interfaces of the maps: the key-value stores a ``"type": "map"``
record names.

`AbstractMap` is any of them (the reference queues, the fetchers' network
map, a map in a file); `AbstractIdmap` is an identity map, which also gives
every record's URI its YUID. As with the caches
(`storage/cache/abstract.AbstractCache`), the methods that raise
`NotImplementedError` are what a store has to provide, and the rest are
defaults built on those, which a store overrides when it can do better.

A map kept in Postgres is also a `storage/postgres/base.PostgresStorage`.

Not part of the interfaces, and so not defined here: what only some maps
can do, which callers find with ``getattr``. A stub here would make every
map appear to have it:

* ``iter_items()``: every key with its value in one pass;
* ``get_multi(keys, strict=True)``: raise on a failed lookup
  (`storage/idmap/strict`);
* ``has_update_token`` / ``add_update_token``, ``has_update_token_multi``;
* the portable backup's ``iter_members``, ``iter_yuid_registry`` and
  ``load_portable`` (`storage/portable.PortableIdMap`), and the native one
  (``backup``, ``restore``), ``backup_refused``, ``change_marker``;
* identify's ``dump_members``, ``dump_registry``, ``record_presence`` and
  ``record_member_presence``, and maintenance: ``optimize``,
  ``expire_yuids``, ``ensure_covering_indexes``;
* a queue's ``popitems``, ``queue_length``, ``release_claims``;
* a subsidiary map's ``standing``, ``iter_divergence``.
"""

import os
import uuid

UPDATE_TOKEN_FILE = "idmap_update_token.txt"


class AbstractMap(object):
    """Keys to values, used as a dict or through the methods the dict
    ones call. `get` answers None for a key the map does not have."""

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

    def get_multi(self, keys, chunk=1000):
        """``{key: value}``, None for a key the map does not have. A store
        with a round trip a lookup asks `chunk` keys at a time."""
        return {k: self.get(k) for k in keys}

    def get_cluster(self, key, typ=""):
        """``(yuid, members)`` for a member's URI, or ``(None, None)`` when
        it is not in the map. Update tokens are not members."""
        yuid = self.get(self._typed_key(key, typ) if typ else key)
        if not isinstance(yuid, str):
            return (None, None)
        return (yuid, {m for m in (self.get(yuid) or ()) if not self.is_token(m)})

    # --- the update token ---

    @staticmethod
    def is_token(value):
        """Whether `value` is an update token (``__20250101__``), which some
        stores keep among a YUID's members."""
        return value.startswith("__") and value.endswith("__")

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
