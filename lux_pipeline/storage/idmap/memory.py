

# Mostly useful for testing callers to an IdMap without having a real service
# e.g. for testing reidentify and collector

from lux_pipeline.progress import null_progress
from lux_pipeline.storage.idmap.abstract import AbstractIdmap


class IdMap(AbstractIdmap):

    # The Postgres map's member presence (postgres.PRESENCE_COLUMN), kept
    # here so a test's rebuild has the same semantic: identify dumps the
    # members (`dump_members`), marks the ones no cluster took and clears
    # the ones that came back (`record_member_presence`); a marked member
    # still answers its YUID but is left out of the YUID's member set.
    supports_member_dump = True
    member_presence = True
    # the portable backup's members and registry (`iter_members`,
    # `iter_yuid_registry`, `load_portable`)
    portable_registry = True

    def __init__(self, config=None):
        # config is optional so tests can construct it bare; when given it
        # matches the redis IdMap constructor shape
        self.data = {}
        self.missing = {}       # member (internal form) -> missing_since token
        self._restoring_data_state = False
        self.configs = (config or {}).get("all_configs")
        if self.configs is not None:
            internal_uri = self.configs.internal_uri
        else:
            internal_uri = "https://lux.collections.yale.edu/data/"
        self._set_prefixes({
            "yuid": internal_uri,
            "ycba": "https://lux.britishart.yale.edu/data/",
            "test": "http://test.example.com/"
        })
        # FIXME: extend _in to cover common badly constructed URIs (/page/ /wiki/ etc)

    # Keys and values are kept as bytes, which is how the values that are
    # YUIDs are told from the sets that are their members
    def _manage_key_in(self, key):
        return super()._manage_key_in(key).encode("utf-8")

    def _manage_key_out(self, key):
        return super()._manage_key_out(key.decode("utf-8"))

    _manage_value_in = _manage_key_in
    _manage_value_out = _manage_key_out

    # --- backup and restore (lux_pipeline.process.backup): portable only ---

    def iter_members(self):
        """``(uri, yuid, missing_since)`` for every member; the last None
        for a current one."""
        for k, v in list(self.data.items()):
            if isinstance(v, bytes):
                yield self._manage_key_out(k), self._manage_value_out(v), self.missing.get(k)

    def iter_yuid_registry(self):
        """``(yuid, token, None)`` for every YUID; the token is the member
        that looks like one (``__...__``), as in the Redis layout."""
        for k, v in list(self.data.items()):
            if isinstance(v, set):
                tokens = [t for t in (self._manage_value_out(x) for x in v)
                          if self.is_token(t)]
                yield self._manage_key_out(k), (max(tokens) if tokens else None), None

    def load_portable(self, members, registry, progress=null_progress):
        self.data = {}
        self.missing = {}
        self._restoring_data_state = True
        try:
            for yuid, token, _minted, *_rest in registry:
                self.data[self._manage_key_in(yuid)] = set()
                if token:
                    self._add(yuid, token)
            n = 0
            for uri, yuid, *rest in members:
                self.set(uri, yuid)
                if rest and rest[0] is not None:
                    self.missing[self._manage_key_in(uri)] = rest[0]
                n += 1
        finally:
            self._restoring_data_state = False
        progress(advance=n)
        return n

    # Mostly useful for testing, maybe in prod
    def _export_state(self):
        # return a json dict of the external:yuid values
        return self.data

    def _import_state(self, state):
        # reset internal data to state
        self.data = {}
        self.missing = {}
        self._restoring_data_state = True
        for (k,v) in state.items():
            self.set(k, v)
        self._restoring_data_state = False

    # External callers should only interact via external ids
    # so we take care of the yuid set management internally
    def _add(self, key, *values):     
        key = self._manage_key_in(key)
        values = [self._manage_value_in(value) for value in values]
        if not key in self.data:
            self.data[key] = set([])
        self.data[key].update(values)
        return self.data[key]

    def _remove(self, key, value):
        key = self._manage_key_in(key)
        value = self._manage_value_in(value)
        try:
            self.data[key].remove(value)
        except:
            pass

    def assign_bulk(self, items):
        """In-memory equivalent of the backends' bulk cluster assignment."""
        stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}
        for yuid, members, prior in items:
            stats["clusters"] += 1
            # register a YUID minted for this cluster before pointing members
            # at it (set() refuses an unknown YUID), as the Postgres map
            # inserts its registry row
            self._add(yuid)
            for m in members:
                old = (prior or {}).get(m)
                if old and old != yuid:
                    self._remove(old, m)
                    stats["moved"] += 1
                stats["set"] += 1
                if old == yuid:
                    # already there; counted so the stats line means the same
                    # thing on every backend
                    stats["unchanged"] += 1
                    continue
                self.set(m, yuid)
            self._add(yuid, *members)
        return stats

    def delete_empty_yuids(self, yuids):
        dead = 0
        for y in yuids:
            members = self.get(y)
            real = [m for m in (members or ()) if not self.is_token(m)]
            if members and not real:
                self.__delitem__(y)
                dead += 1
        return dead

    def clear(self):
        self.data = {}
        self.missing = {}

    # --- member presence (the Postgres map's, see the class comment) ---

    def dump_members(self, fh, presence=False):
        """``uri<TAB>yuid`` for every member, internal form, as the
        Postgres map dumps its table; with `presence` a third column, the
        member's missing_since (blank when current). The row count."""
        n = 0
        for k, v in list(self.data.items()):
            if not isinstance(v, bytes):
                continue
            uri, yuid = k.decode("utf-8"), v.decode("utf-8")
            if presence:
                fh.write(f"{uri}\t{yuid}\t{self.missing.get(k, '')}\n")
            else:
                fh.write(f"{uri}\t{yuid}\n")
            n += 1
        return n

    def record_member_presence(self, missing=(), returned=(), chunk=1000):
        """Mark `missing` (members as dumped, in no cluster this build)
        with the build token, unless marked already; clear `returned`.
        Counts per kind, as the Postgres map's."""
        counts = {"missing": 0, "returned": 0}
        token = self.update_token or "__missing__"
        for m in missing:
            k = m.encode("utf-8")
            if k in self.data and k not in self.missing:
                self.missing[k] = token
                counts["missing"] += 1
        for m in returned:
            if self.missing.pop(m.encode("utf-8"), None) is not None:
                counts["returned"] += 1
        return counts

    def mint(self, key, slug=""):
        value = self._new_yuid(slug)
        self._add(value, key)
        self.set(key, value)
        return value

    def get(self, key):
        key = self._manage_key_in(key)
        val = self.data.get(key, None)
        if val is None:
            return val
        elif type(val) == bytes:
            return self._manage_value_out(val)
        elif type(val) == set:
            # a YUID's members are the current ones
            return {self._manage_value_out(x) for x in val if x not in self.missing}
        else:
            raise ValueError(f"Unknown key type {type(val)}")

    def set(self, key, value):
        # key is external identifier
        # value is an existing yuid
        if not value in self and not self._restoring_data_state:
            raise ValueError(f"Unknown YUID {value}")
        self._add(value, key)
        ikey = self._manage_key_in(key)
        ivalue = self._manage_value_in(value)
        self.data[ikey] = ivalue
        # written by this build, so seen by it
        self.missing.pop(ikey, None)

    def delete(self, key):
        ikey = self._manage_key_in(key)
        val = self.data.get(ikey, None)
        if val is None:
            raise KeyError(key)
        elif type(val) == bytes:
            del self.data[ikey]
            self.missing.pop(ikey, None)
            self._remove(self._manage_value_out(val), key)
        else:
            raise ValueError(f"{key} is a YUID and cannot be manually deleted")
        return None

    def has_item(self, key):
        return self._manage_key_in(key) in self.data

    # Count number of items mapped to YUID
    def count(self, key):
        key = self._manage_key_in(key)
        return len(self.data[key])

    # Make an iterator for keys, that match type and/or pattern
    def iter_keys(self, **kw):
        # every key; **kw accepted and ignored
        for key in self.data.keys():
            yield self._manage_key_out(key)

    def __len__(self):
        return len(self.data)
