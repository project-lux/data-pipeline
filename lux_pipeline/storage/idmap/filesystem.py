

# A memory managed, filesystem backed map
# For use with tests or debugging, not in a production environment

import logging
import os

import ujson as json

from lux_pipeline.storage.idmap.abstract import AbstractIdmap, AbstractMap

logger = logging.getLogger("lux_pipeline")

class FsMap(AbstractMap):

    def __init__(self, config):
        self.prefix_map_in = {}
        self.prefix_map_out = {}
        self.directory = config['base_dir']
        self.name = config['name']
        self.data = {}
        self.filename = os.path.join(self.directory, f"{self.name}.json")
        self.should_mint_new_ids = True
        self.configs = config['all_configs']
        self._load()

    def _load(self):
        # read from disk
        if os.path.exists(self.filename):
            with open(self.filename) as fh:
                data = fh.read()
            self.data = json.loads(data)
        else:
            self._persist()

    def _persist(self):
        # write to disk atomically (temp + rename): a crash mid-write used
        # to truncate and corrupt the whole map
        tmp = self.filename + ".tmp"
        with open(tmp, "w") as fh:
            fh.write(json.dumps(self.data))
        os.replace(tmp, self.filename)

    def clear(self):
        self.data = {}
        self._persist()

    def commit(self):
        self._persist()

    def get(self, key):
        return self.data.get(key, None)

    def set(self, key, value):
        self.data[key] = value
        self._persist()

    def delete(self, key):
        try:
            del self.data[key]
            self._persist()
        except:
            logger.warning(f"idmap tried to delete non-existent key: {key}")

    def has_item(self, key):
        return key in self.data

    def iter_keys(self, **kw):
        for key in self.data.keys():
            yield key

    def popitem(self):
        val = self.data.popitem()
        self._persist()
        return val

    def __len__(self):
        return len(self.data)


class IdMap(FsMap, AbstractIdmap):
    """An identity map in a file, for a small installation's lookups and
    tests. `assign_bulk`, identify's write path, is not implemented."""

    def __init__(self, config):
        FsMap.__init__(self, config)
        self.update_token = self.read_update_token(self.configs)
        self._set_prefixes(self.configured_prefixes(self.configs))

    def has_update_token(self, key):
        return self.update_token in self.data[key]

    def add_update_token(self, key):
        # Delete previous
        to_remove = []
        for k in self.data[key]:
            if self.is_token(k):
                to_remove.append(k)
        for k in to_remove:
            self.data[key].remove(k)
        self.data[key].append(self.update_token)
        self._persist()

    def mint(self, key, slug, typ=""):
        key = self._typed_key(key, typ)
        if self.should_mint_new_ids:
            value = self._new_yuid(slug)
            logger.info(f"Minting new YUID {value} for {key}")
            self.data[key] = value
            self.data[value] = [key]
            self._persist()
            return value
        else:
            raise ValueError(f"Refusing to make a new YUID in test mode")
