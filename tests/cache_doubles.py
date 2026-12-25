"""A dict as a record cache, for the tests that only look at what was
written: `DictCache` is the dict (a key to the data, as the loader writes
it) and an `AbstractCache`, whose commit hooks (`defer_commits`,
`checkpoint`, `resume_commits`, `flush`, `commit`) do nothing. The loader
calls those hooks on every cache, so a plain dict no longer stands in."""

from lux_pipeline.storage.cache.abstract import AbstractCache


class DictCache(dict, AbstractCache):
    def __bool__(self):
        # a dict's truth, not a cache's (which logs that it was asked)
        return len(self) > 0


class RowCache(DictCache):
    """A `DictCache` whose values are whole rows (``{"data": ...,
    "identifier": ...}``), read through the cache's `get`, as merge and
    export read a recordcache (`AbstractCache.get_multi`)."""

    def get(self, key, _key_type=None, raw=False):
        return dict.get(self, key)
