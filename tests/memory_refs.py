"""`MemoryRefs`: the reference maps (`all_refs`, `done_refs`) in memory, for
tests of what the reference manager does with them. The methods and answers
of `lux_pipeline.storage.idmap.postgres.ReferenceMap` without a paired lookup
(`get_multi_pair`) or marked claims. `round_trips` counts the calls that
would each go to the database."""


class MemoryRefs:
    def __init__(self, seed=None):
        self.store = {k: dict(v) for k, v in (seed or {}).items()}
        self.round_trips = 0

    def get_multi(self, keys):
        self.round_trips += 1
        return {k: dict(self.store[k]) for k in keys if k in self.store}

    def merge_refs(self, items):
        """The nearest distance wins; the type is set once."""
        self.round_trips += 1
        for key, dist, ctype in items:
            held = self.store.setdefault(key, {"dist": dist, "type": ""})
            held["dist"] = min(held["dist"], dist)
            held["type"] = held.get("type") or ctype or ""

    def delete_multi(self, keys):
        self.round_trips += 1
        for k in keys:
            self.store.pop(k, None)

    def popitems(self, count=100):
        self.round_trips += 1
        return [(k, self.store.pop(k)) for k in list(self.store)[:count]]

    def queue_length(self, ceiling):
        return min(len(self.store), ceiling)

    def iter_items(self, chunk=1000):
        self.round_trips += 1
        yield from list(self.store.items())
