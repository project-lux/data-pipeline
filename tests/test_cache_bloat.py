"""`PooledCache.bloat` (lux_pipeline/storage/cache/postgres.py): the sizes,
and whether a rewrite would return space, the one rule `lux pg-maintain
--bloat` and the web's maintenance page both read. No Postgres: the cursor
answers as Postgres would."""

from contextlib import contextmanager

import pytest

from lux_pipeline.storage.cache.postgres import PooledCache


class Cursor:
    def __init__(self, live, dead, free=None, total=10_000):
        self.answers = {
            "pg_stat_user_tables": {"n_live_tup": live, "n_dead_tup": dead},
            "pg_relation_size": {"heap": 1000, "indexes": 500, "total": total},
            "pg_extension": {"one": 1} if free is not None else None,
            "pgstattuple_approx": {"approx_free_percent": free, "dead_tuple_percent": 0},
        }
        self.last = None

    def execute(self, sql, params=()):
        self.last = next(v for k, v in self.answers.items() if k in sql)

    def fetchone(self):
        return self.last


def cache(**counts):
    c = object.__new__(PooledCache)
    c.name = "aat_data_cache"

    @contextmanager
    def cursor(internal=False):
        yield Cursor(**counts)
    c._cursor = cursor
    return c


@pytest.mark.parametrize("counts, rewrite", [
    (dict(live=100, dead=0), False),
    (dict(live=100, dead=30), False),
    (dict(live=100, dead=31), True),            # dead over 0.3 of the live
    (dict(live=100, dead=0, free=30.0), False),
    (dict(live=100, dead=0, free=30.5), True),  # over 30% dead or free
])
def test_the_rewrite_rule(counts, rewrite):
    b = cache(**counts).bloat()
    assert b["rewrite"] is rewrite
    assert ("rewrite() would return that space" in cache(**counts).bloat_line()) is rewrite


def test_the_sizes_and_the_statistics():
    b = cache(live=100, dead=25).bloat()
    assert (b["heap"], b["indexes"], b["toast"], b["dead_share"]) == (1000, 500, 8500, 20.0)
    assert b["no_statistics"] is False and b["free_percent"] is None
    unanalysed = cache(live=0, dead=0).bloat()
    assert unanalysed["no_statistics"] is True and unanalysed["dead_share"] == 0
    assert "ANALYZE has never run on it" in cache(live=0, dead=0).bloat_line()
