"""`get_multi(strict=True)` and `strict_get_multi`: what `lux update` asks
the idmap with, so a failed query raises instead of reading as "no
YUID" (which would mint for a live record and split its cluster). The
default, a build's, still logs the failure and answers None. No live
postgres: the connection is stubbed."""

import logging
import sys
from pathlib import Path

import psycopg2
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.storage.idmap.memory import IdMap as MemoryIdMap
from lux_pipeline.storage.idmap.postgres import IdMap
from lux_pipeline.storage.idmap.strict import strict_get_multi, supports_strict
from lux_pipeline.process.utils.uricache import URICache

INTERNAL = "https://lux.collections.yale.edu/data/"
AAT = "http://vocab.getty.edu/aat/"
KEY = f"{AAT}300404670##quaPerson"
YUID = f"{INTERNAL}person/0123"


class Configs:
    ok_record_types = {"Person": "person"}

    def is_qua(self, key):
        return "##qua" in key


class Cursor:
    def __init__(self, fail):
        self.fail = fail

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        if self.fail:
            raise psycopg2.OperationalError("server closed the connection")

    def fetchall(self):
        return []


class Conn:
    def __init__(self, fail):
        self.fail = fail

    def cursor(self):
        return Cursor(self.fail)


def idmap(fail):
    m = object.__new__(IdMap)
    m.configs = Configs()
    m.table = "idmap"
    m.prefix_map_out = {"yuid": INTERNAL, "aat": AAT}
    m.prefix_map_in = {v: k for (k, v) in m.prefix_map_out.items()}
    m.memory_cache = URICache(capacity=10)
    m.memory_cache_enabled = False
    m.conn = Conn(fail)
    return m


@pytest.mark.parametrize("key", [KEY, YUID])
def test_the_default_logs_a_failure_and_answers_none(key, caplog):
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert idmap(fail=True).get_multi([key]) == {key: None}
    assert "lookup failed" in caplog.text


@pytest.mark.parametrize("key", [KEY, YUID])
def test_strict_raises(key):
    with pytest.raises(psycopg2.OperationalError):
        idmap(fail=True).get_multi([key], strict=True)


def test_strict_get_multi_asks_postgres_strictly():
    with pytest.raises(psycopg2.OperationalError):
        strict_get_multi(idmap(fail=True), [KEY])
    assert strict_get_multi(idmap(fail=False), [KEY]) == {KEY: None}


def test_a_map_without_strict_is_asked_plainly():
    m = MemoryIdMap()
    assert not supports_strict(m.get_multi)
    assert supports_strict(idmap(fail=False).get_multi)
    assert strict_get_multi(m, [KEY]) == {KEY: None}
