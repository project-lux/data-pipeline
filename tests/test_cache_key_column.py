"""The caches' key column is allow-listed (`PooledCache.KEY_COLUMNS`):
`_key_type` names a column in the SQL, so each method taking it builds the
same statement as before for ``identifier`` and ``yuid`` (pinned below),
and refuses anything else before a statement is built. No live postgres:
the cursor of `test_cache_raw_and_fresh` is stubbed."""

import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest

from test_cache_raw_and_fresh import YUID, cache

ID = "some-identifier"
SINCE = datetime.datetime(2026, 1, 1)

CALLS = {
    "metadata": lambda c, k, kt: c.metadata(k, _key_type=kt),
    "metadata_multi": lambda c, k, kt: c.metadata_multi([k], _key_type=kt),
    "set_metadata": lambda c, k, kt: c.set_metadata(k, "valid", True, _key_type=kt),
    "get": lambda c, k, kt: c.get(k, _key_type=kt),
    "get_multi": lambda c, k, kt: c.get_multi([k], _key_type=kt),
    "get_fresh": lambda c, k, kt: c.get_fresh(k, _key_type=kt),
    "get_fresh_since": lambda c, k, kt: c.get_fresh(k, since=SINCE, _key_type=kt),
    "delete": lambda c, k, kt: c.delete(k, _key_type=kt),
    "has_item": lambda c, k, kt: c.has_item(k, _key_type=kt),
    "has_item_since": lambda c, k, kt: c.has_item(k, _key_type=kt, timestamp=SINCE),
    "has_multi": lambda c, k, kt: c.has_multi([k], _key_type=kt),
}


def statements(call, key, key_type):
    c = cache()
    c.conn.rows_all = []         # no rows found
    c.conn.autocommit = True
    CALLS[call](c, key, key_type)
    return [q for q, _ in c.conn.queries if "information_schema" not in q]


T = "marklogic_merged_record_cache"

# captured on main before the allow-list: the statements must not change
PINNED = {
    ('metadata', 'identifier'): [f'SELECT insert_time FROM {T} WHERE identifier = %s'],
    ('metadata', 'yuid'): [f'SELECT insert_time FROM {T} WHERE yuid = %s'],
    ('metadata_multi', 'identifier'): [f'SELECT identifier, insert_time FROM {T} WHERE identifier = ANY(%s)'],
    ('metadata_multi', 'yuid'): [f'SELECT yuid, insert_time FROM {T} WHERE yuid = ANY(%s)'],
    ('set_metadata', 'identifier'): [f'UPDATE {T} SET valid = %s WHERE identifier = %s'],
    ('set_metadata', 'yuid'): [f'UPDATE {T} SET valid = %s WHERE yuid = %s'],
    ('get', 'identifier'): [f'SELECT * FROM {T} WHERE identifier = %s'],
    ('get', 'yuid'): [f'SELECT * FROM {T} WHERE yuid = %s'],
    ('get_multi', 'identifier'): [f'SELECT * FROM {T} WHERE identifier = ANY(%s)'],
    ('get_multi', 'yuid'): [f'SELECT * FROM {T} WHERE yuid = ANY(%s)'],
    ('get_fresh', 'identifier'): [f'SELECT * FROM {T} WHERE identifier = %s'],
    ('get_fresh', 'yuid'): [f'SELECT * FROM {T} WHERE yuid = %s'],
    ('get_fresh_since', 'identifier'): [f'SELECT * FROM {T} WHERE identifier = %s AND insert_time >= %s'],
    ('get_fresh_since', 'yuid'): [f'SELECT * FROM {T} WHERE yuid = %s AND insert_time >= %s'],
    ('delete', 'identifier'): [f'DELETE FROM {T} WHERE identifier = %s'],
    ('delete', 'yuid'): [f'DELETE FROM {T} WHERE yuid = %s'],
    ('has_item', 'identifier'): [f'SELECT 1 FROM {T} WHERE identifier = %s LIMIT 1'],
    ('has_item', 'yuid'): [f'SELECT 1 FROM {T} WHERE yuid = %s LIMIT 1'],
    ('has_item_since', 'identifier'): [f'SELECT 1 FROM {T} WHERE identifier = %s AND record_time >= %s LIMIT 1'],
    ('has_item_since', 'yuid'): [f'SELECT 1 FROM {T} WHERE yuid = %s AND record_time >= %s LIMIT 1'],
    ('has_multi', 'identifier'): [f'SELECT identifier FROM {T} WHERE identifier = ANY(%s)'],
    ('has_multi', 'yuid'): [f'SELECT yuid FROM {T} WHERE yuid = ANY(%s)'],
}


@pytest.mark.parametrize("call, key_type", sorted(PINNED))
def test_the_two_key_columns_build_the_same_statements(call, key_type):
    key = YUID if key_type == "yuid" else ID
    assert statements(call, key, key_type) == PINNED[(call, key_type)]


@pytest.mark.parametrize("call", sorted(CALLS))
@pytest.mark.parametrize("bad", ["x", "identifier = identifier OR 1=1 --", "data", ""])
def test_any_other_column_is_refused_before_a_statement(call, bad):
    c = cache()
    c.conn.rows_all, c.conn.autocommit = [], True
    with pytest.raises(ValueError, match="not a key column"):
        CALLS[call](c, ID, bad)
    assert [q for q, _ in c.conn.queries if "information_schema" not in q] == []


@pytest.mark.parametrize("call", sorted(CALLS))
def test_a_refused_column_does_not_land_the_buffered_rows(call):
    """The column is checked before the read barrier too: a refused call
    leaves the buffered upserts where they were."""
    c = cache()
    c.conn.rows_all, c.conn.autocommit = [], True
    landed = []
    c._batch = {"pending": object()}
    c._emit_batch = lambda: landed.append(True)
    with pytest.raises(ValueError, match="not a key column"):
        CALLS[call](c, ID, "x")
    assert landed == []


def test_none_is_the_caches_own_key_column():
    assert statements("get", YUID, None) == [f"SELECT * FROM {T} WHERE yuid = %s"]
    c = cache()
    assert c._key_column(None) == "yuid" and c._key_column("identifier") == "identifier"
