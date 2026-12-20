"""`lux pg-maintain --expire-yuids` narrowed to some namespaces
(`--namespace`), and namespaces it never expires (the idmap record's
`keepMissing`): which stored prefixes a name means, and the SQL each adds.

No live postgres: the statements go to the stub cursor of
test_idmap_presence.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.storage.idmap import postgres as pgmap

from test_idmap_presence import Configs, idmap, sql_of

AAT = "http://vocab.getty.edu/aat/"
ULAN = "http://vocab.getty.edu/ulan/"
GBIF = "https://www.gbif.org/species/"
LIBRARY = "https://linked-art.library.yale.edu/node/"


def scoped_idmap(**kw):
    m = idmap(**kw)
    m.prefix_map_out = {"yuid": Configs.internal_uri, "aat": AAT, "ulan": ULAN, "gbif": GBIF}
    m.prefix_map_in = {v: k for k, v in m.prefix_map_out.items()}
    m.configs.internal = {"ils": {"name": "ils", "namespace": LIBRARY}}
    return m


# --- what a name means ---------------------------------------------------------

def test_an_external_source_is_its_short_prefix_and_its_namespace():
    # the namespace too: keys stored whole while the source was not configured
    assert scoped_idmap().expiry_prefixes(["gbif"]) == ["gbif:", GBIF]


def test_an_internal_source_is_its_namespace():
    assert scoped_idmap().expiry_prefixes(["ils"]) == [LIBRARY]


def test_a_uri_prefix_reaches_the_sources_it_covers():
    # stored keys of aat and ulan start aat: / ulan:, not with the URI
    got = scoped_idmap().expiry_prefixes(["http://vocab.getty.edu/"])
    assert got == ["aat:", "http://vocab.getty.edu/", "ulan:"]


def test_a_uri_prefix_inside_a_namespace_is_shortened():
    got = scoped_idmap().expiry_prefixes([AAT + "3001"])
    assert got == ["aat:3001", AAT + "3001"]


def test_a_uri_prefix_no_source_has_is_as_written():
    parser = "https://linkedart.parser.yale.edu/"
    assert scoped_idmap().expiry_prefixes([parser]) == [parser]


def test_a_stored_prefix_of_a_source_gone_from_the_configuration():
    assert scoped_idmap().expiry_prefixes(["viaf:"]) == ["viaf:"]


def test_a_name_that_means_nothing_stops_it():
    with pytest.raises(ValueError, match="neither a source"):
        scoped_idmap().expiry_prefixes(["gibf"])


def test_like_patterns_escape_the_wildcards():
    assert pgmap.IdMap._like_any(["a_b%c\\", "aat:"]) == ["a\\_b\\%c\\\\%", "aat:%"]


# --- the statements --------------------------------------------------------------

def test_without_prefixes_the_statements_are_unchanged():
    m = scoped_idmap(results=[[(1,)], [(2,)], [(3,)]])
    m.expire_yuids("__20261220__", dry_run=True)
    assert sql_of(m.conn) == [
        "SELECT count(*) FROM idmap_yuid WHERE missing_since < %s",
        "SELECT count(*) FROM idmap m JOIN idmap_yuid ON m.yuid = idmap_yuid.yuid "
        "WHERE idmap_yuid.missing_since < %s",
        "SELECT count(*) FROM idmap m WHERE m.missing_since < %s AND NOT EXISTS "
        "(SELECT 1 FROM idmap_yuid WHERE idmap_yuid.yuid = m.yuid "
        "AND idmap_yuid.missing_since < %s)"]


def test_a_dry_run_counts_only_what_is_in_scope_and_not_kept():
    m = scoped_idmap(results=[[(1,)], [(2,)], [(3,)]])
    got = m.expire_yuids("__20261220__", dry_run=True, only=["ils:"], keep=["gbif:"])
    assert got == {"yuids": 1, "members": 2, "uris": 3, "cutoff": "__20261220__"}
    (yuids, yp), (members, mp), (uris, up) = m.conn.executed
    # a YUID: none of its members kept, every one of them in scope
    keep_yuid = ("AND NOT EXISTS (SELECT 1 FROM idmap k WHERE k.yuid = idmap_yuid.yuid "
                 "AND k.uri LIKE ANY(%s))")
    all_in = ("AND NOT EXISTS (SELECT 1 FROM idmap o WHERE o.yuid = idmap_yuid.yuid "
              "AND NOT (o.uri LIKE ANY(%s)))")
    for sql in (yuids, members, uris):
        assert keep_yuid in sql and all_in in sql
    assert yp == mp == ("__20261220__", ["gbif:%"], ["ils:%"])
    # a member URI: in scope, its YUID keeping nothing
    assert ("WHERE m.missing_since < %s AND m.uri LIKE ANY(%s) AND NOT EXISTS "
            "(SELECT 1 FROM idmap k WHERE k.yuid = m.yuid AND k.uri LIKE ANY(%s))") in uris
    assert up == ("__20261220__", ["ils:%"], ["gbif:%"],
                  "__20261220__", ["gbif:%"], ["ils:%"])


def test_the_deletions_choose_with_the_same_conditions(monkeypatch):
    # one result per statement, the two deletes' empty
    m = scoped_idmap(results=[[("yuid:concept/A",)], [], [], [("ils:1", "yuid:concept/B")]],
                     rowcount=1)
    monkeypatch.setattr(pgmap.psycopg2, "connect", lambda **kw: m.conn)
    got = m.expire_yuids("__20261220__", only=["ils:"], keep=["gbif:"])
    sql = sql_of(m.conn)
    assert sql[0].startswith("SELECT yuid FROM idmap_yuid WHERE missing_since < %s AND NOT EXISTS")
    assert m.conn.executed[0][1] == ("__20261220__", ["gbif:%"], ["ils:%"])
    # the deletes themselves are by the YUIDs and URIs chosen, as before
    assert sql[1:3] == ["DELETE FROM idmap WHERE yuid = ANY(%s)",
                        "DELETE FROM idmap_yuid WHERE yuid = ANY(%s)"]
    assert sql[3] == ("SELECT uri, yuid FROM idmap WHERE missing_since < %s "
                      "AND idmap.uri LIKE ANY(%s) AND NOT EXISTS (SELECT 1 FROM idmap k "
                      "WHERE k.yuid = idmap.yuid AND k.uri LIKE ANY(%s))")
    assert m.conn.executed[3][1] == ("__20261220__", ["ils:%"], ["gbif:%"])
    assert sql[4] == "DELETE FROM idmap WHERE uri = ANY(%s) AND missing_since < %s"
    assert got["yuids"] == 2 and got["uris"] == 1
