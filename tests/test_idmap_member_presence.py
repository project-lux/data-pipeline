"""Which member URIs a build saw, recorded as the ones it did not.

The registry's `missing_since` (tests/test_idmap_presence.py) covers a YUID
no cluster took. It never covered a member URI whose record is gone while
its YUID lives on through the cluster's other members: the YUID is current,
so neither identify's dead-YUID sweep nor `--expire-yuids` reached the row,
and it stayed for good. The member table now carries `missing_since` too:
identify marks a member it put in no cluster, clears one that came back,
and `lux pg-maintain --expire-yuids DAYS` deletes the long-missing.

No live postgres: the resolver runs against a dict-shaped fake, and the
postgres statements against the stub cursor of test_idmap_presence.
"""

import io
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.process.phases.identify import report_lines
from lux_pipeline.storage.idmap import postgres as pgmap
from lux_pipeline.storage.idmap.subsidiary import IdMap as SubsidiaryIdMap

from test_identity_streaming import StubConfigs, qua, write_assertions
from test_idmap_presence import PresenceFakeIdMap, idmap, resolve, sql_of


# --- the diff itself ----------------------------------------------------------

def diff(tmp_path, dump, members):
    """`dump` is (uri, yuid, missing_since) rows of the map; `members` the
    members the clusters hold."""
    r = object.__new__(IdentityResolver)
    m = tmp_path / "map.sorted"
    m.write_text("".join(f"{u}\t{y}\t{s}\n" for u, y, s in sorted(dump)))
    c = tmp_path / "clusters.bymember"
    c.write_text("".join(f"root\t{u}\n" for u in sorted(members)))
    return list(r._diff_member_presence(str(m), str(c)))


def test_the_two_kinds_of_difference(tmp_path):
    got = diff(tmp_path,
               dump=[("aat:1", "yuid:a", ""), ("aat:2", "yuid:a", ""),
                     ("aat:3", "yuid:b", "__20260901__"), ("aat:4", "yuid:b", "__20260901__")],
               members=["aat:1", "aat:3", "aat:5"])
    assert got == [("missing", "aat:2"),        # in the map, current, in no cluster
                   ("returned", "aat:3")]       # in a cluster, was marked
    # aat:4 already marked and still unseen; aat:5 new, the apply's to insert


def test_nothing_changed_yields_nothing(tmp_path):
    dump = [(f"aat:{i}", f"yuid:{i // 3}", "") for i in range(1000)]
    assert diff(tmp_path, dump, [u for u, _, _ in dump]) == []


def test_a_uri_that_is_a_prefix_of_another(tmp_path):
    """The map dump is sorted by whole line, the members by the member
    column: a tab sorts below every other byte, so `aat:1` comes before
    `aat:1/x` in both, as Python's `<` has it."""
    got = diff(tmp_path, dump=[("aat:1", "yuid:a", ""), ("aat:1/x", "yuid:a", "")],
               members=["aat:1/x"])
    assert got == [("missing", "aat:1")]


def test_an_empty_map_and_no_members(tmp_path):
    assert diff(tmp_path, [], ["aat:1"]) == []
    assert diff(tmp_path, [("aat:1", "yuid:a", "")], []) == [("missing", "aat:1")]


# --- through resolve_identity ----------------------------------------------------

class MemberPresenceFakeIdMap(PresenceFakeIdMap):
    """The presence fake plus the member table's presence surface."""

    member_presence = True

    def __init__(self, configs, token="__testtok__"):
        super().__init__(configs, token)
        self.member_missing = {}    # shortened member -> missing_since token
        self.member_calls = []
        self.dumped_with = []

    def dump_members(self, fh, presence=False):
        self.dumped_with.append(presence)
        for uri, yuid in self.members.items():
            if presence:
                fh.write(f"{uri}\t{yuid}\t{self.member_missing.get(uri, '')}\n")
            else:
                fh.write(f"{uri}\t{yuid}\n")
        return len(self.members)

    def record_member_presence(self, missing=(), returned=()):
        counts = {"missing": 0, "returned": 0}
        for m in missing:
            assert m in self.members        # as stored, the short form
            if m not in self.member_missing:
                self.member_missing[m] = self.update_token
                counts["missing"] += 1
        for m in returned:
            if self.member_missing.pop(m, None) is not None:
                counts["returned"] += 1
        self.member_calls.append(counts)
        return counts


AAT = "http://vocab.getty.edu/aat/"


def setup(tmp_path, asserted, seed, token="__20261218__", cls=MemberPresenceFakeIdMap):
    cfgs = StubConfigs(temp_dir=tmp_path)
    write_assertions(cfgs, asserted, 1, random.Random(1))
    m = cls(cfgs, token=token)
    for uri, y in seed:
        m.seed(qua(uri), f"{cfgs.internal_uri}concept/{y}")
    return cfgs, m


def short(m, uri):
    return m._manage_key_in(qua(uri))


def test_a_member_gone_from_a_live_cluster_is_marked_and_kept(tmp_path):
    """B's record is gone; A still carries the YUID. The YUID is current,
    B's row is marked as of this build and kept: if B's record comes back
    it still votes for the identity it had."""
    a, b = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[a]], [(a, "Y"), (b, "Y")])

    stats = resolve(cfgs, m, tmp_path)

    assert stats["yuids_missing"] == 0
    assert stats["members_missing"] == 1 and stats["members_returned"] == 0
    assert m.member_missing == {short(m, b): "__20261218__"}
    assert m.forward()[qua(b)] == f"{cfgs.internal_uri}concept/Y"
    assert m.dumped_with == [True]          # one scan, the prior lookup's


def test_a_returning_member_is_current_again(tmp_path):
    a, b = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[a, b]], [(a, "Y"), (b, "Y")])
    m.member_missing[short(m, b)] = "__20261101__"

    stats = resolve(cfgs, m, tmp_path)

    assert stats["members_returned"] == 1 and stats["members_missing"] == 0
    assert m.member_missing == {}
    assert m.forward()[qua(b)] == f"{cfgs.internal_uri}concept/Y"


def test_the_members_of_a_missing_yuid_are_marked_with_it(tmp_path):
    kept, gone = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[kept]], [(kept, "K"), (gone, "G")])

    stats = resolve(cfgs, m, tmp_path)

    assert stats["yuids_missing"] == 1 and stats["members_missing"] == 1
    assert m.member_missing == {short(m, gone): "__20261218__"}
    assert m.missing == {m._manage_value_in(f"{cfgs.internal_uri}concept/G"): "__20261218__"}


def test_a_member_already_marked_keeps_its_first_build(tmp_path):
    a, b = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[a]], [(a, "Y"), (b, "Y")])
    m.member_missing[short(m, b)] = "__20261101__"

    stats = resolve(cfgs, m, tmp_path)

    assert stats["members_missing"] == 0
    assert m.member_missing == {short(m, b): "__20261101__"}
    assert m.member_calls == []             # nothing to write, nothing sent


def test_an_unchanged_build_writes_no_member_presence(tmp_path):
    a, b, c = AAT + "1", AAT + "2", AAT + "3"
    cfgs, m = setup(tmp_path, [[a, b], [c]], [])
    resolve(cfgs, m, tmp_path)              # first build: all minted
    write_assertions(cfgs, [[a, b], [c]], 1, random.Random(2))
    stats = resolve(cfgs, m, tmp_path)
    assert (stats["members_missing"], stats["members_returned"]) == (0, 0)
    assert m.member_calls == []


def test_the_probe_path_keeps_no_member_presence(tmp_path, monkeypatch):
    monkeypatch.setenv("LUX_PRIOR_PROBE", "1")
    a, b = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[a]], [(a, "Y"), (b, "Y")])
    stats = resolve(cfgs, m, tmp_path)
    assert "members_missing" not in stats
    assert m.dumped_with == [] and m.member_calls == []


def test_a_map_that_keeps_no_member_presence_is_dumped_as_before(tmp_path):
    """The subsidiary map's shape: dump_members(fh) only, nothing marked."""
    class NoMemberPresence(MemberPresenceFakeIdMap):
        member_presence = False

        def dump_members(self, fh):         # no presence parameter at all
            return super().dump_members(fh)

    a, b = AAT + "1", AAT + "2"
    cfgs, m = setup(tmp_path, [[a]], [(a, "Y"), (b, "Y")], cls=NoMemberPresence)
    stats = resolve(cfgs, m, tmp_path)
    assert "members_missing" not in stats
    assert m.dumped_with == [False] and m.member_calls == []


def test_the_subsidiary_map_opts_out():
    assert pgmap.IdMap.member_presence is True
    assert SubsidiaryIdMap.member_presence is False


def test_report_lines_name_the_members():
    lines = report_lines({"nodes": 1, "yuids_missing": 0, "yuids_returned": 0, "yuids_new": 0,
                          "members_missing": 4, "members_returned": 1, "seconds": 2})
    assert "members missing=4 returned=1" in lines
    assert not any("members" in line for line in report_lines({"seconds": 1}))


# --- the postgres side ----------------------------------------------------------

def test_dump_members_with_presence_adds_the_column():
    m = idmap(dump="aat:1\tyuid:a\t\naat:2\tyuid:a\t__20260901__\n")
    fh = io.StringIO()
    assert m.dump_members(fh, presence=True) == 2
    assert sql_of(m.conn) == [
        "COPY (SELECT uri, yuid, coalesce(missing_since, '') FROM idmap) TO STDOUT"]
    m = idmap(dump="")
    m.dump_members(io.StringIO())
    assert sql_of(m.conn) == ["COPY (SELECT uri, yuid FROM idmap) TO STDOUT"]


def test_record_member_presence_writes_each_kind_guarded():
    m = idmap(rowcount=2)
    got = m.record_member_presence(missing=["aat:1", "aat:2"], returned=["aat:3"])
    (s_missing, p_missing), (s_returned, p_returned) = m.conn.executed
    assert s_missing == ("UPDATE idmap SET missing_since = %s WHERE uri = ANY(%s) "
                         "AND missing_since IS NULL")
    assert p_missing == ("__20261106__", ["aat:1", "aat:2"])
    assert s_returned == ("UPDATE idmap SET missing_since = NULL WHERE uri = ANY(%s) "
                          "AND missing_since IS NOT NULL")
    assert p_returned == (["aat:3"],)
    assert got == {"missing": 2, "returned": 2}


def test_record_member_presence_with_nothing_sends_nothing():
    m = idmap()
    assert m.record_member_presence() == {"missing": 0, "returned": 0}
    assert m.conn.executed == []


def test_record_member_presence_chunks_the_lists():
    m = idmap(rowcount=1)
    m.record_member_presence(missing=(f"aat:{i}" for i in range(2500)), chunk=1000)
    assert [len(p[1]) for _, p in m.conn.executed] == [1000, 1000, 500]


def test_missing_member_summary_leaves_out_missing_yuids():
    m = idmap(results=[[(4, "__20260801__")]])
    assert m.missing_member_summary() == (4, "__20260801__")
    [sql] = sql_of(m.conn)
    assert "m.missing_since IS NOT NULL AND NOT EXISTS (SELECT 1 FROM idmap_yuid" in sql


def test_expire_yuids_deletes_the_missing_member_uris_too(monkeypatch):
    stale = [("aat:1", "yuid:concept/A"), ("aat:2", "yuid:concept/A"),
             ("aat:3", "yuid:concept/B")]
    # one result per statement: no YUID expires; the stale URIs; the rest
    m = idmap(results=[[], stale], rowcount=2)
    monkeypatch.setattr(pgmap.psycopg2, "connect", lambda **kw: m.conn)
    got = m.expire_yuids("__20260620__", chunk=2)
    sql = sql_of(m.conn)
    assert sql[:2] == ["SELECT yuid FROM idmap_yuid WHERE missing_since < %s",
                       "SELECT uri, yuid FROM idmap WHERE missing_since < %s"]
    # deleted by uri as they are read, still only if still missing before
    # the cutoff, and after each batch a YUID it left with no member goes
    delete_uris = "DELETE FROM idmap WHERE uri = ANY(%s) AND missing_since < %s"
    assert sql[2] == sql[4] == delete_uris
    assert "NOT EXISTS (SELECT 1 FROM idmap m WHERE m.yuid = y.yuid)" in sql[3]
    assert sql[3] == sql[5]
    assert len(sql) == 6
    assert m.conn.executed[2][1] == (["aat:1", "aat:2"], "__20260620__")
    assert m.conn.executed[3][1] == (["yuid:concept/A"],)
    assert m.conn.executed[4][1] == (["aat:3"], "__20260620__")
    assert m.conn.executed[5][1] == (["yuid:concept/B"],)
    assert got == {"yuids": 4, "members": 0, "uris": 4, "cutoff": "__20260620__"}
    assert not m.memory_cache


def test_expire_yuids_with_nothing_missing_clears_no_cache(monkeypatch):
    m = idmap(results=[[], []])
    monkeypatch.setattr(pgmap.psycopg2, "connect", lambda **kw: m.conn)
    got = m.expire_yuids("__20260620__")
    assert got == {"yuids": 0, "members": 0, "uris": 0, "cutoff": "__20260620__"}
    assert m.memory_cache == {"stale"}
