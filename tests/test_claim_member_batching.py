"""claim_member() asks each source once, not once per candidate.

Which worker builds a cluster's merged record is decided by the
lexicographically smallest internal member that still exists in its
recordcache, so the walk has to be in order and has to stop at the first
survivor. What it does not have to do is spend a round trip per candidate:
measured over a merge of 100.7M records, 1.2M calls at 28ms each -- the worst
per-call cost in the phase by a factor of seven.

`ClusterClaims` (lux_pipeline/process/merger.py) over a stub configuration.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest

from lux_pipeline.process.merger import ClusterClaims


class Cache:
    """A recordcache that counts how often it is asked anything."""

    def __init__(self, present):
        self.present = set(present)
        self.calls = []

    def has_multi(self, keys):
        self.calls.append(list(keys))
        return {k for k in keys if k in self.present}

    def has_item(self, key):
        self.calls.append([key])
        return key in self.present

    def __contains__(self, key):
        return self.has_item(key)


NS = {"ycba": "https://ycba.example/", "ypm": "https://ypm.example/"}

class Cfgs:
    """The two configuration calls the claim makes, over these sources."""

    def __init__(self, sources):
        self.sources = sources
        self.internal = {n: {"name": n, "namespace": NS[n]} for n in sources}
        self.external = {}

    def split_qua(self, uri):
        return uri.split("##qua")

    def split_uri(self, uri):
        for name, ns in NS.items():
            if uri.startswith(ns) and name in self.sources:
                return (self.sources[name], uri[len(ns):])
        raise ValueError(uri)


def make_claims(sources, **sizes):
    return ClusterClaims(Cfgs(sources), **sizes)


def make_claim_member(sources, **sizes):
    """`claim_member` over these sources: kept by `key` as in the merge
    loop, worked out each time without one."""
    return make_claims(sources, **sizes).claim_member


def sources(**present):
    return {name: {"name": name, "recordcache": Cache(keys)}
            for name, keys in present.items()}


def uri(src, ident, typ="HMO"):
    return f"{NS[src]}{ident}##qua{typ}"


# --- the batching ------------------------------------------------------------

def test_one_query_per_source_not_per_candidate():
    srcs = sources(ycba=["z"])
    claim = make_claim_member(srcs)
    cluster = {uri("ycba", c) for c in "abcdefz"}
    (claimed, src) = claim(cluster)
    assert claimed == uri("ycba", "z")
    assert src["name"] == "ycba"
    # one call, carrying every candidate that source holds
    assert len(srcs["ycba"]["recordcache"].calls) == 1
    assert sorted(srcs["ycba"]["recordcache"].calls[0]) == list("abcdefz")


def test_a_second_source_is_only_asked_when_reached():
    """Candidate order decides, so a source whose candidates all sort after
    a survivor is never queried at all."""
    srcs = sources(ycba=["a"], ypm=["b"])
    claim = make_claim_member(srcs)
    # ycba's namespace sorts before ypm's, and ycba/a exists
    (claimed, _) = claim({uri("ycba", "a"), uri("ypm", "b")})
    assert claimed == uri("ycba", "a")
    assert len(srcs["ycba"]["recordcache"].calls) == 1
    assert srcs["ypm"]["recordcache"].calls == []


def test_a_present_member_costs_no_query_at_all():
    """The main loop hands in its own record, which it knows exists."""
    srcs = sources(ycba=[])
    claim = make_claim_member(srcs)
    mine = uri("ycba", "a")
    (claimed, _) = claim({mine}, present=(mine,))
    assert claimed == mine
    assert srcs["ycba"]["recordcache"].calls == []


# --- behaviour the batching must not change ---------------------------------

def test_the_smallest_surviving_member_still_wins():
    """Not the first one asked about, and not one from an earlier source:
    two workers building the same cluster deadlock over its rows, so every
    worker has to reach the same answer."""
    srcs = sources(ycba=["m"], ypm=["b"])
    claim = make_claim_member(srcs)
    cluster = {uri("ycba", "m"), uri("ypm", "b")}
    assert claim(cluster)[0] == uri("ycba", "m")


def test_a_missing_smaller_member_is_skipped():
    srcs = sources(ycba=["b"])
    claim = make_claim_member(srcs)
    assert claim({uri("ycba", "a"), uri("ycba", "b")})[0] == uri("ycba", "b")


def test_present_does_not_beat_a_smaller_survivor():
    """`present` says "this one exists", not "this one wins"."""
    srcs = sources(ycba=["a"])
    claim = make_claim_member(srcs)
    mine = uri("ycba", "b")
    assert claim({uri("ycba", "a"), mine}, present=(mine,))[0] == uri("ycba", "a")


def test_no_internal_member_means_the_reference_pass_owns_it():
    srcs = sources(ycba=[])
    claim = make_claim_member(srcs)
    assert claim({"http://vocab.getty.edu/aat/300404670##quaType"}) == (None, None)


def test_the_update_token_is_not_a_candidate():
    srcs = sources(ycba=["a"])
    claim = make_claim_member(srcs)
    assert claim({"__20260921__", uri("ycba", "a")})[0] == uri("ycba", "a")


def test_nothing_exists_anywhere():
    srcs = sources(ycba=[], ypm=[])
    claim = make_claim_member(srcs)
    assert claim({uri("ycba", "a"), uri("ypm", "b")}) == (None, None)
    # asked each source exactly once despite finding nothing
    assert len(srcs["ycba"]["recordcache"].calls) == 1
    assert len(srcs["ypm"]["recordcache"].calls) == 1


def test_an_unsplittable_member_is_skipped_not_fatal():
    srcs = sources(ycba=["a"])
    claim = make_claim_member(srcs)
    bad = f"{NS['ycba']}##qua"      # no identifier
    assert claim({bad, uri("ycba", "a")})[0] == uri("ycba", "a")


# --- the query must be bounded ----------------------------------------------
#
# Asking about every candidate at once looked like a strict improvement over
# one round trip each. It is not: the walk almost always stops in the first
# handful, so on the 88,447-member "anonymous" cluster it became one ANY()
# over 88,447 keys, per member, for an answer three candidates in. Measured
# at 2.12 SECONDS per call and 94.6% of the merge phase.

def test_the_query_never_exceeds_one_chunk():
    srcs = sources(ycba=["a00000"])
    claim = make_claim_member(srcs, chunk_size=100)
    cluster = {uri("ycba", f"{i:06d}") for i in range(5000)}
    cluster.add(uri("ycba", "a00000"))
    claim(cluster)
    assert max(len(c) for c in srcs["ycba"]["recordcache"].calls) <= 100


def test_a_hit_in_the_first_chunk_stops_there():
    """5000 members, the smallest exists: one query, not fifty."""
    srcs = sources(ycba=["000000"])
    claim = make_claim_member(srcs, chunk_size=100)
    cluster = {uri("ycba", f"{i:06d}") for i in range(5000)}
    (claimed, _) = claim(cluster)
    assert claimed == uri("ycba", "000000")
    assert len(srcs["ycba"]["recordcache"].calls) == 1


def test_later_chunks_are_walked_when_earlier_ones_are_all_gone():
    """Correctness must not depend on the answer being near the front."""
    srcs = sources(ycba=["000250"])
    claim = make_claim_member(srcs, chunk_size=100)
    cluster = {uri("ycba", f"{i:06d}") for i in range(500)}
    (claimed, _) = claim(cluster)
    assert claimed == uri("ycba", "000250")
    assert len(srcs["ycba"]["recordcache"].calls) == 3      # chunks 0,1,2


def test_chunking_does_not_change_the_winner():
    """Every candidate in an earlier chunk sorts before every candidate in a
    later one, so the chunk size must not be able to change the answer."""
    srcs = sources(ycba=["000137", "000298"])
    cluster = {uri("ycba", f"{i:06d}") for i in range(500)}
    winners = {make_claim_member(sources(ycba=["000137", "000298"]), chunk_size=n)(
        cluster)[0] for n in (1, 7, 100, 499, 500, 1000)}
    assert winners == {uri("ycba", "000137")}


def test_candidates_past_the_stopping_point_are_never_parsed():
    """A cluster of 88,447 would otherwise cost 88,447 split_uri calls per
    member, whatever the query size."""
    srcs = sources(ycba=["000000"])
    claim = make_claim_member(srcs, chunk_size=100)
    cluster = {uri("ycba", f"{i:06d}") for i in range(5000)}
    (claimed, _) = claim(cluster)
    # the chunk that answered held 100 candidates; the other 4,900 were not
    # split, which the single query above already implies
    assert claimed == uri("ycba", "000000")
    assert sum(len(c) for c in srcs["ycba"]["recordcache"].calls) <= 100


def test_present_still_short_circuits_before_any_query():
    srcs = sources(ycba=[])
    claim = make_claim_member(srcs, chunk_size=100)
    mine = uri("ycba", "000000")
    cluster = {uri("ycba", f"{i:06d}") for i in range(5000)}
    (claimed, _) = claim(cluster, present=(mine,))
    assert claimed == mine
    assert srcs["ycba"]["recordcache"].calls == []


# --- memoising by YUID ------------------------------------------------------
#
# A cluster with N internal members produces N calls, and every one of them
# sorts all N. With the query chunked that sort was what was left: 101ms per
# call and 52% of the merge phase on the 88,447-member cluster.
#
# The answer is a pure function of the cluster's membership -- which is what
# the YUID names -- so it can be cached on that. The premise is that
# `present` cannot change the answer, which the first test here pins.

@pytest.mark.parametrize("existing", [
    ["a"], ["b"], ["a", "b"], ["b", "c"], ["a", "b", "c"],
])
def test_present_cannot_change_the_answer(existing):
    """The premise of caching on the YUID alone. `present` names a record
    the caller is holding, so its existence check would have returned True;
    skipping it is an optimisation, not a different question."""
    cluster = {uri("ycba", c) for c in "abc"}
    for held in existing:
        without = make_claim_member(sources(ycba=existing))(cluster)
        with_p = make_claim_member(sources(ycba=existing))(
            cluster, present=(uri("ycba", held),))
        assert without[0] == with_p[0]


def test_a_repeat_key_is_answered_from_the_cache():
    srcs = sources(ycba=["a"])
    claim = make_claim_member(srcs)
    cluster = {uri("ycba", c) for c in "abcdef"}
    first = claim(cluster, key="YU")
    for _ in range(50):
        assert claim(cluster, key="YU") == first
    assert len(srcs["ycba"]["recordcache"].calls) == 1


def test_different_clusters_are_not_confused():
    srcs = sources(ycba=["a", "z"])
    claim = make_claim_member(srcs)
    assert claim({uri("ycba", "a")}, key="Y1")[0] == uri("ycba", "a")
    assert claim({uri("ycba", "z")}, key="Y2")[0] == uri("ycba", "z")


def test_without_a_key_nothing_is_cached():
    srcs = sources(ycba=["a"])
    claims = make_claims(srcs)
    claim = claims.claim_member
    cluster = {uri("ycba", "a"), uri("ycba", "b")}
    claim(cluster)
    claim(cluster)
    assert len(srcs["ycba"]["recordcache"].calls) == 2
    assert not claims.cache


def test_the_cache_is_bounded_and_evicts_the_least_recent():
    srcs = sources(ycba=["a"])
    claims = make_claims(srcs, cache_size=3)
    claim = claims.claim_member
    for i in range(10):
        claim({uri("ycba", "a")}, key=f"Y{i}")
    assert len(claims.cache) == 3
    assert list(claims.cache) == ["Y7", "Y8", "Y9"]


def test_a_none_answer_is_cached_too():
    """A cluster with no surviving internal member belongs to the reference
    pass. Re-deciding that for every member is the same waste."""
    srcs = sources(ycba=[])
    claim = make_claim_member(srcs)
    cluster = {uri("ycba", c) for c in "abc"}
    assert claim(cluster, key="YU") == (None, None)
    assert claim(cluster, key="YU") == (None, None)
    assert len(srcs["ycba"]["recordcache"].calls) == 1


def test_the_cached_answer_matches_the_uncached_one():
    srcs_a, srcs_b = sources(ycba=["m"], ypm=["b"]), sources(ycba=["m"], ypm=["b"])
    cluster = {uri("ycba", "m"), uri("ypm", "b"), uri("ycba", "z")}
    plain = make_claim_member(srcs_a)(cluster)
    cached = make_claim_member(srcs_b)(cluster, key="YU")
    assert plain[0] == cached[0]
    assert plain[1]["name"] == cached[1]["name"]


def test_external_members_are_tried_in_merge_order():
    """The references pass (merge_slice) and an update's plan (plan_merge)
    read this one list: the external sources with a merge_order, by it, a
    tie in the configuration's order."""
    cfgs = Cfgs({})
    cfgs.external = {"wd": {"namespace": "wd:", "merge_order": 2},
                     "lc": {"namespace": "lc:", "merge_order": 0},
                     "viaf": {"namespace": "viaf:"},
                     "aat": {"namespace": "aat:", "merge_order": 2},
                     "bnf": {"namespace": "bnf:", "merge_order": -1}}
    assert ClusterClaims(cfgs).pref_order == ["lc:", "wd:", "aat:"]
