"""The ``pairs`` store (docs/artifacts.md, "Pairs"): compiled and read.

`Pairs` compiles its members' same-as and different-from pairs of
canonical URIs, each URI to its partners in ``equivs`` and ``diffs`` and
each pair's origins in ``origins``; `PairsStore` reads it. Its readers:

* the merged source's reconciler (`GlobalReconciler.reconcile`): a
  record's id and equivalents' partners, ``uri`` (same as) or ``diffs``;
* every mapper's `trash_different_from`, through that reconciler;
* identify (`IdentityResolver.load_diff_pairs`): every different-from pair.

`pairs_store` opens it once per process. With no ``pairs`` record (an
installation not caught up), they read the merged source's old
``global_equivs`` / ``global_diffs`` indexes as they are, with a warning
once per process; nothing writes those any more.
"""

import datetime
import logging

from ..base import ArtifactError
from .base import CompiledStore, StoreReader, opened_store, where, write_store

logger = logging.getLogger("lux_pipeline")

# a member's `pairs` say ``equivs`` (same as) or ``diffs`` (different from)
PAIR_KINDS = ("equivs", "diffs")
# the relation each is, as a curator says it (a PairFile record's ``relation``)
RELATIONS = {"sameAs": "equivs", "differentFrom": "diffs"}
KIND_NAMES = {v: k for k, v in RELATIONS.items()}
# bad pairs logged one by one; the rest are counted
LOGGED_BAD = 20


def pair_key(which, a, b):
    """The ``origins`` key of a pair: ``<which>\\t<a>\\t<b>``, the two URIs in
    order, so either way round finds it."""
    a, b = sorted((a, b))
    return f"{which}\t{a}\t{b}"


def uri_problem(uri, internal):
    """Why `uri` cannot be one side of a pair before it is made canonical,
    or None."""
    if not isinstance(uri, str) or not uri.strip():
        return f"{uri!r} is not a URI"
    if not uri.startswith("http"):
        return f"{uri!r} is not an http(s) URI"
    if internal and uri.startswith(internal):
        return f"{uri} is a LUX URI: pairs join or separate the sources' records"
    return None


class Pairs(CompiledStore):
    """``{"files": ["pairs.lmdb"], "artifacts": [members]}``: every
    member's same-as and different-from pairs (docs/artifacts.md, "Pairs"),
    as the merged source's reconciler, identify and every mapper's
    `trash_different_from` read them. Databases:

    * ``equivs``, ``diffs``: canonical URI -> the canonical URIs it is the
      same as, or different from, in the order first given (both ways);
    * ``origins``: `pair_key` -> ``[{"artifact": member, ...}]``, where the
      pair came from (a sheet's row, a file's line), each member once per
      place.

    Checked here. A bad pair (not two URIs, a LUX URI, a URI the
    configuration cannot make canonical) is left out, logged (the first
    `LOGGED_BAD` one by one) and listed in the generator's `left_out`; the
    store is made with the rest. A pair whose two URIs are the same record
    once canonical says nothing and is counted. A pair both same-as and
    different-from is a warning: both are kept, and different-from wins
    (`trash_different_from` removes the equivalent, identify refuses the
    assertion). Only when there were pairs and none was good is nothing
    made; a member giving something that is not ``(which, a, b[, origin])``
    is an `ArtifactError`."""

    compiles = "pairs"
    db_name = b"equivs"
    other_dbs = (b"diffs", b"origins")

    def check(self, member, item):
        """``(which, a, b, origin)`` from a member's item, its URIs not yet
        canonical; an item of the wrong shape is an `ArtifactError`."""
        if not isinstance(item, (tuple, list)) or len(item) not in (3, 4):
            raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not "
                                f"(which, a, b[, origin])")
        which, a, b = item[:3]
        origin = item[3] if len(item) == 4 else None
        if which not in PAIR_KINDS:
            raise ArtifactError(f"{self.name}: member {member} gave {which!r}, not "
                                f"{' or '.join(PAIR_KINDS)}")
        if origin is not None and not isinstance(origin, dict):
            raise ArtifactError(f"{self.name}: member {member} gave the origin {origin!r}, "
                                f"not a dict")
        a = a.strip() if isinstance(a, str) else a
        b = b.strip() if isinstance(b, str) else b
        return which, a, b, {"artifact": member, **(origin or {})}

    def compile(self):
        """``(partners, origins, counts)``: ``{which: {uri: [uri, ...]}}``,
        ``{pair_key: [origin, ...]}``."""
        canon = self.configs.canonicalize
        internal = getattr(self.configs, "internal_uri", None) or None
        partners = {w: {} for w in PAIR_KINDS}
        origins = {}
        counts = {m: {"equivs": 0, "diffs": 0, "bad": 0, "itself": 0} for m in self.members}
        self.left_out = []
        first_bad = None
        given = 0
        for member, item in self.member_items():
            which, a, b, origin = self.check(member, item)
            c = counts[member]
            given += 1
            problem = uri_problem(a, internal) or uri_problem(b, internal)
            if problem is None:
                ca, cb = canon(a), canon(b)
                if ca is None or cb is None:
                    problem = f"{a if ca is None else b} cannot be made canonical"
            if problem:
                here = where(origin)
                first_bad = first_bad or (here, problem)
                c["bad"] += 1
                if c["bad"] <= LOGGED_BAD:
                    logger.error(f"{self.name}: {here} left out: {problem}")
                self.left_out.append({"origin": here, "problem": problem})
                continue
            if ca == cb:
                c["itself"] += 1
                continue
            key = pair_key(which, ca, cb)
            have = origins.get(key)
            if have is None:
                # a new pair: neither URI has the other as a partner yet
                origins[key] = [origin]
                for x, y in ((ca, cb), (cb, ca)):
                    partners[which].setdefault(x, []).append(y)
            elif origin not in have:
                have.append(origin)
            c[which] += 1
        stored = len(origins)
        bad = sum(c["bad"] for c in counts.values())
        if bad and not stored:
            raise ArtifactError(f"{self.name}: no good pair; {bad:,} bad, the first "
                                f"{first_bad[0]}: {first_bad[1]}")
        if bad:
            logger.warning(f"{self.name}: {bad:,} bad pairs left out, made with the other "
                           f"{stored:,}; correct them in the member"
                           + (f" (the first {LOGGED_BAD} of each member logged)"
                              if bad > LOGGED_BAD else ""))
        both = [k for k in origins if k.startswith("equivs\t")
                and pair_key("diffs", *k.split("\t")[1:]) in origins]
        for k in both[:LOGGED_BAD]:
            _, a, b = k.split("\t")
            logger.warning(f"{self.name}: {a} and {b} are both the same and different "
                           f"({', '.join(where(o) for o in origins[k])}; "
                           f"{', '.join(where(o) for o in origins[pair_key('diffs', a, b)])}): "
                           f"different-from wins")
        if len(both) > LOGGED_BAD:
            logger.warning(f"{self.name}: {len(both):,} pairs both the same and different in all")
        return partners, origins, {"members": counts, "pairs": stored,
                                   "equivs": sum(1 for k in origins if k.startswith("equivs\t")),
                                   "diffs": sum(1 for k in origins if k.startswith("diffs\t")),
                                   "both": len(both), "given": given,
                                   "left out": len(self.left_out)}

    def generate(self, out_dir):
        rel = self.one_file()
        partners, origins, counts = self.compile()
        meta = {"store": self.name, "kind": "pairs",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, partners["equivs"], meta,
                              more={b"diffs": partners["diffs"], b"origins": origins})
        too_long = sum(d["too long"] for d in written["databases"].values())
        logger.info(f"{self.name}: {counts['equivs']:,} same-as and {counts['diffs']:,} "
                    f"different-from pairs; "
                    + "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                                for m, c in counts["members"].items())
                    + (f"; {too_long:,} keys too long for LMDB left out" if too_long else ""))
        return {rel: counts["pairs"]}


class PairsStore(StoreReader):
    """The pairs store's file (`Pairs`), read: a URI's partners in
    ``equivs`` or ``diffs``, and a pair's origins."""

    db_name = Pairs.db_name
    other_dbs = Pairs.other_dbs

    def partners(self, which, uris):
        """``{uri: [partner, ...]}`` in `which` (``equivs`` / ``diffs``)
        for those of `uris` that have any, in one transaction."""
        return self.get_many_from(which.encode("ascii"), uris)

    def origins(self, which, a, b):
        """Where the pair came from: ``[{"artifact", ...}]``, ``[]`` for a
        pair the store does not have."""
        return self.get_from(b"origins", pair_key(which, a, b)) or []

    def items(self, which):
        """Every ``(uri, [partner, ...])`` in `which`, in URI order."""
        return self.items_from(which.encode("ascii"))


# --- applied as a record is mapped --------------------------------------------------------------

STORE = "pairs"
STORE_FILE = "pairs.lmdb"

# {(pid, path): (mtime, PairsStore)}: one reader per process and file
_stores = {}


def has_store(configs):
    """Whether the configuration has the ``pairs`` record."""
    return STORE in (getattr(configs, "artifacts", None) or {})


def pairs_store(configs):
    """The pairs store `configs` has made, opened on first use in this
    process, or None: no ``pairs`` record (a warning once per process: the
    old indexes are read instead), not made (`Config.artifact_path` warns),
    or a configuration with no artifacts (a test's stub)."""
    return opened_store(configs, STORE, STORE_FILE, PairsStore, _stores,
                        f"no {STORE} artifact in the configuration: the merged source's "
                        f"global_equivs / global_diffs indexes are read as they are, and nothing "
                        f"updates them (docs/artifacts.md, Pairs)")


def pairs_for(store, uris):
    """``[{"relation", "uri", "partner", "origin": [...]}]``: every pair of
    `uris` (canonical) in the store, same-as first, each with where it came
    from."""
    out = []
    for which in ("equivs", "diffs"):
        for uri, partners in store.partners(which, uris).items():
            for p in partners:
                out.append({"relation": KIND_NAMES[which], "uri": uri, "partner": p,
                            "origin": store.origins(which, uri, p)})
    return out


def origin_text(configs, which, a, b):
    """Where the pair `a`, `b` in `which` came from, as text
    (``google_sheets row 12; wikidata_differents line 4``); None without a
    store or with no origin recorded. Never raises: for a log line."""
    try:
        store = pairs_store(configs)
        if store is None:
            return None
        return "; ".join(where(o) for o in store.origins(which, a, b)) or None
    except Exception:
        return None


def describe(pair):
    """A pair as one line: what it says and where it came from."""
    origins = ", ".join(where(o) for o in pair.get("origin") or []) or "origin not recorded"
    return f"{pair['relation']} {pair['partner']} ({origins})"
