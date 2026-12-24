"""The reference graph: which merged records reference which, in QLever.

``lux export --type refs`` writes, for every merged record, its type, the
merged records it references, its cluster's members and whether one of
them is internal, as N-Triples (``export_merged_recordcache_refs[_<n>].nt.gz``
in ``nt_dir``), with predicates in ``https://lux.collections.yale.edu/ns/``
(`NS`): ``recordType``, ``refs``, ``member``, ``internal``. This module is
the store those triples are loaded into and the questions an incremental
update asks of it (docs/refgraph.md): what a record references, what
references it, and whether it is still reachable from an internal record
within ``max_distance`` (the orphan rule).

The store is a QLever index (`storage/qlever/base.QleverStorage`), built by
``lux refgraph build`` and served by ``lux refgraph start``. It is a build
intermediate, like the idmap snapshot, not an artifact. Settings are the
machine's: ``LUX_REFGRAPH_DIR`` (``refgraph_dir``, default
``<indexes_dir>/refgraph``) and ``LUX_REFGRAPH_URL`` (``refgraph_url``,
default ``http://localhost:7019``; the Qleverfile's port is its port).
Nothing here opens the idmap or a Postgres cache.
"""

import os
import re

from lux_pipeline.storage.qlever.base import QleverError, QleverStorage, iri

NS = "https://lux.collections.yale.edu/ns/"
PREFIX = f"PREFIX lux: <{NS}>\n"
P_TYPE, P_REFS, P_MEMBER, P_INTERNAL = (f"{NS}{p}" for p in
                                        ("recordType", "refs", "member", "internal"))

# the refs files `lux export --type refs` writes in nt_dir (gzipped unless
# --no-gz; `_<n>` with several workers)
REFS_FILE = re.compile(r"^export_merged_recordcache_refs(?:_\d+)?\.nt(?:\.gz)?$")

DEFAULT_URL = "http://localhost:7019"


def reach_pattern(node, max_distance, start=1):
    """The graph pattern "an internal record reaches `node` (an IRI or a
    variable) in `start`..`max_distance` ``refs`` edges": one explicit
    chain a distance, joined by UNION, each written from `node` outwards
    (``?h0 lux:refs <node> . ?h1 lux:refs ?h0 . ?h1 lux:internal true``).

    Not a property path: on the 900M-triple graph QLever 0.7 evaluates
    ``?r lux:refs{1,3} <node>`` (either way round, however the patterns
    are ordered) in 9 s, a fixed cost the size of the ``refs`` predicate,
    where this union takes ~60 ms (docs/incremental.md, "Spike results")."""
    terms = []
    for d in range(start, int(max_distance) + 1):
        hops = [f"?h{i}" for i in range(d)]
        chain = [f"{hops[0]} lux:refs {node}"]
        chain += [f"{hops[i]} lux:refs {hops[i - 1]}" for i in range(1, d)]
        chain.append(f"{hops[-1]} lux:internal true")
        terms.append("{ " + " . ".join(chain) + " }")
    return " UNION ".join(terms)


class ReferenceGraph(QleverStorage):
    """The reference graph of the merged records (see the module's
    docstring). Records are named by their URIs (the YUID URIs the merged
    records have as ``id``)."""

    name = "reference graph"
    command = "lux refgraph"
    dataset = "lux_refgraph"
    input_pattern = REFS_FILE
    input_name = "refs files"
    input_command = "lux export --type refs"
    docs = "docs/refgraph.md"
    prefix = PREFIX
    # an error: `lux update` refuses a graph built before the last export,
    # whose answers are about the build before
    STALE = "error"

    def __init__(self, cfgs):
        self.configs = cfgs
        super().__init__(
            getattr(cfgs, "refgraph_dir", None) or
            os.path.join(getattr(cfgs, "indexes_dir", None) or cfgs.data_dir, "refgraph"),
            getattr(cfgs, "refgraph_url", None) or DEFAULT_URL,
            getattr(cfgs, "nt_dir", None) or getattr(cfgs, "exports_dir", None))

    # --- reading ------------------------------------------------------------------

    def outbound(self, yuid):
        """The records `yuid` references."""
        return [r["o"] for r in self.select(f"SELECT ?o WHERE {{ {iri(yuid)} lux:refs ?o }}")]

    def inbound(self, yuid, limit=None):
        """The records referencing `yuid` (at most `limit`)."""
        q = f"SELECT ?s WHERE {{ ?s lux:refs {iri(yuid)} }}"
        if limit is not None:
            q += f" LIMIT {int(limit)}"
        return [r["s"] for r in self.select(q)]

    def members(self, yuid):
        """The source URIs of `yuid`'s cluster."""
        return [r["m"] for r in self.select(f"SELECT ?m WHERE {{ {iri(yuid)} lux:member ?m }}")]

    def record_type(self, yuid):
        """`yuid`'s class (``"Person"``), or None."""
        rows = self.select(f"SELECT ?t WHERE {{ {iri(yuid)} lux:recordType ?t }} LIMIT 1")
        return rows[0]["t"] if rows else None

    def is_internal(self, yuid):
        """True when a member of `yuid`'s cluster is an internal record."""
        return self.ask(f"ASK {{ {iri(yuid)} lux:internal true }}")

    def exists(self, yuid):
        """True when the graph has any triple about `yuid`."""
        return self.ask(f"ASK {{ {iri(yuid)} ?p ?o }}")

    def record(self, yuid):
        """``{"type", "internal", "refs", "members"}`` for `yuid` in one
        query, or None when the graph has nothing about it."""
        rows = self.select(f"SELECT ?p ?o WHERE {{ {iri(yuid)} ?p ?o }}")
        if not rows:
            return None
        rec = {"type": None, "internal": False, "refs": [], "members": []}
        for row in rows:
            p, o = row.get("p"), row.get("o")
            if p == P_TYPE:
                rec["type"] = o
            elif p == P_INTERNAL:
                rec["internal"] = o in ("true", "1")
            elif p == P_REFS:
                rec["refs"].append(o)
            elif p == P_MEMBER:
                rec["members"].append(o)
        return rec

    def reachable(self, yuid, max_distance=None):
        """The orphan rule: True when `yuid` is internal itself or an
        internal record reaches it through at most `max_distance`
        (default ``max_distance`` of the configuration) ``refs`` edges.
        Not a count of inbound references: two records referencing only
        each other are not reachable. A direct check first (most records
        kept are referenced by an internal one, and a record with millions
        of referrers always is), the longer chains (`reach_pattern`) only
        when it fails."""
        if max_distance is None:
            max_distance = getattr(self.configs, "max_distance", None)
            if max_distance is None:
                raise QleverError("no max_distance in the configuration to reach within")
        max_distance = int(max_distance)
        node = iri(yuid)
        if max_distance < 1:
            return self.is_internal(yuid)
        if self.ask(f"ASK {{ {{ {node} lux:internal true }} UNION {reach_pattern(node, 1)} }}"):
            return True
        if max_distance == 1:
            return False
        return self.ask(f"ASK {{ {reach_pattern(node, max_distance, start=2)} }}")

    def reachable_many(self, yuids, max_distance=None):
        """``{yuid: reachable}`` for each of `yuids`, one query a record.
        Not batched: with the candidates in a VALUES clause QLever 0.7
        evaluates the chains over the whole ``refs`` predicate first (a
        batch of 100 ran for minutes on the full graph), where one
        record's query takes ~60 ms."""
        return {y: self.reachable(y, max_distance) for y in yuids}
