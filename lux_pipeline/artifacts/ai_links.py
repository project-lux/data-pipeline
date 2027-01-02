"""The ``links`` processor (docs/ai-artifacts.md, "Processors"): same-as
and different-from links between records predicted by AI, as members of the
``pairs`` store.

A value (task ``links``, version 1) names the other record and the relation
of the subject to it, and may say how sure it is::

    {"relation": "sameAs", "other": "http://www.wikidata.org/entity/Q1340012",
     "confidence": 0.88}

Other keys (the two records' labels, kept for review) are allowed and
ignored. `Links` gives each value as a pair of the pairs store (``equivs``
for ``sameAs``, ``diffs`` for ``differentFrom``), its origin the artifact
and the chai id, so ``lux show`` says which result made a pair. The pairs
store checks both URIs and makes them canonical, and a curator's
different-from beats an AI same-as there as for any member.

The record's optional ``minConfidence`` leaves out a value whose
``confidence`` is below it; a value with no ``confidence`` is kept. Both
are shares, 0 to 1: a value's outside that is left out as ``schema``. The
same relation to the same record twice for one subject gives one pair.

A ``sameAs`` whose ``other`` is not a canonical URI of a configured source
(`value_problem`) is left out when it is pulled, counted as
``other_not_a_record`` (no configured source's namespace, though
``canonicalize`` keeps an ``other_external_matches`` URI; or a LUX URI) or
``other_not_canonical``: it would merge two records, so a malformed one is
not made canonical on the way.
"""

from .ai import AiProcessor, at_confidence, min_confidence_problems

RELATIONS = {"sameAs": "equivs", "differentFrom": "diffs"}


class Links(AiProcessor):
    """``{"processorClass": "lux_pipeline.artifacts.ai_links.Links"}``, with
    optionally ``minConfidence``."""

    optional_keys = {"minConfidence": None}
    value_schema = {
        "type": "object",
        "required": ["relation", "other"],
        "properties": {
            "relation": {"enum": sorted(RELATIONS)},
            "other": {"type": "string", "pattern": "^https?://"},
            # a share: one on another scale (0-100) is left out as schema
            "confidence": {"type": "number", "minimum": 0, "maximum": 1},
        },
    }

    def combine(self, subject, values):
        """Its values at or above ``minConfidence``, each relation to each
        other record once (the first chai made)."""
        seen = set()
        out = []
        for v in at_confidence(values, self.option("minConfidence")):
            value = v.get("value") or {}
            key = (value.get("relation"), value.get("other"))
            if key in seen:
                continue
            seen.add(key)
            out.append(v)
        return out

    def value_problem(self, value):
        """A ``sameAs`` names a canonical record of a configured source as
        ``other``: ``(reason, why)`` otherwise."""
        if not isinstance(value, dict):
            # a record's own valueSchema may allow it; a link is an object
            return ("schema", f"{type(value).__name__}, not an object")
        if value.get("relation") != "sameAs":
            return None
        other = value.get("other")
        if not isinstance(other, str):
            return ("other_not_a_record", f"{other!r} is not a URI")
        internal = getattr(self.configs, "internal_uri", None)
        if internal and other.startswith(internal):
            return ("other_not_a_record", f"{other} is a LUX URI, not a source record's")
        # a source, not canonicalize's None: that keeps a URI with any
        # other_external_matches fragment in it (orcid.org, viaf.org/viaf/)
        if self.configs.split_uri(self.configs.rewrite_uri(other)) is None:
            return ("other_not_a_record", f"{other} is in no configured source's namespace")
        canon = self.configs.canonicalize(other)
        if canon != other:
            return ("other_not_canonical", f"{other} is not canonical: {canon}")
        return None

    def pairs(self, store):
        for subject, values in self.items(store):
            for v in values:
                value = v["value"]
                which = RELATIONS.get(value.get("relation"))
                if which and value.get("other"):
                    yield (which, subject, value["other"], self.origin(v))

    @classmethod
    def record_problems(cls, record):
        return min_confidence_problems(record)
