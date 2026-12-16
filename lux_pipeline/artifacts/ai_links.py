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
``confidence`` is below it; a value with no ``confidence`` is kept. The same
relation to the same record twice for one subject gives one pair.
"""

from .ai import AiProcessor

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
            "confidence": {"type": "number"},
        },
    }

    def combine(self, subject, values):
        """Its values at or above ``minConfidence``, each relation to each
        other record once (the first chai made)."""
        floor = self.option("minConfidence")
        seen = set()
        out = []
        for v in values:
            value = v.get("value") or {}
            confidence = value.get("confidence")
            if floor is not None and confidence is not None and confidence < floor:
                continue
            key = (value.get("relation"), value.get("other"))
            if key in seen:
                continue
            seen.add(key)
            out.append(v)
        return out

    def pairs(self, store):
        for subject, values in self.items(store):
            for v in values:
                value = v["value"]
                which = RELATIONS.get(value.get("relation"))
                if which and value.get("other"):
                    yield (which, subject, value["other"], self.origin(v))

    @classmethod
    def record_problems(cls, record):
        floor = record.get("minConfidence")
        if floor is not None and (isinstance(floor, bool) or not isinstance(floor, (int, float))):
            return [f"minConfidence {floor!r}: a number"]
        return []
