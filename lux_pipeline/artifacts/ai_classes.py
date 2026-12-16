"""The ``class_override`` processor (docs/ai-artifacts.md, "Processors"):
a record's class corrected by AI, as a member of the ``entity_judgments``
store.

A value (task ``class_override``, version 1) names the class the record
should be, the class the model saw it as, and may say how sure it is::

    {"class": "Place", "was": "Type", "confidence": 0.94}

`ClassOverride` gives each subject's value as an entity judgment
``{"type": class, "replaces": was}``, its origin the artifact and the chai
id. Because the judgment ``replaces`` the class the model saw, it changes
the record (and every reference to it) only while the record is still
that class: a record the source has retyped since is left alone. Both
classes are ones LUX keeps records in (`RECORD_CLASSES`), checked as the
values are pulled, so a value naming any other is left out (``schema``)
and never reaches the store.

A subject with several current values takes the newest (the last chai
made) at or above the record's optional ``minConfidence``; a value with
no ``confidence`` is kept; one whose class is the class it was gives
nothing.
"""

from .ai import AiProcessor, at_confidence, min_confidence_problems

# the classes of LUX's records (the MarkLogic and QLever exports' classes)
RECORD_CLASSES = ("Activity", "Currency", "DigitalObject", "Event", "Group", "HumanMadeObject",
                  "Language", "LinguisticObject", "Material", "MeasurementUnit", "Period",
                  "Person", "Place", "Set", "Type", "VisualItem")


class ClassOverride(AiProcessor):
    """``{"processorClass": "lux_pipeline.artifacts.ai_classes.ClassOverride"}``,
    with optionally ``minConfidence``."""

    optional_keys = {"minConfidence": None}
    value_schema = {
        "type": "object",
        "required": ["class", "was"],
        "properties": {
            "class": {"enum": list(RECORD_CLASSES)},
            "was": {"enum": list(RECORD_CLASSES)},
            "confidence": {"type": "number"},
        },
    }

    def combine(self, subject, values):
        """The newest value at or above ``minConfidence``, unless it keeps
        the class the record was."""
        values = at_confidence(values, self.option("minConfidence"))
        if not values:
            return []
        newest = values[-1]
        value = newest.get("value") or {}
        if value.get("class") == value.get("was"):
            return []
        return [newest]

    def judgments(self, store):
        for subject, values in self.items(store):
            for v in values:
                value = v["value"]
                yield subject, {"type": value["class"], "replaces": value["was"],
                                "origin": self.origin(v)}

    @classmethod
    def record_problems(cls, record):
        return min_confidence_problems(record)
