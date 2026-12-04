"""Rules about periods (docs/artifacts.md, "Record rules").

`PeriodComponents`: an LCSH heading such as ``France--History--1789-1799``
lists its components; those with an LC URI the LCSH mapper maps as
references, and a period, a blank node (``madsrdf:Temporal``) with only a
label, as a placeholder (other blank nodes, topic, place, genre and name
subdivisions, it leaves out: nothing to refer to):
``{"type": "Period", "_label": "1789-1799"}`` with no ``id`` in the
heading's ``created_by.influenced_by``. The rule's table, ``periods_by_name``
(a period's label, lower-cased -> the period's URI), gives each placeholder
its ``id``. A placeholder the table does not know is left out on its
own, and the heading keeps its other components; ``created_by`` goes
only when nothing is left in it (until 2026-12 one unknown period dropped
them all: the LCSH mapper's all-or-nothing). Without the rule, or without
its table, no placeholder is filled, and the LCSH mapper removes them
after `post_mapping` (`drop_unresolved`), so a placeholder never leaves
the mapper.

The table is the ``periods_by_name`` artifact, generated from the
library's and LCSH's datacaches (`lux_pipeline.artifacts.periods`); its
values are URIs (``yul:<uuid>``, the library's node, in the hand-made
file it replaced, is still read).
"""

from .base import Rule

# the library's node namespace: periods_by_name.json abbreviates it "yul:"
YUL_NODE = "https://linked-art.library.yale.edu/node/"
PREFIXES = {"yul:": YUL_NODE}


def period_key(label):
    """The table's key for a period's label: stripped and lower-cased."""
    return label.strip().lower() if isinstance(label, str) else ""


def placeholders(data):
    """The id-less Periods among the record's ``created_by.influenced_by``."""
    cre = data.get("created_by")
    if not isinstance(cre, dict):
        return []
    return [r for r in cre.get("influenced_by") or []
            if isinstance(r, dict) and r.get("type") == "Period" and not r.get("id")]


def drop_unresolved(data):
    """Remove the record's component periods with no ``id``, each on its
    own, and ``created_by`` when nothing is left in it. Returns how many
    were removed (0: nothing changed)."""
    left = placeholders(data)
    if not left:
        return 0
    cre = data["created_by"]
    cre["influenced_by"] = [r for r in cre["influenced_by"] if not any(r is p for p in left)]
    if not cre["influenced_by"]:
        del data["created_by"]
    return len(left)


class PeriodComponents(Rule):
    """A heading's component periods get their ``id`` from the table, by
    label; one it does not know is left out (module docstring). Its one
    mode is ``replace``."""

    value_kind = "uri"
    modes = ("replace",)

    def keys(self, data):
        return sorted({period_key(r.get("_label")) for r in placeholders(data)} - {""})

    def apply(self, data, found):
        refs = placeholders(data)
        filled = 0
        for ref in refs:
            uri = found.get(period_key(ref.get("_label")))
            if uri:
                ref["id"] = uri
                filled += 1
        unknown = drop_unresolved(data)
        said = [f"{filled} periods"] if filled else []
        if unknown:
            said.append(f"{unknown} unknown left out")
        return ", ".join(said) or None

    @classmethod
    def table_row(cls, key, value, configs):
        """A label (lower-cased) and its period's URI: ``yul:<uuid>`` is
        the library's node."""
        if isinstance(key, str):
            key = period_key(key)
        if isinstance(value, str):
            for short, ns in PREFIXES.items():
                if value.startswith(short):
                    value = ns + value[len(short):]
        return super().table_row(key, value, configs)
