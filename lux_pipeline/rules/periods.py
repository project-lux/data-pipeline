"""Rules about periods (docs/artifacts.md, "Record rules").

`PeriodComponents`: an LCSH heading such as ``France--History--1789-1799``
lists its components; those with an LC URI the LCSH mapper maps as
references, and a period, a blank node with only a label, as a placeholder:
``{"type": "Period", "_label": "1789-1799"}`` with no ``id`` in the
heading's ``created_by.influenced_by``. The rule's table, ``periods_by_name``
(a period's label, lower-cased -> the period's URI), gives each placeholder
its ``id``. A heading keeps its components only when every one has an
``id``: one the table does not know drops the heading's ``created_by``
(the LCSH mapper's all-or-nothing, now the rule's). Without the rule, or
without its table, no placeholder is filled, and the LCSH mapper drops
``created_by`` itself after `post_mapping` (`drop_unresolved`), so a
placeholder never leaves the mapper.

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
    """Drop the record's ``created_by`` when a component period has no
    ``id``: the heading keeps its components only when every one resolves.
    Returns how many were unresolved (0: nothing changed)."""
    left = len(placeholders(data))
    if left:
        del data["created_by"]
    return left


class PeriodComponents(Rule):
    """A heading's component periods get their ``id`` from the table, by
    label; any it does not know drops the heading's components (module
    docstring). Its one mode is ``replace``."""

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
        if drop_unresolved(data):
            return f"created_by dropped: {len(refs) - filled} of {len(refs)} periods unknown"
        return f"{filled} periods" if filled else None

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
