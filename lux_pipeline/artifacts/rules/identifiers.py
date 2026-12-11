"""Rules keyed by a record's identifier (docs/artifacts.md, "Record rules").

`IdentifierLookup`: a record whose ``identified_by`` has an identifier
starting with the rule's ``prefix`` is looked up in the rule's table by
the identifier's last ``:``-separated part, and gets a reference, of class
``referenceType``, to each URI the table gives it, in ``property``
(default ``about``). The library's ``ils:yul:<number>`` identifiers and
YCBA's tables of the objects and exhibitions about each library record::

    {"name": "ils_ycba_objects", "type": "rule",
     "ruleClass": "lux_pipeline.artifacts.rules.identifiers.IdentifierLookup",
     "table": "ils_ycba_objects", "sources": ["ils"],
     "classes": ["LinguisticObject", "VisualItem", "Set"],
     "prefix": "ils:yul:", "referenceType": "HumanMadeObject"}

Its modes: ``append`` (the default; a URI the property has already is not
added twice), ``replace``, ``add_if_none``.
"""

from lux_pipeline.artifacts.stores.base import class_problem

from .base import Rule


class IdentifierLookup(Rule):
    """References in ``property`` to the URIs the table gives the record's
    identifier (module docstring)."""

    value_kind = "uris"
    modes = ("append", "replace", "add_if_none")
    required_keys = ("prefix", "referenceType")
    optional_keys = {"property": "about"}

    def keys(self, data):
        prefix = self.config.get("prefix")
        for ident in data.get("identified_by") or []:
            content = ident.get("content") if isinstance(ident, dict) else None
            if isinstance(content, str) and content.startswith(prefix):
                key = content.split(":")[-1].strip()
                return (key,) if key else ()
        return ()

    def apply(self, data, found):
        uris = [u for v in found.values() for u in v]
        prop = self.option("property")
        have = data.get(prop)
        if isinstance(have, dict):
            have = [have]
        have = list(have or [])
        if have and self.mode == "add_if_none":
            return None
        if self.mode == "replace":
            have = []
        ids = {r.get("id") for r in have if isinstance(r, dict)}
        cls = self.config["referenceType"]
        new = [{"id": u, "type": cls} for u in uris if u not in ids]
        if not new:
            return None
        data[prop] = have + new
        return f"{prop}: {len(new)} {cls}"

    @classmethod
    def table_row(cls, key, value, configs):
        """A key and its URIs, each made canonical: a list (a string is one
        URI); a row with a URI that cannot be, or with none, is left out."""
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{key!r} is not a key")
        values = [value] if isinstance(value, str) else value
        if not isinstance(values, list) or not values:
            raise ValueError(f"{value!r} is not a list of URIs")
        out = []
        for v in values:
            if not isinstance(v, str) or not v.strip().startswith("http"):
                raise ValueError(f"{v!r} is not a URI")
            canon = configs.canonicalize(v.strip())
            if canon is None:
                raise ValueError(f"{v.strip()} cannot be made canonical")
            if canon not in out:
                out.append(canon)
        return key.strip(), out

    @classmethod
    def record_problems(cls, record):
        problems = []
        prefix = record.get("prefix")
        if prefix is not None and not (isinstance(prefix, str) and prefix):
            problems.append(f"prefix should be the text an identifier starts with, not {prefix!r}")
        ref = record.get("referenceType")
        if ref is not None and class_problem(ref):
            problems.append(f"referenceType: {class_problem(ref)}")
        prop = record.get("property")
        if prop is not None and not (isinstance(prop, str) and prop):
            problems.append(f"property should be a property name, not {prop!r}")
        return problems
