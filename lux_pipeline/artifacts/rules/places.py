"""Rules about places (docs/artifacts.md, "Record rules").

`ParentheticalPlace`: a Place named ``Name (Parent)`` is ``part_of``
Parent, when its table, ``parenthetical_places`` (the text in the
parentheses -> a place URI: generated, `artifacts.places`, and the sheet's
Parenthetical Places tab), knows Parent. One parser for every source, the
library mapper's, which also finds the parent in ``(Abbey : Paris,
France)``, ``(Norfolk, England : Parish)``, ``(Potsdam, Germany)`` and ``(X
and Y)``; it replaces the LCNAF mapper's, which looked up only the whole
text, and tries the whole text first, as that did.

`ParentheticalPlaceType`: a Place named ``Name (Province)`` or ``Name
(Italy : Province)`` is ``classified_as`` a province, when its table,
``parenthetical_place_types`` (a piece of the parenthetical -> a concept
URI, `artifacts.places`), knows a piece.
"""

import re

from .base import Rule

PRIMARY_NAME = "http://vocab.getty.edu/aat/300404670"
# a name ending in one parenthesis: ``Name (Parent)``, any full stop, comma,
# semicolon or colon after it ignored (``Quebec (Province).``)
PARENS = re.compile(r"^(.+) \((.+)\)[\s.,;:]*$")


def primary_name(data):
    """The record's first primary name (a name classified as
    aat:300404670), else its ``_label``; ``""`` for neither."""
    for name in data.get("identified_by") or []:
        if not isinstance(name, dict) or name.get("type") not in (None, "Name"):
            continue
        cxns = [c.get("id") for c in name.get("classified_as") or [] if isinstance(c, dict)]
        if PRIMARY_NAME in cxns and isinstance(name.get("content"), str):
            return name["content"].strip()
    label = data.get("_label")
    return label.strip() if isinstance(label, str) else ""


def parenthetical(name):
    """The text in `name`'s closing parentheses (``Paris (France)`` and
    ``Paris (France).`` -> ``France``), stripped; None when it has none."""
    m = PARENS.match((name or "").strip())
    return m.group(2).strip() if m else None


def _parts(par):
    """The pieces `parent_of` tries: the text either side of a ``:``."""
    return [t.strip() for t in par.split(":", 1)] if ":" in par else [par]


def candidates(par):
    """Every text `parent_of` may look up for parenthetical `par`."""
    out = {par}
    for t in _parts(par):
        out.add(t)
        if "," in t:
            out.update(x.strip() for x in t.split(",", 1))
    if " and " in par:
        out.update(x.strip() for x in par.split(" and ", 1))
    return {c for c in out if c}


def parent_of(par, known):
    """Which text of parenthetical `par` names the parent, given `known`,
    the texts the table has; None for none. The whole text when the table
    has it (a curated ``England : Parish``, as the LCNAF mapper looked it
    up); else each side of a ``:`` in turn (``Abbey : Paris, France``,
    ``Norfolk, England : Parish``); a side with a comma the table does not
    know whole tries its second part, then its first (``Potsdam,
    Germany``: Germany); then, failing those, either side of an ``and``
    (the first that is known)."""
    if par in known:
        return par
    for t in _parts(par):
        if "," in t and t not in known:
            a, b = (x.strip() for x in t.split(",", 1))
            if b in known:
                return b
            if a in known:
                return a
        elif t in known:
            return t
    if " and " in par and par not in known:
        a, b = (x.strip() for x in par.split(" and ", 1))
        if a in known:
            return a
        if b in known:
            return b
    return None


class ParentheticalPlace(Rule):
    """A Place named ``Name (Parent)`` gets ``part_of`` Parent: in
    ``replace`` mode in place of any it has, in ``add_if_none`` only when
    it has none. The name is the record's first primary name, else its
    label. Its table maps the parenthetical's text to a place URI."""

    classes = ("Place",)
    value_kind = "uri"

    def keys(self, data):
        par = parenthetical(primary_name(data))
        return sorted(candidates(par)) if par else ()

    def apply(self, data, found):
        if self.mode == "add_if_none" and data.get("part_of"):
            return None
        par = parenthetical(primary_name(data))
        parent = parent_of(par, found) if par else None
        if parent is None or found[parent] == data.get("id"):
            return None
        data["part_of"] = [{"id": found[parent], "type": "Place", "_label": parent}]
        return f"part_of {found[parent]} ({parent})"


class ParentheticalPlaceType(Rule):
    """A Place whose parenthetical, or a piece of it (`candidates`), names
    a type, ``Quebec (Province)``, ``Kent (England : County)``, gets that
    type in ``classified_as``: in ``append`` mode beside those it has (a
    type it has already is not added again), in ``add_if_none`` only when
    it has none. Its table maps the piece to a concept URI."""

    classes = ("Place",)
    value_kind = "uri"
    modes = ("append", "add_if_none")

    def keys(self, data):
        par = parenthetical(primary_name(data))
        return sorted(candidates(par)) if par else ()

    def apply(self, data, found):
        if self.mode == "add_if_none" and data.get("classified_as"):
            return None
        par = parenthetical(primary_name(data)) or ""
        have = {c.get("id") for c in data.get("classified_as") or [] if isinstance(c, dict)}
        added = []
        # in the order the parenthetical names them
        for piece in sorted(found, key=lambda p: (par.find(p), p)):
            uri = found[piece]
            if uri in have:
                continue
            have.add(uri)
            data.setdefault("classified_as", []).append({"id": uri, "type": "Type", "_label": piece})
            added.append(f"{uri} ({piece})")
        return f"classified_as {', '.join(added)}" if added else None
