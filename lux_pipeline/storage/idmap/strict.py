"""Lookups that never take a failure for an answer.

The Postgres `IdMap.get_multi` logs a failed batch and answers None for
every key in it: for a build's hot loops a miss costs a lookup later.
`lux update` writes the live map from what it reads, and there a None
means "this record has no YUID": a transient error would mint a YUID for a
record that has one and move it, and its cluster's other members, out of
its live cluster. `strict_get_multi` asks a map that can be strict
(``get_multi(..., strict=True)``: postgres, subsidiary) to raise instead;
a map that cannot fail that way (memory, test fakes) is asked plainly.
"""

import inspect

_STRICT = {}


def supports_strict(get_multi):
    """Whether `get_multi` takes ``strict`` (remembered per class's
    function for a bound method)."""
    owner = getattr(get_multi, "__func__", None)
    known = _STRICT.get(owner) if owner is not None else None
    if known is None:
        try:
            known = "strict" in inspect.signature(get_multi).parameters
        except (TypeError, ValueError):
            known = False
        if owner is not None:
            _STRICT[owner] = known
    return known


def strict_get_multi(idmap, keys, **kw):
    """`idmap.get_multi(keys)`, raising on a failed lookup where the map
    can (`supports_strict`) rather than answering None."""
    get_multi = idmap.get_multi
    if supports_strict(get_multi):
        return get_multi(keys, strict=True, **kw)
    return get_multi(keys, **kw)
