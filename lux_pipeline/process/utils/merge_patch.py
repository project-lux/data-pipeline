"""JSON merge patches (RFC 7386): how a machine's local overrides change a
configuration record (`lux_pipeline.config.LocalOverrides`)."""

import copy


def merge_patch(target, patch):
    """`target` with the JSON merge patch `patch` applied (RFC 7386): an
    object's keys are merged one by one, ``null`` removes a key, anything
    else replaces the value; a patch that is not an object replaces the
    whole value (``null``: none). `target` is not changed."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    out = dict(target) if isinstance(target, dict) else {}
    for k, v in patch.items():
        if v is None:
            out.pop(k, None)
        else:
            out[k] = merge_patch(out.get(k), v)
    return out


def patch_between(old, new):
    """The merge patch that makes `old` into `new` (``{}``: none needed;
    ``None`` when `new` is None: the record removed)."""
    if new is None:
        return None
    if not isinstance(old, dict) or not isinstance(new, dict):
        return copy.deepcopy(new)
    out = {}
    for k in old:
        if k not in new:
            out[k] = None
    for k, v in new.items():
        if k not in old:
            out[k] = copy.deepcopy(v)
        elif old[k] != v:
            if isinstance(old[k], dict) and isinstance(v, dict):
                out[k] = patch_between(old[k], v)
            else:
                out[k] = copy.deepcopy(v)
    return out
