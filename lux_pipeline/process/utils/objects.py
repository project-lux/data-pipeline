"""An object by its dotted path: how a configuration's ``*Class`` values
become classes."""

import importlib
import logging

logger = logging.getLogger("lux_pipeline")


def _resolve(path):
    """``(object, exception, message)`` for a dotted object path, without
    logging or raising: the object or None; when it cannot be had, the
    exception importObject raises and a sentence for people. A path not
    under ``lux_pipeline.`` is tried as given and then under it; a module
    that exists but fails to import (a missing dependency, say) is that
    module's error, not "no module"."""
    if "." not in path:
        return (None, ValueError(f"Need module.class instead of {path}"),
                f"{path!r} is not a module.Class path")
    candidates = [path] if path.startswith("lux_pipeline.") else [path, f"lux_pipeline.{path}"]
    first, message = None, None
    for cand in candidates:
        modname, _, clsname = cand.rpartition(".")
        try:
            module = importlib.import_module(modname)
        except ModuleNotFoundError as e:
            if e.name and (modname == e.name or modname.startswith(e.name + ".")):
                first = first or e
                message = f"no module {modname}"
                continue
            return None, e, f"importing {modname}: {e}"
        except Exception as e:
            return None, e, f"importing {modname}: {type(e).__name__}: {e}"
        if not hasattr(module, clsname):
            return (None, AttributeError(f"module {modname!r} has no attribute {clsname!r}"),
                    f"{modname} has no {clsname}")
        return getattr(module, clsname), None, None
    return None, first, message


def resolve_object(path):
    """``(object or None, error or None)`` for a dotted object path,
    resolved exactly as `importObject` resolves it but without logging or
    raising: for checking a configuration (the error is a sentence)."""
    obj, _, message = _resolve(path)
    return obj, message


# c.f. https://github.com/cheshire3/cheshire3/blob/develop/cheshire3/dynamic.py#L43
def importObject(objectType):
    """The object a dotted path names (a ``*Class`` value, say); None for
    an empty one. Raises ValueError (no dot), ModuleNotFoundError,
    AttributeError (no such class), or the module's own import error, logged
    as critical."""
    if not objectType:
        return None
    obj, exc, _ = _resolve(objectType)
    if exc is not None:
        if not isinstance(exc, (ValueError, AttributeError)):
            logger.critical(f"Could not import {objectType}: {exc}")
        raise exc
    return obj
