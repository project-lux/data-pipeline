"""An object by its dotted path: how a configuration's ``*Class`` values
become classes.

A path is resolved inside ``lux_pipeline`` (``process.base.fetcher.Fetcher``
and ``lux_pipeline.process.base.fetcher.Fetcher`` are the same class). A
path outside the package is imported only when its top-level name is one
of `roots`, the system record's ``extension_roots`` (`roots_of`), which
`Config` hands in; otherwise it is refused, so a configuration string
cannot name other code on the path."""

import importlib
import importlib.util
import logging

logger = logging.getLogger("lux_pipeline")

PACKAGE = "lux_pipeline"


def roots_of(cfgs):
    """The extension roots of configuration `cfgs` (its system record's
    ``extension_roots``): a tuple, empty when it has none or there is no
    configuration."""
    roots = getattr(cfgs, "extension_roots", None) or ()
    if not isinstance(roots, (list, tuple)):
        return ()       # a string is not a list of names (lux config check says so)
    return tuple(r for r in roots if isinstance(r, str) and r)


def outside_root(path, roots=()):
    """The top-level name of `path` when it names something outside
    ``lux_pipeline`` and not under one of `roots` (so `_resolve` refuses
    it); None otherwise. Imports nothing but ``lux_pipeline`` itself."""
    if not isinstance(path, str) or "." not in path or path.startswith(PACKAGE + "."):
        return None
    top = path.split(".", 1)[0]
    if not top or top in roots:
        return None     # a leading dot: the plain "no module" says it
    try:
        inside = importlib.util.find_spec(f"{PACKAGE}.{top}") is not None
    except (ImportError, ValueError):
        inside = False
    return None if inside else top


def _resolve(path, roots=()):
    """``(object, exception, message)`` for a dotted object path, without
    logging or raising: the object or None; when it cannot be had, the
    exception importObject raises and a sentence for people. A path not
    under ``lux_pipeline.`` is tried under it, then as given only when its
    top-level name is one of `roots`; a module that exists but fails to
    import (a missing dependency, say) is that module's error, not "no
    module"."""
    if "." not in path:
        return (None, ValueError(f"Need module.class instead of {path}"),
                f"{path!r} is not a module.Class path")
    if path.startswith(PACKAGE + "."):
        candidates = [path]
    else:
        candidates = [f"{PACKAGE}.{path}"]
        if path.split(".", 1)[0] in roots:
            candidates.append(path)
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
    top = outside_root(path, roots)
    if top is not None:
        message = (f"{message}; {path} is outside {PACKAGE}, and {top!r} is not one of the "
                   f"system record's extension_roots")
    return None, first, message


def resolve_object(path, roots=()):
    """``(object or None, error or None)`` for a dotted object path,
    resolved exactly as `importObject` resolves it but without logging or
    raising: for checking a configuration (the error is a sentence).
    `roots`: the extension roots (`roots_of`)."""
    obj, _, message = _resolve(path, roots)
    return obj, message


# c.f. https://github.com/cheshire3/cheshire3/blob/develop/cheshire3/dynamic.py#L43
def importObject(objectType, roots=()):
    """The object a dotted path names (a ``*Class`` value, say); None for
    an empty one. Raises ValueError (no dot), ModuleNotFoundError (also for
    a path outside ``lux_pipeline`` whose top-level name is not one of
    `roots`, the extension roots: `roots_of`), AttributeError (no such
    class), or the module's own import error, logged as critical."""
    if not objectType:
        return None
    obj, exc, message = _resolve(objectType, roots)
    if exc is not None:
        if not isinstance(exc, (ValueError, AttributeError)):
            logger.critical(f"Could not import {objectType}: {message or exc}")
        raise exc
    return obj
