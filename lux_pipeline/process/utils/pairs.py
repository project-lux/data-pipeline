"""Same-as and different-from pairs as reconcile, identify and mapping read
them (docs/artifacts.md, "Pairs").

The ``pairs`` artifact (`lux_pipeline.artifacts.stores.Pairs`) holds each
canonical URI's partners in ``equivs`` and ``diffs`` and each pair's
origins. Its readers:

* the merged source's reconciler (`GlobalReconciler.reconcile`): a
  record's id and equivalents' partners, ``uri`` (same as) or ``diffs``;
* every mapper's `trash_different_from`, through that reconciler;
* identify (`IdentityResolver.load_diff_pairs`): every different-from pair.

`pairs_store` opens it once per process. With no ``pairs`` record (an
installation not caught up), they read the merged source's old
``global_equivs`` / ``global_diffs`` indexes as they are, with a warning
once per process; nothing writes those any more.
"""

import logging

from lux_pipeline.artifacts.stores import KIND_NAMES, PairsStore, opened_store, where

logger = logging.getLogger("lux_pipeline")

STORE = "pairs"
STORE_FILE = "pairs.lmdb"

# {(pid, path): (mtime, PairsStore)}: one reader per process and file
_stores = {}


def has_store(configs):
    """Whether the configuration has the ``pairs`` record."""
    return STORE in (getattr(configs, "artifacts", None) or {})


def pairs_store(configs):
    """The pairs store `configs` has made, opened on first use in this
    process, or None: no ``pairs`` record (a warning once per process: the
    old indexes are read instead), not made (`Config.artifact_path` warns),
    or a configuration with no artifacts (a test's stub)."""
    return opened_store(configs, STORE, STORE_FILE, PairsStore, _stores,
                        f"no {STORE} artifact in the configuration: the merged source's "
                        f"global_equivs / global_diffs indexes are read as they are, and nothing "
                        f"updates them (docs/artifacts.md, Pairs)")


def pairs_for(store, uris):
    """``[{"relation", "uri", "partner", "origin": [...]}]``: every pair of
    `uris` (canonical) in the store, same-as first, each with where it came
    from."""
    out = []
    for which in ("equivs", "diffs"):
        for uri, partners in store.partners(which, uris).items():
            for p in partners:
                out.append({"relation": KIND_NAMES[which], "uri": uri, "partner": p,
                            "origin": store.origins(which, uri, p)})
    return out


def describe(pair):
    """A pair as one line: what it says and where it came from."""
    origins = ", ".join(where(o) for o in pair.get("origin") or []) or "origin not recorded"
    return f"{pair['relation']} {pair['partner']} ({origins})"
