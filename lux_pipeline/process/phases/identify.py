"""The identify step: run-identify.py's body as functions.

Runs once, in one process, after every reconcile slice has finished:
`resolve_identity` aggregates the ``assertions-*.tsv`` files the slices
wrote, clusters them under the differentFrom constraints and rewrites the
identity map (see `IdentityResolver.resolve_identity`); `vacuum_idmap`
then clears the litter that left in the map's tables, and `make_snapshot`
copies the map into the read-only snapshot the later steps read. It is a streaming
unix ``sort`` pipeline and is never sliced.

Called by `ReconcileManager.finish` and ``lux identify``.
"""

import logging
import time

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.storage.idmap.snapshot import IdmapSnapshot

logger = logging.getLogger("lux_pipeline")


def resolve_identity(cfgs, idmap):
    """Resolve the identity map from the reconcile slices' assertions.
    Returns the resolver's stats (``nodes``, ``pairs``, ``diff_pairs``,
    ``clusters``, ``conflicts``) plus ``seconds``. Each refused
    (conflicting) link is a ``diffs`` event: in the run's
    ``errors/diffs-driver.jsonl`` (`IdentityResolver.report_conflicts`)."""
    resolver = IdentityResolver(cfgs, idmap)
    start = time.time()
    stats = resolver.resolve_identity()
    stats["seconds"] = round(time.time() - start, 1)
    return stats


def report_lines(stats):
    """The lines ``lux identify`` and `ReconcileManager.finish` log for
    `stats`: the counts, the conflicts and the time, plus the registry's
    presence changes (YUIDs no cluster took this build, ones that came back,
    ones registered) when the map records them, and the members' (member
    URIs no cluster took, ones that came back) when it records those."""
    lines = [f"nodes={stats.get('nodes')} pairs={stats.get('pairs')} "
             f"diff_pairs={stats.get('diff_pairs')} clusters={stats.get('clusters')}",
             f"conflicts={stats.get('conflicts')} (each in the run's errors/diffs-driver.jsonl)"]
    if "yuids_missing" in stats:
        lines.append(f"yuids missing={stats.get('yuids_missing')} "
                     f"returned={stats.get('yuids_returned')} new={stats.get('yuids_new')} "
                     f"(lux pg-maintain --expire-yuids DAYS drops the long-missing)")
    if "members_missing" in stats:
        lines.append(f"members missing={stats.get('members_missing')} "
                     f"returned={stats.get('members_returned')}")
    lines.append(f"done in {stats.get('seconds')}s")
    return lines


def make_snapshot(cfgs, idmap):
    """Make the map's read-only snapshot (`storage/idmap/snapshot`) for
    write-refs, merge and portal, now that identify has finished writing
    it. A failure is logged, not raised: identity is resolved, and merge
    makes the snapshot itself when it finds none. Returns its meta, or
    None."""
    try:
        return IdmapSnapshot(cfgs, idmap).build()
    except Exception as e:
        logger.error(f"idmap snapshot not made ({type(e).__name__}: {e}); "
                     f"merge will make it before it starts")
        return None


def vacuum_idmap(idmap):
    """Vacuum the identity map, when it can be. Returns False for a map
    without ``optimize()``.

    The map has just been rewritten member by member, and nothing else in
    the pipeline vacuums it -- autovacuum's default 20% scale factor never
    fires on a table this size, so it had never run at all (see
    IdMap.optimize()). Identify is the only step that writes identity, and
    merge is the phase that pays for the litter, so it is cleared here
    rather than leaving 9% dead tuples in the two indexes merge probes tens
    of millions of times.
    """
    optimize = getattr(idmap, "optimize", None)
    if optimize is None:
        return False
    optimize()
    return True
