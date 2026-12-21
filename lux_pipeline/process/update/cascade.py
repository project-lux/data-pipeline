"""An update's cascade: the merged records no longer reachable, deleted
(docs/incremental-update-spec.md, "Step 5"; docs/incremental.md, "The
orphan rule").

`cascade` works on the reference graph (`storage/refgraph.ReferenceGraph`)
and the merged recordcache, after the update's merge has built the
affected clusters:

1. *Gone at once*, ``D0``: the clusters a deletion emptied (a deleted
   member's YUID with no member left in the live map, asked strictly) and
   the absorbed YUIDs.
2. *Edge diff*: for every YUID built (``to_merge.txt``), the records it
   referenced in the graph less the ones its new merged record references
   (`refgraph_triples` of the record read back from the merged
   recordcache); for every YUID in ``D0``, everything it referenced. The
   *candidates* are those targets, less ``D0``, and every YUID built
   whose new record has no internal member (its only internal member was
   deleted: nothing else would ask whether it is still reached).
3. The new state goes into the graph first: ``D0`` removed, the built
   records' lines put in place of theirs. So a reference this update added
   protects its target in what follows.
4. Never deleted: the globals' YUIDs (`Config.global_keys`, looked up in
   the live map), the heavily referenced records the MarkLogic mapper
   leaves out of its reference counts (``NON_GLOBAL_EXTERNALS`` of the
   class the ``marklogic`` results record names, read without building
   it), and any record with an internal member (asked by `reachable`'s
   first query, as "itself internal or one hop from one").
5. A worklist over the candidates: a record never deleted is kept; one an
   internal record reaches within ``max_distance`` (`ReferenceGraph.
   reachable`, one query a record) is kept; any other is deleted: removed
   from the graph, its own targets (read first) queued. Deleting an
   unreachable record never makes a kept one unreachable: every record on
   a path from an internal record within the distance is itself reachable.
6. The merged recordcache rows of every YUID in ``D0`` and the deleted
   candidates are deleted. Nothing else is: the idmap is not touched
   (YUIDs stay, the retention rule).

Each decision is a log line with its reason and a line of
``P/work/cascade.jsonl``; the result is ``P/work/cascade.json``
``{"deleted": [...], "kept": n, "iterations": n, ...}``.

A rerun after a failure finds the graph partly changed, where the edges it
diffs are gone: so the plan (``D0`` and the candidates) is written to
``P/work/cascade-plan.json`` before the graph is touched, and a rerun adds
it, and the targets the earlier attempt's deletions queued (its
``cascade.jsonl``), to what it finds. Removing an absent record and
replacing a present one are no-ops, and the merged-cache deletes are
idempotent, so the rerun reaches the same result.

A kept record that references a deleted one keeps that reference in its
merged record, as it would after a full build: the target's YUID stays in
the idmap (retention), and merge's reidentifier rewrites a reference to
any URI with a YUID, merged record or not, until ``lux pg-maintain
--expire-yuids`` drops it.
"""

import collections
import json
import logging
import os

from lux_pipeline.config import importObject
from lux_pipeline.process.refgraph_triples import LUX_DATA, refgraph_triples
from lux_pipeline.process.update.changes import read_json, write_json
from lux_pipeline.process.update.merge import chunks, members_of, read_merge_list
from lux_pipeline.storage.idmap.strict import strict_get_multi
from lux_pipeline.storage.refgraph import P_INTERNAL, P_REFS

logger = logging.getLogger("lux_pipeline")

CASCADE_FILE = "cascade.json"
CASCADE_LOG = "cascade.jsonl"
PLAN_FILE = "cascade-plan.json"

REFS = f"<{P_REFS}>"
INTERNAL = f"<{P_INTERNAL}>"


def uuid_of(yuid):
    """The merged recordcache's key for `yuid`: its last path segment."""
    return yuid.rsplit("/", 1)[-1]


def ml_mapper_class(cfgs):
    """The class the ``marklogic`` results record names (``mapperClass``),
    imported, not built; None when there is no such record or class."""
    rec = (getattr(cfgs, "results", None) or {}).get("marklogic")
    if not rec:
        return None
    path = rec.get("mapperClass")
    if not path:
        return None
    try:
        return importObject(path)
    except Exception as e:
        logger.warning(f"cascade: the marklogic mapper class {path} cannot be imported "
                       f"({type(e).__name__}: {e}): its excluded records are not protected")
        return None


def never_delete(cfgs, idmap):
    """The YUIDs the cascade never deletes, whatever the graph says: the
    globals' and the MarkLogic mapper's ``NON_GLOBAL_EXTERNALS``, each
    looked up in the live map strictly, and the YUIDs ``cfgs.globals``
    already holds."""
    keys = []
    global_keys = getattr(cfgs, "global_keys", None)
    if global_keys is not None:
        keys.extend(global_keys().values())
    cls = ml_mapper_class(cfgs)
    if cls is not None:
        keys.extend(getattr(cls, "NON_GLOBAL_EXTERNALS", ()) or ())
    out = {v for v in (getattr(cfgs, "globals", None) or {}).values()
           if isinstance(v, str) and v}
    for chunk in chunks(dict.fromkeys(keys)):
        got = strict_get_multi(idmap, chunk)
        for k in chunk:
            y = got.get(k)
            if isinstance(y, str) and y:
                out.add(y)
    return out


def ref_targets(lines):
    """The objects of the ``refs`` lines among `lines` (N-Triples)."""
    out = set()
    for line in lines:
        parts = line.split(" ", 2)
        if len(parts) == 3 and parts[1] == REFS:
            o = parts[2].rstrip(" .")
            if o.startswith("<") and o.endswith(">"):
                out.add(o[1:-1])
    return out


def is_internal_record(lines):
    """Whether `lines` say the record has an internal member."""
    return any(line.split(" ", 2)[1:2] == [INTERNAL] for line in lines)


def built_lines(cfgs, merged_cache, yuids):
    """``{yuid: lines}``: the reference-graph lines of each built record,
    read back from the merged recordcache (`refgraph_triples`); a YUID with
    no merged record, or one whose ``id`` is another YUID, is left out."""
    prefix = getattr(cfgs, "internal_uri", None) or LUX_DATA
    namespaces = tuple(src["namespace"] for src in (getattr(cfgs, "internal", None) or {}).values()
                       if src.get("namespace"))
    out = {}
    for chunk in chunks(yuids, 500):
        got = merged_cache.get_multi([uuid_of(y) for y in chunk])
        for y in chunk:
            rec = got.get(uuid_of(y))
            data = rec.get("data") if isinstance(rec, dict) else None
            if not isinstance(data, dict):
                continue
            if data.get("id") != y:
                logger.warning(f"cascade: the merged record under {uuid_of(y)} is "
                               f"{data.get('id')}, not {y}: left as the graph has it")
                continue
            lines, _skipped = refgraph_triples(data, namespaces, prefix)
            out[y] = lines
    return out


def read_previous(work_dir):
    """What an earlier attempt left: ``(plan, targets)``, its plan file and
    ``{yuid: targets}`` of the deletions its ``cascade.jsonl`` lists."""
    plan, targets = {}, {}
    if not work_dir:
        return plan, targets
    path = os.path.join(work_dir, PLAN_FILE)
    if os.path.exists(path):
        try:
            plan = read_json(path)
        except (OSError, ValueError) as e:
            logger.warning(f"{path} could not be read ({e}): not used")
    path = os.path.join(work_dir, CASCADE_LOG)
    if os.path.exists(path):
        with open(path) as fh:
            for line in fh:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if entry.get("decision") == "deleted" and entry.get("targets"):
                    targets.setdefault(entry["yuid"], set()).update(entry["targets"])
    return plan, targets


def cascade(cfgs, graph, idmap, identity, to_merge, deleted, merged_cache, work_dir=None,
            max_distance=None):
    """Steps 1 to 6 of the module's docstring. `identity` is
    ``identity.json``, `to_merge` the YUIDs built (``to_merge.txt``),
    `deleted` ``deleted.json``; `work_dir`, when given, holds the plan and
    ``cascade.jsonl`` (and an earlier attempt's, which this one takes up).
    Returns ``{"deleted": [...], "kept": n, "iterations": n, "candidates":
    n, "absorbed": n, "emptied": n, "built": n, "not_built": [...]}``."""
    if max_distance is None:
        max_distance = getattr(cfgs, "max_distance", None)
    plan_before, targets_before = read_previous(work_dir)

    # 1. gone at once
    absorbed = dict(identity.get("absorbed") or {})
    gone = identity.get("deleted_members") or {}
    left = {}
    for d in deleted or ():
        y = gone.get(d.get("qua")) or d.get("yuid")
        if y and y not in absorbed:
            left[y] = None
    members = members_of(idmap, left)
    emptied = {y for y in left if not members.get(y)}
    d0 = set(absorbed) | emptied | set(plan_before.get("d0") or ())
    reason0 = {y: (f"deleted: absorbed into {absorbed[y]}" if y in absorbed
                   else "deleted: no members left") for y in d0}

    # 2. the edge diff
    rebuilt = [y for y in dict.fromkeys(to_merge) if y not in d0]
    lines = built_lines(cfgs, merged_cache, rebuilt)
    earlier = set(plan_before.get("candidates") or ()) | set(targets_before)
    for ts in targets_before.values():
        earlier.update(ts)
    not_built = [y for y in rebuilt if y not in lines]
    for y in not_built:
        if y in earlier:
            logger.info(f"cascade: {y} has no merged record: deleted by an earlier attempt")
        else:
            logger.warning(f"cascade: {y} has no merged record: its graph entry is left as "
                           f"it is")
    removed = set()
    for y in rebuilt:
        if y in lines:
            removed.update(set(graph.outbound(y)) - ref_targets(lines[y]))
            if not is_internal_record(lines[y]):
                # built with no internal member (the only one was deleted,
                # say): it is kept only if something still reaches it
                removed.add(y)
    d0_targets = {}
    for y in sorted(d0):
        d0_targets[y] = set(graph.outbound(y)) | targets_before.get(y, set())
        removed.update(d0_targets[y])
    # an earlier attempt's candidates and what its deletions queued: the
    # graph no longer has the edges that named them
    candidates = (removed | earlier) - d0
    if work_dir:
        write_json(os.path.join(work_dir, PLAN_FILE),
                   {"d0": sorted(d0), "candidates": sorted(candidates)})

    # 3. the new state into the graph first
    graph.remove(sorted(d0))
    graph.replace([(y, lines[y]) for y in rebuilt if y in lines])

    # 4. never deleted
    protected = never_delete(cfgs, idmap)

    # 5. the worklist
    out_log = None
    if work_dir:
        # a line at a time, so a failed attempt leaves what it decided
        out_log = open(os.path.join(work_dir, CASCADE_LOG), "w", buffering=1)

    def decide(y, decision, reason, targets=None):
        logger.info(f"cascade: {y}: {reason}")
        if out_log is not None:
            entry = {"yuid": y, "decision": decision, "reason": reason}
            if targets is not None:
                entry["targets"] = sorted(targets)
            out_log.write(json.dumps(entry) + "\n")

    deleted_now = set()
    kept = iterations = 0
    try:
        for y in sorted(d0):
            decide(y, "deleted", reason0[y], d0_targets[y])
        decided = set(d0)
        queue = collections.deque(sorted(candidates))
        while queue:
            y = queue.popleft()
            if y in decided:
                continue
            decided.add(y)
            iterations += 1
            if y in protected:
                kept += 1
                decide(y, "kept", "kept: never-delete")
            elif graph.reachable(y, max_distance):
                # reachable's first query asks whether it is internal itself
                # too: one reason for both, no query more
                kept += 1
                decide(y, "kept", "kept: reachable")
            else:
                targets = set(graph.outbound(y)) | targets_before.get(y, set())
                graph.remove([y])
                deleted_now.add(y)
                decide(y, "deleted", "deleted: unreachable", targets)
                queue.extend(sorted(t for t in targets if t not in decided))
    finally:
        if out_log is not None:
            out_log.close()

    # 6. the merged records of everything deleted
    gone_all = sorted(d0 | deleted_now)
    for y in gone_all:
        merged_cache.delete(uuid_of(y))

    result = {"deleted": gone_all, "kept": kept, "iterations": iterations,
              "candidates": len(candidates), "absorbed": len(set(absorbed) & d0),
              "emptied": len(d0 - set(absorbed)), "built": len(lines), "not_built": not_built}
    logger.info(f"cascade: {len(gone_all)} record(s) deleted ({result['absorbed']} absorbed, "
                f"{result['emptied']} emptied, {len(deleted_now)} unreachable), {kept} kept, "
                f"{iterations} candidate(s) checked; {len(lines)} built record(s) in the graph")
    return result


def run_cascade(cfgs, graph, idmap, work_dir):
    """The update's cascade step on its work directory: reads
    ``identity.json``, ``deleted.json`` and ``to_merge.txt``, runs
    `cascade` on the merged recordcache, writes and returns
    ``cascade.json``."""
    from lux_pipeline.process.update.changes import DELETED_FILE
    from lux_pipeline.process.update.identify import IDENTITY_FILE
    identity = read_json(os.path.join(work_dir, IDENTITY_FILE))
    path = os.path.join(work_dir, DELETED_FILE)
    deleted = read_json(path) if os.path.exists(path) else []
    to_merge = [y for y, _base in read_merge_list(work_dir)]
    result = cascade(cfgs, graph, idmap, identity, to_merge, deleted,
                     cfgs.results["merged"]["recordcache"], work_dir=work_dir)
    write_json(os.path.join(work_dir, CASCADE_FILE), result)
    return result
