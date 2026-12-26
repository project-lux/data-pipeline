"""An update's cascade: the merged records no longer reachable, deleted
(docs/incremental-update-spec.md, "Step 5"; docs/incremental.md, "The
orphan rule").

`CascadeStep` works on the reference graph (`storage/qlever/refgraph.ReferenceGraph`)
and the merged recordcache, after the update's merge has built the
affected clusters:

1. *Gone at once*, ``D0``: the clusters a deletion emptied (a deleted
   member's YUID with no member left in the live map, asked strictly) and
   the absorbed YUIDs.
2. *Edge diff*: for every YUID built (``to_merge.txt``), the records it
   referenced in the graph less the ones its new merged record references
   (`RecordGraph` of the record read back from the merged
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

from lux_pipeline.process.utils.objects import importObject, roots_of
from lux_pipeline.process.reference_manager import INTERNAL, REFS
from lux_pipeline.process.update.base import UpdateStep, uuid_of

logger = logging.getLogger("lux_pipeline")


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


class EarlierAttempt:
    """What an earlier attempt at the cascade left in the work directory:
    its plan (``d0`` and ``candidates``) and the ``targets`` of each record
    its log says it deleted, ``{yuid: targets}``. Empty on a first one."""

    def __init__(self, work):
        plan = {}
        try:
            plan = work.read(work.CASCADE_PLAN, missing={})
        except (OSError, ValueError) as e:
            logger.warning(f"{work.file(work.CASCADE_PLAN)} could not be read ({e}): not used")
        self.d0 = set(plan.get("d0") or ())
        self.targets = {}
        if work.has(work.CASCADE_LOG):
            with open(work.file(work.CASCADE_LOG)) as fh:
                for line in fh:
                    try:
                        entry = json.loads(line)
                    except ValueError:
                        continue
                    if entry.get("decision") == "deleted" and entry.get("targets"):
                        self.targets.setdefault(entry["yuid"], set()).update(entry["targets"])
        # its candidates and what its deletions queued: the graph no
        # longer has the edges that named them
        self.candidates = set(plan.get("candidates") or ()).union(self.targets,
                                                                  *self.targets.values())


class DecisionLog:
    """``cascade.jsonl``: each decision a line, written as it is made, so a
    failed attempt leaves what it decided. Starting one replaces an earlier
    attempt's, which `EarlierAttempt` has read."""

    def __init__(self, path):
        self.fh = open(path, "w", buffering=1)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.fh.close()

    def _write(self, yuid, decision, why, **more):
        reason = f"{decision}: {why}"
        logger.info(f"cascade: {yuid}: {reason}")
        self.fh.write(json.dumps({"yuid": yuid, "decision": decision, "reason": reason,
                                  **more}) + "\n")

    def kept(self, yuid, why):
        self._write(yuid, "kept", why)

    def deleted(self, yuid, why, targets):
        """`targets`: what the record referenced."""
        self._write(yuid, "deleted", why, targets=sorted(targets))


class CascadeStep(UpdateStep):
    """Steps 1 to 6 of the module's docstring, from ``identity.json``,
    ``deleted.json`` and ``to_merge.txt``, on the graph and the merged
    recordcache."""

    name = "cascade"

    def __init__(self, cfgs, work, **kw):
        super().__init__(cfgs, work, **kw)
        self.earlier = None
        # {old: new} of identify
        self.absorbed = {}
        # gone at once, and what each referenced
        self.d0 = set()
        self.d0_targets = {}
        # {yuid: graph lines} of the records built, and those with no record
        self.built = {}
        self.not_built = []

    def run(self):
        """Do it, and write and return ``cascade.json``: ``{"deleted":
        [...], "kept": n, "iterations": n, "candidates": n, "absorbed": n,
        "emptied": n, "built": n, "not_built": [...]}``."""
        work = self.work
        self.earlier = EarlierAttempt(work)
        self.gone_at_once()
        self.read_built()
        candidates = self.candidates()
        work.write(work.CASCADE_PLAN, {"d0": sorted(self.d0), "candidates": sorted(candidates)})

        # the new state into the graph first
        self.graph.remove(sorted(self.d0))
        self.graph.replace(list(self.built.items()))

        unreachable, kept, iterations = self.decide(candidates, self.never_delete())

        # the merged records of everything deleted
        deleted = sorted(self.d0 | unreachable)
        for y in deleted:
            self.merged.delete(uuid_of(y))

        result = {"deleted": deleted, "kept": kept, "iterations": iterations,
                  "candidates": len(candidates), "absorbed": len(set(self.absorbed) & self.d0),
                  "emptied": len(self.d0 - set(self.absorbed)), "built": len(self.built),
                  "not_built": self.not_built}
        logger.info(f"cascade: {len(deleted)} record(s) deleted ({result['absorbed']} absorbed, "
                    f"{result['emptied']} emptied, {len(unreachable)} unreachable), {kept} kept, "
                    f"{iterations} candidate(s) checked; {len(self.built)} built record(s) in "
                    f"the graph")
        work.write(work.CASCADE, result)
        return result

    def gone_at_once(self):
        """``D0``: the absorbed YUIDs and the clusters a deletion emptied,
        with an earlier attempt's."""
        identity = self.work.read(self.work.IDENTITY)
        self.absorbed = dict(identity.get("absorbed") or {})
        left = self.work.clusters_left(identity)
        members = self.members_of(left)
        emptied = {y for y in left if not members.get(y)}
        self.d0 = set(self.absorbed) | emptied | self.earlier.d0

    def read_built(self):
        """The graph lines of the records merge built, from the merged
        recordcache."""
        rebuilt = [y for y in self.work.built() if y not in self.d0]
        self.built = self.graph_lines(rebuilt)
        self.not_built = [y for y in rebuilt if y not in self.built]
        for y in self.not_built:
            if y in self.earlier.candidates:
                logger.info(f"cascade: {y} has no merged record: deleted by an earlier attempt")
            else:
                logger.warning(f"cascade: {y} has no merged record: its graph entry is left as "
                               f"it is")

    def targets(self, yuid):
        """What `yuid` references in the graph now, and what it did when an
        earlier attempt deleted it."""
        return set(self.graph.outbound(yuid)) | self.earlier.targets.get(yuid, set())

    def candidates(self):
        """The edge diff: the records that lost a referrer, those built
        with no internal member, and an earlier attempt's."""
        out = set(self.earlier.candidates)
        for y, lines in self.built.items():
            out.update(set(self.graph.outbound(y)) - ref_targets(lines))
            if not is_internal_record(lines):
                # built with no internal member (the only one was deleted,
                # say): it is kept only if something still reaches it
                out.add(y)
        for y in sorted(self.d0):
            self.d0_targets[y] = self.targets(y)
            out.update(self.d0_targets[y])
        return out - self.d0

    def decide(self, candidates, protected):
        """The worklist over the `candidates`: ``(deleted, kept,
        iterations)``, the YUIDs found unreachable (taken out of the graph
        here), and how many were kept and looked at. `protected` are never
        deleted."""
        max_distance = getattr(self.cfgs, "max_distance", None)
        deleted = set()
        kept = iterations = 0
        with DecisionLog(self.work.file(self.work.CASCADE_LOG)) as log:
            for y in sorted(self.d0):
                why = f"absorbed into {self.absorbed[y]}" if y in self.absorbed \
                    else "no members left"
                log.deleted(y, why, self.d0_targets[y])
            decided = set(self.d0)
            queue = collections.deque(sorted(candidates))
            while queue:
                y = queue.popleft()
                if y in decided:
                    continue
                decided.add(y)
                iterations += 1
                if y in protected:
                    kept += 1
                    log.kept(y, "never-delete")
                elif self.graph.reachable(y, max_distance):
                    # reachable's first query asks whether it is internal itself
                    # too: one reason for both, no query more
                    kept += 1
                    log.kept(y, "reachable")
                else:
                    targets = self.targets(y)
                    self.graph.remove([y])
                    deleted.add(y)
                    log.deleted(y, "unreachable", targets)
                    queue.extend(sorted(t for t in targets if t not in decided))
        return deleted, kept, iterations

    def never_delete(self):
        """The YUIDs never deleted, whatever the graph says: the globals'
        and the MarkLogic mapper's ``NON_GLOBAL_EXTERNALS``, each looked up
        in the live map, and the YUIDs ``cfgs.globals`` already holds."""
        keys = list(self.cfgs.global_keys().values())
        keys.extend(getattr(self.marklogic_mapper(), "NON_GLOBAL_EXTERNALS", None) or ())
        out = {v for v in self.cfgs.globals.values() if isinstance(v, str) and v}
        out.update(y for _k, y in self.yuids_of(dict.fromkeys(keys)))
        return out

    def marklogic_mapper(self):
        """The class the ``marklogic`` results record names
        (``mapperClass``), imported, not built; None when there is no such
        record or class."""
        path = (self.cfgs.results.get("marklogic") or {}).get("mapperClass")
        if not path:
            return None
        try:
            return importObject(path, roots_of(self.cfgs))
        except Exception as e:
            logger.warning(f"cascade: the marklogic mapper class {path} cannot be imported "
                           f"({type(e).__name__}: {e}): its excluded records are not protected")
            return None

    # --- the records ---------------------------------------------------------

    def own_record(self, result):
        return {"counts": {"deleted": len(result["deleted"]), "kept": result["kept"],
                           "iterations": result["iterations"]}}

    @classmethod
    def update_record(cls, work):
        casc = work.read(work.CASCADE)
        return {"counts": {"cascade_deleted": len(casc.get("deleted") or ()),
                           "cascade_kept": casc.get("kept", 0),
                           "cascade_iterations": casc.get("iterations", 0)}}
