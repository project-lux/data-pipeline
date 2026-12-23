"""An update's merge: which clusters to build again, and how `lux merge`
builds them (docs/incremental-update-spec.md, "Step 4").

`MergeStep` works out the affected clusters from what the earlier steps
left in the work directory ``P/work`` and the live idmap:

* every cluster in ``identity.json``'s ``changed_clusters`` (its
  membership changed: new records' clusters, clusters joined, the winners
  of absorptions);
* the cluster of every changed record in ``changes.json``, its ``##qua``
  key looked up in the live map now: its content changed even where its
  cluster did not;
* every cluster a deleted member left (``deleted.json``) that still has
  members, read from the live map, unless its YUID was absorbed;
* every record referencing an absorbed YUID (`ReferenceGraph.inbound`):
  its references now resolve to the winner.

Each YUID once, with the member that will be its base record: an internal
member when there is one, chosen as `merge_slice` chooses
(`ClusterClaims`: the smallest internal member still in its
recordcache), else the first external in the configured preference
(``merge_order``) that is in its recordcache, as the references pass
chooses. Every idmap read is strict (`UpdateStep`). The list is
``P/work/to_merge.txt``, ``<yuid>\\t<base member>`` a line (the base empty
when no member can be found), kept across attempts (a rerun adds to it).

`lux merge --work-dir P/work` (`MergeManager.plan`) then builds them
through `merge_slice`'s two loops, unchanged, fed through their own
inputs: the internally based YUIDs as each source's explicit record list
(the ``--recid`` path, one source a call), the externally based ones as
lines of ``P/work/reference_uris.txt`` in the format `write_done_refs`
writes (``dist|yuid|uri``), which the references pass reads
(`merge_slice(work_dir=)`). Nothing in ``temp_dir`` is read or written.
"""

import logging

from lux_pipeline.process.merger import ClusterClaims
from lux_pipeline.process.reference_manager import references_path
from lux_pipeline.process.update.base import UpdateStep
from lux_pipeline.process.utils.io import write_lines

logger = logging.getLogger("lux_pipeline")


class MergeStep(UpdateStep):
    """The plan of an update's merge: the clusters to build, each one's
    base record, and the files `lux merge` builds them from."""

    name = "merge"
    # the distance written in the references file's lines: merge only reports it
    REF_DISTANCE = 0

    def run(self):
        """Work out the clusters to build (`affected`), choose each one's
        base record, and write ``to_merge.txt`` and the references pass's
        ``reference_uris.txt``. A cluster with no member left is not
        listed (the cascade deletes its record). Returns ``{"internal":
        {source: [identifier, ...]}, "external": n, "yuids": [...],
        "no_base": [...], "skipped": [...]}``; the internal lists are in
        configuration order."""
        cfgs = self.cfgs
        wanted = self.affected()
        claims = ClusterClaims(cfgs)
        prefs = self.pref_order()
        members = self.members_of(wanted)

        internal = {}
        clusters, refs, no_base, skipped = [], [], [], []
        for y in sorted(wanted):
            ms = members.get(y) or set()
            if not ms:
                skipped.append(y)
                logger.info(f"merge: {y} has no members left: not built ({'; '.join(wanted[y])})")
                continue
            base, src = claims.claim_member(ms)
            if base is not None:
                recid = cfgs.split_uri(cfgs.split_qua(base)[0])[1]
                internal.setdefault(src["name"], []).append(recid)
            else:
                base = self.external_base(ms, prefs)
                # the references pass reports a cluster it finds no record for
                refs.append(f"{self.REF_DISTANCE}|{y}|{base or sorted(ms)[0]}")
                if base is None:
                    no_base.append(y)
                    logger.warning(f"merge: {y}: no member's record is in its recordcache; "
                                   f"the references pass will report it")
            clusters.append((y, base))
            logger.info(f"merge: {y} from {base or '(no base record)'}: {'; '.join(wanted[y])}")

        self.work.write_merge_list(clusters)
        write_lines(references_path(cfgs, self.work.path), refs)
        ordered = {name: sorted(set(internal[name])) for name in cfgs.internal if name in internal}
        n_int = sum(len(v) for v in ordered.values())
        logger.info(f"merge: {len(clusters)} cluster(s) to build, {n_int} from an internal record "
                    f"({', '.join(f'{k} {len(v)}' for k, v in ordered.items()) or 'none'}), "
                    f"{len(refs)} from an external one; {len(skipped)} with no members left")
        return {"internal": ordered, "external": len(refs), "yuids": [y for y, _b in clusters],
                "no_base": no_base, "skipped": skipped}

    def affected(self):
        """``{yuid: [reason, ...]}``: the clusters to build again (see the
        module's docstring), in the order found, with those an earlier
        attempt listed. The reference graph is asked only when there are
        absorbed YUIDs."""
        work = self.work
        identity = work.read(work.IDENTITY)
        absorbed = identity.get("absorbed") or {}
        out = {}

        def add(y, why):
            reasons = out.setdefault(y, [])
            if why not in reasons:
                reasons.append(why)

        for y in identity.get("changed_clusters") or {}:
            add(y, "cluster changed")
        changed = work.read(work.CHANGES, missing={}).get("changed") or {}
        for _key, y in self.yuids_of(self.changed_record_keys(changed)):
            add(y, "record changed")
        for y in work.clusters_left(identity):
            add(y, "member deleted")
        for old, new in sorted(absorbed.items()):
            for ref in self.graph.inbound(old):
                if ref not in absorbed:
                    add(ref, f"references {old}, absorbed into {new}")
        for y in work.built():
            add(y, "listed by an earlier attempt")
        # an absorbed YUID is the cascade's to delete, never built
        return {y: why for y, why in out.items() if y and y not in absorbed}

    def changed_record_keys(self, changed):
        """The ``##qua`` keys of the changed records (``{source:
        [identifier]}``): each record's class from its recordcache row (the
        update's reconcile mapped it again), else every class in
        ``ok_record_types`` (`member_keys`)."""
        keys = []
        for source, idents in changed.items():
            cfg = self.cfgs.internal.get(source)
            if cfg is None:
                logger.warning(f"changes.json names {source}, not an internal source: its "
                               f"records are not merged")
                continue
            rcache = cfg["recordcache"]
            for ident in idents:
                rec = rcache[ident]
                typ = None
                if isinstance(rec, dict) and isinstance(rec.get("data"), dict):
                    typ = rec["data"].get("type")
                keys.extend(self.member_keys(source, ident, f"{cfg['namespace']}{ident}", typ))
        return keys

    def pref_order(self):
        """The external namespaces in ``merge_order`` (those with one), as
        `merge_slice` orders them for the references pass's base record."""
        order = sorted([(x["namespace"], x.get("merge_order", -1))
                        for x in self.cfgs.external.values()], key=lambda x: x[1])
        return [x[0] for x in order if x[1] >= 0]

    def external_base(self, members, prefs):
        """The member the references pass would build `members` from: the
        first, by `prefs` then sorted, whose record is in its recordcache;
        None when none is."""
        for pref in prefs:
            for eq in sorted(members):
                if pref not in eq:
                    continue
                try:
                    (src, recid) = self.cfgs.split_uri(eq)
                except (TypeError, ValueError):
                    continue
                if recid in src["recordcache"]:
                    return eq
        return None

    @classmethod
    def update_record(cls, work):
        return {"counts": {"clusters_built": len(work.merge_list())}}
