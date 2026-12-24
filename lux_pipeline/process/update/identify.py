"""An update's identify: apply its assertions to the live idmap
(docs/incremental-update-spec.md, "Step 3").

`IdentifyStep` reads the assertion logs the update's reconcile wrote in
its work directory (``P/work/assertions-*.tsv``) and the deleted members
its changes step resolved (``deleted.json``), and hands both to
`IdentityResolver.apply_incremental`: deleted members out of their
clusters, the run's clusters expanded with the live clusters they touch,
each assigned the YUID most of its members held (a new one only where
none held any), written with `assign_bulk`. The idmap is written through
`assign_bulk` and `delete` alone; no YUID leaves the registry and no
cluster is split. What happened is ``P/work/identity.json``, which the
later steps (merge, cascade) read.

Not `resolve_identity`: that resolves the whole map from a complete
assertion set and then records presence; this applies a partial set to
a live map, presence steps off. No snapshot is made: every write to the
map discards it, and an update's merge reads the live map.
"""

import logging

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.process.reference_manager import ReferenceManager
from lux_pipeline.process.update.base import UpdateStep

logger = logging.getLogger("lux_pipeline")


class IdentifyStep(UpdateStep):
    """Apply the update's assertions and its deleted members to the idmap
    and write ``identity.json``, then fold the metatypes its reconcile
    found into the build's file."""

    name = "identify"
    # what a rerun keeps from an earlier attempt's identity.json: the map
    # already says it, so the rerun does not see it again
    KEPT = ("absorbed", "deleted_members")

    def run(self):
        result = self.apply()
        for line in self.report_lines(result):
            logger.info(line)
        # where a build's tail merges the metatypes: the update's slices
        # folded into the build's file, its entries kept
        ReferenceManager(self.cfgs, self.idmap, work_dir=self.work.path).merge_metatypes(
            into_existing=True)
        return result

    def apply(self):
        """Write the map and ``identity.json``, and return it:
        ``{"changed_clusters": {yuid: [members]}, "touched": n,
        "clusters": {...} (when few), "absorbed": {old: new},
        "deleted_members": {qua: yuid}, "new_yuids": [...], "refused": n,
        "stats": {...}, "state": "applied"}`` (`apply_incremental`).

        The file is written first with ``"state": "applying"`` just before
        the map is (what is about to change is known by then), so an
        attempt that fails part way through its writes leaves the clusters
        it was changing listed. A rerun on the same files changes nothing
        in the map and finds those clusters unchanged; it keeps what the
        earlier attempt's file recorded (`with_previous`)."""
        work = self.work
        before = self.previous()

        def before_write(planned):
            work.write(work.IDENTITY, dict(self.with_previous(planned, before), state="applying"))

        resolver = IdentityResolver(self.cfgs, self.idmap, work_dir=work.path,
                                    files=work.assertion_files())
        result = resolver.apply_incremental(work.read(work.DELETED, missing=[]),
                                            before_write=before_write)
        result = self.with_previous(result, before)
        result["state"] = "applied"
        work.write(work.IDENTITY, result)
        return result

    def previous(self):
        """An earlier attempt's ``identity.json``, or ``{}``."""
        try:
            return self.work.read(self.work.IDENTITY, missing={})
        except (OSError, ValueError) as e:
            logger.warning(f"{self.work.file(self.work.IDENTITY)} could not be read ({e}): "
                           f"not kept")
            return {}

    def with_previous(self, result, before):
        """`result` with what an earlier attempt (`before`) recorded kept:
        its absorbed YUIDs, deleted members, new YUIDs and changed clusters
        (the map already holds them, so this attempt finds them unchanged);
        a cluster this attempt lists, or absorbed since, is this attempt's."""
        result = dict(result)
        for key in self.KEPT:
            result[key] = {**(before.get(key) or {}), **result[key]}
        result["new_yuids"] = sorted(set(before.get("new_yuids") or ())
                                     | set(result["new_yuids"]))
        changed = {y: m for y, m in (before.get("changed_clusters") or {}).items()
                   if y not in result["absorbed"]}
        changed.update(result["changed_clusters"])
        result["changed_clusters"] = changed
        return result

    @staticmethod
    def report_lines(result):
        """The lines the step logs for `result`."""
        stats = result.get("stats") or {}
        return [f"{len(result['changed_clusters'])} cluster(s) to merge again "
                f"(of {result.get('touched', 0)} touched), "
                f"{len(result['new_yuids'])} new YUID(s), {len(result['absorbed'])} absorbed, "
                f"{len(result['deleted_members'])} deleted member(s) taken out, "
                f"{result['refused']} link(s) refused (errors/diffs-driver.jsonl)",
                f"idmap: {stats.get('set', 0)} member(s) assigned, {stats.get('moved', 0)} moved, "
                f"{stats.get('unchanged', 0)} unchanged"]

    @classmethod
    def update_record(cls, work):
        ident = work.read(work.IDENTITY)
        return {"counts": {"clusters": len(ident.get("changed_clusters") or {}),
                           "touched": ident.get("touched", 0),
                           "new_yuids": len(ident.get("new_yuids") or ()),
                           "absorbed": len(ident.get("absorbed") or {}),
                           "refused": ident.get("refused", 0)}}
