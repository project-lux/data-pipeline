"""An update's identify: apply its assertions to the live idmap
(docs/incremental-update-spec.md, "Step 3").

`apply_assertions` reads the assertion logs the update's reconcile wrote in
its work directory (``P/work/assertions-*.tsv``) and the deleted members
its changes step resolved (``deleted.json``), and hands both to
`IdentityResolver.apply_incremental`: deleted members out of their
clusters, the run's clusters expanded with the live clusters they touch,
each assigned the YUID most of its members held (a new one only where
none held any), written with `assign_bulk`. The idmap is written through
`assign_bulk` and `delete` alone; no YUID leaves the registry and no
cluster is split. What happened is ``P/work/identity.json``, which the
later steps (merge, cascade: PR 5b) read.

Not `resolve_identity`: that resolves the whole map from a complete
assertion set and then records presence; this applies a partial set to
a live map, presence steps off. No snapshot is made: every write to the
map discards it, and an update's merge reads the live map.
"""

import glob
import logging
import os

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.process.update.changes import read_json, write_json

logger = logging.getLogger("lux_pipeline")

IDENTITY_FILE = "identity.json"
# what a rerun keeps from an earlier attempt's identity.json: the map
# already says it, so the rerun does not see it again
KEPT = ("absorbed", "deleted_members")


def assertion_files(work_dir):
    """The update's assertion logs, ``<work_dir>/assertions-*.tsv``, sorted."""
    return sorted(glob.glob(os.path.join(glob.escape(work_dir), "assertions-*.tsv")))


def read_previous(path):
    """An earlier attempt's ``identity.json``, or ``{}``."""
    if not os.path.exists(path):
        return {}
    try:
        return read_json(path)
    except (OSError, ValueError) as e:
        logger.warning(f"{path} could not be read ({e}): not kept")
        return {}


def with_previous(result, before):
    """`result` with what an earlier attempt (`before`) recorded kept: its
    absorbed YUIDs, deleted members, new YUIDs and changed clusters (the
    map already holds them, so this attempt finds them unchanged); a
    cluster this attempt lists, or absorbed since, is this attempt's."""
    result = dict(result)
    for key in KEPT:
        merged = dict(before.get(key) or {})
        merged.update(result[key])
        result[key] = merged
    result["new_yuids"] = sorted(set(before.get("new_yuids") or ()) | set(result["new_yuids"]))
    changed = {y: m for y, m in (before.get("changed_clusters") or {}).items()
               if y not in result["absorbed"]}
    changed.update(result["changed_clusters"])
    result["changed_clusters"] = changed
    return result


def apply_assertions(cfgs, idmap, work_dir, deleted):
    """Apply the update's assertions in `work_dir` and its `deleted`
    members (``[{qua, yuid, members_left}]``) to `idmap`; write and return
    ``identity.json``: ``{"changed_clusters": {yuid: [members]},
    "touched": n, "clusters": {...} (when few), "absorbed": {old: new},
    "deleted_members": {qua: yuid}, "new_yuids": [...], "refused": n,
    "stats": {...}, "state": "applied"}`` (`apply_incremental`).

    The file is written first with ``"state": "applying"`` just before
    the map is (what is about to change is known by then), so an attempt
    that fails part way through its writes leaves the clusters it was
    changing listed. A rerun on the same files changes nothing in the
    map and finds those clusters unchanged; it keeps what the earlier
    attempt's file recorded (`with_previous`)."""
    path = os.path.join(work_dir, IDENTITY_FILE)
    before = read_previous(path)

    def before_write(planned):
        write_json(path, dict(with_previous(planned, before), state="applying"))

    resolver = IdentityResolver(cfgs, idmap, work_dir=work_dir, files=assertion_files(work_dir))
    result = with_previous(resolver.apply_incremental(deleted, before_write=before_write), before)
    result["state"] = "applied"
    write_json(path, result)
    return result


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
