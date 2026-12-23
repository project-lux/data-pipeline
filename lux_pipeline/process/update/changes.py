"""An update's change set: `lux update`'s first step (docs/incremental.md,
docs/incremental-update-spec.md "Step 1").

`ChangesStep` takes every internal source's change log
(`process/change_log.py`, `ChangeLog.take`, with the files an earlier
update took and did not finish, `ChangeLog.taken`), folds the entries per
record (the last change wins), resolves each deleted record's member key
against the live idmap, and writes what the later steps read into the
update's work directory ``P/work``:

    changes.json   {"changed": {source: [identifier, ...]},
                    "deleted": {source: [{identifier, uri, type}, ...]},
                    "taken": [path, ...], "external": {source: entries},
                    "counts": {source: {"changed": n, "deleted": n}}}
    deleted.json   [{qua, yuid, members_left: [...]}, ...]

External sources' logs are taken and moved to ``changes/done/`` unread,
with a count logged: version 1 acts only on internal records. A deleted
record the map does not hold is an ``identity`` event (``failure:
delete_unknown``) and is dropped.

Nothing is written to the idmap or the caches. When the change set is not
empty, the reference queues are emptied (`ReconcileManager.
clear_reference_queues`) for the update's reconcile. The taken internal
files stay taken until the update's last step moves them to done, so a
failed update is taken up again by the next; a change set with nothing to
do moves them to done at once.
"""

import logging

from lux_pipeline.log import event
from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.update.base import UpdateStep

logger = logging.getLogger("lux_pipeline")


def fold(entries):
    """The last change of each record: `entries` are ``(n, entry)`` in the
    order they were read (file by file, line by line); sorted by their
    ``time`` with that order breaking ties (an entry with no time sorts
    first). Returns ``(changed, deleted)``: the identifiers created or
    updated last, in order, and ``{identifier: {identifier, uri, type}}``
    for those deleted last, a delete's missing ``uri`` / ``type`` taken
    from an earlier entry of the same record."""
    ordered = sorted(entries, key=lambda ne: (str(ne[1].get("time") or ""), ne[0]))
    last = {}
    known = {}
    for _n, e in ordered:
        ident = e.get("identifier")
        if ident is None or e.get("change") not in ("create", "update", "delete"):
            logger.warning(f"change log entry with no identifier or change, skipped: {e}")
            continue
        ident = str(ident)
        if e.get("uri") or e.get("type"):
            k = known.setdefault(ident, {})
            if e.get("uri"):
                k["uri"] = e["uri"]
            if e.get("type"):
                k["type"] = e["type"]
        last.pop(ident, None)       # re-insert: dict order is the last change's
        last[ident] = e
    changed, deleted = [], {}
    for ident, e in last.items():
        if e["change"] == "delete":
            k = known.get(ident, {})
            deleted[ident] = {"identifier": ident, "uri": e.get("uri") or k.get("uri"),
                              "type": e.get("type") or k.get("type")}
        else:
            changed.append(ident)
    return changed, deleted


class ChangesStep(UpdateStep):
    """Take the change logs, fold them, resolve the deletes and write
    ``changes.json`` and ``deleted.json``. `label` names the files taken:
    the time now unless given."""

    name = "changes"
    # what the update's record says of the logs until its export is done
    TAKEN_NOTE = ("the taken change-log files stay in <data_dir>/changes/ until the "
                  "update's export step, its last, has written its files and moves them "
                  "to done/; an update that stops before then leaves them for the next "
                  "to take up again")

    def __init__(self, cfgs, work, label=None, **kw):
        super().__init__(cfgs, work, **kw)
        self.label = label or self.work.time_label()
        self.log = ChangeLog(cfgs)

    def run(self):
        """Returns the ``changes.json`` data plus ``"deleted_members"``
        (how many keys ``deleted.json`` lists) and ``"nothing_to_do"``."""
        external = self.external_done()
        changed, deleted, taken, counts = self.internal_changes()
        resolved = self.resolve_deleted(deleted)
        data = {"changed": changed, "deleted": deleted, "taken": taken, "external": external,
                "counts": counts, "label": self.label}
        self.work.write(self.work.CHANGES, data)
        self.work.write(self.work.DELETED, resolved)

        nothing = not changed and not resolved
        if nothing:
            for path in taken:
                self.log.done(path)
            logger.info("nothing to do: no changed internal record and no deleted record the "
                        "idmap holds" + (f"; {len(taken)} change log file(s) moved to done"
                                         if taken else ""))
        else:
            self.clear_queues()
        return {**data, "deleted_members": len(resolved), "nothing_to_do": nothing}

    def take(self, source):
        """Take `source`'s change log under the label (``_2``, ``_3``...
        added when an earlier attempt took one under it: they sort after
        it, as `ChangeLog.taken` lists them) and return every file of the
        source taken and not done, oldest first: this run's and any an
        earlier update left."""
        n, name = 1, self.label
        while True:
            try:
                self.log.take(source, name)
                break
            except FileExistsError:
                n += 1
                name = f"{self.label}_{n}"
        return self.log.taken(source)

    def external_done(self):
        """Take the external sources' logs and move them to done, counting
        their entries: ``{source: entries}``."""
        external = {}
        for source in sorted(self.cfgs.external):
            n = 0
            for path in self.take(source):
                n += sum(1 for _ in self.log.entries(path))
                self.log.done(path)
            if n:
                external[source] = n
                logger.info(f"{source}: {n} change(s) of an external source not acted on "
                            f"(version 1 updates internal records only); moved to done")
        return external

    def internal_changes(self):
        """Take the internal sources' logs and fold each: ``(changed,
        deleted, taken, counts)`` as ``changes.json`` has them."""
        changed, deleted, taken, counts = {}, {}, [], {}
        for source in sorted(self.cfgs.internal):
            paths = self.take(source)
            if not paths:
                continue
            taken.extend(paths)
            entries = list(enumerate(e for path in paths for e in self.log.entries(path)))
            ch, de = fold(entries)
            if ch:
                changed[source] = ch
            if de:
                deleted[source] = list(de.values())
            counts[source] = {"entries": len(entries), "changed": len(ch), "deleted": len(de)}
            logger.info(f"{source}: {len(entries)} change log entries from {len(paths)} "
                        f"file(s): {len(ch)} changed record(s), {len(de)} deleted")
        return changed, deleted, taken, counts

    def resolve_deleted(self, deleted):
        """``[{qua, yuid, members_left}]`` for the deleted records the live
        map holds (`deleted` is ``{source: [{identifier, uri, type}]}``),
        their YUIDs and their clusters' other members read now. One the
        map does not hold is an ``identity`` event, ``failure:
        delete_unknown``, and is left out."""
        out = []
        for source, entries in deleted.items():
            for entry in entries:
                ident, uri, typ = entry["identifier"], entry.get("uri"), entry.get("type")
                found = [k for k, _y in self.yuids_of(self.member_keys(source, ident, uri, typ))]
                if not found:
                    event("identity", f"deleted record {source}:{ident} is not in "
                               f"the idmap: nothing to take out of a cluster",
                          failure="delete_unknown", source=source,
                          identifier=ident, uri=uri, type=typ)
                    continue
                for qua in found:
                    yuid, members = self.cluster_of(qua)
                    if yuid is None:
                        continue
                    out.append({"qua": qua, "yuid": yuid,
                                "members_left": sorted(m for m in members if m != qua)})
        return out

    def clear_queues(self):
        """Empty the reference queues for the update's reconcile."""
        from lux_pipeline.process.tasks.reconcile_task import ReconcileManager
        ReconcileManager(self.cfgs, 1).clear_reference_queues()

    # --- the records ---------------------------------------------------------

    def own_record(self, result):
        return {"counts": result["counts"], "external": result["external"],
                "nothing_to_do": result["nothing_to_do"]}

    @classmethod
    def update_record(cls, work):
        data, deleted = work.read(work.CHANGES), work.read(work.DELETED)
        sizes = {src: {"changed": len(data["changed"].get(src) or ()),
                       "deleted": len(data["deleted"].get(src) or ())}
                 for src in sorted(set(data["changed"]) | set(data["deleted"]))}
        return {"changes": sizes, "external_changes": data.get("external") or {},
                "counts": {"changed": sum(s["changed"] for s in sizes.values()),
                           "deleted": sum(s["deleted"] for s in sizes.values()),
                           "deleted_members": len(deleted)},
                "change_logs": {"taken": data.get("taken") or [], "note": cls.TAKEN_NOTE}}

    @classmethod
    def nothing_more(cls, work):
        return not work.read(work.CHANGES)["changed"] and not work.read(work.DELETED)
