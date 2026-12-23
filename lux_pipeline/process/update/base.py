"""What the steps of an update have in common, `UpdateStep` (docs/update.md,
docs/incremental-update-spec.md).

The steps are `ChangesStep`, `IdentifyStep`, `MergeStep`, `CascadeStep` and
`ExportStep`, a module each; `steps.STEPS` lists them. Reconcile is `lux
reconcile --work-dir`, which has no class here. `cli/update.py` runs them
and asks each what the records of the run should say.
"""

import logging

from lux_pipeline.process.identity_resolver import live_cluster
from lux_pipeline.process.reference_manager import RecordGraph
from lux_pipeline.process.update.work import WorkDir
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.storage.idmap.abstract import AbstractIdmap
from lux_pipeline.storage.idmap.strict import strict_get_multi

logger = logging.getLogger("lux_pipeline")


def uuid_of(yuid):
    """The merged recordcache's key for `yuid`: its last path segment."""
    return yuid.rsplit("/", 1)[-1]


class UpdateStep:
    """One step of an update: `run` does it, from what the earlier steps
    left in `work` and the live dataset, and writes its result there.
    `idmap` and `graph` (a `ReferenceGraph`) are the configuration's
    unless given; each is opened when first asked for."""

    # the step's name, as `lux update --step` has it
    name = None
    # keys a strict lookup of the identity map asks at a time
    CHUNK = 1000
    # merged records read at a time
    ROWS = 500

    def __init__(self, cfgs, work, idmap=None, graph=None):
        self.cfgs = cfgs
        self.work = work if isinstance(work, WorkDir) else WorkDir(work)
        self._idmap = idmap
        self._graph = graph

    def run(self):
        """Do the step; returns its result."""
        raise NotImplementedError

    def own_record(self, result):
        """What the record of the step's own run says of `result`."""
        return {}

    @classmethod
    def update_record(cls, work):
        """What the update's record says once the step is done, read from
        `work`: fields of the record, ``counts`` and ``change_logs``
        added to what it has."""
        return {}

    @classmethod
    def nothing_more(cls, work):
        """Whether the step left the later ones nothing to do."""
        return False

    # --- the dataset -------------------------------------------------------

    @property
    def idmap(self):
        if self._idmap is None:
            self._idmap = self.cfgs.get_idmap()
        return self._idmap

    @property
    def graph(self):
        if self._graph is None:
            from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
            self._graph = ReferenceGraph(self.cfgs)
        return self._graph

    @property
    def merged(self):
        """The merged recordcache."""
        return self.cfgs.results["merged"]["recordcache"]

    # Every read of the identity map is strict: a query that fails raises,
    # where it would otherwise read as a key with no YUID.

    def yuids_of(self, keys):
        """``(key, yuid)`` of each of the ``##qua`` `keys` the live map
        holds, in order."""
        for chunk in in_batches(keys, self.CHUNK):
            got = strict_get_multi(self.idmap, chunk)
            for k in chunk:
                y = got.get(k)
                if isinstance(y, str) and y:
                    yield k, y

    def members_of(self, yuids):
        """``{yuid: set of members}`` in the live map now; update tokens
        are not members, a YUID with none maps to an empty set."""
        out = {}
        for chunk in in_batches(yuids, self.CHUNK):
            got = strict_get_multi(self.idmap, chunk)
            for y in chunk:
                ms = got.get(y)
                out[y] = {m for m in (ms if isinstance(ms, (set, frozenset, list, tuple)) else ())
                          if isinstance(m, str) and not AbstractIdmap.is_token(m)}
        return out

    def cluster_of(self, qua):
        """``(yuid, members)`` of the live cluster holding `qua`, the YUID
        None when the map does not hold it (`live_cluster`)."""
        return live_cluster(self.idmap, qua)

    def member_keys(self, source, identifier, uri=None, typ=None):
        """The ``##qua`` keys an internal record may have in the map: its
        `uri` and `typ` (`Config.make_qua`); with no `uri` (a delete of a
        record never harvested), or a `typ` that is not a record type, the
        source's namespace plus the identifier with every class in
        ``ok_record_types``."""
        if uri and typ:
            try:
                return [self.cfgs.make_qua(uri, typ)]
            except ValueError:
                pass
        if not uri:
            uri = self.cfgs.internal[source]["namespace"] + identifier
        return list(dict.fromkeys(self.cfgs.make_qua(uri, cls)
                                  for cls in self.cfgs.ok_record_types))

    def merged_rows(self, yuids):
        """``(yuid, row)`` of each YUID, in order, from the merged
        recordcache; row None when there is none."""
        for chunk in in_batches(yuids, self.ROWS):
            got = self.merged.get_multi([uuid_of(y) for y in chunk])
            for y in chunk:
                row = got.get(uuid_of(y))
                yield y, row if isinstance(row, dict) and isinstance(row.get("data"), dict) \
                    else None

    def graph_lines(self, yuids):
        """``{yuid: lines}``: the reference-graph lines of each built
        record, read back from the merged recordcache (`RecordGraph`); a
        YUID with no merged record, or one whose ``id`` is another YUID,
        is left out."""
        records = RecordGraph(self.cfgs)
        out = {}
        for y, row in self.merged_rows(yuids):
            if row is None:
                continue
            data = row["data"]
            if data.get("id") != y:
                logger.warning(f"{self.name}: the merged record under {uuid_of(y)} is "
                               f"{data.get('id')}, not {y}: left as the graph has it")
                continue
            out[y], _skipped = records.triples(data)
        return out
