
import logging
from lux_pipeline.config import index_path
from lux_pipeline.process.base.reconciler import LmdbReconciler, TabLmdb, _UNOPENED

logger = logging.getLogger("lux_pipeline")

class GlobalReconciler(LmdbReconciler):
    """Same-as (``uri``) and different-from (``diffs``) partners of a
    record's id and equivalents, from the ``pairs`` store
    (`process.utils.pairs`); with no ``pairs`` record, from the merged
    source's old ``reconcile_id`` / ``differents`` indexes as they are."""

    def __init__(self, config):
        super().__init__(config)
        # the index opens on first use (LazyIndexes); only the configuration
        # is checked here so a fresh instance can be built before the index is
        from lux_pipeline.process.utils.pairs import has_store
        self._has_store = has_store(self.configs)
        if not self._has_store and not index_path(config, "reconcile_id"):
            logger.warning(f"No pairs artifact and no global equivalents index: no same-as pairs")

        # the differents index opens on first use too: opened here, it was
        # open in every process that built the merged source, and LMDB
        # refuses a second open of one environment in a process -- so
        # GlobalIndexLoader (lux sheets, build-differents --load) could not
        # open it to write
        self._diff_path = index_path(config, "differents", "")
        self._diff_index = _UNOPENED
        if not self._has_store and not self._diff_path:
            logger.warning(f"No pairs artifact and no global differents index: no different-from "
                           f"pairs")

    @property
    def diff_index(self):
        if self._diff_index is _UNOPENED:
            self._diff_index = None
            if self._diff_path:
                try:
                    self._diff_index = TabLmdb.open(self._diff_path, 'r', readahead=False, writemap=True)
                except Exception:
                    logger.warning(f"Could not open the global differents index {self._diff_path}")
        return self._diff_index

    @diff_index.setter
    def diff_index(self, value):
        self._diff_index = value

    def reconcile(self, record, reconcileType="uri"):

        if not reconcileType in ["uri", "diffs"]:
            # we'll get called with name from call_reconcilers
            # and harder to prevent than just return []
            return None

        if type(record) == str:
            ids = [record]
        else:
            try:
                ids = [x['id'] for x in record['data'].get('equivalent', [])]
                if 'id' in record['data']:
                    ids.append(record['data']['id'])
                else:
                    logger.warning(f"No id in {record}")
                    return []
            except:
                ids = None

        # Only have a map of uris, no types
        vals = set([])
        if ids and getattr(self, "_has_store", False):
            from lux_pipeline.process.utils.pairs import pairs_store
            store = pairs_store(self.configs)
            if store is not None:
                which = "equivs" if reconcileType == "uri" else "diffs"
                ids = [i for i in ids if isinstance(i, str) and i]
                for partners in store.partners(which, ids).values():
                    vals.update(partners)
                return vals
        idx = self.id_index if reconcileType == "uri" else self.diff_index
        if ids:
            for eq in ids:
                try:
                    s = idx[eq]
                except:
                    continue
                if s:
                    if type(s) in [set, list]:
                        vals.update(s)
                    elif type(s) == str:
                        vals.add(s)
        return vals