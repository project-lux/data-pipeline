import logging
from lux_pipeline.process.base.reconciler import LmdbReconciler

logger = logging.getLogger("lux_pipeline")

class GlobalReconciler(LmdbReconciler):
    """Same-as (``uri``) and different-from (``diffs``) partners of a
    record's id and equivalents, from the ``pairs`` store
    (`artifacts.stores.pairs`). With no ``pairs`` record there are none
    (the merged source's old global indexes went with differentDbPath)."""

    def __init__(self, config):
        super().__init__(config)
        from lux_pipeline.artifacts.stores.pairs import PairsStore
        self._has_store = PairsStore.configured(self.configs)
        if not self._has_store:
            logger.warning("No pairs artifact: no same-as or different-from pairs")

    def diff_origin(self, a, b):
        """Where the store's different-from pair `a`, `b` came from, as
        text, or None (`PairsStore.origin_text`)."""
        if not getattr(self, "_has_store", False):
            return None
        from lux_pipeline.artifacts.stores.pairs import PairsStore
        return PairsStore.origin_text(self.configs, "diffs", a, b)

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
            from lux_pipeline.artifacts.stores.pairs import PairsStore
            store = PairsStore.opened(self.configs)
            if store is not None:
                which = "equivs" if reconcileType == "uri" else "diffs"
                ids = [i for i in ids if isinstance(i, str) and i]
                for partners in store.partners(which, ids).values():
                    vals.update(partners)
        return vals
