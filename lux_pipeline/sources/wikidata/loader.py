import logging
from lux_pipeline.process.base.loader import Loader
from .fetcher import WdFetcher
from .base import WdConfigManager

logger = logging.getLogger("lux_pipeline")

class WdLoader(WdFetcher, WdConfigManager, Loader):
    """The entity dump: one JSON array, an entity per line
    (``arraylines.gz/json``, the source's ``dumpFileType``), each stored as
    the fetcher stores one (`WdFetcher.post_process`)."""

    # the identifier index (an authority's identifier -> the Q id with it)
    # is written as the dump is loaded, not read from the datacache again
    index_rows = ("reconcile_id",)

    def __init__(self, config):
        WdConfigManager.__init__(self, config)
        WdFetcher.__init__(self, config)
        Loader.__init__(self, config)
        self._modified = None

    def post_process_json(self, js, identifier):
        """An item as the datacache keeps it; a property is dropped. When
        Wikidata last changed it is noted for `make_json`."""
        if js.get("type") == "property":
            return None
        # whole seconds, and without the Z every cache stores the time as it is
        self._modified = (js.get("modified") or "").rstrip("Z") or None
        return self.post_process(js, identifier)

    def make_json(self, path, comp, parent):
        """As the base class, with the record's time: when Wikidata last
        changed it, which the harvest compares (harvester.py)."""
        self._modified = None
        record = super().make_json(path, comp, parent)
        if record is not None:
            record["record_time"] = self._modified
        return record

    def index_entries(self, record):
        """The identifier index's rows: ``<prefix>:<identifier>`` -> Q id,
        for each authority the item names. (Different-from pairs are not
        written here: the wikidata_differents artifact asks Wikidata's
        SPARQL endpoint for them.)"""
        sames, _ = self.process_equivs({'data': record["data"]})
        return [("reconcile_id", sx, sy) for sx, sy in sames]
