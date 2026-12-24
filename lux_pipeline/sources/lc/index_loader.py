import logging
from lux_pipeline.process.base.index_loader import IndexLoader

from .equivalents import external_equivalents

logger = logging.getLogger("lux_pipeline")


class LCIndexLoader(IndexLoader):
    def acquire_record(self, record):
        # the record as the mapper reads it
        root = self.mapper.graph_root(record)
        if root is None:
            return None
        ident, new = root

        # NOTE - the externallinks file is merged in loader,
        #        so is present in the datacache already

        return {"data": new, "identifier": ident}

    def extract_names(self, rec):
        vals = {}
        prefs = rec.get("madsrdf:authoritativeLabel", [])
        if type(prefs) == str:
            prefs = {"@value": prefs}
        if type(prefs) == dict:
            prefs = [prefs]
        for p in prefs:
            if type(p) is str:
                val = p
            elif type(p) is dict:
                val = p["@value"]
            else:
                logger.warning(f"Got weird prefLabel {p} in {rec.get('@id', '???')}")
                continue
            vals[val] = 1
        return vals

    def extract_uris(self, rec):
        # the same URIs the mapper makes equivalents: lc/equivalents.py
        return external_equivalents(rec.get("madsrdf:identifiesRWO", []),
                                    rec.get("madsrdf:hasExactExternalAuthority", []),
                                    rec.get("madsrdf:hasCloseExternalAuthority", []))
