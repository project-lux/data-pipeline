import logging
from lux_pipeline.process.base.index_loader import LmdbIndexLoader

from .equivalents import external_equivalents

logger = logging.getLogger("lux_pipeline")


class LCIndexLoader(LmdbIndexLoader):
    def acquire_record(self, record):
        if "data" in record:
            rec = record["data"]

        if "@id" in rec and rec["@id"].startswith("/authorities/"):
            ident = rec["@id"].rsplit("/", 1)[1]
            topid = f"{self.namespace}{ident}"
        elif "@context" in rec and type(rec["@context"]) == dict:
            topid = rec["@context"]["about"]
            ident = topid.rsplit("/", 1)[-1]
        else:
            ident = rec["identifier"]
            topid = f"{self.namespace}{ident}"
        if len(rec.keys()) == 1 and "value" in rec:
            rec["@graph"] = rec["value"]
            del rec["value"]

        nodes = {}
        for node in rec["@graph"]:
            try:
                nodes[node["@id"]] = node
            except:
                pass
        try:
            new = self.mapper.reconstitute(nodes[topid], nodes)
        except:
            return None
        if "@type" in new:
            for bad_type in self.mapper.ignore_types:
                if bad_type in new["@type"]:
                    # Trash it
                    return None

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
