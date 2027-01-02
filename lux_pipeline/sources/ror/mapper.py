import re

from lux_pipeline.process.base.mapper import Mapper
from cromulent import model, vocab


class RorMapper(Mapper):
    # the external ids that are equivalents: ISNI is not a configured
    # source, so its URIs are kept through other_external_matches
    EXTERNAL_ID_NAMESPACES = {
        "isni": "http://isni.org/isni/",
        "wikidata": "http://www.wikidata.org/entity/",
    }
    # what such an id must be (an ISNI once its spaces are removed): anything
    # else would become a URI that joins unrelated records into a cluster
    EXTERNAL_ID_FORMATS = {
        "isni": re.compile(r"[0-9]{15}[0-9X]"),
        "wikidata": re.compile(r"Q[1-9][0-9]*"),
    }

    def __init__(self, config):
        Mapper.__init__(self, config)

    def guess_type(self, data):
        # every ROR record is an organisation
        return model.Group

    def transform(self, record, rectype, reference=False):
        # Maps the v2 schema (names, locations, links as objects), as in the
        # data dump; v1 shapes (name, labels, addresses, links as strings)
        # are converted first
        rec = record["data"]

        if "name" in rec and not "names" in rec:
            rec["names"] = [rec["name"]]
            del rec["name"]
        if "labels" in rec:
            if not "names" in rec:
                rec["names"] = []
            for l in rec["labels"]:
                n = {"value": l["label"], "types": []}
                if "iso639" in l:
                    n["lang"] = l["iso639"]
                rec["names"].append(n)

        if not rectype:
            rectype = "Group"
        if rectype and rectype != "Group":
            return None
        elif not "names" in rec or not rec["names"]:
            return None

        top = model.Group(ident=rec["id"])
        for n in rec["names"]:
            if type(n) == str:
                n = {"value": n, "types": ["ror_display"]}
            if "ror_display" in n["types"]:
                nm = vocab.PrimaryName(content=n["value"])
            elif not "alias" in n["types"]:
                nm = model.Name(content=n["value"])
            else:
                continue
            if "lang" in n and n["lang"] in self.process_langs:
                nm.language = self.process_langs[n["lang"]]
            top.identified_by = nm

        if "established" in rec and rec["established"]:
            fmn = model.Formation()
            ts = model.TimeSpan()
            b = rec["established"]  # year as int
            ts.begin_of_the_begin = f"{b}-01-01T00:00:00"
            ts.end_of_the_end = f"{b}-12-31T23:59:59"
            ts.identified_by = vocab.DisplayName(content=f"{b}")
            fmn.timespan = ts
            top.formed_by = fmn

        # types = classified_as, but need mapping for values:
        # Education, Healthcare, Company, Archive, Nonprofit, Government
        # Facility, Other

        if "addresses" in rec:
            rec["locations"] = rec["addresses"]
            del rec["addresses"]

        if "locations" in rec and rec["locations"]:
            for addr in rec["locations"]:
                if "geonames_id" in addr:
                    gn = addr["geonames_id"]
                    top.residence = model.Place(ident=f"https://sws.geonames.org/{gn}")

        if "links" in rec:
            # home page
            for l in rec["links"]:
                if type(l) == str:
                    l = {"type": "website", "value": l}
                if l["type"] == "website":
                    lo = model.LinguisticObject(label="Website Text")
                    do = vocab.WebPage(label="Website")
                    ap = model.DigitalObject(ident=l["value"])
                    do.access_point = ap
                    lo.digitally_carried_by = do
                    top.subject_of = lo

        exts = rec.get("external_ids")
        if isinstance(exts, dict):
            # v1: keyed by type ("ISNI": {"preferred": ..., "all": [...]})
            exts = [dict(v, type=k) for k, v in exts.items() if isinstance(v, dict)]
        for ext in exts if isinstance(exts, list) else []:
            ident = self.external_id(ext)
            if ident:
                top.equivalent = model.Group(ident=ident)

        # Relationships
        if "relationships" in rec and rec["relationships"]:
            for rel in rec["relationships"]:
                if "type" in rel and rel["type"].lower() == "parent":
                    top.member_of = model.Group(ident=rel["id"], label=rel["label"])

        data = model.factory.toJSON(top)
        recid = record["identifier"]
        return {"identifier": recid, "data": data, "source": "ror"}

    def external_id(self, ext):
        """The URI of an ISNI or Wikidata entry of ``external_ids`` (the
        dump, v2, writes the types in lower case; v1 "ISNI"), or None: its
        ``preferred`` value, else its ``all`` value when there is exactly
        one, and only when it has the id's format. ROR lists several
        Wikidata ids or ISNIs for some organisations, and each would join
        another record into the cluster."""
        if not isinstance(ext, dict) or not isinstance(ext.get("type"), str):
            return None
        typ = ext["type"].lower()
        if typ not in self.EXTERNAL_ID_NAMESPACES:
            return None
        value = ext.get("preferred")
        if not value:
            alls = ext.get("all")
            value = alls[0] if isinstance(alls, list) and len(alls) == 1 else None
        if not isinstance(value, str):
            return None
        # ISNIs without their spaces, as the VIAF mapper writes them
        value = value.replace(" ", "") if typ == "isni" else value.strip()
        if not self.EXTERNAL_ID_FORMATS[typ].fullmatch(value):
            return None
        return f"{self.EXTERNAL_ID_NAMESPACES[typ]}{value}"
