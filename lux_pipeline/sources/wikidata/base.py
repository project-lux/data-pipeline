# Process configs needed for multiple classes


import logging
import re
from lux_pipeline.process.base.component import Component

logger = logging.getLogger("lux_pipeline")

# Wikidata's query service over the live data, and the property an item's
# LUX record is given in (sources/wikidata/uploader.py)
SPARQL_ENDPOINT = "https://query-next.wikidata.org/sparql"
LUX_ID_PROPERTY = "P13591"
# a value of it as LuxIdPlanner writes one: ``<slug>/<uuid>``, the record's
# YUID after the prefix (its slug a record class's, ok_record_types)
LUX_ID = re.compile(r"[a-z]+/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

# Wikidata's identifier properties for other authorities, and the key prefix
# each one's values are indexed under (process_equivs: ``tgn:7000084`` ->
# the Wikidata item). NAMESPACE_PREFIXES is the inverse the reconciler uses
# to look up a record's equivalent URIs: keep the two in step (the PREF_MAP
# prefixes it has no namespace for are listed below it). A configured
# source's ``wikidata_property`` lists the properties here whose URIs fall
# in its namespace, and ``lux config check`` warns when they do not match
# (config_checks.SourceCheck.wikidata_problems).
PREF_MAP = {
    "P244": "lc",
    "P2163": "fast",
    "P214": "viaf",
    "P1014": "aat",
    "P245": "ulan",
    "P1667": "tgn",
    "P8902": "aspace",
    "P1566": "geonames",
    "P6766": "wof",
    "P846": "gbif",
    "P830": "eol",
    "P6944": "bionomia",
    "P243": "oclcnum",
    "P305": "lang",
    "P4801": "lcvoc",
    "P1149": "lcc",
    "P269": "idref",
    "P227": "gnd",
    "P213": "isni",
    "P6782": "ror",  # https://ror.org/00qb4ds53
    "P3430": "snac",  # https://snaccooperative.org/ark:/99166/{ident}
    "P496": "orcid",  # https://orcid.org/<ident>
    "P3763": "mimo",  # http://www.mimo-db.eu/InstrumentsKeywords/{ident}
    "P402": "osm",  # Open Street Map relation id
    "P349": "ndl",  # Japan
    "P5587": "snl",  # Sweden
    "P8714": "gadm",
    "P6108": "iiif",
    "P10283": "openalex",
    "P268": "bnf",  # 11888092r -> https://data.bnf.fr/ark:/12148/cb11888092r
    "P950": "bne",  # XX1719671 -> https://datos.bne.es/resource/XX1719671
    "P1584": "pleiades",  # 579885 -> https://pleiades.stoa.org/places/579885
}

# a record's equivalent URI (canonical) -> the PREF_MAP key it is looked up
# by: the URI with the namespace replaced by ``<prefix>:``
NAMESPACE_PREFIXES = {
    "http://id.worldcat.org/fast/": "fast",
    "http://vocab.getty.edu/aat/": "aat",
    "http://vocab.getty.edu/ulan/": "ulan",
    "http://vocab.getty.edu/tgn/": "tgn",
    "http://viaf.org/viaf/": "viaf",  # the canonical form (the viaf source's namespace)
    "https://viaf.org/viaf/": "viaf",
    "https://sws.geonames.org/": "geonames",
    "https://d-nb.info/gnd/": "gnd",
    "http://id.loc.gov/vocabulary/": "lcvoc",
    "https://id.loc.gov/vocabulary/": "lcvoc",
    "http://id.loc.gov/authorities/subjects/": "lc",
    "http://id.loc.gov/authorities/names/": "lc",
    "https://www.idref.fr/": "idref",
    "https://archives.yale.edu/agents/": "aspace",
    "http://isni.org/isni/": "isni",  # isni:0000 0005 0342 4893
    "https://www.gbif.org/species/": "gbif",
    "https://eol.org/pages/": "eol",
    "https://www.worldcat.org/oclc/": "oclcnum",
    "https://ror.org/": "ror",
    "https://snaccooperative.org/ark:/99166/": "snac",
    "https://orcid.org/": "orcid",
    "http://www.mimo-db.eu/InstrumentsKeywords/": "mimo",
    "http://id.ndl.go.jp/auth/ndlna/": "ndl",
    "http://id.ndl.go.jp/auth/ndlsh/": "ndl",
    "http://data.whosonfirst.org/": "wof",
    "https://libris.kb.se/": "snl",
    "https://bionomia.net/": "bionomia",
    "https://data.bnf.fr/ark:/12148/cb": "bnf",  # Wikidata's value is the id after cb
    "https://datos.bne.es/resource/": "bne",
    "https://pleiades.stoa.org/places/": "pleiades",
}
# Left out (2026-12-09): LC performance mediums (P8516), NSF awards (P11858)
# and Ringgold (P3500). None is a configured source or in
# other_external_matches, so `canonicalize` drops their URIs from every
# record's equivalents and no lookup could hit; the three tables also
# disagreed about them (lcpm / lcmp, two NSF paths, no P3500 here).
# PREF_MAP prefixes with no namespace here, so no record's equivalent is
# looked up by them: lang (P305, an IETF/BCP47 language tag, not a URI),
# lcc (P1149), osm (P402, an Open Street Map relation), gadm (P8714), iiif
# (P6108) and openalex (P10283).

# a property's value -> the equivalent URI the mapper gives the Wikidata
# record (made canonical later, as every equivalent is); P244 and P6766 are
# built in property_uri
EQUIVALENT_URIS = {
    "P2163": "http://id.worldcat.org/fast/{ident}",
    "P1014": "http://vocab.getty.edu/aat/{ident}",
    "P245": "http://vocab.getty.edu/ulan/{ident}",
    "P1667": "http://vocab.getty.edu/tgn/{ident}",
    "P214": "https://viaf.org/viaf/{ident}",
    "P1566": "https://sws.geonames.org/{ident}",
    "P227": "https://d-nb.info/gnd/{ident}",
    "P4801": "http://id.loc.gov/vocabulary/{ident}",
    "P268": "http://data.bnf.fr/ark:/12148/cb{ident}",
    "P3763": "http://www.mimo-db.eu/InstrumentsKeywords/{ident}",
    "P846": "https://www.gbif.org/species/{ident}",
    "P6782": "https://ror.org/{ident}",
    "P496": "https://orcid.org/{ident}",
    "P3430": "https://snaccooperative.org/ark:/99166/{ident}",
    "P950": "https://datos.bne.es/resource/{ident}",
    "P1584": "https://pleiades.stoa.org/places/{ident}",
    # NDL's names or its subject headings (ndlsh), the id not saying which:
    # the ndl_subject_redirects artifact renames the subjects (artifacts/ndl.py)
    "P349": "http://id.ndl.go.jp/auth/ndlna/{ident}",
}


def property_uri(prop, value, recid=None):
    """The equivalent URI for Wikidata's `value` of identifier property
    `prop` (`EQUIVALENT_URIS`; LC's P244 by its first letter, ``sh`` a
    subject and ``n`` a name; Who's On First's P6766 as its path), or None
    for a property or value it cannot make one of."""
    if not isinstance(value, str) or not value:
        return None
    if prop in EQUIVALENT_URIS:
        return EQUIVALENT_URIS[prop].format(ident=value)
    if prop == "P244":
        if value[0] == "s":
            return f"http://id.loc.gov/authorities/subjects/{value}"
        if value[0] == "n":
            return f"http://id.loc.gov/authorities/names/{value}"
        logger.debug(f"   --- unknown LC type: {value} in {recid}")
        return None
    if prop == "P6766":
        # https://data.whosonfirst.org/890/424/287/890424287.geojson
        chunks = []
        npid = value
        while npid:
            if len(npid) > 3:
                chunks.append(npid[:3])
                npid = npid[3:]
            else:
                chunks.append(npid)
                npid = ""
        return f"https://data.whosonfirst.org/{'/'.join(chunks)}/{value}.geojson"
    return None


class WdConfigManager(Component):
    def __init__(self, config):
        super().__init__(config)
        self.config = config
        self.configs = config["all_configs"]
        self.property_to_source = {}

        srcs = [self.configs.internal, self.configs.external, self.configs.results]
        for stype in srcs:
            for source in stype.values():
                if "wikidata_property" in source and source["wikidata_property"]:
                    wdp = source["wikidata_property"]
                    if type(wdp) != list:
                        wdp = [wdp]
                    for p in wdp:
                        try:
                            self.property_to_source[p].append(source)
                        except:
                            self.property_to_source[p] = [source]

        self.pref_map = dict(PREF_MAP)
        self.different_prop = "P1889"
        self.instance_of_prop = "P31"
        self.disambiguations = ["Q4167410"]

    def process_equivs(self, data):
        rec = data["data"]
        recid = rec["id"]
        sames = []
        diffs = []

        for prop, pref in self.pref_map.items():
            if prop in rec:
                val = rec[prop]
                if type(val) == str:
                    val = [val]
                elif type(val) == list:
                    pass
                else:
                    logger.debug(f"unknown identifier value type: {val}")
                    continue
                for i in val:
                    if type(i) != str:
                        logger.debug(f"Unknown identifier item value type: {i}")
                    else:
                        sames.append((f"{pref}:{i}", recid))

        if self.different_prop in rec:
            val = rec[self.different_prop]
            if type(val) == str:
                val = [val]

            is_disambig = False
            if self.instance_of_prop in rec:
                types = rec[self.instance_of_prop]
                if type(types) == str:
                    types = [types]
                for d in self.disambiguations:
                    if d in types:
                        is_disambig = True
                        break

            if is_disambig:
                for x in val:
                    for y in val:
                        if x != y:
                            diffs.append((x, y))
            else:
                # Regular record
                for i in val:
                    if type(i) == str:
                        diffs.append((i, recid))

        return (sames, diffs)
