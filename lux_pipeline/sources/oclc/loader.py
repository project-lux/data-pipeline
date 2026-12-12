import logging
from lux_pipeline.process.base.loader import Loader
import gzip

logger = logging.getLogger("lux_pipeline")

# VIAF's source codes -> the prefix the identifier index keys a source's
# identifiers with (the reconciler's ``ext_hash``); others are not indexed
INDEX_PREFIXES = {
    "ISNI": "isni",
    "WKP": "wikidata",
    "NDL": "japan",
    "DNB": "dnb",
    "BNF": "bnf",
    "LC": "lcnaf",
    "LCSH": "lcsh",
    "JPG": "ulan",
    "FAST": "fast",
}


def index_key(which, ident):
    """The identifier index's key for VIAF source code `which` and its
    identifier, or None when that source is not indexed. An LC id starting
    ``s`` is LCSH's; spaces are dropped (``n  123456``)."""
    ident = ident.replace(" ", "")
    if which == "LC" and ident[:1] == "s":
        which = "LCSH"
    prefix = INDEX_PREFIXES.get(which)
    return f"{prefix}:{ident}" if prefix and ident else None


class ViafLoader(Loader):
    # the identifier index (a source's identifier -> its VIAF cluster) is
    # written as the dump is loaded
    index_rows = ("reconcile_id",)

    def __init__(self, config):
        self.in_url = config.get("remoteDumpFile", "")
        self.in_path = config["dumpFilePath"]
        self.out_cache = config["datacache"]
        self.total = config.get("totalRecords", 14000000)
        self.skip_lines = 0
        self.config = config
        self.configs = config["all_configs"]

    def get_identifier_raw(self, line):
        # Find identifier from raw line
        return None

    def load(self, slicen=None, maxSlice=None):
        with gzip.open(self.in_path, "rt") as fh, \
                self.index_row_writers(slicen, maxSlice) as rows:

            def index(which, ident):
                key = index_key(which, ident)
                if key:
                    rows.add("reconcile_id", key, what)

            mapper = self.config["mapper"]
            wdm = mapper.wikidata_config["mapper"]
            nss = mapper.nss

            self.start_progress(slices=maxSlice)

            x = 0
            done_x = 0
            l = 1
            while l:
                l = fh.readline()
                if not l:
                    break
                if maxSlice is not None and x % maxSlice - slicen != 0:
                    x += 1
                    continue

                # "rt": already text
                what, xml = l.split("\t", 1)
                x += 1
                done_x += 1
                self.progress(advance=1)
                new = {"xml": xml}
                self.out_cache[what] = new

                # Need to extract links to index
                top = mapper.parse_xml(xml)
                if top is None:
                    # a redirect: no cluster, no links
                    continue
                # DNB and BnF from @nsid, as the mapper reads them
                for uri in mapper.nsid_equivalents(top):
                    if uri.startswith("http://d-nb.info/gnd/"):
                        index("DNB", uri.rsplit("/", 1)[1])
                    elif "/ark:/12148/" in uri:
                        index("BNF", uri.split("/ark:/12148/", 1)[1])
                equivs = top.xpath("./viaf:sources/viaf:source/text()", namespaces=nss)
                for eq in equivs:
                    (which, val) = eq.split("|")
                    if which == "LC" and val[0] == "s":
                        which = "LCSH"
                    elif which in ["DNB", "BNF"]:
                        # processed via @nsid above
                        continue
                    elif which == "FAST":
                        val = val.replace("fst", "")
                    if which in mapper.viaf_prefixes:
                        val = val.replace(" ", "")  # eg sometimes LC is "n  123456" and should be n123456
                        # Only include Wikidata references from VIAF if they guess to the right class
                        if which == "WKP":
                            wdeq = wdm.get_reference(val)
                            nameType = top.xpath("./viaf:nameType/text()", namespaces=nss)[0]
                            topCls = mapper.nameTypeMap.get(nameType, None)

                            if wdeq is not None and topCls is not None and wdeq.type == topCls.__name__:
                                index(which, val)
                        else:
                            index(which, val)

        self.out_cache.commit()
