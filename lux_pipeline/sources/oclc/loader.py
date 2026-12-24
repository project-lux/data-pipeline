import logging
from lux_pipeline.process.base.loader import Loader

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
    """The cluster dump: a line is ``<cluster id><TAB><its XML>``
    (``lines.gz/tabtext``, the source's ``dumpFileType``)."""

    # the identifier index (a source's identifier -> its VIAF cluster) is
    # written as the dump is loaded
    index_rows = ("reconcile_id",)

    def __init__(self, config):
        Loader.__init__(self, config)
        if self.total <= 0:
            self.total = 14000000

    def post_process_other(self, text, identifier):
        # the line's end is part of what the datacache has always held
        return {"xml": text + "\n"}

    def index_entries(self, record):
        """The identifier index's rows for a cluster: ``<prefix>:<a
        source's identifier>`` (`index_key`) -> the cluster's id, for each
        source VIAF links it to. A redirect has none."""
        what = record["identifier"]
        mapper = self.config["mapper"]
        wdm = mapper.wikidata_config["mapper"]
        nss = mapper.nss
        keys = []

        def index(which, ident):
            key = index_key(which, ident)
            if key:
                keys.append(key)

        # Need to extract links to index
        top = mapper.parse_xml(record["data"]["xml"])
        if top is None:
            # a redirect: no cluster, no links
            return ()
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
        return [("reconcile_id", key, what) for key in keys]
