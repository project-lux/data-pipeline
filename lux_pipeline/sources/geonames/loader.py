"""GeoNames: ``allCountries`` (one place per line) and ``hierarchy``
(parent, child, type), from https://download.geonames.org/export/dump/.

``allCountries.zip`` is the source's ``records`` file, read by the loader
DSL as ``zip/lines/tabtext``: a line is ``<geonameid><TAB><the other
columns>``, and each worker of ``lux load --source geonames`` takes every
N-th line. ``hierarchy.zip`` is a download under its own ``input_files``
key, read from beside the records file before the load. Either is read as
``<name>.txt`` when that is there (unzipped by hand), else from the zip
without unpacking it. ``lux load --file`` names the ``allCountries`` file,
its ``hierarchy`` beside it.

A place already in the datacache is never loaded over: the records
fetched one by one say more than a line of the dump.
"""

import io
import logging
import os
import zipfile

from lux_pipeline.process.base.loader import Loader
from lux_pipeline.progress import null_progress
from lux_pipeline.sources.geonames.mapper import GnMapper

logger = logging.getLogger("lux_pipeline")

# The zip file has a CSV, but the names don't have languages :(
# Maybe useful for reconciliation though (see LCNAF)
# alternateNamesV2 has langs

#geonameid         : integer id of record in geonames database
#name              : name of geographical point (utf8) varchar(200)
#asciiname         : name of geographical point in plain ascii characters, varchar(200)
#alternatenames    : alternatenames, comma separated, ascii names automatically transliterated, convenience attribute from alternatename table, varchar(10000)
#latitude          : latitude in decimal degrees (wgs84)
#longitude         : longitude in decimal degrees (wgs84)
#feature class     : see http://www.geonames.org/export/codes.html, char(1)
#feature code      : see http://www.geonames.org/export/codes.html, varchar(10)
#country code      : ISO-3166 2-letter country code, 2 characters
#cc2               : alternate country codes, comma separated, ISO-3166 2-letter country code, 200 characters
#admin1 code       : fipscode (subject to change to iso code), see exceptions below, see file admin1Codes.txt for display names of this code; varchar(20)
#admin2 code       : code for the second administrative division, a county in the US, see file admin2Codes.txt; varchar(80) 
#admin3 code       : code for third level administrative division, varchar(20)
#admin4 code       : code for fourth level administrative division, varchar(20)
#population        : bigint (8 byte int) 
#elevation         : in meters, integer
#dem               : digital elevation model, srtm3 or gtopo30, average elevation of 3''x3'' (ca 90mx90m) or 30''x30'' (ca 900mx900m) area in meters, integer. srtm processed by cgiar/ciat.
#timezone          : the iana timezone id (see file timeZone.txt) varchar(40)
#modification date : date of last modification in yyyy-MM-dd format


def dump_file(directory, name):
    """``<name>.txt`` in `directory`, else ``<name>.zip``; None when
    neither is there."""
    for ext in (".txt", ".zip"):
        path = os.path.join(directory, name + ext)
        if os.path.isfile(path):
            return path
    return None


def open_dump(path):
    """The text of a dump file: a ``.zip`` is read in place, its
    ``<name>.txt`` (else its one member)."""
    if not path.endswith(".zip"):
        return open(path, encoding="utf-8")
    zf = zipfile.ZipFile(path)
    names = zf.namelist()
    want = os.path.basename(path)[:-len(".zip")] + ".txt"
    member = want if want in names else (names[0] if len(names) == 1 else None)
    if member is None:
        zf.close()
        raise ValueError(f"{path} has no {want} (it has {', '.join(names)})")
    return io.TextIOWrapper(zf.open(member), encoding="utf-8")


class GnLoader(Loader):
    ZIP_TYPE = "zip/lines/tabtext"
    TEXT_TYPE = "lines/tabtext"
    # the progress bar's total when the record sets no totalRecords (a 2025 count)
    DEFAULT_TOTAL = 12363290

    def __init__(self, config):
        Loader.__init__(self, config)
        self.namespace = config['namespace']
        self.child_parent = {}
        if self.total <= 0:
            self.total = self.DEFAULT_TOTAL

    def prepare(self, my_slice=-1, max_slice=-1, load_type="records", max_records=-1,
                progress=null_progress, path=None, path_type=None):
        """As the base class; then the records file is its ``.txt`` when
        that is beside the zip, and a ``.txt`` is read as lines whatever
        the configured type says. A file named on the command line with no
        type is read by its extension: the dump has one shape."""
        super().prepare(my_slice, max_slice, load_type, max_records,
                        progress=progress, path=path, path_type=path_type)
        if self.load_type == "records" and not path_type:
            for info in self.my_files:
                text = info["path"][:-len(".zip")] + ".txt" if info["path"].endswith(".zip") else None
                if text and os.path.isfile(text):
                    info["path"] = text
                if info["path"].endswith(".txt"):
                    info["fmt"] = self.process_fmt(self.TEXT_TYPE)
                elif path is not None and info["path"].endswith(".zip"):
                    info["fmt"] = self.process_fmt(self.ZIP_TYPE)
        return self

    def read_hierarchy(self, path):
        self.child_parent = {}
        if path is None:
            logger.warning("geonames: no hierarchy.txt or hierarchy.zip: places get no part_of")
            return
        with open_dump(path) as fh:
            for l in fh:
                (p,c,t) = l.split('\t')
                self.child_parent[c] = p

    def process(self, overwrite=True):
        """Read the hierarchy from beside the records file, then load: every
        worker reads it whole, so each place has its parent whichever
        slice took the parent's line."""
        self._ensure_dsl()
        if self.load_type == "records" and self.my_files:
            allc = self.my_files[0]["path"]
            if not os.path.isfile(allc):
                raise FileNotFoundError(f"geonames: no {allc} (lux download --source geonames)")
            self.read_hierarchy(dump_file(os.path.dirname(allc), "hierarchy"))
        try:
            return super().process(overwrite)
        finally:
            self.child_parent = {}

    def post_process_other(self, text, identifier):
        """The Place of one line (`GnMapper.place_from_columns`), unless
        the datacache has the place already: looked up before it is built."""
        if identifier in self.out_cache:
            return None
        columns = [identifier, *text.split('\t')]
        return GnMapper.place_from_columns(self.namespace, columns,
                                           self.child_parent.get(identifier))
