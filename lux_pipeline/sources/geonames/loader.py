"""GeoNames: ``allCountries`` (one place per line) and ``hierarchy``
(parent, child, type), from https://download.geonames.org/export/dump/.

The source's ``dumpFilePath`` is the directory they are in; ``lux
download`` fetches ``allCountries.zip`` and ``hierarchy.zip`` there (its
``input_files``, downloads only: ``reads_own_files``). Each is read as
``<name>.txt`` when that is there (unzipped by hand, as before), else from
``<name>.zip``, without unpacking it. ``lux load --file`` names the
``allCountries`` file, its ``hierarchy`` beside it.

``lux load --source geonames`` loads in parallel: each worker takes every
N-th line of ``allCountries`` (`GnLoader.load`).
"""

import io
import logging
import os
import zipfile

from cromulent import model, vocab

from lux_pipeline.process.base.loader import Loader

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
    reads_own_files = True

    def __init__(self, config):
        Loader.__init__(self, config)
        self.namespace = config['namespace']
        self.child_parent = {}
        self.total = 12363290

    def files(self):
        """``(allCountries, hierarchy)`` paths: `in_path` is their
        directory, or (``lux load --file``) the allCountries file."""
        if os.path.isfile(self.in_path):
            allc, directory = self.in_path, os.path.dirname(self.in_path)
        else:
            directory = self.in_path
            allc = dump_file(directory, "allCountries")
        if allc is None:
            raise FileNotFoundError(f"geonames: no allCountries.txt or allCountries.zip in {directory} "
                                    f"(lux download --source geonames)")
        return allc, dump_file(directory, "hierarchy")

    def read_hierarchy(self, path):
        self.child_parent = {}
        if path is None:
            logger.warning("geonames: no hierarchy.txt or hierarchy.zip: places get no part_of")
            return
        with open_dump(path) as fh:
            for l in fh:
                (p,c,t) = l.split('\t')
                self.child_parent[c] = p

    def load(self, my_slice=None, max_slice=None):
        """Load ``allCountries``; with `my_slice` of `max_slice` (``lux
        load`` gives each worker its own), only every `max_slice`-th line
        from line `my_slice`: every worker reads the file (and the
        hierarchy) and builds and stores its own lines, so no two write
        the same key. Commits are batched (`defer_commits`), a record at a
        time being a commit at a time."""
        sliced = max_slice is not None and max_slice > 1
        allc, hiers = self.files()
        self.read_hierarchy(hiers)
        logger.info(f"geonames: loading {allc}"
                    + (f", slice {my_slice} of {max_slice}" if sliced else ""))
        cache = self.out_cache
        deferring = hasattr(cache, "defer_commits")
        if deferring:
            cache.defer_commits(every=1000)
        try:
            self._load_lines(allc, my_slice if sliced else 0, max_slice if sliced else 1)
        finally:
            if deferring:
                cache.resume_commits()

    def _load_lines(self, allc, my_slice, max_slice):
        with open_dump(allc) as fh:
            self.start_progress(slices=max_slice)
            x = 0
            for n, l in enumerate(fh):
                if n % max_slice != my_slice:
                    continue
                x += 1
                self.progress(advance=1)
                stuff = l.split('\t')
                gnid = stuff[0]
                if not gnid in self.out_cache:
                    name = stuff[1]
                    alt = stuff[3]
                    alts = alt.split(',')
                    lat = stuff[4]
                    lng = stuff[5]
                    parent = self.child_parent.get(gnid, None)

                    ident = f"{self.namespace}{gnid}"
                    top = model.Place(ident=ident,label=name)
                    top.identified_by = vocab.PrimaryName(content=name)
                    for a in alts:
                        if a != name:
                            top.identified_by = vocab.AlternateName(content=a)
                    if lat and lng:
                        top.defined_by = f"POINT ( {lng} {lat} )"
                    if parent:
                        top.part_of = model.Place(ident=f"{self.namespace}{parent}")
                    data = model.factory.toJSON(top)
                    self.out_cache[gnid] = data
                    if hasattr(self.out_cache, "checkpoint"):
                        self.out_cache.checkpoint()
