
import logging
from lux_pipeline.process.base.loader import Loader
from .fetcher import WdFetcher
from .base import WdConfigManager
import ujson as json
import gzip
import bz2

logger = logging.getLogger("lux_pipeline")

class WdLoader(WdFetcher, WdConfigManager, Loader):
    # the identifier index (an authority's identifier -> the Q id with it)
    # is written as the dump is loaded, not read from the datacache again
    index_rows = ("reconcile_id",)

    def __init__(self, config):
        WdConfigManager.__init__(self, config)
        WdFetcher.__init__(self, config)
        Loader.__init__(self, config)
        self.skip_lines = 0

    def get_identifier_raw(self, line):
        ididx = line.find('"id":"Q')
        endidx =line[ididx+7:ididx+100].find('"')
        what = line[ididx+6:ididx+7+endidx]
        return what

    def get_identifier_json(self, js):
        # Should never actually get called, but for completeness...
        return js['id']

    def filter_line(self, line):
        # Filter out properties
        try:
            return line[:100].find('"type":"property",') > 0
        except:
            return line[:100].find(b'"type":"property",') > 0

    def post_process_json(self, js, identifier):
        # Call on Fetcher parent class
        return self.post_process(js, identifier)

    def load(self, slicen=None, maxSlice=None):
        # Committing inside every set() costs an fsync per record. Batch them
        # instead: checkpoint() below marks the boundary a commit is allowed to
        # land on -- one dump record, fully processed -- and the cache does the
        # counting. Deferral expects parallel workers to write disjoint keys,
        # which holds here: slices take disjoint lines of the dump, and each
        # line is a distinct Q id.
        self.out_cache.defer_commits(every=1000)
        try:
            self._load_dump(slicen, maxSlice)
        finally:
            # Deferral is process-wide -- every cache in the process shares one
            # write connection -- so hand it back however we leave. This lands
            # the last partial batch, so it replaces the old end_bulk()/commit()
            # and runs on the way out of an exception too.
            self.out_cache.resume_commits()

    def _load_dump(self, slicen, maxSlice):
        opener = bz2.open if self.in_path.endswith(".bz2") else gzip.open
        # Different-from pairs are not written here: the wikidata_differents
        # artifact asks Wikidata's SPARQL endpoint for them
        with opener(self.in_path, "rt") as fh, \
                self.index_row_writers(slicen, maxSlice) as rows:

            fh.readline() # chomp initial [
            x = 0 
            l = 1
            done_x = 0

            self.start_progress(slices=maxSlice)
            while l:
                l = fh.readline()
                if not l:
                    break
                if maxSlice is not None and x % maxSlice - slicen != 0:
                    x += 1
                    continue

                x += 1
                self.progress(advance=1)
                if self.filter_line(l):
                    continue
                done_x += 1
                try:
                    l = l.decode('utf-8').strip()
                except:
                    l = l.strip()
                if not l or l == "]":
                    # the dump is one JSON array: its last line closes it
                    continue
                what = self.get_identifier_raw(l)
                if l.endswith(','):
                    js = json.loads(l[:-1])
                else:
                    js = json.loads(l)

                try:
                    new = self.post_process_json(js, what)
                except:
                    logger.error(f"Failed to process {l}")
                    raise
                    continue
                # when Wikidata last changed it, which the harvest compares
                # (harvester.py); whole seconds, and without the Z every
                # cache stores the time as it is
                modified = (js.get("modified") or "").rstrip("Z") or None
                self.out_cache.set(new, identifier=what, record_time=modified)

                # the identifier index's rows: <prefix>:<identifier> -> Q id
                sames, _ = self.process_equivs({'data':new})
                for sx, sy in sames:
                    rows.add("reconcile_id", sx, sy)

                # Record is done: the cache may commit here, and only here
                self.out_cache.checkpoint()
