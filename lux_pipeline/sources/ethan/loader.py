"""University of Virginia library images
(``search.lib.virginia.edu/sources/images/``) from one JSON array file.
Not configured."""

from lux_pipeline.process.base.loader import Loader
import ujson as json
import gzip
import time
import os

class EthanLoader(Loader):

    def __init__(self, config):
        Loader.__init__(self, config)

    def get_identifier_json(self, js):
        # the identifier: the id with the Virginia images namespace removed
        return js['id'].replace('https://search.lib.virginia.edu/sources/images/', '')

    def load(self, slicen=None, maxSlice=None):

        with open(self.in_path) as fh:
            js = json.load(fh)
            for item in js:
                what = self.get_identifier_json(item)
                self.out_cache.set(item, identifier=what)
