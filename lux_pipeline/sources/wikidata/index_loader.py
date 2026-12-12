
import logging
import os
import sys
import ujson as json
import time
import gzip
from .loader import WdLoader
from .fetcher import WdFetcher
from .base import WdConfigManager
from lux_pipeline.process.base.index_loader import IndexLoader, new_index

logger = logging.getLogger("lux_pipeline")


class WdFileIndexLoader(IndexLoader):
	# Load the sames WdLoader wrote to temp_dir/wd_equivs_<slice>.csv into the equivalents index,
	# whole, in one worker
	builds_in_runs = False

	def build_whole(self, paths, map_size=2**30):
		if "reconcile_id" not in paths:
			return
		n = 0
		ttl = 23915661 # estimate as of 2024-04
		eqindex = new_index(paths["reconcile_id"], map_size)
		start = time.time()

		files = [x for x in os.listdir(self.configs.temp_dir) if x.startswith('wd_equivs_')]
		updates = {}
		lines = []
		logger.info("Reading...")
		for fn in files:
			with open(os.path.join(self.configs.temp_dir, fn)) as efh:
				lines.extend(efh.readlines())

		logger.info("Sorting...")
		lines.sort()

		logger.info("Making dict")
		for l in lines:
			(x,y) = l.strip().rsplit(',', 1)
			updates[x] = y

		logger.info("Writing index")
		try:
			eqindex.update(updates)
		finally:
			eqindex.close()
