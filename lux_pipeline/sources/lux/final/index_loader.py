import logging
import csv
import os
import unicodedata

import ujson as json
import yaml

from lux_pipeline.config import index_path
from lux_pipeline.process.base.index_loader import LmdbIndexLoader, TabLmdb
from lux_pipeline.storage.idmap.lmdb import JsonLmdb

logger = logging.getLogger("lux_pipeline")


class LlmNameIndexLoader(LmdbIndexLoader):
    def get_storage(self):
        mapExp = self.config.get("mapSizeExponent", 31)
        path = self.config.get(
            "llmNameDbPath", os.path.join(self.config["all_configs"].indexes_dir, "yuid_personname.lmdb")
        )
        db1 = JsonLmdb.open(path, "c", map_size=2**mapExp, readahead=False, writemap=True)
        path2 = self.config.get(
            "llmNameLabelDbPath", os.path.join(self.config["all_configs"].indexes_dir, "label_personname.lmdb")
        )
        db2 = JsonLmdb.open(path2, "c", map_size=2**mapExp, readahead=False, writemap=True)
        return (db1, db2)

    def load(self, filename):
        db, db2 = self.get_storage()
        huge_dict = {}
        name_dict = {}
        x = 0
        bad = []
        with open(filename, "r") as fh:
            for line in fh:
                js = json.loads(line)
                key = js["lux_id"]
                name = js["primary_name"]
                val = js["parsed_output"]
                if not val:
                    bad.append(line)
                    continue

                if key:
                    huge_dict[key] = val
                if name:
                    if len(name) > 498:
                        logger.warning(f"Name too long: {name}")
                    else:
                        name_dict[name] = val
                x += 1
                if not x % 100000:
                    logger.info(f"Processed {x} parsed_names, {len(bad)} skipped due to nulls")
        huge_dict = dict(sorted(huge_dict.items()))
        name_dict = dict(sorted(name_dict.items()))

        db.update(huge_dict)
        db2.update(name_dict)
        fh = open("bad-js-lines.jsonl", "w")
        for l in bad:
            fh.write(l + "\n")
        fh.close()


class GlobalIndexLoader(LmdbIndexLoader):
    def get_storage(self):
        mapExp = self.config.get("mapSizeExponent", 30)

        diff_path = index_path(self.config, "differents")
        if diff_path:
            index = TabLmdb.open(diff_path, "c", map_size=2**mapExp, readahead=False, writemap=True)
        else:
            index = None

        if self.inverse_path:
            eqindex = TabLmdb.open(self.inverse_path, "c", map_size=2**mapExp, readahead=False, writemap=True)
        else:
            eqindex = None
        return (index, eqindex)

    @staticmethod
    def close_storage(*indexes):
        # LMDB refuses a second open of one environment in a process, so
        # each call closes what it opened: `lux sheets` loads twice
        for idx in indexes:
            if idx is not None:
                idx.close()

    def clear(self, which):
        (diffindex, eqindex) = self.get_storage()
        try:
            if which == "equivs":
                eqindex.clear()
            elif which == "diffs":
                diffindex.clear()
            else:
                logger.error(f"Unknown index to clear {which}; should be equivs or diffs")
        finally:
            self.close_storage(diffindex, eqindex)

    def set(self, idx, key, vals):
        if type(vals) != list:
            raise ValueError(f"Called set with string {key}:{vals}, did you mean add()?")
        idx[key] = vals

    def add(self, idx, key, val):
        # Add val to the list or create
        try:
            vals = idx[key]
            if type(vals) == str:
                vals = [vals]
        except:
            vals = []
        vals.append(val)
        idx[key] = vals

    def load(self, filename, which="equivs"):
        (diffindex, eqindex) = self.get_storage()
        try:
            return self._load(diffindex, eqindex, filename, which)
        finally:
            self.close_storage(diffindex, eqindex)

    def _load(self, diffindex, eqindex, filename, which):
        if diffindex is None and eqindex is None:
            logger.warning(f"{self.name} has no indexes configured")
            return None
        elif not os.path.exists(filename):
            logger.error(f"{filename} does not exist to load")
            return None
        elif not which in ["equivs", "diffs"]:
            logger.error(f"{which} is not equivs or diffs")
            return None

        # Don't clear, as we'll call this multiple times
        n = 0
        updates = {}
        with open(filename) as csvfh:
            rdr = csv.reader(csvfh, delimiter=",")
            x = 0
            for row in rdr:
                if not row[0].startswith("http") or not row[1].startswith("http"):
                    continue
                (a, b) = row[:2]

                if a.startswith("https://lux.collections.yale.edu/data/"):
                    # Don't do this!
                    raise ValueError(f"File {filename} has LUX URI: {a}")
                else:
                    a2 = self.configs.canonicalize(a)

                if b.startswith("https://lux.collections.yale.edu/data/"):
                    # Don't do this!
                    raise ValueError(f"File {filename} has LUX URI: {b}")
                else:
                    b2 = self.configs.canonicalize(b)

                if a2 is None:
                    logger.warning(f"Got None for {a}")
                elif b2 is None:
                    logger.warning(f"Got None for {b}")
                else:
                    # NOTE: This doesn't have class
                    try:
                        if not b in updates[a]:
                            updates[a].append(b)
                    except:
                        updates[a] = [b]
                    try:
                        if not a in updates[b]:
                            updates[b].append(a)
                    except:
                        updates[b] = [a]

        if updates:
            if which == "equivs":
                eqindex.update(updates)
            else:
                diffindex.update(updates)
