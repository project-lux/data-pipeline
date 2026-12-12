import logging
import os

import ujson as json

from lux_pipeline.process.base.index_loader import IndexLoader
from lux_pipeline.storage.idmap.lmdb import JsonLmdb

# The merged source's GlobalIndexLoader is gone (2026-12-03): the same-as and
# different-from pairs are the pairs artifact (docs/artifacts.md, Pairs).

logger = logging.getLogger("lux_pipeline")


class LlmNameIndexLoader(IndexLoader):
    # not a source index: load(filename) reads an LLM run into its own files
    builds_in_runs = False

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
