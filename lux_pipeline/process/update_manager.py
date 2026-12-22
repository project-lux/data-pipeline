"""Apply a harvest's changes to a source's caches and log them.

`process_change` stores a created or updated record in the datacache, or
deletes a record from the datacache and recordcache, and appends each to
the change log (`process/change_log.py`) for `lux update` to act on. It
never touches the idmap or the merged records: harvest only harvests.
"""

import logging

from lux_pipeline.process.change_log import ChangeLog

logger = logging.getLogger("lux_pipeline")


class UpdateManager(object):
    def __init__(self, configs):
        self.configs = configs
        self.change_log = ChangeLog(configs)
        self.changed = []
        self.counts = {change: 0 for change in ("create", "update", "delete")}

    def log_change(self, config, change, ident, data, changeTime):
        """Append one entry to `config`'s change log; `data` is the record
        (``id`` / ``type`` read from it), None when not known."""
        data = data if isinstance(data, dict) else {}
        self.change_log.record(config["name"], {
            "change": change,
            "identifier": ident,
            "uri": data.get("id"),
            "type": data.get("type"),
            "time": changeTime,
        })
        self.counts[change] += 1

    def process_change(self, config, change, ident, record, changeTime):
        storage = config["datacache"]
        storage2 = config["recordcache"]
        overwrite = config.get("harvest_overwrite", True)

        if change == "delete":
            rec = storage[ident]
            data = None
            if rec:
                data = rec["data"]
                del storage[ident]
                if config["type"] == "internal":
                    del storage2[ident]
                elif data.get("type") in self.configs.ok_record_types:
                    quaUri = self.configs.make_qua(data["id"], data["type"])
                    del storage2[quaUri.rsplit("/", 1)[-1]]
                else:
                    # raw data that is not Linked Art (Wikidata's) does not
                    # say what its record was mapped to
                    for key in {self.configs.make_qua(ident, cls)
                                for cls in self.configs.ok_record_types}:
                        del storage2[key]
            # a delete of a record never harvested is logged too (no uri or
            # type): the update checks the idmap itself
            self.log_change(config, "delete", ident, data, changeTime)
        else:
            # upsert
            # not in the datacache before == create
            existed = ident in storage
            if record is not None and (overwrite or not existed):
                try:
                    storage.set(record["data"], identifier=ident, record_time=changeTime)
                    self.changed.append((record, ident, config))
                except:
                    logger.error(f"Failed to process {ident}")
                    logger.debug(f"Got: {record['data']}")
                    return
                self.log_change(config, "update" if existed else "create", ident,
                                record["data"], changeTime)

    def harvest_all(self, store_only=False):
        self.changed = []
        for cfg in self.configs.internal.values():
            self.harvest(cfg)
        if not store_only:
            # not implemented: changed records are not rebuilt here
            for record, ident, source in self.changed:
                pass

    def harvest_single(self, name, store_only=False):
        if name in self.configs.internal:
            cfg = self.configs.internal[name]
        elif name in self.configs.external:
            cfg = self.configs.external[name]
        else:
            raise ValueError(f"No known source with name {name}")

        self.harvest(cfg)
        if not store_only:
            # not implemented: changed records are not rebuilt here
            pass

    def harvest(self, config):
        storage = config["datacache"]
        harvester = config["harvester"]
        if harvester.last_harvest[:4] == "0001":
            harvester.last_harvest = storage.latest()
        logger.info(f"Harvesting until {harvester.last_harvest}")
        for change, ident, record, changeTime in harvester.crawl():
            self.process_change(config, change, ident, record, changeTime)

    def harvest_from_list(self, config, mySlice=None, maxSlice=None):
        # Phase 2 of a two-phase harvest; the driver (process.base.harvester)
        # owns the logic
        return config["harvester"].harvest_from_list(mySlice, maxSlice)

    def get_record_list(self, config, until="0001-01-01T00:00:00"):
        # Phase 1: list the records the feed says should exist
        return config["harvester"].get_record_list(until=until)

    def harvest_pages(self, config, my_slice, max_slice):
        harvester = config["harvester"]
        harvester.page_cache = config["harvester"].page_cache
        harvester.harvest_pages(my_slice, max_slice)
