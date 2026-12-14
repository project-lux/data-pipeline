"""Who's On First: a place's GeoJSON from the SQLite distribution, else
from data.whosonfirst.org.

``lux download --source wof`` saves the distribution decompressed at
``dumpFilePath`` (its ``input_files`` entry has ``"decompress": "bz2"``):
there is no load step, a database is read where it is, by id. Its
``geojson`` table also holds alternate geometries under a place's id
(``is_alt`` 1, with a ``source`` and ``alt_label`` such as naturalearth or
quattroshapes: 700,663 beside 5,757,042 places in the admin distribution
of 2026-12); only the place's own record (``is_alt`` 0) is read. With no
database every place is fetched from the network, a warning once per
process.
"""

import logging
import os
import sqlite3
import threading

import ujson as json

from lux_pipeline.process.base.fetcher import Fetcher

logger = logging.getLogger("lux_pipeline")


class WofFetcher(Fetcher):
    def __init__(self, config):
        Fetcher.__init__(self, config)
        self.dumpdb = config["dumpFilePath"]
        self.enabled = True
        self._db = None  # (pid, connection, query)
        self._lock = threading.Lock()
        self.warned = False

    def make_fetch_uri(self, identifier):
        identifier = identifier.replace(".geojson", "")
        if "/" in identifier:
            return f"https://data.whosonfirst.org/{identifier}.geojson"
        else:
            # base /chunks-of-up-to-3/ pid.geojson
            chunks = []
            npid = identifier
            while npid:
                if len(npid) > 3:
                    chunks.append(npid[:3])
                    npid = npid[3:]
                else:
                    chunks.append(npid)
                    npid = ""
            return f"https://data.whosonfirst.org/{'/'.join(chunks)}/{identifier}.geojson"

    def database(self):
        """``(connection, query)`` opened once per process, or None when
        there is no database at ``dumpFilePath`` (a warning, once)."""
        pid = os.getpid()
        if self._db and self._db[0] == pid:
            return self._db[1:]
        if not os.path.exists(self.dumpdb):
            if not self.warned:
                logger.warning(f"{self.name}: no database at {self.dumpdb}, so every place is fetched "
                               f"from the network; lux download --source {self.name} saves it")
                self.warned = True
            return None
        conn = sqlite3.connect(f"file:{self.dumpdb}?mode=ro", uri=True, check_same_thread=False)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(geojson)")}
        query = "SELECT body FROM geojson WHERE id=?"
        if "is_alt" in columns:
            query += " AND is_alt=0"
        self._db = (pid, conn, query)
        return conn, query

    def fetch(self, identifier):
        db = self.database()
        if db is None:
            return Fetcher.fetch(self, identifier)
        conn, query = db
        if "/" in identifier:
            identifier = identifier.rsplit("/", 1)[1]
        ident = identifier.replace(".geojson", "")
        with self._lock:
            row = conn.execute(query, (ident,)).fetchone()
        if row is None or row[0] is None:
            # not in the distribution (not an admin place): ask the network
            return Fetcher.fetch(self, identifier)
        jstr = row[0]
        js = json.loads(jstr) if isinstance(jstr, (str, bytes)) else jstr
        return {"data": js, "source": self.name, "identifier": identifier}
