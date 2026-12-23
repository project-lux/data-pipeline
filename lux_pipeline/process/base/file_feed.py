"""An Activity Streams change feed read from files: `FileHarvester`.

``lux harvest`` walks it exactly as it walks a unit's feed over HTTP (the
same `ASProtocol` walk, the same `HarvestChanges` writes and change log),
so a scenario can script creates, updates and deletes against a test
instance with nothing served: tests/test_update_patterns.py does, and a
second, small instance can be fed the same way.

A source uses it with ``"harvesterClass":
"lux_pipeline.process.base.file_feed.FileHarvester"``. Its directory is
the source's ``feedDir`` (relative to ``data_dir``), else
``<data_dir>/feeds/<source name>``, and holds:

* ``collection.json``: an ``OrderedCollection`` whose ``last`` names the
  newest page;
* ``page-<n>.json``: ``OrderedCollectionPage`` s, oldest first, each with
  ``orderedItems`` (``Create`` / ``Update`` / ``Delete`` activities with
  an ``object`` ``id``, the record's URI, and an ``endTime``) and ``prev``
  naming the page before it;
* ``records/<identifier>.json``: the record a Create or Update names, as
  the unit would serve it.

`write_feed` writes one. Every name in the feed (``last``, ``prev``, the
collection in ``activitystreams`` or ``lux harvest --endpoint``) is a path
relative to the directory or a ``file://`` URI inside it; anything that
leads outside the directory is refused and read as nothing, as a page that
cannot be fetched is.
"""

import json
import logging
import os

from lux_pipeline.process.base.harvester import ASHarvester, ASProtocol
from lux_pipeline.process.utils.batches import in_batches

logger = logging.getLogger("lux_pipeline")

COLLECTION = "collection.json"
RECORDS = "records"
# how many activities write_feed puts on a page by default
PAGE_SIZE = 100


def feed_dir(config):
    """The directory a source's file feed is in: its ``feedDir``
    (relative to ``data_dir``), else ``<data_dir>/feeds/<name>``."""
    configs = config.get("all_configs")
    data_dir = getattr(configs, "data_dir", None) or ""
    given = config.get("feedDir")
    if given:
        return os.path.abspath(os.path.join(data_dir, os.path.expanduser(given)))
    return os.path.abspath(os.path.join(data_dir, "feeds", config.get("name", "")))


class FileFetcher:
    """A record of the feed: ``records/<identifier>.json`` in the feed's
    directory, as `Fetcher.fetch` returns one (``{"data", "source",
    "identifier"}``); None when there is no such file or it is not
    JSON."""

    def __init__(self, name, directory):
        self.name = name
        self.directory = directory
        self.enabled = True

    def fetch(self, identifier):
        path = inside(self.directory, os.path.join(RECORDS, f"{identifier}.json"))
        if path is None or not os.path.isfile(path):
            logger.warning(f"{self.name}: no record file for {identifier} in the feed")
            return None
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except ValueError as e:
            logger.error(f"{self.name}: {path} is not JSON: {e}")
            return None
        return {"data": data, "source": self.name, "identifier": identifier}


def inside(directory, name):
    """`name` (a path relative to `directory`, or a ``file://`` URI) as an
    absolute path, or None when it is not inside `directory`."""
    if not isinstance(name, str) or not name:
        return None
    if name.startswith("file://"):
        name = name[len("file://"):]
    path = os.path.realpath(os.path.join(directory, name))
    root = os.path.realpath(directory)
    if path != root and not path.startswith(root + os.sep):
        return None
    return path


class FileASProtocol(ASProtocol):
    """`ASProtocol` over the files of `feed_dir`: pages and the collection
    read from disk instead of fetched, records from ``records/``. With no
    ``activitystreams`` configured the collection is ``collection.json``."""

    def __init__(self, config):
        super().__init__(config)
        self.directory = feed_dir(config)
        if not self.collections:
            self.collections = [COLLECTION]

    def fetch_json(self, uri, typ):
        path = inside(self.directory, uri)
        if path is None:
            logger.error(f"{self.prefix}: {typ} {uri} is not in the feed directory "
                         f"{self.directory}")
            return {}
        try:
            with open(path, encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            logger.error(f"{self.prefix}: no {typ} file {path}")
        except ValueError as e:
            logger.error(f"{self.prefix}: {typ} {path} is not JSON: {e}")
        return {}

    def default_fetcher(self):
        return FileFetcher(self.prefix, self.directory)

    def prepare(self, last_harvest=None):
        super().prepare(last_harvest)
        # the records come from the feed's files, never the source's own
        # (network) fetcher
        self.fetcher = self.default_fetcher()


class FileHarvester(ASHarvester):
    """`ASHarvester` whose feed is files (`FileASProtocol`)."""

    protocol_class = FileASProtocol
    # a feed of its own without ``activitystreams`` (HarvestManager.maybe_add)
    own_feed = True


def activity(change, uri, rectype, end_time):
    """One Activity Streams item: ``Create``, ``Update`` or ``Delete`` of
    `uri`."""
    return {"type": change.capitalize(), "object": {"id": uri, "type": rectype},
            "endTime": end_time}


def write_feed(directory, activities, records=None, page_size=PAGE_SIZE):
    """Write a file feed into `directory` (made if missing; a feed already
    there is replaced): `activities` in order, oldest first, on pages of
    `page_size`, and `records` (``{identifier: record}``) under
    ``records/``. Returns the collection's path."""
    os.makedirs(directory, exist_ok=True)
    for fn in os.listdir(directory):
        if fn == COLLECTION or (fn.startswith("page-") and fn.endswith(".json")):
            os.remove(os.path.join(directory, fn))
    pages = list(in_batches(activities, page_size)) or [[]]
    for n, items in enumerate(pages, 1):
        page = {"type": "OrderedCollectionPage", "id": f"page-{n}.json",
                "orderedItems": list(items)}
        if n > 1:
            page["prev"] = {"id": f"page-{n - 1}.json"}
        _write(os.path.join(directory, f"page-{n}.json"), page)
    _write(os.path.join(directory, COLLECTION),
           {"type": "OrderedCollection", "id": COLLECTION, "totalItems": len(activities),
            "first": {"id": "page-1.json"}, "last": {"id": f"page-{len(pages)}.json"}})
    for ident, rec in (records or {}).items():
        path = inside(directory, os.path.join(RECORDS, f"{ident}.json"))
        if path is None:
            raise ValueError(f"record identifier {ident!r} leads outside {directory}")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        _write(path, rec)
    return os.path.join(directory, COLLECTION)


def _write(path, data):
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh, indent=1)
