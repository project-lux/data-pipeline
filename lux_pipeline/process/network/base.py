"""Transfers: moving files over one protocol (`lux_pipeline.process.network`).

A downloader (`lux_pipeline.process.base.downloader`) decides *which*
files a source needs, and an uploader *which* files go where (an idmap
backup, export files, distribution stores, each to its own place); a
transfer is *how* one of them moves, and knows nothing of sources or
uploads:

* `http.HttpTransfer`: one URL streamed to one file (``remoteDumpFile``,
  ``input_files``);
* `rsync.RsyncTransfer`: a directory or files from an rsync mirror (a source's
  ``rsync`` key);
* `s3.S3Transfer`: a bucket prefix or one object, as ``aws s3 sync`` copies
  it (a source's ``s3`` key);
* `wikidata.WikidataTransfer`: edits to one property's statements on
  Wikidata's items, as a bot (upload only), beside `wikidata.WikidataApi`,
  the one client of Wikidata's API.

Every transfer's ``download`` brings its destination up to date, reports
to a progress callable as an HTTP download does (``progress(total=,
completed=, advance=, description=)``), and returns ``(files, bytes)``
fetched. Nothing a loader could read is left half written: a file arrives
under a temporary name and is renamed into place when complete.

A transfer that can write gives ``upload`` beside ``download``: S3, and
Wikidata (`transfer_for` picks one for a destination URL), for an uploader
to hand what it sends to.

The entry transfers (`entry_transfers`) are named by a source key
(`Transfer.key`): `Transfer.specs` reads and checks a source's entries
there, one entry or a list, each a source string or an object.

Each protocol is a module of this package, with its entry keys described
there.
"""

from fnmatch import fnmatchcase

# a file still arriving (HTTP, S3)
PART = ".part"


class Transfer:
    """One protocol. `key` is the source key naming its entries (None: the
    downloader builds its downloads itself, as for HTTP); `spec_keys` the
    keys an entry may have, `list_keys` those that are lists of strings."""

    key = None
    spec_keys = frozenset()
    list_keys = ()

    @classmethod
    def specs(cls, config):
        """The source's entries under `key` as dicts with a ``source``; a
        bad entry raises ValueError naming the source."""
        raw = config.get(cls.key) if cls.key else None
        if not raw:
            return []
        name = config.get("name", "")
        out = []
        for item in raw if isinstance(raw, list) else [raw]:
            if isinstance(item, str):
                item = {"source": item}
            if not isinstance(item, dict) or not item.get("source"):
                raise ValueError(f"{name}: each {cls.key} entry needs a source")
            unknown = set(item) - cls.spec_keys
            if unknown:
                raise ValueError(f"{name}: unknown {cls.key} keys {sorted(unknown)}")
            cls.check_spec(item, name)
            for key in cls.list_keys:
                value = item.get(key, [])
                if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
                    raise ValueError(f"{name}: {cls.key} {key} should be a list of strings")
            out.append(item)
        return out

    @classmethod
    def check_spec(cls, item, name):
        """Raise ValueError when entry `item` of source `name` cannot be
        used; nothing more to check by default."""

    @classmethod
    def path_problem(cls, rel):
        """Why `rel`, a path a listing or a record names below a directory,
        could name a file outside it, or None: absolute, a ``..`` or empty
        segment, a backslash or a NUL. Pure: nothing is looked at."""
        if not isinstance(rel, str) or not rel:
            return f"{rel!r} is not a path"
        if "\0" in rel:
            return f"{rel!r} has a NUL in it"
        if "\\" in rel:
            return f"{rel!r} has a backslash in it"
        if rel.startswith("/"):
            return f"{rel!r} is absolute"
        parts = rel.split("/")
        if ".." in parts:
            return f"{rel!r} goes up a directory (..)"
        if "" in parts:
            return f"{rel!r} has an empty segment (//)"
        return None

    def download(self, *args, **kw):
        """Bring the destination up to date; ``(files, bytes)`` fetched.
        A transfer that chose where to copy from (the newest of a pattern)
        says so in ``chosen`` after."""
        raise NotImplementedError

    @staticmethod
    def newest_first(names, pattern):
        """The `names` the glob `pattern` matches (`fnmatchcase`), the one
        that sorts last first: a set of dated directories, ISO dates
        sorting as text, newest first."""
        return sorted((n for n in names if fnmatchcase(n, pattern)), reverse=True)

    def upload(self, *args, **kw):
        """Copy local files to the destination; ``(files, bytes)`` sent.
        Only a transfer that can write has one (`transfer_for`)."""
        raise NotImplementedError(f"{type(self).__name__} cannot upload")

    @classmethod
    def for_configs(cls, cfgs):
        """The transfer as this machine's settings (`cfgs`, a `Config` or
        None) have it: a plain one here; S3's takes the AWS profile."""
        return cls()


def transfer_for(dest, cfgs=None):
    """The transfer that can upload to the URL `dest`, as this machine's
    settings (`cfgs`) have it (`Transfer.for_configs`): ``s3://`` a bucket,
    ``https://www.wikidata.org/`` Wikidata's items; ValueError for any
    other."""
    # imported here: both modules import this one
    if isinstance(dest, str) and dest.startswith("s3://"):
        from lux_pipeline.process.network.s3 import S3Transfer
        return S3Transfer.for_configs(cfgs)
    from lux_pipeline.process.network.wikidata import WIKIDATA, WikidataTransfer
    if isinstance(dest, str) and dest.startswith(WIKIDATA):
        return WikidataTransfer.for_configs(cfgs)
    raise ValueError(f"cannot upload to {dest!r}: only s3:// and {WIKIDATA} destinations are "
                     f"supported")


def entry_transfers():
    """The transfers a source names entries for, in the order the
    downloader lists them."""
    # imported here: both modules import this one
    from lux_pipeline.process.network.rsync import RsyncTransfer
    from lux_pipeline.process.network.s3 import S3Transfer
    return (RsyncTransfer, S3Transfer)
