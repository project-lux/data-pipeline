"""Downloaded artifacts (docs/artifacts.md, "Downloaded or generated").

An artifact whose files are fetched as they are, not computed, has no
generator of its own. Its record carries the download keys a source has,
with the same meaning, and `Download` is the generator it gets when it
names no ``generatorClass``::

    {"name": "some_file", "type": "artifact",
     "files": ["some/file.nt.gz"],
     "input_files": {"records": [{"url": "https://…/file.nt.gz",
                                  "path": "some/file.nt.gz",
                                  "checksum": "sha256:…"}]},
     "maxAgeDays": 365}

``input_files`` (``{type: [{url, path, checksum}]}``, the type unused),
``remoteDumpFile`` + ``dumpFilePath``, ``download_verify_ssl``,
``download_connections`` and
``downloaderClass`` (a `BaseDownloader` subclass that finds the real URL
behind a splash page) are read by the source downloader itself: `Download`
builds it from the record and runs its `process` on each of its
`get_urls()`, so a download streams to ``.part``, checks the ``checksum``
and sends the same ``User-Agent`` as ``lux download``. The difference is
where the files go: each ``path`` is relative to ``artifacts_dir`` and one
of the record's ``files``, written under `Artifact.make`'s temporary
directory and published from there.

A generator that is a subclass of `Download` (`artifacts.pairs.NtPairs`:
the files are also members of the pairs store) is named in
``generatorClass`` beside the download keys.

``rsync`` and ``s3`` bring a directory, not files known in advance, and
are refused until an artifact needs them.
"""

import logging
import os

from lux_pipeline.process.utils.objects import importObject, roots_of
from lux_pipeline.config_schema import COMPONENT

from .base import ArtifactError, ArtifactGenerator, file_rows

logger = logging.getLogger("lux_pipeline")

# the keys that make a record a download (any one of them): a
# downloaderClass may find its URLs itself, behind a splash page
DOWNLOAD_KEYS = ("input_files", "remoteDumpFile", "rsync", "s3", "downloaderClass")
GENERATOR = "lux_pipeline.artifacts.download.Download"


def is_download(record):
    """Whether an artifact record says where to download its files."""
    return any(record.get(k) for k in DOWNLOAD_KEYS)


def download_problems(record):
    """What stops a download record from working, before anything is
    fetched: an ``rsync`` or ``s3`` entry, a ``remoteDumpFile`` without its
    ``dumpFilePath``, an entry without a ``url``, and a ``path`` that is not
    one of the record's ``files``. ``[]`` when there is nothing to say."""
    problems = []
    files = record.get("files") or []
    files = [files] if isinstance(files, str) else list(files)
    for key in ("rsync", "s3"):
        if record.get(key):
            problems.append(f"{key} is not supported for an artifact yet (an {key} download is "
                            f"a directory, not a list of files): use input_files")
    targets = []
    if record.get("remoteDumpFile"):
        if not record.get("dumpFilePath"):
            problems.append("remoteDumpFile needs a dumpFilePath, one of files")
        else:
            targets.append(record["dumpFilePath"])
    entries = record.get("input_files")
    if entries is not None and not isinstance(entries, dict):
        problems.append("input_files should be {type: [{url, path, checksum}]}")
        entries = {}
    for kind, items in (entries or {}).items():
        for item in items or []:
            if not isinstance(item, dict) or not item.get("url"):
                problems.append(f"input_files.{kind}: an entry without a url downloads nothing")
                continue
            targets.append(item.get("path") or item["url"].rstrip("/").rsplit("/", 1)[-1])
    for path in targets:
        if path not in files:
            problems.append(f"{path} is downloaded but is not one of files")
    for path in files:
        if targets and path not in targets:
            problems.append(f"{path} is one of files but nothing downloads it")
    return problems


class Download(ArtifactGenerator):
    """Fetches the record's files with a source downloader (the record's
    ``downloaderClass``, default `BaseDownloader`)."""

    # the download keys, read by the downloader; listed so that lux config
    # check knows them
    optional_keys = {"input_files": None, "remoteDumpFile": None, "dumpFilePath": None,
                     "rsync": None, "s3": None, "download_verify_ssl": None,
                     "download_connections": None,
                     "downloaderClass": None}

    def downloader(self, out_dir):
        """The record's downloader, its files resolved under `out_dir`."""
        # a downloaded artifact is downloaded as a source is
        path = self.config.get("downloaderClass") or COMPONENT["downloader"].default
        try:
            cls = importObject(path, roots_of(self.configs))
        except Exception as e:
            raise ArtifactError(f"{self.name}: downloaderClass {path}: {type(e).__name__}: {e}")
        cfg = {k: v for k, v in self.config.items() if k != "dumps_dir"}
        cfg["all_configs"] = self.configs
        dl = cls(cfg)
        # the artifact's own files: relative to the temporary artifacts
        # directory, not the base configuration's dumps_dir
        dl.dumps_dir = out_dir
        dl.prepare(0, 1, self.progress)
        return dl

    def generate(self, out_dir):
        problems = download_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        dl = self.downloader(out_dir)
        urls = dl.get_urls("all")
        if not urls:
            raise ArtifactError(f"{self.name}: nothing to download")
        root = os.path.realpath(out_dir)
        rows = {}
        for item in urls:
            for key in ("rsync", "s3"):
                if item.get(key):
                    raise ArtifactError(f"{self.name}: {key} is not supported for an artifact yet")
            path = os.path.realpath(item["path"])
            rel = os.path.relpath(path, root)
            if rel.startswith(".."):
                raise ArtifactError(f"{self.name}: {item['path']} is outside artifacts_dir; "
                                    f"a download's path is relative to it")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            item = dict(item, path=path)
            logger.info(f"{self.name}: downloading {item['url']}")
            dl.process(item, overwrite=True)
            rows[rel] = file_rows(path)
        return rows
