"""Uploaders: which files go where, off this machine.

An upload record (``"type": "upload"``, `Config.uploads`; pipeline-configs
``subs/uploads_cache/``) is one reason to send files somewhere: the idmap's
backup to a bucket kept for disaster recovery, the MarkLogic export to the
bucket it is loaded from, the distribution LMDBs to the published datasets.
Its uploader decides *which* files go and to *where*, as a downloader
(`lux_pipeline.process.base.downloader`) decides which files a source
needs; the transfer for the destination (`transfers.transfer_for`:
`S3Transfer` so far) moves them::

    {
        "name": "marklogic_export",
        "type": "upload",
        "uploaderClass": "lux_pipeline.process.base.uploader.FileUploader",
        "dest": "s3://example-lux-exports/{machine}/{date}/",
        "region": "us-east-1",
        "from": "exports_dir",
        "include": ["export_merged_recordcache_marklogic*.jsonl.gz"],
        "note": "what MarkLogic loads"
    }

``uploaderClass``
    The uploader (default `FileUploader`).
``dest``
    Where the files go: ``s3://bucket/prefix/``. The placeholders
    ``{name}`` (the record's), ``{machine}`` (this machine's alias,
    ``machine_alias``: ``LUX_MACHINE_ALIAS`` in its .env, which ``lux
    initialize`` asks for), ``{host}`` (its short host name), ``{date}``
    (the day the upload starts, UTC, ``YYYY-MM-DD``) and ``{token}`` (the
    build's update token, ``idmap_update_token.txt``) are filled in once,
    when the upload starts (`destination`), so a machine or a build keeps
    its own copies: the backups go to ``s3://yale-lux-data/backup/{machine}/``. Only the place: credentials
    are the machine's own (an instance role, ``~/.aws``, ``AWS_*``).
``region``
    The bucket's region, when the default one cannot reach it.
``note``
    What it is for, for people.

A record with ``"disabled": true`` is not uploaded, so a machine that should
not upload it at all disables it with a local override (`lux config set
NAME disabled true --local`); ``{machine}`` already keeps one machine's
uploads apart from another's.

`lux upload --type NAME` (or ``--all``) runs them: the driver asks each
uploader for its uploads (`get_uploads`: it may make files first), the
workers send them, one upload each in turn, and the driver calls
`finish` for each uploader all of whose uploads arrived. ``--list`` says
what would go where; ``--check`` puts one small object at each
destination (`check_writable`).
"""

import datetime
import fnmatch
import logging
import os
import socket

from lux_pipeline.process.base.transfers import transfer_for
from lux_pipeline.progress import Sliced

logger = logging.getLogger("lux_pipeline")

DEFAULT_UPLOADER = "lux_pipeline.process.base.uploader.FileUploader"

# the keys every upload record may carry (the catalogue's UPLOAD); an
# uploader's own are its required_keys and optional_keys
COMMON_KEYS = ("name", "type", "uploaderClass", "dest", "region", "note", "disabled")

# what `dest` may name ({placeholder: what it is})
PLACEHOLDERS = {
    "name": "the upload record's name",
    "machine": "this machine's alias (machine_alias, LUX_MACHINE_ALIAS)",
    "host": "this machine's short host name",
    "date": "the day the upload starts, UTC, YYYY-MM-DD",
    "token": "the build's update token",
}

# the directory settings a FileUploader's `from` may name
DIRECTORIES = ("data_dir", "exports_dir", "nt_dir", "distribution_dir", "indexes_dir",
               "artifacts_dir", "backup_dir", "dumps_dir", "log_dir")


def short_host():
    """This machine's host name up to the first dot."""
    return socket.gethostname().split(".", 1)[0]


def placeholder_problem(dest):
    """Why `dest` cannot be filled in (an unknown placeholder, a stray
    brace), or None."""
    try:
        dest.format_map({k: "x" for k in PLACEHOLDERS})
    except KeyError as e:
        return (f"dest names {{{e.args[0]}}}, which is not one of "
                f"{', '.join('{' + k + '}' for k in PLACEHOLDERS)}")
    except (ValueError, IndexError) as e:
        return f"dest {dest!r} cannot be filled in: {e}"
    return None


def uploader_class(record):
    """``(class, None)`` for an upload record's uploader, or ``(None, why
    not)``."""
    from lux_pipeline.config import resolve_object
    path = record.get("uploaderClass") or DEFAULT_UPLOADER
    cls, error, _ = resolve_object(path)
    if cls is None:
        return None, error or f"cannot import {path}"
    if not (isinstance(cls, type) and issubclass(cls, BaseUploader)):
        return None, f"{path} is not an uploader (lux_pipeline.process.base.uploader.BaseUploader)"
    return cls, None


def make_uploader(cfgs, name):
    """The uploader of upload record `name`; ValueError when there is no
    such record (or it is disabled) or its class is no uploader."""
    uploads = getattr(cfgs, "uploads", None) or {}
    if name not in uploads:
        if name in (getattr(cfgs, "disabled", None) or {}):
            raise ValueError(f"upload {name} is disabled")
        known = ", ".join(sorted(uploads)) or "none is configured"
        raise ValueError(f"no upload record {name} ({known})")
    cls, error = uploader_class(uploads[name])
    if cls is None:
        raise ValueError(f"upload {name}: uploaderClass: {error}")
    return cls(uploads[name], cfgs)


class BaseUploader(Sliced):
    """Which files one upload record sends, and to where.

    A subclass gives `get_uploads`; `process` sends one of them with the
    destination's transfer. `required_keys` / `optional_keys` ({key:
    default}) are its own record keys, `record_problems` its own checks
    (`lux config check`)."""

    required_keys = ()
    optional_keys = {}

    def __init__(self, record, cfgs):
        self.record = record
        self.configs = cfgs
        self.name = record.get("name", "")
        self.region = record.get("region")
        self._dest = None

    @classmethod
    def record_problems(cls, record):
        """Problems with `record` this class finds beyond the common keys'."""
        return []

    # --- where -----------------------------------------------------------------

    def placeholders(self):
        """``{placeholder: value}`` for `destination`; ``{token}`` read and
        ``{machine}`` checked only when `dest` names it (ValueError when the
        alias is not set or not one)."""
        values = {"name": self.name, "host": short_host(),
                  "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")}
        if "{machine}" in (self.record.get("dest") or ""):
            from lux_pipeline.config import machine_alias_problem
            alias = getattr(self.configs, "machine_alias", None)
            if not alias:
                raise ValueError(f"upload {self.name}: dest names {{machine}}, and this machine "
                                 f"has no alias: set LUX_MACHINE_ALIAS in its .env (lux "
                                 f"initialize asks for it)")
            problem = machine_alias_problem(alias)
            if problem:
                raise ValueError(f"upload {self.name}: {problem} (LUX_MACHINE_ALIAS)")
            values["machine"] = alias
        if "{token}" in (self.record.get("dest") or ""):
            from lux_pipeline.process.phases.merge import read_update_token
            values["token"] = read_update_token(self.configs).strip("_")
        return values

    def destination(self):
        """``dest`` filled in (`PLACEHOLDERS`), once per uploader, always
        ending ``/``; ValueError when there is none or it cannot be."""
        if self._dest is None:
            dest = self.record.get("dest")
            if not isinstance(dest, str) or not dest:
                raise ValueError(f"upload {self.name} has no dest")
            problem = placeholder_problem(dest)
            if problem:
                raise ValueError(f"upload {self.name}: {problem}")
            self._dest = dest.format_map(self.placeholders()).rstrip("/") + "/"
        return self._dest

    def transfer(self):
        return transfer_for(self.destination())

    def check_writable(self):
        """None when this machine can write to the destination, else why not."""
        try:
            dest = self.destination()
            transfer = self.transfer()
        except Exception as e:
            return f"upload {self.name}: {e}"
        problem = transfer.check_writable(dest, region=self.region)
        return f"upload {self.name}: {problem}" if problem else None

    # --- what --------------------------------------------------------------------

    def get_uploads(self):
        """``[{"src": a file or directory, "dest": URL below which it goes,
        "last": [names sent after the rest], "label": ...}]``, run in the
        driver before any worker starts. A directory's files keep their
        paths below ``dest``, a file its name. May make the files first
        (a backup); raises when it cannot say what to send."""
        raise NotImplementedError(f"{type(self).__name__}.get_uploads")

    def process(self, upload):
        """Send one of `get_uploads`'s uploads; ``(files, bytes)`` sent."""
        label = upload.get("label") or f"{self.name}/{os.path.basename(upload['src'])}"
        return transfer_for(upload["dest"]).upload(
            upload["src"], upload["dest"], self.progress, label, last=upload.get("last") or (),
            region=self.region)

    def finish(self, uploads):
        """Run in the driver once every one of `uploads` has arrived (never
        after a failure): a pointer to what was sent, say. Nothing here."""
        return None


class FileUploader(BaseUploader):
    """The files below a directory setting that match its globs, each to
    the same path below ``dest``::

        "from": "exports_dir",      # a directory setting (DIRECTORIES)
        "path": "",                 # a directory below it (default: itself)
        "include": ["*.jsonl.gz"],  # globs on a file's name or its path below (default: all)
        "exclude": []

    Each file is one upload, so the workers share them. Hidden files
    (``.``) and files still arriving (``.part``, ``.tmp``) are never sent."""

    required_keys = ("from",)
    optional_keys = {"path": "", "include": [], "exclude": []}

    SKIP_SUFFIXES = (".part", ".tmp")

    @classmethod
    def record_problems(cls, record):
        problems = []
        where = record.get("from")
        if where is not None and where not in DIRECTORIES:
            problems.append(f"from should be one of {', '.join(DIRECTORIES)}, not {where!r}")
        path = record.get("path")
        if path is not None and (not isinstance(path, str) or os.path.isabs(path)
                                 or ".." in path.split("/")):
            problems.append(f"path should be a directory below {where or 'from'}, not {path!r}")
        for k in ("include", "exclude"):
            globs = record.get(k)
            if globs is not None and not (isinstance(globs, list)
                                          and all(isinstance(g, str) and g for g in globs)):
                problems.append(f"{k} should be a list of globs, not {globs!r}")
        return problems

    def directory(self):
        """The directory the files are found below."""
        where = self.record.get("from")
        if where not in DIRECTORIES:
            raise ValueError(f"upload {self.name}: from should be one of {', '.join(DIRECTORIES)}, "
                             f"not {where!r}")
        base = getattr(self.configs, where, None)
        if not base:
            raise ValueError(f"upload {self.name}: {where} is not set on this machine")
        return os.path.join(base, self.record.get("path") or "")

    def wanted(self, rel):
        name = rel.rsplit("/", 1)[-1]
        if name.startswith(".") or name.endswith(self.SKIP_SUFFIXES):
            return False

        def matches(globs):
            return any(fnmatch.fnmatch(name, g) or fnmatch.fnmatch(rel, g) for g in globs)

        include = self.record.get("include") or []
        if include and not matches(include):
            return False
        return not matches(self.record.get("exclude") or [])

    def get_uploads(self):
        top = self.directory()
        if not os.path.isdir(top):
            raise FileNotFoundError(f"upload {self.name}: no directory {top}")
        dest = self.destination()
        out = []
        for root, dirs, names in os.walk(top):
            dirs[:] = sorted(d for d in dirs if not d.startswith("."))
            for n in sorted(names):
                path = os.path.join(root, n)
                rel = os.path.relpath(path, top).replace(os.sep, "/")
                if not os.path.isfile(path) or not self.wanted(rel):
                    continue
                below = rel.rsplit("/", 1)[0] + "/" if "/" in rel else ""
                out.append({"src": path, "dest": dest + below, "label": f"{self.name}/{rel}"})
        if not out:
            raise FileNotFoundError(f"upload {self.name}: no file below {top} matches "
                                    f"{self.record.get('include') or 'anything'}")
        return out
