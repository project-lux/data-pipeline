"""Send files off this machine, as the upload records say.

    lux upload --type marklogic_export          # one record's files, over the workers
    lux upload --all                            # every upload record
    lux upload --type marklogic_export --list   # what would go where, nothing sent
    lux upload --all --check                    # can this machine write to each destination?

An upload record (``"type": "upload"``) names an uploader, which decides
which files go, and a ``dest`` (``s3://bucket/prefix/``) they go below; see
`lux_pipeline.process.base.uploader`. Credentials are this machine's own
(an instance role, ``~/.aws``, ``AWS_*``), never the configuration's. An
upload that fails is logged and the rest still go; the command exits
non-zero at the end if any failed.
"""

import logging
import os

from lux_pipeline.process.base.uploader import make_uploader
from lux_pipeline.process.tasks.upload_task import UploadManager

from ._handler import BaseHandler, CommandHandler as CH

logger = logging.getLogger("lux_pipeline")


def upload_names(cfgs, args):
    """The upload records `--type` names (comma-separated) or, with
    ``--all``, every one; ValueError for an unknown or disabled name, or
    neither option."""
    uploads = getattr(cfgs, "uploads", None) or {}
    if getattr(args, "all", False):
        if not uploads:
            raise ValueError("no upload record is configured")
        return sorted(uploads)
    names = [n.strip() for n in (getattr(args, "type", None) or "").split(",") if n.strip()]
    if not names:
        raise ValueError("name the uploads: --type NAME[,NAME...] or --all")
    for n in names:
        if n not in uploads:
            if n in (getattr(cfgs, "disabled", None) or {}):
                raise ValueError(f"upload {n} is disabled")
            raise ValueError(f"no upload record {n} "
                             f"({', '.join(sorted(uploads)) or 'none is configured'})")
    return names


def list_lines(cfgs, names):
    """What each named upload would send where, as lines (nothing sent)."""
    out = []
    for name in names:
        try:
            uploads = make_uploader(cfgs, name).get_uploads()
        except Exception as e:
            out.append(f"{name}: {e}")
            continue
        total = sum(_size(u["src"]) for u in uploads)
        out.append(f"{name}: {len(uploads)} upload(s), {total:,} bytes")
        for u in uploads:
            out.append(f"  {u['src']} -> {u['dest']}")
    return out


def _size(path):
    if os.path.isfile(path):
        return os.path.getsize(path)
    return sum(os.path.getsize(os.path.join(r, n)) for r, _, ns in os.walk(path) for n in ns)


def check_lines(cfgs, names):
    """``(lines, failed)``: each named upload's destination written to, or why not."""
    lines, failed = [], 0
    for name in names:
        try:
            uploader = make_uploader(cfgs, name)
            problem = uploader.check_writable()
        except Exception as e:
            problem = f"upload {name}: {e}"
        if problem:
            failed += 1
            lines.append(f"✗ {problem}")
        else:
            lines.append(f"✓ {name}: can write to {uploader.destination()}")
    return lines, failed


class CommandHandler(CH):
    def add_args(self, ap):
        which = ap.add_mutually_exclusive_group()
        which.add_argument("--type", metavar="NAME[,NAME...]",
                           help="The upload records to run")
        which.add_argument("--all", action="store_true", help="Every upload record")
        ap.add_argument("--list", action="store_true",
                        help="Say what would be sent where, and send nothing")
        ap.add_argument("--check", action="store_true",
                        help="Put one small object at each destination to check this machine "
                             "can write there, and send nothing; exit 1 if one cannot")
        self.extra_args = {}

    def resolve_sources(self, args):
        return upload_names(self.configs, args)

    def make_manager(self, wks, args):
        return UploadManager(self.configs, wks, args)

    def process(self, args, rest):
        BaseHandler.process(self, args, rest)
        if args.list or args.check:
            names = upload_names(self.configs, args)
            if args.list:
                print("\n".join(list_lines(self.configs, names)))
            if args.check:
                lines, failed = check_lines(self.configs, names)
                print("\n".join(lines))
                if failed:
                    raise SystemExit(1)
            return None
        manager = super().process(args, rest)
        if manager is None:
            return None
        s = manager.summary()
        logger.info(f"uploaded {s['uploaded']} ({s['files']:,} file(s), {s['bytes']:,} bytes), "
                    f"failed {s['failed']}")
        if s["failed"]:
            raise RuntimeError(f"{s['failed']} upload(s) failed; see the worker logs")
        return manager
