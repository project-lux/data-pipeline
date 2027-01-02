"""Send files off this machine, as the upload records say.

    lux upload --type marklogic_export          # one record's files, over the workers
    lux upload --all                            # every upload record
    lux upload --type marklogic_export --list   # what would go where, nothing sent
    lux upload --all --check                    # can this machine write to each destination?
    lux upload --type idmap_backup              # back up the idmap, send it, point latest at it
    lux upload --type idmap_backup --file <backup_dir>/offsite/idmap_backup/idmap-<time>
                                                # send a backup whose upload failed, as it is
    lux upload --type wikidata_ids_plan         # plan Wikidata's LUX ids, send the plan to S3
    lux upload --type wikidata_ids --limit 30   # make the latest plan's first 30 edits
    lux upload --type wikidata_ids --dry-run    # the edits it would make, nothing posted

An upload record (``"type": "upload"``) names an uploader, which decides
which files go, and a ``dest`` (``s3://bucket/prefix/``) they go below; see
`lux_pipeline.process.base.uploader`. Credentials are this machine's own
(an instance role, ``~/.aws``, ``AWS_*``), never the configuration's. An
upload that fails is logged and the rest still go; the command exits
non-zero at the end if any failed. Each upload first checks it can write
to its destination, before it makes anything.

``--file PATH`` sends what an upload made before instead of making it
again (`BaseUploader.uploads_from`): the idmap backup directory a failed
upload left in ``<backup_dir>/offsite/<name>/``. One ``--type`` only. It is also the only
way to send what must be checked first (`BaseUploader.needs_review`):
without ``--file`` such an upload makes its files and stops. It, and an
upload that reads what a build writes (`BaseUploader.reads_build`: the
Wikidata plan), refuse while a build runs (``--force``), and ``--all``
leaves them out: ``--type`` names them.

``--check`` also says whether what an upload sends has changed since it
was last sent (`BaseUploader.stale`: the idmap backup's). ``--build-check
--phases P,...`` is what ``lux build`` runs before its first phase
(`build_check`): an error, exit 1, when no upload backs up the idmap, or a
``required`` upload cannot write or is stale; for the other uploads those
phases run, a warning.
"""

import logging
import os

from lux_pipeline.process.base.uploader import (BUILD_PHASES, UPLOAD_AFTER, idmap_backups,
                                                 make_uploader, uploader_class)
from lux_pipeline.process.tasks.upload_task import UploadManager
from lux_pipeline.process.utils.objects import roots_of
from lux_pipeline.progress import Runs

from ._handler import CommandHandler as CH

logger = logging.getLogger("lux_pipeline")


def reads_build(cfgs, name):
    """Whether upload `name` reads what a build writes, or what it makes is
    checked first: either refuses while a build runs."""
    cls = uploader_class(cfgs.uploads[name], roots_of(cfgs))[0]
    return getattr(cls, "needs_review", False) or getattr(cls, "reads_build", False)


def upload_names(cfgs, args):
    """The upload records `--type` names (comma-separated) or, with
    ``--all``, every one but those a person must check and those that read
    what a build writes (`reads_build`: name them); ValueError for an unknown or disabled name, or
    neither option."""
    uploads = getattr(cfgs, "uploads", None) or {}
    if getattr(args, "all", False):
        if not uploads:
            raise ValueError("no upload record is configured")
        return [n for n in sorted(uploads) if not reads_build(cfgs, n)]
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


def check_upload(cfgs, name):
    """``(problem, stale, dest, current)`` for one upload: why this machine cannot
    write to its destination (None: it can), why what it sends is stale
    (None: it is not, or the uploader cannot tell; not asked when it
    cannot write), the destination (None when it has none), and what says
    it is not stale (None: it is, or the uploader cannot tell)."""
    try:
        uploader = make_uploader(cfgs, name)
        problem = uploader.check_writable()
        dest = uploader.destination() if problem is None else None
        stale = uploader.stale() if problem is None else None
        current = uploader.current() if problem is None and stale is None else None
    except Exception as e:
        return f"upload {name}: {type(e).__name__}: {e}", None, None, None
    return problem, stale, dest, current


def summary_line(s):
    """`UploadManager.summary` as the line the run ends with: the uploads,
    then what the uploaders counted of their own (the Wikidata edits)."""
    tally = "".join(f"; {n:,} {what}" for what, n in s["tally"].items())
    return (f"uploaded {s['uploaded']} ({s['files']:,} file(s), {s['bytes']:,} bytes), "
            f"failed {s['failed']}{tally}")


def check_lines(cfgs, names):
    """``(lines, failed)``: each named upload's destination written to, or
    why not, and whether what it sends is stale (a failure too) or
    current, for an uploader that can tell."""
    lines, failed = [], 0
    for name in names:
        problem, stale, dest, current = check_upload(cfgs, name)
        if problem:
            failed += 1
            lines.append(f"✗ {problem}")
            continue
        lines.append(f"✓ {name}: can write to {dest}")
        if stale:
            failed += 1
            lines.append(f"✗ {stale}")
        elif current:
            lines.append(f"✓ {current}")
    return lines, failed


def build_check(cfgs, phases):
    """``(errors, warnings)`` before a build running `phases` (or an update:
    ``["update"]``): no upload backing up the idmap is an error; each
    ``required`` upload that cannot write or is stale is an error, any
    other upload those phases run (``after``) that cannot write a
    warning."""
    errors, warnings = [], []
    uploads = getattr(cfgs, "uploads", None) or {}
    if not idmap_backups(cfgs):
        idmap = getattr(cfgs, "idmap_name", None) or "the idmap"
        disabled = [n for n, t in (getattr(cfgs, "disabled", None) or {}).items() if t == "upload"]
        errors.append(f"no upload backs up {idmap} (an upload record whose uploaderClass is "
                      f"IdmapBackupUploader)" + (f"; disabled uploads: {', '.join(disabled)}"
                                                 if disabled else "")
                      + ": without one, losing the idmap changes every URI")
    for name in sorted(uploads):
        rec = uploads[name]
        required = rec.get("required") is True
        if not required and rec.get("after") not in phases:
            continue
        problem, stale, _, _ = check_upload(cfgs, name)
        for p in (problem, stale if required else None):
            if p:
                (errors if required else warnings).append(p)
    return errors, warnings


class CommandHandler(CH):
    group = "phases"
    position = 8
    confirms = "copies files off this machine to each upload record's destination"

    @classmethod
    def confirm_unless(cls, values):
        return cls.truthy(values.get("list")) or cls.truthy(values.get("check"))

    # the configuration is read, not every component built; the idmap
    # backup opens only its map
    needs_configs = False

    def add_args(self, ap):
        which = ap.add_mutually_exclusive_group()
        which.add_argument("--type", metavar="NAME[,NAME...]",
                           help="The upload records to run")
        which.add_argument("--all", action="store_true", help="Every upload record, but those checked before "
                                "they are sent")
        ap.add_argument("--list", action="store_true",
                        help="Say what would be sent where, and send nothing")
        ap.add_argument("--check", action="store_true",
                        help="Put one small object at each destination to check this machine "
                             "can write there, and whether what it sends changed since it was "
                             "last sent; send nothing; exit 1 if either")
        ap.add_argument("--build-check", dest="build_check", action="store_true",
                        help="What lux build checks before it starts: an upload backing up "
                             "the idmap, and each required upload (and, as warnings, those "
                             "--phases run); exit 1 on an error")
        ap.add_argument("--file", metavar="PATH",
                        help="With one --type: send what that upload made before (a backup "
                             "directory a failed upload left) instead of making it again")
        ap.add_argument("--phases", default="",
                        help="With --build-check: the build's phases, separated by commas")
        ap.add_argument("--force", action="store_true",
                        help="Run an upload that reads what a build writes (the Wikidata "
                             "plan) even though a build looks to be running")
        ap.add_argument("--remove", action="store_true",
                        help="With --type wikidata_ids: also make the plan's removals "
                             "(otherwise left out, and counted)")
        ap.add_argument("--limit", type=int, metavar="N",
                        help="With --type wikidata_ids: send only the first N edits of "
                             "the plan, whole items")
        ap.add_argument("--allow-unsigned", dest="allow_unsigned", action="store_true",
                        help="With --type wikidata_ids: send a plan that is not signed (one "
                             "made before plans were signed); a wrongly signed one is never sent")
        ap.add_argument("--dry-run", dest="dry_run", action="store_true",
                        help="With --type wikidata_ids: read each item and decide as a send "
                             "would, but post nothing; the edits it would make are the rows "
                             "marked 'would' in the run's w<n>.edits")
        ap.add_argument("--remove-unlinked", dest="remove_unlinked", action="store_true",
                        help="With --type wikidata_ids_plan: also remove the ids whose record LUX "
                             "still has but no longer links to any Wikidata item (otherwise "
                             "left alone, and counted)")

    def resolve_sources(self, args):
        return upload_names(self.configs, args)

    def make_manager(self, wks, args):
        return UploadManager(self.configs, wks, args)

    def process(self, args, rest):
        # BaseHandler's, not CH's: an upload runs its own steps, not one
        # manager over the sources
        super(CH, self).process(args, rest)
        self.configs = self.read_configs()
        if getattr(args, "file", None):
            names = upload_names(self.configs, args)
            if len(names) != 1 or getattr(args, "all", False):
                raise ValueError("--file goes with one upload: --type NAME")
            if args.build_check or args.list or args.check:
                raise ValueError("--file sends; it does not go with --list, --check or "
                                 "--build-check")
        if getattr(args, "remove_unlinked", False) and (args.build_check or args.list or args.check
                                                        or args.file):
            raise ValueError("--remove-unlinked is for making a plan; it does not go with "
                             "--list, --check, --build-check or --file")
        if getattr(args, "limit", None) is not None and args.limit < 1:
            raise ValueError("--limit is a number of edits, at least 1")
        if args.build_check:
            phases = [p.strip() for p in args.phases.split(",") if p.strip()]
            unknown = [p for p in phases if p not in UPLOAD_AFTER]
            if unknown:
                raise ValueError(f"--phases: {', '.join(unknown)} not a build phase "
                                 f"({', '.join(BUILD_PHASES)}) or update")
            errors, warnings = build_check(self.configs, phases)
            for w in warnings:
                logger.warning(w)
            for e in errors:
                logger.error(e)
            if errors:
                raise SystemExit(1)
            logger.info("uploads: ready for the build")
            return None
        if not args.check and any(reads_build(self.configs, n)
                                  for n in upload_names(self.configs, args)):
            # it reads what a build is writing
            Runs.of(self.configs).refuse_while_building("upload", args.force)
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
        logger.info(summary_line(s))
        if s["failed"]:
            raise RuntimeError(f"{s['failed']} upload(s) failed; see the worker logs")
        return manager
