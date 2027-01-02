"""Restore caches, maps and reconcile indexes from a `lux backup`.

    lux restore <dir> --list                       # show the manifest, restore nothing
    lux restore <dir> --map idmap --force          # the idmap always needs --force, as in clear
    lux restore <dir> --source aat --cache datacache
    lux restore <dir> --index aat
    lux restore <dir> --force                      # everything in the backup

``<dir>`` is one backup: the directory holding ``manifest.json``. With no
``--source``, ``--map`` or ``--index`` every entry is restored. Each store
is *replaced*: a Postgres one in a single transaction (a failure leaves
what was there), the others emptied and loaded. Everything is resolved and
checked before anything is touched: a store that is not empty, and the
idmap whether it is or not, needs ``--force`` (the idmap: a map
`_targets.idmap_names` names, or any portable idmap entry); an entry copied natively
restores only into the class that wrote it (back up with ``--portable`` to
move a store between backends); a subsidiary idmap is refused. The idmap
is restored only from a backup an idmap backup upload signed
(`IdmapBackupUploader.verify_backup`, with the key of the machine that made
it, ``~/.lux/keys/<upload>.<alias>.key``): a wrong signature is always
refused; an unsigned backup (one ``lux backup`` made), and a signed one whose
key this machine does not have, need ``--allow-unsigned`` (the second still
has its files checked against the signature).
Refuses while a ``lux`` build is running (``--force``). Restoring the
idmap does not touch ``idmap_update_token.txt``.
"""

import logging
import os

from lux_pipeline.process.backup import IDMAP_JSONL, Backup, BackupRefused
from lux_pipeline.process.base.uploader import IdmapBackupUploader, backup_reminder
from lux_pipeline.progress import Runs

from . import _targets as targets
from ._handler import BaseHandler
from .backup import add_target_args, index_file

logger = logging.getLogger("lux_pipeline")


def render_manifest(backup):
    m = backup.manifest
    lines = [f"backup {m.get('label')} in {backup.directory}",
             f"  created {m.get('created')} on {m.get('host')}, git {(m.get('git') or '?')[:10]}"]
    for e in backup.entries:
        lines.append(f"  {backup.describe(e):40} {e['rows']:>14,} rows  {e['format']:12} "
                     f"{e.get('bytes', 0) / 1e6:>10,.1f} MB  {e.get('store_class', '')}")
    return "\n".join(lines)


class CommandHandler(BaseHandler):
    group = "stores"
    position = 4
    confirms = "replaces stores with the contents of a backup"

    def add_args(self, ap):
        ap.add_argument("backup", help="The backup directory (the one holding manifest.json)")
        ap.add_argument("--list", action="store_true", help="Show the manifest and stop")
        add_target_args(ap, "restore")
        ap.add_argument("--force", action="store_true",
                        help="Replace stores that are not empty; required for the idmap")
        ap.add_argument("--allow-unsigned", action="store_true", dest="allow_unsigned",
                        help="Restore the idmap from a backup no idmap backup upload signed "
                             "(a wrong signature is refused whatever this says)")

    def select(self, args, entries):
        """The entries the options name (all of them when none is given);
        naming something the backup does not hold is an error."""
        cfgs = self.configs
        source = getattr(args, "source", None)
        maps = getattr(args, "map", None)
        indexes = getattr(args, "index", None)
        if not (source or maps or indexes):
            return list(entries)
        chosen = []

        def take(pred, asked):
            got = [e for e in entries if pred(e)]
            if not got:
                raise ValueError(f"the backup has no {asked}")
            chosen.extend(e for e in got if e not in chosen)

        if source:
            caches = set(targets.split(args.cache)) if getattr(args, "cache", None) else None
            names = {cfg["name"] for _, cfg in targets.sources(cfgs, source)}
            take(lambda e: e["kind"] == "cache" and e["name"] in names
                 and (caches is None or e.get("cache") in caches),
                 f"caches for --source {source}" + (f" --cache {args.cache}" if caches else ""))
        if maps:
            if maps == "all":
                take(lambda e: e["kind"] == "map", "maps")
            else:
                for m in targets.maps(cfgs, maps, allow_all=False):
                    take(lambda e, m=m: e["kind"] == "map" and e["name"] == m, f"map {m}")
        if indexes:
            names = {cfg["name"] for _, cfg in targets.sources(cfgs, indexes)}
            take(lambda e: e["kind"] == "index" and e["name"] in names,
                 f"indexes for --index {indexes}")
        return chosen

    def open_target(self, entry):
        """The configured store an entry restores into."""
        cfgs = self.configs
        kind, name = entry["kind"], entry["name"]
        if kind == "cache":
            _, cfg = targets.lookup(cfgs, name)
            store = cfg.get(entry["cache"])
            if store is None:
                raise ValueError(f"{name} has no {entry['cache']} configured")
            return store
        if kind == "map":
            if name not in cfgs.map_stores:
                raise ValueError(f"Unknown map: {name}")
            return targets.map_store(cfgs, name)
        targets.lookup(cfgs, name)
        if entry["index"] not in cfgs.source_index_names(name):
            raise ValueError(f"{name} has no {entry['index']} index configured")
        return index_file(cfgs, name, entry["index"])

    def process(self, args, rest):
        super().process(args, rest)
        backup = Backup.open(os.path.abspath(args.backup))
        if args.list:
            print(render_manifest(backup))
            return backup.manifest

        Runs.of(self.configs).refuse_while_building("restore", args.force)
        chosen = self.select(args, backup.entries)
        if not chosen:
            raise ValueError(f"{backup.directory} holds no entries")

        # everything resolved and checked before anything is touched
        plan, problems = [], []
        idmaps = targets.idmap_names(self.configs)
        for entry in chosen:
            try:
                store = self.open_target(entry)
                backup.check_restorable(store, entry)
            except (ValueError, BackupRefused) as e:
                problems.append(f"{backup.describe(entry)}: {e}")
                continue
            is_idmap = entry["kind"] == "map" and (
                entry["name"] in idmaps or entry.get("format") == IDMAP_JSONL)
            if is_idmap:
                try:
                    IdmapBackupUploader.verify_backup(
                        self.configs, backup, entry,
                        allow_unsigned=getattr(args, "allow_unsigned", False))
                except RuntimeError as e:
                    problems.append(f"{entry['name']}: {e}")
            if is_idmap and not args.force:
                problems.append(f"{entry['name']}: refusing to replace the idmap without --force")
            elif not args.force and not store.is_empty():
                problems.append(f"{backup.describe(entry)}: not empty; --force replaces it")
            plan.append((entry, store))
        if problems:
            raise ValueError("nothing restored:\n  " + "\n  ".join(problems))

        for entry, store in plan:
            n = backup.restore(store, entry)
            print(f"{backup.describe(entry)}: {n:,} rows restored ({entry['format']})")
            if entry["kind"] == "map":
                reminder = backup_reminder(self.configs, entry["name"])
                if reminder:
                    logger.warning(reminder)
        return plan
