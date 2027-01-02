"""Show, check and edit the configuration records in their files.

    lux config list                          # every record: key, type, name, store, file
    lux config list --disabled               # only the records switched off
    lux config list --type artifact          # only one type (with --disabled too)
    lux config show aat                      # the record's file as it is
    lux config show aat --path               # only where it is
    lux config show aat.reconcile_label      # a source's index, the artifact record derived from it
    lux config check                         # every record; exit 1 if any has an error
    lux config check aat ycba
    lux config set aat merge_order 12        # a JSON value, or bare text for a string
    lux config set aat indexes.reconcile_label.maxAgeDays 30
    lux config unset aat merge_order
    lux config edit aat                      # $VISUAL / $EDITOR on the file, checked before it is saved
    lux config diff aat --file new.json      # what writing new.json would change (or on stdin)
    lux config new wd2 --type external       # print a template to fill in
    lux config new wd2 --store sources --file wd2.json
    lux config delete wd2                    # asks for the key to be typed; --force does not

    lux config set system max_distance 2 --local     # this machine only (below)
    lux config set @external allow_network false --local   # every external source
    lux config unset aat merge_order --local         # removed here only
    lux config revert system max_distance            # the configuration's value again
    lux config revert aat                            # every local change to aat
    lux config show system --effective               # the record as lux reads it here

Records are read from and written to the stores they came from: the
configuration directory, or the sub-config store that held them
(each a `ConfigCache`, an `FsCache`: `lux_pipeline.config_store`). They are written as
normalized JSON (2-space indent), whatever the file looked like before.
Before anything is written the record is checked: against the JSON Schema
generated from the catalogue (`lux_pipeline.config_schema`: its type, the
keys it needs, the types of the keys the catalogue knows), then that every
``*Class`` imports, a source's name is its key, and map names are unique;
a class path from before the package rename is a warning, as is a record
that replaces one of the same key in an earlier store. ``set``,
``unset``, ``edit``, ``new``, ``delete`` and ``revert`` refuse while a
build runs (its workers read the configuration as they start); ``--force``
writes anyway.
The configuration is read, never instantiated: nothing connects to a
database.

``--local`` changes this machine's configuration only. The record's file
(in a pipeline-configs checkout, which a ``git pull`` should find as git
left it) is not written; the change goes in the local override directory
the .env's ``LUX_LOCAL_CONFIG`` names, as a JSON merge patch over the
record, ``<key>.json`` (``@<type>.json`` for every record of a type:
`config.LocalOverrides`), checked against the record it makes first.
``revert`` takes a local change back out. ``list`` marks the records a
local override changes, ``show`` says so (``--effective`` prints the
record as lux reads it), and ``check`` checks each one as changed and
warns of an override that changes nothing.

A secret (``password``: `config_schema.SECRET_KEYS`) is printed as
``"***"`` by ``show`` and in every diff printed; ``edit`` opens the file
as it is. A ``"***"`` given back is the stored value to ``diff`` and
refused by ``new`` and ``set``.
"""

import copy
import json
import os
import shlex
import subprocess
import sys
import tempfile

from lux_pipeline import config_schema
from lux_pipeline.config_store import ConfigError, ConfigRecords, errors_only, parse_value, set_key, unset_key
from lux_pipeline.config import LocalOverrides
from lux_pipeline.progress import Runs

from ._handler import BaseHandler


def prune_empty(patch):
    """Drop the objects a revert left empty in a merge patch."""
    for k in [k for k, v in patch.items() if isinstance(v, dict)]:
        prune_empty(patch[k])
        if not patch[k]:
            del patch[k]
    return patch

ACTIONS = ("list", "show", "check", "set", "unset", "edit", "diff", "new", "delete", "revert")
WRITES = ("set", "unset", "edit", "new", "delete", "revert")
LOCAL_ACTIONS = ("set", "unset")


class CommandHandler(BaseHandler):
    position = 12
    runnable = False

    # read, never instantiated: no database is needed to edit a record
    needs_configs = False

    def add_args(self, ap):
        ap.add_argument("action", choices=ACTIONS, help="What to do")
        ap.add_argument("items", nargs="*", metavar="KEY [PATH VALUE]",
                        help="The record key; for set, the key path and the value; for check, "
                             "any number of keys")
        ap.add_argument("--path", dest="only_path", action="store_true",
                        help="show: print only the record's file")
        ap.add_argument("--effective", action="store_true",
                        help="show: the record as lux reads it here, local overrides applied")
        ap.add_argument("--local", action="store_true",
                        help="set, unset: change this machine's configuration only, in the local "
                             "override directory (LUX_LOCAL_CONFIG), not the record's file")
        ap.add_argument("--type", dest="record_type", choices=config_schema.RECORD_TYPES,
                        help="new: the record's type (for the template); list: only records "
                             "of this type")
        ap.add_argument("--disabled", action="store_true",
                        help="list: only the records switched off (\"disabled\": true)")
        ap.add_argument("--store", help="new: the sub-config store to put the record in "
                                        "(default: the configuration directory)")
        ap.add_argument("--file", dest="input_file",
                        help="diff, new: read the record from this file instead of stdin")
        ap.add_argument("--force", action="store_true",
                        help="Write even though a build looks to be running; delete without "
                             "asking")

    # --- helpers -------------------------------------------------------------------

    @staticmethod
    def one_key(args, action, extra=0):
        items = args.items or []
        if len(items) != 1 + extra:
            want = {0: "KEY", 1: "KEY PATH", 2: "KEY PATH VALUE"}[extra]
            raise ValueError(f"lux config {action} takes {want}"
                             + (" (quote a value with spaces)" if extra == 2 else ""))
        return items

    @staticmethod
    def read_input(args, required=True):
        """The JSON text given with --file or on stdin; None when neither
        has anything (and it is not `required`)."""
        if args.input_file:
            with open(args.input_file, encoding="utf-8") as fh:
                return fh.read()
        try:
            text = None if sys.stdin is None or sys.stdin.isatty() else sys.stdin.read()
        except (OSError, ValueError):
            text = None      # no stdin to read (a captured or closed one)
        if text and text.strip():
            return text
        if required:
            raise ValueError("give the record with --file or on stdin")
        return None

    @staticmethod
    def parse(text):
        try:
            return json.loads(text)
        except ValueError as e:
            raise ValueError(f"not JSON: {e}") from None

    @staticmethod
    def say_written(path, warnings):
        for w in warnings:
            print(w)
        print(f"wrote {path}")

    def write(self, records, key, data):
        diff = records.find(key).diff(key, data)
        if not diff:
            print("no change")
            return None
        path, warnings = records.find(key).write(key, data)
        sys.stdout.write(records.redact(diff))
        self.say_written(path, warnings)
        return path

    # --- the actions ------------------------------------------------------------------

    def do_list(self, records, args):
        rows = records.rows()
        if getattr(args, "disabled", False):
            rows = [r for r in rows if r["disabled"]]
        if getattr(args, "record_type", None):
            rows = [r for r in rows if r["type"] == args.record_type]
        if not rows and (getattr(args, "disabled", False) or getattr(args, "record_type", None)):
            print("no " + ("disabled " if getattr(args, "disabled", False) else "")
                  + (f"{args.record_type} " if getattr(args, "record_type", None) else "")
                  + "records")
            return rows
        cols = [("KEY", "key"), ("TYPE", "type"), ("NAME", "name"), ("STORE", "store")]
        widths = [max([len(h)] + [len(str(r[k] or "")) for r in rows]) for h, k in cols]
        print("  ".join(h.ljust(w) for (h, _), w in zip(cols, widths)) + "  FILE")
        for r in rows:
            cells = [str(r[k] or "-").ljust(w) for (_, k), w in zip(cols, widths)]
            local = f"  (local: {', '.join(os.path.basename(p) for p in r['local'])})" if r["local"] else ""
            print("  ".join(cells) + "  " + (r["path"] or "-") + local
                  + ("  (disabled)" if r["disabled"] else "")
                  + (f"  ({r['error']})" if r["error"] else ""))
        for key, paths in getattr(records.configs, "local_removed", {}).items():
            print(f"{key}: removed here by {', '.join(paths)}")
        return rows

    def do_show(self, records, args):
        (key,) = self.one_key(args, "show")
        if records.derived_from(key) is not None:
            return self.show_derived(records, args, key)
        if args.only_path:
            print(records.find(key).path(key))
            return records.find(key).path(key)
        local = (records.configs.record_origins.get(key) or {}).get("local")
        if args.effective:
            data = records.effective(key)
            text = records.find(key).dumps(data)
        else:
            text = records.find(key).text(key)
        # a secret (config_schema.SECRET_KEYS) is shown as "***"
        text = records.redact(text)
        sys.stdout.write(text if text.endswith("\n") else text + "\n")
        if local and not args.effective:
            print(f"# changed here by {', '.join(local)}: --effective shows the record as lux "
                  f"reads it", file=sys.stderr)
        return text

    def show_derived(self, records, args, key):
        """A source's index (``aat.reconcile_label``): no record of its own,
        but an artifact record derived from the source's ``indexes`` block
        (docs/artifacts.md, "Source indexes"). Printed as `Config` derives
        it, from the source's file, or with --effective from the source as
        lux reads it here; --path prints the source's file. Where it comes
        from goes to stderr."""
        source, index = records.derived_from(key)
        cache = records.find(source)
        path = cache.path(source)
        if args.only_path:
            print(path)
            return path
        text = records.redact(cache.dumps(records.derived_record(key, local=args.effective)))
        sys.stdout.write(text if text.endswith("\n") else text + "\n")
        print(f"# derived from source {source}'s indexes.{index} entry in {path}: change it "
              f"there (lux config set {source} indexes.{index}.maxAgeDays 30)", file=sys.stderr)
        local = (records.configs.record_origins.get(source) or {}).get("local")
        if local and not args.effective:
            print(f"# {source} is changed here by {', '.join(local)}: --effective shows the "
                  f"index as lux reads it", file=sys.stderr)
        if key in records.configs.record_origins:
            print(f"# the record {key} in {records.configs.record_origins[key].get('path')} has the same "
                  f"name, and is replaced by it (an error: lux config check)", file=sys.stderr)
        return text

    def do_check(self, records, args):
        keys = args.items or list(records.configs.record_origins)
        errors = warnings = 0
        found = {}
        for key in keys:
            derived = records.derived_from(key) if args.items else None
            if derived is not None and key not in records.configs.record_origins:
                # a source's index: its source's record is what is checked
                problems = records.find(derived[0]).check(derived[0])
            elif key in records.configs.record_origins:
                problems = records.find(key).check(key)
            else:
                problems = [str(records.unknown(key))]
            found[key] = problems
        # the local overrides: each record as changed, and any that changes nothing
        for key, problem in records.local_problems():
            if args.items and key not in args.items:
                continue
            found.setdefault(key, []).append(problem)
        for key, problems in found.items():
            for p in problems:
                print(f"{key}: {p}")
                if p.startswith("warning:"):
                    warnings += 1
                else:
                    errors += 1
        print(f"{len(keys)} record(s) checked: {errors} error(s), {warnings} warning(s)")
        if errors:
            raise RuntimeError(f"{errors} error(s) in the configuration")
        return found

    def do_set(self, records, args):
        key, path, value = self.one_key(args, "set", 2)
        if args.local:
            patch = self.local_patch(records, key)
            return self.write_local(records, key, set_key(patch, path, parse_value(value)))
        data = set_key(records.find(key).read(key), path, parse_value(value))
        return self.write(records, key, data)

    def do_unset(self, records, args):
        key, path = self.one_key(args, "unset", 1)
        if args.local:
            if not key.startswith(LocalOverrides.TYPE_PATCH_PREFIX):
                # there to remove, as lux reads it here
                unset_key(copy.deepcopy(records.effective(key)), path)
            # null in a merge patch removes the key
            return self.write_local(records, key, set_key(self.local_patch(records, key), path, None))
        data = unset_key(records.find(key).read(key), path)
        return self.write(records, key, data)

    # --- local overrides ---------------------------------------------------------------

    @staticmethod
    def local_patch(records, key):
        patch = records.local_overrides().get(key)
        if patch is None:
            raise ConfigError(f"{key} is removed here by its local override; "
                              f"lux config revert {key} first")
        return patch

    def write_local(self, records, key, patch):
        path, diff, warnings = records.change_local(key, patch)
        if not diff:
            print("no change to the record as lux reads it")
        sys.stdout.write(records.redact(diff))
        self.say_written(path, warnings)
        return path

    def do_revert(self, records, args):
        """Take a local change back out: KEY, every one to that record (or
        type), or KEY PATH, one key of it."""
        items = args.items or []
        if len(items) not in (1, 2):
            raise ValueError("lux config revert takes KEY [PATH]")
        local = records.local_overrides()
        key = items[0]
        if not os.path.exists(local.path(key)):
            raise ConfigError(f"no local override of {key} ({local.path(key)})")
        if len(items) == 1:
            patch = {}
        else:
            patch = local.get(key)
            if not isinstance(patch, dict):
                raise ConfigError(f"the local override of {key} removes the record: "
                                  f"lux config revert {key}")
            unset_key(patch, items[1])
            prune_empty(patch)
        return self.write_local(records, key, patch)

    def edit_file(self, path):
        """Run the editor on `path` (``$VISUAL``, ``$EDITOR``, else vi)."""
        editor = os.environ.get("VISUAL") or os.environ.get("EDITOR") or "vi"
        subprocess.run([*shlex.split(editor), path], check=True)

    def do_edit(self, records, args):
        (key,) = self.one_key(args, "edit")
        text = records.find(key).text(key)
        fd, tmp = tempfile.mkstemp(prefix=f"lux-config-{key}-", suffix=".json")
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
        self.edit_file(tmp)
        with open(tmp, encoding="utf-8") as fh:
            edited = fh.read()
        if edited == text:
            os.remove(tmp)
            print("no change")
            return None
        try:
            path, warnings = records.find(key).write_text(key, edited)
        except ConfigError as e:
            raise ConfigError(f"{e}. Your edit is kept in {tmp}") from None
        os.remove(tmp)
        self.say_written(path, warnings)
        return path

    def do_diff(self, records, args):
        (key,) = self.one_key(args, "diff")
        # a secret shown as "***" (show > file) is the stored one, not a change
        data = records.with_stored_secrets(key, self.parse(self.read_input(args)))
        diff = records.find(key).diff(key, data)
        sys.stdout.write(records.redact(diff) or "no change\n")
        for p in records.find(key).validate(key, data):
            print(p if p.startswith("warning:") else f"error: {p}")
        return diff

    def do_new(self, records, args):
        (key,) = self.one_key(args, "new")
        text = self.read_input(args, required=False)
        if text is None:
            typ = args.record_type
            if not typ:
                raise ValueError("give --type for a template, or the record with --file or on stdin")
            data = config_schema.template(typ, key)
            print(records.cache(args.store).dumps(data), end="")
            missing = errors_only(records.cache(args.store).validate(key, data, new=True))
            if missing:
                print("Fill in: " + "; ".join(missing), file=sys.stderr)
            print(f"Then: lux config new {key}"
                  + (f" --store {args.store}" if args.store else "") + " --file <it>",
                  file=sys.stderr)
            return data
        data = self.parse(text)
        if args.record_type and isinstance(data, dict) and data.get("type") != args.record_type:
            raise ValueError(f"--type {args.record_type}, but the record says {data.get('type')!r}")
        path, warnings = records.cache(args.store).create(key, data)
        self.say_written(path, warnings)
        return path

    def confirm(self, key, path):
        if not sys.stdin.isatty():
            raise RuntimeError(f"not deleting {key} without --force (no terminal to ask on)")
        answer = input(f"Delete {path}? Type the key ({key}) to confirm: ")
        return answer.strip() == key

    def do_delete(self, records, args):
        (key,) = self.one_key(args, "delete")
        path = records.find(key).path(key)
        if not args.force and not self.confirm(key, path):
            print("not deleted")
            return None
        records.find(key).delete(key)
        print(f"deleted {path}")
        return path

    def process(self, args, rest):
        super().process(args, rest)
        if args.local and args.action not in LOCAL_ACTIONS:
            raise ValueError(f"--local goes with {' and '.join(LOCAL_ACTIONS)}, not {args.action}")
        cfgs = self.read_configs()
        if args.action in WRITES:
            Runs.of(cfgs).refuse_while_building("config", args.force)
        return getattr(self, f"do_{args.action}")(ConfigRecords(cfgs), args)
