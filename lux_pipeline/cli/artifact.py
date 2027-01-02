"""Make artifacts again, or list and check them.

    lux artifact                             # every artifact as a tree of stores, with its step
    lux artifact --type getty_replacement_uris
    lux artifact --stale                     # make every stale one again
    lux artifact --all
    lux artifact --source lcnaf,lcsh         # those sources' reconciliation indexes
    lux artifact --check                     # sizes and md5s against the manifest
    lux artifact --type getty_replacement_uris --from-file <data_dir>/getty_replacement_uris.json
    lux artifact --type google_sheets        # the curators' sheet, then the stores made from it
    lux artifact --type google_sheets --read curation.xlsx    # or an export of it
    lux artifact --type ai_links             # an AI artifact: what chai has new since the last pull
    lux artifact --type ai_links --full      # ... or every current value again

An artifact is a file a build reads that a generator makes, or a download
fetches, from a configuration record (``"type": "artifact"``): the Getty
replaced ids, the language type overrides, the Google Sheet's CSVs. Each is
written to ``artifacts_dir`` (default ``<data_dir>/artifacts``) with an
entry in its ``manifest.json`` saying when, by which code and
configuration, and what it should checksum to. A stale artifact is a
warning (older than its record's ``maxAgeDays``, its record changed, a
source it is made from loaded since) or an error (never made, older than
``errorAgeDays``, a source it is made from not loaded). ``lux build``'s
artifacts phase makes the stale ones again; the build refuses to start only
on an error that making it again cannot mend (`Artifact.cannot_make`),
and stops after that phase if one is still an error (docs/artifacts.md).

The listing (docs/artifacts.md, "What lux artifact shows") marks each
artifact by what it needs (current, made again by ``--stale``, or a step
first: `cannot_make`) in a tree of the stores and what they are made from,
with the step that mends each under it; making ends with a summary of what
was made, failed and left, and what is still stale. Drawn with Rich
(`_artifact_view`) unless ``--no-ui``, which prints the same lines plain.

Making one refuses while a build runs (mappers read these files as they
start), and refuses to replace a file whose row count drops by more than
its ``maxShrink`` (or grows by more than its ``maxGrowth``, when it has
one); ``--force`` overrides both. Listing and checking never refuse. A
compiled store (``"artifacts": [members]``) is made after its members,
and making a member makes the stores compiled from it again.
Needs no database, except to check the datacaches of the sources an
artifact names in ``sources``.

A source's reconciliation indexes are artifacts too, derived from its
``indexes`` block: ``lcnaf.reconcile_label``, ``wikidata.reconcile_id``
(docs/artifacts.md, "Source indexes"). They are made first, all at once,
over ``--max-workers`` workers under ``--engine`` (`IndexManager`), with
their workers' logs in the run's directory (``--prefix``, default
``<log_dir>/artifact-<time>``); then the other artifacts, one by one.

``--from-file [FILE=]PATH`` publishes files that exist already as one
artifact (``--type`` naming just it) when its generator cannot make it, the
service it asks being down: a stand-in (`Artifact.stand_in`), better
old data than none. ``FILE=`` says which of the record's files `PATH` is,
needed only when it has more than one; give one for each. The stores
compiled from it are made again. It is a warning until its generator makes
it, so ``lux artifact --stale`` tries again.

``--read PATH`` hands the one ``--type`` artifact's generator a file to read
instead of what it reads by default, for a generator that takes one
(`ArtifactGenerator.reads_file`): the ``google_sheets`` artifact from an
``.xlsx`` workbook or a directory of ``<tab name>.csv`` files, exported
from the sheet, on a machine with no access to it. Unlike ``--from-file``
the generator runs: the artifact is made, not a stand-in, and its manifest
entry's ``from`` names the file and its md5. (``lux sheets --file`` before
2026-12-14.)
"""

import json
import logging
import os

from lux_pipeline.artifacts.base import ArtifactError, GrowthError, ShrinkError
from lux_pipeline.log import send_driver_log_to
from lux_pipeline.progress import Runs

from ._artifact_listing import Listing, Result, Summary
from ._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")


class CommandHandler(BaseHandler):
    group = "steps"
    position = 7

    # --stale: the stale artifacts left as they are, errors making again
    # cannot mend (`mendable`)
    unmendable = ()
    # --stale: every stale artifact left as it is, warnings too
    left = ()
    # what making did, a `Result` per artifact: the summary after it
    results = ()

    # the configuration is read, not instantiated: no source, cache or idmap
    # is needed to make or list an artifact
    needs_configs = False

    def add_args(self, ap):
        which = ap.add_mutually_exclusive_group()
        # --type is outside the group: with --stale it is "the stale ones and
        # these" (lux build's artifacts phase: every stale one and the sheet)
        ap.add_argument("--type", metavar="NAME[,NAME...]",
                        help="Make these artifacts again (with --stale: these and every "
                             "stale one)")
        which.add_argument("--stale", action="store_true",
                           help="Make every stale artifact again")
        which.add_argument("--all", action="store_true", help="Make every artifact again")
        which.add_argument("--source", metavar="NAME[,NAME...]",
                           help="Make these sources' reconciliation indexes again")
        ap.add_argument("--list", action="store_true",
                        help="List the artifacts (the default with nothing else to do)")
        ap.add_argument("--check", action="store_true",
                        help="Check the files' sizes and md5s against the manifest; "
                             "exit 1 on a mismatch")
        ap.add_argument("--force", action="store_true",
                        help="Make them even while a build runs, or when a file shrinks "
                             "by more than its maxShrink or grows by more than its maxGrowth")
        ap.add_argument("--json", action="store_true", help="--list and --check as JSON")
        ap.add_argument("--from-file", dest="from_file", action="append", metavar="[FILE=]PATH",
                        help="Publish this existing file as the --type artifact's file FILE "
                             "instead of running its generator (a stand-in, when what it asks "
                             "is down); once for each of its files")
        ap.add_argument("--read", metavar="PATH",
                        help="Make the --type artifact with its generator reading this file "
                             "instead of what it reads by default (google_sheets: an .xlsx "
                             "workbook or a directory of <tab name>.csv files)")
        ap.add_argument("--full", action="store_true",
                        help="An AI artifact (AiResults): pull every current value from chai "
                             "again instead of updating the copy with what is new")

    def process(self, args, rest):
        super().process(args, rest)
        cfgs = self.read_configs()
        cache = cfgs.artifacts_cache
        making = bool(args.type or args.stale or args.all or args.source or args.from_file
                      or args.read)
        rich = not (getattr(args, "no_ui", False) or args.json)
        if making:
            self.results = []
            try:
                self.make(cfgs, cache, args)
            finally:
                try:
                    if self.results:
                        self.show_summary(Summary(self.results, cache.status()), rich)
                finally:
                    cache.close()
        if args.list or not (making or args.check):
            rows = cache.status()
            if args.json:
                print(json.dumps(rows, indent=2))
            elif rich:
                from ._artifact_view import render_status
                from ._view import make_console
                render_status(make_console(), Listing(rows))
            else:
                print("\n".join(Listing(rows).lines()))
        if args.check:
            problems = cache.check()
            if args.json:
                print(json.dumps(problems, indent=2))
            elif problems:
                for p in problems:
                    print(f"{p['artifact']}: {p['path'] or ''} {p['problem']}".replace("  ", " "))
            else:
                print(f"Every file matches {cache.manifest_path}.")
            if problems:
                raise SystemExit(1)

    @staticmethod
    def show_summary(summary, rich):
        if rich:
            from ._artifact_view import render_summary
            from ._view import make_console
            render_summary(make_console(), summary)
        else:
            print("\n".join(summary.lines()))

    def make(self, cfgs, cache, args):
        if args.type and (args.all or args.source):
            raise ArtifactError(f"--type goes with --stale, not with "
                                f"{'--all' if args.all else '--source'}")
        if args.stale and (args.from_file or args.read):
            raise ArtifactError(f"{'--from-file' if args.from_file else '--read'} makes the "
                                f"one --type artifact, not --stale")
        if args.from_file:
            if args.read:
                raise ArtifactError("--read makes the artifact from a file; --from-file "
                                    "publishes its files as they are: give one")
            return self.from_files(cfgs, cache, args)
        params = self.read_params(cache, args) if args.read else {}
        if getattr(args, "full", False):
            params = self.full_params(cache, args, params)
        if args.type:
            names = [n.strip() for n in args.type.split(",") if n.strip()]
            unknown = [n for n in names if n not in cache.records]
            if unknown:
                raise ArtifactError(f"no artifact record {', '.join(unknown)}; configured: "
                                    f"{', '.join(sorted(cache.records)) or 'none'}")
            if args.stale:
                # one make order, so a store of both is compiled once
                names = [n for n in self.mendable(cache) if n not in names] + names
                self.left = [n for n in self.left if n not in names]
        elif args.source:
            names = []
            for source in (s.strip() for s in args.source.split(",") if s.strip()):
                if source not in cfgs.internal and source not in cfgs.external \
                        and source not in cfgs.results:
                    raise ValueError(f"Unknown source: {source}")
                found = list(cfgs.source_index_names(source).values())
                if not found:
                    raise ArtifactError(f"source {source} has no indexes block")
                names += found
        elif args.stale:
            names = self.mendable(cache)
        else:
            names = sorted(cache.records)
        unmendable = list(getattr(self, "unmendable", []))
        if not names:
            if unmendable:
                raise ArtifactError(f"not made: {', '.join(unmendable)}")
            logger.info("No artifacts to make" + (": none is stale" if args.stale else ""))
            return
        Runs.of(cfgs).refuse_while_building("artifact", args.force)
        # a store of what is made is made again, but not one --stale left:
        # making it cannot mend it (`mendable`)
        left = set(getattr(self, "left", ()))
        order = [n for n in cache.make_order(names) if n not in left]
        added = [n for n in order if n not in names]
        if added:
            logger.info(f"Also making {', '.join(added)}: made from what is made")
        indexes = [n for n in order if cache.artifact(n).is_index]
        failed = self.make_indexes(cfgs, cache, indexes, args) if indexes else []
        self.make_all(cache, [n for n in order if n not in indexes], args.force,
                      unmendable + failed, params)

    @staticmethod
    def read_params(cache, args):
        """``--read PATH``: ``{name: {"file": path}}`` for the one ``--type``
        artifact, whose generator must take a file (`reads_file`)."""
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if len(names) != 1:
            raise ArtifactError("--read needs --type naming the one artifact to make from it")
        name = names[0]
        if name not in cache.records:
            raise ArtifactError(f"no artifact record {name}; configured: "
                                f"{', '.join(sorted(cache.records)) or 'none'}")
        if not getattr(cache.artifact(name).generator_class(), "reads_file", None):
            raise ArtifactError(f"artifact {name}'s generator reads no file it is given: "
                                f"--read does not apply")
        if not os.path.exists(args.read):
            raise ArtifactError(f"--read {args.read}: no such file or directory")
        return {name: {"file": os.path.abspath(args.read)}}

    @staticmethod
    def full_params(cache, args, params):
        """``--full``: ``{"full": True}`` added to the params of each
        ``--type`` artifact, every one an AI artifact (`AiResults`)."""
        from lux_pipeline.artifacts.ai import AiResults
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if not names:
            raise ArtifactError("--full needs --type naming the AI artifacts to pull again")
        params = dict(params)
        for name in names:
            if name not in cache.records:
                raise ArtifactError(f"no artifact record {name}; configured: "
                                    f"{', '.join(sorted(cache.records)) or 'none'}")
            if not issubclass(cache.artifact(name).generator_class(), AiResults):
                raise ArtifactError(f"artifact {name} is not an AI artifact: --full does not apply")
            params[name] = {**params.get(name, {}), "full": True}
        return params

    def mendable(self, cache):
        """``--stale``: the stale artifacts making again can mend. One it
        cannot (`Artifact.cannot_make`: a stand-in index fed by a load
        that has not written rows yet) is logged and left; one of those that
        is an error is a failure once the rest are made."""
        names, unmendable, self.left = [], [], []
        for r in cache.status():
            if not (r["configured"] and r["level"]):
                continue
            why = cache.artifact(r["name"]).cannot_make()
            if not why:
                names.append(r["name"])
                continue
            say = logger.error if r["level"] == "error" else logger.warning
            say(f"artifact {r['name']} left as it is ({r['level']}: {r['stale']}): making it "
                f"again cannot mend it: {'; '.join(why)}")
            self.left.append(r["name"])
            self.record_results([Result.left(r)])
            if r["level"] == "error":
                unmendable.append(r["name"])
        self.unmendable = unmendable
        return names

    def make_indexes(self, cfgs, cache, names, args):
        """Make the index artifacts `names` at once, over every worker
        (`IndexManager`); the names not made."""
        from lux_pipeline.process.tasks.index_task import IndexManager
        workers = args.max_workers if getattr(args, "max_workers", 0) > 0 else cfgs.max_workers
        prefix = args.prefix or Runs.of(cfgs).default_prefix("artifact")
        send_driver_log_to(prefix, getattr(args, "log", "INFO"))
        logger.info(f"index workers' logs: {prefix} (lux watch {prefix})")
        manager = IndexManager(cfgs, workers, args, names=names, force=args.force)
        result = manager.process(cache, getattr(args, "engine", None) or "mp", prefix, None)
        if result["made"]:
            logger.info(f"indexes made: {', '.join(result['made'])}")
        self.record_results([Result.made(cache, n) for n in result["made"]] +
                            [Result.failed(n, why) for n, why in result["failed"].items()])
        return list(result["failed"])

    def record_results(self, results):
        if isinstance(getattr(self, "results", None), list):
            self.results += results

    def from_files(self, cfgs, cache, args):
        """``--from-file``: publish the files as the one ``--type`` artifact
        (`Artifact.stand_in`), then make the stores compiled from it."""
        names = [n.strip() for n in (args.type or "").split(",") if n.strip()]
        if len(names) != 1:
            raise ArtifactError("--from-file needs --type naming the one artifact the files are")
        name = names[0]
        if name not in cache.records:
            raise ArtifactError(f"no artifact record {name}; configured: "
                                f"{', '.join(sorted(cache.records)) or 'none'}")
        want = cache.artifact(name).files
        paths = {}
        for given in args.from_file:
            rel, sep, path = given.partition("=")
            if not sep:
                if len(want) != 1:
                    raise ArtifactError(f"artifact {name} has the files {', '.join(want)}: say "
                                        f"which {given} is, as FILE=PATH")
                rel, path = want[0], given
            if rel not in want:
                raise ArtifactError(f"artifact {name} has no file {rel}; its files: "
                                    f"{', '.join(want)}")
            if rel in paths:
                raise ArtifactError(f"--from-file gives {rel} twice")
            paths[rel] = path
        Runs.of(cfgs).refuse_while_building("artifact", args.force)
        cache.artifact(name).stand_in(paths, force=args.force)
        self.record_results([Result.made(cache, name)])
        stores = cache.make_order([name])[1:]
        # a store with another member not made yet waits for it, as making
        # that member makes the store (stand-ins given one after the other);
        # so does an artifact reading another input not made yet
        waiting = [s for s in stores if cache.artifact(s).needed_problems()]
        for s in waiting:
            logger.warning(f"artifact {s} not made yet: "
                           f"{'; '.join(cache.artifact(s).needed_problems())}")
        stores = [s for s in stores if s not in waiting]
        if stores:
            logger.info(f"Also making {', '.join(stores)}: made from {name}")
            self.make_all(cache, stores, args.force)

    def make_all(self, cache, order, force, failed=(), params=None):
        """Make each of `order` in turn; raise naming those not made (and
        `failed`, made before and not). What a failed one is a member or
        input of is made from the files it has from before, when it has any
        that can be used (`Artifact.needed_problem`), else not made.
        `params` is ``{name: generator params}`` (``--read``)."""
        failed = list(failed)
        for name in order:
            artifact = cache.artifact(name)
            without = [(kind, m) for kind, names in
                       (("member", artifact.members), ("input", artifact.inputs))
                       for m in names if m in failed]
            blocked = [f"its {kind} {m}" for kind, m in without
                       if artifact.needed_problem(kind, m)]
            if blocked:
                logger.error(f"artifact {name} not made: {', '.join(blocked)} was not made")
                failed.append(name)
                self.record_results([Result.failed(name, f"{', '.join(blocked)} was not made")])
                continue
            for kind, m in without:
                logger.warning(f"artifact {name}: its {kind} {m} was not made again; using the "
                               f"one of {cache.artifact(m).entry['generated_at'][:10]}")
            try:
                artifact.make(force=force, params=(params or {}).get(name))
            except Exception as e:
                logger.error(f"artifact {name} not made: {type(e).__name__}: {e}")
                failed.append(name)
                why = ("shrank" if isinstance(e, ShrinkError)
                       else "grew" if isinstance(e, GrowthError) else None)
                do = (f"check why it {why}; if that is right: lux artifact --type {name} --force"
                      if why else None)
                self.record_results([Result.failed(name, f"{type(e).__name__}: {e}", do)])
            else:
                self.record_results([Result.made(cache, name)])
        if failed:
            raise ArtifactError(f"not made: {', '.join(failed)}")
