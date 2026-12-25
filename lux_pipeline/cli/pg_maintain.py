"""Maintain the Postgres tables: vacuum, report bloat, rewrite, index DDL.

    lux pg-maintain --bloat                          # report what each cache table holds (read-only)
    lux pg-maintain --vacuum                         # VACUUM (ANALYZE, FREEZE) every cache table
    lux pg-maintain --vacuum --source ycba --cache datacache
    lux pg-maintain --vacuum --map idmap             # the identity map too (identify does this itself)
    lux pg-maintain --rewrite --source orcid --cache datacache   # CLUSTER one table: exclusive lock
    lux pg-maintain --drop-time-indexes              # one-off DDL: drop unused insert_time indexes
    lux pg-maintain --identifier-text                # one-off DDL: VARCHAR(n) identifier columns to text
    lux pg-maintain --idmap-indexes [--keep-old-index]           # one-off DDL: covering (yuid, uri) index
    lux pg-maintain --expire-yuids 180 [--dry-run]   # drop YUIDs and member URIs no build has seen for 180 days
    lux pg-maintain --expire-yuids 0 --namespace https://linkedart.parser.yale.edu/ --dry-run

The Postgres counterpart of ``lux pg-tune``: that one says how the server
should be set, this one tidies the tables. Replaces ``manage-data.py``'s
maintenance flags:

    --vacuum / --optimize       lux pg-maintain --vacuum
    --bloat                     lux pg-maintain --bloat
    --rewrite <src>_<cache>     lux pg-maintain --rewrite --source <src> --cache <cache>
    --drop-time-indexes         lux pg-maintain --drop-time-indexes
    --idmap-indexes             lux pg-maintain --idmap-indexes (--keep-old-index)
    --clean-idmap               lux pg-maintain --expire-yuids DAYS (--dry-run)

``--expire-yuids DAYS`` is the identity map's retention window. Identify
marks a registered YUID that no cluster took as missing from that build
on (the registry's ``missing_since``), and keeps it, member rows and all,
so a record deleted at its source gets its old identity back if it
returns; and the same for a member URI no cluster took whose YUID lives
on through other members (the member table's ``missing_since``). This
deletes the YUIDs that have been missing since before ``DAYS`` days ago,
with their member rows, then the member URIs missing since before then.
It first says, for the YUIDs and then the member URIs, how many are
missing and where each stands: outside ``--namespace``, missing for less
than ``DAYS`` days, kept by ``keepMissing``, or to be deleted
(`IdMap.expiry_report`, `expiry_lines`); ``--dry-run`` stops there.

``--namespace`` narrows the expiry to member URIs under the names given
(comma separated): a source name, a URI prefix, or a stored prefix ending
``:`` (``viaf:``, the keys a source no longer configured left). A missing
YUID then expires only when every member it has is under one of them.
The idmap record's ``keepMissing`` list (the same kinds of name) is never
expired, with or without ``--namespace``: a YUID with any member under
one is kept whole, members and all. Records out of the build for now
that should get their YUIDs back when they return go there.

Without ``--source`` / ``--cache``, the tables are every source's
``datacache`` and ``recordcache`` and the results' ``recordcache``, as
manage-data.py walked them (less the rewritten caches, gone);
``--source`` and ``--cache`` narrow that (``--source`` takes a name, a list,
``internal``, ``external``, ``results`` or ``all``). ``--map`` adds maps to
``--vacuum`` and ``--bloat``. A store that is not Postgres (LMDB, files) is
skipped.

``--identifier-text`` makes the ``identifier`` column ``text`` in tables
made before the caches stopped declaring it ``VARCHAR(256)`` (datacache)
or ``VARCHAR(120)`` (the record caches): an identifier longer than its
recordcache's width loaded, then failed to store. The change rewrites no
table and no index, so it is quick, but it takes each table's exclusive
lock for a moment; a table already ``text`` is left alone. Without
``--cache`` it reaches every cache with an identifier (``datacache``,
``recordcache``), the results' too.

Given several actions, they run in this order: ``--bloat`` (before any
VACUUM, which zeroes the dead-tuple counts it reports), then the DDL
(``--drop-time-indexes``, ``--identifier-text``, ``--idmap-indexes``),
then ``--rewrite``, then ``--expire-yuids``, then ``--vacuum`` (whose FREEZE
is what lets the new covering index answer from the index alone, and
which reclaims what the expiry deleted). ``--rewrite`` holds an ACCESS
EXCLUSIVE lock on each table for as long as it runs and needs as much free
disk as the table, so it only takes sources named one by one, never a
group. Everything but ``--bloat`` refuses while a ``lux`` build is running
(``--force`` overrides).

It is always a run (`always_a_run`): ``<log_dir>/pg-maintain-<time>/``
unless ``--prefix`` names one, with its ``run.json`` and a ``driver.log``
of everything it reported, each action's start and duration, and the
expiry's progress as it deletes, so ``lux watch`` and the web UI can
follow one that runs for hours and its log outlives the terminal.
"""

import logging
import time
from contextlib import contextmanager

from lux_pipeline.cli import _targets as targets
from lux_pipeline.cli._handler import BaseHandler
from lux_pipeline.progress import Runs
from lux_pipeline.storage.idmap.abstract import AbstractIdmap
from lux_pipeline.storage.idmap.postgres import IdMap as PostgresIdMap
from lux_pipeline.storage.postgres.base import PostgresStorage

logger = logging.getLogger("lux_pipeline")

# the tables manage-data.py's maintenance flags walked
SOURCE_CACHES = ("datacache", "recordcache")
RESULT_CACHES = ("recordcache",)
# every cache with an identifier column, for --identifier-text: a width
# left on any of them still refuses the identifiers the others take
IDENTIFIER_CACHES = ("datacache", "recordcache")
ACTIONS = ("bloat", "drop_time_indexes", "identifier_text", "idmap_indexes", "rewrite",
           "expire_yuids", "vacuum")


class CommandHandler(BaseHandler):
    group = "stores"
    position = 5
    confirms = "rewrites, re-indexes or vacuums Postgres tables, locking them while it runs"

    @classmethod
    def confirm_unless(cls, values):
        changes = ("vacuum", "rewrite", "drop_time_indexes", "idmap_indexes")
        return not any(cls.truthy(values.get(k)) for k in changes)

    # Its actions run for hours on the live tables (an expiry of tens of
    # millions of member rows, a VACUUM FREEZE of the idmap), so it is
    # always a run: what it did and how long each step took are in
    # <log_dir>/pg-maintain-<time>/driver.log, not only on a terminal
    always_a_run = True

    def add_args(self, ap):
        ap.add_argument("--vacuum", "--optimize", dest="vacuum", action="store_true",
                        help="VACUUM (ANALYZE, FREEZE) the tables")
        ap.add_argument("--bloat", action="store_true",
                        help="Report each table's size and the space VACUUM cannot return")
        ap.add_argument("--rewrite", action="store_true",
                        help="CLUSTER the named tables (exclusive lock; needs --source names "
                             "and as much free disk as each table)")
        ap.add_argument("--drop-time-indexes", dest="drop_time_indexes", action="store_true",
                        help="Drop the insert_time index from caches that never use it")
        ap.add_argument("--identifier-text", dest="identifier_text", action="store_true",
                        help="Make VARCHAR(n) identifier columns text (no rewrite; a brief "
                             "exclusive lock per table)")
        ap.add_argument("--idmap-indexes", dest="idmap_indexes", action="store_true",
                        help="Build the idmap's covering (yuid, uri) index CONCURRENTLY and "
                             "drop the (yuid) one it replaces")
        ap.add_argument("--keep-old-index", dest="keep_old_index", action="store_true",
                        help="With --idmap-indexes: keep the old (yuid) index")
        ap.add_argument("--expire-yuids", dest="expire_yuids", type=int, metavar="DAYS",
                        help="Delete the idmap's YUIDs (and their member rows), and the "
                             "member URIs, that no build has seen for more than DAYS days")
        ap.add_argument("--namespace", type=str, metavar="NAMES",
                        help="With --expire-yuids: only member URIs under these, separated "
                             "by commas (source names, URI prefixes, or stored prefixes "
                             "ending ':')")
        ap.add_argument("--dry-run", dest="dry_run", action="store_true",
                        help="With --expire-yuids: count what would be deleted, delete nothing")
        ap.add_argument("--cache", type=str,
                        help="Cache types separated by commas (default: datacache, recordcache)")
        ap.add_argument("--map", type=str,
                        help="Maps to --vacuum or report --bloat on, separated by commas, "
                             "or 'all'")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running")

    # --- targets -------------------------------------------------------------

    def tables(self, args, defaults=None):
        """``[(source name, cache type, cache)]``: the cache tables selected,
        in configuration order, whatever their backend. Without ``--cache``,
        `defaults` (cache types for every group) or manage-data.py's list."""
        which = getattr(args, "source", None) or "all"
        named = targets.split(args.cache) if getattr(args, "cache", None) else None
        if which == "all":
            selected = targets.all_sources(self.configs)
        else:
            selected = targets.sources(self.configs, which)
        out = []
        for group, cfg in selected:
            types = named or defaults or (RESULT_CACHES if group == "results" else SOURCE_CACHES)
            for t in types:
                cache = cfg.get(t)
                if cache is not None:
                    out.append((cfg["name"], t, cache))
        return out

    def maps(self, args):
        """``[(name, store)]`` for ``--map``."""
        which = getattr(args, "map", None)
        if not which:
            return []
        return [(m, targets.map_store(self.configs, m)) for m in targets.maps(self.configs, which)]

    # --- the actions -----------------------------------------------------------

    @staticmethod
    def _postgres(store, label, skipped, kind=PostgresStorage):
        """Whether `store` is one this command maintains: a cache kept in
        Postgres (a `PostgresStorage`: `PooledCache`, which has every
        action's method), or for a map `kind`, the Postgres identity map,
        the one map with indexes to report and a vacuum (the reference
        queues are skipped). Else `label` goes on `skipped`."""
        if isinstance(store, kind):
            return True
        skipped.append(label)
        return False

    def report_bloat(self, tables, maps, skipped):
        for name, t, cache in tables:
            if self._postgres(cache, f"{name} {t}", skipped):
                logger.info(cache.bloat_line())
        for m, store in maps:
            if self._postgres(store, f"map {m}", skipped, PostgresIdMap):
                sizes = store.index_sizes()
                logger.info(f"map {m}: " + ", ".join(f"{k} {_fmt(v)}" for k, v in sorted(sizes.items())))

    def drop_time_indexes(self, tables, skipped):
        dropped = 0
        for name, t, cache in tables:
            if self._postgres(cache, f"{name} {t}", skipped):
                dropped += bool(cache.drop_time_index())
        logger.info(f"dropped {dropped} insert_time index(es)")

    def identifier_text(self, tables, skipped):
        changed = 0
        for name, t, cache in tables:
            if self._postgres(cache, f"{name} {t}", skipped):
                changed += bool(cache.identifier_to_text())
        logger.info(f"made {changed} identifier column(s) text")
        return changed

    def idmap_indexes(self, keep_old):
        idmap = self.configs.get_idmap()
        if not isinstance(idmap, PostgresIdMap):
            raise ValueError(f"the idmap ({type(idmap).__name__}) is not the Postgres one; "
                             f"--idmap-indexes has nothing to build")
        idmap.ensure_covering_indexes(drop_old=not keep_old)

    def rewrite(self, tables, skipped):
        for name, t, cache in tables:
            if self._postgres(cache, f"{name} {t}", skipped):
                logger.info(f"Rewriting {name} {t}")
                cache.rewrite()

    def expiry_scope(self, namespaces=None):
        """``(idmap, kw)``: the idmap whose YUIDs expire and the `only` /
        `keep` prefixes its `expire_yuids` takes (`--namespace`, the
        record's ``keepMissing``), resolved before any action runs, so a
        name that means nothing stops the command before it touches
        anything."""
        idmap = self.configs.get_idmap()
        if not isinstance(idmap, PostgresIdMap):
            raise ValueError(f"the idmap ({type(idmap).__name__}) is not the Postgres one; "
                             f"it records no missing YUIDs to expire")
        kw = {}
        if namespaces:
            kw["only"] = idmap.expiry_prefixes(targets.split(namespaces))
            if not kw["only"]:
                raise ValueError("--namespace names nothing")
        keep = idmap.keep_missing
        if keep:
            kw["keep"] = idmap.expiry_prefixes(keep)
        return idmap, kw

    def expire_yuids(self, days, dry_run, scope):
        idmap, kw = scope
        cutoff = idmap.expiry_token(days)
        since = AbstractIdmap.token_date(cutoff)
        logger.info(f"Expiring what has been missing since before {since} ({days} days)"
                    + (": a dry run, nothing is deleted" if dry_run else ""))
        if kw.get("only"):
            logger.info(f"Only member URIs under (--namespace): {', '.join(kw['only'])}")
        if kw.get("keep"):
            logger.info(f"Never expired (the idmap's keepMissing): {', '.join(kw['keep'])}")
        report = idmap.expiry_report(cutoff, **kw)
        for line in expiry_lines(report, since, dry_run, bool(kw.get("only"))):
            logger.info(line)
        y, u = report["yuids"], report["uris"]
        planned = {"yuids": y["expiring"], "members": y["members"], "uris": u["expiring"],
                   "cutoff": cutoff}
        if dry_run:
            return planned
        if not (y["expiring"] or u["expiring"]):
            logger.info("Nothing to delete")
            return {**planned, "yuids": 0, "members": 0, "uris": 0}
        got = idmap.expire_yuids(cutoff, **kw)
        logger.info(f"Deleted {got['yuids']:,} YUIDs and their {got['members']:,} member rows, "
                    f"and {got.get('uris', 0):,} member URIs")
        if got["yuids"] or got["members"] or got.get("uris"):
            from lux_pipeline.process.base.uploader import backup_reminder
            reminder = backup_reminder(self.configs, getattr(self.configs, "idmap_name", None))
            if reminder:
                logger.warning(reminder)
        return got

    def vacuum(self, tables, maps, skipped):
        for name, t, cache in tables:
            if self._postgres(cache, f"{name} {t}", skipped):
                logger.info(f"Vacuuming {name} {t}")
                cache.optimize()
        for m, store in maps:
            if self._postgres(store, f"map {m}", skipped, PostgresIdMap):
                logger.info(f"Vacuuming map {m}")
                store.optimize()

    # --- the command -------------------------------------------------------

    def process(self, args, rest):
        super().process(args, rest)
        days = getattr(args, "expire_yuids", None)
        chosen = [a for a in ACTIONS
                  if (days is not None if a == "expire_yuids" else getattr(args, a, False))]
        if not chosen:
            raise ValueError("Nothing to do: give --vacuum, --bloat, --rewrite, "
                             "--drop-time-indexes, --identifier-text, --idmap-indexes "
                             "or --expire-yuids")
        if getattr(args, "keep_old_index", False) and not args.idmap_indexes:
            raise ValueError("--keep-old-index goes with --idmap-indexes")
        if days is not None and days < 0:
            raise ValueError("--expire-yuids takes a number of days, 0 or more")
        if getattr(args, "dry_run", False) and days is None:
            raise ValueError("--dry-run goes with --expire-yuids")
        if getattr(args, "namespace", None) and days is None:
            raise ValueError("--namespace goes with --expire-yuids")
        if args.rewrite:
            which = getattr(args, "source", None)
            if not which or which in ("all", *targets.SOURCE_TYPES):
                raise ValueError("--rewrite locks each table and needs its size again in free "
                                 "disk: name the sources (--source a,b) and caches (--cache)")
            if not getattr(args, "cache", None):
                raise ValueError("--rewrite needs --cache: the cache types to rewrite")
        if any(a != "bloat" for a in chosen):
            Runs.of(self.configs).refuse_while_building("pg-maintain", getattr(args, "force", False))

        # resolve everything before touching anything, so a typo does nothing
        tables = self.tables(args)
        scope = self.expiry_scope(getattr(args, "namespace", None)) if days is not None else None
        id_tables = self.tables(args, IDENTIFIER_CACHES) if args.identifier_text else []
        maps = self.maps(args)
        skipped = []
        if args.bloat:
            with _step("--bloat"):
                self.report_bloat(tables, maps, skipped)
        if args.drop_time_indexes:
            with _step("--drop-time-indexes"):
                self.drop_time_indexes(tables, skipped)
        if args.identifier_text:
            with _step("--identifier-text"):
                self.identifier_text(id_tables, skipped)
        if args.idmap_indexes:
            with _step("--idmap-indexes"):
                self.idmap_indexes(args.keep_old_index)
        if args.rewrite:
            with _step("--rewrite"):
                self.rewrite(tables, skipped)
        expired = None
        if days is not None:
            with _step("--expire-yuids"):
                expired = self.expire_yuids(days, getattr(args, "dry_run", False), scope)
        if args.vacuum:
            with _step("--vacuum"):
                self.vacuum(tables, maps, skipped)
        skipped = sorted(set(skipped))
        if skipped:
            logger.info(f"skipped, not Postgres tables: {', '.join(skipped)}")
        out = {"actions": chosen, "tables": [(n, t) for n, t, _ in tables],
               "maps": [m for m, _ in maps], "skipped": skipped}
        if expired is not None:
            out["expired"] = expired
        return out


def expiry_lines(report, since, dry_run, narrowed):
    """`IdMap.expiry_report` as lines: for the YUIDs and then the member
    URIs, how many are missing, then where each of them stands (not under
    --namespace, missing too briefly, kept by keepMissing, deleted)."""
    fate = "would be deleted" if dry_run else "to delete"
    out = []
    for key, title in (("yuids", "YUIDs no cluster took"),
                       ("uris", "Member URIs no cluster took, under a YUID that stays")):
        r = report[key]
        if not r["missing"]:
            out.append(f"{title}: none")
            continue
        out.append(f"{title}: {r['missing']:,}, the first missing since "
                   f"{AbstractIdmap.token_date(r['oldest'])}")
        rows = [("not under --namespace", r["outside"])] if narrowed else []
        rows += [(f"missing since {since} or later, kept for now", r["recent"]),
                 ("missing longer, kept by keepMissing", r["kept"]),
                 (f"missing longer, {fate}", r["expiring"])]
        label_w = max(len(label) for label, _ in rows) + 1
        n_w = max(len(f"{n:,}") for _, n in rows)
        for label, n in rows:
            line = f"  {label + ':':<{label_w}} {n:>{n_w},}"
            if key == "yuids" and label.endswith(fate):
                line += f", with their {r['members']:,} member rows"
            out.append(line)
    return out


@contextmanager
def _step(name):
    """Log an action's start and how long it took, or that it failed
    after how long: the run's log says where the time went."""
    logger.info(f"pg-maintain {name}: starting")
    start = time.monotonic()
    try:
        yield
    except BaseException:
        logger.error(f"pg-maintain {name}: failed after {_elapsed(time.monotonic() - start)}")
        raise
    logger.info(f"pg-maintain {name}: done in {_elapsed(time.monotonic() - start)}")


def _elapsed(seconds):
    seconds = int(seconds)
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m{seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m"


def _fmt(n):
    for unit in ("B", "kB", "MB", "GB", "TB"):
        if abs(n) < 1024 or unit == "TB":
            return f"{n:.0f}{unit}" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024
