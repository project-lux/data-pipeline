"""LUX's identifiers for Wikidata: an upload whose file is a plan.

Wikidata items carry the record they are in LUX as `Yale LUX ID` (P13591),
``<slug>/<uuid>``. `LuxIdUploader` works out what those should be against
what they are; a `WikidataItem` is one item's side of that, and settles
what it needs. A plan a person has checked is sent with ``--file``: the
uploader decides what goes and the transfer (`process.network.wikidata.
WikidataTransfer`) makes the edits. docs/wikidata-ids.md is the operator's
guide.
"""

import csv
import datetime
import logging
import os
import re
from collections import Counter

from lux_pipeline.artifacts.base import ArtifactError, sparql_rows, tsv_iri, tsv_literal
from lux_pipeline.artifacts.wikidata import PLAN_MARK, BotEdits
from lux_pipeline.process.base.uploader import BaseUploader
from lux_pipeline.process.update.cascade import uuid_of
from lux_pipeline.process.update.changes import read_json, write_json
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.progress import Run
from lux_pipeline.sources.wikidata.base import LUX_ID_PROPERTY, SPARQL_ENDPOINT
from lux_pipeline.storage.idmap import snapshot

logger = logging.getLogger("lux_pipeline")

NONE = frozenset()
# an item's id; records reach a few hundred by ``q123``, which is the same item
QID = re.compile(r"[Qq]([1-9][0-9]*)")


class WikidataItem:
    """One Wikidata item: the LUX ids it has, and the ones it should.

    ``on_item`` its values now, ``deprecated`` the ones marked wrong there,
    ``malformed`` the ones that are not LUX ids, ``wanted`` the published
    records it is in, ``uploaded`` what the bot has given it. `settle`
    gives ``changes`` (rows of ``plan.tsv``), ``review`` (the kinds of
    look a person should take) and ``unlinked`` (the bot's ids nothing in
    LUX confirms or contradicts any more)."""

    __slots__ = ("qid", "on_item", "deprecated", "malformed", "wanted", "uploaded",
                 "changes", "review", "unlinked")

    def __init__(self, qid):
        self.qid = qid
        # over a million of these, most with one or two of the sets filled
        self.on_item = self.deprecated = self.malformed = self.wanted = self.uploaded = NONE
        self.changes, self.review, self.unlinked = (), (), NONE

    def add(self, group, value):
        """Put `value` in the set named `group`."""
        have = getattr(self, group)
        if have:
            have.add(value)
        else:
            setattr(self, group, {value})

    def absorb(self, old):
        """Take over from `old`, an item since merged into this one."""
        for group in ("wanted", "uploaded"):
            for value in getattr(old, group):
                self.add(group, value)
            setattr(old, group, NONE)

    @staticmethod
    def class_of(lux_id):
        return lux_id.split("/")[0]

    def settle(self, live, linked, remove_unlinked=False, shared=lambda v: False):
        """Work out ``changes``, ``review`` and ``unlinked``; `live(value)`
        is whether LUX publishes that record, `linked(value)` whether that
        record has any Wikidata item, `shared(value)` whether other items
        are in that record too.

        An item may be a record of each class (a person, and the concept
        of them as a subject): it gets all of them. Two records of one
        class are one thing LUX failed to merge: it gets neither. A record
        other items are in too is several things LUX may have merged
        wrongly, or one Wikidata has twice: until a person (or a model)
        has said which, nothing of that class changes on the item. A value
        gone since the bot uploaded it is never put back, and a live
        record's value somebody else gave the item is theirs to change.

        A value is wrong when its record is gone, or LUX has another item
        for the record or another record of its class for the item. One
        with neither is unlinked: LUX lost what joined them (mostly
        VIAF, no longer a source), which does not make it wrong. It stays, unless
        `remove_unlinked`."""
        class_of, changes, kinds = self.class_of, [], set()
        if self.malformed:
            kinds.add("malformed")
        per_class = Counter(map(class_of, self.wanted))
        twice = {v for v in self.wanted if per_class[class_of(v)] > 1}
        if twice:
            kinds.add("same_class")
        held = {v for v in self.wanted - twice if shared(v)}
        if held:
            kinds.add("shared_record")
        # its class, and the record by uuid: its value as another class
        held_classes, held_uuids = set(map(class_of, held)), set(map(uuid_of, held))
        right = self.wanted - twice - held
        rest = {v for v in self.on_item - right
                if class_of(v) not in held_classes and uuid_of(v) not in held_uuids}
        theirs = {v for v in rest if live(v) and v not in self.uploaded}
        if theirs:
            kinds.add("added_by_hand")
        wrong = rest - theirs
        self.unlinked = {v for v in wrong if live(v) and not linked(v)
                         and class_of(v) not in per_class}
        wrong = sorted(wrong if remove_unlinked else wrong - self.unlinked)

        def change(action, old, new):
            why = ("new" if not old else "same_class" if old in twice
                   else "unlinked" if old in self.unlinked
                   else "other_record" if live(old) else "dead")
            changes.append((self.qid, action, old, new, why))

        put = []
        for new in sorted(right - self.on_item):
            cls = class_of(new)
            if new in self.deprecated:
                kinds.add("deprecated")
            elif cls in map(class_of, theirs):
                pass                            # already under added_by_hand
            elif old := next((v for v in wrong if class_of(v) == cls), None):
                wrong.remove(old)
                change("replace", old, new)
            elif cls in map(class_of, self.uploaded - self.on_item):
                kinds.add("removed_since_upload")
            elif not self.malformed:
                put.append(new)
        # what is left over in other classes: a record that changed class
        for old in wrong:
            if put:
                change("replace", old, put.pop(0))
            else:
                change("remove", old, "")
        for new in put:
            change("add", "", new)
        self.changes, self.review = changes, sorted(kinds)


class LuxIdUploader(BaseUploader):
    """What Wikidata's Yale LUX IDs should become::

        {
            "name": "wikidata_ids", "type": "upload",
            "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader",
            "dest": "https://www.wikidata.org/"
        }

    ``lux upload --type wikidata_ids`` compares three things:

    * the records each item is in (`read_lux`): the idmap's snapshot, only
      YUIDs the merged recordcache holds (what LUX publishes);
    * the ids on Wikidata now and the items merged there (`read_wikidata`);
    * the bot's edits (`read_uploads`), which tell a value a person removed
      or moved from one never added: the artifact ``edits`` names
      (`artifacts.wikidata.BotEdits`), brought up to date first.

    and writes ``plan.tsv``, ``review.tsv`` and ``plan.json`` to
    ``<data_dir>/wikidata_ids/plan-<UTC time>/``. That is all it does:
    a plan is for a person to check (`needs_review`), then ``lux upload
    --type wikidata_ids --file <plan>`` sends it (`uploads_from`): its
    edits, but its removals only with ``--remove``, only the first
    ``--limit`` edits, at most ``perMinute`` requests a minute over all the
    workers (default 60). ``maxChange`` is the
    share of the values on Wikidata a plan may replace or remove before it
    is refused: a merged cache half built, or another map, looks like that.
    ``--remove-unlinked`` removes the ids LUX no longer has a link for too.

    The idmap must be the published one: YUIDs are random, so another
    machine's (a development build's) mean nothing on Wikidata.
    `check_canonical` refuses unless the machine's own ``.env`` says so."""

    needs_review = True
    options = ("remove_unlinked", "remove", "limit")
    dest_prefix = "https://www.wikidata.org/"
    optional_keys = {"maxChange": 0.25, "edits": "wikidata_lux_id_edits", "perMinute": 60}

    # each edit's summary; `PLAN_MARK` lets `BotEdits` tell an edit a plan
    # made from one a person made as the bot
    SUMMARIES = {"add": f"the Yale LUX record of this item {PLAN_MARK}",
                 "replace": f"the Yale LUX record of this item now: the old one is gone, or "
                            f"another item's {PLAN_MARK}",
                 "remove": f"not this item's Yale LUX record: gone, or another item's "
                           f"{PLAN_MARK}"}
    # the items of a plan one upload (a worker's turn) takes
    ITEMS_PER_UPLOAD = 500

    STATEMENTS = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX ps: <http://www.wikidata.org/prop/statement/>
PREFIX wikibase: <http://wikiba.se/ontology#>
SELECT ?item ?lux ?rank WHERE {{
  ?item p:{LUX_ID_PROPERTY} ?st . ?st ps:{LUX_ID_PROPERTY} ?lux ; wikibase:rank ?rank }}"""
    MERGED = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX owl: <http://www.w3.org/2002/07/owl#>
SELECT DISTINCT ?from ?to WHERE {{ ?from owl:sameAs ?to . ?to p:{LUX_ID_PROPERTY} ?st }}"""

    PLAN_COLS = ("item", "action", "old", "new", "reason")
    REVIEW_COLS = ("item", "kind", "on_item", "in_lux", "uploaded_to", "now_on")
    # keys asked of the merged recordcache at once
    BATCH = 5000
    # fewer of the uploaded items than this with a value now: an answer cut
    # short, not Wikidata
    MIN_STILL_THERE = 0.75

    def __init__(self, record, cfgs):
        super().__init__(record, cfgs)
        self.items = {}
        self.idmap = self.codec = self.cache = None

    @classmethod
    def record_problems(cls, record):
        problems = []
        share = record.get("maxChange")
        if share is not None and (isinstance(share, bool) or not isinstance(share, (int, float))
                                  or not 0 < share <= 1):
            problems.append(f"maxChange should be a share, over 0 and at most 1, not {share!r}")
        rate = record.get("perMinute")
        if rate is not None and (isinstance(rate, bool) or not isinstance(rate, int)
                                 or not 0 < rate <= 200):
            problems.append(f"perMinute should be a whole number of requests, 1 to 200, "
                            f"not {rate!r}")
        return problems

    def check_canonical(self):
        """Raise ``RuntimeError`` unless this machine's environment says its
        idmap is the one LUX publishes. The system record is shared by
        every machine, so a value from there does not count."""
        cfgs = self.configs
        if "canonical_idmap" not in cfgs.settings_from_env:
            raise RuntimeError(
                "LUX_CANONICAL_IDMAP is not set in this machine's .env: only the machine whose "
                "idmap LUX is published from may say what Wikidata's LUX ids should be. There, "
                "and only there, set it to the map's name")
        if cfgs.canonical_idmap != cfgs.idmap_name:
            raise RuntimeError(f"LUX_CANONICAL_IDMAP is {cfgs.canonical_idmap!r}, but the idmap "
                               f"in use is {cfgs.idmap_name!r}")

    def local_dir(self):
        return os.path.join(self.configs.data_dir, "wikidata_ids")

    def open_stores(self):
        """The idmap and the merged recordcache: `lux upload` builds no
        component itself."""
        self.idmap = self.configs.get_idmap()
        self.codec = snapshot.Codec.for_idmap(self.idmap)
        self.cache = self.configs.instantiate("merged", "results")["recordcache"]

    # ------------------------------------------------------- what there is

    def item(self, qid):
        found = self.items.get(qid)
        if found is None:
            found = self.items[qid] = WikidataItem(qid)
        return found

    def is_lux_id(self, value):
        return self.codec.is_yuid(f"{self.codec.yuid_prefix}{value}")

    def read_uploads(self):
        """What the bot has given each item, from its edits: the artifact
        must have been made, and is brought up to date. What the bot took
        back stays: its removals of July 2025 were corrections by hand, so
        those are not put back either."""
        name = self.record.get("edits") or self.optional_keys["edits"]
        artifacts = self.configs.artifacts_cache
        if name not in self.configs.artifacts or artifacts.path(name) is None:
            raise RuntimeError(f"artifact {name} has not been made here, and without it an id a "
                               f"person removed cannot be told from one never added "
                               f"(docs/wikidata-ids.md)")
        artifacts.make(name)
        for _, _, qid, action, value in BotEdits.read(artifacts.path(name)):
            if not self.is_lux_id(value):
                continue
            if not action.startswith("wbremoveclaims"):
                self.item(qid).add("uploaded", value)
            elif BotEdits.planned(action):
                # a plan took it away: if LUX has it for the item again, it
                # goes back
                self.item(qid).uploaded.discard(value)
        if not any(i.uploaded for i in self.items.values()):
            raise RuntimeError(f"artifact {name} has no LUX id the bot added")

    def published(self, lux_ids):
        """Those of `lux_ids` whose record the merged recordcache holds."""
        out = set()
        for part in in_batches(sorted(lux_ids, key=uuid_of), self.BATCH):
            built = self.cache.has_multi([uuid_of(x) for x in part])
            out.update(x for x in part if uuid_of(x) in built)
        return out

    def read_lux(self):
        """The Wikidata items in every published record's cluster. Needs
        the idmap's snapshot: read from Postgres this would be a scan of
        the whole map."""
        why = snapshot.problem(self.configs, self.idmap)
        if why is not None:
            raise RuntimeError(f"no usable idmap snapshot: {why} (lux identify and lux merge "
                               f"make it)")
        reader = snapshot.SnapshotIdMap(snapshot.snapshot_path(self.configs), self.idmap)
        broken = set()
        try:
            for part in in_batches(reader.iter_members("wikidata"), self.BATCH):
                clusters = {yuid.removeprefix(self.codec.yuid_prefix): qids for yuid, qids in part}
                for lux_id in self.published(clusters):
                    for ident in clusters[lux_id]:
                        if m := QID.fullmatch(ident):
                            self.item(f"Q{m[1]}").add("wanted", lux_id)
                        else:
                            broken.add(ident)
        finally:
            reader.shutdown()
        if broken:
            logger.warning(f"upload {self.name}: {len(broken):,} Wikidata identifiers in LUX "
                           f"records are not an item's, left out: "
                           f"{', '.join(sorted(broken)[:20])}")

    def ask(self, query, names, path):
        """The rows of `query`'s answer, its items (IRIs in the wikidata
        source's namespace) as their ids. A broken row is an error: a value
        missed here would be added again."""
        namespace = self.configs.external["wikidata"]["namespace"]
        for cells in sparql_rows(SPARQL_ENDPOINT, query, path, names):
            if None in cells:
                raise ArtifactError(f"{SPARQL_ENDPOINT}: a broken row in the answer: {cells}")
            yield tuple((tsv_iri(c) or "").removeprefix(namespace) or tsv_literal(c)
                        for c in cells)

    def read_wikidata(self, path):
        """Every LUX id on Wikidata with its rank, then the items merged
        into one that has any: what is known of those moves to it. `path`
        is where an answer is kept while it is read."""
        for qid, value, rank in self.ask(self.STATEMENTS, ("item", "lux", "rank"), path):
            if value is not None:                   # None: "some value"
                self.item(qid).add("deprecated" if rank.endswith("DeprecatedRank") else
                                   "on_item" if self.is_lux_id(value) else "malformed", value)
        for old, new in self.ask(self.MERGED, ("from", "to"), path):
            if old in self.items:
                self.item(new).absorb(self.items[old])

        given = [i for i in self.items.values() if i.uploaded]
        still = sum(bool(i.on_item or i.deprecated) for i in given)
        if still < self.MIN_STILL_THERE * len(given):
            raise RuntimeError(f"only {still:,} of the {len(given):,} items given a LUX id have "
                               f"one now: Wikidata's answer looks incomplete")

    # -------------------------------------------------------- what to change

    def settle(self):
        """Settle every item LUX or Wikidata has anything for; returns
        them, in order."""
        wanted, there = set(), set()
        for i in self.items.values():
            wanted |= i.wanted
            there |= i.on_item
        live = (wanted | self.published(there - wanted)).__contains__
        items = sorted((i for i in self.items.values() if i.on_item or i.malformed or i.wanted),
                       key=lambda i: int(i.qid[1:]))
        # by uuid: a record that changed class is still the same one
        uuids = {uuid_of(v) for v in wanted}
        per_record = Counter(v for i in items for v in i.wanted)
        for i in items:
            i.settle(live, lambda v: uuid_of(v) in uuids,
                     bool(self.params.get("remove_unlinked")), lambda v: per_record[v] > 1)
        return items

    def review_rows(self, items):
        """``review.tsv``: each item to look at, and where else its ids
        were uploaded to or are now."""
        look = [i for i in items if i.review]
        involved = set().union(*(i.on_item | i.wanted | i.uploaded for i in look))
        uploaded_to, now_on = {}, {}
        for i in self.items.values():
            for where, values in ((uploaded_to, i.uploaded), (now_on, i.on_item)):
                for v in values & involved:
                    where.setdefault(v, set()).add(i.qid)

        def text(values):
            return " ".join(sorted(values))

        def others(i, where, values):
            return text({q for v in values for q in where.get(v, ())} - {i.qid})

        for i in look:
            for kind in i.review:
                yield (i.qid, kind, text(i.on_item | i.malformed), text(i.wanted),
                       others(i, uploaded_to, i.on_item),
                       others(i, now_on, i.wanted | i.uploaded))

    def summary(self, items):
        """``plan.json``: the counts."""
        changes = [c for i in items for c in i.changes]
        statements = sum(len(i.on_item) for i in items)
        share = sum(action != "add" for _, action, *_ in changes) / max(statements, 1)
        limit = self.record.get("maxChange") or self.optional_keys["maxChange"]
        return {
            "made_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "machine": getattr(self.configs, "machine_alias", None),
            "idmap": self.configs.idmap_name,
            "token": self.idmap.update_token,
            "items_in_lux": sum(bool(i.wanted) for i in items),
            "items_on_wikidata": sum(bool(i.on_item) for i in items),
            "statements_on_wikidata": statements,
            "items_unchanged": sum(not (i.changes or i.review or i.unlinked)
                                   for i in items),
            "unlinked": sum(len(i.unlinked) for i in items),
            "changes": dict(sorted(Counter(f"{c[1]}: {c[4]}" for c in changes).items())),
            "items_to_edit": sum(bool(i.changes) for i in items),
            "review": dict(sorted(Counter(k for i in items for k in i.review).items())),
            "altered_share": round(share, 4),
            "max_change": limit,
            "over_limit": share > limit,
        }

    @staticmethod
    def write_tsv(path, cols, rows):
        with open(path, "w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh, delimiter="\t", lineterminator="\n")
            w.writerow(cols)
            w.writerows(rows)

    def get_uploads(self):
        """Make the plan. Raises, having written it, when it is over
        ``maxChange``."""
        self.check_canonical()
        self.open_stores()
        self.items = {}
        self.read_uploads()
        self.read_lux()
        if not any(i.wanted for i in self.items.values()):
            raise RuntimeError("no published record has a Wikidata item: is the merged "
                               "recordcache built?")
        now = datetime.datetime.now(datetime.timezone.utc)
        out = os.path.join(self.local_dir(), f"plan-{now:%Y%m%dT%H%M%SZ}")
        os.makedirs(out)
        self.read_wikidata(os.path.join(out, "wikidata.tsv"))
        items = self.settle()
        plan = os.path.join(out, "plan.tsv")
        self.write_tsv(plan, self.PLAN_COLS, (c for i in items for c in i.changes))
        self.write_tsv(os.path.join(out, "review.tsv"), self.REVIEW_COLS, self.review_rows(items))
        s = self.summary(items)
        write_json(os.path.join(out, "plan.json"), s)
        logger.info(f"upload {self.name}: {s['items_to_edit']:,} items to edit "
                    f"({self.counts(s['changes'])}), {s['items_unchanged']:,} need nothing; "
                    f"{s['unlinked']:,} unlinked ids "
                    f"{'removed' if self.params.get('remove_unlinked') else 'left alone'}; "
                    f"in review.tsv: {self.counts(s['review'])}")
        if s["over_limit"]:
            raise RuntimeError(
                f"the plan changes {s['altered_share']:.0%} of the values on Wikidata, more than "
                f"maxChange ({s['max_change']:.0%}): check the build and the idmap, and {out}")
        return [{"src": plan, "dest": self.destination(), "label": f"{self.name}/plan.tsv"}]

    # ----------------------------------------------------------- sending one

    def plan_files(self, path):
        """``(plan.json's counts, plan.tsv's path)`` for `path`, a plan's
        directory or its ``plan.tsv``."""
        path = os.path.abspath(os.path.expanduser(path))
        top = os.path.dirname(path) if os.path.isfile(path) else path
        summary, plan = os.path.join(top, "plan.json"), os.path.join(top, "plan.tsv")
        if not (os.path.isfile(summary) and os.path.isfile(plan)):
            raise FileNotFoundError(f"upload {self.name}: {path} is not a plan (a directory with "
                                    f"plan.json and plan.tsv, which lux upload --type {self.name} "
                                    f"makes)")
        return read_json(summary), plan

    def check_plan(self, summary):
        """Raise ``RuntimeError`` unless the plan was made here, from this
        idmap as it is now, and is not over ``maxChange``."""
        machine = getattr(self.configs, "machine_alias", None)
        if summary.get("machine") != machine:
            raise RuntimeError(f"the plan was made on {summary.get('machine')!r}, and this is "
                               f"{machine!r}: send it from where it was made")
        if summary.get("idmap") != self.configs.idmap_name:
            raise RuntimeError(f"the plan was made from idmap {summary.get('idmap')!r}, not "
                               f"{self.configs.idmap_name!r}")
        if summary.get("over_limit"):
            raise RuntimeError(f"the plan changes {summary.get('altered_share'):.0%} of the "
                               f"values on Wikidata, more than maxChange: it is not sent")
        token = self.configs.get_idmap().update_token
        if summary.get("token") != token:
            raise RuntimeError(f"the plan was made at update token {summary.get('token')}, and "
                               f"the idmap is at {token} now: a build has run since, so make a "
                               f"new plan (lux upload --type {self.name})")

    def read_plan(self, plan):
        """``plan.tsv``'s rows, grouped by item in its order."""
        with open(plan, newline="", encoding="utf-8") as fh:
            rows = csv.reader(fh, delimiter="\t", lineterminator="\n")
            if tuple(next(rows, ())) != self.PLAN_COLS:
                raise ValueError(f"upload {self.name}: {plan} is not a plan "
                                 f"({', '.join(self.PLAN_COLS)})")
            items = {}
            for row in rows:
                items.setdefault(row[0], []).append(tuple(row))
        return items

    def uploads_from(self, path):
        """The edits of a plan a person has checked (`check_plan`), its
        items in turns of `ITEMS_PER_UPLOAD`: each item in one upload, so
        one worker. Its removals are left out but with ``--remove``; with
        ``--limit N``, only its first N edits, whole items."""
        self.check_canonical()
        summary, plan = self.plan_files(path)
        self.check_plan(summary)
        items = self.read_plan(plan)
        left_out = 0
        if not self.params.get("remove"):
            for qid in list(items):
                kept = [r for r in items[qid] if r[1] != "remove"]
                left_out += len(items[qid]) - len(kept)
                if kept:
                    items[qid] = kept
                else:
                    del items[qid]
        limit = self.params.get("limit")
        if limit:
            taken, total = {}, 0
            for qid, rows in items.items():
                if total and total + len(rows) > limit:
                    break
                taken[qid] = rows
                total += len(rows)
            items = taken
        edits = sum(len(r) for r in items.values())
        logger.info(f"upload {self.name}: {edits:,} edit(s) to {len(items):,} item(s) of "
                    f"{os.path.dirname(plan)}"
                    + (f", the first {limit:,} at most" if limit else "")
                    + (f"; {left_out:,} removal(s) left out (--remove makes them)"
                       if left_out else ""))
        if not items:
            raise ValueError(f"upload {self.name}: nothing in {plan} to send")
        qids, dest, out = list(items), self.destination(), []
        for start in range(0, len(qids), self.ITEMS_PER_UPLOAD):
            part = qids[start:start + self.ITEMS_PER_UPLOAD]
            out.append({"src": plan, "dest": dest, "label": f"{self.name}/{part[0]}-{part[-1]}",
                        "rows": [r for q in part for r in items[q]]})
        return out

    def per_minute(self):
        """This worker's share of ``perMinute``."""
        rate = self.record.get("perMinute") or self.optional_keys["perMinute"]
        return rate / max(self.max_slice, 1)

    def process(self, upload):
        """Make one upload's edits (`WikidataTransfer.upload`), logged in
        once per worker; each row a line of ``w<n>.edits``."""
        if getattr(self, "_wikidata", None) is None:
            self._wikidata = self.transfer()
        log = Run(self.run_prefix).edits_path(max(self.my_slice, 0)) if self.run_prefix else None
        return self._wikidata.upload(
            upload["src"], upload["dest"], self.progress, upload["label"], rows=upload["rows"],
            prop=LUX_ID_PROPERTY, summaries=self.SUMMARIES, kind=WikidataItem.class_of,
            per_minute=self.per_minute(), log_path=log)

    @staticmethod
    def counts(numbers):
        return ", ".join(f"{k} {n:,}" for k, n in numbers.items()) or "nothing"
