"""LUX's identifiers for Wikidata: a plan, and its edits.

Wikidata items carry the record they are in LUX as `Yale LUX ID` (P13591),
``<slug>/<uuid>``. Two uploads: `LuxIdPlanner`, on the machine LUX is
published from, works out what those should be against what they are and
sends the plan to S3; `LuxIdUploader`, anywhere, takes the latest plan and
makes its edits (the transfer `process.network.wikidata.WikidataTransfer`).
A `WikidataItem` is one item's side of a plan, and settles what it needs.
docs/wikidata-ids.md is the operator's guide.
"""

import csv
import datetime
import json
import logging
import os
import re
import shutil
from collections import Counter

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.wikidata import PLAN_MARK, BotEdits
from lux_pipeline.process.base.uploader import SIGNATURE, BaseUploader, NothingDue, UploadSignature
from lux_pipeline.process.network.base import transfer_for
from lux_pipeline.process.network.sparql import SparqlClient, tsv_iri, tsv_literal
from lux_pipeline.process.network.wikidata import WIKIDATA, WikidataTransfer
from lux_pipeline.process.update.base import uuid_of
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.process.utils.io import md5_file, read_json, write_json
from lux_pipeline.progress import Run, pid_alive
from lux_pipeline.sources.wikidata.base import LUX_ID, LUX_ID_PROPERTY, SPARQL_ENDPOINT
from lux_pipeline.storage.idmap.snapshot import Codec, IdmapSnapshot, SnapshotIdMap

logger = logging.getLogger("lux_pipeline")

NONE = frozenset()
# an item's id; records reach a few hundred by ``q123``, which is the same item
QID = re.compile(r"[Qq]([1-9][0-9]*)")
# an item in a row of a plan: the planner writes ``Q123`` only
PLAN_ITEM = re.compile(r"Q[1-9][0-9]*")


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


# the pointer to the latest plan, below the planner's ``dest``
LATEST_PLAN = "latest-plan.json"
# a plan's directory, as `LuxIdPlanner.make_plan` names it
PLAN_DIR = re.compile(r"plan-[0-9]{8}T[0-9]{6}Z")


class LuxIdPlans(BaseUploader):
    """What the planner and the sender share: a plan is a directory,
    ``plan-<UTC time>/``, of ``plan.tsv`` (`PLAN_COLS`), ``review.tsv``,
    ``plan.json`` (the counts, and ``files``: ``plan.tsv``'s md5, bytes
    and rows) and ``signature.json`` (`UploadSignature`: the planner
    record's key over every file, the directory's name and the idmap's
    update token)."""

    PLAN_COLS = ("item", "action", "old", "new", "reason")
    PLAN = "plan.tsv"
    SUMMARY = "plan.json"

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

    def plan_files(self, path):
        """``(plan.json's counts, plan.tsv's path)`` for `path`, a plan's
        directory or its ``plan.tsv``."""
        path = os.path.abspath(os.path.expanduser(path))
        top = os.path.dirname(path) if os.path.isfile(path) else path
        summary, plan = os.path.join(top, self.SUMMARY), os.path.join(top, self.PLAN)
        if not (os.path.isfile(summary) and os.path.isfile(plan)):
            raise FileNotFoundError(f"upload {self.name}: {path} is not a plan (a directory with "
                                    f"plan.json and plan.tsv, which LuxIdPlanner makes)")
        return read_json(summary), plan

    @staticmethod
    def plan_file_entry(plan, rows):
        """plan.json's ``files`` entry for the file `plan` of `rows` rows."""
        return {"md5": md5_file(plan), "bytes": os.path.getsize(plan), "rows": rows}

    def check_files(self, summary, plan):
        """Raise ``RuntimeError`` unless `plan` is the file `summary`
        describes, whole, and the plan is not over ``maxChange``."""
        entry = (summary.get("files") or {}).get(self.PLAN)
        if not entry:
            raise RuntimeError(f"upload {self.name}: {plan}'s plan.json does not describe it "
                               f"(made before plans were published): make a new plan")
        if (os.path.getsize(plan), md5_file(plan)) != (entry.get("bytes"), entry.get("md5")):
            raise RuntimeError(f"upload {self.name}: {plan} is not the file its plan.json "
                               f"describes (cut short or changed): it is not sent")
        if summary.get("over_limit"):
            raise RuntimeError(f"the plan changes {summary.get('altered_share'):.0%} of the "
                               f"values on Wikidata, more than maxChange: it is not sent")

    # the values a row of each action has: (old, new)
    ROW_SHAPES = {"add": (False, True), "replace": (True, True), "remove": (True, False)}

    @classmethod
    def row_problem(cls, row):
        """Why `row` is not a row of a plan as `LuxIdPlanner` writes one, or
        None: an item, an action of the transfer's, and the LUX ids
        (`LUX_ID`) its action has, the others empty."""
        if len(row) != len(cls.PLAN_COLS):
            return f"{len(row)} cells, not {len(cls.PLAN_COLS)}"
        item, action, old, new, _ = row
        if not PLAN_ITEM.fullmatch(item):
            return f"{item!r} is not an item (Q123)"
        if action not in WikidataTransfer.ACTIONS or action not in cls.ROW_SHAPES:
            return f"{action!r} is not one of {', '.join(WikidataTransfer.ACTIONS)}"
        for col, value, wanted in zip(("old", "new"), (old, new), cls.ROW_SHAPES[action]):
            if wanted and not LUX_ID.fullmatch(value):
                return f"{col} {value!r} is not a LUX id (<slug>/<uuid>)"
            if not wanted and value:
                return f"{action} has no {col}, and this one has {value!r}"
        return None

    def read_plan(self, plan):
        """``plan.tsv``'s rows, grouped by item in its order; ValueError
        naming the line of the first row that is not one (`row_problem`)."""
        with open(plan, newline="", encoding="utf-8") as fh:
            rows = csv.reader(fh, delimiter="\t", lineterminator="\n")
            if tuple(next(rows, ())) != self.PLAN_COLS:
                raise ValueError(f"upload {self.name}: {plan} is not a plan "
                                 f"({', '.join(self.PLAN_COLS)})")
            items = {}
            for line, row in enumerate(rows, 2):
                problem = self.row_problem(row)
                if problem:
                    raise ValueError(f"upload {self.name}: {plan}, line {line}: {problem}: "
                                     f"nothing is sent")
                items.setdefault(row[0], []).append(tuple(row))
        return items

    def check_signature(self, here, token, what=None, keys=None, allow_unsigned=None):
        """Raise unless the plan in `here` is signed, as it is, for `token`,
        with the key of a planner record (`LuxIdPlanner`; `keys` names
        others), nothing in it that the signature does not list
        (``--allow-unsigned``: an unsigned one passes, at a warning)."""
        if allow_unsigned is None:
            allow_unsigned = bool(self.params.get("allow_unsigned"))
        return UploadSignature.verify(
            here, token, (self.PLAN, self.SUMMARY),
            keys=LuxIdPlanner.record_names(self.configs) if keys is None else keys,
            allow_unsigned=allow_unsigned, exact=True,
            what=what or f"upload {self.name}: the plan {here}")

    def prune_plans(self, top, keep, current=None):
        """Remove all but the newest `keep` plans below `top`; never
        `current` (a plan's name), which is one of the `keep`."""
        if not os.path.isdir(top):
            return []
        made = sorted(d for d in os.listdir(top) if d.startswith("plan-") and d != current
                      and os.path.isfile(os.path.join(top, d, self.SUMMARY)))
        if current is not None:
            keep -= 1
        gone = made[:-keep] if keep > 0 else made
        for d in gone:
            shutil.rmtree(os.path.join(top, d), ignore_errors=True)
            logger.info(f"upload {self.name}: removed the local plan {d}")
        return gone

    @staticmethod
    def counts(numbers):
        return ", ".join(f"{k} {n:,}" for k, n in numbers.items()) or "nothing"


class LuxIdPlanner(LuxIdPlans):
    """What Wikidata's Yale LUX IDs should become, made on the machine LUX
    is published from and sent to S3, for `LuxIdUploader` to make::

        {
            "name": "wikidata_ids_plan", "type": "upload",
            "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdPlanner",
            "dest": "s3://yale-lux-data/wikidata/{machine}/",
            "after": "update"
        }

    It compares three things:

    * the records each item is in (`read_lux`): the idmap's snapshot
      (made first when it is out of date), only YUIDs the merged
      recordcache holds (what LUX publishes);
    * the ids on Wikidata now and the items merged there (`read_wikidata`);
    * the bot's edits (`read_uploads`), which tell a value a person removed
      or moved from one never added: the artifact ``edits`` names
      (`artifacts.wikidata.BotEdits`), brought up to date first.

    and writes ``plan.tsv``, ``review.tsv`` and ``plan.json`` to
    ``<data_dir>/wikidata_ids/plan-<UTC time>/``, then signs them
    (``signature.json``, with ``~/.lux/keys/<this record's name>.key``,
    made the first time: the sender's machine needs a copy). The directory goes to
    ``<dest>plan-<time>/``, ``plan.json`` last, and `finish` points
    ``<dest>latest-plan.json`` at it, then keeps the newest ``keep`` (7)
    plans here. ``maxChange`` is the share of the values on Wikidata a
    plan may replace or remove before it is refused, and not sent: a
    merged cache half built, or another map, looks like that.
    ``--remove-unlinked`` removes the ids LUX no longer has a link for too.

    The idmap must be the published one: YUIDs are random, so another
    machine's (a development build's) mean nothing on Wikidata.
    `check_canonical` refuses unless the machine's own ``.env`` says so,
    and the record is disabled but where that is (a local override). It
    reads what a build writes, so by hand it refuses while one runs."""

    reads_build = True
    options = ("remove_unlinked",)
    optional_keys = {"maxChange": 0.25, "edits": "wikidata_lux_id_edits", "keep": 7}

    STATEMENTS = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX ps: <http://www.wikidata.org/prop/statement/>
PREFIX wikibase: <http://wikiba.se/ontology#>
SELECT ?item ?lux ?rank WHERE {{
  ?item p:{LUX_ID_PROPERTY} ?st . ?st ps:{LUX_ID_PROPERTY} ?lux ; wikibase:rank ?rank }}"""
    MERGED = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX owl: <http://www.w3.org/2002/07/owl#>
SELECT DISTINCT ?from ?to WHERE {{ ?from owl:sameAs ?to . ?to p:{LUX_ID_PROPERTY} ?st }}"""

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
        keep = record.get("keep")
        if keep is not None and (isinstance(keep, bool) or not isinstance(keep, int) or keep < 1):
            problems.append(f"keep should be a whole number of plans, at least 1, not {keep!r}")
        return problems

    def open_stores(self):
        """The idmap and the merged recordcache: `lux upload` builds no
        component itself."""
        self.idmap = self.configs.get_idmap()
        self.codec = Codec.for_idmap(self.idmap)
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
        if name not in self.configs.artifacts or artifacts.artifact(name).path() is None:
            raise RuntimeError(f"artifact {name} has not been made here, and without it an id a "
                               f"person removed cannot be told from one never added "
                               f"(docs/wikidata-ids.md)")
        artifact = artifacts.artifact(name)
        artifact.make()
        for _, _, qid, action, value in BotEdits.read(artifact.path()):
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
        """The Wikidata items in every published record's cluster, from the
        idmap's snapshot (read from Postgres this would be a scan of the
        whole map), made first when it is not the map as it is now (an
        update writes the map after its merge made it)."""
        snap = IdmapSnapshot(self.configs, self.idmap)
        why = snap.problem()
        if why is not None:
            logger.info(f"upload {self.name}: making the idmap snapshot first: {why}")
            snap.build()
        reader = SnapshotIdMap(snap.path, self.idmap)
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

    def sparql(self):
        """The client of Wikidata's query service; a failure is an
        `ArtifactError`."""
        return SparqlClient(SPARQL_ENDPOINT, error=ArtifactError)

    def ask(self, query, names, path):
        """The rows of `query`'s answer, its items (IRIs in the wikidata
        source's namespace) as their ids. A broken row is an error: a value
        missed here would be added again."""
        namespace = self.configs.external["wikidata"]["namespace"]
        for cells in self.sparql().rows(query, path, names):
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

    def make_plan(self):
        """Write a plan (the class docstring); its directory. Raises, having
        written it, when it is over ``maxChange``."""
        self.check_canonical()
        # the key first: a plan that cannot be signed is not worth the reading
        signer = UploadSignature(self.name)
        signer.key(make=True)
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
        # where the query service's answers are kept while they are read
        answers = os.path.join(out, ".wikidata.tsv")
        try:
            self.read_wikidata(answers)
        finally:
            if os.path.exists(answers):
                os.remove(answers)
        items = self.settle()
        plan = os.path.join(out, self.PLAN)
        changes = [c for i in items for c in i.changes]
        self.write_tsv(plan, self.PLAN_COLS, changes)
        self.write_tsv(os.path.join(out, "review.tsv"), self.REVIEW_COLS, self.review_rows(items))
        s = {**self.summary(items), "files": {self.PLAN: self.plan_file_entry(plan, len(changes))}}
        write_json(os.path.join(out, self.SUMMARY), s, indent=1, newline=True)
        signer.sign(out, s["token"])
        logger.info(f"upload {self.name}: {s['items_to_edit']:,} items to edit "
                    f"({self.counts(s['changes'])}), {s['items_unchanged']:,} need nothing; "
                    f"{s['unlinked']:,} unlinked ids "
                    f"{'removed' if self.params.get('remove_unlinked') else 'left alone'}; "
                    f"in review.tsv: {self.counts(s['review'])}")
        if s["over_limit"]:
            raise RuntimeError(
                f"the plan changes {s['altered_share']:.0%} of the values on Wikidata, more than "
                f"maxChange ({s['max_change']:.0%}): it is not sent; check the build and the "
                f"idmap, and {out}")
        return out

    def get_uploads(self):
        return [self.upload_of(self.make_plan())]

    def uploads_from(self, path):
        """A plan made here whose upload failed, sent as it is: its
        signature checked, or, for one made before plans were signed,
        made."""
        self.check_canonical()
        summary, plan = self.plan_files(path)
        self.check_files(summary, plan)
        here = os.path.dirname(plan)
        if os.path.exists(os.path.join(here, SIGNATURE)):
            self.check_signature(here, summary.get("token"), f"upload {self.name}: {here}",
                                 keys={self.name}, allow_unsigned=False)
        else:
            logger.warning(f"upload {self.name}: signing {here}, made before plans were signed "
                           f"(a plan is signed only so: check it is one this machine made)")
            UploadSignature(self.name).sign(here, summary.get("token"))
        return [self.upload_of(here)]

    def upload_of(self, out):
        """The upload that sends the plan directory `out`."""
        summary, plan = self.plan_files(out)
        label = os.path.basename(out)
        return {"src": out, "dest": f"{self.destination()}{label}/", "last": [self.SUMMARY],
                "label": f"{self.name}/{label}", "plan": label, "token": summary.get("token"),
                "made_at": summary.get("made_at"), "rows": summary["files"][self.PLAN]["rows"]}

    def latest_url(self):
        return self.destination() + LATEST_PLAN

    def finish(self, uploads):
        """The pointer, then the local plans pruned."""
        for u in uploads:
            pointer = {"plan": u["plan"], "url": u["dest"], "made_at": u["made_at"],
                       "token": u["token"], "rows": u["rows"],
                       "machine": getattr(self.configs, "machine_alias", None),
                       "uploaded": datetime.datetime.now(datetime.timezone.utc).isoformat(
                           timespec="seconds")}
            self.transfer().write_object(self.latest_url(), json.dumps(pointer, indent=2) + "\n",
                                         region=self.region)
            logger.info(f"upload {self.name}: {u['dest']} is the latest plan, {u['rows']:,} "
                        f"edit(s) ({self.latest_url()})")
        self.prune()

    def prune(self):
        return self.prune_plans(self.local_dir(), self.record.get("keep")
                                or self.optional_keys["keep"])


class LuxIdUploader(LuxIdPlans):
    """The edits of a plan `LuxIdPlanner` made, on Wikidata
    (`process.network.wikidata.WikidataTransfer`)::

        {
            "name": "wikidata_ids", "type": "upload",
            "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader",
            "dest": "https://www.wikidata.org/",
            "plans": "s3://yale-lux-data/wikidata/prod/"
        }

    ``lux upload --type wikidata_ids`` takes the latest plan in ``plans``
    (its ``latest-plan.json``; `fetch_latest`) and makes its edits. It
    needs no idmap and no Postgres: a small machine of its own can run it,
    the record disabled but there. Only the machine LUX is published from
    can write below ``plans`` (the bucket's policy), and it signs its
    plans: the pointer must name a plan directly below ``plans``, not one
    older than the newest signed one this machine has checked (`state`); a
    plan it has sent all of already is not copied again; every row
    must be one the planner writes (`read_plan`), and the plan must be
    signed as it is, for the pointer's token, with the planner record's
    key (``~/.lux/keys/<the planner record's name>.key``, a copy here),
    nothing in it the signature does not list; an unsigned plan is sent
    only with ``--allow-unsigned``, a wrongly signed one never. What the
    sender keeps of its own (`STATE`) is never below a plan's directory.
    Before each upload it reads the
    pointer again, and when a newer plan is there it stops (`superseded`):
    the next run takes that one, and what was made is ``done`` in it.

    ``--file <plan>`` sends a plan on the machine that made it instead
    (`uploads_from`: this machine, this idmap, its token unchanged, signed). Either
    way its removals are left out but with ``--remove``, ``--limit N``
    sends its first N edits, and ``perMinute`` (60) is every request the
    workers make, shared between them. ``--dry-run`` reads each item and
    decides as a send would, logs in to nothing and posts nothing: the
    edits it would make are the rows marked ``would`` in the run's
    ``w<n>.edits``, and the plan is not marked sent."""

    options = ("remove", "limit", "allow_unsigned", "dry_run")
    dest_prefix = WIKIDATA
    optional_keys = {"perMinute": 60, "plans": None}

    # each edit's summary; `PLAN_MARK` lets `BotEdits` tell an edit a plan
    # made from one a person made as the bot
    SUMMARIES = {"add": f"the Yale LUX record of this item {PLAN_MARK}",
                 "replace": f"the Yale LUX record of this item now: the old one is gone, or "
                            f"another item's {PLAN_MARK}",
                 "remove": f"not this item's Yale LUX record: gone, or another item's "
                           f"{PLAN_MARK}"}
    # the items of a plan one upload (a worker's turn) takes
    ITEMS_PER_UPLOAD = 500
    # the published plans kept here, in <data_dir>/wikidata_ids/fetched/
    KEEP_FETCHED = 2
    # where a plan is copied to and checked before it goes in fetched/:
    # incoming/<pid>/<plan>, one directory a run, so a second run never
    # swaps in what the first is still copying
    INCOMING = "incoming"
    # the sender's own record, in <data_dir>/wikidata_ids/, never below a
    # plan's directory (whatever is there came from the bucket): the newest
    # signed plan it has checked, the plan it took last and whether that has
    # all been sent (`finish`)
    STATE = "sender.json"

    def __init__(self, record, cfgs):
        super().__init__(record, cfgs)
        # the fetched plan's directory, for `finish`
        self.fetched = None

    @classmethod
    def record_problems(cls, record):
        problems = []
        rate = record.get("perMinute")
        if rate is not None and (isinstance(rate, bool) or not isinstance(rate, int)
                                 or not 0 < rate <= 200):
            problems.append(f"perMinute should be a whole number of requests, 1 to 200, "
                            f"not {rate!r}")
        plans = record.get("plans")
        if plans is not None and not (isinstance(plans, str) and plans.startswith("s3://")
                                      and plans.endswith("/")):
            problems.append(f"plans should be the s3://bucket/prefix/ the planner sends its "
                            f"plans to, not {plans!r}")
        return problems

    # ----------------------------------------------------------- which plan

    def plans_url(self):
        plans = self.record.get("plans")
        if not plans:
            raise ValueError(f"upload {self.name}: no plans in the record, so only --file "
                             f"<plan> can say what to send")
        return plans

    def latest(self):
        """The pointer to the latest plan, or None."""
        url = self.plans_url() + LATEST_PLAN
        body = transfer_for(url, self.configs).read_object(url)
        return json.loads(body) if body else None

    def check_pointer(self, latest):
        """Raise ``ValueError`` unless the pointer names a plan directory
        (`PLAN_DIR`) directly below ``plans``, before anything is copied."""
        url = self.plans_url() + LATEST_PLAN
        plan = latest.get("plan") if isinstance(latest, dict) else None
        if not (isinstance(plan, str) and PLAN_DIR.fullmatch(plan)):
            raise ValueError(f"upload {self.name}: {url} names the plan {plan!r}, which is not "
                             f"a plan's directory (plan-<YYYYMMDD>T<HHMMSS>Z): nothing is sent")
        if latest.get("url") != f"{self.plans_url()}{plan}/":
            raise ValueError(f"upload {self.name}: {url} puts the plan at {latest.get('url')!r}, "
                             f"not below {self.plans_url()}: nothing is sent")

    def state(self):
        """The sender's record (`STATE`): ``{"newest": the newest signed
        plan it has checked, "plan": the plan it took last, "checked_at",
        "sent": what `finish` wrote of "plan", or None}``, or ``{}`` before
        its first plan. ``newest`` is only ever a plan whose signature
        passed: an unsigned one taken with ``--allow-unsigned`` is "plan"
        but never "newest", so a forged name cannot push out the real
        plans after it."""
        path = os.path.join(self.local_dir(), self.STATE)
        if not os.path.isfile(path):
            return {}
        try:
            state = read_json(path)
        except ValueError:
            state = None
        if not (isinstance(state, dict) and isinstance(state.get("plan"), str)
                and isinstance(state.get("newest", ""), str)):
            raise RuntimeError(f"upload {self.name}: {path} is not the sender's record: remove "
                               f"it, and the next run takes the latest plan as new")
        return state

    def write_state(self, state):
        os.makedirs(self.local_dir(), exist_ok=True)
        write_json(os.path.join(self.local_dir(), self.STATE), state, indent=1, newline=True)

    def fetch_latest(self):
        """``(pointer, plan directory here)``: the latest plan, its pointer
        checked (`check_pointer`) and not older than the newest signed plan
        this machine has checked (`state`: an old plan put back is never
        sent again); `NothingDue`, with nothing copied, when it is the plan
        this machine took last and that was all sent (`sent`). Otherwise
        copied to ``incoming/<pid>/`` and checked there, its signature
        first (`check_signature`), then whole (`check_files`) and the
        pointer's, and only then moved to ``fetched/``. A plan that fails
        is removed: it never counts as one of the plans kept."""
        latest = self.latest()
        if not latest:
            raise FileNotFoundError(f"upload {self.name}: no plan in {self.plans_url()} yet "
                                    f"(the planner's latest-plan.json)")
        self.check_pointer(latest)
        name = latest["plan"]
        state = self.state()
        newest = state.get("newest")
        if newest and name < newest:
            raise RuntimeError(f"upload {self.name}: {self.plans_url()}{LATEST_PLAN} names "
                               f"{name}, older than {newest}, which this machine has checked "
                               f"already: an old plan is not sent again (nothing is sent)")
        # the sender's own mark, of a name it checked: nothing from the bucket is read
        sent = self.sent(name)
        if sent:
            raise NothingDue(f"the latest plan, {name}, was sent by the run of "
                             f"{sent.get('sent_at')}")
        work = self.incoming_dir()
        incoming = os.path.join(work, name)
        try:
            transfer_for(latest["url"], self.configs).download(
                {"source": latest["url"]}, incoming, self.progress, f"{self.name}/{name}")
            signer = self.check_signature(incoming, latest.get("token"),
                                          f"upload {self.name}: the plan {latest['url']}")
            summary, plan = self.plan_files(incoming)
            self.check_files(summary, plan)
            if summary.get("token") != latest.get("token"):
                raise RuntimeError(f"upload {self.name}: {latest['url']} is not the plan "
                                   f"{LATEST_PLAN} names (token {summary.get('token')}, not "
                                   f"{latest.get('token')})")
        except BaseException:
            shutil.rmtree(work, ignore_errors=True)
            raise
        fetched = os.path.join(self.local_dir(), "fetched")
        here = os.path.join(fetched, name)
        shutil.rmtree(here, ignore_errors=True)
        os.makedirs(fetched, exist_ok=True)
        os.replace(incoming, here)
        shutil.rmtree(work, ignore_errors=True)
        kept = dict(state)
        if name != state.get("plan"):
            kept = {**({"newest": newest} if newest else {}), "plan": name,
                    "checked_at": datetime.datetime.now(
                        datetime.timezone.utc).isoformat(timespec="seconds"), "sent": None}
        if signer:
            # only a signed plan moves the freshness mark
            kept["newest"] = name
        if kept != state:
            self.write_state(kept)
        self.prune_plans(fetched, self.KEEP_FETCHED, current=name)
        return latest, here

    def incoming_dir(self):
        """This run's directory below ``incoming/`` (`INCOMING`), empty:
        ``incoming/<pid>``. Those of runs no longer running (killed half
        way) are removed."""
        top = os.path.join(self.local_dir(), self.INCOMING)
        mine = str(os.getpid())
        for entry in os.listdir(top) if os.path.isdir(top) else ():
            if entry == mine or not (entry.isdigit() and pid_alive(entry)):
                shutil.rmtree(os.path.join(top, entry), ignore_errors=True)
        return os.path.join(top, mine)

    def superseded(self, plan):
        """Whether a newer plan than `plan` has been published."""
        latest = self.latest()
        return bool(latest) and latest.get("plan") != plan

    # ----------------------------------------------------------- what to send

    def get_uploads(self):
        """The latest plan's edits; `NothingDue` once it has all been
        sent (`finish`, `fetch_latest`), so a timer that runs this often
        reads only the pointer: sending it again would read every item
        again."""
        latest, here = self.fetch_latest()
        logger.info(f"upload {self.name}: the latest plan is {latest['plan']} "
                    f"({latest.get('rows', 0):,} edit(s), made {latest.get('made_at')})")
        self.fetched = here
        return self.uploads_of(os.path.join(here, self.PLAN), latest["plan"])

    def sent(self, plan):
        """What `finish` wrote when the plan `plan` (its name) was all
        sent, as this run would send it (its removals too, when
        ``--remove``), or None. The sender's own record (`STATE`), never a
        file in the plan's directory: that came from the bucket."""
        state = self.state()
        sent = state.get("sent") if state.get("plan") == plan else None
        if not isinstance(sent, dict) or (self.params.get("remove") and not sent.get("remove")):
            return None
        return sent

    def check_writable(self):
        """A dry run logs in to nothing: None."""
        if self.params.get("dry_run"):
            return None
        return super().check_writable()

    def finish(self, uploads):
        """Once every upload of a published plan has arrived, and it is
        still the latest, mark it sent (`sent`). Not after ``--limit``,
        which sends only part of it, nor after ``--dry-run``."""
        if self.params.get("dry_run"):
            where = f" in {self.run_prefix}" if self.run_prefix else ""
            logger.info(f"upload {self.name}: a dry run: nothing was sent; the edits it would "
                        f"make are the rows marked 'would' in w<n>.edits{where}")
            return
        plans = {u.get("plan") for u in uploads}
        if (self.fetched is None or self.params.get("limit") or len(plans) != 1
                or None in plans):
            return
        (plan,) = plans
        state = self.state()
        if self.superseded(plan) or state.get("plan") != plan:
            return
        self.write_state({**state, "sent": {
            "sent_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "remove": bool(self.params.get("remove")),
            "rows": sum(len(u["rows"]) for u in uploads)}})
        logger.info(f"upload {self.name}: {plan} sent; the next run waits for a newer plan")

    def check_plan(self, summary):
        """Raise ``RuntimeError`` unless the plan was made here, from this
        idmap as it is now, on the machine whose plans are published
        (`check_published_machine`)."""
        machine = getattr(self.configs, "machine_alias", None)
        if summary.get("machine") != machine:
            raise RuntimeError(f"the plan was made on {summary.get('machine')!r}, and this is "
                               f"{machine!r}: send it from where it was made")
        if summary.get("idmap") != self.configs.idmap_name:
            raise RuntimeError(f"the plan was made from idmap {summary.get('idmap')!r}, not "
                               f"{self.configs.idmap_name!r}")
        token = self.configs.get_idmap().update_token
        if summary.get("token") != token:
            raise RuntimeError(f"the plan was made at update token {summary.get('token')}, and "
                               f"the idmap is at {token} now: a build has run since, so make a "
                               f"new plan")
        self.check_published_machine(summary)

    def check_published_machine(self, summary):
        """Raise ``RuntimeError`` unless the latest plan published in
        ``plans`` was made on the machine `summary`'s plan was: a machine
        that names its own map canonical, and has the bot's credentials,
        still cannot send its own plan. The first send ever, with nothing
        published to compare with, is refused too. No ``--force``."""
        try:
            latest = self.latest()
        except ValueError as e:
            raise RuntimeError(f"{e}: --file compares the plan's machine with the latest "
                               f"published plan's, so the record needs plans") from None
        if not latest:
            raise RuntimeError(f"no plan has been published to compare with in "
                               f"{self.plans_url()}: publish one (lux upload --type "
                               f"wikidata_ids_plan) before sending with --file")
        if summary.get("machine") != latest.get("machine"):
            raise RuntimeError(f"the plan was made on {summary.get('machine')!r}, and the latest "
                               f"plan published in {self.plans_url()} on "
                               f"{latest.get('machine')!r}: only that machine's plans are sent")

    def uploads_from(self, path):
        """A plan on the machine that made it (`check_plan`), whole
        (`check_files`) and signed (`check_signature`)."""
        self.check_canonical()
        summary, plan = self.plan_files(path)
        self.check_plan(summary)
        self.check_files(summary, plan)
        self.check_signature(os.path.dirname(plan), summary.get("token"))
        return self.uploads_of(plan)

    def uploads_of(self, plan, published=None):
        """The edits of `plan`, its items in turns of `ITEMS_PER_UPLOAD`:
        each item in one upload, so one worker. Its removals are left out
        but with ``--remove``; with ``--limit N``, only its first N edits,
        whole items. `published`: the plan's name in ``plans``."""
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
                        "rows": [r for q in part for r in items[q]], "plan": published})
        return out

    def per_minute(self):
        """This worker's share of ``perMinute``."""
        rate = self.record.get("perMinute") or self.optional_keys["perMinute"]
        return rate / max(self.max_slice, 1)

    def process(self, upload):
        """Make one upload's edits (`WikidataTransfer.upload`), logged in
        once per worker; each row a line of ``w<n>.edits``. A published
        plan a newer one has replaced sends nothing more."""
        if upload.get("plan") and self.superseded(upload["plan"]):
            if not getattr(self, "_said_superseded", False):
                self._said_superseded = True
                logger.info(f"upload {self.name}: a newer plan than {upload['plan']} has been "
                            f"published; the next run sends it")
            return 0, 0
        if getattr(self, "_wikidata", None) is None:
            self._wikidata = self.transfer()
        log = Run(self.run_prefix).edits_path(max(self.my_slice, 0)) if self.run_prefix else None
        return self._wikidata.upload(
            upload["src"], upload["dest"], self.progress, upload["label"], rows=upload["rows"],
            prop=LUX_ID_PROPERTY, summaries=self.SUMMARIES, kind=WikidataItem.class_of,
            per_minute=self.per_minute(), log_path=log, tally=self.tally,
            dry_run=bool(self.params.get("dry_run")))
