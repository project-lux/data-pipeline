"""Artifacts from Wikidata: `SourceDifferents` from its SPARQL endpoint, and
`BotEdits`, a bot's edits, from its API (the class says how).

`SourceDifferents`: different-from pairs inside each other source, through
Wikidata. When Wikidata says two items are different (P1889, or both are
listed on one disambiguation page) and each has an identifier in the same
authority (P1667 for TGN), the two identifiers are different records of
that authority. A different-from pair keeps them apart at reconcile and
identify even when neither record reaches Wikidata, so a reconciliation
mistake is caught where it is made::

    {"name": "wikidata_source_differents", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.wikidata.SourceDifferents",
     "relation": "differentFrom",
     "files": ["differentFrom/wikidata_tgn.csv"],
     "properties": {"differentFrom/wikidata_tgn.csv": "P1667"},
     "query": "... SELECT ?from ?to WHERE { ?a wdt:{property} ?from ; wdt:P1889 ?b . ?b wdt:{property} ?to } ...",
     "endpoint": "https://query-next.wikidata.org/sparql"}

``query`` is asked once per file with ``{property}`` replaced by the file's
property; it selects the two identifiers as ``?from`` and ``?to``. Each is
made a URI as the wikidata mapper makes its equivalents
(`sources.wikidata.base.property_uri`: LC's P244 by its first letter, BnF's
``cb``, Who's On First's path), so the pairs name records exactly as the
mapper's equivalents do; the pairs store makes them canonical. The
properties are those in the wikidata source's lists (``PREF_MAP``), which
``lux config check`` keeps in step with each source's ``wikidata_property``.
"""

import csv
import gzip
import heapq
import logging
import re
import shutil
from urllib.parse import urlsplit

from lux_pipeline.process.network.http import USER_AGENT
from lux_pipeline.process.network.sparql import tsv_literal
from lux_pipeline.process.network.wikidata import API, WikidataApi, WikidataApiError
from lux_pipeline.sources.wikidata.base import EQUIVALENT_URIS, PREF_MAP, property_uri

from .base import ArtifactError, ArtifactGenerator
from .pairs import SparqlPairs

logger = logging.getLogger("lux_pipeline")

PROPERTY = "{property}"
PROPERTY_RE = re.compile(r"^P[1-9][0-9]*$")


class SourceDifferents(SparqlPairs):
    """Different-from pairs inside each other source, through Wikidata
    (module docstring)."""

    required_keys = ("relation", "endpoint", "properties", "query")
    optional_keys = {"timeout": 600, "note": None}
    row_kind = "identifiers the property makes URIs of"

    @classmethod
    def record_problems(cls, record):
        problems = cls.relation_problems(record)
        query = record.get("query")
        if query is not None and not (isinstance(query, str) and PROPERTY in query
                                      and "?from" in query and "?to" in query):
            problems.append(f"query should be a SPARQL query selecting ?from and ?to, with "
                            f"{PROPERTY} where each file's property goes")
        props = record.get("properties")
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        if props is None:
            return problems
        if not isinstance(props, dict) or not all(
                isinstance(p, str) and PROPERTY_RE.match(p) for p in props.values()):
            return problems + ["properties should be {file: Wikidata property, P...}"]
        missing = [f for f in files if f not in props]
        if missing:
            problems.append(f"properties has none for {', '.join(missing)}")
        extra = sorted(set(props) - set(files))
        if extra:
            problems.append(f"properties names {', '.join(extra)}, not one of its files")
        for rel, p in props.items():
            if p not in PREF_MAP:
                problems.append(f"properties: {p} ({rel}) is not in the wikidata source's "
                                f"PREF_MAP (lux_pipeline/sources/wikidata/base.py)")
            elif p not in EQUIVALENT_URIS and property_uri(p, "n1") is None:
                problems.append(f"properties: {p} ({rel}) has no URI form in "
                                f"lux_pipeline/sources/wikidata/base.py (EQUIVALENT_URIS)")
        bad = [f for f in files if not f.endswith(".csv")]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a .csv; SourceDifferents writes "
                            f"CSVs of pairs")
        return problems

    def query_for(self, rel):
        return self.config["query"].replace(PROPERTY, self.config["properties"][rel])

    def value_for(self, rel):
        prop = self.config["properties"][rel]

        def value(cell):
            return property_uri(prop, tsv_literal(cell))
        return value


# in the summary of every edit a plan makes (`LuxIdUploader`), and kept on
# its action here: what the bot did by plan, not by a person's hand
PLAN_MARK = "#luxplan"


class BotEdits(ArtifactGenerator):
    """What a bot has done to one property of Wikidata's items, from its
    accounts' contributions: what is on an item now does not say who put it
    there, or what was there and is gone::

        {"name": "wikidata_lux_id_edits", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.wikidata.BotEdits",
         "files": ["wikidata_lux_id_edits.tsv.gz"],
         "users": ["YaleLuxBot", "Kkdavis14"], "property": "P13591"}

    ``users`` is every account it has run as (before its approval YaleLuxBot
    ran as its operator's own, 2025-06-02 and 03). The file is a row an edit, oldest first (`COLS`): the revision, when,
    the item, the action as Wikidata names it (``wbcreateclaim-create``,
    ``wbremoveclaims-remove``, ...) and the value. An edit whose summary
    has `PLAN_MARK` has it on its action too (``wbremoveclaims-remove
    #luxplan``, `planned`). An edit never changes, so
    only the first make reads them all; a later one copies the published
    file and appends the edits since its last (one published with ``lux
    artifact --from-file`` too, so the first can be made anywhere). A
    changed ``users`` or ``property`` starts again.

    Wikidata lets a client that does not say who to contact make 10
    requests a minute (``perMinute``), each 500 edits, and one whose
    ``userAgent`` has an address or a URL 200. ``api`` (default
    Wikidata's) must be https on ``wikidata.org`` or a subdomain
    (``test.wikidata.org``): the edits decide what a plan replaces and
    removes."""

    required_keys = ("users", "property")
    optional_keys = {"api": API, "userAgent": USER_AGENT,
                     "perMinute": 10, "note": None}

    COLS = ("revision", "time", "item", "action", "value")

    @classmethod
    def record_problems(cls, record):
        problems = []
        prop, rate = record.get("property"), record.get("perMinute")
        users = record.get("users")
        if users is not None and not (isinstance(users, list) and users
                                      and all(isinstance(u, str) and u for u in users)):
            problems.append(f"users should be a list of account names, not {users!r}")
        if prop is not None and not (isinstance(prop, str) and PROPERTY_RE.match(prop)):
            problems.append(f"property should be a Wikidata property, P..., not {prop!r}")
        if rate is not None and (isinstance(rate, bool) or not isinstance(rate, int)
                                 or not 0 < rate <= 200):
            problems.append(f"perMinute should be a whole number of requests, 1 to 200, "
                            f"not {rate!r}")
        files = record.get("files") or []
        if len(files) != 1 or not str(files[0]).endswith(".tsv.gz"):
            problems.append("files should be one .tsv.gz file")
        api = record.get("api")
        if api is not None and not cls.is_wikidata_api(api):
            problems.append(f"api should be Wikidata's API, https on wikidata.org or a "
                            f"subdomain (test.wikidata.org), not {api!r}")
        return problems

    @staticmethod
    def is_wikidata_api(url):
        """Whether `url` is https on ``wikidata.org`` or a subdomain of it:
        the edits decide what a plan replaces and removes, so they come
        from Wikidata alone."""
        try:
            parts = urlsplit(url) if isinstance(url, str) else None
            host = parts.hostname if parts else None
        except ValueError:
            return False
        return bool(parts and parts.scheme == "https" and host and not parts.username
                    and (host == "wikidata.org" or host.endswith(".wikidata.org")))

    @classmethod
    def read(cls, path):
        """``(revision, time, item, action, value)`` for each edit in the
        file at `path`, oldest first."""
        with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
            rows = csv.reader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
            if tuple(next(rows, ())) != cls.COLS:
                raise ArtifactError(f"{path} is not a file of edits ({', '.join(cls.COLS)})")
            yield from rows

    @staticmethod
    def planned(action):
        """Whether the edit of `action` was a plan's."""
        return action.endswith(PLAN_MARK)

    @staticmethod
    def parsed(rest):
        """``(value, action's mark)`` from what follows the property in an
        edit's comment: its value, then ``", <summary>"`` if it had one."""
        value, _, summary = rest.partition(", ")
        return " ".join(value.split()), (PLAN_MARK if PLAN_MARK in summary.split() else "")

    def contributions(self, api, user, since=None):
        """The edits of the account `user` to items, oldest first, from the
        time `since` on (that second's included)."""
        params = {"action": "query", "formatversion": 2, "maxlag": 5,
                  "list": "usercontribs", "ucuser": user, "ucnamespace": 0,
                  "ucprop": "ids|title|timestamp|comment", "uclimit": "max", "ucdir": "newer"}
        if since:
            params["ucstart"] = since
        more = {}
        while more is not None:
            try:
                js = api.ask({**params, **more})
            except WikidataApiError as e:
                raise ArtifactError(str(e)) from None
            yield from js["query"]["usercontribs"]
            more = js.get("continue")

    def generate(self, out_dir):
        if not self.is_wikidata_api(self.option("api")):
            raise ArtifactError(f"{self.name}: api {self.option('api')!r} is not Wikidata's API "
                                f"(https on wikidata.org or a subdomain)")
        rel = self.config["files"][0]
        path = self.out_path(out_dir, rel)
        artifact = self.configs.artifacts_cache.artifact(self.name)
        what = {"users": self.config["users"], "property": self.config["property"]}
        made = (artifact.entry or {}).get("from") or {}
        previous = artifact.path()
        if previous and any(made.get(k, v) != v for k, v in what.items()):
            previous = None
        held, last, seen = 0, None, set()
        if previous:
            for revision, when, *_ in self.read(previous):
                held += 1
                if when != last:
                    last, seen = when, set()
                seen.add(revision)
            shutil.copyfile(previous, path)
        logger.info(f"artifact {self.name}: {', '.join(what['users'])}'s edits "
                    + (f"since {last}, after the {held:,} there are" if last else "from the first"))
        # "/* wbcreateclaim-create:1| */ [[Property:P13591]]: person/<uuid>", then
        # ", <summary>" if the edit had one
        comment = re.compile(rf"/\* ([\w-]+):.*?\*/ \[\[Property:{what['property']}\]\]: (.*)", re.S)
        api = WikidataApi(self.option("api"), self.option("userAgent"), self.option("perMinute"))
        added = other = 0
        # a gzip file may have a second member: what is there is not rewritten
        with gzip.open(path, "at", newline="", encoding="utf-8") as fh:
            if not previous:
                fh.write("\t".join(self.COLS) + "\n")
            for edit in heapq.merge(*(self.contributions(api, u, last) for u in what["users"]),
                                    key=lambda e: e["timestamp"]):
                revision = str(edit["revid"])
                if revision in seen:
                    continue
                m = comment.match(edit.get("comment") or "")
                if not m:
                    other += 1
                    continue
                value, mark = self.parsed(m[2])
                fh.write("\t".join((revision, edit["timestamp"], edit["title"], m[1] + mark,
                                    value)) + "\n")
                last = edit["timestamp"]
                added += 1
                if added % 100_000 == 0:
                    logger.info(f"artifact {self.name}: {added:,} edits, to {last}")
        logger.info(f"artifact {self.name}: {added:,} edits added"
                    + (f"; {other:,} of something else left out" if other else ""))
        self.made_from = {**what, "last": last, "added": added, "other": other}
        return {rel: held + added}
