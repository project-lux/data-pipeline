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
import time

import requests

from lux_pipeline.sources.wikidata.base import EQUIVALENT_URIS, PREF_MAP, property_uri

from .base import USER_AGENT, ArtifactError, ArtifactGenerator, tsv_literal
from .pairs import SparqlPairs, relation_problems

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
        problems = relation_problems(record)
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
    ``wbremoveclaims-remove``, ...) and the value. An edit never changes, so
    only the first make reads them all; a later one copies the published
    file and appends the edits since its last (one published with ``lux
    artifact --from-file`` too, so the first can be made anywhere). A
    changed ``users`` or ``property`` starts again.

    Wikidata lets a client that does not say who to contact make 10
    requests a minute (``perMinute``), each 500 edits, and one whose
    ``userAgent`` has an address or a URL 200."""

    required_keys = ("users", "property")
    optional_keys = {"api": "https://www.wikidata.org/w/api.php", "userAgent": USER_AGENT,
                     "perMinute": 10, "note": None}

    COLS = ("revision", "time", "item", "action", "value")
    ATTEMPTS = 6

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
        return problems

    @classmethod
    def read(cls, path):
        """``(revision, time, item, action, value)`` for each edit in the
        file at `path`, oldest first."""
        with gzip.open(path, "rt", newline="", encoding="utf-8") as fh:
            rows = csv.reader(fh, delimiter="\t", quoting=csv.QUOTE_NONE)
            if tuple(next(rows, ())) != cls.COLS:
                raise ArtifactError(f"{path} is not a file of edits ({', '.join(cls.COLS)})")
            yield from rows

    def ask(self, session, params):
        """One answer of the API, waiting as long as it asks to when it is
        asked too often; an error after `ATTEMPTS`."""
        api = self.option("api")
        for attempt in range(1, self.ATTEMPTS + 1):
            wait = 5 * 2 ** (attempt - 1)
            try:
                resp = session.get(api, params=params, timeout=60)
                if resp.status_code == 200 and "query" in (js := resp.json()):
                    return js
                why = f"answered {resp.status_code}: {resp.text[:200]}"
                asked = resp.headers.get("Retry-After", "")
                wait = max(wait, int(asked)) if asked.isdigit() else wait
            except (requests.RequestException, ValueError) as e:
                why = f"{type(e).__name__}: {e}"
            if attempt < self.ATTEMPTS:
                logger.warning(f"{api}: {why}; asking again in {wait}s "
                               f"({attempt} of {self.ATTEMPTS})")
                time.sleep(wait)
        raise ArtifactError(f"{api}: {why}")

    def contributions(self, user, since=None):
        """The edits of the account `user` to items, oldest first, from the
        time `since` on (that second's included)."""
        params = {"action": "query", "format": "json", "formatversion": 2, "maxlag": 5,
                  "list": "usercontribs", "ucuser": user, "ucnamespace": 0,
                  "ucprop": "ids|title|timestamp|comment", "uclimit": "max", "ucdir": "newer"}
        if since:
            params["ucstart"] = since
        pause = 60 / self.option("perMinute")
        with requests.Session() as session:
            session.headers["User-Agent"] = self.option("userAgent")
            more = {}
            while more is not None:
                start = time.monotonic()
                js = self.ask(session, {**params, **more})
                yield from js["query"]["usercontribs"]
                more = js.get("continue")
                if more:
                    time.sleep(max(0, pause - (time.monotonic() - start)))

    def generate(self, out_dir):
        rel = self.config["files"][0]
        path = self.out_path(out_dir, rel)
        cache = self.configs.artifacts_cache
        what = {"users": self.config["users"], "property": self.config["property"]}
        made = (cache.entry(self.name) or {}).get("from") or {}
        previous = cache.path(self.name)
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
        # "/* wbcreateclaim-create:1| */ [[Property:P13591]]: person/<uuid>"
        comment = re.compile(rf"/\* ([\w-]+):.*?\*/ \[\[Property:{what['property']}\]\]: (.*)", re.S)
        added = other = 0
        # a gzip file may have a second member: what is there is not rewritten
        with gzip.open(path, "at", newline="", encoding="utf-8") as fh:
            if not previous:
                fh.write("\t".join(self.COLS) + "\n")
            for edit in heapq.merge(*(self.contributions(u, last) for u in what["users"]),
                                    key=lambda e: e["timestamp"]):
                revision = str(edit["revid"])
                if revision in seen:
                    continue
                m = comment.match(edit.get("comment") or "")
                if not m:
                    other += 1
                    continue
                value = " ".join(m[2].split())
                fh.write("\t".join((revision, edit["timestamp"], edit["title"], m[1], value)) + "\n")
                last = edit["timestamp"]
                added += 1
                if added % 100_000 == 0:
                    logger.info(f"artifact {self.name}: {added:,} edits, to {last}")
        logger.info(f"artifact {self.name}: {added:,} edits added"
                    + (f"; {other:,} of something else left out" if other else ""))
        self.made_from = {**what, "last": last, "added": added, "other": other}
        return {rel: held + added}
