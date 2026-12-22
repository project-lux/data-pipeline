"""The ``place_parentheticals`` artifact: the parents and the types the
parentheses of the library's place names say (docs/artifacts.md, "Record
rules", "Parenthetical places").

A library Place named ``Lyon (France)`` is in France; one named ``Quebec
(Province)`` is a province; ``Kent (England : County)`` is both. Two rules
read the tables this artifact makes, keyed by the text in the parentheses,
or a piece of it, as `artifacts.rules.places.candidates` splits it (``:``, ``,``,
``and``):

* ``ParentheticalPlace`` (``parenthetical_places``): the piece -> a place
  URI, given as the record's ``part_of``;
* ``ParentheticalPlaceType`` (``parenthetical_place_types``): the piece -> a
  concept URI, added to its ``classified_as``.

`PlaceParentheticals` reads every Place record of the ``library`` source
(``ils``) and its first primary name's parenthetical (`artifacts.rules.places`: the
rules' own reading, so a key is what they look up), and resolves each piece:

* a piece in the ``types`` list (a CSV of ``text,uri,label,note``; default
  ``artifacts/data/place_types.csv``) is a type: its URI in the types
  table, never a parent; a row with no URI is a type word with no concept
  chosen yet, in neither table;
* any other piece is looked up, as written or as the ``aliases`` list
  (``text,heading,note``; default ``artifacts/data/place_aliases.csv``: LC's
  qualifier abbreviations, ``Calif.`` -> ``California``, and names whose LC
  heading has a qualifier, ``Quebec`` -> ``Québec (Province)``, ``Kent`` ->
  ``Kent (England)``) gives its LC heading, in the label indexes of the
  ``authorities`` sources (``lcnaf``, then ``lcsh`` for continents, regions
  and physical features: ``Africa``, ``West Bank``), the ones their
  reconcilers use (the index artifacts ``<source>.reconcile_label``, which
  the record names in its ``inputs``: an authoritative label, lower-cased
  -> ``[identifier, class]``). A Place heading is found exactly, in any
  authority, else as the one Place heading that starts with it and a
  qualifier (``Hesse`` -> ``Hesse (Germany)``; several, ``Kent (England)``
  and ``Kent (Ohio)``, find none: the aliases say which). The parent is the
  one TGN place the heading's record links to (``-place`` dropped), else
  the one TGN place (P1667) of the Wikidata items it links to, read from the
  ``wikidata`` source's datacache when the record's sources list it, else
  the LC record itself.

Only the entries the rules would use are written: for each parenthetical,
the parent `artifacts.rules.places.parent_of` picks from the pieces found, and every
type piece. The parenthetical texts with no parent are the third file, a
report (``text, records, why``, most records first) for the sheet's
Parenthetical Places tab, which ``rule_tables`` lists after this artifact,
so a row there wins.

A member of ``rule_tables`` (`table_rows`).
"""

import collections
import csv
import json
import logging
import os

from lux_pipeline.artifacts.rules.places import candidates, parent_of, parenthetical, primary_name

from .base import ArtifactError, ArtifactGenerator

WIKIDATA = "http://www.wikidata.org/entity/"
# how many headings starting with a piece and a qualifier are read before
# giving up: more than one already finds none
PREFIX_LIMIT = 50
from .copied import PACKAGE, package_path

logger = logging.getLogger("lux_pipeline")

TGN = "http://vocab.getty.edu/tgn/"
# the MADS and SKOS properties an LC record links other authorities' records with
LINK_PROPERTIES = ("identifiesRWO", "hasExactExternalAuthority", "hasCloseExternalAuthority",
                   "exactMatch", "closeMatch")
LINK_PREFIXES = ("madsrdf:", "http://www.loc.gov/mads/rdf/v1#", "skos:",
                 "http://www.w3.org/2004/02/skos/core#")
# the record's files, by what ends them
ROLES = (("parents.json", "parents"), ("types.json", "types"), (".tsv", "report"))


def label_index(source):
    """The name of source `source`'s label index artifact."""
    from lux_pipeline.config import index_artifact_name
    return index_artifact_name(source, "reconcile_label")


def lc_links(data, uri):
    """The URIs LC record `uri` (its datacache ``data``: a JSON-LD
    ``@graph`` or ``value``, keys compact or full) links to."""
    graph = data.get("@graph") or data.get("value") or []
    if isinstance(graph, dict):
        graph = [graph]
    top = None
    for node in graph:
        if isinstance(node, dict) and node.get("@id") in (uri, uri.replace("http://id.loc.gov", "")):
            top = node
            break
    if top is None:
        return []
    out = []
    for key, value in top.items():
        if not any(key == p + prop for p in LINK_PREFIXES for prop in LINK_PROPERTIES):
            continue
        for v in value if isinstance(value, list) else [value]:
            link = v.get("@id") if isinstance(v, dict) else v
            if isinstance(link, str) and link.startswith("http") and link not in out:
                out.append(link)
    return out


def tgn_place(link):
    """`link` as a TGN place URI (``.../tgn/7000084-place`` and https
    forms too), or None."""
    for prefix in (TGN, "https://vocab.getty.edu/tgn/"):
        if link.startswith(prefix):
            ident = link[len(prefix):].split("-", 1)[0].strip("/")
            return f"{TGN}{ident}" if ident.isdigit() else None
    return None


def read_list(spec, columns):
    """``{text: row}`` from the CSV `spec` names (a path, or
    ``package:<package>/<path>``), whose header has `columns`."""
    path = package_path(spec) if spec.startswith(PACKAGE) else spec
    if not os.path.isfile(path):
        raise ArtifactError(f"no file {path} ({spec})")
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in columns if c not in (reader.fieldnames or [])]
        if missing:
            raise ArtifactError(f"{spec}: no column {', '.join(missing)}")
        return {row[columns[0]].strip(): row for row in reader if (row[columns[0]] or "").strip()}


class PlaceParentheticals(ArtifactGenerator):
    """``{"files": ["place_parentheticals/parents.json",
    "place_parentheticals/types.json", "place_parentheticals/unresolved.tsv"],
    "sources": ["ils", "lcnaf", "lcsh", "wikidata"],
    "inputs": ["lcnaf.reconcile_label", "lcsh.reconcile_label"]}``: the parents table,
    the types table and the report (module docstring), from the `library`
    source's datacache and the `authorities` sources' label indexes and
    datacaches (and the `wikidata` source's datacache, when listed);
    `parents_table` and `types_table` name the rule tables, `types` and
    `aliases` the curated lists."""

    # note: a remark for people reading the record, read by nothing
    optional_keys = {"library": "ils", "authorities": ["lcnaf", "lcsh"], "wikidata": "wikidata",
                     "parents_table": "parenthetical_places",
                     "types_table": "parenthetical_place_types",
                     "types": f"{PACKAGE}lux_pipeline.artifacts/data/place_types.csv",
                     "aliases": f"{PACKAGE}lux_pipeline.artifacts/data/place_aliases.csv",
                     "note": None}
    needs_sources = ("ils", "lcnaf", "lcsh", "wikidata")

    @staticmethod
    def roles(files):
        """``{role: file}`` for the record's files, or None unless there is
        exactly one of each (`ROLES`) and nothing else."""
        files = [f for f in files or [] if isinstance(f, str)]
        out = {}
        for end, role in ROLES:
            mine = [f for f in files if f.endswith(end)]
            if len(mine) != 1:
                return None
            out[role] = mine[0]
        return out if len(files) == len(ROLES) else None

    @classmethod
    def record_problems(cls, record):
        problems = super().record_problems(record)
        if cls.roles(record.get("files")) is None:
            problems.append("files should be one ending parents.json (the parents table), one "
                            "ending types.json (the types table) and one .tsv (the report)")
        inputs = record.get("inputs") or []
        inputs = [inputs] if isinstance(inputs, str) else inputs
        authorities = record.get("authorities") or cls.optional_keys["authorities"]
        authorities = [authorities] if isinstance(authorities, str) else authorities
        missing = [label_index(a) for a in authorities if label_index(a) not in inputs]
        if missing:
            problems.append(f"inputs should name each authority's label index; it does not name "
                            f"{', '.join(missing)}")
        return problems

    def _files(self):
        roles = self.roles(self.config.get("files"))
        if roles is None:
            raise ArtifactError(f"{self.name}: files should end parents.json, types.json and "
                                f".tsv, one each, not {self.config.get('files')}")
        return roles

    def _source(self, key):
        source = self.option(key)
        if source not in self.sources:
            raise ArtifactError(f"{self.name}: source {source} is not in the record's sources")
        return source, self.configs.artifacts_cache.datacache(source)

    def _authorities(self):
        names = self.option("authorities")
        names = [names] if isinstance(names, str) else list(names or [])
        mine = [a for a in names if a in self.sources]
        if not mine:
            raise ArtifactError(f"{self.name}: none of the authorities {names} is in the "
                                f"record's sources")
        return mine

    # --- reading ---------------------------------------------------------------------------

    def read_library(self):
        """``Counter({parenthetical: records})`` of the library's Places."""
        source, cache = self._source("library")
        uses = collections.Counter()
        read = 0
        for row in cache.iter_records_type("Place"):
            read += 1
            data = row.get("data")
            par = parenthetical(primary_name(data)) if isinstance(data, dict) else None
            if par:
                uses[par] += 1
        logger.info(f"{self.name}: {read:,} {source} Place records, {sum(uses.values()):,} with "
                    f"a parenthetical ({len(uses):,} texts)")
        return uses

    def open_labels(self, source):
        """The `source`'s label index (the index artifact
        ``<source>.reconcile_label``, one of the record's `inputs`), opened
        to read; an `ArtifactError` when it is not an input or not made."""
        from lux_pipeline.storage.lmdb.index_build import open_index
        name = label_index(source)
        files = self.inputs.get(name)
        if not files:
            raise ArtifactError(f"{self.name}: {name} is not among its inputs")
        path = next(iter(files.values()))
        if not os.path.exists(path):
            raise ArtifactError(f"{self.name}: its input {name} is not made ({path}: "
                                f"lux artifact --type {name})")
        return open_index(path)

    def resolver(self):
        """``resolve(piece) -> (URI, how) | (None, why)``, a parent for a
        piece, cached (`how`: ``tgn``, ``wikidata`` or ``lc``, where the URI
        came from); ``counts`` of how; and a close function."""
        authorities = self._authorities()
        caches = {a: self.configs.artifacts_cache.datacache(a) for a in authorities}
        spaces = {a: self.sources[a].get("namespace", "") for a in authorities}
        indexes = {}
        wd = self.option("wikidata")
        wd_cache = self.configs.artifacts_cache.datacache(wd) if wd in self.sources else None
        aliases = read_list(self.option("aliases"), ("text", "heading"))
        done, counts = {}, collections.Counter()

        def close():
            for index in indexes.values():
                try:
                    index.close()
                except Exception as e:
                    logger.debug(f"{self.name}: closing a label index: {type(e).__name__}: {e}")

        try:
            for a in authorities:
                indexes[a] = self.open_labels(a)
        except Exception:
            close()
            raise

        def split(hit):
            if isinstance(hit, list) and len(hit) > 1:
                return hit[0], hit[1]
            return hit, None

        def find(heading):
            """``((authority, identifier), None)`` or ``(None, why)``."""
            notes = []
            for a in authorities:
                hit = indexes[a].get(heading.lower())
                if hit is None:
                    continue
                ident, cls = split(hit)
                if cls == "Place":
                    return (a, ident), None
                notes.append(f"the {a} heading {heading!r} is a {cls or 'record of no class'}")
            for a in authorities:
                places = [(key, split(v)[0]) for key, v in
                          indexes[a].items_with_prefix(heading.lower() + " (", PREFIX_LIMIT)
                          if split(v)[1] == "Place"]
                if len(places) == 1:
                    return (a, places[0][1]), None
                if places:
                    notes.append(f"several {a} headings {heading} (...): "
                                 + ", ".join(k for k, _ in places[:5]))
            return None, "; ".join(notes) or f"no {'/'.join(authorities)} heading {heading!r}"

        def wikidata_tgns(links):
            tgns = set()
            for link in links:
                if not link.startswith(WIKIDATA):
                    continue
                row = wd_cache.get(link[len(WIKIDATA):])
                data = (row or {}).get("data") if isinstance(row, dict) else None
                for v in (data or {}).get("P1667") or []:
                    if isinstance(v, str) and v.strip().isdigit():
                        tgns.add(f"{TGN}{v.strip()}")
            return tgns

        def resolve(piece):
            if piece in done:
                return done[piece]
            heading = (aliases.get(piece) or {}).get("heading") or piece
            where, why = find(heading)
            if where is None:
                done[piece] = None, why
                return done[piece]
            a, ident = where
            row = caches[a].get(ident)
            data = (row or {}).get("data") if isinstance(row, dict) else None
            links = lc_links(data, f"{spaces[a]}{ident}") if isinstance(data, dict) else []
            tgns, how = {t for t in map(tgn_place, links) if t}, "tgn"
            if len(tgns) != 1 and wd_cache is not None:
                tgns, how = wikidata_tgns(links), "wikidata"
            if len(tgns) == 1:
                uri = next(iter(tgns))
            else:
                uri, how = f"{spaces[a]}{ident}", "lc"
            canon = self.configs.canonicalize(uri)
            done[piece] = (canon, how) if canon else (None, f"{uri} cannot be made canonical")
            return done[piece]

        return resolve, counts, close

    # --- making it -------------------------------------------------------------------------

    def generate(self, out_dir):
        files = self._files()
        types = {k: (v.get("uri") or "").strip() for k, v in
                 read_list(self.option("types"), ("text", "uri")).items()}
        uses = self.read_library()
        resolve, hows, close = self.resolver()
        parents, kinds, unresolved = {}, {}, []
        found = collections.Counter()
        try:
            for par, n in uses.most_common():
                pieces = sorted(candidates(par))
                for piece in pieces:
                    if types.get(piece):
                        kinds[piece] = types[piece]
                known, why = {}, []
                for piece in pieces:
                    if piece in types:
                        continue
                    uri, note = resolve(piece)
                    if uri:
                        known[piece] = (uri, note)
                    else:
                        why.append(f"{piece}: {note}")
                parent = parent_of(par, known)
                if parent is None:
                    if not all(p in types for p in pieces):
                        unresolved.append((par, n, "; ".join(why)))
                    found["types only" if any(types.get(p) for p in pieces) else "none"] += n
                    continue
                if parent not in parents:
                    hows[known[parent][1]] += 1
                parents[parent] = known[parent][0]
                found["parent"] += n
        finally:
            close()

        with open(self.out_path(out_dir, files["parents"]), "w", encoding="utf-8") as fh:
            json.dump(dict(sorted(parents.items())), fh, ensure_ascii=False, indent=2)
        with open(self.out_path(out_dir, files["types"]), "w", encoding="utf-8") as fh:
            json.dump(dict(sorted(kinds.items())), fh, ensure_ascii=False, indent=2)
        with open(self.out_path(out_dir, files["report"]), "w", newline="", encoding="utf-8") as fh:
            out = csv.writer(fh, delimiter="\t", lineterminator="\n")
            out.writerow(["text", "records", "why"])
            out.writerows(unresolved)

        total = sum(uses.values()) or 1
        logger.info(f"{self.name}: {len(parents):,} parents ({hows['tgn']:,} TGN linked from LC, "
                    f"{hows['wikidata']:,} TGN by Wikidata, {hows['lc']:,} the LC record), "
                    f"{len(kinds):,} types; records with a "
                    f"parenthetical: {found['parent']:,} ({found['parent'] / total:.1%}) given a "
                    f"parent, {found['types only']:,} only a type, {found['none']:,} nothing "
                    f"({len(unresolved):,} texts in {files['report']})")
        # the report shrinking is good news: no row count, so no shrink check
        return {files["parents"]: len(parents), files["types"]: len(kinds), files["report"]: None}

    # --- as a member of rule_tables --------------------------------------------------------

    def table_rows(self, files):
        """``(table, text, URI, {"file": rel, "entry": n})`` for every entry
        of both tables."""
        roles = self._files()
        for role, table in (("parents", self.option("parents_table")),
                            ("types", self.option("types_table"))):
            with open(files[roles[role]], encoding="utf-8") as fh:
                data = json.load(fh)
            for n, (key, value) in enumerate(data.items(), 1):
                yield table, key, value, {"file": roles[role], "entry": n}
