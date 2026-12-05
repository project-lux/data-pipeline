"""The ``place_parentheticals`` artifact: the parents and the types the
parentheses of the library's place names say (docs/artifacts.md, "Record
rules", "Parenthetical places").

A library Place named ``Lyon (France)`` is in France; one named ``Quebec
(Province)`` is a province; ``Kent (England : County)`` is both. Two rules
read the tables this artifact makes, keyed by the text in the parentheses,
or a piece of it, as `rules.places.candidates` splits it (``:``, ``,``,
``and``):

* ``ParentheticalPlace`` (``parenthetical_places``): the piece -> a place
  URI, given as the record's ``part_of``;
* ``ParentheticalPlaceType`` (``parenthetical_place_types``): the piece -> a
  concept URI, added to its ``classified_as``.

`PlaceParentheticals` reads every Place record of the ``library`` source
(``ils``) and its first primary name's parenthetical (`rules.places`: the
rules' own reading, so a key is what they look up), and resolves each piece:

* a piece in the ``types`` list (a CSV of ``text,uri,label,note``; default
  ``artifacts/data/place_types.csv``) is a type: its URI in the types
  table, never a parent; a row with no URI is a type word with no concept
  chosen yet, in neither table;
* any other piece is looked up, as written or as the ``aliases`` list
  (``text,heading,note``; default ``artifacts/data/place_aliases.csv``: LC's
  qualifier abbreviations, ``Calif.`` -> ``California``, and names whose LC
  heading has a qualifier, ``Quebec`` -> ``Québec (Province)``) gives its LC
  heading, in the ``authority`` source's (``lcnaf``) label index, the one
  its reconciler uses (``reconcile_label``: an authoritative label,
  lower-cased -> ``[identifier, class]``). A Place heading is the parent:
  the one TGN place its record links to (``-place`` dropped), else, linking
  to none or to several, the LCNAF record itself.

Only the entries the rules would use are written: for each parenthetical,
the parent `rules.places.parent_of` picks from the pieces found, and every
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

from lux_pipeline.config import index_path
from lux_pipeline.rules.places import candidates, parent_of, parenthetical, primary_name

from .base import ArtifactError, ArtifactGenerator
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
    "sources": ["ils", "lcnaf"]}``: the parents table, the types table and
    the report (module docstring), from the `library` source's datacache
    and the `authority` source's label index and datacache; `parents_table`
    and `types_table` name the rule tables, `types` and `aliases` the
    curated lists."""

    # note: a remark for people reading the record, read by nothing
    optional_keys = {"library": "ils", "authority": "lcnaf",
                     "parents_table": "parenthetical_places",
                     "types_table": "parenthetical_place_types",
                     "types": f"{PACKAGE}lux_pipeline.artifacts/data/place_types.csv",
                     "aliases": f"{PACKAGE}lux_pipeline.artifacts/data/place_aliases.csv",
                     "note": None}
    needs_sources = ("ils", "lcnaf")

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
        """The `source`'s label index (its reconciler's ``reconcile_label``),
        opened to read; an `ArtifactError` when it has none or it is not
        built."""
        from lux_pipeline.storage.idmap.lmdb import TabLmdb
        path = index_path(self.sources[source], "reconcile_label")
        if not path:
            raise ArtifactError(f"{self.name}: source {source} has no reconcile_label index")
        if not os.path.isabs(path):
            path = os.path.join(self.configs.indexes_dir, path)
        if not os.path.exists(path):
            raise ArtifactError(f"{self.name}: {source}'s label index {path} is not built "
                                f"(lux load-index --source {source})")
        return TabLmdb.open(path, "r", readahead=False)

    def resolver(self):
        """``resolve(piece) -> (URI, None) | (None, why)``, a parent for a
        piece, cached; and a close function."""
        source, cache = self._source("authority")
        namespace = self.sources[source].get("namespace", "")
        index = self.open_labels(source)
        aliases = read_list(self.option("aliases"), ("text", "heading"))
        done = {}

        def resolve(piece):
            if piece in done:
                return done[piece]
            heading = (aliases.get(piece) or {}).get("heading") or piece
            hit = index.get(heading.lower())
            if hit is None:
                out = None, f"no {source} heading {heading!r}"
            else:
                ident, cls = (hit[0], hit[1]) if isinstance(hit, list) and len(hit) > 1 else (hit, None)
                if cls != "Place":
                    out = None, f"the {source} heading {heading!r} is a {cls or 'record of no class'}"
                else:
                    row = cache.get(ident)
                    data = (row or {}).get("data") if isinstance(row, dict) else None
                    links = lc_links(data, f"{namespace}{ident}") if isinstance(data, dict) else []
                    tgns = sorted({t for t in map(tgn_place, links) if t})
                    uri = tgns[0] if len(tgns) == 1 else f"{namespace}{ident}"
                    canon = self.configs.canonicalize(uri)
                    out = (canon, None) if canon else (None, f"{uri} cannot be made canonical")
            done[piece] = out
            return out

        def close():
            try:
                index.close()
            except Exception as e:
                logger.debug(f"{self.name}: closing the label index: {type(e).__name__}: {e}")

        return resolve, close

    # --- making it -------------------------------------------------------------------------

    def generate(self, out_dir):
        files = self._files()
        types = {k: (v.get("uri") or "").strip() for k, v in
                 read_list(self.option("types"), ("text", "uri")).items()}
        uses = self.read_library()
        resolve, close = self.resolver()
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
                    uri, problem = resolve(piece)
                    if uri:
                        known[piece] = uri
                    else:
                        why.append(f"{piece}: {problem}")
                parent = parent_of(par, known)
                if parent is None:
                    if not all(p in types for p in pieces):
                        unresolved.append((par, n, "; ".join(why)))
                    found["types only" if any(types.get(p) for p in pieces) else "none"] += n
                    continue
                parents[parent] = known[parent]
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
        logger.info(f"{self.name}: {len(parents):,} parents, {len(kinds):,} types; records with a "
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
