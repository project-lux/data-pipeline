"""Files of pairs as members of the ``pairs`` store (docs/artifacts.md,
"Pairs").

`csv_pairs` reads a CSV of pairs: the first two cells of each line, a
first line that is not two URIs (a header, ``s,o``) skipped. The sheet's
Same As and Different From tabs (`artifacts.sheets.SheetArtifact.pairs`)
and every `PairFile` are read with it.

`PairFile` is the stopgap for a file of pairs made outside the pipeline
(a reconciliation run, an LLM run, Getty's different-from lists,
``lux build-differents``' Wikidata list) until it has a generator of its
own. Making it copies the file from ``data_dir`` into the artifacts, so the
store is built from a copy the manifest describes (size, md5, rows, and in
``from`` the file it was copied from, its md5 and the record's ``note``)::

    {"name": "yul_wiki_recon", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.pairs.PairFile",
     "relation": "sameAs",
     "files": ["sameAs/yul-wiki-recon.csv"],
     "note": "YUL nodes reconciled to Wikidata, a run of 2024",
     "maxAgeDays": null}

``relation`` is ``sameAs`` or ``differentFrom``, for every file of the
record. Each file is copied from ``<data_dir>/<file>``, or from where
``from`` says (``{file: path}``): a path relative to ``data_dir``, an
absolute one, or ``package:<package>/<path>``, a file kept in the codebase
(`package_path`; ``yul-wiki-recon.csv``, curated by hand and not to be made
again, is ``package:lux_pipeline.sources.yale.library/data/yul-wiki-recon.csv``).
Copy a new version there and ``lux artifact --type <name>`` makes it again,
and its stores after it; until then the artifact is stale (a warning:
`PairFile.changed`).
"""

import csv
import importlib.util
import logging
import os
import shutil

from .base import ArtifactError, ArtifactGenerator
from .cache import md5_file
from .stores import RELATIONS

logger = logging.getLogger("lux_pipeline")

PACKAGE = "package:"


def package_path(spec):
    """The file ``package:<package>/<path>`` names: `path` under the
    directory of the (namespace) package, wherever it is installed. An
    `ArtifactError` when the package cannot be found."""
    pkg, _, rel = spec[len(PACKAGE):].partition("/")
    if not pkg or not rel:
        raise ArtifactError(f"{spec}: a package file is package:<package>/<path>")
    try:
        found = importlib.util.find_spec(pkg)
    except (ImportError, ValueError) as e:
        raise ArtifactError(f"{spec}: no package {pkg}: {e}")
    places = list(getattr(found, "submodule_search_locations", None) or []) if found else []
    if not places:
        raise ArtifactError(f"{spec}: no package {pkg}")
    for place in places:
        path = os.path.join(place, rel)
        if os.path.isfile(path):
            return path
    return os.path.join(places[0], rel)


def is_uri(text):
    return isinstance(text, str) and text.strip().startswith("http")


def csv_pairs(path):
    """Yield ``(line, a, b, rest)`` for each line of the CSV at `path` with
    any text: its first two cells (``""`` for a cell it lacks; the store
    says what is wrong with them) and its later cells (labels, scores, the
    sheet's row). A first line neither of whose first two cells is a URI
    is a header, skipped."""
    with open(path, newline="", encoding="utf-8") as fh:
        for n, row in enumerate(csv.reader(fh), 1):
            if not any(c.strip() for c in row):
                continue
            a = row[0].strip() if row else ""
            b = row[1].strip() if len(row) > 1 else ""
            if n == 1 and not is_uri(a) and not is_uri(b):
                continue
            yield n, a, b, row[2:]


def count_pairs(path):
    """The lines of pairs `csv_pairs` gives for the file at `path`."""
    return sum(1 for _ in csv_pairs(path))


class PairFile(ArtifactGenerator):
    """A file of pairs made outside the pipeline, copied in from
    ``data_dir`` (module docstring)."""

    required_keys = ("relation",)
    optional_keys = {"from": None, "note": None}

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self.made_from = None

    @classmethod
    def record_problems(cls, record):
        problems = []
        rel = record.get("relation")
        if rel is not None and rel not in RELATIONS:
            problems.append(f"relation is {rel!r}, not one of {', '.join(RELATIONS)}")
        frm = record.get("from")
        files = record.get("files") or []
        if frm is not None:
            if not isinstance(frm, dict) or not all(isinstance(v, str) and v for v in frm.values()):
                problems.append("from should be {file: path}, each path relative to data_dir, "
                                "absolute, or package:<package>/<path>")
            else:
                extra = sorted(set(frm) - set(files))
                if extra:
                    problems.append(f"from names {', '.join(extra)}, not one of its files")
                for v in frm.values():
                    if v.startswith(PACKAGE):
                        try:
                            if not os.path.isfile(package_path(v)):
                                problems.append(f"from: {v} is not in the codebase")
                        except ArtifactError as e:
                            problems.append(f"from: {e}")
        bad = [f for f in files if isinstance(f, str) and not f.endswith(".csv")]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a .csv; PairFile copies CSVs of pairs")
        return problems

    def which(self):
        rel = self.config.get("relation")
        if rel not in RELATIONS:
            raise ArtifactError(f"{self.name}: relation is {rel!r}, not one of "
                                f"{', '.join(RELATIONS)}")
        return RELATIONS[rel]

    def source_path(self, rel):
        """Where file `rel` is copied from."""
        frm = (self.option("from") or {}).get(rel) or rel
        if frm.startswith(PACKAGE):
            return package_path(frm)
        return frm if os.path.isabs(frm) else os.path.join(self.configs.data_dir, frm)

    def changed(self, entry):
        """A file copied in whose source is gone, or differs from the copy
        (by md5), since the artifact was made."""
        made = ((entry or {}).get("from") or {}).get("files") or {}
        for rel in self.config.get("files") or []:
            md5 = (made.get(rel) or {}).get("md5")
            if md5 is None:
                continue
            src = self.source_path(rel)
            if not os.path.isfile(src):
                return f"{src}, which {rel} is copied from, is gone"
            if md5_file(src) != md5:
                return f"{src} changed since {rel} was copied from it"
        return None

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        self.which()
        rows = {}
        made_from = {}
        for rel in self.config.get("files") or []:
            src = self.source_path(rel)
            if not os.path.isfile(src):
                raise ArtifactError(f"{self.name}: {src} does not exist; put the file there, or "
                                    f"say where it is with the record's from")
            dest = self.out_path(out_dir, rel)
            shutil.copyfile(src, dest)
            rows[rel] = count_pairs(dest)
            made_from[rel] = {"path": src, "md5": md5_file(dest)}
            logger.info(f"{self.name}: {rel}: {rows[rel]:,} pairs from {src}")
        self.made_from = {"files": made_from}
        if self.option("note"):
            self.made_from["note"] = self.option("note")
        return rows

    def pairs(self, files):
        which = self.which()
        several = len(files) > 1
        for rel, path in files.items():
            for n, a, b, _ in csv_pairs(path):
                yield which, a, b, ({"file": rel, "line": n} if several else {"line": n})


def copying_artifacts(cfgs, path):
    """The configured artifacts whose generator is a `PairFile` copying the
    file at `path` (``lux build-differents --load`` makes them)."""
    cache = cfgs.artifacts_cache
    real = os.path.realpath(path)
    out = []
    for name, rec in (getattr(cfgs, "artifacts", None) or {}).items():
        try:
            cls = cache.generator_class(name)
        except ArtifactError:
            continue
        if not (isinstance(cls, type) and issubclass(cls, PairFile)):
            continue
        gen = cls(rec, cfgs)
        if any(os.path.realpath(gen.source_path(rel)) == real for rel in rec.get("files") or []):
            out.append(name)
    return out
