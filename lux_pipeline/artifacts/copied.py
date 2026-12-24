"""Files made outside the pipeline, copied in as artifacts (docs/artifacts.md,
"The other files"): the stopgap for a file that has no generator yet, or
that is human work and has none.

`CopiedFile` copies each of the record's ``files`` from ``<data_dir>/<file>``,
or from where ``from`` says (``{file: path}``): a path relative to
``data_dir``, an absolute one, or ``package:<package>/<path>``, a file kept
in the codebase (`package_path`). The manifest's ``from`` records each
file's source path and md5 and the record's ``note``; a source changed or
gone since the copy makes the artifact stale (a warning, `CopiedFile.changed`)
until ``lux artifact --type <name>`` makes it again. Its subclasses say what
the file is to a store: `artifacts.pairs.PairFile` (pairs), and
`UriJudgments` (entity judgments) and `TableFile` (rule tables) here. What a
member gives its store is a mixin's, shared with generators of other bases:
`GivesJudgments` and `GivesTables` here, `artifacts.pairs.GivesPairs`.

`UriJudgments`: a list of URIs, one a line (a CSV's first cell; a first line
that is no URI is a header), each given the record's ``judgment``::

    {"name": "unidentified_people_ulan", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.copied.UriJudgments",
     "files": ["unidentified_people_ulan.csv"],
     "judgment": {"id": null},
     "note": "ULAN's unidentified people: no one in particular"}

``{"id": null}`` unlinks every reference to the URIs and drops their own
records as they are mapped (`artifacts/stores/entity_judgments.py`).
``unidentified_people_ulan`` is now asked of Getty instead
(`artifacts.getty.SparqlUriJudgments`), which writes the same kind of file
and is a `GivesJudgments` too.

`TableFile`: tables for the record rules, a member of the ``rule_tables``
store (`table_rows`). ``tables`` names the table each file gives::

    {"name": "ils_ycba_links", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.copied.TableFile",
     "files": ["ils-objs.csv", "ils-exhs.csv"],
     "tables": {"ils-objs.csv": "ils_ycba_objects", "ils-exhs.csv": "ils_ycba_exhibitions"}}

A ``.json`` file is one object, each key a row and its value the row's
value; a ``.csv`` file's first cell is a row's key and its other cells,
those with text, its value, a list (no header). The rule reading the
table checks each row when the store is compiled (`Rule.table_row`).

`TableDownload`: the same tables, downloaded (`artifacts.download.Download`'s
keys) instead of copied, once a table has a stable home: YCBA's
``ils_ycba_links`` from its S3 bucket::

    {"name": "ils_ycba_links", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.copied.TableDownload",
     "files": ["ils-objs.csv", "ils-exhs.csv"],
     "input_files": {"records": [
         {"url": "https://ycba-lux.s3.us-east-1.amazonaws.com/alma2entities/ils-objs-updated.csv",
          "path": "ils-objs.csv"}, …]},
     "tables": {"ils-objs.csv": "ils_ycba_objects", "ils-exhs.csv": "ils_ycba_exhibitions"}}
"""

import csv
import importlib.util
import json
import logging
import os
import shutil

from .base import ArtifactError, ArtifactGenerator, file_rows
from lux_pipeline.process.utils.io import md5_file
from .download import Download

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


class CopiedFile(ArtifactGenerator):
    """A file made outside the pipeline, copied in (module docstring). A
    subclass sets `suffixes` (the kinds of file it reads), `rows` (what the
    manifest counts) and `check` (what must hold before anything is
    copied)."""

    optional_keys = {"from": None, "note": None}
    suffixes = None
    kind = "files"

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self.made_from = None

    @classmethod
    def record_problems(cls, record):
        problems = []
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
        if cls.suffixes:
            bad = [f for f in files if isinstance(f, str) and not f.endswith(cls.suffixes)]
            if bad:
                problems.append(f"files: {', '.join(bad)} is not a {' or '.join(cls.suffixes)}; "
                                f"{cls.__name__} copies {cls.kind}")
        return problems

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

    def check(self):
        """What must hold before anything is copied (an `ArtifactError`)."""

    def rows(self, path):
        """The manifest's row count for a copied file."""
        return file_rows(path)

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        self.check()
        rows = {}
        made_from = {}
        for rel in self.config.get("files") or []:
            src = self.source_path(rel)
            if not os.path.isfile(src):
                raise ArtifactError(f"{self.name}: {src} does not exist; put the file there, or "
                                    f"say where it is with the record's from")
            dest = self.out_path(out_dir, rel)
            shutil.copyfile(src, dest)
            rows[rel] = self.rows(dest)
            made_from[rel] = {"path": src, "md5": md5_file(dest)}
            logger.info(f"{self.name}: {rel}: {rows[rel]:,} rows from {src}")
        self.made_from = {"files": made_from}
        if self.option("note"):
            self.made_from["note"] = self.option("note")
        return rows


def uri_lines(path):
    """Yield ``(line, uri)`` for each line of the file at `path` with
    text: its first CSV cell, stripped. A first line that is no URI is a
    header, skipped; a later one is yielded as it is (the caller says what
    is wrong with it)."""
    with open(path, newline="", encoding="utf-8") as fh:
        for n, row in enumerate(csv.reader(fh), 1):
            cell = row[0].strip() if row else ""
            if not cell:
                continue
            if n == 1 and not is_uri(cell):
                continue
            yield n, cell


class GivesJudgments:
    """A member of the entity judgments store that gives each URI of its
    lists of URIs (`uri_lines`) the record's ``judgment``: `UriJudgments`,
    and Getty's `artifacts.getty.SparqlUriJudgments`. Its class's
    `record_problems` adds `judgment_problems`."""

    @classmethod
    def judgment_problems(cls, record):
        """What is wrong with a record's ``judgment`` (given to each of its
        URIs): ``[]`` or problems."""
        from .stores.entity_judgments import judgment_problem
        judgment = record.get("judgment")
        if judgment is None:
            return []
        if isinstance(judgment, dict) and "origin" in judgment:
            return ["judgment: origin is each URI's file and line, not the record's"]
        problem = judgment_problem(judgment)
        return [f"judgment: {problem}"] if problem else []

    def judgments(self, files):
        """``(uri, judgment)`` for every URI of the lists of URIs `files`
        (``{rel: path}``, `uri_lines`), its origin its line (and its file, when
        there are several). A line that is no URI is left out with a warning."""
        judgment = self.config["judgment"]
        several = len(files) > 1
        for rel, path in files.items():
            bad = []
            for n, uri in uri_lines(path):
                if not is_uri(uri):
                    bad.append(n)
                    continue
                origin = {"file": rel, "line": n} if several else {"line": n}
                yield uri, {**judgment, "origin": origin}
            if bad:
                logger.warning(f"{self.name}: {rel}: {len(bad)} lines that are not URIs left out "
                               f"(lines {', '.join(map(str, bad[:10]))})")


class UriJudgments(GivesJudgments, CopiedFile):
    """A list of URIs copied in, each given the record's ``judgment``: a
    member of the entity judgments store (module docstring)."""

    required_keys = ("judgment",)
    suffixes = (".csv", ".txt")
    kind = "lists of URIs"

    @classmethod
    def record_problems(cls, record):
        return super().record_problems(record) + cls.judgment_problems(record)

    def check(self):
        if "judgment" not in self.config:
            raise ArtifactError(f"{self.name}: no judgment to give its URIs")

    def rows(self, path):
        return sum(1 for _ in uri_lines(path))


TABLE_SUFFIXES = (".json", ".csv")


class GivesTables:
    """A member of the ``rule_tables`` store: each of its ``files`` (a
    table file, `table_file_rows`) is the table its ``tables`` names.
    `TableFile` and `TableDownload`. Its class's `record_problems` adds
    `table_problems`, and its making calls `check_tables` first."""

    required_keys = ("tables",)

    @classmethod
    def table_problems(cls, record):
        """A tables record's own problems: ``tables`` {file: table name}, a
        table for each of its ``files`` and none for another, each file a
        ``.json`` or ``.csv``."""
        problems = []
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        bad = [f for f in files if not f.endswith(TABLE_SUFFIXES)]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a {' or '.join(TABLE_SUFFIXES)}; "
                            f"a table is a JSON object, or a CSV of key and values")
        tables = record.get("tables")
        if tables is None:
            return problems
        if not isinstance(tables, dict) or not all(isinstance(v, str) and v.strip()
                                                   for v in tables.values()):
            return problems + ["tables should be {file: table name}"]
        missing = [f for f in files if f not in tables]
        extra = sorted(set(tables) - set(files))
        if missing:
            problems.append(f"tables names no table for {', '.join(missing)}")
        if extra:
            problems.append(f"tables names {', '.join(extra)}, not one of its files")
        return problems

    def check_tables(self):
        if not isinstance(self.config.get("tables"), dict):
            raise ArtifactError(f"{self.name}: no tables to say which table each file is")

    def table_rows(self, files):
        """``(table, key, value, origin)`` for every row of every file, its
        origin its line (a CSV) or entry (JSON), and its file when there are
        several."""
        several = len(files) > 1
        for rel, path in files.items():
            table = self.config["tables"][rel]
            for where, key, value in table_file_rows(path):
                yield table, key, value, ({"file": rel, **where} if several else where)

    @staticmethod
    def count_rows(path):
        return sum(1 for _ in table_file_rows(path))


class TableFile(GivesTables, CopiedFile):
    """Tables for the record rules copied in: each of ``files`` the table
    ``tables`` names, a member of the ``rule_tables`` store (module
    docstring)."""

    suffixes = TABLE_SUFFIXES
    kind = "tables (a JSON object, or a CSV of key and values)"

    @classmethod
    def record_problems(cls, record):
        # the suffixes are CopiedFile's check
        problems = super().record_problems(record)
        return problems + [p for p in cls.table_problems(record)
                           if not p.startswith("files:")]

    def check(self):
        self.check_tables()

    def rows(self, path):
        return self.count_rows(path)


class TableDownload(GivesTables, Download):
    """Tables for the record rules, downloaded: `TableFile`'s ``tables``
    over `Download`'s files (module docstring). The manifest counts each
    file's table rows, as `TableFile`'s does."""

    optional_keys = {**Download.optional_keys, "note": None}

    @classmethod
    def record_problems(cls, record):
        return cls.table_problems(record)

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        self.check_tables()
        downloaded = super().generate(out_dir)
        rows = {}
        for rel in downloaded:
            path = os.path.join(out_dir, rel)
            try:
                rows[rel] = self.count_rows(path)
            except (ValueError, UnicodeDecodeError) as e:
                raise ArtifactError(f"{self.name}: {rel} is not a table: {e}")
        if self.option("note"):
            self.made_from = {"note": self.option("note")}
        return rows


def table_file_rows(path):
    """``(origin, key, value)`` for each row of a table file (`TableFile`):
    a JSON object's entries (``{"entry": n}``), or a CSV's lines with a key
    (``{"line": n}``, the value the line's other cells with text)."""
    if path.endswith(".json"):
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        if not isinstance(data, dict):
            raise ArtifactError(f"{path}: a JSON table is one object, {{key: value}}")
        for n, (key, value) in enumerate(data.items(), 1):
            yield {"entry": n}, key, value
        return
    with open(path, newline="", encoding="utf-8") as fh:
        for n, row in enumerate(csv.reader(fh), 1):
            if not row or not row[0].strip():
                continue
            yield {"line": n}, row[0], [c.strip() for c in row[1:] if c.strip()]
