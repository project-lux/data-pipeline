"""The system record's ``extension_roots`` (SEC16, SEC17): the top-level
packages outside lux_pipeline whose classes a ``*Class`` value may name.
`Config` hands them to every import it makes; `lux config check` imports
only inside lux_pipeline or under a listed root, and reports any other
path as an error without importing it."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.config_store import ConfigRecords
from webui_fixtures import make_configs

pytestmark = pytest.mark.no_test_class_roots

FETCHER = "lux_pipeline.process.base.fetcher.Fetcher"


@pytest.fixture
def ext(tmp_path, monkeypatch):
    """A package outside lux_pipeline, ``luxtestext2``, whose import
    leaves a mark: its ``Fetcher`` is a fetcher."""
    lib = tmp_path / "lib"
    pkg = lib / "luxtestext2"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    mark = tmp_path / "imported"
    (pkg / "fetch.py").write_text(
        f"open({str(mark)!r}, 'w').close()\n"
        f"from lux_pipeline.process.base.fetcher import Fetcher as Base\n"
        f"class Fetcher(Base):\n    pass\n")
    monkeypatch.syspath_prepend(str(lib))
    yield mark
    for name in ("luxtestext2", "luxtestext2.fetch"):
        sys.modules.pop(name, None)


def configs(tmp_path, roots=None, cls="luxtestext2.fetch.Fetcher"):
    extra = {"aat": {"fetcherClass": cls}}
    if roots is not None:
        extra["base"] = {"extension_roots": roots}
    return make_configs(tmp_path / "inst", extra=extra)


def test_without_roots_a_class_outside_the_package_is_refused_and_not_imported(tmp_path, ext):
    cfgs = configs(tmp_path)
    assert cfgs.extension_roots == ()
    with pytest.raises(ModuleNotFoundError):
        cfgs.component_class(cfgs.external["aat"], "fetcher")
    found = ConfigRecords(cfgs).find("aat").validate("aat", dict(cfgs.external["aat"]))
    problem = next(p for p in found if p.startswith("fetcherClass:"))
    assert "no module lux_pipeline.luxtestext2.fetch" in problem
    assert "'luxtestext2' is not one of the system record's extension_roots" in problem
    assert not ext.exists() and "luxtestext2.fetch" not in sys.modules


def test_a_listed_root_is_imported_by_config_and_checked(tmp_path, ext):
    cfgs = configs(tmp_path, ["luxtestext2"])
    assert cfgs.extension_roots == ("luxtestext2",)
    cls = cfgs.component_class(cfgs.external["aat"], "fetcher")
    assert cls.__module__ == "luxtestext2.fetch" and ext.exists()
    found = ConfigRecords(cfgs).find("aat").validate("aat", dict(cfgs.external["aat"]))
    assert not [p for p in found if p.startswith("fetcherClass")]


def test_the_package_paths_are_unchanged(tmp_path):
    cfgs = configs(tmp_path, cls=FETCHER)
    from lux_pipeline.process.base.fetcher import Fetcher
    assert cfgs.component_class(cfgs.external["aat"], "fetcher") is Fetcher
    cfgs = configs(tmp_path / "short", cls="process.base.fetcher.Fetcher")
    assert cfgs.component_class(cfgs.external["aat"], "fetcher") is Fetcher


@pytest.mark.parametrize("roots, bad", [(["ok", "a.b"], "'a.b'"), (["lux_pipeline"], "'lux_pipeline'"),
                                        ([3], "3"), (["has space"], "'has space'")])
def test_the_system_check_wants_bare_package_names(tmp_path, roots, bad):
    cfgs = configs(tmp_path, roots, cls=FETCHER)
    base = dict(ConfigRecords(cfgs).find("base").read("base"))
    found = ConfigRecords(cfgs).find("base").validate("base", base)
    assert [p for p in found if p.startswith("extension_roots:")] == [
        f"extension_roots: {bad} is not a top-level package name (a bare name, as mypackage)"]


# --- every reader of a *Class path honours the roots (review 16-1) ----------------------------

PARTS = '''
from lux_pipeline.artifacts.ai import AiProcessor, AiResults
from lux_pipeline.artifacts.rules.base import Rule
from lux_pipeline.process.base.uploader import FileUploader

class MyRule(Rule):
    pass

class MyUploader(FileUploader):
    reads_build = True

class RowsLoader:
    index_rows = ("reconcile_id",)

class IdxLoader:
    pass

class MyAi(AiResults):
    pass

class MyProc(AiProcessor):
    required_keys = ("flavour",)
'''


@pytest.fixture
def parts(tmp_path, monkeypatch):
    """``luxtestext3.parts``, outside lux_pipeline: one class of each kind
    a record names by a path read outside `Config.component_class`."""
    lib = tmp_path / "lib3"
    pkg = lib / "luxtestext3"
    pkg.mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "parts.py").write_text(PARTS)
    monkeypatch.syspath_prepend(str(lib))
    yield "luxtestext3.parts"
    for name in ("luxtestext3", "luxtestext3.parts"):
        sys.modules.pop(name, None)


def parts_configs(tmp_path, mod, roots):
    import json
    from webui_fixtures import make_installation
    extra = {"aat": {"loaderClass": f"{mod}.RowsLoader", "indexLoaderClass": f"{mod}.IdxLoader"}}
    if roots is not None:
        extra["base"] = {"extension_roots": roots}
    root = make_installation(tmp_path / "inst", extra=extra)
    records = [
        {"name": "r1", "type": "rule", "ruleClass": f"{mod}.MyRule", "table": "t1",
         "sources": ["aat"]},
        {"name": "u1", "type": "upload", "dest": "s3://b/u1/", "from": "exports_dir",
         "uploaderClass": f"{mod}.MyUploader"},
        {"name": "ai_x", "type": "artifact", "generatorClass": f"{mod}.MyAi",
         "processorClass": f"{mod}.MyProc", "task": "links", "versions": [1],
         "files": "ai_x.lmdb", "flavour": "mild"},
    ]
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    return make_configs(root)


def test_a_listed_root_works_wherever_a_class_path_is_read(tmp_path, parts):
    from lux_pipeline.artifacts.ai import AiResults, ai_artifacts
    from lux_pipeline.artifacts.indexes import load_fed, loader_class, source_loader_class
    from lux_pipeline.artifacts.record import ArtifactRecord
    from lux_pipeline.artifacts.rules.base import rule_class, table_rules
    from lux_pipeline.cli.upload import reads_build
    from lux_pipeline.config_checks import ArtifactCheck
    from lux_pipeline.process.base.uploader import uploader_class
    from lux_pipeline.process.utils.objects import roots_of
    cfgs = parts_configs(tmp_path, parts, [parts.split(".")[0]])
    roots = roots_of(cfgs)
    aat = cfgs.source_config("aat")
    assert rule_class(cfgs.rules["r1"], roots)[0].__name__ == "MyRule"
    assert [c.__name__ for c in table_rules(cfgs).values()] == ["MyRule"]
    assert uploader_class(cfgs.uploads["u1"], roots)[0].__name__ == "MyUploader"
    assert reads_build(cfgs, "u1") is True
    assert source_loader_class(aat, roots).__name__ == "RowsLoader"
    assert load_fed(aat, "reconcile_id", roots) and not load_fed(aat, "reconcile_label", roots)
    assert loader_class(aat, roots).__name__ == "IdxLoader"
    rec = cfgs.artifacts["ai_x"]
    assert ArtifactRecord(rec, roots).generator_class.__name__ == "MyAi"
    assert list(ai_artifacts(cfgs)) == ["ai_x"]
    assert AiResults.processor_class(rec, roots).__name__ == "MyProc"
    assert ArtifactCheck("ai_x", rec, cfgs).own_problems() == []
    assert "flavour is required by MyProc" in ArtifactCheck(
        "ai_x", {k: v for k, v in rec.items() if k != "flavour"}, cfgs).own_problems()
    # and lux config check finds nothing wrong with any of the records
    records = ConfigRecords(cfgs)
    for key in ("r1", "u1", "ai_x", "aat"):
        found = records.find(key).validate(key, dict(records.find(key).read(key)))
        assert not [p for p in found if "extension_roots" in p or "Class" in p], (key, found)


def test_without_the_root_listed_each_reader_refuses(tmp_path, parts):
    from lux_pipeline.artifacts.ai import ai_artifacts
    from lux_pipeline.artifacts.rules.base import rule_class, table_rules
    from lux_pipeline.process.base.uploader import uploader_class
    cfgs = parts_configs(tmp_path, parts, None)
    assert "is not one of the system record's extension_roots" in rule_class(cfgs.rules["r1"])[1]
    assert table_rules(cfgs) == {} and ai_artifacts(cfgs) == {}
    assert uploader_class(cfgs.uploads["u1"])[0] is None
    assert parts not in sys.modules


def test_every_class_path_read_in_the_package_passes_the_roots():
    """Each call of resolve_object / importObject in lux_pipeline passes the
    extension roots (a second argument): one without them refuses every
    listed root. web/ is left out (being rethought); objects.py defines
    them."""
    import ast
    pkg = Path(__file__).parent.parent / "lux_pipeline"
    rootless = []
    for path in sorted(pkg.rglob("*.py")):
        rel = path.relative_to(pkg).as_posix()
        if rel.startswith("web/") or rel == "process/utils/objects.py":
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call):
                name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
                if name in ("resolve_object", "importObject") and len(node.args) + len(node.keywords) < 2:
                    rootless.append(f"{rel}:{node.lineno}")
    assert rootless == []


def test_extension_roots_given_as_a_string_is_no_root(tmp_path):
    """A string is not one root per letter: Config reads none from it, and
    the check says it should be a list."""
    from types import SimpleNamespace
    from lux_pipeline.process.utils.objects import roots_of
    assert roots_of(SimpleNamespace(extension_roots="os")) == ()
    cfgs = configs(tmp_path, "luxtestext2", cls=FETCHER)
    assert cfgs.extension_roots == ()
    base = dict(ConfigRecords(cfgs).find("base").read("base"))
    found = ConfigRecords(cfgs).find("base").validate("base", base)
    assert "extension_roots should be a list of package names (['luxtestext2']), not a string: " \
           "lux reads none from it" in found


def test_a_leading_dot_gets_the_plain_message():
    from lux_pipeline.process.utils.objects import resolve_object
    cls, error = resolve_object(".os.path", ("x",))
    assert cls is None and "extension_roots" not in error and error.startswith("no module")
