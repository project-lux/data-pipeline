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
