"""`importObject` and `resolve_object`: a class by its dotted path, with or
without the leading ``lux_pipeline.``. Paths from before the package was
renamed (``pipeline.``, ``sources.<category>.``) are not rewritten any
more: they name no module. A path outside the package is imported only
under an extension root (the system record's ``extension_roots``).
"""

import logging
import sys
from pathlib import Path

import pytest

# conftest's stand-in roots are not wanted here: the roots are what is tested
pytestmark = pytest.mark.no_test_class_roots

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.utils import objects as config_mod
from lux_pipeline.process.utils.objects import importObject
from lux_pipeline.process.validator import Validator


@pytest.mark.parametrize(
    "path",
    [
        "lux_pipeline.process.validator.Validator",
        "process.validator.Validator",
    ],
)
def test_validator_paths_resolve_to_the_same_class(path):
    assert importObject(path) is Validator


def test_current_paths_do_not_warn(caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        importObject("lux_pipeline.process.validator.Validator")
        importObject("process.validator.Validator")
    assert not caplog.records


def test_empty_path_is_none():
    assert importObject("") is None
    assert importObject(None) is None


def test_missing_module_raises():
    with pytest.raises(ModuleNotFoundError):
        importObject("no.such.module.Thing")


def test_missing_class_raises():
    with pytest.raises(AttributeError):
        importObject("lux_pipeline.process.validator.NoSuchClass")


def test_malformed_path_raises():
    with pytest.raises(ValueError):
        importObject("Validator")


@pytest.mark.parametrize("path", [
    "pipeline.process.validator.Validator",
    "sources.authorities.lc.mapper.LcnafMapper",
    "lux_pipeline.sources.authorities.lc.mapper.LcnafMapper",
    "pipeline.sources.authorities.lc.mapper.LcnafMapper",
])
def test_a_path_from_before_the_rename_names_no_module(path, caplog):
    with pytest.raises(ModuleNotFoundError):
        importObject(path)
    obj, error = config_mod.resolve_object(path)
    assert obj is None and error.startswith("no module ")


# --- sources/ ---------------------------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        "lux_pipeline.sources.lc.mapper.LcnafMapper",
        "sources.lc.mapper.LcnafMapper",
    ],
)
def test_source_paths_with_or_without_the_package_resolve_to_the_same_class(path):
    from lux_pipeline.sources.lc.mapper import LcnafMapper

    assert importObject(path) is LcnafMapper


def test_a_grouped_source_directory_is_part_of_the_path(caplog):
    from lux_pipeline.sources.yale.ycba.mapper import YcbaMapper

    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert importObject("sources.yale.ycba.mapper.YcbaMapper") is YcbaMapper
    assert not caplog.records


# --- resolve_object: the same resolution, as data ------------------------------------------------


@pytest.mark.parametrize("path", [
    "process.validator.Validator",
    "pipeline.sources.authorities.lc.mapper.LcnafMapper",
    "sources.yale.ycba.mapper.YcbaMapper",
    "lux_pipeline.process.validator.NoSuchClass",
    "no.such.module.Thing",
    "Validator",
])
def test_resolve_object_agrees_with_import_object(path, caplog):
    obj, error = config_mod.resolve_object(path)
    assert not caplog.records                                   # no logging
    try:
        assert importObject(path) is obj and error is None
    except (ValueError, ModuleNotFoundError, AttributeError):
        assert obj is None and error


def test_a_module_that_fails_to_import_is_its_own_error(tmp_path, monkeypatch):
    pkg = tmp_path / "brokenpkg"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "mod.py").write_text("import no_such_dependency_xyz\nclass C: pass\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    obj, error = config_mod.resolve_object("brokenpkg.mod.C", ("brokenpkg",))
    assert obj is None and error == "importing brokenpkg.mod: No module named 'no_such_dependency_xyz'"
    with pytest.raises(ModuleNotFoundError, match="no_such_dependency_xyz"):
        importObject("brokenpkg.mod.C", ("brokenpkg",))


# --- outside lux_pipeline: only under an extension root (SEC16) --------------------------------


@pytest.fixture
def outside_pkg(tmp_path, monkeypatch):
    """A package outside lux_pipeline whose import leaves a mark."""
    pkg = tmp_path / "luxtestext"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    mark = tmp_path / "imported"
    (pkg / "mod.py").write_text(f"open({str(mark)!r}, 'w').close()\nclass C: pass\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    yield mark
    for name in ("luxtestext", "luxtestext.mod"):
        sys.modules.pop(name, None)


def test_a_path_outside_the_package_is_refused_without_importing(outside_pkg):
    before = set(sys.modules)
    obj, error = config_mod.resolve_object("luxtestext.mod.C")
    assert obj is None and error.startswith("no module lux_pipeline.luxtestext.mod")
    assert "'luxtestext' is not one of the system record's extension_roots" in error
    with pytest.raises(ModuleNotFoundError):
        importObject("luxtestext.mod.C")
    assert not outside_pkg.exists() and not {"luxtestext", "luxtestext.mod"} & (set(sys.modules) - before)
    obj, error = config_mod.resolve_object("json.JSONDecoder")
    assert obj is None and error.startswith("no module lux_pipeline.json")


def test_a_path_under_an_extension_root_is_imported(outside_pkg):
    obj, error = config_mod.resolve_object("luxtestext.mod.C", ("luxtestext",))
    assert error is None and obj.__name__ == "C" and outside_pkg.exists()
    assert importObject("luxtestext.mod.C", ("luxtestext",)) is obj


def test_the_package_comes_first_and_both_forms_are_one_class():
    from lux_pipeline.process.base.fetcher import Fetcher
    assert importObject("process.base.fetcher.Fetcher") is Fetcher
    assert importObject("lux_pipeline.process.base.fetcher.Fetcher") is Fetcher
    # a root named like a package directory still finds the package's class first
    assert importObject("process.base.fetcher.Fetcher", ("process",)) is Fetcher


def test_roots_of_a_configuration():
    from types import SimpleNamespace
    assert config_mod.roots_of(None) == ()
    assert config_mod.roots_of(SimpleNamespace()) == ()
    assert config_mod.roots_of(SimpleNamespace(extension_roots=["a", "", 3, "b"])) == ("a", "b")
