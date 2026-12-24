"""`WorkFiles`: the directory reconcile, identify and merge hand files to
each other in, and every name in it. A build's is ``temp_dir``; an update's
``P/work`` (`WorkDir`, its subclass). The names, and which calls create the
directory, are the ones the module functions they replace had."""

import os
from types import SimpleNamespace

import pytest

from lux_pipeline.process.update.work import WorkDir
from lux_pipeline.process.work_files import WorkFiles


@pytest.fixture
def cfgs(tmp_path):
    return SimpleNamespace(temp_dir=str(tmp_path / "temp"))


@pytest.fixture(params=["temp_dir", "given"])
def files(request, cfgs, tmp_path):
    """A build's (``temp_dir``) and an update's (a directory given)."""
    if request.param == "temp_dir":
        return WorkFiles.for_run(cfgs), cfgs.temp_dir
    d = str(tmp_path / "update" / "work")
    return WorkFiles.for_run(cfgs, d), d


def test_for_run_is_the_given_directory_else_temp_dir(cfgs, tmp_path):
    assert WorkFiles.for_run(cfgs).path == cfgs.temp_dir
    assert WorkFiles.for_run(cfgs, None).path == cfgs.temp_dir
    assert WorkFiles.for_run(cfgs, tmp_path / "w").path == str(tmp_path / "w")


@pytest.mark.parametrize("my_slice,tag", [(3, "3"), (0, "0"), (-1, "single")])
def test_each_name_sliced_and_unsliced(files, my_slice, tag):
    wf, d = files
    assert wf.assertions(my_slice) == os.path.join(d, f"assertions-{tag}.tsv")
    assert wf.metatypes(my_slice) == os.path.join(d, f"metatypes-{tag}.json")


def test_the_unsliced_default(files):
    wf, d = files
    assert wf.assertions() == os.path.join(d, "assertions-single.tsv")
    assert wf.metatypes() == os.path.join(d, "metatypes-single.json")


def test_patterns_and_references(files):
    wf, d = files
    assert wf.assertions_pattern() == os.path.join(d, "assertions-*.tsv")
    assert wf.metatypes_pattern() == os.path.join(d, "metatypes-*.json")
    assert wf.references() == os.path.join(d, "reference_uris.txt")


@pytest.mark.parametrize("call", ["assertions", "assertions_pattern", "assertion_files"])
def test_the_assertion_names_create_nothing(files, call):
    wf, d = files
    getattr(wf, call)()
    assert not os.path.exists(d)


@pytest.mark.parametrize("call", ["metatypes", "metatypes_pattern", "references"])
def test_the_metatypes_and_references_create_the_directory(files, call):
    wf, d = files
    getattr(wf, call)()
    assert os.path.isdir(d)


def test_assertion_files_sorted(files):
    wf, d = files
    os.makedirs(d)
    for name in ("assertions-2.tsv", "assertions-10.tsv", "assertions-0.tsv",
                 "metatypes-0.json", "assertions.sorted"):
        open(os.path.join(d, name), "w").close()
    assert wf.assertion_files() == [os.path.join(d, n) for n in
                                    ("assertions-0.tsv", "assertions-10.tsv", "assertions-2.tsv")]


def test_a_path_with_glob_characters_is_escaped(tmp_path):
    d = tmp_path / "run[1]*?"
    d.mkdir()
    wf = WorkFiles(d)
    assert wf.assertions_pattern() == os.path.join(str(tmp_path), "run[[]1][*][?]", "assertions-*.tsv")
    assert wf.metatypes_pattern() == os.path.join(str(tmp_path), "run[[]1][*][?]", "metatypes-*.json")
    (d / "assertions-0.tsv").write_text("")
    # a sibling the unescaped pattern would match
    (tmp_path / "run1xy").mkdir()
    (tmp_path / "run1xy" / "assertions-0.tsv").write_text("")
    assert wf.assertion_files() == [str(d / "assertions-0.tsv")]


def test_made_creates_and_returns_the_path(tmp_path):
    wf = WorkFiles(tmp_path / "a" / "b")
    assert wf.made() == str(tmp_path / "a" / "b")
    assert os.path.isdir(wf.path)


def test_an_update_work_dir_is_work_files(tmp_path):
    work = WorkDir.of(str(tmp_path / "update-x"))
    assert isinstance(work, WorkFiles)
    assert work.path == os.path.join(str(tmp_path / "update-x"), "work")
    assert work.references() == os.path.join(work.path, "reference_uris.txt")
    assert work.file(work.IDENTITY) == os.path.join(work.path, "identity.json")
    os.makedirs(work.path, exist_ok=True)
    (tmp_path / "update-x" / "work" / "assertions-1.tsv").write_text("")
    assert work.assertion_files() == [os.path.join(work.path, "assertions-1.tsv")]
