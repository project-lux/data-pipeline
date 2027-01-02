"""Web UI item W04: the catalogue of keys each kind of configuration
record carries (lux_pipeline.config_schema)."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import config_schema as schema
from lux_pipeline.process.utils.objects import resolve_object
from lux_pipeline.config_store import ConfigRecords
from lux_pipeline.config import Config
from webui_fixtures import make_installation


def test_every_record_type_has_a_catalogue_and_every_key_a_known_type():
    for typ in schema.RECORD_TYPES:
        keys = schema.keys_for({"type": typ, "name": "cache"})
        assert "type" in keys, typ
        for k, spec in keys.items():
            assert spec.type in schema.TYPES, (typ, k)
            assert spec.help, (typ, k)


@pytest.mark.parametrize("typ", ["internal", "external", "results", "map", "config"])
def test_every_default_class_imports(typ):
    for key, path in schema.class_defaults(typ).items():
        cls, error = resolve_object(path)
        assert error is None, (typ, key, error)


def test_class_defaults_depend_on_the_role():
    assert schema.class_defaults("internal")["harvesterClass"] == "process.base.harvester.ASHarvester"
    assert "harvesterClass" not in schema.class_defaults("external")
    assert schema.class_defaults("external")["recordcacheClass"].endswith("ExternalRecordCache")
    assert schema.class_defaults("internal")["recordcacheClass"].endswith("InternalRecordCache")
    # no source has a reconciled-record cache any more: nothing wrote one
    assert "recordcacheReconciledClass" not in schema.class_defaults("internal")
    assert "recordcacheReconciledClass" not in schema.class_defaults("external")
    # nor a rewritten-record cache (recordcache2): merge never read it
    for role in ("internal", "external"):
        assert "recordcache2Class" not in schema.class_defaults(role)


def test_default_records_get_the_keys_of_their_kind_none_required():
    keys = schema.keys_for({"type": "default", "name": "map"})
    assert "storeClass" in keys and not any(k.required for n, k in keys.items()
                                            if n not in ("name", "type"))
    assert "host" in schema.keys_for({"type": "default", "name": "cache"})


def test_globals_take_any_name():
    assert schema.known({"type": "globals"}, "Subgenus").type == "str"
    assert schema.known({"type": "external"}, "someMapperKnob") is None


def test_unused_keys_are_marked():
    assert schema.BASE["subconfigs"].unused and schema.CACHES["refresh_delta"].unused
    # lux serve reads the web block, so it is neither unused nor planned
    assert not schema.BASE["web"].planned and not schema.BASE["web"].unused


@pytest.mark.parametrize("typ", sorted(schema.TEMPLATES))
def test_templates_ask_only_for_what_a_person_must_fill_in(typ, tmp_path):
    cfgs = Config(basepath=str(make_installation(tmp_path)))
    # the record's key is its file name; a source's name must equal it, a
    # default record's name is the kind it is for
    name = {"default": "cache"}.get(typ, "newone")
    data = schema.template(typ, name)
    assert data["type"] == typ
    problems = ConfigRecords(cfgs).cache().validate("newone", data, new=True)
    # a warning does not block (a new rule in an installation with no
    # rule_tables store says it will change nothing)
    assert all(("is empty" in p or "is missing" in p or p.startswith("warning:"))
               for p in problems), problems
    with pytest.raises(ValueError):
        schema.template("base", "base")


def test_the_catalogue_as_a_json_schema(tmp_path):
    from jsonschema import Draft202012Validator
    js = schema.json_schema()
    Draft202012Validator.check_schema(js)
    v = Draft202012Validator(js)
    cfgs = Config(basepath=str(make_installation(tmp_path / "inst")))
    for key in cfgs.record_origins:
        assert list(v.iter_errors(ConfigRecords(cfgs).find(key).read(key))) == [], key
    errors = lambda r: sorted((list(e.path), e.validator) for e in v.iter_errors(r))
    assert errors({"type": "map", "name": "m", "storeClass": None}) == [(["storeClass"], "not")]
    assert errors({"type": "external", "name": "x", "merge_order": "1", "extra": 1}) == [
        ([], "required"), (["merge_order"], "type")]                 # extra keys are allowed
    assert errors({"type": "globals", "Class": 3}) == [(["Class"], "type")]
    assert errors({"type": "default", "name": "nope"}) == [(["name"], "enum")]
    assert errors({"type": "default", "name": "cache", "port": "1"}) == [(["port"], "type")]


def test_a_null_fetch_is_a_source_with_no_fetcher(tmp_path):
    """``"fetch": null`` says the same as leaving the key out: the record
    passes the checks and the source is built with no fetcher (it was a
    `Fetcher` with no URL, which failed on its first fetch); its acquirer
    has only the records the source holds."""
    import json
    from webui_fixtures import make_configs
    root = make_installation(tmp_path)
    path = root / "config_cache" / "aat.json"
    rec = json.loads(path.read_text())
    rec["fetch"] = None
    path.write_text(json.dumps(rec))
    cfgs = make_configs(root, instantiate=True)
    cache = ConfigRecords(cfgs).find("aat")
    assert not [p for p in cache.validate("aat", rec) if not p.startswith("warning:")]
    aat = cfgs.external["aat"]
    assert aat.get("fetcher") is None and aat["acquirer"].fetcher is None
    # not held, nothing to fetch it with: no record, nothing raised
    assert aat["acquirer"].do_fetch("300000000") is None
    assert cfgs.internal["ycba"]["fetcher"] is not None      # a template still gives one


def test_each_type_of_record_has_a_check():
    from lux_pipeline import config_checks as checks
    assert set(checks.CHECKS) <= set(schema.RECORD_TYPES)
    check = checks.check_for("thing", {"type": "rule", "name": "other"})
    assert isinstance(check, checks.RuleCheck)
    assert "name is 'other': a rule's name must be its key 'thing'" in check.problems()
    # a type with none of its own: only its classes
    other = checks.check_for("c", {"type": "caches", "storeClass": "no.such.Thing"})
    assert type(other) is checks.RecordCheck
    assert [p.split(":")[0] for p in other.problems()] == ["storeClass"]
    # globals' values are terms, one of them a rank called Class
    assert checks.check_for("globals", {"type": "globals", "rankClass": "no.such.Thing"}).problems() == []


def test_a_url_over_http_is_a_warning():
    from lux_pipeline import config_checks as checks
    data = {"type": "external", "name": "x",
            "fetch": "http://id.loc.gov/authorities/{identifier}.json",
            "remoteDumpFile": "HTTP://example.org/dump.zip",
            "input_files": {"records": [{"url": "https://example.org/a.gz", "path": "a.gz"},
                                        {"url": "http://example.org/b.gz", "path": "b.gz"}]}}
    found = [p for p in checks.RecordCheck("x", data).problems() if "is http" in p]
    assert found == [
        "warning: fetch http://id.loc.gov/authorities/{identifier}.json is http: fetch it over https",
        "warning: remoteDumpFile HTTP://example.org/dump.zip is http: fetch it over https",
        "warning: input_files.records[1].url http://example.org/b.gz is http: fetch it over https"]
    # every type of record has it, and https, a bare template or none is no problem
    rule = checks.check_for("r", {"type": "rule", "name": "r", "fetch": "http://a/{identifier}"})
    assert any(p.startswith("warning: fetch http://a/") for p in rule.problems())
    for fetch in ("https://id.loc.gov/{identifier}", "{identifier}", "", None):
        assert not [p for p in checks.RecordCheck("x", {"fetch": fetch}).problems() if "is http" in p]
    # a warning does not stop a write
    assert all(p.startswith("warning:") for p in found)
