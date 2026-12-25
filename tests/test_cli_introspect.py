"""Item W02: every lux command and its options as data, read from the real
parsers (lux_pipeline.cli._introspect), and a form's values turned back
into a command line the parsers accept. No configuration is loaded."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli.help import list_commands
from lux_pipeline.cli._introspect import (
    GROUP_NAMES, CommandSpec, command_module, command_parser, groups, hidden,
)

COMMANDS = [name for name, _ in list_commands()]
GLOBAL_DESTS = ["log", "debug", "env", "source", "max_records", "max_workers", "my_worker",
                "engine", "no_ui", "prefix", "background"]


@pytest.fixture(autouse=True)
def _no_real_config(monkeypatch):
    """No installation, as on a fresh machine: nothing here may load one."""
    def boom(*a, **kw):
        raise RuntimeError("LUX_BASEPATH is not set (no .env found)")
    monkeypatch.setattr(runtime, "get_configs", boom)


def by_dest(spec):
    return {o.dest: o for o in spec.options}


def parse(name, argv):
    """`argv` (as `CommandSpec.argv` returns it) through the global parser
    and then the command's own, as `lux` parses it."""
    args, rest = entry.build_parser().parse_known_args(argv)
    assert args.command == name
    _, ap = command_parser(name)
    return ap.parse_args(rest, namespace=args)


# --- the specs -------------------------------------------------------------------------


def test_every_listed_command_has_a_spec_that_json_can_carry():
    specs = CommandSpec.all()
    assert [s.name for s in specs] == COMMANDS
    json.dumps([s.as_dict() for s in specs])
    for s in specs:
        assert s.summary and s.module == f"lux_pipeline.cli.{s.name.replace('-', '_')}"


@pytest.mark.parametrize("name", COMMANDS)
def test_every_global_option_appears_once_unless_the_command_reuses_it(name):
    spec = CommandSpec.of(name)
    dests = [o.dest for o in spec.options]
    assert len(dests) == len(set(dests))
    globs = [o.dest for o in spec.options if o.is_global]
    own = {o.dest for o in spec.options if not o.is_global}
    assert globs == [d for d in GLOBAL_DESTS if d not in own]


def test_the_command_wins_a_shared_destination():
    spec = CommandSpec.of("watch")
    prefix = by_dest(spec)["prefix"]
    assert prefix.positional and not prefix.is_global


def test_what_the_specs_say_about_some_options():
    rec = CommandSpec.of("reconcile")
    o = by_dest(rec)
    assert rec.group == "phases" and rec.runs_workers and rec.needs_configs
    assert o["recid"].kind == "str" and o["recid"].flags == ["--recid"]
    assert o["no_refs"].kind == "flag" and o["no_refs"].flag_value is True
    assert o["no_refs"].flags == ["--no-refs", "--norefs"]
    assert o["baseline"].help
    assert o["max_workers"].is_global and o["max_workers"].kind == "int"
    assert o["engine"].choices == ["mp", "ray", "null"]
    assert by_dest(CommandSpec.of("export"))["format"].choices == ["jsonl", "tabjson", "lmdb"]
    tr = by_dest(CommandSpec.of("timing-report"))
    assert tr["compare"].nargs == 2 and tr["profile"].nargs == "?" and tr["profile"].const == 20
    assert by_dest(CommandSpec.of("harvest"))["overwrite"].flag_value is False
    assert by_dest(CommandSpec.of("validate"))["ignore"].repeat is True
    assert by_dest(CommandSpec.of("load"))["file"].kind == "path"
    assert by_dest(CommandSpec.of("harvest"))["until"].type_name == "iso8601"


def test_handlers_and_needs():
    specs = {s.name: s for s in CommandSpec.all()}
    assert specs["counts"].runs_workers is False
    assert specs["watch"].needs_configs is False and specs["build"].needs_configs is False
    not_runnable = {"help", "watch", "interactive", "initialize", "serve", "config", "completion"}
    assert {n for n, s in specs.items() if not s.runnable} == not_runnable
    assert specs["reconcile"].runnable and specs["clear"].runnable


def test_groups_cover_every_command_once():
    seen = [n for names in groups().values() for n in names]
    assert len(seen) == len(set(seen))
    assert set(COMMANDS) == set(seen)
    assert all(CommandSpec.of(n).group in GROUP_NAMES for n in COMMANDS)


def test_a_group_lists_its_commands_by_position():
    assert groups()["phases"] == ("download", "harvest", "load", "reconcile", "merge", "export",
                                  "portal", "upload", "build", "update")
    assert groups()["steps"] == ("identify", "metatypes", "new-token", "write-refs", "refetch",
                                 "validate", "artifact")
    for names in groups().values():
        positions = [command_module(n).CommandHandler.position for n in names]
        assert positions == sorted(positions) and len(set(positions)) == len(positions)


# --- values to a command line ------------------------------------------------------------


def test_the_documents_example():
    spec = CommandSpec.of("reconcile")
    values = {"source": "ycba", "recid": "obj/1", "no_refs": True, "max_workers": 4}
    argv = spec.argv(values)
    assert argv == ["reconcile", "--source", "ycba", "--max-workers", "4", "--recid", "obj/1",
                    "--no-refs"]
    ns = parse("reconcile", argv)
    assert (ns.source, ns.max_workers, ns.recid, ns.no_refs) == ("ycba", 4, "obj/1", True)


def sample(o, tmp_path):
    """A value for option `o` that is not its default."""
    if o.kind == "flag":
        return o.flag_value
    if o.choices:
        return next(c for c in reversed(o.choices) if c != o.default)
    one = {"iso8601": "2026-01-02T03:04:05", "feed_url": "https://example.org/feed.json"}.get(
        o.type_name) or {"int": 7, "float": 2.5}.get(o.kind)
    if o.kind == "path":
        f = tmp_path / "dump.json"
        f.write_text("{}")
        one = str(f)
    if one is None:
        one = "x1"
    if o.repeat or isinstance(o.nargs, int) or o.nargs in ("*", "+"):
        return [one, one.replace("1", "2") if isinstance(one, str) else one + 1]
    return one


def expected(name, o, value):
    """What argparse stores for `value`: the option's type applied, the
    const for an optional value given bare."""
    _, ap = command_parser(name)
    actions = {a.dest: a for a in [*ap._actions, *entry.build_parser()._actions]}
    a = actions[o.dest]
    if value is True and o.nargs == "?":
        return a.const
    conv = a.type or (lambda v: v)
    if isinstance(value, list):
        return [conv(v) for v in value]
    return conv(value) if o.kind != "flag" else value


CASES = [(name, o.dest) for name in COMMANDS for o in CommandSpec.of(name).options
         if not o.is_global or name == "reconcile"]


@pytest.mark.parametrize("name,dest", CASES)
def test_every_option_round_trips_through_the_real_parsers(name, dest, tmp_path):
    spec = CommandSpec.of(name)
    o = by_dest(spec)[dest]
    if dest == "my_worker":
        pytest.skip("never on a command line built from a form")
    values = [sample(o, tmp_path)]
    if o.nargs == "?" and o.const is not None:
        values.append(True)                           # the bare flag
    # a required option (restore's backup directory) has to be there too
    required = {r.dest: sample(r, tmp_path) for r in spec.options
                if r.required and r.dest != dest}
    for v in values:
        argv = spec.argv({**required, dest: v})
        assert argv[0] == name and len(argv) > 1, argv
        ns = parse(name, argv)
        assert getattr(ns, dest) == expected(name, o, v), (argv, v)


@pytest.mark.parametrize("name,dest", CASES)
def test_values_come_back_from_a_command_line(name, dest, tmp_path):
    """`CommandSpec.values` (a run page's "run again") reads back what
    `argv` wrote, through the same parsers; the options a form
    never shows are left out."""
    spec = CommandSpec.of(name)
    o = by_dest(spec)[dest]
    if dest in hidden(name):
        pytest.skip("not on a form")
    required = {r.dest: sample(r, tmp_path) for r in spec.options
                if r.required and r.dest != dest}
    v = sample(o, tmp_path)
    argv = spec.argv({**required, dest: v})
    back = spec.values(["lux", *argv, "--no-ui", "--prefix", "/x/y"])
    assert "prefix" not in back and "no_ui" not in back
    if o.kind == "flag" or v != o.default:
        assert back[dest] == expected(name, o, v), (argv, back)
    assert spec.argv(back) == argv


def test_defaults_and_empty_values_are_left_out():
    spec = CommandSpec.of("export")
    assert spec.argv({}) == ["export"]
    assert spec.argv({"format": "jsonl", "out_dir": None, "source": "",
                      "no_gz": False, "cache": "recordcache", "max_workers": 0}) == ["export"]
    assert CommandSpec.of("harvest").argv({"overwrite": True}) == ["harvest"]
    assert CommandSpec.of("harvest").argv({"overwrite": False}) == ["harvest", "--no-overwrite"]


def test_form_strings_are_coerced():
    spec = CommandSpec.of("reconcile")
    assert spec.argv({"max_workers": "4", "no_refs": "on", "baseline": "off"}) == \
        ["reconcile", "--max-workers", "4", "--no-refs"]
    assert by_dest(spec)["max_workers"].coerce("12") == 12
    with pytest.raises(ValueError, match="--max-workers: 'four' is not an integer"):
        spec.argv({"max_workers": "four"})
    with pytest.raises(ValueError, match="--no-refs: 'maybe' is not true or false"):
        spec.argv({"no_refs": "maybe"})


def test_bad_values_are_refused():
    spec = CommandSpec.of("reconcile")
    with pytest.raises(ValueError, match="no option 'nonsense'"):
        spec.argv({"nonsense": 1})
    with pytest.raises(ValueError, match="--engine: 'spark' is not one of mp, ray, null"):
        spec.argv({"engine": "spark"})
    with pytest.raises(ValueError, match="--my-worker runs one slice"):
        spec.argv({"my_worker": 3})
    assert spec.argv({"my_worker": -1}) == ["reconcile"]     # its default
    with pytest.raises(ValueError, match="--compare takes 2 values, not 1"):
        CommandSpec.of("timing-report").argv({"compare": ["a"]})


def test_a_required_option_must_be_given():
    spec = CommandSpec.of("restore")
    assert by_dest(spec)["backup"].required and by_dest(spec)["backup"].positional
    with pytest.raises(ValueError, match="lux restore needs backup"):
        spec.argv({"list": True})
    assert spec.argv({"list": True, "backup": "/b/1"}) == ["restore", "/b/1", "--list"]


def test_positionals_come_before_options_that_take_an_optional_value():
    argv = CommandSpec.of("initialize").argv({"clone": True, "directory": "/srv/lux"})
    assert argv == ["initialize", "/srv/lux", "--clone"]
    ns = parse("initialize", argv)
    assert ns.directory == "/srv/lux"
    assert ns.clone == by_dest(CommandSpec.of("initialize"))["clone"].const


def test_option_names_prefer_the_long_dashed_spelling():
    o = by_dest(CommandSpec.of("harvest"))["two_phase"]
    assert o.flags == ["--two-phase", "--two_phase"] and o.name == "--two-phase"


# --- confirmation ---------------------------------------------------------------------------


@pytest.mark.parametrize("name,values,needed", [
    ("clear", {"source": "aat"}, True),
    ("restore", {}, True),
    ("new-token", {}, True),
    ("identify", {}, True),
    ("write-refs", {}, True),
    ("build", {}, False),
    ("build", {"clear": True}, True),
    ("build", {"clear": "on"}, True),
    ("pg-maintain", {"bloat": True}, False),
    ("pg-maintain", {"bloat": True, "vacuum": True}, True),
    ("pg-maintain", {"rewrite": True}, True),
    ("counts", {}, False),
    ("reconcile", {}, False),
    ("merge", {}, False),
    ("export", {}, False),
    ("backup", {}, False),
])
def test_which_runs_need_confirming(name, values, needed):
    assert (CommandSpec.of(name).confirm_reason(values) is not None) is needed


def test_the_reason_is_said_in_words():
    assert "deletes" in CommandSpec.of("clear").confirm_reason({})
    assert CommandSpec.of("load").confirm_reason({}).startswith("writes records")
    assert CommandSpec.of("load").confirm_reason({"clear": True}).startswith("empties the datacache")
    assert CommandSpec.of("reconcile").confirms is None


# --- lux help --json ---------------------------------------------------------------------------


def test_lux_help_json(capsys):
    assert entry.run(["help", "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert [s["name"] for s in data] == COMMANDS
    assert entry.run(["help", "merge", "--json"]) == 0
    one = json.loads(capsys.readouterr().out)
    assert one == CommandSpec.of("merge").as_dict()
    assert one["name"] == "merge" and "only_refs" in {o["dest"] for o in one["options"]}
