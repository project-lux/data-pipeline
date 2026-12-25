"""Every ``lux`` command and its options as data, read from the real parsers.

A form for a command (the web UI's command launcher, item W10) is built
from `command_spec` and turned back into a command line by
`argv_from_values`, so the options are never copied by hand and cannot
drift from the code: the parsers are built exactly as ``lux <command>
--help`` builds them (`entry.command_help`), the global options from
`entry.build_parser` and the command's own from its handler's ``add_args``,
without a configuration.

    >>> spec = command_spec("reconcile")
    >>> argv_from_values(spec, {"source": "ycba", "recid": "obj/1", "no_refs": True})
    ['reconcile', '--source', 'ycba', '--recid', 'obj/1', '--no-refs']

Each command's handler also says which group it belongs to (`group`, and
its `position` in it: `groups`), whether it can be run from a form
(`runnable`), and whether a run of it needs a typed confirmation
(`confirms`, `confirm_unless`; `confirm_reason`): the commands that delete,
replace or rewrite something a build depends on, or start a whole build
from scratch. The phases that produce a build's data (reconcile, merge,
export, portal) do not ask; the steps that rewrite what they
leave behind do.

Reads ``ArgumentParser._actions``, which is private but has kept its shape
across every Python the package supports.
"""

import argparse
import functools
import json

from lux_pipeline.cli import _handler, _entry as entry
from lux_pipeline.cli.help import list_commands

# the groups commands are listed in (each handler's `group`), in order
GROUP_NAMES = ("phases", "steps", "stores", "info")


# --- reading the parsers ------------------------------------------------------------


def _jsonable(value):
    """`value` as JSON can carry it: primitives, lists and dicts as they
    are, anything else as its string."""
    try:
        json.dumps(value)
        return value
    except (TypeError, ValueError):
        if isinstance(value, (list, tuple)):
            return [_jsonable(v) for v in value]
        return str(value)


def _kind(action):
    if isinstance(action, (argparse._StoreTrueAction, argparse._StoreFalseAction)):
        return "flag"
    if isinstance(action, argparse._CountAction):
        return "count"
    t = action.type
    if t is int:
        return "int"
    if t is float:
        return "float"
    if getattr(t, "__name__", "") == "existing_path":
        return "path"
    return "str"


def _option(action, ap, is_global):
    flags = list(action.option_strings)
    try:
        help_text = ap._get_formatter()._expand_help(action) if action.help else None
    except (KeyError, TypeError, ValueError):
        help_text = action.help
    default = None if action.default is argparse.SUPPRESS else action.default
    spec = {
        "dest": action.dest,
        "flags": flags,
        "positional": not flags,
        "kind": _kind(action),
        "type_name": getattr(action.type, "__name__", None) if action.type else None,
        "help": help_text,
        "default": _jsonable(default),
        "choices": list(action.choices) if action.choices is not None else None,
        "required": bool(action.required),
        "nargs": action.nargs,
        "const": _jsonable(action.const),
        "repeat": isinstance(action, argparse._AppendAction),
        "global": is_global,
    }
    if spec["kind"] == "flag":
        spec["flag_value"] = isinstance(action, argparse._StoreTrueAction)
    return spec


def _actions(ap):
    """The parser's actions a form shows: not ``--help``, not the global
    parser's ``command`` positional."""
    for a in ap._actions:
        if isinstance(a, argparse._HelpAction) or a.dest in ("help", "command"):
            continue
        yield a


def command_module(name):
    """The module of command `name`; ``ValueError`` for an unknown command."""
    mod, err = entry.resolve_command(name)
    if mod is None:
        raise ValueError(err)
    return mod


def command_parser(name):
    """``(module, ArgumentParser)`` with command `name`'s own options, built
    as ``lux <name> --help`` builds them; ``ValueError`` for an unknown
    command."""
    mod = command_module(name)
    ap = argparse.ArgumentParser(prog=f"lux {name}", add_help=False)
    mod.CommandHandler(None).add_all_args(ap)
    return mod, ap


def command_spec(name):
    """Command `name` as data::

        {"name", "module", "doc", "summary", "group", "runs_workers",
         "needs_configs", "runnable", "confirms", "options": [...]}

    `options` holds the global options, then the command's own, in parser
    order; each is ``{"dest", "flags", "positional", "kind" (flag, int,
    float, path, str, count), "type_name", "help", "default", "choices",
    "required", "nargs", "const", "repeat", "global"}`` and, for a flag,
    ``"flag_value"`` (the value giving the flag stores). A global option
    whose destination the command reuses is left out: the command's own
    wins (``lux watch``'s positional prefix is the global ``--prefix``).
    `confirms` is the reason a run needs confirming, or None when no run
    of it does (`confirm_reason` decides for given values)."""
    mod, ap = command_parser(name)
    gap = entry.build_parser()
    own = [_option(a, ap, False) for a in _actions(ap)]
    taken = {o["dest"] for o in own}
    glob = [_option(a, gap, True) for a in _actions(gap) if a.dest not in taken]
    handler = mod.CommandHandler
    doc = (mod.__doc__ or "").strip()
    return {
        "name": name,
        "module": mod.__name__,
        "doc": doc,
        "summary": doc.split("\n", 1)[0],
        "group": handler.group,
        "runs_workers": issubclass(handler, _handler.CommandHandler),
        "needs_configs": bool(getattr(handler, "needs_configs", True)),
        "runnable": handler.runnable,
        "confirms": handler.confirms,
        "options": glob + own,
    }


@functools.cache
def listed_names():
    """The names `lux help` lists (read once: `list_commands` parses every
    command module)."""
    return frozenset(n for n, _ in list_commands())


def listed_command_spec(name):
    """`command_spec` for a command `lux help` lists, ``ValueError`` for any
    other name. For names from outside (the web UI's URLs and forms):
    `entry.resolve_command` imports a dotted name as an extension command,
    so a name never checked could import any module on the path."""
    if name not in listed_names():
        raise ValueError(f"Unknown command '{name}'. See 'lux help' for the list.")
    return command_spec(name)


def all_command_specs():
    """`command_spec` for every command `lux help` lists, in its order.
    Needs no configuration."""
    return [command_spec(name) for name, _ in list_commands()]


@functools.cache
def groups():
    """``{group: (command, ...)}`` for every group in `GROUP_NAMES`: the
    commands `lux help` lists whose handler's `group` it is, in their
    `position` order (the web UI's catalogue)."""
    handlers = {name: command_module(name).CommandHandler for name, _ in list_commands()}
    return {g: tuple(sorted((n for n, h in handlers.items() if h.group == g),
                            key=lambda n: handlers[n].position))
            for g in GROUP_NAMES}


def hidden(name):
    """The option destinations a form for command `name` never shows: the
    global ones the runner sets (`HIDDEN`) and the command's own
    (its handler's `hidden`)."""
    return HIDDEN | frozenset(command_module(name).CommandHandler.hidden)


# --- values to a command line ----------------------------------------------------------

def _coerce_one(option, value):
    kind = option["kind"]
    try:
        if kind == "int" and not isinstance(value, bool):
            return int(value)
        if kind == "float" and not isinstance(value, bool):
            return float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{option_name(option)}: {value!r} is not a{'n' if kind == 'int' else ''} "
                         f"{'integer' if kind == 'int' else 'number'}") from None
    return value


def coerce(option, value):
    """`value` (from a form: strings, ``"on"`` for a ticked box, lists for
    repeated or two-valued options) as the option takes it; ``ValueError``
    naming the option when it cannot be."""
    if option["kind"] == "flag":
        if isinstance(value, str):
            low = value.strip().lower()
            if low not in _handler.TRUE_WORDS | _handler.FALSE_WORDS:
                raise ValueError(f"{option_name(option)}: {value!r} is not true or false")
            return low in _handler.TRUE_WORDS
        return bool(value)
    if option["nargs"] == "?" and option["const"] is not None and value is True:
        return True       # the bare flag: argparse stores the const
    if option["repeat"] or option["nargs"] in ("*", "+") or isinstance(option["nargs"], int):
        items = value if isinstance(value, (list, tuple)) else [value]
        items = [_coerce_one(option, v) for v in items if v not in (None, "")]
        if isinstance(option["nargs"], int) and items and len(items) != option["nargs"]:
            raise ValueError(f"{option_name(option)} takes {option['nargs']} values, "
                             f"not {len(items)}")
        return items
    return _coerce_one(option, value)


def option_name(option):
    """The spelling a command line uses: the first ``--long`` flag, else
    the first flag, else (a positional) the destination."""
    for f in option["flags"]:
        if f.startswith("--"):
            return f
    return option["flags"][0] if option["flags"] else option["dest"]


def _is_unset(option, value):
    if value is None or value == "" or value == [] or value == ():
        return True
    if option["kind"] == "flag":
        return value != option["flag_value"]
    return value == option["default"]


def argv_from_values(spec, values):
    """The command line, without ``lux``, that sets `values` (``{dest:
    value}``) for the command `spec` describes.

    A value that is None, empty, or the option's default is left out, as
    is a flag not set to its ``flag_value``. Positionals come straight
    after the command (an option with an optional value would otherwise
    swallow them), then the options in spec order: the global ones first.
    ``ValueError`` for a destination the command does not have, a value
    the option cannot take, a value outside its choices, a missing
    required option, or ``my_worker``: one slice of a run is for a shell
    loop, not a form."""
    by_dest = {o["dest"]: o for o in spec["options"]}
    for dest in values:
        if dest not in by_dest:
            raise ValueError(f"lux {spec['name']} has no option {dest!r}")
    positionals, options = [], []
    for o in spec["options"]:
        raw = values.get(o["dest"])
        value = coerce(o, raw) if raw is not None else None
        if _is_unset(o, value):
            if o["required"]:
                raise ValueError(f"lux {spec['name']} needs {option_name(o)}")
            continue
        if o["dest"] == "my_worker":
            raise ValueError("--my-worker runs one slice of a larger run; run the whole command")
        items = value if isinstance(value, list) else [value]
        if o["choices"] is not None:
            for v in items:
                if v is not True and v not in o["choices"]:
                    raise ValueError(f"{option_name(o)}: {v!r} is not one of "
                                     f"{', '.join(map(str, o['choices']))}")
        if o["positional"]:
            positionals += [str(v) for v in items]
        elif o["kind"] == "flag":
            options.append(option_name(o))
        elif value is True:                      # an optional value given bare
            options.append(option_name(o))
        elif o["repeat"]:
            for v in items:
                options += [option_name(o), str(v)]
        elif isinstance(value, list):
            options += [option_name(o), *(str(v) for v in items)]
        else:
            options += [option_name(o), str(value)]
    return [spec["name"], *positionals, *options]


def values_from_argv(spec, argv):
    """The form values (``{dest: value}``) a command line sets, read back
    through the real parsers: what a "run again" link prefills. `argv` is
    a run's recorded command line, ``["lux", <command>, ...]`` or without
    ``lux``; options a form does not show (``--prefix``, ``--no-ui``,
    ``--my-worker``, ...) and values equal to their default are left out."""
    argv = list(argv or [])
    if argv and argv[0] == "lux":
        argv = argv[1:]
    args, rest = entry.build_parser().parse_known_args(argv)
    _, ap = command_parser(spec["name"])
    ns, _unknown = ap.parse_known_args(rest, namespace=args)
    out = {}
    hide = hidden(spec["name"])
    for o in spec["options"]:
        if o["dest"] in hide or not hasattr(ns, o["dest"]):
            continue
        value = getattr(ns, o["dest"])
        # a flag not given is its default (store_true: False; store_false: True)
        if value is None or value == [] or value == o["default"]:
            continue
        out[o["dest"]] = value
    return out


# the global options a form never shows: the runner sets them, or they make
# no sense from a page (a command's own are its handler's `hidden`)
HIDDEN = frozenset({"no_ui", "prefix", "my_worker", "debug", "help", "env", "background"})


def confirm_reason(spec, values):
    """Why this run of the command needs a typed confirmation, or None
    (its handler's `confirm_reason`)."""
    return command_module(spec["name"]).CommandHandler.confirm_reason(values)


def confirm_needed(spec, values):
    """Whether this run of the command needs a typed confirmation."""
    return confirm_reason(spec, values) is not None
