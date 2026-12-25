"""Every ``lux`` command and its options as data, read from the real parsers.

A form for a command (the web UI's command launcher, item W10) is built
from its `CommandSpec` and turned back into a command line by
`CommandSpec.argv`, so the options are never copied by hand and cannot
drift from the code: the parsers are built exactly as ``lux <command>
--help`` builds them (`entry.command_help`), the global options from
`entry.build_parser` and the command's own from its handler's ``add_args``,
without a configuration.

    >>> spec = CommandSpec.of("reconcile")
    >>> spec.argv({"source": "ycba", "recid": "obj/1", "no_refs": True})
    ['reconcile', '--source', 'ycba', '--recid', 'obj/1', '--no-refs']

Each command's handler also says which group it belongs to (`group`, and
its `position` in it: `groups`), whether it can be run from a form
(`runnable`), and whether a run of it needs a typed confirmation
(`confirms`, `confirm_unless`; `CommandSpec.confirm_reason`): the
commands that delete, replace or rewrite something a build depends on, or
start a whole build from scratch. The phases that produce a build's data
(reconcile, merge, export, portal) do not ask; the steps that rewrite what
they leave behind do.

Reads ``ArgumentParser._actions``, which is private but has kept its shape
across every Python the package supports.
"""

import argparse
import functools
import json
from dataclasses import dataclass

from lux_pipeline.cli import _handler, _entry as entry
from lux_pipeline.cli.help import list_commands

# the groups commands are listed in (each handler's `group`), in order
GROUP_NAMES = ("phases", "steps", "stores", "info")

# the global options a form never shows: the runner sets them, or they make
# no sense from a page (a command's own are its handler's `hidden`)
HIDDEN = frozenset({"no_ui", "prefix", "my_worker", "debug", "help", "env", "background"})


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


@functools.cache
def listed_names():
    """The names `lux help` lists (read once: `list_commands` parses every
    command module)."""
    return frozenset(n for n, _ in list_commands())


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


# --- an option and a command ----------------------------------------------------------


@dataclass(frozen=True)
class Option:
    """One option of a command (`of`: from its parser's action). `kind` is
    flag, int, float, path, str or count; `flag_value` is the value giving
    a flag stores (None for any other kind)."""

    dest: str
    flags: list
    positional: bool
    kind: str
    type_name: str | None
    help: str | None
    default: object
    choices: list | None
    required: bool
    nargs: object
    const: object
    repeat: bool
    is_global: bool
    flag_value: bool | None = None

    @classmethod
    def of(cls, action, parser, is_global):
        """`action` of `parser`, the global one when `is_global`."""
        flags = list(action.option_strings)
        try:
            help_text = parser._get_formatter()._expand_help(action) if action.help else None
        except (KeyError, TypeError, ValueError):
            help_text = action.help
        default = None if action.default is argparse.SUPPRESS else action.default
        kind = _kind(action)
        return cls(
            dest=action.dest,
            flags=flags,
            positional=not flags,
            kind=kind,
            type_name=getattr(action.type, "__name__", None) if action.type else None,
            help=help_text,
            default=_jsonable(default),
            choices=list(action.choices) if action.choices is not None else None,
            required=bool(action.required),
            nargs=action.nargs,
            const=_jsonable(action.const),
            repeat=isinstance(action, argparse._AppendAction),
            is_global=is_global,
            flag_value=isinstance(action, argparse._StoreTrueAction) if kind == "flag" else None,
        )

    @property
    def name(self):
        """The spelling a command line uses: the first ``--long`` flag, else
        the first flag, else (a positional) the destination."""
        for f in self.flags:
            if f.startswith("--"):
                return f
        return self.flags[0] if self.flags else self.dest

    def _coerce_one(self, value):
        kind = self.kind
        try:
            if kind == "int" and not isinstance(value, bool):
                return int(value)
            if kind == "float" and not isinstance(value, bool):
                return float(value)
        except (TypeError, ValueError):
            raise ValueError(f"{self.name}: {value!r} is not a{'n' if kind == 'int' else ''} "
                             f"{'integer' if kind == 'int' else 'number'}") from None
        return value

    def coerce(self, value):
        """`value` (from a form: strings, ``"on"`` for a ticked box, lists for
        repeated or two-valued options) as the option takes it; ``ValueError``
        naming the option when it cannot be."""
        if self.kind == "flag":
            if isinstance(value, str):
                low = value.strip().lower()
                if low not in _handler.TRUE_WORDS | _handler.FALSE_WORDS:
                    raise ValueError(f"{self.name}: {value!r} is not true or false")
                return low in _handler.TRUE_WORDS
            return bool(value)
        if self.nargs == "?" and self.const is not None and value is True:
            return True       # the bare flag: argparse stores the const
        if self.repeat or self.nargs in ("*", "+") or isinstance(self.nargs, int):
            items = value if isinstance(value, (list, tuple)) else [value]
            items = [self._coerce_one(v) for v in items if v not in (None, "")]
            if isinstance(self.nargs, int) and items and len(items) != self.nargs:
                raise ValueError(f"{self.name} takes {self.nargs} values, not {len(items)}")
            return items
        return self._coerce_one(value)

    def is_unset(self, value):
        """Whether `value` (coerced) is left off a command line: nothing, or
        what the option is without it."""
        if value is None or value == "" or value == [] or value == ():
            return True
        if self.kind == "flag":
            return value != self.flag_value
        return value == self.default

    def as_dict(self):
        """The option as ``lux help --json`` and ``/api/commands/<name>``
        give it: `is_global` as ``"global"``, ``"flag_value"`` for a flag
        only."""
        out = {
            "dest": self.dest,
            "flags": self.flags,
            "positional": self.positional,
            "kind": self.kind,
            "type_name": self.type_name,
            "help": self.help,
            "default": self.default,
            "choices": self.choices,
            "required": self.required,
            "nargs": self.nargs,
            "const": self.const,
            "repeat": self.repeat,
            "global": self.is_global,
        }
        if self.kind == "flag":
            out["flag_value"] = self.flag_value
        return out


@dataclass(frozen=True)
class CommandSpec:
    """A command and its options, read from its handler and real parser.

    `options` holds the global options, then the command's own, in parser
    order. A global option whose destination the command reuses is left
    out: the command's own wins (``lux watch``'s positional prefix is the
    global ``--prefix``). `confirms` is the reason a run needs confirming,
    or None when no run of it does (`confirm_reason` decides for given
    values)."""

    name: str
    module: str
    doc: str
    summary: str
    group: str
    runs_workers: bool
    needs_configs: bool
    runnable: bool
    confirms: str | None
    options: tuple

    @classmethod
    def of(cls, name):
        """Command `name`; ``ValueError`` for an unknown command. Never for
        a name from outside: `listed`."""
        mod, ap = command_parser(name)
        gap = entry.build_parser()
        own = [Option.of(a, ap, False) for a in _actions(ap)]
        taken = {o.dest for o in own}
        glob = [Option.of(a, gap, True) for a in _actions(gap) if a.dest not in taken]
        handler = mod.CommandHandler
        doc = (mod.__doc__ or "").strip()
        return cls(
            name=name,
            module=mod.__name__,
            doc=doc,
            summary=doc.split("\n", 1)[0],
            group=handler.group,
            runs_workers=issubclass(handler, _handler.CommandHandler),
            needs_configs=bool(getattr(handler, "needs_configs", True)),
            runnable=handler.runnable,
            confirms=handler.confirms,
            options=(*glob, *own),
        )

    @classmethod
    def listed(cls, name):
        """`of` for a command `lux help` lists, ``ValueError`` for any
        other name. For names from outside (the web UI's URLs and forms):
        `entry.resolve_command` imports a dotted name as an extension command,
        so a name never checked could import any module on the path."""
        if name not in listed_names():
            raise ValueError(f"Unknown command '{name}'. See 'lux help' for the list.")
        return cls.of(name)

    @classmethod
    def all(cls):
        """Every command `lux help` lists, in its order. Needs no
        configuration."""
        return [cls.of(name) for name, _ in list_commands()]

    def argv(self, values):
        """The command line, without ``lux``, that sets `values` (``{dest:
        value}``) for the command.

        A value that is None, empty, or the option's default is left out, as
        is a flag not set to its `flag_value`. Positionals come straight
        after the command (an option with an optional value would otherwise
        swallow them), then the options in spec order: the global ones first.
        ``ValueError`` for a destination the command does not have, a value
        the option cannot take, a value outside its choices, a missing
        required option, or ``my_worker``: one slice of a run is for a shell
        loop, not a form."""
        by_dest = {o.dest: o for o in self.options}
        for dest in values:
            if dest not in by_dest:
                raise ValueError(f"lux {self.name} has no option {dest!r}")
        positionals, options = [], []
        for o in self.options:
            raw = values.get(o.dest)
            value = o.coerce(raw) if raw is not None else None
            if o.is_unset(value):
                if o.required:
                    raise ValueError(f"lux {self.name} needs {o.name}")
                continue
            if o.dest == "my_worker":
                raise ValueError("--my-worker runs one slice of a larger run; run the whole command")
            items = value if isinstance(value, list) else [value]
            if o.choices is not None:
                for v in items:
                    if v is not True and v not in o.choices:
                        raise ValueError(f"{o.name}: {v!r} is not one of "
                                         f"{', '.join(map(str, o.choices))}")
            if o.positional:
                positionals += [str(v) for v in items]
            elif o.kind == "flag":
                options.append(o.name)
            elif value is True:                      # an optional value given bare
                options.append(o.name)
            elif o.repeat:
                for v in items:
                    options += [o.name, str(v)]
            elif isinstance(value, list):
                options += [o.name, *(str(v) for v in items)]
            else:
                options += [o.name, str(value)]
        return [self.name, *positionals, *options]

    def values(self, argv):
        """The form values (``{dest: value}``) a command line sets, read back
        through the real parsers: what a "run again" link prefills. `argv` is
        a run's recorded command line, ``["lux", <command>, ...]`` or without
        ``lux``; options a form does not show (``--prefix``, ``--no-ui``,
        ``--my-worker``, ...) and values equal to their default are left out."""
        argv = list(argv or [])
        if argv and argv[0] == "lux":
            argv = argv[1:]
        args, rest = entry.build_parser().parse_known_args(argv)
        _, ap = command_parser(self.name)
        ns, _unknown = ap.parse_known_args(rest, namespace=args)
        out = {}
        for o in self.shown_options():
            if not hasattr(ns, o.dest):
                continue
            value = getattr(ns, o.dest)
            # a flag not given is its default (store_true: False; store_false: True)
            if value is None or value == [] or value == o.default:
                continue
            out[o.dest] = value
        return out

    def confirm_reason(self, values):
        """Why this run of the command needs a typed confirmation, or None
        (its handler's `confirm_reason`)."""
        return command_module(self.name).CommandHandler.confirm_reason(values)

    def shown_options(self):
        """The options a form shows, global ones first: not the `hidden`
        ones."""
        hide = hidden(self.name)
        return [o for o in self.options if o.dest not in hide]

    def as_dict(self):
        """The command as ``lux help --json`` and ``/api/commands/<name>``
        give it."""
        return {
            "name": self.name,
            "module": self.module,
            "doc": self.doc,
            "summary": self.summary,
            "group": self.group,
            "runs_workers": self.runs_workers,
            "needs_configs": self.needs_configs,
            "runnable": self.runnable,
            "confirms": self.confirms,
            "options": [o.as_dict() for o in self.options],
        }
