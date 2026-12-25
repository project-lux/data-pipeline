"""List the available lux commands, or show one command's options.

    lux help              # every command
    lux help harvest      # harvest's options (as lux harvest --help)
    lux help --json       # every command and its options as JSON (lux_pipeline.cli._introspect)
    lux help harvest --json
"""

import ast
import logging
import os
import textwrap

from lux_pipeline.cli._handler import BaseHandler

logger = logging.getLogger("lux_pipeline")

def global_options():
    """The global options as `lux help` and every command's ``--help`` list
    them, read from `_entry.build_parser`: each option's short flag and first
    long one, its metavar, and its help."""
    from lux_pipeline.cli._entry import build_parser
    rows = []
    for a in build_parser()._actions:
        if a.dest in ("help", "command"):
            continue
        flags = [f for f in a.option_strings if not f.startswith("--")]
        flags += [f for f in a.option_strings if f.startswith("--")][:1]
        left = ", ".join(flags)
        if a.nargs != 0:
            if a.metavar:
                left += f" {a.metavar}"
            elif a.choices:
                left += " {" + ",".join(a.choices) + "}"
            else:
                left += f" {a.dest.upper()}"
        rows.append((left, a.help or ""))
    width = max(len(left) for left, _ in rows) + 4
    lines = ["Global options (before or after the command):"]
    for left, text in rows:
        lines += textwrap.wrap(text, 100, initial_indent=f"  {left:<{width - 2}}",
                               subsequent_indent=" " * width) or [f"  {left}"]
    return "\n".join(lines)


def list_commands():
    """``[(name, one-line description)]`` for every command module in
    `lux_pipeline.cli`: not ``_``-prefixed, and defining a `CommandHandler`.

    Read with `ast` rather than imported, so listing never has side effects
    and works before an installation exists.
    """
    here = os.path.dirname(os.path.abspath(__file__))
    out = []
    for fn in sorted(os.listdir(here)):
        if not fn.endswith(".py") or fn.startswith("_"):
            continue
        with open(os.path.join(here, fn)) as fh:
            src = fh.read()
        if "class CommandHandler" not in src:
            continue
        try:
            doc = ast.get_docstring(ast.parse(src)) or ""
        except SyntaxError:
            doc = ""
        name = fn[:-3].replace("_", "-")
        out.append((name, doc.strip().split("\n", 1)[0]))
    return out


class CommandHandler(BaseHandler):
    position = 7
    runnable = False

    # lists modules and builds parsers: never needs the configuration, nor
    # an installation
    needs_configs = False
    needs_installation = False
    # not a run: nothing to log or record under a prefix
    uses_prefix = False

    def add_args(self, ap):
        ap.add_argument("topic", nargs="?", help="A command whose options to show")
        ap.add_argument("--json", action="store_true",
                        help="Print the command(s) and their options as JSON, as the web UI "
                             "reads them")

    def process(self, args, rest):
        super().process(args, rest)
        if getattr(args, "json", False):
            import json

            from lux_pipeline.cli._introspect import CommandSpec
            topic = getattr(args, "topic", None)
            data = (CommandSpec.of(topic).as_dict() if topic
                    else [s.as_dict() for s in CommandSpec.all()])
            print(json.dumps(data, indent=1))
            return data
        if getattr(args, "topic", None):
            from lux_pipeline.cli._entry import command_help
            text, err = command_help(args.topic)
            if text is None:
                raise ValueError(err)
            print(text)
            return
        logger.debug("listing the command modules in lux_pipeline.cli")
        print("Usage: lux <command> [options]\n")
        print("Commands:")
        from lux_pipeline.cli._entry import ALIASES
        for name, doc in list_commands():
            also = sorted(a for a, target in ALIASES.items() if target == name)
            print(f"  {name:<18} {doc}" + (f" (also: lux {', lux '.join(also)})" if also else ""))
        print()
        print(global_options())
        print("\nA command's own options are listed by: lux <command> --help (or lux help <command>)")
