"""Print a bash completion script for lux.

    lux completion > ~/.local/share/bash-completion/completions/lux
                                       # bash-completion loads it on first use
    lux completion > ~/.lux/lux.bash   # or anywhere, and in ~/.bashrc:
                                       #   source ~/.lux/lux.bash
    lux completion --names sources     # what the script asks for a source name

The script is generated from the real parsers (`_introspect.CommandSpec`,
as `lux help --json` and the web UI read them), so it knows every command,
its options and their choices without a copy to drift. Make it again after
a lux upgrade that adds commands or options.

Names that come from the configuration (sources, maps, artifacts, uploads,
configuration records) are asked of ``lux completion --names KIND`` when
first completed, with the command line's ``--env``, and kept in the shell
for `CACHE_SECONDS`: reading the configuration takes about half a second,
too long for every Tab. Paths complete as files or directories. Comma
separated lists (``--source aat,lcnaf,<Tab>``) complete their last item.

Plain bash, 3.2 or later (macOS's /bin/bash); bash-completion is not
needed. Not for zsh.

`lux initialize` writes the script to ``~/.lux/lux.bash`` (`home_script`)
when there is none and says how to source it; it never writes one that is
there. `lux testinstall` warns when a script in either place above is not
the one this lux makes (`stale_scripts`), naming the command that makes it
again.
"""

import functools
import logging
import os
import shlex
import sys
from pathlib import Path

from lux_pipeline.cli._handler import BaseHandler
from lux_pipeline.config_schema import SOURCE_TYPES
from lux_pipeline.config_store import KEY_RE
from lux_pipeline.process.utils.io import Replacing

logger = logging.getLogger("lux_pipeline")

# how long a shell keeps names read from the configuration
CACHE_SECONDS = 300

SOURCE_GROUPS = ("all", *SOURCE_TYPES)
CACHE_TYPES = ("datacache", "recordcache")
LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")

# The kinds of name `--names` lists, each read from the configuration
NAME_KINDS = ("sources", "maps", "artifacts", "uploads", "records")


def _phases():
    from lux_pipeline.cli.build import PHASES
    return PHASES


def W(*words, comma=False):
    """A value from a fixed list."""
    return {"how": "words", "words": list(words), "comma": comma}


def N(kind, *extra, comma=False):
    """A name from the configuration (`NAME_KINDS`), or one of `extra`."""
    return {"how": f"names:{kind}", "words": list(extra), "comma": comma}


FILES = {"how": "files", "words": [], "comma": False}
DIRS = {"how": "dirs", "words": [], "comma": False}
ENVS = {"how": "envs", "words": [], "comma": False}
COMMANDS = {"how": "commands", "words": [], "comma": False}
NONE = {"how": "none", "words": [], "comma": False}

# What an option's value (or a positional) is, by (command, destination);
# "*" for every command. An option with choices completes them; one whose
# type is a path completes files; anything else not named here completes
# nothing.
VALUES = {
    ("*", "log"): W(*LOG_LEVELS),
    ("*", "env"): ENVS,
    ("*", "source"): N("sources", *SOURCE_GROUPS, comma=True),
    ("*", "prefix"): DIRS,
    ("*", "cache"): W(*CACHE_TYPES, comma=True),
    ("*", "map"): N("maps", "all", comma=True),
    ("*", "index"): N("sources", "all", comma=True),
    ("*", "out_dir"): DIRS,
    ("artifact", "type"): N("artifacts", comma=True),
    ("artifact", "source"): N("sources", comma=True),
    ("artifact", "from_file"): FILES,
    ("artifact", "read"): FILES,
    ("backup", "dest"): DIRS,
    ("build", "skip"): W(*_phases(), comma=True),
    ("build", "status_file"): FILES,
    ("config", "items"): N("records"),
    ("config", "input_file"): FILES,
    ("counts", "cache"): W(*CACHE_TYPES, "all", comma=True),
    ("guess-dump-type", "path"): FILES,
    ("help", "topic"): COMMANDS,
    ("idmap-report", "map_name"): N("maps"),
    ("idmap-report", "out"): FILES,
    ("initialize", "directory"): DIRS,
    ("initialize", "configs"): DIRS,
    ("pg-maintain", "namespace"): N("sources", comma=True),
    ("pg-tune", "io_path"): DIRS,
    ("pg-tune", "sql"): DIRS,
    ("restore", "backup"): DIRS,
    ("show", "sample"): N("sources"),
    ("timing-report", "dir"): DIRS,
    ("timing-report", "compare"): DIRS,
    ("upload", "type"): N("uploads", comma=True),
    ("upload", "file"): FILES,
    ("upload", "phases"): W(*_phases(), comma=True),
    ("watch", "prefix"): DIRS,
}


def value_of(command, option):
    """How `option` (an `_introspect.Option`) of `command` takes its value:
    ``{"how", "words", "comma"}``, ``how`` one of words, names:<kind>,
    files, dirs, envs, commands, none."""
    if option.choices:
        return W(*(str(c) for c in option.choices))
    for key in ((command, option.dest), ("*", option.dest)):
        if key in VALUES:
            return VALUES[key]
    if option.kind == "path":
        return FILES
    return NONE


def value_count(option):
    """How many words follow the option: 0, a number, or ``?`` (one when
    the next word is not an option, as argparse reads it)."""
    if option.kind in ("flag", "count"):
        return "0"
    nargs = option.nargs
    if nargs is None:
        return "1"
    if nargs == "?":
        return "?"
    if isinstance(nargs, int):
        return str(nargs)
    return "1"      # * and +: the first value, then the command's options again


def _takes(count, value):
    words = " ".join(value["words"])
    return f"{count} {value['how']} {int(value['comma'])}" + (f" {words}" if words else "")


def offered(option):
    """The spellings of `option` the script offers: its short flags and its
    first long one (``--max-records``, not ``--max_records``; ``--source``,
    not ``--sources``). The others still parse and still take values."""
    shorts = [f for f in option.flags if not f.startswith("--")]
    longs = [f for f in option.flags if f.startswith("--")]
    return shorts + longs[:1]


def _case_line(pattern, text):
    return f"        {pattern}) echo {shlex.quote(text)} ;;"


def script(specs=None):
    """The bash completion script for the commands `specs` describe
    (default every command, `CommandSpec.all`)."""
    if specs is None:
        return _installed_script()
    names = [s.name for s in specs]
    glob_opts, glob_seen = [], set()
    own_lines, takes_lines, glob_takes = [], [], []
    for spec in specs:
        own, positional = [], 0
        for o in spec.options:
            if o.positional:
                value = value_of(spec.name, o)
                if value["how"] != "none":
                    takes_lines.append(_case_line(shlex.quote(f"{spec.name} @{positional}"),
                                                  _takes("1", value)))
                positional += 1
                continue
            if o.is_global:
                for flag in o.flags:
                    if flag not in glob_seen:
                        glob_seen.add(flag)
                        if flag in offered(o):
                            glob_opts.append(flag)
                        count = value_count(o)
                        if count != "0":
                            glob_takes.append(_case_line(f"*{shlex.quote(' ' + flag)}",
                                                         _takes(count, value_of("*", o))))
                continue
            own.extend(offered(o))
            count = value_count(o)
            if count != "0":
                text = _takes(count, value_of(spec.name, o))
                for flag in o.flags:
                    takes_lines.append(_case_line(shlex.quote(f"{spec.name} {flag}"), text))
        if own:
            own_lines.append(_case_line(shlex.quote(spec.name), " ".join(own)))
    return TEMPLATE.format(
        commands=" ".join(names),
        global_options=" ".join(glob_opts),
        options="\n".join(own_lines),
        takes="\n".join(takes_lines + glob_takes),
        cache_seconds=CACHE_SECONDS,
    )


@functools.cache
def _installed_script():
    """`script` for this lux's commands, made once a process (reading
    every parser takes about a second)."""
    from lux_pipeline.cli._introspect import CommandSpec
    return script(CommandSpec.all())


# --- where the script is kept ----------------------------------------------------------


def home_script():
    """``~/.lux/lux.bash``: where `lux initialize` writes the script."""
    return Path.home() / ".lux" / "lux.bash"


def bash_completion_script():
    """Where the bash-completion package looks for lux's script, loading it
    on first use: ``$BASH_COMPLETION_USER_DIR/completions/lux``, else under
    ``$XDG_DATA_HOME``, else ``~/.local/share/bash-completion``."""
    base = os.environ.get("BASH_COMPLETION_USER_DIR")
    if not base:
        data = os.environ.get("XDG_DATA_HOME") or str(Path.home() / ".local" / "share")
        base = os.path.join(data, "bash-completion")
    return Path(base) / "completions" / "lux"


def shown(path):
    """`path` with the home directory as ``~``."""
    home = str(Path.home())
    text = str(path)
    return "~" + text[len(home):] if text == home or text.startswith(home + os.sep) else text


def stale_scripts():
    """The scripts in `home_script` and `bash_completion_script` that are
    not the one this lux makes (an older lux's), and the scripts found."""
    found = [p for p in (home_script(), bash_completion_script()) if p.is_file()]
    stale = []
    for path in found:
        try:
            if path.read_text() != script():
                stale.append(path)
        except (OSError, UnicodeDecodeError):
            stale.append(path)
    return stale, found


def write_home_script():
    """Write `home_script` when there is none: its path when written, None
    when one is there already (never replaced: ``lux completion >`` does
    that)."""
    path = home_script()
    if path.exists():
        return None
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    text = script()
    with Replacing(path) as fh:
        fh.write(text)
    return path


# the files bash reads as it starts, which a person sources the script from
STARTUP_FILES = (".bashrc", ".bash_profile", ".bash_login", ".profile")


def uses_bash():
    """Whether this user's shell is bash (or says nothing): the script is
    no use in zsh."""
    shell = os.environ.get("SHELL", "")
    return not shell or os.path.basename(shell) == "bash"


def startup_file():
    """The file to source the script from: ``~/.bash_profile`` on macOS
    (Terminal starts login shells, which do not read ~/.bashrc), else
    ``~/.bashrc``."""
    return Path.home() / (".bash_profile" if sys.platform == "darwin" else ".bashrc")


def sourced(path):
    """Whether a bash startup file already names script `path` (or its
    ``~`` form), or bash-completion's directory holds one."""
    if bash_completion_script().is_file():
        return True
    names = {str(path), shown(path), path.name}
    for fn in STARTUP_FILES:
        try:
            text = (Path.home() / fn).read_text()
        except (OSError, UnicodeDecodeError):
            continue
        if any(n in text for n in names):
            return True
    return False


# --- names from the configuration ----------------------------------------------------


def names(cfgs, kind):
    """The names of `kind` (`NAME_KINDS`) in configuration `cfgs`, sorted:
    only those a key may be (`config_store.KEY_RE`), since the shell script
    puts them on a command line. A record's key comes from its file's name,
    which nothing but `lux config` checks."""
    if kind == "sources":
        out = [*cfgs.internal, *cfgs.external, *cfgs.results]
    elif kind == "maps":
        out = list(cfgs.map_stores)
    elif kind == "artifacts":
        out = list(cfgs.artifacts)
    elif kind == "uploads":
        out = list(getattr(cfgs, "uploads", {}))
    elif kind == "records":
        out = [*cfgs.record_origins, *getattr(cfgs, "derived_artifacts", {})]
    else:
        raise ValueError(f"unknown kind of name {kind!r}: one of {', '.join(NAME_KINDS)}")
    return sorted({n for n in out if isinstance(n, str) and KEY_RE.match(n)})


class CommandHandler(BaseHandler):
    position = 14
    runnable = False

    # prints a script made from the parsers; --names reads the
    # configuration itself, uninstantiated, and says nothing when it cannot
    needs_configs = False
    uses_prefix = False

    def add_args(self, ap):
        ap.add_argument("--names", choices=NAME_KINDS,
                        help="Print these names from the configuration, one a line, as the "
                             "script asks for them")

    def process(self, args, rest):
        super().process(args, rest)
        if args.names:
            try:
                cfgs = self.read_configs()
            except Exception as e:      # no installation: nothing to offer
                logger.debug(f"no configuration to complete from: {e}")
                return []
            out = names(cfgs, args.names)
            if out:
                print("\n".join(out))
            return out
        text = script()
        print(text, end="")
        return text


TEMPLATE = r'''# bash completion for lux, generated by `lux completion` from the commands'
# parsers (lux_pipeline/cli/completion.py). Make it again after upgrading lux:
#   lux completion > ~/.local/share/bash-completion/completions/lux
# or put it anywhere and source it from ~/.bashrc. bash 3.2 or later.

_lux_commands='{commands}'
_lux_global_options='{global_options}'

# a command's own options
_lux_options() {{
    case "$1" in
{options}
    esac
}}

# how option $2 (or positional "@N") of command $1 takes values:
#   COUNT HOW COMMA [WORDS...]
# COUNT 0, a number, or ? (one, unless the next word is an option); HOW
# words, names:KIND, files, dirs, envs, commands or none; COMMA 1 for a
# comma separated list
_lux_takes() {{
    case "$1 $2" in
{takes}
        *) echo '0 none 0' ;;
    esac
}}

# names of KIND ($1) from the configuration the --env ($2) selects, in
# _lux_found: `lux completion --names KIND` reads the configuration, and the
# answer is kept in this shell for {cache_seconds} s (so never called in $(...))
_lux_names() {{
    local kind=$1 env=$2
    local key="$env|${{LUX_BASEPATH-}}|$PWD" vkey="_lux_cache_key_$kind"
    local vval="_lux_cache_val_$kind" vtime="_lux_cache_time_$kind"
    if [[ ${{!vkey-}} != "$key" ]] || (( SECONDS - ${{!vtime:-0}} > {cache_seconds} )); then
        local found
        if [[ -n $env ]]; then
            found=$(command lux --log ERROR --env "$env" completion --names "$kind" 2>/dev/null)
        else
            found=$(command lux --log ERROR completion --names "$kind" 2>/dev/null)
        fi
        printf -v "$vval" '%s' "$found"
        printf -v "$vkey" '%s' "$key"
        printf -v "$vtime" '%s' "$SECONDS"
    fi
    _lux_found=${{!vval}}
}}

# the names --env takes: ~/.lux/NAME.env (in a subshell: it globs, which
# _lux_value turns off)
_lux_envs() (
    local f
    set +f
    for f in "$HOME"/.lux/*.env; do
        [[ -e $f ]] || continue
        f=${{f##*/}}
        printf '%s\n' "${{f%.env}}"
    done
)

# COMPREPLY for a value: $1 a _lux_takes line, $2 the word so far, $3 the
# --env given, $4 what to put before each answer (an --option= readline
# will replace). Runs with globbing off (set -f), restored after: names come
# from the configuration's files, and none may be expanded or evaluated
_lux_value() {{
    local globbing=1 rc
    [[ $- == *f* ]] && globbing=0
    set -f
    _lux_value_noglob "$@"
    rc=$?
    (( globbing )) && set +f
    return $rc
}}

_lux_value_noglob() {{
    local cur=$2 env=$3 prefix=$4 how comma words head="" w
    set -- $1
    how=$2 comma=$3
    shift 3
    words="$*"
    if [[ $comma == 1 && $cur == *,* ]]; then
        head=${{cur%,*}},
        cur=${{cur##*,}}
    fi
    local IFS=$'\n'
    case $how in
        files)
            COMPREPLY=($(compgen -f -- "$cur"))
            compopt -o filenames 2>/dev/null
            return ;;
        dirs)
            COMPREPLY=($(compgen -d -- "$cur"))
            compopt -o filenames 2>/dev/null
            return ;;
        envs)
            for w in $(_lux_envs); do
                [[ $w == "$cur"* ]] && COMPREPLY+=("$w")
            done
            COMPREPLY+=($(compgen -f -- "$cur"))
            compopt -o filenames 2>/dev/null
            return ;;
        commands) words=$_lux_commands ;;
        names:*)
            _lux_names "${{how#names:}}" "$env"
            words="$_lux_found
$words" ;;
        words) ;;
        *) return 1 ;;
    esac
    IFS=$' \t\n'
    if [[ -n $head ]]; then
        # not an item the list already has
        local item keep=""
        for item in $words; do
            [[ ",$head" == *",$item,"* ]] || keep="$keep $item"
        done
        words=$keep
    fi
    # matched here, not by compgen -W, which would expand each word
    for w in $words; do
        [[ $w == "$cur"* ]] && COMPREPLY+=("$prefix$head$w")
    done
}}

_lux() {{
    COMPREPLY=()
    # the line up to the cursor, split at blanks: an --option=value stays one
    # word whatever COMP_WORDBREAKS says
    local line=${{COMP_LINE:0:COMP_POINT}}
    local -a w
    read -ra w <<< "$line"
    [[ -z $line || $line == *[[:space:]] ]] && w[${{#w[@]}}]=""
    local n=$(( ${{#w[@]}} - 1 ))
    local cur=${{w[n]}} cmd="" env="" npos=0 pending="" left=0 i=1 word count

    while (( i < n )); do
        word=${{w[i]}}
        i=$((i + 1))
        if (( left > 0 )); then
            [[ $pending == --env ]] && env=$word
            left=$((left - 1))
            continue
        fi
        if [[ $word == -?* ]]; then
            if [[ $word == --*=* ]]; then
                [[ ${{word%%=*}} == --env ]] && env=${{word#*=}}
                continue
            fi
            pending=$word
            count=$(_lux_takes "$cmd" "$word")
            count=${{count%% *}}
            if [[ $count == "?" ]]; then
                [[ $i -le $n && ${{w[i]}} != -* ]] && left=1
            else
                left=$count
            fi
        elif [[ -z $cmd ]]; then
            cmd=$word
        else
            npos=$((npos + 1))
        fi
    done
    [[ $env == "~/"* ]] && env=$HOME/${{env#"~/"}}

    if (( left > 0 )); then
        _lux_value "$(_lux_takes "$cmd" "$pending")" "$cur" "$env"
        return 0
    fi
    if [[ $cur == --*=* ]]; then
        local opt=${{cur%%=*}} prefix=""
        [[ $COMP_WORDBREAKS == *=* ]] || prefix="$opt="
        _lux_value "$(_lux_takes "$cmd" "$opt")" "${{cur#*=}}" "$env" "$prefix"
        return 0
    fi
    if [[ $cur == -* ]]; then
        COMPREPLY=($(compgen -W "$_lux_global_options $(_lux_options "$cmd")" -- "$cur"))
        return 0
    fi
    if [[ -z $cmd ]]; then
        COMPREPLY=($(compgen -W "$_lux_commands" -- "$cur"))
        return 0
    fi
    _lux_value "$(_lux_takes "$cmd" "@$npos")" "$cur" "$env" && return 0
    # nothing to put here: the options, when nothing is typed yet
    [[ -z $cur ]] && COMPREPLY=($(compgen -W "$(_lux_options "$cmd") $_lux_global_options" -- ""))
    return 0
}}

complete -F _lux lux
'''
