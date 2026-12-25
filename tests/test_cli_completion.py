"""`lux completion`: the bash completion script made from the parsers, run
in a real bash (macOS's 3.2 where it is the one there) with a stand-in
`lux` on the PATH for the names the configuration gives."""

import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.cli import _entry as entry, completion
from lux_pipeline.cli._introspect import CommandSpec
from lux_pipeline.cli.build import PHASES
from lux_pipeline.cli.help import list_commands

from webui_fixtures import MAPS, make_configs, use_installation  # noqa: E402

BASH = "/bin/bash" if os.path.exists("/bin/bash") else shutil.which("bash")
needs_bash = pytest.mark.skipif(not BASH, reason="no bash")

# what the stand-in lux prints for --names, whatever the kind
NAMES = ["aat", "lcnaf", "lcsh", "ycba", "yuag"]


@pytest.fixture(scope="module")
def script(tmp_path_factory):
    path = tmp_path_factory.mktemp("completion") / "lux.bash"
    path.write_text(completion.script())
    return path


@pytest.fixture
def complete(script, tmp_path):
    """``complete(line) -> (answers, lux calls)``: the script's answers to
    Tab at the end of `line`, and the command lines the stand-in lux saw."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    calls = tmp_path / "calls"
    fake = bin_dir / "lux"
    fake.write_text("#!/bin/sh\necho \"$@\" >> \"$LUX_CALLS\"\nprintf '%s\\n' "
                    + " ".join(NAMES) + "\n")
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    work = tmp_path / "work"
    work.mkdir()
    (work / "dumps").mkdir()
    (work / "dump.jsonl").write_text("")

    def run(line):
        driver = ('source "$1"; COMP_LINE=$2; COMP_POINT=${#2}; _lux; '
                  'printf "%s\\n" "${COMPREPLY[@]}"')
        env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(tmp_path), "LUX_CALLS": str(calls),
               "COMP_WORDBREAKS": " \t\n\"'><=;|&(:"}
        out = subprocess.run([BASH, "-c", driver, "bash", str(script), line], cwd=work, env=env,
                             capture_output=True, text=True, check=True)
        answers = [a for a in out.stdout.split("\n") if a]
        seen = calls.read_text().splitlines() if calls.exists() else []
        return answers, seen
    return run


# --- the script ----------------------------------------------------------------------


@needs_bash
def test_the_script_is_bash(script):
    subprocess.run([BASH, "-n", str(script)], check=True)


def test_every_table_entry_names_an_option_that_exists():
    specs = {s.name: s for s in CommandSpec.all()}
    dests = {d for s in specs.values() for d in (o.dest for o in s.options)}
    for command, dest in completion.VALUES:
        if command == "*":
            assert dest in dests, dest
        else:
            assert dest in {o.dest for o in specs[command].options}, (command, dest)


def test_aliases_still_take_values_but_are_not_offered(script):
    text = script.read_text()
    assert "--max_records" not in text.split("_lux_global_options=")[1].split("\n")[0]
    assert "*' --sources') echo '1 names:sources 1 all internal external results'" in text


@needs_bash
def test_commands(complete):
    answers, calls = complete("lux ")
    assert answers == [n for n, _ in list_commands()]
    assert complete("lux re")[0] == ["reconcile", "refetch", "refgraph", "restore"]
    assert calls == []


@needs_bash
def test_options_global_and_the_commands_own(complete):
    assert "--source" in complete("lux --")[0] and "--recid" not in complete("lux --")[0]
    answers = complete("lux reconcile --")[0]
    assert {"--source", "--recid", "--no-refs", "--max-workers"} <= set(answers)
    assert "--max_workers" not in answers
    assert complete("lux merge --only")[0] == ["--only-refs"]


@needs_bash
def test_choices(complete):
    assert complete("lux --log ")[0] == list(completion.LOG_LEVELS)
    assert complete("lux export --format t")[0] == ["tabjson"]
    assert complete("lux build --from ")[0] == list(PHASES)
    assert complete("lux config s")[0] == ["show", "set"]
    assert complete("lux help wa")[0] == ["watch"]


@needs_bash
def test_names_from_the_configuration_once_with_the_env(complete):
    answers, calls = complete("lux reconcile --source ")
    assert answers == NAMES + list(completion.SOURCE_GROUPS)
    assert calls == ["--log ERROR completion --names sources"]
    _, calls = complete("lux --env dev counts --map ")
    assert calls[-1] == "--log ERROR --env dev completion --names maps"
    _, calls = complete("lux artifact --env=~/x.env --type ")
    assert calls[-1].endswith("x.env completion --names artifacts") and "~" not in calls[-1]


@needs_bash
def test_names_are_asked_once_a_shell(script, tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "lux").write_text("#!/bin/sh\necho \"$@\" >> \"$LUX_CALLS\"\necho aat\n")
    (bin_dir / "lux").chmod(0o755)
    calls = tmp_path / "calls"
    driver = ('source "$1"; for i in 1 2 3; do COMP_LINE="lux --source a"; COMP_POINT=14; _lux; '
              'done; echo "${COMPREPLY[@]}"')
    out = subprocess.run([BASH, "-c", driver, "bash", str(script)], check=True, text=True,
                         capture_output=True,
                         env={"PATH": f"{bin_dir}:/usr/bin:/bin", "LUX_CALLS": str(calls),
                              "HOME": str(tmp_path)})
    assert out.stdout.split() == ["aat", "all"]
    assert len(calls.read_text().splitlines()) == 1


@needs_bash
def test_comma_lists_complete_the_last_item_and_leave_out_the_ones_given(complete):
    assert complete("lux reconcile --source aat,lc")[0] == ["aat,lcnaf", "aat,lcsh"]
    answers = complete("lux build --skip clear,")[0]
    assert answers == [f"clear,{p}" for p in PHASES if p != "clear"]
    assert complete("lux counts --cache datacache,")[0] == ["datacache,recordcache", "datacache,all"]


@needs_bash
def test_option_equals_value(complete):
    # '=' breaks words: readline replaces only what follows it
    assert complete("lux --source=yu")[0] == ["yuag"]
    assert complete("lux --log=E")[0] == ["ERROR"]


@needs_bash
def test_values_skip_over_option_values_to_find_the_command(complete):
    assert complete("lux --max-workers 4 --log INFO export --format ")[0] == ["jsonl", "tabjson",
                                                                             "lmdb"]
    # --compare takes two directories, then options again
    assert complete("lux timing-report --compare dumps du")[0] == ["dumps"]
    assert "--phase" in complete("lux timing-report --compare dumps dumps --")[0]


@needs_bash
def test_paths(complete):
    assert sorted(complete("lux load --file du")[0]) == ["dump.jsonl", "dumps"]
    assert complete("lux watch du")[0] == ["dumps"]
    assert complete("lux --prefix d")[0] == ["dumps"]


@needs_bash
def test_free_text_completes_nothing_and_a_bare_word_lists_the_options(complete):
    assert complete("lux reconcile --recid ")[0] == []
    answers = complete("lux show ")[0]
    assert "--sample" in answers and "--source" in answers


@needs_bash
def test_env_names_from_the_home_lux_directory(complete, tmp_path):
    (tmp_path / ".lux").mkdir()
    (tmp_path / ".lux" / "dev.env").write_text("")
    (tmp_path / ".lux" / "default.env").write_text("")
    answers = complete("lux --env de")[0]
    assert answers[:2] == ["default", "dev"]


@needs_bash
def test_names_and_env_files_are_never_expanded(script, tmp_path):
    """A name from the configuration (a file's name) is offered as it is:
    neither evaluated (``$(...)``) nor globbed, here or in an --env name.
    `names()` already drops such names; the script must not depend on it."""
    bin_dir, work, home = tmp_path / "bin", tmp_path / "work", tmp_path / "home"
    for d in (bin_dir, work, home / ".lux"):
        d.mkdir(parents=True)
    (work / "dump.jsonl").write_text("")
    (home / ".lux" / "$(>ENVMARK).env").write_text("")
    fake = bin_dir / "lux"
    fake.write_text("#!/bin/sh\nprintf '%s\\n' aat '$(>MARKER)' '*'\n")
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    driver = ('source "$1"; COMP_LINE=$2; COMP_POINT=${#2}; _lux; '
              'printf "%s\\n" "${COMPREPLY[@]}"; [[ $- == *f* ]] && echo GLOBBING-LEFT-OFF; true')
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "HOME": str(home),
           "COMP_WORDBREAKS": " \t\n\"'><=;|&(:"}

    def run(line):
        out = subprocess.run([BASH, "-c", driver, "bash", str(script), line], cwd=work, env=env,
                             capture_output=True, text=True, check=True)
        return [a for a in out.stdout.split("\n") if a]

    answers = run("lux reconcile --source ")
    assert "aat" in answers and "$(>MARKER)" in answers and "*" in answers
    assert "dump.jsonl" not in answers and "GLOBBING-LEFT-OFF" not in answers
    assert "$(>ENVMARK)" in run("lux --env ")
    assert not (work / "MARKER").exists() and not (work / "ENVMARK").exists()


# --- the names ------------------------------------------------------------------------


def test_names_of_each_kind(tmp_path):
    cfgs = make_configs(tmp_path)
    sources = completion.names(cfgs, "sources")
    assert "aat" in sources and "ycba" in sources and sources == sorted(sources)
    assert set(MAPS) <= set(completion.names(cfgs, "maps"))
    assert {"base", "aat"} <= set(completion.names(cfgs, "records"))
    cfgs.artifacts["languages"] = {"type": "artifact"}
    assert "languages" in completion.names(cfgs, "artifacts")
    with pytest.raises(ValueError):
        completion.names(cfgs, "nothing")


def test_names_a_key_cannot_have_are_left_out(tmp_path):
    cfgs = make_configs(tmp_path)
    for odd in ("$(touch x)", "a b", "*", "-x", ""):
        cfgs.artifacts[odd] = {"type": "artifact"}
    cfgs.artifacts["fine_name-1.0"] = {"type": "artifact"}
    got = completion.names(cfgs, "artifacts")
    assert "fine_name-1.0" in got
    assert not {"$(touch x)", "a b", "*", "-x", ""} & set(got)


def test_lux_completion_names_reads_the_configuration(monkeypatch, tmp_path, capsys):
    use_installation(monkeypatch, tmp_path)
    assert entry.run(["completion", "--names", "sources"]) == 0
    assert "ycba" in capsys.readouterr().out.split()


def test_lux_completion_names_without_an_installation_says_nothing(monkeypatch, capsys):
    from lux_pipeline import runtime

    def boom(*a, **kw):
        raise RuntimeError("LUX_BASEPATH is not set")
    monkeypatch.setattr(runtime, "get_configs", boom)
    assert entry.run(["completion", "--names", "maps"]) == 0
    assert capsys.readouterr().out == ""


def test_lux_completion_prints_the_script(capsys):
    assert entry.run(["completion"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("# bash completion for lux") and "complete -F _lux lux" in out


# --- where the script is kept, and whether it is current ------------------------------


@pytest.fixture
def home(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    for var in ("XDG_DATA_HOME", "BASH_COMPLETION_USER_DIR"):
        monkeypatch.delenv(var, raising=False)
    return home


def test_write_home_script_writes_once(home):
    path = completion.write_home_script()
    assert path == home / ".lux" / "lux.bash" and path.read_text() == completion.script()
    assert (home / ".lux").stat().st_mode & 0o777 == 0o700
    path.write_text("# mine\n")
    assert completion.write_home_script() is None and path.read_text() == "# mine\n"


def test_bash_completion_directory(home, monkeypatch):
    assert completion.bash_completion_script() == (
        home / ".local" / "share" / "bash-completion" / "completions" / "lux")
    monkeypatch.setenv("XDG_DATA_HOME", "/data")
    assert str(completion.bash_completion_script()) == "/data/bash-completion/completions/lux"
    monkeypatch.setenv("BASH_COMPLETION_USER_DIR", "/bc")
    assert str(completion.bash_completion_script()) == "/bc/completions/lux"


def test_shown_and_uses_bash(home, monkeypatch):
    assert completion.shown(home / ".lux" / "lux.bash") == "~/.lux/lux.bash"
    assert completion.shown(Path("/elsewhere/lux.bash")) == "/elsewhere/lux.bash"
    monkeypatch.setenv("SHELL", "/usr/local/bin/bash")
    assert completion.uses_bash()
    monkeypatch.setenv("SHELL", "/bin/zsh")
    assert not completion.uses_bash()
    monkeypatch.delenv("SHELL")
    assert completion.uses_bash()


def check():
    from lux_pipeline.cli.testinstall import Advice, CommandHandler
    try:
        return "OK", CommandHandler(None).check_completion()
    except Advice as e:
        return "WARN", str(e)


def test_testinstall_check_none_current_and_stale(home):
    assert check() == ("OK", "none (lux completion > ~/.lux/lux.bash makes one)")
    completion.write_home_script()
    assert check() == ("OK", "~/.lux/lux.bash current")
    bc = completion.bash_completion_script()
    bc.parent.mkdir(parents=True)
    bc.write_text("# an older lux's\n")
    state, detail = check()
    assert state == "WARN"
    assert detail.startswith("~/.local/share/bash-completion/completions/lux out of date")
    assert "lux completion > ~/.local/share/bash-completion/completions/lux makes it again" in detail
    assert "~/.lux/lux.bash" not in detail
