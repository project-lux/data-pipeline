"""What ``lux artifact`` shows an operator: each stale artifact's step (what
mends it: `Artifact.stale_step`, `cannot_make_steps`, the status rows'
``do`` and ``blocked``), the listing as a tree of stores and what they are
made from (`cli/_artifact_listing.Listing`, plain and Rich), and the summary
after making (`Summary`). On the W00 installation with the generators
of tests/artifact_fixtures.py; no database."""

import io
import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli._artifact_listing import BLOCKED, Listing, Result, Row, Summary
from webui_fixtures import make_configs, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")
PAIRS = "lux_pipeline.artifacts.stores.pairs.Pairs"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


def record(name="lines", files=None, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": list(files or [f"{name}.txt"]), "rows": 3, **extra}


def install(tmp_path, *records):
    root = make_installation(tmp_path)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return root


def store(name, members):
    return record(name, [f"{name}.lmdb"], generatorClass=PAIRS, artifacts=members)


# --- the step that mends each ---------------------------------------------------------------


def test_stale_step_says_what_mends_it(tmp_path):
    install(tmp_path, record(), record("loaded", sources=["aat"]))
    cache = make_configs(tmp_path).artifacts_cache
    assert cache.artifact("lines").stale_step() == \
        ("error", "never made", "lux artifact --type lines")
    assert cache.artifact("lines").stale() == ("error", "never made")
    # never made comes first; what stops making it is the source's step
    assert cache.artifact("loaded").stale_step() == \
        ("error", "never made", "lux artifact --type loaded")
    assert cache.source_step("aat", "loaded") == "lux load --source aat"
    assert cache.artifact("loaded").cannot_make_steps() == [("source aat's datacache is empty",
                                                  "lux load --source aat")]
    # the text forms keep the step, as they always said it
    assert cache.artifact("loaded").cannot_make() == \
        ["source aat's datacache is empty: lux load --source aat"]
    cache.artifact("lines").make()
    assert cache.artifact("lines").stale_step() is None


def test_status_rows_say_the_step_and_what_blocks_a_store(tmp_path):
    install(tmp_path, record(sources=["aat"]), store("pairs", ["lines"]))
    rows = {r["name"]: r for r in make_configs(tmp_path).artifacts_cache.status()}
    # `do` is making it again; `blocked` what has to happen first
    assert rows["lines"]["do"] == "lux artifact --type lines"
    assert rows["lines"]["blocked"] == [{"why": "source aat's datacache is empty",
                                         "do": "lux load --source aat", "via": None}]
    # the store's reason comes from its member: said once, under the member
    assert rows["pairs"]["blocked"] == [{"why": "member lines: source aat's datacache is empty",
                                         "do": "lux load --source aat", "via": "lines"}]
    assert Row(rows["pairs"]).steps == [("waits for lines, which needs a step first", None)]
    assert Row(rows["lines"]).steps == [("source aat's datacache is empty",
                                         "lux load --source aat")]


def test_making_it_again_is_not_said_twice():
    row = {"name": "a", "level": "warning", "do": "lux artifact --type a"}
    assert Row(row).only_remake and Row(row).steps == []
    assert Row({**row, "do": "lux artifact --type a, once its generator can run"}).only_remake
    # another artifact's name starting with this one's is not this one
    assert not Row({**row, "do": "lux artifact --type ab"}).only_remake
    assert Row({**row, "do": "mend them, then lux artifact --type a"}).steps == \
        [(None, "mend them, then lux artifact --type a")]


# --- the listing ------------------------------------------------------------------------------


def test_the_listing_is_a_tree_of_stores_and_what_they_are_made_from(tmp_path):
    install(tmp_path, record(sources=["aat"]), record("other"), record("alone"),
            store("pairs", ["lines", "other"]),
            record("reader", generatorClass="artifact_fixtures.Reader", inputs=["other"]))
    cache = make_configs(tmp_path).artifacts_cache
    cache.artifact("other").make()
    cache.artifact("alone").make()
    lines = Listing(cache.status()).lines()
    text = "\n".join(lines)
    assert lines[0] == "✗ 2 need a step first   ↻ 1 to make again   ✓ 2 current"
    stores = lines.index("Stores, and what they are made from")
    rest = lines.index("Made from nothing else here")
    tree = lines[stores + 2:rest - 1]
    expected = ["✗ pairs ", "│   waits for lines, which needs a step first",
                "├── ✗ lines ", "│       source aat's datacache is empty",
                "│       → lux load --source aat", "└── ✓ other ", "↻ reader ",
                "└── ✓ other (input) "]
    assert len(tree) == len(expected)
    for line, start in zip(tree, expected):
        assert line.startswith(start), (line, start)
    assert tree[-1].endswith("(above)")
    assert lines[rest + 2].startswith("✓ alone")
    assert "↻ 1: lux artifact --stale makes them again" in text
    assert "✗ 2: do the step under each first" in text


def test_lux_artifact_lists_the_tree(tmp_path, monkeypatch, capsys):
    use_installation(monkeypatch, install(tmp_path, record(sources=["aat"]),
                                          store("pairs", ["lines"])))
    assert entry.run(["artifact", "--no-ui"]) == 0
    out = capsys.readouterr().out
    assert "├──" not in out and "└── ✗ lines" in out and "→ lux load --source aat" in out


def test_the_rich_view_draws_the_same(tmp_path):
    from lux_pipeline.cli._artifact_view import render_status, render_summary
    from lux_pipeline.cli._view import make_console
    install(tmp_path, record(sources=["aat"]), store("pairs", ["lines"]), record("other"))
    rows = make_configs(tmp_path).artifacts_cache.status()
    out = io.StringIO()
    console = make_console(out)
    console.width = 140
    render_status(console, Listing(rows))
    render_summary(console, Summary([Result.failed("other", "RuntimeError: no", "fix it")], rows))
    text = out.getvalue()
    for said in ("✗ pairs", "└── ✗ lines", "→ lux load --source aat", "↻ other",
                 "waits for lines", "0 made   1 failed   0 left as they were", "→ fix it",
                 "Still an error: lines, other, pairs"):
        assert said in text, said



def test_a_step_first_is_red_only_for_an_error(tmp_path):
    """✗ says a step is needed first, not how bad it is: a warning's (a
    stand-in waiting for a load) is yellow, an error's red, and so are the
    count and the footer line."""
    from rich.console import Console
    from lux_pipeline.cli._artifact_view import (BLOCKED_WARNING, MARK_STYLE, blocked_style,
                                                 mark_style, render_status)
    assert mark_style(BLOCKED, "warning") == BLOCKED_WARNING
    assert mark_style(BLOCKED, "error") == MARK_STYLE[BLOCKED] == "bold red"
    install(tmp_path, record(sources=["aat"]))
    rows = make_configs(tmp_path).artifacts_cache.status()
    (row,) = rows
    assert row["blocked"] and row["level"] == "error"
    assert blocked_style(Listing(rows)) == "bold red"
    warned = [{**row, "level": "warning"}]
    assert blocked_style(Listing(warned)) == BLOCKED_WARNING
    assert Result.left(warned[0]).level == "warning"

    def drawn(rows):
        out = io.StringIO()
        render_status(Console(file=out, force_terminal=True, color_system="standard",
                              width=140, highlight=False), Listing(rows))
        return out.getvalue()

    red, yellow = "\x1b[1;31m", "\x1b[1;33m"
    assert f"{red}✗" in drawn(rows) and f"{yellow}✗" not in drawn(rows)
    assert f"{yellow}✗" in drawn(warned) and f"{red}✗" not in drawn(warned)

# --- after making -----------------------------------------------------------------------------


def test_stale_ends_with_what_was_made_failed_and_left(tmp_path, monkeypatch, capsys):
    use_installation(monkeypatch, install(
        tmp_path, record(sources=["aat"]), store("pairs", ["lines", "fine"]),
        record("fine"), record("broken", fail=True)))
    assert entry.run(["artifact", "--no-ui", "--stale"]) == 1
    captured = capsys.readouterr()
    out = captured.out          # with --no-ui the log is here too
    assert "1 made   1 failed   2 left as they were" in out
    made, failed = out.index("✓ fine"), out.index("✗ broken")
    left = out.index("✗ lines")
    assert made < failed < left              # made, then failed, then left
    assert "RuntimeError: the generator failed" in out
    assert "left as it is, error: never made" in out
    assert "→ lux load --source aat" in out
    assert "Still an error: broken, lines, pairs" in out
    # the store --stale left is not made again for its member being made,
    # so it is named once among those not made
    assert "artifact pairs left as it is" in out and "making artifact pairs" not in out
    assert "not made: lines, pairs, broken\n" in captured.err


def test_a_shrink_says_force_replaces_it(tmp_path, monkeypatch, capsys):
    root = install(tmp_path, record(rows=10))
    use_installation(monkeypatch, root)
    assert entry.run(["artifact", "--no-ui", "--type", "lines"]) == 0
    (root / "config_cache" / "lines.json").write_text(json.dumps(record(rows=2)))
    runtime.reset_configs()         # read the record again
    capsys.readouterr()
    assert entry.run(["artifact", "--no-ui", "--type", "lines"]) == 1
    out = capsys.readouterr().out
    assert "ShrinkError" in out
    assert "→ check why it shrank; if that is right: lux artifact --type lines --force" in out


def test_growth_says_force_replaces_it(tmp_path, monkeypatch, capsys):
    root = install(tmp_path, record(rows=10, maxGrowth=0.5))
    use_installation(monkeypatch, root)
    assert entry.run(["artifact", "--no-ui", "--type", "lines"]) == 0
    (root / "config_cache" / "lines.json").write_text(json.dumps(record(rows=16, maxGrowth=0.5)))
    runtime.reset_configs()         # read the record again
    capsys.readouterr()
    assert entry.run(["artifact", "--no-ui", "--type", "lines"]) == 1
    out = capsys.readouterr().out
    assert "GrowthError" in out
    assert "→ check why it grew; if that is right: lux artifact --type lines --force" in out
