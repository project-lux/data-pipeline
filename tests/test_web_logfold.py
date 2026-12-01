"""The run page's line folding (web/static/logfold.js): a line the same as
the one above it is counted there, across workers. Run with node; skipped
where node is not installed."""

import json
import shutil
import subprocess
from pathlib import Path

import pytest

LOGFOLD = Path(__file__).parent.parent / "lux_pipeline" / "web" / "static" / "logfold.js"
NODE = shutil.which("node")

pytestmark = pytest.mark.skipif(NODE is None, reason="node is not installed")


def run(expr):
    script = (f"import * as f from {json.dumps(LOGFOLD.as_uri())};\n"
              f"console.log(JSON.stringify({expr}));")
    out = subprocess.run([NODE, "--input-type=module", "-e", script],
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


def test_worker_label_orders_numbers_and_puts_the_driver_last():
    assert run('[f.workerLabel(["3"]), f.workerLabel(["driver"]), f.workerLabel(["23", "9", "10"]),'
               ' f.workerLabel(["driver", "2", "1"])]') == ["w3", "driver", "w9,w10,w23", "w1,w2,driver"]


def test_worker_label_counts_past_four():
    assert run('[f.workerLabel(["0", "1", "2", "3"]), f.workerLabel(["0", "1", "2", "3", "4", "5", "driver"])]'
               ) == ["w0,w1,w2,w3", "w0,w1,w2 +4"]


def test_the_key_ignores_worker_and_time_but_not_step_level_or_continuation():
    keys = run('[f.lineKey(undefined, "ERROR", false, "boom"), f.lineKey("", "ERROR", false, "boom"),'
               ' f.lineKey("merge", "ERROR", false, "boom"), f.lineKey("", "WARNING", false, "boom"),'
               ' f.lineKey("", "ERROR", true, "boom")]')
    assert keys[0] == keys[1]
    assert len(set(keys[1:])) == 4


def test_join_workers_keeps_the_first_seen_order():
    assert run('f.joinWorkers(["23", "9"], ["9", "10", "23"])') == ["23", "9", "10"]
