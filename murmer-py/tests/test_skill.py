"""Runs the Python examples in the agent skill. `cargo test --doc` checks the Rust ones."""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

SKILL = Path(__file__).parents[2] / "skills" / "murmer" / "SKILL.md"
EXAMPLES = re.findall(r"^```python\n(.*?)^```", SKILL.read_text(encoding="utf-8"), re.M | re.S)


def test_skill_has_examples():
    assert len(EXAMPLES) == 3


@pytest.mark.parametrize("code", EXAMPLES, ids=range(len(EXAMPLES)))
def test_skill_example(code, tmp_path):
    script = tmp_path / "example.py"
    script.write_text(code, encoding="utf-8")
    done = subprocess.run(
        [sys.executable, script],
        cwd=tmp_path,
        env={**os.environ, "MURMER_COOKIE": "skill-test"},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert (done.returncode, done.stderr) == (0, "")
