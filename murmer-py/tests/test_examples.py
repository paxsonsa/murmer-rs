"""Runs every script in examples/. The book's Python chapter includes them."""

import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES = Path(__file__).parent.parent / "examples"

# What each example prints last. A new example needs a line here.
LAST_LINE = {
    "counter.py": "6",
    "greeter.py": "hello grace, you are visitor 2",
    "worker_pool.py": "primes below 200000: 17984",
}


def run(name, *args):
    done = subprocess.run(
        [sys.executable, EXAMPLES / name, *args], capture_output=True, text=True, timeout=90
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.splitlines()


@pytest.mark.parametrize(
    "name", sorted(p.name for p in EXAMPLES.glob("*.py") if p.name != "cluster_counter.py")
)
def test_example(name):
    assert run(name)[-1] == LAST_LINE[name]


def test_cluster_counter():
    """Two callers join one after the other, and the count carries on."""
    server = subprocess.Popen(
        [sys.executable, EXAMPLES / "cluster_counter.py", "serve"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        seed = server.stdout.readline().removeprefix("seed: ").strip()
        first = run("cluster_counter.py", "call", seed)
        second = run("cluster_counter.py", "call", seed)
        assert first + second == [f"count: {n}" for n in range(1, 7)]
    finally:
        server.kill()
        server.communicate()
