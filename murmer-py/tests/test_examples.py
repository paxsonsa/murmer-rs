"""Runs every script in examples/. The book's Python chapter includes them."""

import subprocess
import sys
from pathlib import Path

import pytest

EXAMPLES = Path(__file__).parent.parent / "examples"

# What each example prints. A new example needs an entry here.
OUTPUT = {
    "counter.py": ["5", "6"],
    "group.py": ["resized 6 images", "resizer/0 did 3", "resizer/1 did 3"],
    "greeter.py": ["hello ada, you are visitor 1", "hello grace, you are visitor 2"],
    "restarting.py": [
        "answer 1 from big-model",
        "answer 2 from big-model",
        "lost that one: the process for 'model' exited with code 1",
        "answer 1 from big-model",
    ],
    "waiting.py": [
        "don't call yourself: still waiting after 1 second",
        "do: paid 30",
        "don't wait on each other: still waiting after 1 second",
        "do: reserved lamp",
    ],
    "watching.py": ["worker/1 is gone, starting another one", "worker/2 says hi"],
    "worker_pool.py": ["primes below 200000: 17984"],
}
# These need another program running, so they have a test of their own.
IN_PAIRS = {"client.py", "cluster_counter.py", "call_rust.py", "embedder.py"}


def run(name, *args):
    done = subprocess.run(
        [sys.executable, EXAMPLES / name, *args], capture_output=True, text=True, timeout=90
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.splitlines()


@pytest.mark.parametrize(
    "name", sorted({p.name for p in EXAMPLES.glob("*.py")} - IN_PAIRS)
)
def test_example(name):
    assert run(name) == OUTPUT[name]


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


def test_client():
    server = subprocess.Popen(
        [sys.executable, EXAMPLES / "client.py", "serve"], stdout=subprocess.PIPE, text=True
    )
    try:
        address = server.stdout.readline().removeprefix("address: ").strip()
        assert run("client.py", "greet", address, "ada") == ["hello ada"]
    finally:
        server.kill()
        server.communicate()


def test_call_rust():
    server = subprocess.Popen(
        ["cargo", "run", "--locked", "--quiet", "--example", "inventory"],
        cwd=EXAMPLES.parent,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        seed = server.stdout.readline().removeprefix("seed: ").strip()
        assert run("call_rust.py", seed) == [
            "mugs: 3",
            "mugs: 2",
            "couldn't take 5: only 2 left",
        ]
    finally:
        server.kill()
        server.communicate()


def test_call_python():
    server = subprocess.Popen(
        [sys.executable, EXAMPLES / "embedder.py"], stdout=subprocess.PIPE, text=True
    )
    try:
        seed = server.stdout.readline().removeprefix("seed: ").strip()
        done = subprocess.run(
            ["cargo", "run", "--locked", "--quiet", "--example", "call_python", seed],
            cwd=EXAMPLES.parent,
            stdout=subprocess.PIPE,
            text=True,
            timeout=600,
        )
        assert done.stdout.splitlines() == [
            "vector: [0.0, 1.0, 0.0, 2.0, 0.0]",
            "couldn't embed that: remote error: ValueError: nothing to embed",
        ]
    finally:
        server.kill()
        server.communicate()
