"""A program can exit while calls are still running, without crashing."""

import subprocess
import sys

import pytest

SETUP = """
import asyncio, time, murmer

class A(murmer.Actor):
    @murmer.handler
    async def hang(self):
        await asyncio.sleep(3600)

    @murmer.handler
    def quick(self):
        return 1

    @murmer.handler
    def slow(self):
        time.sleep(0.05)

async def main():
    actors = [murmer.System.local().start("a", A()) for _ in range(8)]
    calls = [asyncio.create_task(CALL) for a in actors for _ in range(20)]
    await asyncio.sleep(0.02)

"""


def run(code):
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=30)


@pytest.mark.parametrize(
    "call",
    [
        "a.hang()",  # cancelled on the way out
        "a.slow()",  # still running on worker threads
        "asyncio.wait_for(a.hang() if _ == 0 else a.quick(), 60)",  # queued behind a stuck call
    ],
)
def test_exit_with_calls_running(call):
    # Before the fix, most runs of these crashed on Python 3.14.
    for _ in range(5):
        done = run(SETUP.replace("CALL", call) + "asyncio.run(main())")
        # asyncio may warn about the handlers it cut off, so stderr can have text.
        assert done.returncode == 0, done.stderr


def test_exit_without_closing_a_client():
    for _ in range(5):
        done = run("""
import asyncio, murmer

class A(murmer.Actor):
    @murmer.handler
    async def hang(self):
        await asyncio.sleep(3600)

async def main():
    system = await murmer.System.clustered(cookie="exit", ephemeral_key=True)
    system.start("a", A(), visibility="public")
    client = await murmer.Client.connect(system.seed_addr, cookie="exit")
    waiting = [client.wait_closed(), client.lookup("a").hang(), client.wait_for("missing")]
    tasks = [asyncio.create_task(w) for w in waiting]
    await asyncio.sleep(0.05)
    print("done")

asyncio.run(main())
""")
        assert (done.returncode, done.stdout) == (0, "done\n"), done.stderr


def test_exit_waits_for_a_running_handler():
    done = run("""
import asyncio, threading, time, murmer

started = threading.Event()

class A(murmer.Actor):
    @murmer.handler
    def slow(self):
        started.set()
        time.sleep(0.3)
        print("finished")

async def main():
    call = asyncio.create_task(murmer.System.local().start("a", A()).slow())
    while not started.is_set():
        await asyncio.sleep(0.01)

asyncio.run(main())
""")
    assert (done.returncode, done.stdout, done.stderr) == (0, "finished\n", "")
