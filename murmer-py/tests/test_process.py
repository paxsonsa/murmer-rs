"""Actors that run in their own process."""

import asyncio
import atexit
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import murmer
from murmer import _process


class Worker(murmer.Actor):
    def __init__(self, base=0, *, step=1):
        self.count = base
        self.step = step

    @murmer.handler
    def increment(self):
        self.count += self.step
        return self.count

    @murmer.handler
    async def slow_increment(self, delay):
        await asyncio.sleep(delay)
        return self.increment()

    @murmer.handler
    def pid(self):
        assert threading.current_thread() is threading.main_thread()
        return os.getpid()

    @murmer.handler
    def sleep(self, seconds):
        time.sleep(seconds)
        return "done"

    @murmer.handler
    def boom(self):
        raise ValueError("nope")

    @murmer.handler
    async def cancelled(self):
        raise asyncio.CancelledError

    @murmer.handler
    def die(self, code, delay=0):
        time.sleep(delay)
        os._exit(code)

    @murmer.handler
    def echo(self, value):
        return value

    @murmer.handler
    def facts(self):
        system = self.ctx.system
        return [self.ctx.label, self.ctx.node_id, system.is_clustered, system.seed_addr]

    @murmer.handler
    def knows(self, label):
        return self.ctx.system.lookup(label) is not None

    @murmer.handler
    async def ask(self, label, method, *args):
        return await (await self.ctx.system.wait_for(label)).ask(method, *args)

    @murmer.handler
    async def error_from(self, label, method, *args):
        endpoint = self.ctx.system.lookup(label)
        self.ctx.system.stop("doomed")
        for _ in range(500):
            try:
                await endpoint.ask(method, *args)
            except murmer.MurmerError as exc:
                return [type(exc).__name__, str(exc)]
            await asyncio.sleep(0.01)

    @murmer.handler
    async def give_up_on(self, label, seconds):
        endpoint = self.ctx.system.lookup(label)
        try:
            await asyncio.wait_for(endpoint.slow_increment(seconds), seconds / 4)
        except asyncio.TimeoutError:
            await asyncio.sleep(seconds)  # the late answer arrives now
            return await endpoint.increment()

    @murmer.handler
    async def start_another(self):
        await self.ctx.system.start_process("another", Worker)

    @murmer.handler
    def quit(self, path):
        atexit.register(Path(path).write_text, "clean exit")
        self.ctx.stop()
        return "bye"


class Broken(murmer.Actor):
    def __init__(self, how):
        if how == "raise":
            raise ValueError("bad config")
        os._exit(3)


async def gone(system, label):
    for _ in range(500):
        if system.lookup(label) is None:
            return True
        await asyncio.sleep(0.01)
    return False


async def test_actor_runs_in_another_process_and_keeps_its_state():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, 10, step=5)
        assert await worker.pid() != os.getpid()
        assert await worker.increment() == 15
        assert await worker.slow_increment(0.01) == 20
        assert await system.lookup("worker").increment() == 25


async def test_errors_come_back_and_the_actor_survives():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        with pytest.raises(murmer.HandlerError) as err:
            await worker.boom()
        assert (err.value.type_name, err.value.message) == ("ValueError", "nope")
        assert "boom" in err.value.traceback
        with pytest.raises(murmer.HandlerError, match="CancelledError"):
            await worker.cancelled()
        with pytest.raises(murmer.UnknownHandler):
            await worker.missing()
        assert await worker.increment() == 1


async def test_big_messages():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        other = await system.start_process("other", Worker)
        big = "x" * 5_000_000
        assert await worker.echo(big) == big
        assert await other.ask("ask", "worker", "echo", big) == big


async def test_calls_run_one_at_a_time_and_in_parallel_across_actors():
    async with murmer.System.local() as system:
        a, b = await asyncio.gather(
            system.start_process("a", Worker), system.start_process("b", Worker)
        )
        start = time.monotonic()
        await asyncio.gather(a.sleep(1), b.sleep(1))
        assert time.monotonic() - start < 1.9
        start = time.monotonic()
        await asyncio.gather(a.sleep(0.1), a.sleep(0.1), a.sleep(0.1))
        assert time.monotonic() - start > 0.25  # Windows clocks can be 16 ms off


async def test_context():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        assert await worker.facts() == ["worker", system.node_id, False, None]
        assert await worker.knows("worker") is True
        assert await worker.knows("missing") is False


async def test_calling_other_actors():
    async with murmer.System.local() as system:
        system.start("here", Worker(100))
        a = await system.start_process("a", Worker)
        await system.start_process("b", Worker, 200)
        assert await a.ask("ask", "here", "increment") == 101
        assert await a.ask("ask", "b", "increment") == 201
        assert (await a.error_from("b", "boom"))[0] == "HandlerError"
        assert await a.give_up_on("here", 0.2) == 103

        system.start("doomed", Worker())
        assert (await a.error_from("doomed", "increment"))[0] == "ActorUnavailable"
        assert system.lookup("doomed") is None


async def test_only_the_main_process_starts_actors():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        with pytest.raises(murmer.HandlerError, match="can't start other actors"):
            await worker.start_another()


async def test_failed_starts_leave_nothing_behind():
    async with murmer.System.local() as system:
        with pytest.raises(murmer.HandlerError) as err:
            await system.start_process("worker", Broken, "raise")
        assert (err.value.type_name, err.value.message) == ("ValueError", "bad config")
        assert "__init__" in err.value.traceback

        with pytest.raises(murmer.MurmerError, match="exited with code 3 before the actor"):
            await system.start_process("worker", Broken, "exit")

        with pytest.raises(TypeError, match="pass the class Worker"):
            await system.start_process("worker", Worker())

        class Local(Worker):
            """The new process can't import this one."""

        with pytest.raises(Exception, match="pickle|local object"):
            await system.start_process("worker", Local)

        starting = asyncio.create_task(system.start_process("worker", Worker))
        await asyncio.sleep(0.01)
        starting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await starting

        first = await system.start_process("worker", Worker)
        with pytest.raises(murmer.MurmerError, match="already registered"):
            await system.start_process("worker", Worker)
        with pytest.raises(ValueError, match="invalid visibility"):
            await system.start_process("other", Worker, visibility="nope")
        assert await first.increment() == 1

        for _ in range(500):
            if len(system._processes) == 1:
                break
            await asyncio.sleep(0.01)
        assert len(system._processes) == 1


async def test_stop_finishes_the_calls_that_are_waiting():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        calls = [asyncio.create_task(worker.slow_increment(0.3)) for _ in range(3)]
        await asyncio.sleep(0.5)
        system.stop("worker")
        assert sorted(await asyncio.gather(*calls)) == [1, 2, 3]
        assert await gone(system, "worker")
        with pytest.raises(murmer.ActorUnavailable):
            await worker.increment()
        assert await (await system.start_process("worker", Worker)).increment() == 1


async def test_an_actor_can_stop_itself(tmp_path):
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        (host,) = system._processes
        assert await worker.quit(str(tmp_path / "out")) == "bye"
        assert await gone(system, "worker")
        await asyncio.to_thread(host.reader.join, 10)
        assert host.child.process.exitcode == 0
        assert (tmp_path / "out").read_text() == "clean exit"


async def test_process_dies_during_a_call():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        dying = asyncio.create_task(worker.die(7, delay=1))
        await asyncio.sleep(0.5)
        results = await asyncio.gather(dying, worker.increment(), return_exceptions=True)
        assert [type(r) for r in results] == [murmer.ActorUnavailable] * 2
        assert "exited with code 7" in str(results[0])
        assert await gone(system, "worker")


async def test_process_dies_between_calls():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker)
        (host,) = system._processes
        host.child.process.kill()
        assert await gone(system, "worker")
        with pytest.raises(murmer.ActorUnavailable):
            await worker.increment()


async def test_shutdown_ends_a_busy_process(monkeypatch):
    monkeypatch.setattr(_process, "GRACE", 0.3)
    system = murmer.System.local()
    worker = await system.start_process("worker", Worker)
    (host,) = system._processes
    call = asyncio.create_task(worker.sleep(60))
    await asyncio.sleep(0.2)
    start = time.monotonic()
    await system.shutdown()
    assert time.monotonic() - start < 5
    assert not host.child.process.is_alive()
    with pytest.raises(murmer.ActorUnavailable):
        await call


async def test_across_nodes():
    async with await murmer.System.clustered(cookie="process-test", ephemeral_key=True) as a:
        a.start("counter", Worker(10))
        worker = await a.start_process("worker", Worker)
        assert await worker.facts() == ["worker", a.node_id, True, a.seed_addr]
        async with await murmer.System.clustered(
            cookie="process-test", ephemeral_key=True, seeds=[a.seed_addr]
        ) as b:
            remote = await b.wait_for("worker")
            assert await remote.increment() == 1
            other = await b.start_process("other", Worker)
            assert await other.ask("ask", "counter", "increment") == 11
            with pytest.raises(murmer.ActorUnavailable, match="exited with code 7"):
                await remote.die(7)


# =============================================================================
# The program ends
# =============================================================================

SCRIPT = """
import asyncio, os, sys, time, murmer
{patch}
class A(murmer.Actor):
    @murmer.handler
    def pid(self):
        return os.getpid()

    @murmer.handler
    def slow(self, seconds):
        open("started", "w").close()
        time.sleep(seconds)
        print("finished", flush=True)

async def main():
    system = murmer.System.local()
    a = await system.start_process("a", A)
    print(await a.pid() != os.getpid(), flush=True)
{body}

{start}
"""
GUARDED = 'if __name__ == "__main__":\n    asyncio.run(main())'


CALL = """
    call = asyncio.create_task(a.slow({}))
    while not os.path.exists("started"):
        await asyncio.sleep(0.01)
"""


def launch(tmp_path, body="", start=GUARDED, patch=""):
    script = tmp_path / "script.py"
    script.write_text(SCRIPT.format(body=body, start=start, patch=patch))
    return subprocess.Popen(
        [sys.executable, script],
        cwd=tmp_path,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def test_exit_without_shutdown(tmp_path):
    program = launch(tmp_path)
    assert program.communicate(timeout=30) == ("True\n", "")
    assert program.returncode == 0


def test_exit_lets_a_short_call_finish(tmp_path):
    program = launch(tmp_path, CALL.format(0.5))
    assert program.communicate(timeout=30) == ("True\nfinished\n", "")
    assert program.returncode == 0


def test_exit_kills_a_long_call(tmp_path):
    program = launch(
        tmp_path, CALL.format(60), patch="import murmer._process; murmer._process.GRACE = 0.3"
    )
    assert program.communicate(timeout=30) == ("True\n", "")
    assert program.returncode == 0


def test_killing_the_program_ends_its_processes(tmp_path):
    program = launch(tmp_path, CALL.format(60) + "    print('busy', flush=True); await call")
    assert [program.stdout.readline() for _ in range(2)] == ["True\n", "busy\n"]
    program.kill()
    # The actor's process shares these pipes, so this only returns once it exits.
    program.communicate(timeout=10)


def test_forgetting_the_main_guard_fails(tmp_path):
    program = launch(tmp_path, start="asyncio.run(main())")
    _, err = program.communicate(timeout=30)
    assert program.returncode == 1
    assert "before the actor started" in err
