"""``start_process(..., restart=True)``."""

import asyncio
import logging
import os
import threading
from pathlib import Path

import pytest
from test_cluster import cluster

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
    def pid(self):
        return os.getpid()

    @murmer.handler
    def die(self):
        os._exit(7)

    @murmer.handler
    async def die_after(self, started, go):
        """Create one file, and wait for the other one."""
        Path(started).touch()
        await until(Path(go).exists)
        os._exit(7)

    @murmer.handler
    async def ask(self, label, method):
        return await self.ctx.system.lookup(label).ask(method)


class Watcher(Worker):
    def __init__(self):
        super().__init__()
        self.gone = []

    @murmer.handler
    def watch(self, label):
        self.ctx.watch(label)

    @murmer.handler
    def told(self):
        return self.gone

    def on_actor_terminated(self, label):
        self.gone.append(label)


class Gate(murmer.Actor):
    """Answers with its label once it's open."""

    def __init__(self):
        self.asked = asyncio.Event()
        self.open = asyncio.Event()

    @murmer.handler
    async def enter(self):
        self.asked.set()
        await self.open.wait()
        return self.ctx.label


class Moody(Worker):
    """The file says how many more times the constructor should fail."""

    def __init__(self, path):
        super().__init__()
        left = int(Path(path).read_text())
        if left:
            Path(path).write_text(str(left - 1))
            raise ValueError(f"{left} more to go")


async def until(check):
    async def wait():
        while not check():
            await asyncio.sleep(0.01)

    await asyncio.wait_for(wait(), 30)


async def die(worker):
    """The process is dead once this returns. The next call waits for the new one."""
    with pytest.raises(murmer.ActorUnavailable, match="exited with code 7"):
        await worker.die()


def logged(caplog):
    return [(r.levelno, r.getMessage()) for r in caplog.records if r.name == "murmer"]


async def test_a_new_process_takes_over(caplog):
    async with murmer.System.local() as system:
        watcher = system.start("watcher", Watcher())
        worker = await system.start_process("worker", Worker, 10, step=5, restart=True)
        system.check_in("worker", "workers")
        await watcher.watch("worker")
        old = await worker.pid()
        assert await worker.increment() == 15

        await die(worker)
        assert await worker.increment() == 15
        assert await worker.pid() not in (old, os.getpid())
        assert await system.lookup("worker").increment() == 20
        assert await system.group("workers").pick().increment() == 25

        assert await watcher.told() == []
        message = "the process for 'worker' exited with code 7. Starting it again in 0.1 seconds."
        assert logged(caplog) == [(logging.WARNING, message)]


async def test_death_between_calls():
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, restart=True)
        (host,) = system._processes
        first = host.child
        first.process.kill()
        await until(lambda: host.child is not first)
        assert await worker.increment() == 1


async def test_only_the_current_call_is_lost(tmp_path):
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, restart=True)
        started, go = tmp_path / "started", tmp_path / "go"
        dying = asyncio.create_task(worker.die_after(str(started), str(go)))
        await until(started.exists)
        waiting = [asyncio.create_task(worker.increment()) for _ in range(3)]
        await asyncio.sleep(0.1)
        go.touch()
        with pytest.raises(murmer.ActorUnavailable, match="exited with code 7"):
            await dying
        assert sorted(await asyncio.gather(*waiting)) == [1, 2, 3]


async def test_giving_up(monkeypatch, caplog):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (0.01, 0.02))
    async with murmer.System.local() as system:
        watcher = system.start("watcher", Watcher())
        worker = await system.start_process("worker", Worker, restart=True)
        await watcher.watch("worker")
        for _ in range(3):
            await die(worker)
        await until(lambda: system.lookup("worker") is None)
        with pytest.raises(murmer.ActorUnavailable):
            await worker.increment()
        await until(lambda: not system._processes)
        while not (told := await watcher.told()):
            await asyncio.sleep(0.01)
        assert told == ["worker"]

        exited = "the process for 'worker' exited with code 7"
        assert logged(caplog) == [
            (logging.WARNING, f"{exited}. Starting it again in 0.01 seconds."),
            (logging.WARNING, f"{exited}. Starting it again in 0.02 seconds."),
            (logging.ERROR, f"{exited}, after 2 restarts in a row. Giving up."),
        ]


async def test_a_steady_process_starts_the_count_over(monkeypatch, caplog):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (0.01,))
    monkeypatch.setattr(_process, "STEADY", 0)
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, restart=True)
        for _ in range(3):
            await die(worker)
        assert await worker.increment() == 1
        assert ["in 0.01 seconds" in message for _, message in logged(caplog)] == [True] * 3


async def test_the_constructor_fails_for_a_while(monkeypatch, caplog, tmp_path):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (0.01,) * 3)
    monkeypatch.setattr(_process, "STEADY", 0)  # Only counts for a process that got going.
    mood = tmp_path / "mood"
    async with murmer.System.local() as system:
        # The first time, the caller gets the exception.
        mood.write_text("1")
        with pytest.raises(murmer.HandlerError, match="ValueError: 1 more to go"):
            await system.start_process("worker", Moody, str(mood), restart=True)
        assert (mood.read_text(), logged(caplog)) == ("0", [])

        worker = await system.start_process("worker", Moody, str(mood), restart=True)
        mood.write_text("2")
        await die(worker)
        assert await worker.increment() == 1
        assert mood.read_text() == "0"
        second = logged(caplog)[1][1]
        assert second.startswith("couldn't start 'worker' again: ValueError: 2 more to go. Star")
        assert "in __init__" in second

        mood.write_text("9")
        await die(worker)
        with pytest.raises(murmer.ActorUnavailable, match="ValueError: 7 more to go"):
            await worker.increment()
        assert mood.read_text() == "6"
        assert logged(caplog)[-1][0] == logging.ERROR
        await until(lambda: system.lookup("worker") is None)


async def test_the_process_cannot_start(monkeypatch, caplog):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (0.01,) * 2)
    async with murmer.System.local() as system:
        base = [1]
        worker = await system.start_process("worker", Worker, base, restart=True)
        base.append(threading.Lock())  # doesn't pickle
        await die(worker)
        with pytest.raises(murmer.ActorUnavailable, match="couldn't start 'worker' again: .*pickle"):
            await worker.increment()
        assert len(logged(caplog)) == 3


async def test_stop_during_the_delay(monkeypatch):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (60,))
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, restart=True)
        (host,) = system._processes
        await die(worker)
        system.stop("worker")
        await asyncio.to_thread(host.reader.join, 10)
        assert not host.reader.is_alive()
        with pytest.raises(murmer.ActorUnavailable):
            await worker.increment()
        # The label is free again.
        assert await (await system.start_process("worker", Worker, 5)).increment() == 6


async def test_stop_still_finishes_a_waiting_call(monkeypatch):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (1,))
    waiting = threading.Event()
    wait_for_child = _process.ProcessHost._wait_for_child

    def tell(host):
        if not host._up:
            waiting.set()
        return wait_for_child(host)

    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Worker, restart=True)
        (host,) = system._processes
        await die(worker)
        monkeypatch.setattr(_process.ProcessHost, "_wait_for_child", tell)
        call = asyncio.create_task(worker.increment())
        await until(waiting.is_set)
        system.stop("worker")
        assert await call == 1
        await asyncio.to_thread(host.reader.join, 10)
        assert host.child.process.exitcode == 0


async def test_shutdown_during_the_delay(monkeypatch):
    monkeypatch.setattr(_process, "RESTART_DELAYS", (60,))
    system = murmer.System.local()
    worker = await system.start_process("worker", Worker, restart=True)
    await die(worker)
    call = asyncio.create_task(worker.increment())
    await asyncio.wait_for(system.shutdown(), 10)
    with pytest.raises(murmer.ActorUnavailable):
        await call


def test_no_restart_once_the_event_loop_is_gone():
    system = None

    async def start():
        nonlocal system
        system = murmer.System.local()
        await system.start_process("worker", Worker, restart=True)
        return system._processes.copy()

    (host,) = asyncio.run(start())
    host.child.process.kill()
    host.reader.join(10)
    assert not host.reader.is_alive()


async def test_an_actor_that_stops_itself_stays_stopped(caplog):
    async with murmer.System.local() as system:
        worker = await system.start_process("worker", Stopper, restart=True)
        (host,) = system._processes
        assert await worker.quit() == "bye"
        await asyncio.to_thread(host.reader.join, 10)
        assert system.lookup("worker") is None
        assert logged(caplog) == []


class Stopper(murmer.Actor):
    @murmer.handler
    def quit(self):
        self.ctx.stop()
        return "bye"


async def test_old_watches_are_dropped():
    async with murmer.System.local() as system:
        system.start("target", Worker())
        watcher = await system.start_process("watcher", Watcher, restart=True)
        await watcher.watch("target")
        await die(watcher)
        assert await watcher.told() == []
        system.stop("target")
        await until(lambda: system.lookup("target") is None)

        # A new watch works, and it comes after the old one.
        await watcher.watch("never existed")
        while not (told := await watcher.told()):
            await asyncio.sleep(0.01)
        assert told == ["never existed"]


async def test_old_answers_are_dropped():
    async with murmer.System.local() as system:
        gates = {name: Gate() for name in ("old", "new")}
        for name, gate in gates.items():
            system.start(name, gate)
        worker = await system.start_process("worker", Worker, restart=True)
        (host,) = system._processes

        # The first request of each process has the same number.
        lost = asyncio.create_task(worker.ask("ask", "old", "enter"))
        await gates["old"].asked.wait()
        host.child.process.kill()
        with pytest.raises(murmer.ActorUnavailable):
            await lost
        call = asyncio.create_task(worker.ask("ask", "new", "enter"))
        await gates["new"].asked.wait()
        gates["old"].open.set()
        await asyncio.sleep(0.1)
        gates["new"].open.set()
        assert await call == "new"


async def test_restart_is_a_bool():
    async with murmer.System.local() as system:
        with pytest.raises(TypeError, match="restart has to be True or False, not 'always'"):
            await system.start_process("worker", Worker, restart="always")


async def test_other_nodes_do_not_notice():
    async with cluster("a", "b") as (a, b):
        await a.start_process("worker", Worker, restart=True)
        a.check_in("worker", "workers")
        watcher = b.start("watcher", Watcher())
        worker = await b.wait_for("worker")
        group = b.group("workers")
        await group.wait_for()
        await watcher.watch("worker")

        assert await worker.increment() == 1
        await die(worker)
        assert await worker.increment() == 1
        assert await group.pick().increment() == 2
        assert await b.lookup("worker").increment() == 3
        assert await watcher.told() == []
