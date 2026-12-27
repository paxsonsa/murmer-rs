"""Groups, and actors that watch other actors."""

import asyncio
import os

import pytest
from test_cluster import cluster

import murmer


class Worker(murmer.Actor):
    @murmer.handler
    def whoami(self):
        return self.ctx.label

    @murmer.handler
    def check_in(self, label, group):
        self.ctx.system.check_in(label, group)

    @murmer.handler
    def members(self, group):
        return [member.label for member in self.ctx.system.group(group).members]

    @murmer.handler
    async def ask_in_turn(self, name, count):
        group = self.ctx.system.group(name)
        return [await group.pick().whoami() for _ in range(count)]

    @murmer.handler
    def die(self):
        os._exit(1)


class Watcher(murmer.Actor):
    def __init__(self):
        self.gone = []
        self.busy = False

    @murmer.handler
    def watch(self, *labels):
        for label in labels:
            self.ctx.watch(label)

    @murmer.handler
    async def stop_and_stay_busy(self, label):
        self.busy = True
        self.ctx.watch(label)
        self.ctx.system.stop(label)
        while self.ctx.system.lookup(label):
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)
        assert not self.gone
        self.busy = False

    @murmer.handler
    def told(self):
        return self.gone

    def on_actor_terminated(self, label):
        assert not self.busy
        self.gone.append(label)
        if label == "bad news":
            raise ValueError(label)


class AsyncWatcher(Watcher):
    async def on_actor_terminated(self, label):
        await asyncio.sleep(0.01)
        super().on_actor_terminated(label)


@pytest.fixture(params=["here", "own process"])
def start(request):
    async def start(system, label, actor=Worker):
        if request.param == "here":
            return system.start(label, actor())
        return await system.start_process(label, actor)

    return start


async def eventually(ask, expected, timeout=15):
    """Ask again until the answer is right. Other nodes can take 5 seconds."""

    async def right():
        while (answer := await ask()) != expected:
            assert len(answer) <= len(expected), answer
            await asyncio.sleep(0.02)

    await asyncio.wait_for(right(), timeout)


def labels(group):
    return [member.label for member in group.members]


# =============================================================================
# Groups
# =============================================================================


async def test_members_take_turns(start):
    async with murmer.System.local() as system:
        group = system.group("workers")
        assert group.members == []
        with pytest.raises(murmer.ActorUnavailable, match="no actors in group 'workers'"):
            group.pick()

        for n in range(3):
            await start(system, f"worker/{n}")
            system.check_in(f"worker/{n}", "workers")
        assert labels(group) == ["worker/0", "worker/1", "worker/2"]

        answers = [await group.pick().whoami() for _ in range(6)]
        assert sorted(answers[:3]) == labels(group)
        assert answers[3:] == answers[:3]


async def test_a_stopped_actor_leaves(start):
    async with murmer.System.local() as system:
        group = system.group("workers")
        for label in ("a", "b"):
            await start(system, label)
            system.check_in(label, "workers")
        system.stop("a")
        while len(group.members) == 2:
            await asyncio.sleep(0.01)
        assert labels(group) == ["b"]
        assert {await group.pick().whoami() for _ in range(3)} == {"b"}


async def test_using_groups_from_an_actor(start):
    async with murmer.System.local() as system:
        worker = await start(system, "worker")
        await worker.check_in("worker", "all")
        for label in ("other/1", "other/2"):
            system.start(label, Worker())
            await worker.check_in(label, "all")
            await worker.check_in(label, "others")
        assert await worker.members("all") == ["other/1", "other/2", "worker"]
        assert await worker.members("empty") == []
        answers = await worker.ask_in_turn("others", 8)
        assert sorted(answers[:2]) == ["other/1", "other/2"]
        assert answers == answers[:2] * 4

        with pytest.raises(murmer.HandlerError, match="no actors in group 'empty'"):
            await worker.ask_in_turn("empty", 1)
        with pytest.raises(murmer.HandlerError, match='no actor "typo" on this node') as caught:
            await worker.check_in("typo", "all")
        assert caught.value.type_name == "MurmerError"


async def test_a_group_covers_the_cluster():
    async with cluster("a", "b", "c") as (a, b, c):
        a.start("worker/a", Worker())
        a.check_in("worker/a", "workers")
        b.start("worker/b", Worker())
        b.check_in("worker/b", "workers")

        group = c.group("workers")
        workers = await group.wait_for(2, timeout=15)
        assert [worker.label for worker in workers] == ["worker/a", "worker/b"]
        assert {await group.pick().whoami() for _ in range(2)} == {"worker/a", "worker/b"}

        with pytest.raises(murmer.MurmerError, match='no actor "worker/a" on this node'):
            c.check_in("worker/a", "mine")
        with pytest.raises(TimeoutError, match="fewer than 3 in group 'workers' after 0.1s"):
            await group.wait_for(3, timeout=0.1)


# =============================================================================
# Watching
# =============================================================================


@pytest.mark.parametrize("actor", [Watcher, AsyncWatcher])
async def test_watching(start, actor):
    async with murmer.System.local() as system:
        system.start("stops", Worker())
        dying = await system.start_process("dies", Worker)
        watcher = await start(system, "watcher", actor)
        await watcher.watch("stops", "dies")
        assert await watcher.told() == []

        system.stop("stops")
        await eventually(watcher.told, ["stops"])
        with pytest.raises(murmer.ActorUnavailable):
            await dying.die()
        await eventually(watcher.told, ["stops", "dies"])

        await watcher.watch("never existed")
        await eventually(watcher.told, ["stops", "dies", "never existed"])


async def test_the_news_waits_for_the_current_handler(start):
    async with murmer.System.local() as system:
        system.start("worker", Worker())
        watcher = await start(system, "watcher", Watcher)
        await watcher.stop_and_stay_busy("worker")
        await eventually(watcher.told, ["worker"])


@pytest.mark.parametrize("actor", [Watcher, AsyncWatcher])
async def test_an_exception_is_logged(caplog, actor):
    async with murmer.System.local() as system:
        watcher = system.start("watcher", actor())
        await watcher.watch("bad news")
        await eventually(watcher.told, ["bad news"])
        # The next message waits until the exception has been handled.
        await watcher.told()
        (record,) = caplog.records
        assert record.name == "murmer"
        assert record.getMessage().endswith("Watcher.on_actor_terminated('bad news') raised")
        assert "ValueError: bad news" in caplog.text


async def test_watching_needs_the_method():
    class Bad(murmer.Actor):
        @murmer.handler
        def watch(self):
            self.ctx.watch("x")

    async with murmer.System.local() as system:
        with pytest.raises(murmer.HandlerError, match="needs an on_actor_terminated method"):
            await system.start("bad", Bad()).watch()


async def test_watching_actors_on_another_node():
    async with cluster("a", "b") as (a, b):
        watcher = b.start("watcher", Watcher())
        for label in ("stops", "leaves with its node"):
            a.start(label, Worker())
            await b.wait_for(label)
        await watcher.watch("stops", "leaves with its node")

        a.stop("stops")
        await eventually(watcher.told, ["stops"])
        await a.shutdown()
        await eventually(watcher.told, ["stops", "leaves with its node"])
