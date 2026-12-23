"""Real clustering: several nodes in one process, talking over QUIC on loopback."""

import asyncio
import contextlib

import pytest

import murmer

COOKIE = "murmer-py-test"


class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self, amount=1):
        self.count += amount
        return self.count

    @murmer.handler
    def where(self):
        return self.ctx.node_id

    @murmer.handler
    def boom(self):
        raise RuntimeError("remote failure")


class Greeter(murmer.Actor):
    """Calls an actor on another node from inside an async handler."""

    @murmer.handler
    async def bump_and_greet(self, counter_label, name):
        counter = await self.ctx.system.wait_for(counter_label)
        count = await counter.increment()
        return f"hello {name}, you are caller {count}"


@contextlib.asynccontextmanager
async def cluster(*names):
    """Start one node per name. The first is the seed for the rest."""
    systems = []
    try:
        for name in names:
            seeds = [systems[0].seed_addr] if systems else []
            systems.append(
                await murmer.System.clustered(
                    name=name, cookie=COOKIE, seeds=seeds, ephemeral_key=True
                )
            )
        yield systems
    finally:
        for system in systems:
            await system.shutdown()


async def test_node_reports_its_identity():
    async with cluster("a") as (a,):
        assert a.is_clustered
        assert a.endpoint_id
        assert a.local_addr.startswith("127.0.0.1:")
        assert a.seed_addr == f"{a.endpoint_id}@{a.local_addr}"


async def test_remote_call_between_two_nodes():
    async with cluster("a", "b") as (a, b):
        a.start("counter/main", Counter())
        remote = await b.wait_for("counter/main")
        assert await remote.increment(5) == 5
        assert await remote.increment(2) == 7
        assert await remote.where() == a.node_id
        assert a.node_id != b.node_id


async def test_remote_handler_exception_reaches_caller():
    async with cluster("a", "b") as (a, b):
        a.start("counter/main", Counter())
        remote = await b.wait_for("counter/main")
        with pytest.raises(murmer.HandlerError) as err:
            await remote.boom()
        assert err.value.type_name == "RuntimeError"
        assert err.value.message == "remote failure"
        assert await remote.increment() == 1


async def test_handler_calls_actor_on_another_node():
    async with cluster("a", "b") as (a, b):
        a.start("counter/main", Counter())
        greeter = b.start("greeter/main", Greeter())
        assert await greeter.bump_and_greet("counter/main", "ada") == "hello ada, you are caller 1"
        # And the long way round: node a calls the greeter on b, which calls back to a.
        via_a = await a.wait_for("greeter/main")
        assert await via_a.bump_and_greet("counter/main", "bob") == "hello bob, you are caller 2"


async def test_registry_replicates_across_three_nodes():
    """b and c both join through a. Everyone discovers c's actor.

    Only a, which is directly connected to c, is asserted to reach it. A call
    from b to c fails today in murmer itself (the Rust cluster tests carry the
    same caveat), so this test does not cover it.
    """
    async with cluster("a", "b", "c") as (a, b, c):
        c.start("counter/on-c", Counter())
        assert await b.wait_for("counter/on-c") is not None
        remote = await a.wait_for("counter/on-c")
        assert await remote.where() == c.node_id


async def test_private_actor_stays_on_its_node():
    async with cluster("a", "b") as (a, b):
        a.start("counter/private", Counter(), visibility="private")
        a.start("counter/shared", Counter())
        await b.wait_for("counter/shared")
        assert b.lookup("counter/private") is None


async def test_concurrent_remote_calls():
    async with cluster("a", "b") as (a, b):
        a.start("counter/main", Counter())
        remote = await b.wait_for("counter/main")
        results = await asyncio.gather(*(remote.increment() for _ in range(200)))
        assert sorted(results) == list(range(1, 201))


async def test_calls_to_a_stopped_remote_actor_fail():
    """The caller gets an error and does not hang.

    The label itself can stay visible on other nodes after a stop. That is a
    murmer registry issue, so this test only checks that calls fail.
    """
    async with cluster("a", "b") as (a, b):
        a.start("counter/main", Counter())
        remote = await b.wait_for("counter/main")
        assert await remote.increment() == 1
        a.stop("counter/main")
        with pytest.raises(murmer.MurmerError):
            for _ in range(200):
                await asyncio.wait_for(remote.increment(), timeout=5)
                await asyncio.sleep(0.02)


async def test_actors_disappear_when_their_node_leaves():
    async with cluster("b") as (b,):
        a = await murmer.System.clustered(
            name="a", cookie=COOKIE, seeds=[b.seed_addr], ephemeral_key=True
        )
        a.start("counter/main", Counter())
        await b.wait_for("counter/main")
        await a.shutdown()
        for _ in range(500):
            if b.lookup("counter/main") is None:
                break
            await asyncio.sleep(0.02)
        assert b.lookup("counter/main") is None


async def test_bad_seed_is_rejected():
    with pytest.raises(ValueError):
        await murmer.System.clustered(cookie=COOKIE, seeds=["not-a-seed"], ephemeral_key=True)
