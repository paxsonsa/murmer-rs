"""Single-process behavior: handlers, errors, codecs, lifecycle."""

import asyncio

import pytest

import murmer


class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self, amount=1):
        self.count += amount
        return self.count

    @murmer.handler
    def get(self):
        return self.count

    @murmer.handler
    async def slow_increment(self, amount, delay=0.01):
        await asyncio.sleep(delay)
        self.count += amount
        return self.count

    @murmer.handler
    def boom(self):
        raise ValueError("nope")

    @murmer.handler
    def whoami(self):
        return [self.ctx.label, self.ctx.node_id]

    def not_a_handler(self):
        return "secret"


async def test_sync_handler_round_trip():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    assert await counter.increment(5) == 5
    assert await counter.increment(amount=2) == 7
    assert await counter.ask("get") == 7


async def test_async_handler_round_trip():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    assert await counter.slow_increment(3) == 3


async def test_lookup_returns_same_actor():
    system = murmer.System.local()
    system.start("counter/main", Counter())
    found = system.lookup("counter/main")
    assert found is not None
    await found.increment(4)
    assert await system.lookup("counter/main").get() == 4
    assert system.lookup("counter/missing") is None


async def test_messages_are_processed_one_at_a_time():
    """Overlapping async handlers must not interleave on one actor."""

    class Serial:
        def __init__(self):
            self.active = 0
            self.max_active = 0

        @murmer.handler
        async def work(self):
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            await asyncio.sleep(0.01)
            self.active -= 1
            return self.max_active

    system = murmer.System.local()
    ep = system.start("serial", Serial())
    results = await asyncio.gather(*(ep.work() for _ in range(10)))
    assert max(results) == 1


async def test_handler_exception_reaches_caller_and_actor_survives():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    with pytest.raises(murmer.HandlerError) as err:
        await counter.boom()
    assert err.value.type_name == "ValueError"
    assert err.value.message == "nope"
    assert "boom" in err.value.traceback
    assert await counter.increment(1) == 1


async def test_only_marked_methods_are_callable():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    with pytest.raises(murmer.UnknownHandler):
        await counter.not_a_handler()
    with pytest.raises(murmer.UnknownHandler):
        await counter.ask("__init__")


async def test_actor_without_handlers_is_rejected():
    class Nothing:
        pass

    system = murmer.System.local()
    with pytest.raises(TypeError):
        system.start("nothing", Nothing())


async def test_duplicate_label_is_rejected():
    system = murmer.System.local()
    system.start("counter/main", Counter())
    with pytest.raises(murmer.MurmerError):
        system.start("counter/main", Counter())


async def test_context_is_injected():
    system = murmer.System.local()
    ep = system.start("counter/ctx", Counter())
    assert await ep.whoami() == ["counter/ctx", system.node_id]


async def test_stopped_actor_is_unavailable():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    await counter.increment()
    system.stop("counter/main")
    with pytest.raises(murmer.ActorUnavailable):
        for _ in range(100):
            await counter.increment()
            await asyncio.sleep(0.01)
    assert system.lookup("counter/main") is None


async def test_async_handler_can_call_another_actor():
    class Doubler:
        @murmer.handler
        async def double_of(self, label):
            other = self.system.lookup(label)
            return 2 * await other.get()

    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    await counter.increment(21)
    doubler = Doubler()
    doubler.system = system
    assert await system.start("doubler", doubler).double_of("counter/main") == 42


async def test_json_codec_rejects_non_json_values():
    class Echo:
        @murmer.handler
        def echo(self, value):
            return value

        @murmer.handler
        def make_set(self):
            return {1, 2}

    system = murmer.System.local()
    echo = system.start("echo", Echo())
    assert await echo.echo({"a": [1, 2]}) == {"a": [1, 2]}
    with pytest.raises(TypeError):
        await echo.echo({1, 2})
    with pytest.raises(murmer.HandlerError) as err:
        await echo.make_set()
    assert err.value.type_name == "TypeError"


async def test_pickle_codec_carries_python_objects():
    class Echo:
        @murmer.handler
        def echo(self, value):
            return value

    system = murmer.System.local(codec=murmer.PickleCodec())
    echo = system.start("echo", Echo())
    assert await echo.echo({1, 2}) == {1, 2}
    assert await echo.echo((1, b"x")) == (1, b"x")
