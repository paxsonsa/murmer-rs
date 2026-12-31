"""Calls between Python and Rust. The Rust actors run in ``rust_node.rs``."""

import contextlib
import dataclasses
import os
import subprocess
from pathlib import Path

import pytest

import murmer
from murmer import _murmer

VALUES = {
    "negative": -(2**63),
    "big": 2**64 - 1,
    "float": 0.5,
    "yes": True,
    "text": "héllo",
    "nothing": None,
    "bytes": bytes(range(256)),
    "list": [[1, "a"], [2, "b"]],
    "by_number": {7: "seven"},
    "shapes": ["Dot", {"Circle": {"radius": 2.0}}],
}


@contextlib.contextmanager
def rust_node():
    """Start the Rust program and give back its seed address."""
    node = subprocess.Popen(
        ["cargo", "run", "--locked", "--quiet", "--example", "rust_node"],
        cwd=Path(__file__).parent.parent,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        line = node.stdout.readline()
        assert line.startswith("seed: "), "the Rust node didn't start"
        yield line.removeprefix("seed: ").strip(), node
    finally:
        node.kill()
        node.communicate()


@pytest.fixture(scope="module")
def seed():
    with rust_node() as (address, _):
        yield address


def join(seed, **options):
    return murmer.System.clustered(
        cookie="murmer-py-test", seeds=[seed], ephemeral_key=True, **options
    )


async def test_values_survive_both_directions(seed):
    async with await join(seed) as system:
        subject = await system.wait_for("subject")
        assert await subject.echo(VALUES) == VALUES
        assert await subject.by_point() == {(1, -2): "127.0.0.1"}
        # serde can't tell that this was a `Vec<u8>`.
        assert (await subject.echo({**VALUES, "bytes": b""}))["bytes"] == []


async def test_arguments(seed):
    async with await join(seed) as system:
        subject = await system.wait_for("subject")
        assert await subject.join("a", "b") == "ab"
        assert await subject.join(b="b", a="a") == "ab"
        assert await subject.join(a="a") == "a"
        with pytest.raises(murmer.HandlerError, match="expected struct Join with 2 elements"):
            await subject.join("a")
        assert await subject.ask("join", "a", None) == "a"


async def test_errors(seed):
    async with await join(seed) as system:
        subject = await system.wait_for("subject")

        assert await subject.draw("Dot") is None
        with pytest.raises(murmer.HandlerError) as caught:
            await subject.draw({"Circle": {"radius": 1.5}})
        assert caught.value.type_name == "Err"
        assert caught.value.error == {"Circle": {"radius": 1.5}}

        with pytest.raises(murmer.HandlerError, match="unknown field `c`") as caught:
            await subject.join(a="a", c="c")
        assert caught.value.type_name == "TypeError"

        with pytest.raises(murmer.UnknownHandler, match='Subject has no handler "missing"'):
            await subject.missing()
        with pytest.raises(TypeError, match="all by position or all by name"):
            await subject.join("a", b="b")
        with pytest.raises(TypeError, match="can't send a set to Rust"):
            await subject.join({1, 2})


async def test_a_crashed_actor(seed):
    async with await join(seed) as system:
        doomed = await system.wait_for("doomed")
        with pytest.raises(murmer.MurmerError, match="on purpose"):
            await doomed.crash()
        with pytest.raises(murmer.MurmerError) as caught:
            await doomed.join("a", "b")
        assert not isinstance(caught.value, murmer.HandlerError)


async def test_the_codec_does_not_matter(seed):
    async with await join(seed, codec=murmer.PickleCodec()) as system:
        subject = await system.wait_for("subject")
        assert await subject.join("a", "b") == "ab"


class Caller(murmer.Actor):
    @murmer.handler
    async def relay(self, *args):
        subject = await self.ctx.system.wait_for("subject")
        try:
            return await subject.join(*args)
        except murmer.HandlerError as err:
            return [err.type_name, err.message]


async def test_calling_from_an_actor(seed):
    async with await join(seed) as system:
        here = system.start("here", Caller())
        own_process = await system.start_process("own process", Caller)
        for caller in (here, own_process):
            assert await caller.relay("a", "b") == "ab"
            type_name, message = await caller.relay("a", 2)
            assert type_name == "TypeError"
            assert "integer `2`, expected a string" in message


# =============================================================================
# Rust calling Python
# =============================================================================


@dataclasses.dataclass
class Point:
    x: int


class Model(murmer.Actor):
    """What the ``Model`` trait in ``rust_node.rs`` describes."""

    @murmer.handler
    async def echo(self, values):
        assert isinstance(values["bytes"], bytes)
        return values

    @murmer.handler
    def describe(self, name, size, unit="cm", *, scale=1):
        return f"{name} {size * scale}{unit}"

    @murmer.handler
    async def nothing(self):
        pass

    @murmer.handler
    def fail(self, message):
        raise ValueError("\ud800" if message == "surrogate" else message)

    @murmer.handler
    def unsendable(self):
        return Point(1)

    @murmer.handler
    async def wrong_name(self, text):
        pass

    @murmer.handler
    def wrong_type(self):
        return "one"

    @murmer.handler
    def end_process(self):
        os._exit(3)


@pytest.fixture(params=["here", "own process"])
def start(request):
    async def start(system, label):
        if request.param == "here":
            return system.start(label, Model())
        return await system.start_process(label, Model)

    return start


async def test_rust_calls_python(seed, start):
    # Python nodes can use any codec between themselves. Rust doesn't see it.
    async with await join(seed, codec=murmer.PickleCodec()) as system:
        relay = await system.wait_for("relay")
        model = await start(system, "model")

        assert await relay.echo_from("model", VALUES) == VALUES
        # Rust has these two the other way round, and leaves the rest to Python.
        assert await relay.call("model", "describe") == "ada 2cm"
        assert await relay.call("model", "nothing") == "()"

        async def error(handler):
            with pytest.raises(murmer.HandlerError) as caught:
                await relay.call("model", handler)
            return caught.value.error

        assert await error("fail") == "remote error: ValueError: on purpose"
        assert "ValueError" in await error("fail with a surrogate")
        assert "TypeError: can't send a Point to Rust" in await error("unsendable")
        assert 'no handler named "missing"' in await error("missing")
        assert "unexpected keyword argument 'txt'" in await error("wrong_name")
        assert 'string "one", expected u32' in await error("wrong_type")

        # The actor is fine after all that, and Python callers don't notice Rust.
        assert await model.describe("bob", 1, scale=3) == "bob 3cm"


async def test_rust_calls_a_python_actor_that_dies(seed):
    async with await join(seed) as system:
        relay = await system.wait_for("relay")
        await system.start_process("dying", Model)
        with pytest.raises(murmer.HandlerError) as caught:
            await relay.call("dying", "end_process")
        assert "the process for 'dying' exited with code 3" in caught.value.error


async def test_a_group_with_both(seed, start):
    # JSON can't send the bytes in VALUES to the Python members.
    async with await join(seed, codec=murmer.PickleCodec()) as system:
        calls = []

        class Counting(Model):
            @murmer.handler
            async def echo(self, values):
                calls.append(values)
                return await super().echo(values)

        system.start("counting", Counting())
        await start(system, "model")
        for label in ("counting", "model"):
            system.check_in(label, "models")

        models = system.group("models")
        members = await models.wait_for(3, timeout=15)
        assert [member.label for member in members] == ["counting", "model", "subject"]
        assert [await models.pick().echo(VALUES) for _ in range(3)] == [VALUES] * 3
        assert len(calls) == 1

        relay = await system.wait_for("relay")
        assert await relay.echo_from_each("models", 3, VALUES) == [VALUES] * 3
        assert len(calls) == 2


async def test_a_label_taken_by_a_rust_actor(seed):
    async with await join(seed) as system:
        await system.wait_for("subject")
        with pytest.raises(murmer.MurmerError, match="already registered"):
            system.start("subject", Caller())


async def test_losing_the_node():
    with rust_node() as (seed, node):
        async with await join(seed) as system:
            subject = await system.wait_for("subject")
            assert await subject.join("a", "b") == "ab"
            node.kill()
            with pytest.raises(murmer.MurmerError) as caught:
                while True:
                    await subject.join("a", "b")
            assert not isinstance(caught.value, murmer.HandlerError)


# =============================================================================
# The values themselves
# =============================================================================


class Loud(str):
    pass


@pytest.mark.parametrize(
    "value",
    [None, True, 0, -1, 2**64 - 1, -(2**63), 1e300, "", "\0é", b"", [], {}, [[{}]], {1: [None]}],
)
def test_round_trip(value):
    back = _murmer.unpack(_murmer.pack(value))
    assert back == value
    assert type(back) is type(value)


def test_conversions():
    def convert(value):
        return _murmer.unpack(_murmer.pack(value))

    assert convert((1, (2,))) == [1, [2]]
    assert convert({(1, 2): "a"}) == {(1, 2): "a"}
    assert convert(bytearray(b"ab")) == b"ab"
    assert type(convert(Loud("hey"))) is str


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ({1, 2}, "can't send a set"),
        ([object()], "can't send a object"),
        (2**64, "over 64 bits"),
        (-(2**63) - 1, "over 64 bits"),
        ("\ud800", "surrogates"),
    ],
)
def test_values_that_cannot_be_sent(value, reason):
    with pytest.raises(TypeError, match=reason):
        _murmer.pack(value)


def test_a_list_that_contains_itself():
    loop = []
    loop.append(loop)
    with pytest.raises(TypeError, match="nested more than 128 deep"):
        _murmer.pack(loop)


def test_a_reply_that_nests_too_deep():
    with pytest.raises(murmer.MurmerError, match="can't read what Rust sent"):
        _murmer.unpack(b"\x91" * 100_000 + b"\xc0")


async def test_a_client_calls_a_rust_actor(seed):
    async with await murmer.Client.connect(seed, cookie="murmer-py-test") as client:
        assert await client.lookup("public").echo(VALUES) == VALUES
        assert await client.group("public models").pick().join("a", "b") == "ab"
        assert client.lookup("subject") is None
