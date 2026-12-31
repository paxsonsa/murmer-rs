"""``murmer.Client``. The node runs in its own process, see ``client_node.py``."""

import asyncio
import contextlib
import gc
import subprocess
import sys
from pathlib import Path

import pytest
from client_node import COOKIE

import murmer

NOBODY = f"{'0' * 64}@127.0.0.1:1"


class Node:
    def __init__(self, *args):
        self.process = subprocess.Popen(
            [sys.executable, Path(__file__).parent / "client_node.py", *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self.address = self.process.stdout.readline().strip()
        assert self.address, "the node didn't start"

    def replace_echo(self):
        self.process.stdin.write("\n")
        self.process.stdin.flush()
        assert self.process.stdout.readline() == "replaced\n"

    def exit(self):
        self.process.stdin.close()
        self.process.wait(10)

    def kill(self):
        self.process.kill()
        self.process.wait()


@contextlib.contextmanager
def run_node(*args):
    node = Node(*args)
    try:
        yield node
    finally:
        node.kill()
        node.process.stdin.close()
        node.process.stdout.close()


@pytest.fixture
def node():
    with run_node() as node:
        yield node


def connect(node, **options):
    return murmer.Client.connect(node.address, cookie=COOKIE, **options)


async def test_calls(node):
    async with await connect(node) as client:
        assert client.is_connected
        echo = client.lookup("echo")
        assert await echo.echo({"a": [1, None]}) == {"a": [1, None]}
        assert await asyncio.gather(*[echo.echo(n) for n in range(50)]) == list(range(50))
        with pytest.raises(murmer.HandlerError, match="on purpose"):
            await echo.fail()
        with pytest.raises(murmer.UnknownHandler):
            await echo.missing()


async def test_only_finds_public_actors(node):
    async with await connect(node) as client:
        assert client.lookup("hidden") is None
        with pytest.raises(TimeoutError, match='no public actor "hidden"'):
            await client.wait_for("hidden", timeout=0.2)
        workers = client.group("workers")
        assert sorted(member.label for member in workers.members) == ["worker/0", "worker/1"]
        assert {await workers.pick().whoami() for _ in range(2)} == {"worker/0", "worker/1"}


async def test_wait_for_finds_the_new_actor(node):
    async with await connect(node) as client:
        assert await client.lookup("echo").whoami() == "first"
        node.replace_echo()
        echo = await client.wait_for("echo")
        assert await echo.whoami() == "second"


@pytest.mark.parametrize("how", ["exit", "kill"])
async def test_the_node_goes_away(node, how):
    client = await connect(node)
    echo = client.lookup("echo")
    workers = client.group("workers")
    waiting = asyncio.create_task(echo.hang())
    assert await echo.echo(1) == 1

    getattr(node, how)()

    # A node that got killed can't say goodbye, so that takes 10 to 13 seconds.
    await asyncio.wait_for(client.wait_closed(), 5 if how == "exit" else 20)
    assert not client.is_connected
    with pytest.raises(murmer.MurmerError):
        await asyncio.wait_for(waiting, 5)
    with pytest.raises(murmer.ActorUnavailable):
        await echo.echo(1)
    with pytest.raises(murmer.ActorUnavailable):
        await client.wait_for("echo")
    with pytest.raises(murmer.ActorUnavailable):
        workers.pick()
    assert client.lookup("echo") is None
    await client.close()


async def test_close(node):
    async with await connect(node) as client:
        echo = client.lookup("echo")
        waiting = asyncio.create_task(client.wait_closed())
        await asyncio.sleep(0)
        assert not waiting.done()
    await asyncio.wait_for(waiting, 5)
    assert not client.is_connected
    with pytest.raises(murmer.ActorUnavailable, match="not connected"):
        await echo.echo(1)
    await client.close()


async def test_an_endpoint_or_a_group_keeps_the_client_connected(node):
    echo = (await connect(node)).lookup("echo")
    workers = (await connect(node)).group("workers")
    gc.collect()
    await asyncio.sleep(0.2)
    assert await echo.echo(1) == 1
    assert await workers.pick().echo(2) == 2


async def test_the_node_refuses(tmp_path):
    key, allowlist = tmp_path / "client.key", tmp_path / "allowlist"
    allowlist.touch()
    with run_node(tmp_path / "node.key", allowlist) as node:
        with pytest.raises(murmer.MurmerError, match="is not on its allowlist") as refused:
            await connect(node, key_path=str(key))
        # The error has the id that belongs on the list.
        client_id = str(refused.value).split()[-6]
        allowlist.write_text(client_id)

    with run_node(tmp_path / "node.key", allowlist) as node:
        async with await connect(node, key_path=str(key)) as client:
            assert await client.lookup("echo").echo(1) == 1
        with pytest.raises(murmer.MurmerError, match="cookie is wrong"):
            await murmer.Client.connect(node.address, cookie="wrong", key_path=str(key))


async def test_nobody_answers():
    with pytest.raises(TimeoutError, match=f"no answer from {NOBODY}"):
        await murmer.Client.connect(NOBODY, cookie=COOKIE, timeout=0.3)


async def test_bad_arguments():
    with pytest.raises(ValueError, match="expected <endpoint_id>@<host:port>"):
        await murmer.Client.connect("127.0.0.1:9000", cookie=COOKIE)
    with pytest.raises(ValueError, match="invalid timeout -1"):
        await murmer.Client.connect(NOBODY, cookie=COOKIE, timeout=-1)
