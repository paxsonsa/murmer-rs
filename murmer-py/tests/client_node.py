"""The node for test_client.py. Its argument is a JSON object with options for
``System.clustered``.

It prints its address. A line on stdin replaces the public actor, and closing stdin
shuts the node down.
"""

import asyncio
import json
import sys

import murmer

COOKIE = "murmer-py-test"


class Echo(murmer.Actor):
    def __init__(self, name):
        self.name = name

    @murmer.handler
    def echo(self, value):
        return value

    @murmer.handler
    def whoami(self):
        return self.name

    @murmer.handler
    def fail(self):
        raise ValueError("on purpose")

    @murmer.handler
    async def hang(self):
        print("hanging", flush=True)
        await asyncio.sleep(3600)


async def main(options):
    system = await murmer.System.clustered(cookie=COOKIE, **options)
    system.start("echo", Echo("first"), visibility="public")
    system.start("hidden", Echo("hidden"))
    for label in ["worker/0", "worker/1"]:
        system.start(label, Echo(label), visibility="public")
    for label in ["hidden", "worker/0", "worker/1"]:
        system.check_in(label, "workers")
    print(system.seed_addr, flush=True)

    while await asyncio.to_thread(sys.stdin.readline):
        system.stop("echo")
        while system.lookup("echo"):
            await asyncio.sleep(0.01)
        system.start("echo", Echo("second"), visibility="public")
        print("replaced", flush=True)
    await system.shutdown()


if __name__ == "__main__":
    asyncio.run(main(json.loads(sys.argv[1])))
