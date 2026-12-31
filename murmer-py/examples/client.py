"""Call an actor from a program that doesn't join the cluster.

Terminal 1:

    python examples/client.py serve

It prints an address. Terminal 2:

    python examples/client.py greet <address> ada
"""

import asyncio
import sys

import murmer

COOKIE = "client-demo"


# ANCHOR: serve
class Greeter(murmer.Actor):
    @murmer.handler
    def greet(self, name: str) -> str:
        return f"hello {name}"


async def serve() -> None:
    async with await murmer.System.clustered(cookie=COOKIE, ephemeral_key=True) as system:
        system.start("greeter", Greeter(), visibility="public")
        print("address:", system.seed_addr, flush=True)
        await asyncio.Event().wait()
# ANCHOR_END: serve


# ANCHOR: greet
async def greet(address: str, name: str) -> None:
    async with await murmer.Client.connect(address, cookie=COOKIE) as client:
        greeter = client.lookup("greeter")
        print(await greeter.greet(name))
# ANCHOR_END: greet


# The book shows this for programs that keep running, like web servers.
# ANCHOR: stay_connected
async def stay_connected(address: str) -> None:
    while True:
        try:
            async with await murmer.Client.connect(address, cookie=COOKIE) as client:
                print("connected")  # hand the client to your request handlers here
                await client.wait_closed()
                print("lost the connection")
        except (murmer.MurmerError, TimeoutError) as err:
            print("can't connect:", err)
        await asyncio.sleep(0.5)
# ANCHOR_END: stay_connected


if __name__ == "__main__":
    try:
        if sys.argv[1:] == ["serve"]:
            asyncio.run(serve())
        elif len(sys.argv) == 4 and sys.argv[1] == "greet":
            asyncio.run(greet(*sys.argv[2:]))
        else:
            sys.exit(__doc__)
    except KeyboardInterrupt:
        pass
