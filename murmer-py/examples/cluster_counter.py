"""A counter service on one node, called from another.

Terminal 1:

    python examples/cluster_counter.py serve

It prints a seed address. Terminal 2:

    python examples/cluster_counter.py call <seed address>

Each run of ``call`` joins the cluster as a new node, finds the counter by its
label, and bumps it.
"""

import asyncio
import sys

import murmer

COOKIE = "cluster-counter-demo"


class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self, amount: int = 1) -> int:
        self.count += amount
        print(f"[{self.ctx.label}] count is now {self.count}", flush=True)
        return self.count


async def serve() -> None:
    system = await murmer.System.clustered(
        name="server", cookie=COOKIE, listen="127.0.0.1:0", ephemeral_key=True
    )
    system.start("counter/main", Counter())
    print(f"seed: {system.seed_addr}", flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await system.shutdown()


async def call(seed: str) -> None:
    async with await murmer.System.clustered(
        name="client", cookie=COOKIE, seeds=[seed], ephemeral_key=True
    ) as system:
        counter = await system.wait_for("counter/main")
        for _ in range(3):
            print("count:", await counter.increment())


if __name__ == "__main__":
    if len(sys.argv) == 2 and sys.argv[1] == "serve":
        try:
            asyncio.run(serve())
        except KeyboardInterrupt:
            pass
    elif len(sys.argv) == 3 and sys.argv[1] == "call":
        asyncio.run(call(sys.argv[2]))
    else:
        sys.exit(__doc__)
