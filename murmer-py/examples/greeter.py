"""An actor that calls an actor on another node: python examples/greeter.py

Both nodes run in this one process, so there is nothing else to start.
"""

import asyncio

import murmer

COOKIE = "greeter-demo"


# The book's Python chapter shows this part. ANCHOR: actors
class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self) -> int:
        self.count += 1
        return self.count


class Greeter(murmer.Actor):
    @murmer.handler
    async def greet(self, name: str) -> str:
        counter = await self.ctx.system.wait_for("counter/main")
        visits = await counter.increment()
        return f"hello {name}, you are visitor {visits}"
# ANCHOR_END: actors


async def main() -> None:
    async with await murmer.System.clustered(
        name="a", cookie=COOKIE, ephemeral_key=True
    ) as a:
        async with await murmer.System.clustered(
            name="b", cookie=COOKIE, seeds=[a.seed_addr], ephemeral_key=True
        ) as b:
            a.start("counter/main", Counter())
            greeter = b.start("greeter/main", Greeter())
            print(await greeter.greet("ada"))
            print(await greeter.greet("grace"))


if __name__ == "__main__":
    asyncio.run(main())
