"""One actor in one process: python examples/counter.py"""

import asyncio

import murmer


class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self, amount: int = 1) -> int:
        self.count += amount
        return self.count


async def main() -> None:
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    print(await counter.increment(5))
    print(await counter.increment())


if __name__ == "__main__":
    asyncio.run(main())
