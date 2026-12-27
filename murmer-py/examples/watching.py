"""Start a new worker when the old one dies: python examples/watching.py"""

import asyncio
import contextlib
import os

import murmer


class Worker(murmer.Actor):
    @murmer.handler
    def hello(self) -> str:
        return f"{self.ctx.label} says hi"

    @murmer.handler
    def crash(self) -> None:
        os._exit(1)


# The book's Python chapter shows this part. ANCHOR: supervisor
class Supervisor(murmer.Actor):
    def __init__(self) -> None:
        self.started = 0

    @murmer.handler
    async def start_worker(self) -> None:
        self.started += 1
        label = f"worker/{self.started}"
        await self.ctx.system.start_process(label, Worker)
        self.ctx.system.check_in(label, "workers")
        self.ctx.watch(label)

    async def on_actor_terminated(self, label: str) -> None:
        print(f"{label} is gone, starting another one")
        await self.start_worker()
# ANCHOR_END: supervisor


async def main() -> None:
    async with murmer.System.local() as system:
        await system.start("supervisor", Supervisor()).start_worker()

        workers = system.group("workers")
        with contextlib.suppress(murmer.ActorUnavailable):
            await workers.pick().crash()

        await system.wait_for("worker/2")
        (worker,) = await workers.wait_for()
        print(await worker.hello())


if __name__ == "__main__":
    asyncio.run(main())
