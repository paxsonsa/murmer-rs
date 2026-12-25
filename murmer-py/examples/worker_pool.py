"""Spread CPU-heavy work across processes: python examples/worker_pool.py

Starts four worker processes. Each one joins the cluster as a node and hosts one
Worker actor. The main process hands out ranges of numbers and adds up how many
primes the workers find.

You only need this for heavy work in Python code. The book's Python chapter has a
table for the other cases. The bindings don't have a pool yet, so this script starts
the processes and hands out the work itself.
"""

import asyncio
import sys

import murmer

COOKIE = "worker-pool-demo"
WORKERS = 4
LIMIT = 200_000
CHUNK = 5_000


# The book's Python chapter shows this part. ANCHOR: worker
class Worker(murmer.Actor):
    @murmer.handler
    def count_primes(self, start: int, stop: int) -> int:
        return sum(is_prime(n) for n in range(start, stop))


async def run_worker(index: str, seed: str) -> None:
    async with await murmer.System.clustered(
        name=f"worker-{index}", cookie=COOKIE, seeds=[seed], ephemeral_key=True
    ) as system:
        system.start(f"worker/{index}", Worker())
        # Keep serving until the main process closes our stdin.
        await asyncio.to_thread(sys.stdin.read)
# ANCHOR_END: worker


def is_prime(n: int) -> bool:
    return n > 1 and all(n % d for d in range(2, int(n**0.5) + 1))


# The book's Python chapter shows this part. ANCHOR: pool
async def run_pool(system: murmer.System) -> int:
    workers = [await system.wait_for(f"worker/{i}") for i in range(WORKERS)]
    chunks = iter(range(0, LIMIT, CHUNK))

    async def keep_busy(worker: murmer.Endpoint) -> int:
        found = 0
        for start in chunks:  # shared, so each chunk goes to one worker
            found += await worker.count_primes(start, start + CHUNK)
        return found

    return sum(await asyncio.gather(*map(keep_busy, workers)))
# ANCHOR_END: pool


async def main() -> None:
    async with await murmer.System.clustered(
        name="main", cookie=COOKIE, ephemeral_key=True
    ) as system:
        processes = [
            await asyncio.create_subprocess_exec(
                sys.executable, __file__, str(i), system.seed_addr, stdin=asyncio.subprocess.PIPE
            )
            for i in range(WORKERS)
        ]
        try:
            print(f"primes below {LIMIT}: {await run_pool(system)}")
        finally:
            for process in processes:
                process.stdin.close()
                await process.wait()


if __name__ == "__main__":
    asyncio.run(run_worker(*sys.argv[1:]) if len(sys.argv) > 1 else main())
