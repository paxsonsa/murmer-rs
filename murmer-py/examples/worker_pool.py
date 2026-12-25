"""Spread CPU-heavy work across processes: python examples/worker_pool.py

Starts four Worker actors, each in its own process, hands out ranges of numbers,
and adds up how many primes the workers find.

You only need this for heavy work in Python code. The book's Python chapter has a
table for the other cases.
"""

import asyncio

import murmer

WORKERS = 4
LIMIT = 200_000
CHUNK = 5_000


# The book's Python chapter shows this part. ANCHOR: worker
class Worker(murmer.Actor):
    @murmer.handler
    def count_primes(self, start: int, stop: int) -> int:
        return sum(is_prime(n) for n in range(start, stop))


def is_prime(n: int) -> bool:
    return n > 1 and all(n % d for d in range(2, int(n**0.5) + 1))


async def main() -> None:
    async with murmer.System.local() as system:
        starting = [system.start_process(f"worker/{i}", Worker) for i in range(WORKERS)]
        workers = await asyncio.gather(*starting)
        print(f"primes below {LIMIT}: {await run_pool(workers)}")
# ANCHOR_END: worker


# The book's Python chapter shows this part. ANCHOR: pool
async def run_pool(workers: list[murmer.Endpoint]) -> int:
    chunks = iter(range(0, LIMIT, CHUNK))

    async def keep_busy(worker: murmer.Endpoint) -> int:
        found = 0
        for start in chunks:  # shared, so each chunk goes to one worker
            found += await worker.count_primes(start, start + CHUNK)
        return found

    return sum(await asyncio.gather(*map(keep_busy, workers)))
# ANCHOR_END: pool


if __name__ == "__main__":
    asyncio.run(main())
