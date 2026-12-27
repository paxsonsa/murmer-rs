"""A Python actor for a Rust program to call.

Start this one first:

    python examples/embedder.py

It prints a seed address. In another terminal:

    cargo run --example call_python <seed address>
"""

import asyncio

import murmer


# ANCHOR: actor
class Embedder(murmer.Actor):
    @murmer.handler
    def embed(self, text: str) -> list[float]:
        if not text:
            raise ValueError("nothing to embed")
        # Counts vowels. A real one would run a model here.
        return [text.count(vowel) for vowel in "aeiou"]
# ANCHOR_END: actor


async def main() -> None:
    async with await murmer.System.clustered(
        name="python", cookie="embedder-demo", ephemeral_key=True
    ) as system:
        system.start("embedder", Embedder())
        print("seed:", system.seed_addr, flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
