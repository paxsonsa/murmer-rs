"""Calls a Rust actor.

Start the Rust node in one terminal:

    cargo run --example inventory

It prints a seed address. In another terminal:

    python examples/call_rust.py <seed address>
"""

import asyncio
import sys

import murmer


# ANCHOR: call
async def restock(system: murmer.System) -> None:
    inventory = await system.wait_for("inventory")
    print("mugs:", await inventory.add("mug", 3))
    print("mugs:", await inventory.take(item="mug", count=1))
    try:
        await inventory.take("mug", 5)
    except murmer.HandlerError as err:
        print("couldn't take 5:", err.error)
# ANCHOR_END: call


async def main(seed: str) -> None:
    async with await murmer.System.clustered(
        name="python", cookie="inventory-demo", seeds=[seed], ephemeral_key=True
    ) as system:
        await restock(system)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    asyncio.run(main(sys.argv[1]))
