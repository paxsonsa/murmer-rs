"""Share work between the actors in a group: python examples/group.py"""

import asyncio

import murmer

IMAGES = [f"{n}.png" for n in range(6)]


# The book's Python chapter shows this part. ANCHOR: group
class Resizer(murmer.Actor):
    def __init__(self) -> None:
        self.count = 0

    @murmer.handler
    async def resize(self, image: str) -> str:
        await asyncio.sleep(0.01)  # the real work goes here
        self.count += 1
        return f"small-{image}"

    @murmer.handler
    def done(self) -> int:
        return self.count


async def main() -> None:
    async with murmer.System.local() as system:
        for n in range(2):
            system.start(f"resizer/{n}", Resizer())
            system.check_in(f"resizer/{n}", "resizers")

        resizers = system.group("resizers")
        small = await asyncio.gather(*(resizers.pick().resize(image) for image in IMAGES))
        print(f"resized {len(small)} images")
        for resizer in resizers.members:
            print(f"{resizer.label} did {await resizer.done()}")
# ANCHOR_END: group


if __name__ == "__main__":
    asyncio.run(main())
