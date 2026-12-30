"""Start a new process when an actor crashes: python examples/restarting.py"""

import asyncio
import os

import murmer


# The book's Python chapter shows this part. ANCHOR: restart
class Model(murmer.Actor):
    def __init__(self, name: str) -> None:
        self.name = name
        self.answers = 0

    @murmer.handler
    def answer(self, question: str) -> str:
        if question == "crash":
            os._exit(1)
        self.answers += 1
        return f"answer {self.answers} from {self.name}"


async def main() -> None:
    async with murmer.System.local() as system:
        model = await system.start_process("model", Model, "big-model", restart=True)
        for question in ("why?", "how?", "crash", "when?"):
            try:
                print(await model.answer(question))
            except murmer.ActorUnavailable as err:
                print("lost that one:", err)
# ANCHOR_END: restart


if __name__ == "__main__":
    asyncio.run(main())
