"""Two ways to make an actor wait forever, and what to do instead.

    python examples/waiting.py

The stuck calls give up after a second, so the script finishes.
"""

import asyncio

import murmer


class Cart(murmer.Actor):
    def __init__(self):
        self.prices = [10, 20]

    @murmer.handler
    def total(self) -> int:
        return sum(self.prices)

    # The book's Python chapter shows this part. ANCHOR: self_dont
    @murmer.handler
    async def checkout_stuck(self) -> str:
        me = self.ctx.system.lookup(self.ctx.label)
        total = await me.total()  # can't start until checkout_stuck returns
        return f"paid {total}"
    # ANCHOR_END: self_dont

    # The book's Python chapter shows this part. ANCHOR: self_do
    @murmer.handler
    async def checkout(self) -> str:
        total = self.total()  # a plain method call, not a message
        return f"paid {total}"
    # ANCHOR_END: self_do


# The book's Python chapter shows this part. ANCHOR: pair_dont
class StuckOrder(murmer.Actor):
    @murmer.handler
    def item(self) -> str:
        return "lamp"

    @murmer.handler
    async def place(self) -> str:
        stock = self.ctx.system.lookup("stock")
        return await stock.reserve()


class StuckStock(murmer.Actor):
    @murmer.handler
    async def reserve(self) -> str:
        order = self.ctx.system.lookup("order")
        item = await order.item()  # the order is still busy with place()
        return f"reserved {item}"
# ANCHOR_END: pair_dont


# The book's Python chapter shows this part. ANCHOR: pair_do
class Order(murmer.Actor):
    @murmer.handler
    async def place(self) -> str:
        stock = self.ctx.system.lookup("stock")
        return await stock.reserve("lamp")  # send what the other actor needs


class Stock(murmer.Actor):
    @murmer.handler
    def reserve(self, item: str) -> str:
        return f"reserved {item}"
# ANCHOR_END: pair_do


async def attempt(name: str, call) -> None:
    try:
        print(f"{name}: {await asyncio.wait_for(call, timeout=1)}")
    except asyncio.TimeoutError:
        print(f"{name}: still waiting after 1 second")


async def main() -> None:
    # A stuck actor stays stuck, so every attempt gets its own system.
    await attempt("don't call yourself", murmer.System.local().start("cart", Cart()).checkout_stuck())
    await attempt("do", murmer.System.local().start("cart", Cart()).checkout())

    for name, order, stock in [
        ("don't wait on each other", StuckOrder(), StuckStock()),
        ("do", Order(), Stock()),
    ]:
        system = murmer.System.local()
        system.start("stock", stock)
        await attempt(name, system.start("order", order).place())


if __name__ == "__main__":
    asyncio.run(main())
