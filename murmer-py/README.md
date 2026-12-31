# murmer for Python

Python bindings for murmer. You write actors as plain Python classes and run them on a murmer cluster. The networking, membership and registry are the same Rust code the `murmer` crate uses.

Python and Rust actors can call each other. It's still early, and the book lists [what doesn't work yet](https://paxsonsa.github.io/murmer-rs/python.html#what-doesnt-work-yet).

## Install it

You need Python 3.10 or newer.

```sh
pip install murmer
```

If there's no wheel for your platform, pip builds it from source and you need [Rust](https://rustup.rs) too. To install the latest code from `main`, run this:

```sh
pip install "murmer @ git+https://github.com/paxsonsa/murmer-rs#subdirectory=murmer-py"
```

If you have the repo checked out, `pip install ./murmer-py` installs that.

## An actor

```python
import asyncio
import murmer

class Counter(murmer.Actor):
    def __init__(self):
        self.count = 0

    @murmer.handler
    def increment(self, amount: int = 1) -> int:
        self.count += amount
        return self.count

async def main():
    system = murmer.System.local()
    counter = system.start("counter/main", Counter())
    print(await counter.increment(5))   # 5

asyncio.run(main())
```

The [Python chapter](https://paxsonsa.github.io/murmer-rs/python.html) of the book covers clusters, clients, async handlers, actors in their own process, errors and the rest. There are scripts you can run in [`examples/`](https://github.com/paxsonsa/murmer-rs/tree/main/murmer-py/examples).

## Work on it

I use [uv](https://docs.astral.sh/uv/) for this. `uv sync` builds the extension and installs the test tools.

```sh
cd murmer-py
uv sync
uv run pytest
```

The tests also build and start the Rust programs in `examples/` and `tests/`, so the first run takes a while.

`uv run` rebuilds the extension first if any of the Rust code changed, including the `murmer` crate itself.

`uv build` puts a source package and a wheel in `dist/`. The wheel works on Python 3.10 and newer, on the same kind of machine you built it on. CI builds wheels for Linux, macOS and Windows when a pull request touches `murmer-py`, and you can download them from the "Python wheels" run.

`murmer-py` is not part of the cargo workspace. It is a Python extension module, so [maturin](https://www.maturin.rs) builds it and `cargo build --workspace` leaves it alone.

## How it works

murmer identifies actors by their Rust type. One Rust actor type, `PyActor`, hosts every Python actor. It has a single message that carries a handler name and a payload of bytes. It's a normal murmer message, so Python actors use the same mailbox, supervisor, QUIC streams and registry replication as Rust actors.

Any other type is a Rust actor. The extension doesn't have those types, so it calls their handlers by name and sends the arguments as MessagePack. `#[handlers]` generates the code that answers. Rust programs don't have `PyActor` either, so they call Python handlers the same way. The `untyped` module in the `murmer` crate explains the format.

I kept the Rust half small. It is `src/lib.rs`, plus `src/msgpack.rs` for converting values. The decorator, codecs, endpoint proxy and error types are plain Python in `python/murmer/__init__.py`. `start_process` is in `_process.py` next to it. It registers the actor in your process and passes the calls to the other one over a pipe, so the Rust side can't tell the difference.
