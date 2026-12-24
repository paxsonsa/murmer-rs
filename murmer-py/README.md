# murmer for Python

Python bindings for murmer. You write actors as plain Python classes and run them on a murmer cluster. The networking, membership and registry are the same Rust code the `murmer` crate uses.

This is a first cut. It covers Python actors talking to Python actors. See [What doesn't work yet](#what-doesnt-work-yet) before you build on it.

## Install it

It isn't on PyPI yet, so pip builds it from source. You need [Rust](https://rustup.rs) and Python 3.10 or newer. The build takes a minute or two.

```sh
pip install "murmer @ git+https://github.com/paxsonsa/murmer-rs#subdirectory=murmer-py"
```

If you have the repo checked out, `pip install ./murmer-py` does the same thing.

## Work on it

I use [uv](https://docs.astral.sh/uv/) for this. `uv sync` builds the extension and installs the test tools.

```sh
cd murmer-py
uv sync
uv run pytest
```

`uv run` rebuilds the extension first if any of the Rust code changed, including the `murmer` crate itself.

`uv build` puts a source package and a wheel in `dist/`. The wheel works on Python 3.10 and newer, on the same kind of machine you built it on. CI builds wheels for Linux, macOS and Windows when a pull request touches `murmer-py`, and you can download them from the "Python wheels" run.

`murmer-py` is not part of the cargo workspace. It is a Python extension module, so [maturin](https://www.maturin.rs) builds it and `cargo build --workspace` leaves it alone.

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

State lives on `self`. Only methods marked `@murmer.handler` can be called through an endpoint. An actor handles one message at a time, so a handler never races another handler on the same actor.

`system.start` returns an `Endpoint`. `await endpoint.increment(5)` sends a message and waits for the reply. `endpoint.ask("increment", 5)` does the same thing if you have the method name as a string.

## A cluster

Start a node, and it prints an address other nodes can join through:

```python
system = await murmer.System.clustered(
    name="server", cookie="my-cluster-secret", listen="0.0.0.0:7100"
)
system.start("counter/main", Counter())
print(system.seed_addr)   # <endpoint_id>@<host:port>
```

Join from another process or machine and call the actor by its label:

```python
system = await murmer.System.clustered(
    name="client", cookie="my-cluster-secret", seeds=[seed_addr]
)
counter = await system.wait_for("counter/main")
print(await counter.increment())
```

The calling code is the same whether the actor is local or on another node. `examples/cluster_counter.py` is this as a runnable script.

A few things to know:

- `cookie` is the shared cluster secret. Every node needs the same one.
- A node's identity is a key file, `./murmer-node.key` by default. Two nodes that share a key file look like one node to the cluster. Give each node its own `key_path`, or pass `ephemeral_key=True` to get a new identity on every start.
- `allowlist="path/to/file"` turns on the endpoint id allowlist, the same one the Rust side uses.
- Nodes connect to each other as they join. If you listen on `0.0.0.0`, pass `advertise="host:port"` with an address the other nodes can reach.
- `mdns="service-name"` finds peers on the local network without seeds.
- `visibility="private"` on `start` keeps an actor on its own node. `"public"` also shows it to edge clients connected to that node.
- Registrations take a moment to reach other nodes. Use `await system.wait_for(label)` after joining. `system.lookup(label)` returns `None` until the registration arrives.

## Async handlers

A handler that needs to call another actor should be `async def`:

```python
class Greeter(murmer.Actor):
    @murmer.handler
    async def greet(self, name):
        counter = await self.ctx.system.wait_for("counter/main")
        n = await counter.increment()
        return f"hello {name}, you are caller {n}"
```

Async handlers run on your asyncio event loop. Sync handlers run on a worker thread. A slow one won't stall the cluster's networking, but it can't await anything.

The system sets `self.ctx` when it starts the actor. It has `label`, `node_id`, `system` and `stop()`.

## Errors

- `murmer.HandlerError` means the handler raised. You get the exception's type name, message and traceback as text. The actor keeps running. That is different from Rust murmer, where a panic stops the actor.
- `murmer.UnknownHandler` means the actor has no handler with that name.
- `murmer.ActorUnavailable` means the actor has stopped or its node can't be reached.
- `murmer.MurmerError` is the base class for all of them.

Nothing retries for you. A failed call raises, and what to do next is up to the caller.

## What goes over the wire

A codec turns arguments and return values into bytes. The default is JSON, so they have to be JSON types, and tuples come back as lists.

```python
system = murmer.System.local(codec=murmer.PickleCodec())
```

`PickleCodec` sends any Python object. Unpickling runs code picked by the sender, so only use it when you trust every node and every edge client that can reach your actors. Every node in a cluster has to use the same codec. You can write your own codec by giving an object `dumps` and `loads` methods.

The codec runs on local calls too. That costs something, but I'd rather a handler behave the same whether its caller is in the same process or not.

## Logs

The Rust side is silent unless you ask:

```python
murmer.init_logging("info")
murmer.init_logging("warn,murmer::cluster=debug")
```

## How it works

murmer identifies actors by their Rust type. One Rust actor type, `PyActor`, hosts every Python actor. It has a single message that carries a handler name and a payload of bytes. That message goes through murmer's normal `#[handlers]` macro, so Python actors use the same mailbox, supervisor, QUIC streams and registry replication as Rust actors. I didn't have to change anything in the `murmer` crate.

I kept the Rust half small. It is `src/lib.rs`. The decorator, codecs, endpoint proxy and error types are plain Python in `python/murmer/__init__.py`.

## What doesn't work yet

Missing from the bindings:

- Calling Rust actors from Python, or Python actors from Rust. Rust messages are bincode-encoded structs and there is no shared schema.
- Restart policies. A Python actor that stops stays stopped.
- `watch`, reception keys, listings, routers and timers.
- Typed lookups. Every Python actor has the same Rust type, so `lookup` returns whatever is registered under the label.
- `pip install murmer`. It isn't on PyPI, so you build from source.
