# Python

You can write murmer actors in Python. Each actor is a plain Python class. The networking, membership and registry underneath are the same Rust code the rest of this book describes.

> **Python and Rust actors can't call each other yet.** You can only call a Python
> actor from Python. Read [what doesn't work yet](#what-doesnt-work-yet) before you
> build on this.

## Install it

You need Python 3.10 or newer.

```sh
pip install murmer
```

There are wheels for macOS, for Linux on x86-64 and ARM64, and for Windows on x86-64. Anywhere else, pip builds the package from source, so you need [Rust](https://rustup.rs) too.

If you want to work on the package itself, the [murmer-py README](https://github.com/paxsonsa/murmer-rs/tree/main/murmer-py#work-on-it) covers that.

## Your first actor

```python
{{#include ../../murmer-py/examples/counter.py}}
```

Run it and it prints `5`, then `6`.

An actor keeps its state on `self`. Other code can only call the methods you mark with `@murmer.handler`. The actor handles one message at a time, so two callers never race on `self.count`.

`system.start` returns an `Endpoint`. Calling `await counter.increment(5)` sends a message to the actor and waits for the reply. If you have the handler's name as a string, `await counter.ask("increment", 5)` does the same thing.

The first argument to `start` is the actor's [label](./discovery.md). `system.lookup("counter/main")` returns the endpoint for a label, or `None` if there's no such actor.

Create the system from inside a running event loop, like `main` does here. You get a `RuntimeError` if you don't.

You don't have to inherit from `murmer.Actor`. If you do, the system sets `self.ctx` when it starts the actor, and that gives you `label`, `node_id`, `system` and `stop()`.

## Two nodes

Use `System.clustered` in place of `System.local`. The actor code stays the same.

```python
system = await murmer.System.clustered(
    name="server",
    cookie="my-cluster-secret",
    listen="0.0.0.0:7100",
    advertise="192.168.1.5:7100",  # where other machines reach this one
)
system.start("counter/main", Counter())
print(system.seed_addr)  # <endpoint id>@192.168.1.5:7100
```

The other machine joins with that seed address and calls the actor by its label:

```python
system = await murmer.System.clustered(
    name="client",
    cookie="my-cluster-secret",
    listen="0.0.0.0:7100",
    advertise="192.168.1.6:7100",
    seeds=[seed_addr],
)
counter = await system.wait_for("counter/main")
print(await counter.increment())
```

Use `wait_for` after you join, because the node has to hear about the actor first. It gives up with a `TimeoutError` after 10 seconds, or after the `timeout` you pass.

Nodes ask each other for new actors when they connect, and then every 5 seconds. If you start an actor on a node that has already joined, the other nodes can take up to 5 seconds to see it.

To try this on one machine, clone the repo and run the `cluster_counter.py` example in two terminals:

```sh
cd murmer-py
uv sync
uv run python examples/cluster_counter.py serve

# In the other terminal, with the address the first one printed:
uv run python examples/cluster_counter.py call <seed address>
```

These are the arguments `System.clustered` takes. Only `cookie` is required.

| Argument | What it's for |
|---|---|
| `cookie` | The cluster's shared secret. Every node needs the same one. |
| `listen` | The address to listen on. The default is `127.0.0.1:0`, a free port that only this machine can reach. |
| `advertise` | The address other nodes use to reach this one. Set it if you listen on `0.0.0.0`. |
| `seeds` | Nodes to join through, as a list of `seed_addr` strings. |
| `mdns` | A service name. Nodes on the same local network that use the same name find each other without seeds. |
| `key_path` | The file that holds this node's [identity key](./administration.md#node-identity-keys). The default is `./murmer-node.key`. |
| `ephemeral_key` | Set it to `True` to get a new identity on every start, with no key file. |
| `allowlist` | A file that lists the nodes allowed to connect. See [the allowlist](./administration.md#the-allowlist). |
| `name` | A name for the node. |
| `codec` | How to encode values. See [what you can send](#what-you-can-send). |

> Two nodes that use the same key file look like one node to the cluster. That's easy
> to do by accident, because the default path is relative to where you start Python. Give
> each node its own `key_path`, or use `ephemeral_key=True`.

## Calling an actor from another actor

A handler that awaits something has to be `async def`. Here a greeter asks a counter for the next number. The counter can be on any node.

```python
{{#include ../../murmer-py/examples/greeter.py:actors}}
```

`examples/greeter.py` runs this with the two actors on different nodes.

Async handlers run on the event loop you created the system on. Regular handlers run on a worker thread, so a slow one doesn't block your event loop, but it can't await anything.

When your program exits, Python waits for regular handlers that are still running, the same way it does for `asyncio.to_thread`. Async handlers get cut off, and asyncio may print a warning about them.

### Don't make an actor wait for itself

An actor can't start a new message until it finishes the current one. If a handler awaits a call to its own actor, it waits forever.

Don't do this:

```python
{{#include ../../murmer-py/examples/waiting.py:self_dont}}
```

Do this. A handler is still a normal method, so call it directly:

```python
{{#include ../../murmer-py/examples/waiting.py:self_do}}
```

Two actors get stuck the same way if each one waits for the other.

Don't do this:

```python
{{#include ../../murmer-py/examples/waiting.py:pair_dont}}
```

Do this. Put what the other actor needs in the message, so it doesn't have to call back:

```python
{{#include ../../murmer-py/examples/waiting.py:pair_do}}
```

`examples/waiting.py` runs all four.

## CPU-heavy work

Most programs can skip this section. Start your actors with `system.start` and you're done.

It matters when a handler keeps a CPU core busy for a while. An actor handles one message at a time, so you need more than one actor to do work in parallel. Python also runs only one thread of Python code at a time in each process, so sometimes you need more than one process too. It depends on what the handler does:

| What the handler does | What to do |
|---|---|
| Waits on a network, a disk or a database | Start more actors in the same process. |
| Does heavy work in a library that releases Python's lock (the GIL), like a lot of NumPy | Start more actors in the same process, and use regular `def` handlers. |
| Does heavy work in Python code | Start each actor in its own process. |

The `def` in the second row matters. Regular handlers run on worker threads, so they can run at the same time once the library lets go of the lock. Async handlers all share your event loop's thread, so heavy work in one holds up everything else on the loop. I timed four big NumPy sorts on my Mac. Going from one actor to four made them 3.8 times faster with `def` handlers and no faster with `async def`.

### Spreading work across processes

This is for the last row of the table. Each worker runs in its own process, and the cluster connects them.

You have to start the worker processes yourself for now, and decide which worker gets which job. Rust has a [router](./discovery.md#routing) that picks the worker for you, but you can't use it from Python yet.

`examples/worker_pool.py` does this to count primes. Each worker process joins the cluster and starts one actor:

```python
{{#include ../../murmer-py/examples/worker_pool.py:worker}}
```

The main process gives each worker a chunk of numbers, and another one when it finishes:

```python
{{#include ../../murmer-py/examples/worker_pool.py:pool}}
```

On my Mac, counting the primes below 2,000,000 takes 8.5 seconds with one worker and 2.6 seconds with four.

The example starts its workers on the same machine. `run_pool` only knows their labels, so it works the same if you start them on other machines.

## Errors

| Exception | What happened |
|---|---|
| `murmer.HandlerError` | The handler raised. `type_name`, `message` and `traceback` describe the original exception as text. |
| `murmer.UnknownHandler` | The actor has no handler with that name. |
| `murmer.ActorUnavailable` | The actor has stopped, or its node is gone. |
| `murmer.MurmerError` | The base class for the others. You get it directly if the connection breaks or a remote actor stops while you're calling it. |

To catch every way of losing an actor, catch `HandlerError` first and then `MurmerError`:

```python
try:
    count = await counter.increment()
except murmer.HandlerError as err:
    print("the handler raised", err.type_name, err.message)
except murmer.MurmerError as err:
    print("couldn't reach the counter:", err)
```

An actor keeps running after its handler raises. That's different from Rust, where a panic stops the actor and [supervision](./supervision.md) takes over.

If a node dies, calls that are waiting on it fail after about 5 seconds. A call has no timeout of its own, so wrap it in `asyncio.wait_for` if you need one.

murmer doesn't retry anything for you. When a connection breaks you can't tell whether the handler ran, so only retry calls that are safe to run twice.

## What you can send

By default murmer encodes arguments and return values as JSON. They have to be JSON types, and a tuple arrives as a list.

`PickleCodec` sends any Python object that pickle can handle:

```python
system = murmer.System.local(codec=murmer.PickleCodec())
```

Unpickling runs code the sender picked, so only use it if you trust every node in the cluster. All the nodes have to use the same codec.

You can write your own. A codec is any object with `dumps(obj) -> bytes` and `loads(data) -> obj`.

murmer encodes local calls too. It's slower, but a handler gets the same values whether its caller is in the same process or on another machine.

## Keeping an actor on one node

Other nodes can see and call your actors by default. Pass `visibility="private"` to `start` to keep one on its own node:

```python
system.start("node/cache", Cache(), visibility="private")
```

There's also `"public"`, which shows an actor to [edge clients](./edge-clients.md). There's no Python edge client, so you don't need it yet.

## Logs

The Rust side doesn't log anything unless you ask it to. Call this once, before you create a system:

```python
murmer.init_logging("info")
```

It takes the same filters as `tracing`, so `"warn,murmer::cluster=debug"` works too.

## What doesn't work yet

- Python actors can't call Rust actors, and Rust actors can't call Python ones. They encode messages differently.
- There's no edge client. A Python program has to join the cluster as a full node.
- There are no restart policies. If a Python actor stops, it stays stopped.
- `watch`, reception keys, listings and routers aren't available from Python.
- `lookup` doesn't check types. It returns whatever Python actor has that label.
