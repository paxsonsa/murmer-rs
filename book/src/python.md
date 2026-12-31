# Python

You can write murmer actors in Python. Each actor is a plain Python class. The networking, membership and registry underneath are the same Rust code the rest of this book describes.

Python actors can [call Rust actors](#calling-a-rust-actor), and Rust can [call Python ones](#calling-a-python-actor-from-rust).

> The Python package is still early. Read [what doesn't work yet](#what-doesnt-work-yet)
> before you build on it.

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

You don't have to inherit from `murmer.Actor`. If you do, the system sets `self.ctx` when it starts the actor, and that gives you `label`, `node_id`, `system`, `stop()` and [`watch()`](#watching-other-actors).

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

## Groups

Put actors that do the same job in a group, and share the work between them:

```python
{{#include ../../murmer-py/examples/group.py:group}}
```

That prints:

```text
resized 6 images
resizer/0 did 3
resizer/1 did 3
```

`check_in` puts an actor in a group. Call it on the node that runs the actor. The actor leaves when it stops.

`pick` returns the next member. They take turns, and the first one is random. It doesn't look at who's busy, so if some jobs take much longer than others, [hand out a new job when a worker is done](#spreading-work-across-processes) instead. If the group is empty, `pick` raises `ActorUnavailable`.

`members` is a list of everyone in the group right now. This calls all of them:

```python
counts = await asyncio.gather(*(resizer.done() for resizer in resizers.members))
```

A group covers the whole cluster. Any node can add its actors, and any node can call them. It can take 5 seconds until the other nodes hear about a new member, so wait for as many as you need:

```python
resizers = system.group("resizers")
await resizers.wait_for(4)  # TimeoutError if there aren't 4 after 10 seconds
```

Create the group once and keep it. It stays up to date by itself.

If the member you picked dies during the call, the call fails. murmer doesn't try another member for you.

An actor can pick itself if it's in the group. Then it [waits forever](#dont-make-an-actor-wait-for-itself), so keep the actor that hands out the work out of the group.

### Python and Rust actors in one group

A group can have actors with different classes, and [Rust actors](#calling-a-rust-actor) too. murmer doesn't check that they all have the handler you call.

Pass arguments that work for both languages. Rust wants them all by position or all by name. The Python members get them through your [codec](#what-you-can-send), so with the default one you can only use JSON types.

Rust can call the members of a group like this too. See [groups with different types](./discovery.md#groups-with-different-types).

## Watching other actors

An actor can find out when another one stops. This supervisor starts a new worker when the old one dies:

```python
{{#include ../../murmer-py/examples/watching.py:supervisor}}
```

The rest of the program finds the current worker through the group. `examples/watching.py` has all of it.

If you only want the same actor back, use [`restart=True`](#restarting-an-actor-that-crashed). It's less code, and other nodes can call the actor again right away. With a new label they can take 5 seconds to see it.

Call `self.ctx.watch(label)` for an actor on any node. When that actor stops, murmer calls your `on_actor_terminated` method with its label. It waits its turn like any other message, so it never runs in the middle of a handler.

You get one call for each `watch`. If there's no actor with that label, the call comes right away. That way you can't miss an actor that died just before you started to watch it.

If the actor's node goes away, that counts as stopped too. News from another node can take 5 seconds.

Nobody is waiting for a reply from `on_actor_terminated`, so if it raises, the exception goes to Python's `logging`.

## Calling actors without joining the cluster

A web server or a script often only needs to call actors, and it doesn't have to be a node for that. `murmer.Client` connects to one node and calls the actors there. You need a murmer newer than 0.7.0.

Clients only see public actors, so start the actor with `visibility="public"`:

```python
{{#include ../../murmer-py/examples/client.py:serve}}
```

The client needs that node's address and the cookie:

```python
{{#include ../../murmer-py/examples/client.py:greet}}
```

`examples/client.py` has both programs. With `ephemeral_key=True` the address changes every time the node starts. For a real node, use a `key_path` and a fixed port in `listen`.

`lookup` uses the list of actors that the client already has. The client asks the node for changes every 5 seconds. If the actor may have started after that, use `await client.wait_for(label)`, which asks the node first. `client.group(name)` gives you a [group](#groups) with its public members on that node.

A client can't reach actors on other nodes. Connect to the node that has the actor, or put a public actor on this node that calls the other one.

One client is enough for a whole process, because it can make many calls at once. Don't connect again for every web request.

### When the connection is lost

A client doesn't reconnect. Once it has lost its connection, calls raise `ActorUnavailable`, `lookup` returns `None` and you need a new client. If your program keeps running, connect in a loop:

```python
{{#include ../../murmer-py/examples/client.py:stay_connected}}
```

If the node shuts down, the client knows right away. If someone kills the node or the network goes down, it takes 10 to 13 seconds.

### When a client can't connect

`connect` raises `TimeoutError` if nobody answers within 10 seconds, or within the `timeout` you pass. If the node refuses the client, you get a `MurmerError` that says whether it was the cookie or the [allowlist](./administration.md#the-allowlist).

A client makes a new key every time, so it can't be on an allowlist. Pass `key_path="client.key"` to give it one that stays the same. murmer creates the file, and the error has the id to put on the list. Two clients can't use the same key at once, so every process needs its own file.

A client isn't a way to let in people you don't trust. Anyone who has the cookie can also [join as a full node](./edge-clients.md#visibility-controlling-what-edge-clients-see).

## Calling a Rust actor

You call a Rust actor the same way you call a Python one. This one keeps count of what's in stock:

```rust,ignore
{{#include ../../murmer-py/examples/inventory.rs:actor}}
```

It's a normal murmer actor. You don't have to change anything on the Rust side to call it from Python. Join its cluster and look it up by label:

```python
{{#include ../../murmer-py/examples/call_rust.py:call}}
```

That prints:

```text
mugs: 3
mugs: 2
couldn't take 5: only 2 left
```

To run it yourself, clone the repo and use two terminals:

```sh
cd murmer-py
cargo run --example inventory

# In the other terminal, with the address the first one printed:
uv run python examples/call_rust.py <seed address>
```

The node with the Rust actor needs murmer 0.6.0 or newer. On an older one, every call raises `UnknownHandler`.

### Arguments

Pass the arguments all by position or all by name. You can't mix them like you can with a Python actor, because Python doesn't know the order of the Rust parameters. If you pass them by name, you can leave out the ones that are an `Option`.

Some Rust handlers take a single message struct, in a parameter called `msg`. Pass that struct's fields as the arguments.

If the arguments don't fit, the handler doesn't run and you get a `HandlerError` with the reason, like `take(): invalid type: string "two", expected u32`. Its `type_name` is `"TypeError"`, which is also what a Python actor gives you.

### When a Rust handler fails

When a Rust handler returns an `Err`, the call raises a `HandlerError`. Its `type_name` is `"Err"`, and `error` is the value that was in the `Err`. When it returns `Ok`, you get the value that was in it.

A panic is different. It stops the actor, so you get a `MurmerError`. Later calls fail too, unless the Rust side [restarts it](./supervision.md).

## Calling a Python actor from Rust

This Python actor turns text into numbers:

```python
{{#include ../../murmer-py/examples/embedder.py:actor}}
```

In Rust, you describe it with a trait and look it up with `lookup_as`:

```rust,ignore
{{#include ../../murmer-py/examples/call_python.rs:call}}
```

That prints:

```text
vector: [0.0, 1.0, 0.0, 2.0, 0.0]
couldn't embed that: remote error: ValueError: nothing to embed
```

To run it yourself:

```sh
cd murmer-py
uv run python examples/embedder.py

# In the other terminal, with the address the first one printed:
cargo run --example call_python <seed address>
```

`#[murmer::remote]` turns the trait into a type named `Embedder`. Every function in it becomes an async method that returns a `Result`, like a call to any other actor. Leave out `self`, and only list the handlers you want to call.

The arguments go to Python by name. The names have to be the same as in the Python method, but the order doesn't matter. If a parameter has a default in Python, you can leave it out of the trait.

Rust can't check the trait against the Python class. If a name or a type is wrong, you find out when the call returns an error.

Both nodes need murmer 0.6.0 or newer.

### When a Python handler raises

The call returns `SendError::RemoteError` with the type and the message of the exception. The actor keeps running. The traceback goes to the Python node's log, so turn on [logs](#logs) there to see it.

### Testing without Python

A trait works for Rust actors too. In a test, start a small Rust actor that has the same handlers and give it the label your code looks for. `System::local()` is enough for that.

## How values convert

This is the same for calls in both directions:

| Rust | Python |
|---|---|
| Integers up to 64 bits | `int` |
| `f32`, `f64` | `float` |
| `bool` | `bool` |
| `String`, `char` | `str` |
| `None`, `()` | `None` |
| `Vec<u8>` | `bytes` |
| Other vectors, tuples, sets | `list` |
| Structs and maps | `dict` |
| Enums | The variant's name, like `"Dot"`. If it holds data, a `dict` like `{"Circle": {"radius": 2.0}}`. |
| IP addresses, UUIDs and other types that serde writes as text | `str` |

Python can also send a tuple where Rust wants a list. Python can't send anything else, like a dataclass. As an argument it raises a `TypeError` before the call is sent. As a return value, the Rust caller gets the error.

Watch out for empty byte vectors. serde can't tell an empty `Vec<u8>` from any other empty vector, so Python gets `[]` and not `b""`.

## CPU-heavy work

Most programs can skip this section. Start your actors with `system.start` and you're done.

It matters when a handler keeps a CPU core busy for a while. An actor handles one message at a time, so you need more than one actor to do work in parallel. Python also runs only one thread of Python code at a time in each process, so sometimes you need more than one process too. It depends on what the handler does:

| What the handler does | What to do |
|---|---|
| Waits on a network, a disk or a database | Start more actors in the same process. |
| Does heavy work in a library that releases Python's lock (the GIL), like a lot of NumPy | Start more actors in the same process, and use regular `def` handlers. |
| Does heavy work in Python code | Start each actor in its own process with `start_process`. |

The `def` in the second row matters. Regular handlers run on worker threads, so they can run at the same time once the library lets go of the lock. Async handlers all share your event loop's thread, so heavy work in one holds up everything else on the loop. I timed four big NumPy sorts on my Mac. Going from one actor to four made them 3.8 times faster with `def` handlers and no faster with `async def`.

### An actor in its own process

```python
report = await system.start_process("report", ReportBuilder, "a4")
print(await report.build())
```

Pass the class and its arguments. The new process creates the actor, so you can't hand it an instance like you do with `start`. After that you use it like any other actor. It keeps its state on `self`, other nodes can call it, and its handlers can call other actors through `self.ctx.system`.

A single job won't finish any sooner this way. What you get is a program that stays responsive while the job runs. With a heavy actor in the same process, a small call to a different actor took 27 ms on my Mac. With the heavy one in its own process, it took 0.14 ms.

It costs about 16 MB of memory and 55 ms to start each process. Calling the actor takes about twice as long, 0.14 ms where a normal call takes 0.07 ms. If your handlers are quick or mostly wait, stick with `system.start`.

A few things to know before you use it:

- Your script needs an `if __name__ == "__main__":` guard, because the new process imports it too.
- The class has to be importable from a file. You can't define it inside a function or in the REPL. The arguments have to work with pickle.
- The constructor and every handler run on the new process's main thread.
- If the constructor raises, `start_process` raises a `HandlerError`.
- If the process dies, the actor is gone and calls to it raise `ActorUnavailable`. You can ask for a [restart](#restarting-an-actor-that-crashed) instead.
- When you call `shutdown` or your program exits, a process that's still working gets 5 seconds to finish its call. Then murmer kills it.
- The actor can't start other actors or shut the system down.

### Restarting an actor that crashed

Pass `restart=True`, and murmer starts a new process when the old one dies:

```python
{{#include ../../murmer-py/examples/restarting.py:restart}}
```

That prints:

```text
answer 1 from big-model
answer 2 from big-model
lost that one: the process for 'model' exited with code 1
answer 1 from big-model
```

The new process creates the actor again from the same arguments. The old state is gone, so the count is back to 1. The label, the groups and every endpoint keep working, and other nodes don't notice the restart.

The call it was working on raises `ActorUnavailable`. The actor may have done half of that work, so murmer doesn't run it again. All the other calls wait for the new process.

The first restart comes after 0.1 seconds, and the delay doubles each time. If the process dies again after 5 restarts in a row, murmer gives up. Then the actor is gone, and the actors that [watch it](#watching-other-actors) find out. A process that stays up for a minute starts over with the count and the delay.

Every restart logs a warning with the reason, through Python's `logging`.

This only helps when the process dies, like in a segfault or when the system runs out of memory. An exception in a handler doesn't stop the actor, so there's nothing to restart. murmer also can't tell when a handler is stuck.

Before you use it:

- Load everything in the constructor. If you call a handler to set the actor up after `start_process`, nobody calls it for the new process.
- Stopping still works. After `system.stop`, `ctx.stop` or `shutdown` the actor stays stopped. Don't use `sys.exit()` in a handler for that, because it counts as a crash.
- If the constructor raises the first time, `start_process` raises like it always does. If it raises during a restart, the traceback goes to the log and it counts as another crash.
- murmer keeps the arguments and sends them again. If you change a list after you passed it, the new process gets the changed one.
- The new process imports your code again, so it picks up any edits you made since.
- The new process isn't watching anyone, even if the old one was.
- If your constructor has a parameter called `restart`, pass it by position.

### Spreading work across processes

To finish a big job sooner, split it between several actors that each have their own process. `examples/worker_pool.py` does this to count primes:

```python
{{#include ../../murmer-py/examples/worker_pool.py:worker}}
```

Each worker gets a chunk of numbers, and another one when it finishes:

```python
{{#include ../../murmer-py/examples/worker_pool.py:pool}}
```

On my Mac, counting the primes below 2,000,000 takes 7.9 seconds with one worker and 2.2 seconds with four.

`run_pool` only needs endpoints. If one machine isn't enough, start workers on other nodes, put them all in a [group](#groups), and pass `group.members` to `run_pool`.

## Errors

| Exception | What happened |
|---|---|
| `murmer.HandlerError` | The handler raised, or the constructor did in `start_process`. `type_name`, `message` and `traceback` describe the original exception as text. For a Rust actor, it [returned an `Err`](#when-a-rust-handler-fails). |
| `murmer.UnknownHandler` | The actor has no handler with that name. |
| `murmer.ActorUnavailable` | The actor has stopped, its own process died, or its node is gone. You also get it from `pick` if the group is empty, and from a [client](#calling-actors-without-joining-the-cluster) that lost its connection. If you started the actor with [`restart=True`](#restarting-an-actor-that-crashed), the next call can work again. |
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

If a node dies, calls that are waiting on it fail after about 5 seconds, or 10 to 13 seconds if a client made them. A call has no timeout of its own, so wrap it in `asyncio.wait_for` if you need one.

murmer doesn't retry anything for you. When a connection breaks you can't tell whether the handler ran, so only retry calls that are safe to run twice.

## What you can send

By default murmer encodes arguments and return values as JSON. They have to be JSON types, and a tuple arrives as a list.

`PickleCodec` sends any Python object that pickle can handle:

```python
system = murmer.System.local(codec=murmer.PickleCodec())
```

Unpickling runs code the sender picked, so only use it if you trust every node in the cluster and every client. All the Python nodes and clients have to use the same codec.

You can write your own. A codec is any object with `dumps(obj) -> bytes` and `loads(data) -> obj`.

murmer encodes local calls too. It's slower, but a handler gets the same values whether its caller is in the same process or on another machine.

Calls between Python and Rust don't use the codec. [How values convert](#how-values-convert) has the rules for those.

## Keeping an actor on one node

Other nodes can see and call your actors by default. Pass `visibility="private"` to `start` to keep one on its own node:

```python
system.start("node/cache", Cache(), visibility="private")
```

There's also `"public"`, which shows an actor to [clients](#calling-actors-without-joining-the-cluster) too.

## Logs

The Rust side doesn't log anything unless you ask it to. Call this once, before you create a system:

```python
murmer.init_logging("info")
```

It takes the same filters as `tracing`, so `"warn,murmer::cluster=debug"` works too.

## What doesn't work yet

- murmer can only [restart](#restarting-an-actor-that-crashed) an actor that has its own process, and only when that process dies. You can't ask for a restart when a handler raises.
- `lookup` doesn't check types. It returns whatever actor has that label.
