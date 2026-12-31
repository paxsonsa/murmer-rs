---
name: murmer
description: Write actors with murmer, a distributed actor framework for Rust and Python. Use it when a project depends on murmer or the user asks for murmer actors, clusters, handlers, endpoints or supervision.
license: MIT OR Apache-2.0
---

# Using murmer

An actor is an object with its own state that handles one message at a time. You start it on a `System` under a label, and you get back an `Endpoint` to call it with. Calls look the same whether the actor is in this process or on another machine.

## Before you write code

1. Pick the language the project already uses. Rust and Python actors can call each other, so a project can use both.
2. Start with `System::local()` or `System.local()`. There's no networking to set up, and the actors don't change when you move to a cluster.
3. Only use a cluster if the user needs more than one machine or process.
4. Check which version of murmer is installed. If this file and the installed version disagree, go by the installed version and tell the user.

## Rust

```toml
[dependencies]
murmer = "0.7"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

```rust
use murmer::prelude::*;

#[derive(Debug)]
struct Counter;

struct CounterState {
    count: i64,
}

impl Actor for Counter {
    type State = CounterState;
}

#[handlers]
impl Counter {
    #[handler]
    fn increment(
        &mut self,
        _ctx: &ActorContext<Self>,
        state: &mut CounterState,
        amount: i64,
    ) -> i64 {
        state.count += amount;
        state.count
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let system = System::local();
    let counter = system.start("counter/main", Counter, CounterState { count: 0 });
    assert_eq!(counter.increment(5).await?, 5);

    let found = system
        .lookup::<Counter>("counter/main")
        .ok_or("no counter")?;
    assert_eq!(found.increment(1).await?, 6);
    Ok(())
}
```

Test actors the same way, inside `#[tokio::test]`.

Rules for handlers:

- Every handler takes `&mut self`, `ctx: &ActorContext<Self>` and `state: &mut YourState`, in that order, and then its arguments. Leaving out `ctx` doesn't compile, even if you don't use it.
- State that changes goes in the `State` struct. The actor struct is for configuration.
- Arguments have to be owned types, so `String` and not `&str`. Your own argument types need `Debug`, `Clone`, `Serialize` and `Deserialize`. Return types need `Serialize` and `Deserialize`.
- Use `async fn` if the handler awaits something.
- Don't name an argument `msg`, unless it's a type that derives `Message`. The macro treats that name differently.
- `#[handlers]` makes a struct for each handler, so `get_count` becomes `GetCount`. Two actors with a handler of the same name need to be in different modules.
- It also makes a trait called `CounterExt` with the methods you call on the endpoint. If the actor is in another module, import it: `use counter::CounterExt;`.

To call another actor from a handler, keep its endpoint in your state, or look it up with `ctx.receptionist().lookup::<Stock>("stock/main")`. If a handler returns a `Result`, the caller gets one inside another. The outer one says whether the call got through, and the inner one is yours:

```rust
use murmer::prelude::*;

#[derive(Debug)]
struct Stock;

impl Actor for Stock {
    type State = u32; // how many are left
}

#[handlers]
impl Stock {
    #[handler]
    fn take(&mut self, _ctx: &ActorContext<Self>, left: &mut u32, n: u32) -> Result<u32, String> {
        *left = left.checked_sub(n).ok_or(format!("only {left} left"))?;
        Ok(*left)
    }
}

#[derive(Debug)]
struct Orders;

struct OrdersState {
    stock: Endpoint<Stock>,
}

impl Actor for Orders {
    type State = OrdersState;
}

#[handlers]
impl Orders {
    #[handler]
    async fn place(&mut self, _ctx: &ActorContext<Self>, state: &mut OrdersState, n: u32) -> String {
        match state.stock.take(n).await {
            Ok(Ok(left)) => format!("ordered {n}, {left} left"),
            Ok(Err(reason)) => format!("rejected: {reason}"),
            Err(error) => format!("couldn't reach the stock actor: {error}"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let system = System::local();
    let stock = system.start("stock/main", Stock, 3);
    let orders = system.start("orders/main", Orders, OrdersState { stock });
    assert_eq!(orders.place(2).await?, "ordered 2, 1 left");
    assert_eq!(orders.place(2).await?, "rejected: only 1 left");
    Ok(())
}
```

A panic in a handler stops the actor, and by default it stays stopped. To restart it, use `system.start_with_policy(label, factory, RestartPolicy::Transient)`. The [supervision chapter](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/supervision.md) shows how to write the factory. The state starts over after a restart. For a public or private actor, use `start_public_with_config` or `start_private_with_config`, which need murmer 0.7.0 or newer.

## Python

It needs Python 3.10 or newer. Install it with `pip install murmer`, or add `murmer` to the project's dependencies.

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
    async with murmer.System.local() as system:
        counter = system.start("counter/main", Counter())
        assert await counter.increment(5) == 5
        assert await system.lookup("counter/main").increment() == 6


if __name__ == "__main__":
    asyncio.run(main())
```

Rules for handlers:

- Other code can only call methods marked `@murmer.handler`.
- Create the `System` inside a running event loop. It raises `RuntimeError` anywhere else.
- Use `async def` when the handler awaits something, like a call to another actor. Use plain `def` for calls that block, because an `async def` handler runs on your event loop and holds it up.
- Arguments and return values have to be JSON types unless you pass a different `codec`. A tuple arrives as a list. Every node needs the same codec.
- Inside an actor, get to other actors through `self.ctx.system`. Your class has to inherit from `murmer.Actor` for that.

To call a Rust actor, use its label and the Rust handler's name, like `await system.lookup("inventory").take("mug", 1)`. Pass the arguments all by position or all by name, not a mix. If the handler returns an `Err`, you get `murmer.HandlerError`, and its `error` attribute has the value from the `Err`. This needs murmer 0.6.0 or newer on both nodes.

To call a Python actor from Rust, describe its handlers with a trait. Leave out `self`, and give the parameters the same names as in Python. This also needs 0.6.0 or newer on both nodes.

```rust
use murmer::prelude::*;

#[murmer::remote]
trait Embedder {
    fn embed(text: &str) -> Vec<f32>;
}

async fn embed(system: &System) -> Result<Vec<f32>, SendError> {
    let embedder = system.lookup_as::<Embedder>("embedder").expect("not known here yet");
    embedder.embed("hello").await
}
```

If the Python handler raises, the call returns `SendError::RemoteError` with the exception's type and message.

If a handler raises, the caller gets `murmer.HandlerError` and the actor keeps running. If the actor is gone, the caller gets `murmer.ActorUnavailable`. Both are kinds of `murmer.MurmerError`.

If an actor does heavy work in Python code, give it its own process. Python runs one thread of Python code at a time, so in the same process it slows everything else down, even as a plain `def`, and several actors won't finish any sooner than one. This needs murmer 0.5.2 or newer. If you're stuck on an older one, run the actor in a separate program that joins the cluster.

```python
import asyncio

import murmer


class Primes(murmer.Actor):
    @murmer.handler
    def count_below(self, limit: int) -> int:
        return sum(all(n % d for d in range(2, int(n**0.5) + 1)) for n in range(2, limit))


async def main():
    async with murmer.System.local() as system:
        # Pass the class and its arguments, not an instance. It's a coroutine, so await it.
        primes = await system.start_process("primes", Primes)
        assert await primes.count_below(1000) == 168


if __name__ == "__main__":  # the new process imports this file, so this line is required
    asyncio.run(main())
```

Don't do that for actors that are quick or mostly wait. Each process costs about 16 MB, and calls to it take longer.

If the process dies, the actor is gone. To get it back, pass `restart=True` to `start_process`. It needs murmer 0.7.0 or newer. The new process runs the constructor again with the same arguments, so load everything there and don't count on the old state. The call it was working on raises `murmer.ActorUnavailable`, and murmer doesn't run it again. The label, groups and endpoints keep working, and other calls wait for the new process. If it dies again after 5 restarts in a row, murmer gives up.

To share work between actors, put them in a group. To find out when an actor stops, watch it. That's also how you replace one that `restart=True` can't bring back, like an actor on a node that died. Both need murmer 0.6.0 or newer.

```python
import asyncio

import murmer


class Worker(murmer.Actor):
    @murmer.handler
    def double(self, n: int) -> int:
        return 2 * n


class Supervisor(murmer.Actor):
    @murmer.handler
    def start_worker(self, label: str) -> None:
        self.ctx.system.start(label, Worker())
        self.ctx.system.check_in(label, "workers")
        self.ctx.watch(label)

    def on_actor_terminated(self, label: str) -> None:  # called once, after the worker stops
        self.start_worker(label)


async def main():
    async with murmer.System.local() as system:
        supervisor = system.start("supervisor", Supervisor())
        for n in range(3):
            await supervisor.start_worker(f"worker/{n}")

        workers = system.group("workers")  # create it once and keep it
        jobs = (workers.pick().double(n) for n in range(6))  # members take turns
        assert await asyncio.gather(*jobs) == [0, 2, 4, 6, 8, 10]
        assert len(workers.members) == 3


if __name__ == "__main__":
    asyncio.run(main())
```

Never `pick` from a group inside one of its own members. It can pick itself and then it waits forever. A group covers the whole cluster and can have Rust actors in it too. After joining a cluster, use `await workers.wait_for(3)` to wait for members on other nodes. In Rust, `system.group::<Embedder>("embedders").pick()` does the same with a `#[murmer::remote]` trait.

## More than one node

Nodes need the same cookie, which is the cluster's shared secret. Read it from the environment and never write it into the code. A new node joins through the address of a running one, which looks like `<endpoint id>@<host:port>`.

In Python, `system.seed_addr` gives you that address:

```python
import asyncio
import os

import murmer


class Greeter(murmer.Actor):
    @murmer.handler
    def greet(self, name: str) -> str:
        return f"hello {name} from {self.ctx.label}"


async def start_node(name: str, seeds: list[str]) -> murmer.System:
    return await murmer.System.clustered(
        name=name,
        cookie=os.environ["MURMER_COOKIE"],
        seeds=seeds,
        ephemeral_key=True,  # for a real node, use key_path=f"{name}.key"
    )


async def main():
    async with await start_node("a", []) as a:
        a.start("greeter/main", Greeter())
        async with await start_node("b", [a.seed_addr]) as b:
            greeter = await b.wait_for("greeter/main")
            assert await greeter.greet("ada") == "hello ada from greeter/main"


if __name__ == "__main__":
    asyncio.run(main())
```

In Rust, add `iroh = "1"` to read the address:

```rust,no_run
use murmer::cluster::config::ClusterConfig;
use murmer::prelude::*;
use std::{error::Error, net::SocketAddr, time::Duration};

/// `seed` is `<endpoint id>@<host:port>`, from `seed_addr`. The first node doesn't have one.
async fn start_node(name: &str, listen: &str, seed: Option<&str>) -> Result<System, Box<dyn Error>> {
    let mut config = ClusterConfig::builder()
        .name(name)
        .listen(listen.parse::<SocketAddr>()?)
        .cookie(std::env::var("MURMER_COOKIE")?)
        .key_path(format!("{name}.key"));
    if let Some(seed) = seed {
        let (id, addr) = seed.split_once('@').ok_or("a seed looks like <id>@<host:port>")?;
        let addr = iroh::TransportAddr::Ip(addr.parse()?);
        config = config.seed_nodes([iroh::EndpointAddr::from_parts(id.parse()?, [addr])]);
    }
    Ok(System::clustered_auto(config.build()?).await?)
}

/// What another node needs to join through this one. If you set `advertise`, use
/// that address in place of `local_addr`.
fn seed_addr(system: &System) -> Option<String> {
    Some(format!("{}@{}", system.endpoint_id()?, system.local_addr()?))
}

/// An actor on another node takes a few seconds to show up here.
async fn wait_for<A: Actor + 'static>(system: &System, label: &str) -> Option<Endpoint<A>> {
    for _ in 0..100 {
        if let Some(endpoint) = system.lookup::<A>(label) {
            return Some(endpoint);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    None
}
```

Call `system.shutdown().await` before the program ends, so the other nodes hear that this one left.

### Programs that only call actors

A web server or a script doesn't have to be a node. It can connect to one node as a client and call the public actors there. In Python that's `murmer.Client`, which needs a murmer newer than 0.7.0:

```python
import asyncio
import os

import murmer


class Greeter(murmer.Actor):
    @murmer.handler
    def greet(self, name: str) -> str:
        return f"hello {name}"


async def greet(address: str, name: str) -> str:
    cookie = os.environ["MURMER_COOKIE"]
    async with await murmer.Client.connect(address, cookie=cookie) as client:
        greeter = await client.wait_for("greeter/main")
        return await greeter.greet(name)


async def main():
    cookie = os.environ["MURMER_COOKIE"]
    async with await murmer.System.clustered(cookie=cookie, ephemeral_key=True) as system:
        system.start("greeter/main", Greeter(), visibility="public")
        assert await greet(system.seed_addr, "ada") == "hello ada"


if __name__ == "__main__":
    asyncio.run(main())
```

- Start the actor with `visibility="public"`, or `start_public` in Rust. Clients can't see any others.
- A client only reaches actors on the node it's connected to.
- Share one client in the whole process. Don't connect for every request.
- A client doesn't reconnect. In a program that keeps running, wait for `client.wait_closed()` in a loop and then connect again.

In Rust it's `MurmerClient`. The edge clients chapter below shows how to use it.

### Node keys and addresses

- **Every node needs its own key file.** The default is `./murmer-node.key`, so two nodes started in the same folder look like one node and the cluster breaks. Add `*.key` to `.gitignore`, because anyone who has the file can pretend to be that node.
- To reach a node from another machine, listen on `0.0.0.0:<port>` and set `advertise` to the address the others should use. `127.0.0.1` only works on one machine.
- An actor you start on a node that has already joined can take 5 seconds to show up on the others. Wait for it. Don't treat the first empty `lookup` as an error.
- In Rust, `lookup` only finds an actor if your program has that actor's type compiled in. For any other actor, use a `#[murmer::remote]` trait and `lookup_as`.

## Mistakes to avoid

- **An actor that waits for itself never finishes.** It can't start a new message until the current handler returns, so a handler that awaits a call to its own actor hangs. Call the method directly. Two actors that wait for each other hang the same way.
- **Calls don't time out.** Use `asyncio.wait_for` or `tokio::time::timeout` if the caller can't wait forever.
- **Don't retry blindly.** If the connection breaks, you can't tell whether the handler ran. Only retry calls that are safe to run twice.
- **Labels are unique in the whole cluster.** Use names like `worker/0` and `worker/1`, not `worker` twice.
- **One actor never does two things at once.** If you need work done in parallel, start several actors and share the calls between them. A slow handler also holds up the actor's other handlers, so something like `status` won't answer until it's done. To keep an actor responsive, start the slow part in the background, return right away, and let the caller ask for the result later.
- **Calls made at the same moment can arrive in any order.** If order matters, await one before you make the next.

## What murmer can't do

Don't try to build these around it without asking the user:

- Saving an actor's state. It's gone when the actor stops, so write it to a file or a database yourself.

## More detail

These are the book's source files, which are easier to read than the website:

- [Python](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/python.md), with [examples](https://github.com/paxsonsa/murmer-rs/tree/main/murmer-py/examples)
- [Actors and messages](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/actors-and-messages.md) in Rust, with [examples](https://github.com/paxsonsa/murmer-rs/tree/main/examples/src)
- [Finding actors](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/discovery.md), including groups and routers
- [Clustering](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/clustering.md) and [node keys](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/administration.md)
- [Edge clients](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/edge-clients.md), for programs that call a cluster without joining it
- [Testing a cluster in one process](https://raw.githubusercontent.com/paxsonsa/murmer-rs/main/book/src/simulation.md)
