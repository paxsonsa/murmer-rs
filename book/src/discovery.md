# Discovery

Murmer provides a unified actor discovery system through the **Receptionist** — a type-erased registry that handles registration, lookup, and subscription for both local and remote actors.

## Labels

Actors are identified by path-like labels: `"cache/user"`, `"worker/0"`, `"thumbnail/processor/3"`.

```rust,ignore
let ep = system.start("service/auth", AuthActor, AuthState::new());
let ep = system.lookup::<AuthActor>("service/auth").unwrap();
```

Labels serve as the primary routing key in the system:
- No two actors can have the same label in the clustered system.
- The path structure (`"group/subgroup/instance"`) enables hierarchical organization of actors.
- Wildcards can be used in subscriptions on the receptionist (e.g., subscribe to all actors under `"worker/*"`).
- Labels are only used for actor discovery and routing — they are a feature of the receptionist, not intrinsic to actors themselves.

## The Receptionist

The Receptionist is a special internal actor started with every actor system. It manages the lookup and registration of both local and remote actors.

When an actor is started, it registers itself with the receptionist. The receptionist maintains a mapping of labels and actor types to their corresponding endpoints. When you want to communicate with an actor, you query the receptionist with the actor type and label to receive an endpoint.

### Typed lookup

Lookups are type-safe — you specify the actor type and get back a typed endpoint:

```rust,ignore
// Returns Option<Endpoint<AuthActor>>
let endpoint = system.lookup::<AuthActor>("service/auth");
```

If the label doesn't exist or the type doesn't match, `None` is returned. For remote actors, the receptionist returns an endpoint that transparently handles connection management when accessed.

### Calling an actor without its type

A node can see actors whose type it doesn't have, because another program in the cluster defines them. `lookup` can't return those. Describe the handlers with a trait and use `lookup_as`:

```rust,ignore
#[murmer::remote]
trait Inventory {
    fn add(item: &str, count: u32) -> u32;
}

let inventory = system.lookup_as::<Inventory>("inventory").unwrap();
let count = inventory.add("mug", 3).await?;
```

This is how you [call a Python actor](./python.md#calling-a-python-actor-from-rust). `lookup_as` can't check that the actor has these handlers, so a wrong trait only shows up as an error when you make a call. If you do have the type, use `lookup`. The compiler checks those calls, and they're smaller on the wire.

If you don't know the handlers until your program runs, use `lookup_untyped`. You pass the handler's name as a string, and you encode the arguments and the reply as [MessagePack](https://msgpack.org) yourself:

```rust,ignore
let inventory = system.lookup_untyped("inventory").unwrap();
let reply = inventory.call("add", rmp_serde::to_vec(&("mug", 3))?).await?;
let count: u32 = rmp_serde::from_slice(&reply)?;
```

This is how [Python calls Rust actors](./python.md#calling-a-rust-actor).

### State observation

When an actor is registered, the receptionist becomes an observer of its state. If the actor stops or crashes, the receptionist is notified and removes the actor from its registry. This ensures the receptionist always has an up-to-date view of the actors in the system.

If an actor restarts (via [supervision](./supervision.md)), the receptionist is notified but the actor remains available — the state is non-negative (alive or restarting, not dead).

## Reception keys and listings

Group actors by type and subscribe to changes:

```rust,ignore
let worker_key = ReceptionKey::<Worker>::new("workers");

// Check actors into the group
receptionist.check_in("worker/0", worker_key.clone());
receptionist.check_in("worker/1", worker_key.clone());

// Subscribe — get existing actors immediately + live updates
let mut listing = receptionist.listing(worker_key);
while let Some(endpoint) = listing.next().await {
    endpoint.send(Work { task: "process".into() }).await?;
}
```

A `Listing<A>` is an async stream that yields endpoints as actors register and deregister against a `ReceptionKey`. It provides both backfill (existing actors) and live updates (new registrations), making it ideal for dynamic pool management.

A group covers the whole cluster. Check an actor in on the node that runs it, and listings on every other node pick it up the next time they sync, which can take up to 5 seconds. When the actor stops or its node goes away, it leaves the group on every node. A private actor's groups stay on its own node.

### Groups with different types

A listing only has actors of one type. Use `group` if the members have different types, or if your program doesn't have their types because they're written in Python. Describe the handlers they have in common with a trait:

```rust,ignore
#[murmer::remote]
trait Embedder {
    fn embed(text: &str) -> Vec<f32>;
}

let embedders = system.group::<Embedder>("embedders");
let embedder = embedders.pick().ok_or("no embedders yet")?;
let vector = embedder.embed("hello").await?;
```

`pick` returns the next member. They take turns, and the first one is random. `members` returns all of them. Create the group once and keep it, because it stays up to date by itself.

The group has every actor that checked in under that name. A Rust actor joins with `check_in` and a `ReceptionKey` for its own type. A Python actor joins with [`system.check_in`](./python.md#groups).

If all the members have a type your program knows, use a `PoolRouter`. The compiler checks those calls.

## Lifecycle events

Subscribe to all actor registrations and deregistrations across the system:

```rust,ignore
let mut events = receptionist.subscribe_events();
while let Some(event) = events.recv().await {
    match event {
        ActorEvent::Registered { label, actor_type } => { /* ... */ }
        ActorEvent::Deregistered { label, actor_type } => { /* ... */ }
    }
}
```

Other actors can subscribe to the receptionist to receive notifications about actors being added, removed, or updated. Subscriptions can be broad (all actor updates, useful for clustering) or specific (a particular actor type or label).

## Routing

Distribute messages across actor pools:

```rust,ignore
let router = Router::new(
    vec![ep1, ep2, ep3],
    RoutingStrategy::RoundRobin,
);

// Each send goes to the next endpoint in sequence
router.send(Increment { amount: 1 }).await?;

// Or broadcast to all
let results = router.broadcast(GetCount).await;
```

The `Router<A>` takes a set of endpoints and a `RoutingStrategy` to distribute messages. Current strategies include round-robin and broadcast.

## How discovery works across nodes

When running in [clustered mode](./clustering.md), the receptionist automatically synchronizes actor registrations across nodes:

<p align="center">
  <img src="diagram-discovery.svg" alt="Cross-node discovery: register → replicate → lookup → proxy endpoint → QUIC" style="width:100%">
</p>

1. A local actor registers with its node's receptionist.
2. The node adds a `Register` operation to its log, and the nodes connected to it pull the change.
3. Remote nodes register the actor in their local receptionists with a lazy endpoint factory.
4. When a client looks up the remote actor, the endpoint factory creates a proxy that handles network transport.
5. If the actor's node fails, all remote registrations are cleaned up automatically.

This means `system.lookup::<MyActor>("some/label")` works identically whether the actor is local or on a remote node — the receptionist handles the difference transparently.
