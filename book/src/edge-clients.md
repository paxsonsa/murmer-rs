# Edge Clients

Not everything that talks to a murmer cluster needs to be a cluster member. A REST API gateway, a CLI tool, a monitoring dashboard, or an integration test runner just needs to *call* actors — it doesn't need to run any, participate in SWIM gossip, or store a registry.

**Edge clients** fill that role. A `MurmerClient` connects to any cluster node, pulls the set of public actors, and exposes the same `Endpoint<A>` API you already know — without any of the cluster machinery behind it.

This chapter is about Rust. In Python, use [`murmer.Client`](./python.md#calling-actors-without-joining-the-cluster).

Like every connection in murmer, an edge client dials the server **by key**: you give it the server node's iroh endpoint address (its endpoint id plus a host:port hint), not a bare socket address. Get the server's endpoint id by running `murmer id` on it.

```rust,ignore
use murmer::MurmerClient;
use std::time::Duration;

// The server's endpoint address = its endpoint id + a host:port hint.
let server = iroh::EndpointAddr::from_parts(
    server_endpoint_id,                       // from `murmer id` on the server
    [iroh::TransportAddr::Ip("10.0.0.5:9000".parse()?)],
);

let client = MurmerClient::connect(server, "cluster-cookie").await?;
let ep = client.lookup::<UserService>("api/users").unwrap();
let user = ep.send(GetUser { id: 42 }).await?;
client.disconnect().await;
```

## Visibility: controlling what Edge clients see

Every actor has a **visibility** that controls who can look it up and call it. You set this at startup time on the server side:

```rust,ignore
// Public — visible to Edge clients and all cluster members
let api = system.start_public("api/users", UserService, state);

// Internal — visible to cluster members only (default)
let router = system.start("routing/shard-0", ShardRouter, state);

// Private — node-local only, never replicated
let metrics = system.start_private("node/metrics", MetricsCollector, state);
```

| Visibility | Edge clients of the actor's node | Cluster members | Replicated via OpLog |
|---|:---:|:---:|:---:|
| `Public` | ✓ | ✓ | ✓ |
| `Internal` (default) | ✗ | ✓ | ✓ |
| `Private` | ✗ | ✗ | ✗ |

To give a public or private actor a [restart policy](./supervision.md#configuration), use `start_public_with_config` or `start_private_with_config`.

`Private` is a zero-overhead choice: the actor is never written to the OpLog, never serialized, and never sent over the wire. Use it for utility actors that are purely node-local implementation details — connection managers, per-node caches, local metrics collectors.

Nodes check visibility on every call from another machine, so knowing an actor's label isn't enough to reach it. If a call is refused, the caller gets the same error as for an actor that doesn't exist, and the node logs a warning.

An edge client also can't start or stop actors, or change who is in the cluster. If it tries, the node logs a warning and stops reading its messages.

> A client tells the node that it's an edge client when it connects, and the node
> believes it. Someone with your cookie, and an allowed key if you use an allowlist,
> could connect as a full member and call `Internal` actors. They still couldn't call
> `Private` ones. To control who can connect at all, see
> [Administration](./administration.md).

## Connecting

An edge client connects to one node. It can look up and call the public actors that node hosts.

It doesn't see public actors on other nodes, because nodes don't forward calls for each other. Connect to the node that hosts the actor, or run a public actor on your gateway node that calls the others. That actor is a cluster member, so it can reach all of them.

```rust,ignore
// Short-lived: connect, call, disconnect. `server` is an iroh::EndpointAddr
// (endpoint id + host:port), built as shown above.
let client = MurmerClient::connect(server, "cluster-cookie").await?;
```

`connect` returns once the client has the node's list of public actors, so you can look them up right away. The cookie must be the same as the node's. If the node refuses the client, the error says whether it was the cookie or the allowlist. If nobody answers, you get `ClusterError::Timeout`.

Keep the client for as long as you use the endpoints you got from it. Dropping it disconnects it, and then calls to those endpoints fail.

### Keys and allowlists

A client makes a new key every time it connects. A node with an [enforced allowlist](./administration.md#the-allowlist) won't let that key in, so give the client one that stays the same:

```rust,ignore
use murmer::cluster::identity_key;
use murmer::{ClientOptions, MurmerClient};

let options = ClientOptions {
    secret_key: Some(identity_key::load_or_generate("client.key")?),
    ..Default::default()
};
let client = MurmerClient::connect_with_options(server, "cluster-cookie".into(), options).await?;
```

Run `murmer id --key client.key` and add the id it prints to the node's allowlist.

Two clients can't use the same key at once. When the second one connects, the node closes the first one's connection. If you run several processes, give each of them its own key.

### When the connection is lost

A client doesn't reconnect. Once the connection is lost, `is_connected` returns `false`, `lookup` returns `None` and calls fail. `closed` waits for that to happen, so a program that keeps running can connect again:

```rust,ignore
loop {
    match MurmerClient::connect(server.clone(), "cluster-cookie").await {
        Ok(client) => {
            // Look your actors up here, and start using them.
            client.closed().await;
            println!("lost the connection");
        }
        Err(e) => println!("can't connect: {e}"),
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
}
```

If the node shuts down, the client knows right away. If the node is killed or the network goes down, it takes about 30 seconds. You can set `max_idle_timeout_secs` in the `transport_tuning` of `ClientOptions` to find out sooner.

### Requirements

The server must be started with `System::clustered()` — Edge clients connect via QUIC and need a listening endpoint. `System::local()` has no network layer and cannot accept Edge client connections.

## Looking up actors

### `lookup`: instant, uses the list the client has

```rust,ignore
if let Some(ep) = client.lookup::<UserService>("api/users") {
    let user = ep.send(GetUser { id: 42 }).await?;
}
```

The list comes from the last time the client asked the node. That's when it connected, unless you use `lookup_wait` or set a `sync_interval`. So this can return `None` for a new actor, or give you one that has stopped since. Calls to an actor that has stopped fail.

### `lookup_wait`: waits until the actor appears

```rust,ignore
let ep = client
    .lookup_wait::<UserService>("api/users", Duration::from_secs(5))
    .await?;
```

Asks the node for its list first, and then again every 500 ms until the actor is there. If the actor was stopped and started again, you get the new one. Returns `ClusterError::Timeout` if the actor doesn't appear within the deadline, and `ClusterError::Connection` if the client has lost its connection.

### `lookup_as` and `lookup_as_wait`

These do the same, but for an actor that you describe with a [trait](./discovery.md#calling-an-actor-without-its-type). You need them to call a Python actor:

```rust,ignore
let embedder = client
    .lookup_as_wait::<Embedder>("embedder", Duration::from_secs(5))
    .await?;
```

### `group`: every public member on the node

```rust,ignore
let embedders = client.group::<Embedder>("embedders");
if let Some(embedder) = embedders.pick() {
    let vector = embedder.embed("hello".into()).await?;
}
```

This follows a [group](./discovery.md#groups-with-different-types), but only its public members on the node that the client is connected to. Like `lookup`, it uses the list the client has, so set a `sync_interval` if you keep the group.

## Usage patterns

### Pattern 1: Short-lived client (pull once)

Ideal for CLI tools, integration tests, and one-off queries. Pulls on connect, uses the snapshot, disconnects.

```rust,ignore
let client = MurmerClient::connect(addr, cookie).await?;

let ep = client.lookup::<UserService>("api/users").unwrap();
let result = ep.send(GetUser { id: 1 }).await?;

client.disconnect().await;
```

### Pattern 2: Long-lived gateway (periodic pull)

Ideal for REST/gRPC API servers, dashboards, and proxies. Use `sync_interval` to re-pull periodically and pick up new actor registrations as the cluster evolves.

```rust,ignore
use murmer::ClientOptions;

let client = MurmerClient::connect_with_options(
    addr,
    cookie.into(),
    ClientOptions {
        sync_interval: Some(Duration::from_secs(30)),
        ..Default::default()
    },
).await?;

// client.lookup() stays fresh — re-pulled every 30 seconds
```

### Pattern 3: Wait for a specific actor

Useful when you connect before the target actor is registered — for example, a gateway that starts before the cluster has finished placing its actors.

```rust,ignore
let ep = client
    .lookup_wait::<PaymentService>("payments/processor", Duration::from_secs(10))
    .await?;
```

## How sync works

Edge clients use **pull-based sync** — the server never pushes unsolicited updates. The client sends a `RegistrySyncRequest` with its current version vector; the server responds with only the delta (new public actor registrations since that version).

```text
Edge client                     Cluster node
    │                                │
    │── RegistrySyncRequest(vv) ────▶│
    │◀── RegistrySync(delta ops) ────│
    │                                │
    │  ... time passes ...           │
    │                                │
    │── RegistrySyncRequest(vv') ───▶│  (periodic or lookup_wait re-poll)
    │◀── RegistrySync(new ops) ──────│
```

After the first sync, subsequent pulls return only the delta — O(new ops), not O(all ops). 1000 idle Edge clients add near-zero server overhead: no SWIM membership, no server-initiated fan-out.

## Scalability characteristics

| Property | Behavior |
|---|---|
| SWIM membership | Edge clients are **not** added to SWIM — no failure detection overhead |
| Server-initiated sync | Skipped for Edge clients — they pull on their own schedule |
| Disconnect | Silent — no cluster alarm, no actor pruning, no SWIM event |
| Server state per client | Only its connection, until it disconnects |
| Wire overhead (idle) | Zero — the server never initiates contact |

## Full example

The [`edge_client`](https://github.com/paxsonsa/murmer-rs/blob/main/examples/src/edge_client.rs) example demonstrates all three patterns:

```sh
cargo test -p murmer-examples --bin edge_client
```

It covers:
1. Public actors visible to Edge clients, internal actors hidden
2. `lookup_wait` resolving when an actor registers after connect
3. Long-lived client with periodic `sync_interval`
