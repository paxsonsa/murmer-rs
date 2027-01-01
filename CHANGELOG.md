# Changelog

Notes for v0.4.1 and earlier are on the [releases page](https://github.com/paxsonsa/murmer-rs/releases).

## Unreleased

### Upgrading

- Update all your nodes and edge clients together. They can't connect to nodes on 0.7 or older. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))
- If you use mDNS without an allowlist on a network you share with others, change your cookie when you upgrade. Older nodes may have sent it to someone. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))
- `HandshakePayload` doesn't have a `cookie` field anymore. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))
- `ClusterError` has a new variant, `Refused`. I removed `CookieMismatch` and `ProtocolMismatch`, because nothing ever returned them. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))
- murmer uses `metrics` 0.25 now. If you use the `monitor` feature and also record your own metrics with the `metrics` crate, change yours to 0.25 too. With 0.24 your code still compiles, but your own metrics are missing from the Prometheus page. ([#114](https://github.com/paxsonsa/murmer-rs/pull/114))

### Fixed

- When a node can't connect to another one because of the cookie, the allowlist or the protocol version, it logs a warning with the reason. It used to log that at `debug`. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))

### Security

- Nodes don't send the cookie anymore. They used to send it to every node they dialed. With mDNS and no allowlist, anyone on your network could announce a node and get it. Now each node proves that it has the cookie, and the proof only works on that one connection. Someone could still use a proof to check their guesses, so make your cookie long and random. See [What the cookie is still for](https://paxsonsa.github.io/murmer-rs/administration.html#what-the-cookie-is-still-for). ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))
- A node doesn't decode anything from a peer until the peer has proved that it has the cookie. ([#118](https://github.com/paxsonsa/murmer-rs/pull/118))

## 0.7.0

Python can restart an actor when its process dies. This also fixes calls that waited forever, replies that got lost and several bugs in restart policies.

### Upgrading

- Change `murmer = "0.6"` to `murmer = "0.7"` in your `Cargo.toml`.
- You can upgrade from 0.6.1 one node at a time. If one of your nodes has more than 1,023 actors, update all the other nodes. A node on 0.6.1 can still lose the cluster, even if it never calls those actors. ([#110](https://github.com/paxsonsa/murmer-rs/pull/110))
- Python: `start_process` has its own `restart` argument now. If your actor's constructor takes a keyword argument called `restart`, it doesn't get it anymore. Rename it, or pass it by position. ([#99](https://github.com/paxsonsa/murmer-rs/pull/99))
- If your code builds a `DispatchRequest`, use `DispatchRequest::new(invocation, respond_to)`. Its `respond_to` field is private now. ([#105](https://github.com/paxsonsa/murmer-rs/pull/105))
- `ClusterMembership`, `FocaRuntime` and `TimerEvent` in `murmer::cluster::membership` are private now. You couldn't get them from a running system, so I doubt anyone used them. `ClusterEvent` is still public. ([#108](https://github.com/paxsonsa/murmer-rs/pull/108))
- murmer uses foca 2.0 and rand 0.10 now. ([#107](https://github.com/paxsonsa/murmer-rs/pull/107))
- A simulator seed can give a different run than it did before, because of the new rand. The same seed still gives the same run every time. ([#107](https://github.com/paxsonsa/murmer-rs/pull/107))
- Edge clients in Rust: dropping a `MurmerClient` disconnects it now, so keep it for as long as you use the endpoints you got from it. `ClientOptions` has a new field, `secret_key`. If your code lists every field, add it or end with `..Default::default()`. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))

### Added

- Python: `start_process(..., restart=True)` starts a new process when an actor's process dies. The label, the groups and the endpoints keep working on every node. The state is lost, and so is the call it was working on. murmer gives up if it dies again after 5 restarts in a row. See [Restarting an actor that crashed](https://paxsonsa.github.io/murmer-rs/python.html#restarting-an-actor-that-crashed) in the book. ([#99](https://github.com/paxsonsa/murmer-rs/pull/99))
- Rust: `start_public_with_config` and `start_private_with_config` start a public or private actor with a restart policy. Before, every actor that could restart was internal. ([#100](https://github.com/paxsonsa/murmer-rs/pull/100))
- Rust: an edge client can have its own key, so you can put it on a node's allowlist. Before, it made a new key every time. `client.closed()` waits until the connection is lost, so your program can connect again. See [Edge Clients](https://paxsonsa.github.io/murmer-rs/edge-clients.html). ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))

### Fixed

The first two are for Rust and Python. The rest are only in Rust.

- If a node had more than 1,023 actors, calls to some of them from another node never finished. It could also split the cluster, because the calling node stopped answering the others and they dropped it. murmer opened a stream for every actor it heard about, and a node only allows 1,024 from each peer. Now it opens one when you first call an actor, so it only matters how many different actors you call. A call that can't get a stream fails after 5 seconds and tells you which setting to raise. The nodes that make the calls need this version. ([#110](https://github.com/paxsonsa/murmer-rs/pull/110))
- A call could wait forever if its actor ended before it got to it. That happened to a call from another node when the actor crashed. On the same node it was rare, because the call had to arrive just as the actor stopped. Now the call fails, and in Python it raises `ActorUnavailable`. The node that runs the actor needs this version. ([#102](https://github.com/paxsonsa/murmer-rs/pull/102))
- `ctx.reply()` and `ctx.forward()` only worked for typed calls on the same node. If the call came from another node, or was made by name, the caller got whatever the handler returned, which is only a placeholder when you use these. `ctx.reply_sender()` crashed the actor. All three now work for every caller, and [Replying later](https://paxsonsa.github.io/murmer-rs/actors-and-messages.html#replying-later) in the book explains them. The node that runs the actor needs this version. ([#105](https://github.com/paxsonsa/murmer-rs/pull/105))
- An actor with a restart policy stayed gone for good if it panicked in `on_actor_terminated`, or if its `ActorFactory` panicked while making the replacement. Both now count as a crash, so the policy decides. If it happens in `on_actor_terminated`, watchers on the same node now get `Panicked`. They used to get `Stopped`. ([#106](https://github.com/paxsonsa/murmer-rs/pull/106))
- The `murmer_actors_active` metric went down when an actor crashed, but not up again when it restarted. It also stayed one too high if you started an actor with a label that an actor on another node had. ([#106](https://github.com/paxsonsa/murmer-rs/pull/106))
- When a restart policy gives up on an actor, its watchers on the same node now get `RestartLimitExceeded`, like the docs say. They used to get another `Panicked`. Watchers on other nodes still get `Stopped`. ([#102](https://github.com/paxsonsa/murmer-rs/pull/102))
- If you started an actor with a label that another actor on the same node had, both disappeared from the registry. Now the new one replaces the old one. This also happened if the old one had crashed and was waiting to restart. ([#100](https://github.com/paxsonsa/murmer-rs/pull/100))
- If you stopped an actor that had crashed and was waiting to restart, it came back anyway. Now it stays stopped, unless its policy is `Permanent`. ([#100](https://github.com/paxsonsa/murmer-rs/pull/100))
- The delay before a restart never went back down, so an actor that crashes every ten minutes ended up waiting 30 seconds each time. Now the delay starts over once the actor has run for a whole `window` without crashing. ([#100](https://github.com/paxsonsa/murmer-rs/pull/100))
- `MurmerClient::connect` returned before the client had the list of actors, so a `lookup` right after it found nothing. Now it waits for the list. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))
- `lookup_wait` on an edge client could return an actor that had stopped, even if a new one had taken its place. Now it asks the node first. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))
- An edge client didn't notice when it lost its connection. `is_connected` stayed `true` and `lookup` kept returning actors that it couldn't reach. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))
- A node kept some memory for every edge client that had ever connected, until you restarted the node. This one matters for Python nodes too, if Rust clients connect to them. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))
- When a node refuses a connection, the error says if the cookie is wrong or the key isn't on the allowlist. It used to say `connection lost`. ([#111](https://github.com/paxsonsa/murmer-rs/pull/111))

## 0.6.1

These are security fixes, so update every node. The first bug matters most, because using it only takes a network connection to a node.

### Upgrading

- You can upgrade from 0.6.0 one node at a time.
- Two internal parts of the Rust API changed. `run_control_stream_reader` is private now, and `ClusterMembership.foca` has a different type.

### Security

- Anyone who could reach a node's port could crash it, even without the cookie. A message of about 10 bytes could claim to hold an exabyte of text, and the node tried to allocate that much. Nodes now limit how much memory a message can ask for. If you use an allowlist, only peers on the list could do this.
- An edge client could send commands that are meant for cluster members. It could stop your actors, start new ones and disconnect other nodes. Now it can only ask which public actors there are.
- A node could tell the others that a different node had left, and they disconnected it. Now a node can only say that about itself.
- If you removed more than 64 peers from the allowlist at once, some of them could stay connected.
- A node kept collecting data after a peer announced a message over the 4 MB limit, until it ran out of memory. Now it closes the stream, and calls waiting on that stream fail.
- A peer that connected but never finished the handshake could stay connected forever. Now it has 10 seconds.

## 0.6.0

Rust and Python actors can now call each other. Python also gets groups, and its actors can watch other actors.

### Upgrading

- Change `murmer = "0.5"` to `murmer = "0.6"` in your `Cargo.toml`. I didn't remove anything from the API.
- You can upgrade from 0.5.3 one node at a time. Calls between Rust and Python only work once both nodes are on 0.6.0.

### Added

- Python can call Rust actors. `system.lookup("inventory")` finds them like any other actor, and `await inventory.take("mug", 1)` calls the Rust handler named `take`. You don't have to change the Rust actor, but its node needs this version. See [Calling a Rust actor](https://paxsonsa.github.io/murmer-rs/python.html#calling-a-rust-actor) in the book. ([#92](https://github.com/paxsonsa/murmer-rs/pull/92))
- Rust can call Python actors. You describe the handlers with a `#[murmer::remote]` trait and find the actor with `lookup_as`. An exception comes back as a `SendError` with its message. The Python node needs this version too. See [Calling a Python actor from Rust](https://paxsonsa.github.io/murmer-rs/python.html#calling-a-python-actor-from-rust) in the book. ([#93](https://github.com/paxsonsa/murmer-rs/pull/93))
- Python has groups. Put actors in one with `system.check_in("resizer/0", "resizers")`, and `system.group("resizers").pick()` gives you the next one to call. A group covers the whole cluster and can have Python and Rust actors in it. See [Groups](https://paxsonsa.github.io/murmer-rs/python.html#groups) in the book. ([#97](https://github.com/paxsonsa/murmer-rs/pull/97))
- Python actors can watch other actors. After `self.ctx.watch("worker/1")`, murmer calls your `on_actor_terminated` method when that actor stops. ([#97](https://github.com/paxsonsa/murmer-rs/pull/97))
- In Rust, `system.group` follows a group whose members have different types or are written in Python. ([#97](https://github.com/paxsonsa/murmer-rs/pull/97))
- `lookup_untyped` finds an actor whose type your program doesn't have, so you can call its handlers by name. ([#92](https://github.com/paxsonsa/murmer-rs/pull/92))

### Changed

- Nodes used to ignore other nodes' actors if they didn't have the type. Now `has_entry` is true for those and you can `watch` them. `lookup` still only returns the type you ask for. ([#92](https://github.com/paxsonsa/murmer-rs/pull/92))
- `murmer` now needs the exact same version of `murmer-macros`. Before, updating only one of the two could leave you with code that didn't compile.

## 0.5.3

Both fixes are for actor groups in Rust. Python doesn't have groups yet, so that package is the same as 0.5.2 apart from the version number.

### Fixed

- Groups now work across a cluster. When you put an actor in a group with `check_in`, the other nodes never heard about it, so a `listing` or a `PoolRouter` only had actors from its own node. You can upgrade from 0.5.2 one node at a time. Nodes still on 0.5.2 won't see other nodes' groups or share their own. ([#89](https://github.com/paxsonsa/murmer-rs/pull/89))
- An actor that restarts goes back into its groups. It used to drop out for good, so a `PoolRouter` lost a worker every time one crashed. ([#90](https://github.com/paxsonsa/murmer-rs/pull/90))

## 0.5.2

The new feature here is for Python. In the Rust crates, only the docs changed.

### Added

- Python: `await system.start_process("report", ReportBuilder)` runs an actor in its own process. Use it for heavy work in Python code, so it can't slow the rest of your program down. ([#83](https://github.com/paxsonsa/murmer-rs/pull/83))
- There's a skill that teaches coding agents to use murmer, and a prompt you can paste to get one started. See [Coding Agents](https://paxsonsa.github.io/murmer-rs/coding-agents.html) in the book. ([#85](https://github.com/paxsonsa/murmer-rs/pull/85))

### Fixed

- The front page on docs.rs told you to install version 0.1. ([#84](https://github.com/paxsonsa/murmer-rs/pull/84))
- The book said a Rust handler has to return a value. It doesn't. ([#85](https://github.com/paxsonsa/murmer-rs/pull/85))

## 0.5.1

This release is all about Python. The Rust crates are the same as 0.5.0 apart from the version number.

### Added

- The Python package is on PyPI, so you can `pip install murmer`. There are wheels for Linux, macOS and Windows, and they work on Python 3.10 and newer. ([#77](https://github.com/paxsonsa/murmer-rs/pull/77), [#80](https://github.com/paxsonsa/murmer-rs/pull/80))
- You can build and test the Python package from a checkout with `uv`. ([#77](https://github.com/paxsonsa/murmer-rs/pull/77))
- The book has a Python chapter, and there are four more Python examples. ([#78](https://github.com/paxsonsa/murmer-rs/pull/78))

### Fixed

- On macOS 27, `import murmer` failed in Python if you installed the package with `pip install`. ([#77](https://github.com/paxsonsa/murmer-rs/pull/77))
- A Python program could crash on exit if calls were still running. It now waits for regular handlers to finish and then exits. ([#78](https://github.com/paxsonsa/murmer-rs/pull/78))

## 0.5.0

This includes everything since v0.4.1. The repo sat at 0.4.2 for a while, but that version was never released.

### Upgrading

- Upgrade every node in a cluster together. Older nodes announce other nodes' actors as their own, and that can send a 0.5 node to the wrong place.
- If a node listens on `0.0.0.0`, set `advertise` to an address the other nodes can reach. Two nodes that both leave it out can't connect to each other. You get a warning at startup.
- If an edge client calls actors on several nodes, connect it to the node that hosts them, or put a public actor on its node that calls the others.

### Added

- Python bindings, in `murmer-py`. You write actors in Python and call them across nodes the same way you would in Rust. There are no wheels yet, so you build it from source. ([#73](https://github.com/paxsonsa/murmer-rs/pull/73))

### Changed

- Every member of a cluster now connects to every other member as it joins. If a connection is missing, it tries again every 5 seconds. ([#74](https://github.com/paxsonsa/murmer-rs/pull/74))
- Edge clients only see public actors on the node they're connected to. They used to see the others too, but calling them failed. ([#74](https://github.com/paxsonsa/murmer-rs/pull/74))

### Fixed

These are in [#74](https://github.com/paxsonsa/murmer-rs/pull/74), except the last one, which is in [#76](https://github.com/paxsonsa/murmer-rs/pull/76).

- Calls failed if you joined the cluster through a different node than the one hosting the actor.
- A node could delete an actor that was still running on another node, if they shared a label.
- A stopped actor could stay visible on other nodes.
- Other nodes never heard about an actor again after its supervisor restarted it.
- A node's actors didn't come back after a dropped connection was restored.
- A node listening on port 0 told other nodes its port was 0.
- Visibility only hid actors from lookup. An edge client that knew the label could still call an internal or private actor, and so could another node with a private one. Nodes now refuse those calls.

### Security

- Updated `curve25519-dalek` (RUSTSEC-2026-0620), `ctutils` (RUSTSEC-2026-0385) and `url` (RUSTSEC-2026-0592). ([#72](https://github.com/paxsonsa/murmer-rs/pull/72))
- Updated `h2` (RUSTSEC-2026-0258) and `lru` (RUSTSEC-2026-0253). ([#51](https://github.com/paxsonsa/murmer-rs/pull/51))

These are all indirect dependencies. If your project has its own `Cargo.lock`, run `cargo update` to get them.

### Dependencies

- iroh 1.0.3 to 1.4.1
- foca 0.19.0 to 1.0.0
- mdns-sd 0.20.3 to 0.21.6
- tokio 1.53.1 to 1.54.1
- Smaller updates to rustls, syn, clap, thiserror, tokio-util, async-trait and futures-util
