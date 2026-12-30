# Security

## Reporting a bug

Please don't open a public issue for a security bug. [Report it privately](https://github.com/paxsonsa/murmer-rs/security/advisories/new) instead. Only you and I can see that report.

Tell me which version you use and how to trigger the bug. A small program that shows it helps a lot. I maintain murmer on my own, so I can't promise how fast I'll answer.

## Supported versions

I fix security bugs in the newest release. Older versions don't get patches.

## What counts as a security bug

There are three kinds of peers, and murmer trusts each of them differently.

- **Strangers.** Someone without your cookie should only ever get their connection closed. The same goes for a key that isn't on your allowlist, if you use one. If they can crash a node or get data out of it, please report that. There is one exception I know about. If you use mDNS without an allowlist, a node can send its cookie to anyone on your network who announces the same service name.
- **Edge clients.** They can call `Public` actors. Please report any way for them to do more than that. There is one exception I know about. A node believes a client that says it's a member, so anyone who may connect can join as one.
- **Cluster members.** A node trusts its members. They can call every actor that isn't `Private`, and start any actor type you registered for that. That's how a cluster works, so I don't treat it as a bug.

In Python, `PickleCodec` runs code that the sender picked. Only use it if you trust every node and every client.

[Administration & Security](https://paxsonsa.github.io/murmer-rs/administration.html) in the book explains keys, the cookie and the allowlist. Use an allowlist for any node that people outside your network can reach.
