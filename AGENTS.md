# Working on murmer

murmer is a distributed actor framework for Rust, with Python bindings. This file is for anyone changing murmer itself. If you want to use murmer in your own project, read [the book](https://paxsonsa.github.io/murmer-rs/).

## Where things are

| Path | What's there |
|---|---|
| `murmer/` | The main crate. `src/cluster/` is networking and membership (QUIC through iroh, SWIM through foca). `src/app/` is actor placement and leader election, behind the `app` feature. |
| `murmer-macros/` | The `#[handlers]` macro and friends |
| `murmer-cluster-tests/` | Tests that start real nodes on loopback |
| `murmer-py/` | The Python package. It has its own `Cargo.lock` and isn't in the cargo workspace. |
| `examples/` | Rust examples |
| `book/src/` | The user guide. It explains the design, so read the chapter for what you're changing first. |

## Checks

You need [cargo-nextest](https://nexte.st) and [ripgrep](https://github.com/BurntSushi/ripgrep). Run these before you push. CI runs them too, with a few more combinations of features.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo nextest run --workspace --all-features
bash scripts/check-determinism.sh
```

To run one test, use `cargo nextest run -p murmer --all-features <part of its name>`.

If you touched `murmer-py`, or anything in `murmer` that it uses, run these as well. They need [uv](https://docs.astral.sh/uv/).

```sh
cd murmer-py
cargo fmt -- --check
cargo clippy --locked --all-targets -- -D warnings
uv run pytest
```

If you touched `book/`, run `mdbook build book`.

## Rules for the Rust code

**Keep the simulator repeatable.** The `sim` feature runs a whole cluster in one process, and the same seed has to give the same run every time. In the files listed in `scripts/check-determinism.sh`:

- Don't call `tokio::spawn`, `tokio::time`, `Instant::now`, `SystemTime::now` or the global `rand` functions. Use the `Runtime` trait in `murmer/src/runtime.rs`, which has `spawn`, `sleep`, `now` and `rng_u64`.
- Don't let `HashMap` or `HashSet` order decide anything. Use a `BTreeMap` if you loop over it. The script can't catch this one.

The [determinism chapter](book/src/simulation-determinism.md) has the reasons.

**Don't trust what other machines send.** Decode it with `decode_message` in `murmer/src/cluster/framing.rs`. bincode's standard settings have no memory limit, so a few bytes could crash the node. An edge client may only send the messages that `ControlMessage::allowed_from` lets through.

**Errors and logs.** Define errors with `thiserror` and log with `tracing`. Fail early with a clear error. Don't hide a failure behind retries.

**Prefer a sim test** for anything about clusters. `murmer/tests/sim_cluster.rs` has examples. Use `murmer-cluster-tests` when the test needs the real network.

## Rules for the Python package

- Rust threads may only enter Python through `with_python` in `murmer-py/src/lib.rs`. Anything else can crash the program while Python is exiting.
- It has to work on Python 3.10 and newer, on Linux, macOS and Windows.
- Calls made at the same moment can arrive in any order. Don't write a test that relies on the order, or on a sleep being long enough for something to start.

## Docs

- Nothing compiles the Rust snippets in the book and the API docs, because they're marked `ignore`. If you change one, compile it yourself.
- The longer Python snippets in the book come from `murmer-py/examples/`, which the tests run. A new example needs its expected output in `murmer-py/tests/test_examples.py`.
- If you change something users can see, update the book and add a line under `## Unreleased` in `CHANGELOG.md`. Add that heading if it's missing.
- `skills/murmer/SKILL.md` teaches other people's coding agents to use murmer. Update it when you change how something is used. CI runs its examples.

## Commits and releases

- Commit messages and PR titles look like `fix(cluster): only announce local actors`. PRs get squashed.
- Never commit `*.key` files. They're secret node identities.
- Workflows pin every action to a commit, with the version in a comment. Dependabot updates them.
- A release changes the version in `Cargo.toml` (3 places), `murmer-py/Cargo.toml`, both `Cargo.lock` files and `CHANGELOG.md`. When the minor version changes, also update the `murmer = "0.x"` lines in `README.md`, `book/src/` and `murmer/src/lib.rs`.
- Pushing a `v1.2.3` tag publishes to crates.io and PyPI. Only the maintainer decides when to do that.
