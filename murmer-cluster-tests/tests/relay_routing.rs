//! Reproducers for relayed-registration routing.
//!
//! A node that learns about a remote actor re-records the registration in its
//! own OpLog under its own node id (`Receptionist::register_remote_from_node`
//! calls `record_register_op`). A peer that receives that relayed op opens its
//! actor stream to `op.node_id`, which is the relay and not the actor's home
//! node. The relay has only a `Remote` entry for the label, so it answers
//! "actor not found" and closes the stream.
//!
//! Both tests assert the behavior we want and are `#[ignore]`d until routing
//! distinguishes "lives on" from "learned from". Run them with:
//!
//! ```sh
//! cargo nextest run -p murmer-cluster-tests --test relay_routing --run-ignored all
//! ```
//!
//! See `.llm/shared/research/2026-11-26-nats-leaf-nodes-topology.md`.

use std::time::Duration;

use murmer::cluster::config::{ClusterConfig, ClusterConfigBuilder, Discovery};
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::{Actor, Endpoint, MurmerClient, System};
use murmer_cluster_tests::actors::*;

const COOKIE: &str = "relay-routing-test";

fn init() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    murmer::cluster::install_default_crypto();
}

fn config(name: &str, seeds: Vec<iroh::EndpointAddr>) -> ClusterConfig {
    let builder = ClusterConfigBuilder::new()
        .name(name)
        .listen("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .cookie(COOKIE)
        .secret_key(iroh::SecretKey::generate());
    let builder = if seeds.is_empty() {
        builder.discovery(Discovery::None)
    } else {
        builder.seed_nodes(seeds)
    };
    builder.build().unwrap()
}

async fn node(name: &str, seeds: Vec<iroh::EndpointAddr>) -> System {
    System::clustered(
        config(name, seeds),
        TypeRegistry::from_auto(),
        SpawnRegistry::new(),
    )
    .await
    .unwrap()
}

async fn wait_lookup<A: Actor + 'static>(system: &System, label: &str) -> Endpoint<A> {
    for _ in 0..100 {
        if let Some(ep) = system.lookup::<A>(label) {
            return ep;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{label} was never discovered");
}

/// A full member that joins through a node other than the actor's home node
/// must still be able to message the actor.
///
/// Today gamma learns `ping/alpha` from beta's relayed op first, points its
/// endpoint at beta, and the endpoint stays dead (`WireClosed`) even after
/// gamma connects to alpha directly, because `has_entry` blocks the correct
/// registration.
#[tokio::test]
#[ignore = "known bug: relayed Register ops route to the relay, not the home node"]
async fn member_joining_via_relay_can_message_actor_on_home_node() {
    init();

    let alpha = node("alpha", vec![]).await;
    let beta = node("beta", vec![alpha.endpoint_addr().unwrap()]).await;

    alpha.start("ping/alpha", PingPong, PingPongState::new("alpha"));
    wait_lookup::<PingPong>(&beta, "ping/alpha").await;

    // Gamma only knows beta. It discovers alpha through SWIM afterwards.
    let gamma = node("gamma", vec![beta.endpoint_addr().unwrap()]).await;
    wait_lookup::<PingPong>(&gamma, "ping/alpha").await;

    // Give the mesh time to form so gamma has a direct connection to alpha.
    tokio::time::sleep(Duration::from_secs(3)).await;

    let ep = gamma.lookup::<PingPong>("ping/alpha").unwrap();
    let resp = ep
        .send(Ping {
            from: "gamma".into(),
        })
        .await
        .expect("gamma should reach the actor on alpha");
    assert_eq!(resp, "pong from alpha (pinged by gamma)");

    gamma.shutdown().await;
    beta.shutdown().await;
    alpha.shutdown().await;
}

/// An edge client attached to one node must be able to call a public actor
/// that lives on another node. The edge client has a single connection, so
/// this needs the attached node to forward.
///
/// Today the client discovers the actor (beta relays the public op) but the
/// call fails with `RemoteError("response stream closed by peer")`.
#[tokio::test]
#[ignore = "known gap: a node does not forward actor streams for edge clients"]
async fn edge_client_can_call_public_actor_on_another_node() {
    init();

    let alpha = node("alpha", vec![]).await;
    let beta = node("beta", vec![alpha.endpoint_addr().unwrap()]).await;

    alpha.start_public("ping/alpha", PingPong, PingPongState::new("alpha"));
    wait_lookup::<PingPong>(&beta, "ping/alpha").await;

    let client = MurmerClient::connect(beta.endpoint_addr().unwrap(), COOKIE)
        .await
        .unwrap();
    let ep = client
        .lookup_wait::<PingPong>("ping/alpha", Duration::from_secs(5))
        .await
        .expect("edge client should discover the public actor through beta");

    let resp = ep
        .send(Ping {
            from: "edge".into(),
        })
        .await
        .expect("edge client should reach the actor on alpha through beta");
    assert_eq!(resp, "pong from alpha (pinged by edge)");

    client.disconnect().await;
    beta.shutdown().await;
    alpha.shutdown().await;
}

/// A node that restarts and re-registers a label must keep its own local actor.
///
/// When beta leaves, alpha prunes `ping/svc` and appends its own `Remove` op.
/// A replacement node that starts `ping/svc` and then syncs alpha's whole
/// OpLog applies that stale `Remove` by label, with no check that the op's
/// author owns the entry.
#[tokio::test]
#[ignore = "known bug: stale relayed Remove ops deregister a restarted node's local actor"]
async fn restarted_node_keeps_its_local_actor_after_syncing_stale_remove() {
    init();

    let alpha = node("alpha", vec![]).await;
    let beta = node("beta", vec![alpha.endpoint_addr().unwrap()]).await;

    beta.start("ping/svc", PingPong, PingPongState::new("beta"));
    wait_lookup::<PingPong>(&alpha, "ping/svc").await;

    beta.shutdown().await;
    for _ in 0..100 {
        if alpha.lookup::<PingPong>("ping/svc").is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(alpha.lookup::<PingPong>("ping/svc").is_none());

    // The replacement registers the same label as soon as it boots.
    let beta2 = node("beta2", vec![alpha.endpoint_addr().unwrap()]).await;
    let local = beta2.start("ping/svc", PingPong, PingPongState::new("beta2"));

    // Let the initial sync with alpha land.
    tokio::time::sleep(Duration::from_secs(2)).await;

    assert!(
        beta2.lookup::<PingPong>("ping/svc").is_some(),
        "beta2 lost its own local actor after syncing with alpha"
    );
    let resp = local
        .send(Ping {
            from: "self".into(),
        })
        .await
        .expect("beta2's local actor should still be running");
    assert_eq!(resp, "pong from beta2 (pinged by self)");

    beta2.shutdown().await;
    alpha.shutdown().await;
}
