//! Calls and lookups between nodes that joined through another node, over QUIC.
//!
//! A node announces only the actors it hosts. Members connect to each other to
//! hear about the rest, and an edge client sees the one node it is attached to.
//! `murmer/tests/registry_sync.rs` covers the same rules in the simulator.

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
#[tokio::test]
async fn member_joining_via_relay_can_message_actor_on_home_node() {
    init();

    let alpha = node("alpha", vec![]).await;
    let beta = node("beta", vec![alpha.endpoint_addr().unwrap()]).await;

    alpha.start("ping/alpha", PingPong, PingPongState::new("alpha"));
    wait_lookup::<PingPong>(&beta, "ping/alpha").await;

    // Gamma only knows beta. It hears about alpha through SWIM and connects.
    let gamma = node("gamma", vec![beta.endpoint_addr().unwrap()]).await;
    let ep = wait_lookup::<PingPong>(&gamma, "ping/alpha").await;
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

/// An edge client has one connection, and nodes don't forward calls. It must
/// only see the actors it can call, which are the ones on the node it's attached
/// to.
#[tokio::test]
async fn edge_client_sees_only_actors_on_the_node_it_is_attached_to() {
    init();

    let alpha = node("alpha", vec![]).await;
    let beta = node("beta", vec![alpha.endpoint_addr().unwrap()]).await;

    // Beta knows about alpha's actor before the client connects.
    alpha.start_public("ping/alpha", PingPong, PingPongState::new("alpha"));
    wait_lookup::<PingPong>(&beta, "ping/alpha").await;
    beta.start_public("ping/beta", PingPong, PingPongState::new("beta"));

    let client = MurmerClient::connect(beta.endpoint_addr().unwrap(), COOKIE)
        .await
        .unwrap();
    let ep = client
        .lookup_wait::<PingPong>("ping/beta", Duration::from_secs(5))
        .await
        .expect("edge client should discover the public actor on beta");
    let resp = ep
        .send(Ping {
            from: "edge".into(),
        })
        .await
        .expect("edge client should reach the actor on beta");
    assert_eq!(resp, "pong from beta (pinged by edge)");

    // Beta answers a sync with everything it has, so this would be here by now.
    assert!(client.lookup::<PingPong>("ping/alpha").is_none());

    client.disconnect().await;
    beta.shutdown().await;
    alpha.shutdown().await;
}

/// A replacement node that takes over a label must keep its own local actor.
///
/// Alpha drops `ping/svc` when beta leaves. That must not reach the replacement
/// as an instruction to remove the actor it just started.
#[tokio::test]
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
