//! What a badly behaved peer can do to a node, over QUIC.
//!
//! These peers skip `MurmerClient` and `System` and use the transport directly,
//! so they can send what those never would.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use murmer::System;
use murmer::cluster::allowlist::Allowlist;
use murmer::cluster::config::{
    ClusterConfigBuilder, Discovery, NodeClass, NodeIdentity, TransportTuning,
};
use murmer::cluster::framing::{ControlMessage, StreamInit, encode_message};
use murmer::cluster::net::{IncomingConnection, Net};
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::cluster::transport::{Transport, peer_addr};
use murmer_cluster_tests::actors::*;

const COOKIE: &str = "hostile-peers-test";

#[tokio::test]
async fn an_edge_client_cant_stop_an_actor() {
    let server = node("server").await;
    server.start("ping/internal", PingPong, PingPongState::new("internal"));
    let (edge, server_conn) = edge_client(&server).await;
    let server_id = server_conn.remote_identity.node_id_string();

    let stop = ControlMessage::StopSingleton {
        label: "ping/internal".into(),
        generation: 1,
    };
    edge.send_control(&server_id, stop).await.unwrap();

    assert_stays_true("the actor is still running", async || {
        ping(&server, "ping/internal").await
    })
    .await;
}

#[tokio::test]
async fn an_edge_client_cant_use_a_second_stream_for_commands() {
    let server = node("server").await;
    // Nodes used to take commands from any stream that didn't start with a
    // `StreamInit`. With a label this long, the command can't be read as one.
    let label = "x".repeat(130);
    server.start(&label, PingPong, PingPongState::new("internal"));
    let (_edge, server_conn) = edge_client(&server).await;

    let stop = ControlMessage::StopSingleton {
        label: label.clone(),
        generation: 1,
    };
    let (mut send, _recv) = server_conn.connection.open_bi().await.unwrap();
    send.write_all(&encode_message(&stop).unwrap())
        .await
        .unwrap();

    assert_stays_true("the actor is still running", async || {
        ping(&server, &label).await
    })
    .await;
}

#[tokio::test]
async fn a_peer_cant_announce_that_another_node_left() {
    let server = node("server").await;
    let (other, _other_conn) = edge_client(&server).await;
    let (rogue, server_conn) = member(&server).await;
    let server_id = server_conn.remote_identity.node_id_string();

    let victim = other.identity().clone();
    let victim_id = victim.node_id_string();
    let net = server.cluster_system().unwrap().net().clone();
    assert!(net.connected_nodes().await.contains(&victim_id));

    rogue
        .send_control(&server_id, ControlMessage::Departure(victim))
        .await
        .unwrap();

    assert_stays_true("the other node is still connected", async || {
        net.connected_nodes().await.contains(&victim_id)
    })
    .await;
}

#[tokio::test]
async fn an_oversized_frame_closes_the_stream() {
    let server = node("server").await;
    server.start_public("ping/public", PingPong, PingPongState::new("public"));
    let (_edge, server_conn) = edge_client(&server).await;

    let init = encode_message(&StreamInit {
        actor_label: "ping/public".into(),
    })
    .unwrap();
    let too_long = u32::MAX.to_le_bytes();

    // As the first frame of a stream, and in the middle of one.
    for start in [vec![], init] {
        let (mut send, mut recv) = server_conn.connection.open_bi().await.unwrap();
        send.write_all(&[start.as_slice(), &too_long].concat())
            .await
            .unwrap();

        let mut buf = [0; 64];
        let end = tokio::time::timeout(Duration::from_secs(5), recv.read(&mut buf)).await;
        assert!(
            matches!(end, Ok(Ok(None) | Err(_))),
            "the node should hang up, not wait for 4 GB: {end:?}"
        );
    }
    assert!(ping(&server, "ping/public").await);
}

// =============================================================================
// HELPERS
// =============================================================================

async fn node(name: &str) -> System {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    murmer::cluster::install_default_crypto();
    let config = ClusterConfigBuilder::new()
        .name(name)
        .listen("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .cookie(COOKIE)
        .secret_key(iroh::SecretKey::generate())
        .discovery(Discovery::None)
        .build()
        .unwrap();
    System::clustered(config, TypeRegistry::from_auto(), SpawnRegistry::new())
        .await
        .unwrap()
}

/// Connect to `server` as an edge client.
async fn edge_client(server: &System) -> (Arc<Transport>, IncomingConnection) {
    let key = iroh::SecretKey::generate();
    let (transport, _events) = Transport::connect_only(
        NodeIdentity::new("edge", key.public(), "0.0.0.0", 0),
        key,
        COOKIE.into(),
        NodeClass::Edge,
        HashMap::new(),
        TransportTuning::default(),
        Allowlist::open(),
        Default::default(),
    )
    .await
    .unwrap();
    let connection = dial(&transport, server).await;
    (transport, connection)
}

/// Connect to `server` as a full member.
async fn member(server: &System) -> (Arc<Transport>, IncomingConnection) {
    let key = iroh::SecretKey::generate();
    let (transport, _incoming, _events) = Transport::bind(
        NodeIdentity::new("rogue", key.public(), "127.0.0.1", 0),
        key,
        COOKIE.into(),
        vec![],
        NodeClass::Worker,
        HashMap::new(),
        TransportTuning::default(),
        Allowlist::open(),
        Default::default(),
    )
    .await
    .unwrap();
    let connection = dial(&transport, server).await;
    (transport, connection)
}

async fn dial(transport: &Arc<Transport>, server: &System) -> IncomingConnection {
    let addr = peer_addr(&server.endpoint_addr().unwrap());
    transport.connect(addr).await.unwrap()
}

async fn ping(system: &System, label: &str) -> bool {
    let Some(actor) = system.lookup::<PingPong>(label) else {
        return false;
    };
    let ping = Ping {
        from: "test".into(),
    };
    actor.send(ping).await.is_ok()
}

/// Nothing tells us that a node ignored a message, so give it time to act on it.
async fn assert_stays_true(what: &str, check: impl AsyncFn() -> bool) {
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(check().await, "not true anymore: {what}");
    }
}
