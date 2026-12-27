//! Who can call an actor from another machine, over QUIC.
//!
//! Looking an actor up and calling it are separate steps. A call names the actor
//! by label, so these tests open streams by label and skip the lookup.
//! `murmer/tests/visibility.rs` covers calls between cluster members.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use murmer::cluster::allowlist::Allowlist;
use murmer::cluster::config::{
    ClusterConfigBuilder, Discovery, NodeClass, NodeIdentity, TransportTuning,
};
use murmer::cluster::net::Net;
use murmer::cluster::remote::run_actor_stream_writer;
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::cluster::transport::{Transport, peer_addr};
use murmer::receptionist::Visibility;
use murmer::{MurmerClient, Receptionist, ResponseRegistry, System};
use murmer_cluster_tests::actors::*;
use tokio::sync::mpsc;

const COOKIE: &str = "visibility-test";

#[tokio::test]
async fn an_edge_client_can_only_call_public_actors() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    murmer::cluster::install_default_crypto();

    let server = server().await;
    server.start_public("ping/public", PingPong, PingPongState::new("public"));
    server.start("ping/internal", PingPong, PingPongState::new("internal"));
    server.start_private("ping/private", PingPong, PingPongState::new("private"));

    // The connection `MurmerClient` makes, without its lookup table in the way.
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
    let net: Arc<dyn Net> = transport;
    let server_addr = peer_addr(&server.endpoint_addr().unwrap());
    let connection = net.connect(server_addr).await.unwrap();
    let server_id = connection.remote_identity.node_id_string();

    let answer = call(&net, &server_id, "ping/public").await;
    assert_eq!(answer.unwrap(), "pong from public (pinged by edge)");

    // A refusal must look like a missing actor, or it would confirm the label.
    let missing = call(&net, &server_id, "ping/missing").await.unwrap_err();
    for label in ["ping/internal", "ping/private"] {
        assert_eq!(
            call(&net, &server_id, label).await.as_ref(),
            Err(&missing),
            "{label}"
        );
    }

    server.shutdown().await;
}

#[murmer::remote]
trait Pinged {
    fn ping(from: &str) -> String;
}

#[tokio::test]
async fn an_edge_client_can_use_a_trait() {
    murmer::cluster::install_default_crypto();
    let server = server().await;
    server.start("ping/internal", PingPong, PingPongState::new("internal"));

    let address = server.endpoint_addr().unwrap();
    let client = MurmerClient::connect(address, COOKIE).await.unwrap();
    let wait = Duration::from_secs(5);
    let (found, _) = tokio::join!(client.lookup_as_wait::<Pinged>("ping", wait), async {
        server.start_public("ping", PingPong, PingPongState::new("public"));
    });
    let answer = found.unwrap().ping("edge").await.unwrap();
    assert_eq!(answer, "pong from public (pinged by edge)");
    assert!(client.lookup_as::<Pinged>("ping").is_some());
    assert!(client.lookup_as::<Pinged>("ping/internal").is_none());

    client.disconnect().await;
    server.shutdown().await;
}

async fn server() -> System {
    let config = ClusterConfigBuilder::new()
        .name("server")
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

/// Call the actor at `label` on `node_id`, whether or not we were told about it.
async fn call(net: &Arc<dyn Net>, node_id: &str, label: &str) -> Result<String, String> {
    let (wire_tx, wire_rx) = mpsc::unbounded_channel();
    let responses = ResponseRegistry::new();
    let ours = Receptionist::new();
    ours.register_remote_from_node::<PingPong>(
        label,
        wire_tx,
        responses.clone(),
        node_id,
        Visibility::Public,
    );
    let endpoint = ours.lookup::<PingPong>(label).unwrap();
    tokio::spawn(run_actor_stream_writer(
        Arc::clone(net),
        Arc::clone(ours.runtime()),
        node_id.to_string(),
        label.to_string(),
        wire_rx,
        responses,
    ));

    let ping = Ping {
        from: "edge".into(),
    };
    tokio::time::timeout(Duration::from_secs(5), endpoint.send(ping))
        .await
        .expect("the server should answer or close the stream")
        .map_err(|e| e.to_string())
}
