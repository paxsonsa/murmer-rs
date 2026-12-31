//! A node with more actors than the number of streams it allows, over QUIC.
//!
//! The default limit is 1024. These tests lower it.

use std::time::Duration;

use murmer::cluster::config::{ClusterConfig, Discovery, TransportTuning};
use murmer::cluster::membership::ClusterEvent;
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::{Endpoint, SendError, System};
use murmer_cluster_tests::actors::*;
use tokio::task::JoinSet;

const STREAMS: u32 = 8;
/// Calling an actor on a node takes a stream, and so does the connection itself.
const CALLABLE: usize = STREAMS as usize - 1;

#[tokio::test]
async fn only_the_actors_you_call_take_a_stream() {
    let host = node("host", None).await;
    let caller = node("caller", Some(&host)).await;
    start(&host, 10 * CALLABLE);

    for n in 9 * CALLABLE..10 * CALLABLE {
        ping(find(&caller, &label(n)).await).await.unwrap();
    }
}

#[tokio::test]
async fn a_node_that_is_out_of_streams_stays_in_the_cluster() {
    let host = node("host", None).await;
    let caller = node("caller", Some(&host)).await;
    let mut events = [&host, &caller].map(|node| node.cluster_system().unwrap().subscribe_events());
    let actors = CALLABLE + 3;
    start(&host, actors);

    let mut calls = JoinSet::new();
    for n in 0..actors {
        let actor = find(&caller, &label(n)).await;
        calls.spawn(async move { (n, ping(actor).await) });
    }
    let mut answered = Vec::new();
    while answered.len() < CALLABLE {
        let (n, answer) = calls.join_next().await.unwrap().unwrap();
        answer.unwrap();
        answered.push(n);
    }

    // The other calls wait 5 seconds for a stream now. That must not keep the
    // node from accepting a connection.
    let third = node("third", Some(&caller)).await;
    let joined = async {
        loop {
            match events[1].recv().await.unwrap() {
                ClusterEvent::NodeJoined(node) if node.name == "third" => break,
                _ => {}
            }
        }
    };
    let joined = tokio::time::timeout(Duration::from_secs(3), joined).await;
    joined.expect("no node can join while a call waits for a stream");
    third.start("third", PingPong, PingPongState::new("third"));
    ping(find(&caller, "third").await).await.unwrap();

    let mut refused = Vec::new();
    while let Some(call) = calls.join_next().await {
        let (n, answer) = call.unwrap();
        let Err(SendError::RemoteError(why)) = answer else {
            panic!("expected an error about the streams, got {answer:?}");
        };
        assert!(why.contains("max_concurrent_bidi_streams"), "{why}");
        refused.push(n);
    }
    assert_eq!(refused.len(), 3);
    for events in &mut events {
        while let Ok(event) = events.try_recv() {
            assert!(!matches!(event, ClusterEvent::NodeFailed(_)), "{event:?}");
        }
    }

    // Actors that stop give their streams back. QUIC waits until that's more than
    // 1/8 of the limit, so one isn't enough.
    host.stop(&label(answered[0]));
    host.stop(&label(answered[1]));
    let late = find(&caller, &label(refused[0])).await;
    let mut tries = 0;
    while let Err(why) = ping(late.clone()).await {
        tries += 1;
        assert!(tries < 4, "{why}");
    }
}

async fn node(name: &str, seed: Option<&System>) -> System {
    murmer::cluster::install_default_crypto();
    let mut config = ClusterConfig::builder()
        .name(name)
        .listen("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .cookie("stream-limit-test")
        .secret_key(iroh::SecretKey::generate())
        .discovery(Discovery::None)
        .transport(TransportTuning {
            max_concurrent_bidi_streams: STREAMS,
            ..Default::default()
        });
    if let Some(seed) = seed {
        config = config.seed_nodes([seed.endpoint_addr().unwrap()]);
    }
    let types = TypeRegistry::from_auto();
    System::clustered(config.build().unwrap(), types, SpawnRegistry::new())
        .await
        .unwrap()
}

fn label(n: usize) -> String {
    format!("ping/{n}")
}

fn start(host: &System, actors: usize) {
    for n in 0..actors {
        host.start(&label(n), PingPong, PingPongState::new("host"));
    }
}

/// Look up an actor, and wait until the node knows about it.
async fn find(node: &System, label: &str) -> Endpoint<PingPong> {
    let found = async {
        loop {
            if let Some(actor) = node.lookup(label) {
                return actor;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let found = tokio::time::timeout(Duration::from_secs(15), found).await;
    found.unwrap_or_else(|_| panic!("no actor {label}"))
}

async fn ping(actor: Endpoint<PingPong>) -> Result<String, SendError> {
    let call = actor.send(Ping {
        from: "test".into(),
    });
    let answer = tokio::time::timeout(Duration::from_secs(12), call).await;
    answer.expect("the call hangs")
}
