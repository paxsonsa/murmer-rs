//! `MurmerClient` against a real node, over QUIC.

use std::path::PathBuf;
use std::time::Duration;

use murmer::cluster::config::{ClusterConfig, Discovery, TransportTuning};
use murmer::cluster::error::ClusterError;
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::{
    ClientOptions, Endpoint, MurmerClient, ReceptionKey, SendError, System, UntypedEndpoint,
};
use murmer_cluster_tests::actors::*;

const COOKIE: &str = "edge-client-test";
const LABEL: &str = "ping";
const SOON: Duration = Duration::from_secs(5);

#[tokio::test]
async fn a_new_client_knows_the_actors() {
    let node = node(None).await;
    start(&node);

    node.check_in(LABEL, ReceptionKey::<PingPong>::new("pings"));

    let client = connect(&node).await;

    ping(&client.lookup(LABEL).unwrap()).await.unwrap();
    let group = client.group::<UntypedEndpoint>("pings");
    assert_eq!(group.pick().unwrap().label(), LABEL);
}

#[tokio::test]
async fn lookup_wait_does_not_return_an_actor_that_stopped() {
    let node = node(None).await;
    start(&node);
    let client = connect(&node).await;
    // An endpoint that was used stays connected to the actor it called.
    ping(&client.lookup(LABEL).unwrap()).await.unwrap();

    // Giving up on a lookup must not confuse the next one.
    for _ in 0..5 {
        let lookup = client.lookup_wait::<PingPong>("missing", SOON);
        let _ = tokio::time::timeout(Duration::from_millis(1), lookup).await;
    }
    node.stop(LABEL);
    start(&node);
    let actor = client.lookup_wait(LABEL, SOON).await.unwrap();

    ping(&actor).await.unwrap();
}

#[tokio::test]
async fn a_client_notices_that_the_connection_is_lost() {
    for way in ["the node shuts down", "the node closes the connection"] {
        let node = node(None).await;
        start(&node);
        let client = connect(&node).await;
        let actor = client.lookup(LABEL).unwrap();
        ping(&actor).await.unwrap();
        assert!(client.is_connected());

        if way == "the node shuts down" {
            node.shutdown().await;
        } else {
            let net = node.cluster_system().unwrap().net();
            for client in net.connected_nodes().await {
                net.remove_connection(&client).await;
            }
        }

        let closed = tokio::time::timeout(SOON, client.closed()).await;
        closed.unwrap_or_else(|_| panic!("{way}: the client didn't notice"));
        assert!(!client.is_connected(), "{way}");
        assert!(client.lookup::<PingPong>(LABEL).is_none(), "{way}");
        assert!(ping(&actor).await.is_err(), "{way}");
        let found = client.lookup_wait::<PingPong>(LABEL, SOON).await;
        assert!(
            matches!(found, Err(ClusterError::Connection(_))),
            "{way}: {:?}",
            found.err()
        );
    }
}

#[tokio::test]
async fn a_node_forgets_a_client_that_left() {
    let node = node(None).await;
    let cluster = node.cluster_system().unwrap();

    for disconnect in [true, false] {
        let client = connect(&node).await;
        let connected = cluster.net().connected_nodes().await;
        let [id] = connected.as_slice() else {
            panic!("expected one client, got {connected:?}");
        };
        assert!(cluster.node_registry().get(id).is_some());

        if disconnect {
            client.disconnect().await;
        } else {
            drop(client);
        }

        let forgotten = async {
            while cluster.node_registry().get(id).is_some() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let forgotten = tokio::time::timeout(SOON, forgotten).await;
        forgotten.unwrap_or_else(|_| panic!("the node still has the client, {disconnect}"));
    }
}

#[tokio::test]
async fn a_client_with_a_key_can_be_on_the_allowlist() {
    let key = iroh::SecretKey::generate();
    let allowlist = Allowlist::new(&key.public().to_string());
    let node = node(Some(&allowlist)).await;
    start(&node);
    let options = ClientOptions {
        secret_key: Some(key),
        ..Default::default()
    };

    let address = node.endpoint_addr().unwrap();
    let client = MurmerClient::connect_with_options(address, COOKIE.into(), options).await;

    ping(&client.unwrap().lookup(LABEL).unwrap()).await.unwrap();
}

#[tokio::test]
async fn a_refused_client_hears_why() {
    let empty = Allowlist::new("");
    for (allowlist, cookie, reason) in [
        (None, "wrong", "cookie"),
        (Some(&empty), COOKIE, "allowlist"),
    ] {
        let node = node(allowlist).await;
        let address = node.endpoint_addr().unwrap();
        let Err(why) = MurmerClient::connect(address, cookie).await else {
            panic!("the node let us in with the wrong {reason}");
        };
        assert!(why.to_string().contains(reason), "{why}");
    }
}

#[tokio::test]
async fn connecting_to_nobody_times_out() {
    let _node = node(None).await;
    let nobody = iroh::EndpointAddr::new(iroh::SecretKey::generate().public())
        .with_ip_addr("127.0.0.1:1".parse().unwrap());
    let options = ClientOptions {
        transport_tuning: TransportTuning {
            max_idle_timeout_secs: 1,
            ..Default::default()
        },
        ..Default::default()
    };

    let client = MurmerClient::connect_with_options(nobody, COOKIE.into(), options).await;

    let why = client.err().unwrap();
    assert!(matches!(why, ClusterError::Timeout(_)), "{why}");
}

/// A file with one key on it.
struct Allowlist(PathBuf);

impl Allowlist {
    fn new(id: &str) -> Self {
        let name = format!(
            "murmer-edge-client-{}",
            iroh::SecretKey::generate().public()
        );
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, id).unwrap();
        Self(path)
    }
}

impl Drop for Allowlist {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn node(allowlist: Option<&Allowlist>) -> System {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
    murmer::cluster::install_default_crypto();
    let mut config = ClusterConfig::builder()
        .name("node")
        .listen("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
        .cookie(COOKIE)
        .secret_key(iroh::SecretKey::generate())
        .discovery(Discovery::None);
    if let Some(allowlist) = allowlist {
        config = config.allowlist(&allowlist.0);
    }
    let types = TypeRegistry::from_auto();
    System::clustered(config.build().unwrap(), types, SpawnRegistry::new())
        .await
        .unwrap()
}

fn start(node: &System) {
    node.start_public(LABEL, PingPong, PingPongState::new("node"));
}

async fn connect(node: &System) -> MurmerClient {
    let address = node.endpoint_addr().unwrap();
    MurmerClient::connect(address, COOKIE).await.unwrap()
}

async fn ping(actor: &Endpoint<PingPong>) -> Result<String, SendError> {
    let call = actor.send(Ping {
        from: "client".into(),
    });
    let answer = tokio::time::timeout(SOON, call).await;
    answer.expect("the call hangs")
}
