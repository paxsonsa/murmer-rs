//! How actor registrations spread between nodes, under the simulated cluster.
//!
//! One rule covers all of it. Only the node that hosts an actor announces it or
//! takes it back. Everything a node knows about another node's actors is a local
//! view, built from what that node said and thrown away when it is pruned.
//!
//! `murmer-cluster-tests/tests/relay_routing.rs` covers the same rule over real
//! QUIC connections.
#![cfg(feature = "sim")]

use std::sync::Arc;
use std::time::Duration;

use murmer::actor::ActorContext;
use murmer::cluster::net::Net;
use murmer::prelude::*;
use murmer::{ActorFactory, BackoffConfig, RestartConfig, RestartPolicy, SimCluster};
use serde::{Deserialize, Serialize};

/// Longer than the 5s periodic registry sync, so every connected node has pulled
/// the others' ops at least once.
const ONE_SYNC: Duration = Duration::from_secs(6);

// ---------------------------------------------------------------------------
// An actor that says where it runs, and can crash on request
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Service;

struct ServiceState {
    home: String,
}

impl Actor for Service {
    type State = ServiceState;
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = String, remote = "registry_sync::Where")]
struct Where;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "registry_sync::Crash")]
struct Crash;

#[handlers]
impl Service {
    #[handler]
    fn whereabouts(
        &self,
        _ctx: &ActorContext<Self>,
        state: &mut ServiceState,
        _msg: Where,
    ) -> String {
        state.home.clone()
    }

    #[handler]
    fn crash(&self, _ctx: &ActorContext<Self>, _state: &mut ServiceState, _msg: Crash) {
        panic!("crash requested by the test");
    }
}

fn service(home: &str) -> ServiceState {
    ServiceState { home: home.into() }
}

struct ServiceFactory;

impl ActorFactory for ServiceFactory {
    type Actor = Service;

    fn create(&mut self) -> (Service, ServiceState) {
        (Service, service("node-a"))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn trio(seed: u64) -> SimCluster {
    let mut cluster = SimCluster::builder(seed)
        .node("node-a")
        .node("node-b")
        .node("node-c")
        .build();
    cluster.mesh();
    cluster.pump();
    cluster
}

fn start(cluster: &SimCluster, node: &str, label: &str) {
    let _ = cluster
        .system(node)
        .start_actor(label, Service, service(node));
}

fn sees(cluster: &SimCluster, node: &str, label: &str) -> bool {
    cluster.system(node).lookup::<Service>(label).is_some()
}

/// Call `label` from `node` and return the name of the node that answered.
fn ask(cluster: &mut SimCluster, node: &str, label: &str) -> String {
    let endpoint = cluster
        .system(node)
        .lookup::<Service>(label)
        .unwrap_or_else(|| panic!("{node} does not know {label}"));
    cluster
        .block_on(async move { endpoint.send(Where).await })
        .unwrap_or_else(|e| panic!("{node} could not call {label}: {e}"))
}

/// Make `node` notice that its connection to `peer` is gone.
fn drop_connection(cluster: &mut SimCluster, node: &str, peer: &str) {
    let net = Arc::clone(cluster.net(node));
    let peer_id = cluster.identity(peer).node_id_string();
    cluster.block_on(async move { net.remove_connection(&peer_id).await });
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn nodes_that_join_through_one_seed_reach_each_other() {
    // Both are only told about node-a, and have to find each other through SWIM.
    // The lower id dials, so the two orders cover the two ways to hear about a
    // peer: a member is told about a newcomer, and a newcomer about a member.
    for (first, second) in [("node-b", "node-c"), ("node-c", "node-b")] {
        let mut cluster = SimCluster::builder(1)
            .node("node-a")
            .node("node-b")
            .node("node-c")
            .build();
        start(&cluster, "node-b", "svc/b");
        start(&cluster, "node-c", "svc/c");
        cluster.dial(first, "node-a");
        // Long enough that node-a has stopped repeating the news about it.
        cluster.advance(Duration::from_secs(60));
        cluster.dial(second, "node-a");

        // Sooner than the 5s tick, which would dial a missing member anyway.
        cluster.advance(Duration::from_secs(4));

        assert_eq!(ask(&mut cluster, "node-b", "svc/c"), "node-c");
        assert_eq!(ask(&mut cluster, "node-c", "svc/b"), "node-b");
    }
}

#[test]
fn a_prune_while_a_sync_is_in_flight_loses_nothing() {
    // node-b asks for everything after svc/old, then prunes node-a before the
    // reply lands. Taking that reply at face value would mark svc/old as seen
    // when node-b has just dropped it.
    let mut cluster = SimCluster::builder(1)
        .node("node-a")
        .node("node-b")
        .network_latency(Duration::from_millis(400), Duration::ZERO)
        .build();
    cluster.mesh();
    start(&cluster, "node-a", "svc/old");
    cluster.advance(ONE_SYNC);
    start(&cluster, "node-a", "svc/new");

    // node-b's second periodic request leaves at 10s. The reply is due at 10.8s.
    cluster.advance(Duration::from_millis(10_500) - cluster.now());
    assert!(sees(&cluster, "node-b", "svc/old") && !sees(&cluster, "node-b", "svc/new"));
    let a = cluster.identity("node-a").node_id_string();
    cluster.system("node-b").receptionist().prune_node(&a);

    cluster.advance(ONE_SYNC * 2);
    assert!(sees(&cluster, "node-b", "svc/new"));
    assert!(sees(&cluster, "node-b", "svc/old"));
}

#[test]
fn a_node_only_writes_ops_for_actors_it_hosts() {
    let mut cluster = trio(1);
    start(&cluster, "node-a", "svc/a");
    cluster.advance(ONE_SYNC);
    assert!(sees(&cluster, "node-b", "svc/a"));

    let ops = cluster.system("node-b").receptionist().oplog_snapshot();
    assert!(ops.is_empty(), "node-b hosts nothing but announced {ops:?}");

    // Dropping node-a from its view is node-b's own business too.
    let a = cluster.identity("node-a").node_id_string();
    cluster.system("node-b").receptionist().prune_node(&a);
    let ops = cluster.system("node-b").receptionist().oplog_snapshot();
    assert!(ops.is_empty(), "pruning node-a was announced as {ops:?}");
}

#[test]
fn a_stopped_actor_disappears_from_every_node() {
    let mut cluster = trio(1);
    start(&cluster, "node-a", "svc/a");
    cluster.advance(ONE_SYNC);
    assert!(sees(&cluster, "node-b", "svc/a") && sees(&cluster, "node-c", "svc/a"));

    cluster.system("node-a").receptionist().stop("svc/a");
    cluster.advance(ONE_SYNC * 3);

    for node in ["node-a", "node-b", "node-c"] {
        assert!(!sees(&cluster, node, "svc/a"), "{node} still sees svc/a");
    }
}

#[test]
fn a_late_joiner_does_not_see_actors_that_already_stopped() {
    // node-b pulls node-a's whole log in one batch, so it gets the Register and
    // the Remove for svc/gone together.
    let mut cluster = SimCluster::builder(1).node("node-a").node("node-b").build();
    start(&cluster, "node-a", "svc/gone");
    start(&cluster, "node-a", "svc/kept");
    cluster.pump();
    cluster.system("node-a").receptionist().stop("svc/gone");
    cluster.pump();

    cluster.mesh();
    cluster.advance(ONE_SYNC);

    assert!(sees(&cluster, "node-b", "svc/kept"));
    assert!(!sees(&cluster, "node-b", "svc/gone"));
}

#[test]
fn actors_come_back_when_a_dropped_connection_is_restored() {
    // Only the a-b link drops. Neither node restarts, so node-a's ops keep the
    // sequence numbers node-b has already seen. SWIM still has both as members
    // through node-c, so they dial each other again without being told to.
    let mut cluster = trio(1);
    start(&cluster, "node-a", "svc/a");
    cluster.advance(ONE_SYNC);
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");

    assert!(cluster.partition("node-a", "node-b"));
    drop_connection(&mut cluster, "node-a", "node-b");
    drop_connection(&mut cluster, "node-b", "node-a");
    cluster.pump();
    assert!(!sees(&cluster, "node-b", "svc/a"), "node-b pruned node-a");

    cluster.advance(ONE_SYNC * 2);

    assert_eq!(ask(&mut cluster, "node-a", "svc/a"), "node-a");
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");
}

#[test]
fn a_replacement_on_another_node_takes_over_the_label() {
    // node-b starts svc/x while node-a's copy is still registered, then node-a's
    // copy stops. Its Remove must not touch node-b's actor on any node.
    let mut cluster = trio(1);
    start(&cluster, "node-a", "svc/x");
    cluster.advance(ONE_SYNC);
    assert_eq!(ask(&mut cluster, "node-c", "svc/x"), "node-a");

    start(&cluster, "node-b", "svc/x");
    cluster.advance(ONE_SYNC);
    cluster.system("node-a").receptionist().stop("svc/x");
    cluster.advance(ONE_SYNC * 2);

    assert_eq!(ask(&mut cluster, "node-b", "svc/x"), "node-b");
    assert_eq!(ask(&mut cluster, "node-c", "svc/x"), "node-b");
}

#[test]
fn a_private_actor_stopping_leaves_other_nodes_alone() {
    // Private labels are local to a node, so two nodes can use the same one.
    let mut cluster = trio(1);
    for node in ["node-a", "node-b"] {
        let _ = cluster.system(node).receptionist().start_private(
            "node/metrics",
            Service,
            service(node),
        );
    }
    cluster.advance(ONE_SYNC);

    cluster.system("node-a").receptionist().stop("node/metrics");
    cluster.advance(ONE_SYNC * 2);

    assert_eq!(ask(&mut cluster, "node-b", "node/metrics"), "node-b");
    let ops = cluster.system("node-a").receptionist().oplog_snapshot();
    assert!(ops.is_empty(), "a private label was announced as {ops:?}");
}

#[test]
fn a_restarted_actor_is_announced_again() {
    let mut cluster = trio(1);
    let config = RestartConfig {
        policy: RestartPolicy::Permanent,
        backoff: BackoffConfig {
            initial: Duration::from_millis(100),
            ..Default::default()
        },
        ..Default::default()
    };
    let local =
        cluster
            .system("node-a")
            .receptionist()
            .start_with_config("svc/a", ServiceFactory, config);
    cluster.advance(ONE_SYNC);
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");

    let _ = cluster.block_on(async move { local.send(Crash).await });
    cluster.advance(ONE_SYNC * 2);

    assert_eq!(ask(&mut cluster, "node-a", "svc/a"), "node-a");
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");
}
