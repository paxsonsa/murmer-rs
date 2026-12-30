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
use murmer::receptionist::ReceptionistConfig;
use murmer::{
    ActorFactory, BackoffConfig, Listing, ListingEvent, OpType, PoolRouter, ReceptionKey,
    Receptionist, RestartConfig, RestartPolicy, RoutingStrategy, SimCluster, WatchedListing,
};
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

/// Start an actor on node-a that comes back 100ms after it crashes.
fn start_restartable(cluster: &SimCluster, label: &str, max_restarts: u32) {
    let config = RestartConfig {
        policy: RestartPolicy::Permanent,
        max_restarts,
        backoff: BackoffConfig {
            initial: Duration::from_millis(100),
            ..Default::default()
        },
        ..Default::default()
    };
    let receptionist = cluster.system("node-a").receptionist();
    let _ = receptionist.start_with_config(label, ServiceFactory, config);
}

/// Crash an actor on node-a.
fn crash(cluster: &mut SimCluster, label: &str) {
    let receptionist = cluster.system("node-a").receptionist();
    let endpoint = receptionist.lookup::<Service>(label).unwrap();
    let _ = cluster.block_on(async move { endpoint.send(Crash).await });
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

fn group() -> ReceptionKey<Service> {
    ReceptionKey::new("services")
}

fn join(cluster: &SimCluster, node: &str, label: &str, group: ReceptionKey<Service>) {
    let receptionist = cluster.system(node).receptionist();
    receptionist.check_in(label, group);
}

fn members(cluster: &SimCluster, node: &str) -> Listing<Service> {
    cluster.system(node).receptionist().listing(group())
}

/// Call every actor the listing has yielded since the last time, and return the
/// nodes that answered.
fn ask_new_members(cluster: &mut SimCluster, listing: &mut Listing<Service>) -> Vec<String> {
    let new: Vec<_> = std::iter::from_fn(|| listing.try_next()).collect();
    new.into_iter()
        .map(|ep| {
            cluster
                .block_on(async move { ep.send(Where).await })
                .unwrap()
        })
        .collect()
}

/// The events since the last time, as `+label` and `-label`.
fn changes(watched: &mut WatchedListing<Service>) -> Vec<String> {
    std::iter::from_fn(|| watched.try_next())
        .map(|event| match event {
            ListingEvent::Added { label, .. } => format!("+{label}"),
            ListingEvent::Removed { label } => format!("-{label}"),
        })
        .collect()
}

/// The groups in each Register op, in log order.
fn announced_groups(receptionist: &Receptionist) -> Vec<Vec<String>> {
    receptionist
        .oplog_snapshot()
        .into_iter()
        .filter_map(|op| match op.op_type {
            OpType::Register { key_ids, .. } => Some(key_ids),
            OpType::Remove { .. } => None,
        })
        .collect()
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
    start_restartable(&cluster, "svc/a", 5);
    cluster.advance(ONE_SYNC);
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");

    crash(&mut cluster, "svc/a");
    cluster.advance(ONE_SYNC * 2);

    assert_eq!(ask(&mut cluster, "node-a", "svc/a"), "node-a");
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");
}

// ---------------------------------------------------------------------------
// Groups
// ---------------------------------------------------------------------------

#[test]
fn a_group_includes_actors_on_other_nodes() {
    let mut cluster = trio(1);
    let mut early = members(&cluster, "node-c");

    // svc/a joins before node-c has heard of it, and svc/b long after.
    start(&cluster, "node-a", "svc/a");
    join(&cluster, "node-a", "svc/a", group());
    start(&cluster, "node-b", "svc/b");
    cluster.advance(ONE_SYNC);
    assert_eq!(ask_new_members(&mut cluster, &mut early), ["node-a"]);

    join(&cluster, "node-b", "svc/b", group());
    cluster.advance(ONE_SYNC);
    assert_eq!(ask_new_members(&mut cluster, &mut early), ["node-b"]);

    let mut late = members(&cluster, "node-c");
    assert_eq!(
        ask_new_members(&mut cluster, &mut late),
        ["node-a", "node-b"]
    );
}

#[test]
fn a_pool_sends_work_to_other_nodes() {
    let mut cluster = trio(1);
    let pool = PoolRouter::new(
        cluster.system("node-c").receptionist(),
        group(),
        RoutingStrategy::RoundRobin,
    );
    for (node, label) in [("node-a", "svc/a"), ("node-b", "svc/b")] {
        start(&cluster, node, label);
        join(&cluster, node, label, group());
    }
    cluster.advance(ONE_SYNC);

    let mut answered = cluster.block_on(async move {
        [
            pool.send(Where).await.unwrap(),
            pool.send(Where).await.unwrap(),
        ]
    });
    answered.sort();
    assert_eq!(answered, ["node-a", "node-b"]);
}

#[test]
fn other_nodes_follow_a_label_to_the_actor_that_took_it_over() {
    let mut cluster = trio(1);
    let mut watched = cluster
        .system("node-b")
        .receptionist()
        .watched_listing(group());
    start(&cluster, "node-a", "svc/a");
    join(&cluster, "node-a", "svc/a", group());
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut watched), ["+svc/a"]);
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "node-a");

    let replacement = service("the replacement");
    let host = cluster.system("node-a").receptionist();
    let _ = host.start("svc/a", Service, replacement);
    cluster.advance(ONE_SYNC);
    assert_eq!(ask(&mut cluster, "node-a", "svc/a"), "the replacement");
    assert_eq!(ask(&mut cluster, "node-b", "svc/a"), "the replacement");

    // It didn't check in, so it isn't in the old one's group.
    assert_eq!(changes(&mut watched), ["-svc/a"]);
}

#[test]
fn a_group_loses_actors_that_stop_or_whose_node_is_gone() {
    let mut cluster = trio(1);
    let mut watched = cluster
        .system("node-b")
        .receptionist()
        .watched_listing(group());
    for label in ["svc/1", "svc/2"] {
        start(&cluster, "node-a", label);
        join(&cluster, "node-a", label, group());
    }
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut watched), ["+svc/1", "+svc/2"]);

    cluster.system("node-a").receptionist().stop("svc/1");
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut watched), ["-svc/1"]);

    // The rest leave with the node and come back with it.
    assert!(cluster.partition("node-a", "node-b"));
    drop_connection(&mut cluster, "node-a", "node-b");
    drop_connection(&mut cluster, "node-b", "node-a");
    cluster.pump();
    assert_eq!(changes(&mut watched), ["-svc/2"]);
    cluster.advance(ONE_SYNC * 2);
    assert_eq!(changes(&mut watched), ["+svc/2"]);
}

#[test]
fn joining_a_second_group_does_not_repeat_the_first() {
    let mut cluster = trio(1);
    let other = || ReceptionKey::<Service>::new("other");
    let (mut first, mut second) = {
        let b = cluster.system("node-b").receptionist();
        (b.watched_listing(group()), b.watched_listing(other()))
    };
    start(&cluster, "node-a", "svc/a");
    join(&cluster, "node-a", "svc/a", group());
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut first), ["+svc/a"]);

    join(&cluster, "node-a", "svc/a", other());
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut first), [""; 0]);
    assert_eq!(changes(&mut second), ["+svc/a"]);

    // Joining a group twice is the same as joining it once.
    let logged = cluster
        .system("node-a")
        .receptionist()
        .oplog_snapshot()
        .len();
    join(&cluster, "node-a", "svc/a", group());
    let a = cluster.system("node-a").receptionist();
    assert_eq!(a.oplog_snapshot().len(), logged);
}

#[test]
fn only_the_host_announces_a_group() {
    // node-b can put node-a's actor in a group of its own. That stays on node-b,
    // and a private actor's groups stay on the node that hosts it.
    let mut cluster = trio(1);
    start(&cluster, "node-a", "svc/a");
    cluster.advance(ONE_SYNC);
    join(&cluster, "node-b", "svc/a", group());
    let c = cluster.system("node-c").receptionist();
    let _ = c.start_private("svc/private", Service, service("node-c"));
    c.check_in("svc/private", group());
    cluster.advance(ONE_SYNC);

    let mut on_a = members(&cluster, "node-a");
    let mut on_b = members(&cluster, "node-b");
    let mut on_c = members(&cluster, "node-c");
    assert_eq!(ask_new_members(&mut cluster, &mut on_a), [""; 0]);
    assert_eq!(ask_new_members(&mut cluster, &mut on_b), ["node-a"]);
    assert_eq!(ask_new_members(&mut cluster, &mut on_c), ["node-c"]);
    for node in ["node-b", "node-c"] {
        let ops = cluster.system(node).receptionist().oplog_snapshot();
        assert!(ops.is_empty(), "{node} announced {ops:?}");
    }
}

#[test]
fn a_blip_window_does_not_lose_groups() {
    let mut cluster = SimCluster::builder(1).node("node-a").build();
    let config = ReceptionistConfig {
        blip_window: Some(Duration::from_millis(100)),
        ..Default::default()
    };
    let runtime = cluster.system("node-a").receptionist().runtime().clone();
    let receptionist = Receptionist::with_config_and_runtime(config, runtime);

    // Joining a group doesn't cut the window short.
    let _ = receptionist.start("svc/a", Service, service("node-a"));
    receptionist.check_in("svc/a", group());
    assert!(receptionist.oplog_snapshot().is_empty());

    cluster.advance(Duration::from_millis(150));
    assert_eq!(announced_groups(&receptionist), [["services"]]);

    receptionist.check_in("svc/a", ReceptionKey::<Service>::new("other"));
    assert_eq!(
        announced_groups(&receptionist),
        [vec!["services"], vec!["services", "other"]]
    );
}

#[test]
fn a_restarted_actor_returns_to_its_groups() {
    let mut cluster = trio(1);
    let other = || ReceptionKey::<Service>::new("other");
    let watch = |node, key| {
        cluster
            .system(node)
            .receptionist()
            .watched_listing::<Service>(key)
    };
    let mut on_a = watch("node-a", group());
    let mut on_b = watch("node-b", group());
    let mut other_on_b = watch("node-b", other());

    start_restartable(&cluster, "svc/a", 2);
    join(&cluster, "node-a", "svc/a", group());
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut on_a), ["+svc/a"]);
    assert_eq!(changes(&mut on_b), ["+svc/a"]);

    crash(&mut cluster, "svc/a");
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut on_a), ["-svc/a", "+svc/a"]);
    assert_eq!(changes(&mut on_b), ["-svc/a", "+svc/a"]);

    // It keeps them through a second restart, with one it joined in between.
    join(&cluster, "node-a", "svc/a", other());
    crash(&mut cluster, "svc/a");
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut on_a), ["-svc/a", "+svc/a"]);
    assert_eq!(changes(&mut on_b), ["-svc/a", "+svc/a"]);
    assert_eq!(changes(&mut other_on_b), ["+svc/a"]);
    let mut late = members(&cluster, "node-b");
    assert_eq!(ask_new_members(&mut cluster, &mut late), ["node-a"]);

    // That was its last restart, so now it leaves for good.
    crash(&mut cluster, "svc/a");
    cluster.advance(ONE_SYNC);
    assert_eq!(changes(&mut on_a), ["-svc/a"]);
    assert_eq!(changes(&mut on_b), ["-svc/a"]);
}
