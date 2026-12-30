//! Which actors one cluster member can call on another, under the simulator.
//!
//! These calls name the actor by label and skip the lookup.
//! `murmer-cluster-tests/tests/visibility.rs` covers edge clients.
#![cfg(feature = "sim")]

use std::sync::Arc;
use std::time::Duration;

use murmer::actor::ActorContext;
use murmer::cluster::net::Net;
use murmer::cluster::remote::run_actor_stream_writer;
use murmer::prelude::*;
use murmer::receptionist::Visibility;
use murmer::{
    ActorFactory, OpType, Receptionist, ResponseRegistry, RestartConfig, RestartPolicy, SimCluster,
    VersionVector,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Debug)]
struct Service;

impl Actor for Service {
    type State = ();
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = bool, remote = "visibility::Hello")]
struct Hello;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "visibility::Crash")]
struct Crash;

#[handlers]
impl Service {
    #[handler]
    fn hello(&self, _ctx: &ActorContext<Self>, _state: &mut (), _msg: Hello) -> bool {
        true
    }

    #[handler]
    fn crash(&self, _ctx: &ActorContext<Self>, _state: &mut (), _msg: Crash) {
        panic!("crash requested by the test");
    }
}

struct ServiceFactory;

impl ActorFactory for ServiceFactory {
    type Actor = Service;

    fn create(&mut self) -> (Service, ()) {
        (Service, ())
    }
}

/// Call the actor at `label` on node-a from node-b, whether or not node-b was
/// told about it.
fn call(cluster: &mut SimCluster, label: &str) -> Result<bool, String> {
    let (wire_tx, wire_rx) = mpsc::unbounded_channel();
    let responses = ResponseRegistry::new();
    let node_a = cluster.identity("node-a").node_id_string();
    let ours = Receptionist::new();
    ours.register_remote_from_node::<Service>(
        label,
        wire_tx,
        responses.clone(),
        &node_a,
        Visibility::Public,
    );
    let endpoint = ours.lookup::<Service>(label).unwrap();
    let net: Arc<dyn Net> = cluster.net("node-b").clone();
    let runtime = Arc::clone(cluster.system("node-b").receptionist().runtime());
    runtime.spawn(Box::pin(run_actor_stream_writer(
        net,
        Arc::clone(&runtime),
        node_a,
        label.to_string(),
        wire_rx,
        responses,
    )));
    cluster.block_on(async move { endpoint.send(Hello).await.map_err(|e| e.to_string()) })
}

#[test]
fn a_member_can_call_everything_but_private_actors() {
    let mut cluster = SimCluster::builder(1).node("node-a").node("node-b").build();
    cluster.mesh();
    cluster.advance(Duration::from_secs(6));

    let host = cluster.system("node-a").receptionist();
    let _ = host.start_public("svc/public", Service, ());
    let _ = host.start("svc/internal", Service, ());
    let own = host.start_private("svc/private", Service, ());

    assert_eq!(call(&mut cluster, "svc/public"), Ok(true));
    assert_eq!(call(&mut cluster, "svc/internal"), Ok(true));

    // A refusal must look like a missing actor, or it would confirm the label.
    let missing = call(&mut cluster, "svc/missing");
    assert!(missing.is_err());
    assert_eq!(call(&mut cluster, "svc/private"), missing);

    // The node that hosts it can still use it.
    assert_eq!(
        cluster.block_on(async move { own.send(Hello).await.map_err(|e| e.to_string()) }),
        Ok(true)
    );
}

#[test]
fn an_actor_keeps_its_visibility_when_it_restarts() {
    let mut cluster = SimCluster::builder(1).node("node-a").node("node-b").build();
    cluster.mesh();
    cluster.advance(Duration::from_secs(6));

    let host = cluster.system("node-a").receptionist().clone();
    let config = RestartConfig {
        policy: RestartPolicy::Transient,
        max_restarts: 1,
        ..Default::default()
    };
    let public = host.start_public_with_config("svc/public", ServiceFactory, config.clone());
    let private = host.start_private_with_config("svc/private", ServiceFactory, config);

    // One restart each, and then they give up.
    for _ in 0..2 {
        assert_eq!(call(&mut cluster, "svc/public"), Ok(true));
        assert!(call(&mut cluster, "svc/private").is_err());
        assert!(host.has_entry("svc/private"));

        for service in [&public, &private] {
            let service = service.clone();
            let _ = cluster.block_on(async move { service.send(Crash).await });
        }
        cluster.advance(Duration::from_secs(1));
    }
    assert!(!host.has_entry("svc/public"));
    assert!(!host.has_entry("svc/private"));

    // Edge clients heard about both lives of the public one. Nobody ever heard
    // about the private one.
    let for_edge_clients = host.public_ops_since(&VersionVector::new());
    let registered = |op: &&murmer::Op| matches!(op.op_type, OpType::Register { .. });
    assert_eq!(for_edge_clients.iter().filter(registered).count(), 2);
    for op in host.oplog_snapshot() {
        let (OpType::Register { label, .. } | OpType::Remove { label }) = op.op_type;
        assert_eq!(label, "svc/public");
    }
}
