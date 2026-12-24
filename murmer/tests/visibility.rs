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
use murmer::{Receptionist, ResponseRegistry, SimCluster};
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

#[handlers]
impl Service {
    #[handler]
    fn hello(&self, _ctx: &ActorContext<Self>, _state: &mut (), _msg: Hello) -> bool {
        true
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
