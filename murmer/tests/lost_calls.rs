//! What a caller hears when the actor ends before it gets to the call, under the
//! simulator.
#![cfg(feature = "sim")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use murmer::actor::ActorContext;
use murmer::cluster::error::ClusterError;
use murmer::cluster::framing::ControlMessage;
use murmer::cluster::net::{IncomingConnection, Net, NodeId, PeerAddr, RecvHalf, SendHalf};
use murmer::cluster::remote::run_actor_stream_writer;
use murmer::prelude::*;
use murmer::{
    ActorFactory, CallError, ResponseRegistry, RestartConfig, RestartPolicy, Runtime, SimCluster,
    SimWorld,
};
use serde::{Deserialize, Serialize};

const LABEL: &str = "job";
const ONE_SYNC: Duration = Duration::from_secs(6);
const LONG_ENOUGH: Duration = Duration::from_secs(300);

#[derive(Debug)]
struct Job;

impl Actor for Job {
    type State = ();
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "lost_calls::CrashLater")]
struct CrashLater;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = bool, remote = "lost_calls::Hello")]
struct Hello;

#[handlers]
impl Job {
    #[handler]
    async fn crash_later(&mut self, ctx: &ActorContext<Self>, _state: &mut (), _msg: CrashLater) {
        let runtime = Arc::clone(ctx.receptionist().runtime());
        runtime.sleep(Duration::from_secs(1)).await;
        panic!("crash requested by the test");
    }

    #[handler]
    fn hello(&self, _ctx: &ActorContext<Self>, _state: &mut (), _msg: Hello) -> bool {
        true
    }
}

struct Jobs;

impl ActorFactory for Jobs {
    type Actor = Job;

    fn create(&mut self) -> (Job, ()) {
        (Job, ())
    }
}

fn cluster() -> SimCluster {
    let mut cluster = SimCluster::builder(1).node("host").node("caller").build();
    cluster.mesh();
    cluster.pump();
    cluster
}

fn job(cluster: &SimCluster, node: &str) -> Endpoint<Job> {
    cluster.system(node).lookup::<Job>(LABEL).unwrap()
}

/// Make a call in the background. The result is `None` until it has an answer.
fn call<T, F>(runtime: &Arc<dyn Runtime>, call: F) -> impl Fn() -> Option<T> + use<T, F>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let answer = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&answer);
    runtime.spawn(Box::pin(async move {
        let answer = call.await;
        *slot.lock().unwrap() = Some(answer);
    }));
    move || answer.lock().unwrap().take()
}

fn runtime(cluster: &SimCluster) -> Arc<dyn Runtime> {
    Arc::clone(cluster.system("host").receptionist().runtime())
}

/// Keep the actor busy with a call that crashes it after a second.
fn crash_later(cluster: &mut SimCluster) {
    let job = job(cluster, "host");
    let _ = call(&runtime(cluster), async move {
        job.send_async(CrashLater).await
    });
    cluster.advance(Duration::from_millis(100));
}

#[test]
fn a_waiting_call_fails_on_every_node_when_the_actor_crashes() {
    for node in ["host", "caller"] {
        let mut cluster = cluster();
        let _ = cluster.system("host").start_actor(LABEL, Job, ());
        cluster.advance(ONE_SYNC);
        let job = job(&cluster, node);

        crash_later(&mut cluster);
        let answer = call(&runtime(&cluster), async move { job.send(Hello).await });
        cluster.advance(LONG_ENOUGH);

        let answer = answer();
        assert!(
            matches!(answer, Some(Err(SendError::ResponseDropped))),
            "from {node}: {answer:?}"
        );
    }
}

#[test]
fn a_waiting_call_by_name_fails_on_every_node_when_the_actor_crashes() {
    for node in ["host", "caller"] {
        let mut cluster = cluster();
        let _ = cluster.system("host").start_actor(LABEL, Job, ());
        cluster.advance(ONE_SYNC);
        let receptionist = cluster.system(node).receptionist();
        let job = receptionist.lookup_untyped(LABEL).unwrap();

        crash_later(&mut cluster);
        let no_arguments = vec![0x90];
        let answer = call(&runtime(&cluster), async move {
            job.call("hello", no_arguments).await
        });
        cluster.advance(LONG_ENOUGH);

        let answer = answer();
        assert!(
            matches!(
                answer,
                Some(Err(CallError::Send(SendError::ResponseDropped)))
            ),
            "from {node}: {answer:?}"
        );
    }
}

#[test]
fn a_waiting_call_from_another_node_survives_a_restart() {
    let mut cluster = cluster();
    let config = RestartConfig {
        policy: RestartPolicy::Transient,
        ..Default::default()
    };
    let host = cluster.system("host").receptionist();
    let _ = host.start_with_config(LABEL, Jobs, config);
    cluster.advance(ONE_SYNC);
    let there = job(&cluster, "caller");

    crash_later(&mut cluster);
    let answer = call(&runtime(&cluster), async move { there.send(Hello).await });
    cluster.advance(LONG_ENOUGH);

    let answer = answer();
    assert!(matches!(answer, Some(Ok(true))), "{answer:?}");
}

/// The caller keeps its endpoint, so it can still call after the actor is gone.
#[test]
fn every_call_to_an_actor_that_is_gone_fails() {
    let mut cluster = cluster();
    let _ = cluster.system("host").start_actor(LABEL, Job, ());
    cluster.advance(ONE_SYNC);
    let there = job(&cluster, "caller");
    cluster.system("host").receptionist().stop(LABEL);
    cluster.pump();

    for n in 1..=5 {
        let there = there.clone();
        let answer = call(&runtime(&cluster), async move { there.send(Hello).await });
        cluster.advance(LONG_ENOUGH);
        let answer = answer();
        assert!(matches!(answer, Some(Err(_))), "call {n}: {answer:?}");
    }
}

enum BrokenNet {
    CannotConnect,
    ClosesEveryStream,
}

/// Writing to it still works for a while, because the data only goes into a
/// buffer.
struct ClosedByPeer;

#[async_trait]
impl SendHalf for ClosedByPeer {
    async fn write_all(&mut self, _buf: &[u8]) -> Result<(), ClusterError> {
        Ok(())
    }

    fn finish(&mut self) -> Result<(), ClusterError> {
        Ok(())
    }
}

#[async_trait]
impl RecvHalf for ClosedByPeer {
    async fn read(&mut self, _buf: &mut [u8]) -> Result<Option<usize>, ClusterError> {
        Ok(None)
    }
}

#[async_trait]
impl Net for BrokenNet {
    async fn open_actor_stream(
        &self,
        _node_id: &str,
    ) -> Result<(Box<dyn SendHalf>, Box<dyn RecvHalf>), ClusterError> {
        match self {
            Self::CannotConnect => Err(ClusterError::Connection("no route".to_string())),
            Self::ClosesEveryStream => Ok((Box::new(ClosedByPeer), Box::new(ClosedByPeer))),
        }
    }

    fn node_id(&self) -> NodeId {
        unimplemented!()
    }

    fn local_addr(&self) -> std::net::SocketAddr {
        unimplemented!()
    }

    async fn connect(&self, _addr: PeerAddr) -> Result<IncomingConnection, ClusterError> {
        unimplemented!()
    }

    async fn send_control(&self, _: &str, _: ControlMessage) -> Result<(), ClusterError> {
        unimplemented!()
    }

    async fn broadcast_control(&self, _msg: &ControlMessage) {
        unimplemented!()
    }

    async fn connected_nodes(&self) -> Vec<String> {
        unimplemented!()
    }

    async fn remove_connection(&self, _node_id: &str) {
        unimplemented!()
    }
}

/// Call an actor over a broken connection, once before murmer has noticed and
/// once after.
fn call_over(net: BrokenNet) -> [Option<Result<bool, SendError>>; 2] {
    let mut world = SimWorld::new(1);
    let receptionist = world.system().receptionist().clone();
    let runtime = Arc::clone(receptionist.runtime());
    let (wire_tx, wire_rx) = tokio::sync::mpsc::unbounded_channel();
    let responses = ResponseRegistry::new();
    receptionist.register_remote_from_node::<Job>(
        LABEL,
        wire_tx,
        responses.clone(),
        "other",
        Visibility::Internal,
    );
    let job = receptionist.lookup::<Job>(LABEL).unwrap();
    let hello = || {
        let job = job.clone();
        call(&runtime, async move { job.send(Hello).await })
    };

    let before = hello();
    world.pump();
    runtime.spawn(Box::pin(run_actor_stream_writer(
        Arc::new(net),
        Arc::clone(&runtime),
        "other".to_string(),
        LABEL.to_string(),
        wire_rx,
        responses,
    )));
    world.pump();
    let after = hello();
    world.advance(LONG_ENOUGH);
    [before(), after()]
}

#[test]
fn calls_fail_if_the_connection_is_broken() {
    for net in [BrokenNet::CannotConnect, BrokenNet::ClosesEveryStream] {
        let answers = call_over(net);
        assert!(
            matches!(answers, [Some(Err(_)), Some(Err(_))]),
            "{answers:?}"
        );
    }
}

/// So that Python can raise `ActorUnavailable`.
#[test]
fn a_caller_can_tell_that_a_call_was_never_sent() {
    let answers = call_over(BrokenNet::CannotConnect);
    for answer in &answers {
        assert!(
            matches!(
                answer,
                Some(Err(SendError::ResponseDropped | SendError::WireClosed))
            ),
            "{answers:?}"
        );
    }
}
