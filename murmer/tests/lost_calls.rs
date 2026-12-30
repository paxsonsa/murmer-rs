//! What a caller hears when the actor ends before it gets to the call, under the
//! simulator.
#![cfg(feature = "sim")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use murmer::actor::ActorContext;
use murmer::prelude::*;
use murmer::{ActorFactory, CallError, RestartConfig, RestartPolicy, SimCluster};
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
fn call<T, F>(cluster: &SimCluster, call: F) -> impl Fn() -> Option<T> + use<T, F>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let answer = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&answer);
    let runtime = cluster.system("host").receptionist().runtime();
    runtime.spawn(Box::pin(async move {
        let answer = call.await;
        *slot.lock().unwrap() = Some(answer);
    }));
    move || answer.lock().unwrap().take()
}

/// Keep the actor busy with a call that crashes it after a second.
fn crash_later(cluster: &mut SimCluster) {
    let job = job(cluster, "host");
    let _ = call(cluster, async move { job.send_async(CrashLater).await });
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
        let answer = call(&cluster, async move { job.send(Hello).await });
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
        let answer = call(
            &cluster,
            async move { job.call("hello", no_arguments).await },
        );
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
    let answer = call(&cluster, async move { there.send(Hello).await });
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
        let answer = call(&cluster, async move { there.send(Hello).await });
        cluster.advance(LONG_ENOUGH);
        let answer = answer();
        assert!(matches!(answer, Some(Err(_))), "call {n}: {answer:?}");
    }
}
