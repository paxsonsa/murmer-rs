//! `ctx.reply()`, `ctx.reply_sender()` and `ctx.forward()`, however the call got
//! to the actor.
#![cfg(feature = "sim")]

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use murmer::actor::ActorContext;
use murmer::prelude::*;
use murmer::{RemoteInvocation, ReplySender, Runtime, SimCluster, SimWorld, run_node_receiver};
use tokio::sync::mpsc;

const LABEL: &str = "desk";
/// How long a node takes to learn about an actor on another node.
const ONE_SYNC: Duration = Duration::from_secs(6);
const A_SECOND: Duration = Duration::from_secs(1);

/// Answers in every way it can. What the handlers return must not reach a caller.
#[derive(Debug)]
struct Desk;

#[derive(Default)]
struct DeskState {
    /// Callers waiting for someone to ring the bell.
    waiting: Vec<ReplySender<String>>,
    clerk: Option<Endpoint<Clerk>>,
}

impl Actor for Desk {
    type State = DeskState;
}

#[handlers]
impl Desk {
    #[handler]
    fn early(&self, ctx: &ActorContext<Self>, _state: &mut DeskState) -> String {
        assert!(ctx.reply("early".to_string()));
        assert!(!ctx.reply("too late".to_string()));
        "the return value".to_string()
    }

    #[handler]
    async fn later(&self, ctx: &ActorContext<Self>, _state: &mut DeskState) -> String {
        let reply = ctx.reply_sender::<String>();
        let runtime = Arc::clone(ctx.receptionist().runtime());
        ctx.spawn(async move {
            runtime.sleep(A_SECOND).await;
            reply.send("later".to_string());
        });
        "the return value".to_string()
    }

    #[handler]
    fn wait_for_bell(&self, ctx: &ActorContext<Self>, state: &mut DeskState) -> String {
        state.waiting.push(ctx.reply_sender());
        "the return value".to_string()
    }

    #[handler]
    fn ring(&self, _ctx: &ActorContext<Self>, state: &mut DeskState) -> u32 {
        let waiting = std::mem::take(&mut state.waiting);
        waiting
            .iter()
            .map(|caller| caller.send("ding".to_string()) as u32)
            .sum()
    }

    #[handler]
    fn ask_clerk(&self, ctx: &ActorContext<Self>, state: &mut DeskState) -> String {
        assert!(ctx.forward(state.clerk.as_ref().unwrap(), Ask));
        "the return value".to_string()
    }

    #[handler]
    fn refuse(&self, ctx: &ActorContext<Self>, _state: &mut DeskState) -> Result<u32, String> {
        ctx.reply::<Result<u32, String>>(Err("closed".to_string()));
        Ok(0)
    }

    #[handler]
    async fn work(&mut self, ctx: &ActorContext<Self>, _state: &mut DeskState) -> u32 {
        let runtime = Arc::clone(ctx.receptionist().runtime());
        runtime.sleep(A_SECOND).await;
        1
    }

    #[handler]
    fn forget(&self, ctx: &ActorContext<Self>, _state: &mut DeskState) -> String {
        drop(ctx.reply_sender::<String>());
        "the return value".to_string()
    }
}

#[derive(Debug)]
struct Clerk;

impl Actor for Clerk {
    type State = ();
}

#[handlers]
impl Clerk {
    #[handler]
    fn ask(&self, _ctx: &ActorContext<Self>, _state: &mut ()) -> String {
        "from the clerk".to_string()
    }

    #[handler]
    async fn nap(&mut self, ctx: &ActorContext<Self>, _state: &mut ()) {
        let runtime = Arc::clone(ctx.receptionist().runtime());
        runtime.sleep(A_SECOND).await;
    }
}

/// The same handlers, called by name.
#[murmer::remote]
trait ByName {
    fn early() -> String;
    fn later() -> String;
    fn wait_for_bell() -> String;
    fn ring() -> u32;
    fn ask_clerk() -> String;
    fn refuse() -> Result<u32, String>;
    fn work() -> u32;
    fn forget() -> String;
}

fn cluster() -> SimCluster {
    let mut cluster = SimCluster::builder(1).node("host").node("caller").build();
    cluster.mesh();
    cluster.pump();
    let host = cluster.system("host");
    let state = DeskState {
        clerk: Some(host.start_actor("clerk", Clerk, ())),
        ..DeskState::default()
    };
    let _ = host.start_actor(LABEL, Desk, state);
    cluster.advance(ONE_SYNC);
    cluster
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

/// Every way to call the desk: from its own node and from another one, with the
/// message types and by name.
fn every_way(check: impl Fn(&mut SimCluster, &str, Desks)) {
    for node in ["host", "caller"] {
        for by_name in [false, true] {
            let mut cluster = cluster();
            let system = cluster.system(node);
            let desk = if by_name {
                Desks::ByName(system.receptionist().lookup_as(LABEL).unwrap())
            } else {
                Desks::Typed(system.lookup(LABEL).unwrap())
            };
            let from = format!("from {node}, by name: {by_name}");
            check(&mut cluster, &from, desk);
        }
    }
}

#[derive(Clone)]
enum Desks {
    Typed(Endpoint<Desk>),
    ByName(ByName),
}

macro_rules! ask {
    ($desk:expr, $handler:ident) => {{
        let desk = $desk.clone();
        async move {
            match desk {
                Desks::Typed(desk) => DeskExt::$handler(&desk).await,
                Desks::ByName(desk) => desk.$handler().await,
            }
        }
    }};
}

fn runtime(cluster: &SimCluster) -> Arc<dyn Runtime> {
    Arc::clone(cluster.system("host").receptionist().runtime())
}

#[test]
fn an_early_reply_reaches_the_caller() {
    every_way(|cluster, from, desk| {
        let answer = call(&runtime(cluster), ask!(desk, early));
        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(&answer, Some(Ok(a)) if a == "early"),
            "{from}: {answer:?}"
        );
    });
}

#[test]
fn a_reply_can_come_after_the_handler_returned() {
    every_way(|cluster, from, desk| {
        let answer = call(&runtime(cluster), ask!(desk, later));
        cluster.advance(A_SECOND / 2);
        assert!(answer().is_none(), "{from}: too early");
        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(&answer, Some(Ok(a)) if a == "later"),
            "{from}: {answer:?}"
        );
    });
}

#[test]
fn another_actor_can_answer() {
    every_way(|cluster, from, desk| {
        let answer = call(&runtime(cluster), ask!(desk, ask_clerk));
        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(&answer, Some(Ok(a)) if a == "from the clerk"),
            "{from}: {answer:?}"
        );
    });
}

#[test]
fn a_reply_can_be_an_error() {
    every_way(|cluster, from, desk| {
        let answer = call(&runtime(cluster), ask!(desk, refuse));
        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(&answer, Some(Ok(Err(e))) if e == "closed"),
            "{from}: {answer:?}"
        );
    });
}

#[test]
fn a_call_fails_if_the_reply_is_forgotten() {
    every_way(|cluster, from, desk| {
        let answer = call(&runtime(cluster), ask!(desk, forget));
        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(answer, Some(Err(SendError::ResponseDropped))),
            "{from}: {answer:?}"
        );
    });
}

/// All of these calls use one stream. The first ones only get an answer because of
/// the last one.
#[test]
fn a_call_that_waits_for_its_reply_does_not_hold_up_the_next() {
    every_way(|cluster, from, desk| {
        let runtime = runtime(cluster);
        let waiting: Vec<_> = (0..3)
            .map(|_| call(&runtime, ask!(desk, wait_for_bell)))
            .collect();
        cluster.advance(A_SECOND);
        let rung = call(&runtime, ask!(desk, ring));
        cluster.advance(A_SECOND);

        let rung = rung();
        assert!(matches!(rung, Some(Ok(3))), "{from}: {rung:?}");
        for answer in waiting {
            let answer = answer();
            assert!(
                matches!(&answer, Some(Ok(a)) if a == "ding"),
                "{from}: {answer:?}"
            );
        }
    });
}

#[test]
fn a_forwarded_call_does_not_hold_up_the_next() {
    every_way(|cluster, from, desk| {
        let runtime = runtime(cluster);
        let clerk = cluster.system("host").lookup::<Clerk>("clerk").unwrap();
        let _ = call(&runtime, async move { clerk.nap().await });
        cluster.pump();
        let forwarded = call(&runtime, ask!(desk, ask_clerk));
        let next = call(&runtime, ask!(desk, early));
        cluster.advance(A_SECOND / 2);
        let next = next();
        assert!(
            matches!(&next, Some(Ok(a)) if a == "early"),
            "{from}: {next:?}"
        );
        assert!(forwarded().is_none(), "{from}: the clerk is awake");

        cluster.advance(A_SECOND);
        let forwarded = forwarded();
        assert!(matches!(&forwarded, Some(Ok(_))), "{from}: {forwarded:?}");
    });
}

#[test]
fn a_late_reply_does_not_wait_for_the_next_handler() {
    every_way(|cluster, from, desk| {
        let runtime = runtime(cluster);
        let later = call(&runtime, ask!(desk, later));
        cluster.advance(A_SECOND * 3 / 4);
        let work = call(&runtime, ask!(desk, work));
        cluster.advance(A_SECOND / 2);

        assert!(
            work().is_none(),
            "{from}: the next handler has already returned"
        );
        let later = later();
        assert!(
            matches!(&later, Some(Ok(a)) if a == "later"),
            "{from}: {later:?}"
        );
    });
}

#[test]
fn a_reply_can_come_after_the_actor_stopped() {
    every_way(|cluster, from, desk| {
        let runtime = runtime(cluster);
        let answer = call(&runtime, ask!(desk, later));
        cluster.advance(A_SECOND / 4);
        cluster.system("host").receptionist().stop(LABEL);
        cluster.advance(A_SECOND / 4);
        let next = call(&runtime, ask!(desk, early));
        cluster.advance(A_SECOND / 4);
        let next = next();
        assert!(matches!(next, Some(Err(_))), "{from}: {next:?}");

        cluster.advance(A_SECOND);
        let answer = answer();
        assert!(
            matches!(&answer, Some(Ok(a)) if a == "later"),
            "{from}: {answer:?}"
        );
    });
}

/// An actor gets one call at a time from each node.
#[test]
fn a_node_with_many_calls_does_not_crowd_out_the_others() {
    let mut cluster = SimCluster::builder(1)
        .node("host")
        .node("busy")
        .node("caller")
        .build();
    cluster.mesh();
    cluster.pump();
    let _ = cluster
        .system("host")
        .start_actor(LABEL, Desk, DeskState::default());
    cluster.advance(ONE_SYNC);
    let runtime = runtime(&cluster);

    let busy = cluster.system("busy").lookup::<Desk>(LABEL).unwrap();
    let many: Vec<_> = (0..20)
        .map(|_| {
            let desk = busy.clone();
            call(&runtime, async move { desk.work().await })
        })
        .collect();
    cluster.advance(A_SECOND / 2);
    let desk = cluster.system("caller").lookup::<Desk>(LABEL).unwrap();
    let answer = call(&runtime, async move { desk.work().await });

    cluster.advance(A_SECOND * 3);
    assert!(matches!(answer(), Some(Ok(1))));
    let done = many.iter().filter(|answer| answer().is_some()).count();
    assert!((1..5).contains(&done), "{done}");
}

/// `run_node_receiver` stands in for a node in tests that have no cluster.
#[test]
fn a_node_receiver_waits_for_late_replies() {
    let mut world = SimWorld::new(1);
    let host = world.system().receptionist().clone();
    let desk = host.start(LABEL, Desk, DeskState::default());
    let runtime = Arc::clone(host.runtime());
    let (calls, calls_rx) = mpsc::unbounded_channel();
    let (responses_tx, mut responses) = mpsc::unbounded_channel();
    runtime.spawn(Box::pin(run_node_receiver(
        Arc::new(host),
        calls_rx,
        responses_tx,
    )));

    for (call_id, handler) in [(1, "@wait_for_bell"), (2, "@early")] {
        let no_arguments = vec![0x90];
        calls
            .send(RemoteInvocation {
                call_id,
                actor_label: LABEL.to_string(),
                message_type: handler.to_string(),
                payload: no_arguments,
            })
            .unwrap();
    }
    drop(calls);
    world.pump();
    assert_eq!(responses.try_recv().unwrap().call_id, 2);
    assert!(responses.try_recv().is_err());

    let rung = call(&runtime, async move { desk.ring().await });
    world.pump();
    assert!(matches!(rung(), Some(Ok(1))));
    assert_eq!(responses.try_recv().unwrap().call_id, 1);
}
