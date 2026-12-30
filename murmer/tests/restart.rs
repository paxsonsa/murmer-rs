//! Actors with a restart policy, and labels that are used twice, under the
//! simulator.
//!
//! `registry_sync.rs` covers what other nodes see of a restart.
#![cfg(feature = "sim")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use murmer::actor::ActorContext;
use murmer::prelude::*;
use murmer::{ActorFactory, BackoffConfig, RestartConfig, RestartPolicy, SimWorld};
use serde::{Deserialize, Serialize};

const LABEL: &str = "job";
/// A job that watches this label crashes when it hears that nobody has it.
const POISON: &str = "poison";
const FIRST_DELAY: Duration = Duration::from_millis(100);
const LONG_ENOUGH: Duration = Duration::from_secs(300);

// ---------------------------------------------------------------------------
// The actor under test
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Job;

struct JobState {
    name: String,
    terminated: Vec<String>,
}

impl Actor for Job {
    type State = JobState;

    fn on_actor_terminated(&mut self, state: &mut JobState, event: &ActorTerminated) {
        assert_ne!(event.label, POISON, "crash requested by the test");
        state
            .terminated
            .push(format!("{}: {:?}", event.label, event.reason));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = String, remote = "restart::Name")]
struct Name;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "restart::Crash")]
struct Crash;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "restart::CrashAfter")]
struct CrashAfter {
    millis: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "restart::WatchJob")]
struct WatchJob;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "restart::WatchPoison")]
struct WatchPoison;

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = Vec<String>, remote = "restart::Terminated")]
struct Terminated;

#[handlers]
impl Job {
    #[handler]
    fn name(&self, _ctx: &ActorContext<Self>, state: &mut JobState, _msg: Name) -> String {
        state.name.clone()
    }

    #[handler]
    fn crash(&self, _ctx: &ActorContext<Self>, _state: &mut JobState, _msg: Crash) {
        panic!("crash requested by the test");
    }

    #[handler]
    async fn crash_after(
        &mut self,
        ctx: &ActorContext<Self>,
        _state: &mut JobState,
        msg: CrashAfter,
    ) {
        let runtime = Arc::clone(ctx.receptionist().runtime());
        runtime.sleep(Duration::from_millis(msg.millis)).await;
        panic!("crash requested by the test");
    }

    #[handler]
    fn watch_job(&self, ctx: &ActorContext<Self>, _state: &mut JobState, _msg: WatchJob) {
        ctx.watch(LABEL);
    }

    #[handler]
    fn watch_poison(&self, ctx: &ActorContext<Self>, _state: &mut JobState, _msg: WatchPoison) {
        ctx.watch(POISON);
    }

    #[handler]
    fn terminated(
        &self,
        _ctx: &ActorContext<Self>,
        state: &mut JobState,
        _msg: Terminated,
    ) -> Vec<String> {
        std::mem::take(&mut state.terminated)
    }
}

fn named(name: impl Into<String>) -> JobState {
    JobState {
        name: name.into(),
        terminated: Vec::new(),
    }
}

/// Names its actors `<name> 1`, `<name> 2` and so on.
struct Jobs {
    name: &'static str,
    created: Arc<AtomicU32>,
}

impl ActorFactory for Jobs {
    type Actor = Job;

    fn create(&mut self) -> (Job, JobState) {
        let n = self.created.fetch_add(1, Ordering::Relaxed) + 1;
        (Job, named(format!("{} {n}", self.name)))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn config(policy: RestartPolicy) -> RestartConfig {
    RestartConfig {
        policy,
        max_restarts: 5,
        window: Duration::from_secs(60),
        backoff: BackoffConfig {
            initial: FIRST_DELAY,
            max: Duration::from_secs(30),
            multiplier: 2.0,
        },
    }
}

/// Start an actor that restarts, and return it with the number of times it was
/// created.
fn start(
    world: &SimWorld,
    name: &'static str,
    policy: RestartPolicy,
) -> (Endpoint<Job>, Arc<AtomicU32>) {
    let created = Arc::new(AtomicU32::new(0));
    let factory = Jobs {
        name,
        created: created.clone(),
    };
    let job = world
        .system()
        .start_with_config(LABEL, factory, config(policy));
    (job, created)
}

/// The name of the actor that has the label now.
fn who(world: &mut SimWorld) -> Option<String> {
    let job = world.system().lookup::<Job>(LABEL)?;
    Some(world.send(&job, Name).unwrap())
}

/// Crash the actor and return how long it was gone.
fn time_to_restart(world: &mut SimWorld, job: &Endpoint<Job>) -> Duration {
    let _ = world.send(job, Crash);
    let crashed = world.now();
    while !world.system().receptionist().has_entry(LABEL) {
        world.advance(Duration::from_millis(10));
        assert!(world.now() - crashed < LONG_ENOUGH, "it never came back");
    }
    world.now() - crashed
}

// ---------------------------------------------------------------------------
// Stopping an actor that is between two lives
// ---------------------------------------------------------------------------

#[test]
fn an_actor_stopped_during_the_delay_stays_stopped() {
    let mut world = SimWorld::new(1);
    let (job, created) = start(&world, "a", RestartPolicy::Transient);
    let _ = world.send(&job, Crash);
    world.advance(FIRST_DELAY / 2);

    world.system().stop(LABEL);
    world.advance(LONG_ENOUGH);

    assert_eq!(who(&mut world), None);
    assert_eq!(created.load(Ordering::Relaxed), 1);
    assert!(world.send(&job, Name).is_err());
}

#[test]
fn an_actor_deregistered_during_the_delay_stays_gone() {
    let mut world = SimWorld::new(1);
    let (job, _) = start(&world, "a", RestartPolicy::Transient);
    let _ = world.send(&job, Crash);

    world.system().receptionist().deregister(LABEL);
    world.advance(LONG_ENOUGH);

    assert_eq!(who(&mut world), None);
}

#[test]
fn an_actor_that_crashes_after_it_was_told_to_stop_stays_stopped() {
    let mut world = SimWorld::new(1);
    let (job, _) = start(&world, "a", RestartPolicy::Transient);
    let runtime = Arc::clone(world.system().receptionist().runtime());
    runtime.spawn(Box::pin(async move {
        let _ = job.send_async(CrashAfter { millis: 50 }).await;
    }));
    world.advance(Duration::from_millis(10));

    // It's still working on the call, and will panic in it.
    world.system().stop(LABEL);
    world.advance(LONG_ENOUGH);

    assert_eq!(who(&mut world), None);
}

#[test]
fn an_actor_stopped_while_it_is_being_made_again_stays_stopped() {
    struct StoppedInCreate(Receptionist, u32);

    impl ActorFactory for StoppedInCreate {
        type Actor = Job;

        fn create(&mut self) -> (Job, JobState) {
            self.1 += 1;
            if self.1 == 2 {
                self.0.stop(LABEL);
            }
            (Job, named("a"))
        }
    }

    let mut world = SimWorld::new(1);
    let factory = StoppedInCreate(world.system().receptionist().clone(), 0);
    let job = world
        .system()
        .start_with_config(LABEL, factory, config(RestartPolicy::Transient));
    let _ = world.send(&job, Crash);
    world.advance(LONG_ENOUGH);

    assert_eq!(who(&mut world), None);
    assert!(world.send(&job, Name).is_err());
}

/// `Permanent` comes back from a stop, so it has to come back from this one too.
#[test]
fn a_permanent_actor_comes_back_from_a_stop_during_the_delay() {
    let mut world = SimWorld::new(1);
    let (job, _) = start(&world, "a", RestartPolicy::Permanent);
    let _ = world.send(&job, Crash);

    world.system().stop(LABEL);
    world.advance(FIRST_DELAY);

    assert_eq!(who(&mut world).as_deref(), Some("a 2"));
}

// ---------------------------------------------------------------------------
// Using a label twice
// ---------------------------------------------------------------------------

#[test]
fn an_actor_started_during_the_delay_keeps_the_label() {
    for policy in [RestartPolicy::Transient, RestartPolicy::Permanent] {
        let mut world = SimWorld::new(1);
        let (old, created) = start(&world, "a", policy);
        let _ = world.send(&old, Crash);
        world.advance(FIRST_DELAY / 2);

        let _new = world.system().start(LABEL, Job, named("b"));
        world.advance(LONG_ENOUGH);

        assert_eq!(who(&mut world).as_deref(), Some("b"), "{policy:?}");
        assert_eq!(created.load(Ordering::Relaxed), 1, "{policy:?}");
        assert!(world.send(&old, Name).is_err(), "{policy:?}");
    }
}

#[test]
fn a_replacement_restarts_by_its_own_policy() {
    let mut world = SimWorld::new(1);
    let (old, _) = start(&world, "a", RestartPolicy::Permanent);
    let _ = world.send(&old, Crash);
    let (new, _) = start(&world, "b", RestartPolicy::Transient);
    world.advance(LONG_ENOUGH);
    assert_eq!(who(&mut world).as_deref(), Some("b 1"));

    let _ = world.send(&new, Crash);
    world.advance(FIRST_DELAY);
    assert_eq!(who(&mut world).as_deref(), Some("b 2"));

    let _ = world.send(&new, Crash);
    world.system().stop(LABEL);
    world.advance(LONG_ENOUGH);
    assert_eq!(who(&mut world), None);
}

#[test]
fn starting_an_actor_with_a_label_in_use_replaces_the_old_one() {
    for policy in [
        RestartPolicy::Temporary,
        RestartPolicy::Transient,
        RestartPolicy::Permanent,
    ] {
        let mut world = SimWorld::new(1);
        let (old, _) = start(&world, "a", policy);
        assert_eq!(who(&mut world).as_deref(), Some("a 1"));
        let watcher = world.system().start("watcher", Job, named("watcher"));
        world.send(&watcher, WatchJob).unwrap();

        let new = world.system().start(LABEL, Job, named("b"));
        world.advance(LONG_ENOUGH);

        assert_eq!(who(&mut world).as_deref(), Some("b"), "{policy:?}");
        assert_eq!(world.send(&new, Name).unwrap(), "b", "{policy:?}");
        assert!(world.send(&old, Name).is_err(), "{policy:?}");
        assert_eq!(
            world.send(&watcher, Terminated).unwrap(),
            ["job: Stopped"],
            "{policy:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// The delay
// ---------------------------------------------------------------------------

#[test]
fn the_delay_grows_until_the_actor_has_run_for_a_whole_window() {
    let mut world = SimWorld::new(1);
    let (job, _) = start(&world, "a", RestartPolicy::Transient);
    let ms = Duration::from_millis;

    assert_eq!(time_to_restart(&mut world, &job), ms(100));
    assert_eq!(time_to_restart(&mut world, &job), ms(200));

    world.advance(Duration::from_secs(59));
    assert_eq!(time_to_restart(&mut world, &job), ms(400));

    world.advance(Duration::from_secs(61));
    assert_eq!(time_to_restart(&mut world, &job), ms(100));
    assert_eq!(time_to_restart(&mut world, &job), ms(200));
}

#[test]
fn an_actor_that_crashes_now_and_then_always_waits_the_first_delay() {
    let mut world = SimWorld::new(1);
    let (job, _) = start(&world, "a", RestartPolicy::Transient);

    for _ in 0..8 {
        world.advance(Duration::from_secs(600));
        assert_eq!(time_to_restart(&mut world, &job), FIRST_DELAY);
    }
}

// ---------------------------------------------------------------------------
// Giving up
// ---------------------------------------------------------------------------

#[test]
fn a_watcher_can_tell_a_crash_from_giving_up() {
    let mut world = SimWorld::new(1);
    let mut events = world.system().subscribe_events();
    let (job, _) = start(&world, "a", RestartPolicy::Transient);
    let watcher = world.system().start("watcher", Job, named("watcher"));

    let mut heard = Vec::new();
    for _ in 0..6 {
        world.send(&watcher, WatchJob).unwrap();
        let _ = world.send(&job, Crash);
        world.advance(Duration::from_secs(5));
        heard.extend(world.send(&watcher, Terminated).unwrap());
    }
    let crash = r#"job: Panicked("crash requested by the test")"#;
    assert_eq!(heard[..5], [crash; 5]);
    assert_eq!(heard[5..], ["job: RestartLimitExceeded"]);
    assert_eq!(who(&mut world), None);

    // It left once for every time it was started.
    let of_job: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            ActorEvent::Registered { label, .. } => (label == LABEL).then_some("started"),
            ActorEvent::Deregistered { label, .. } => (label == LABEL).then_some("left"),
        })
        .collect();
    assert_eq!(of_job, ["started", "left"].repeat(6));
}

// ---------------------------------------------------------------------------
// Crashing outside a handler
// ---------------------------------------------------------------------------

#[test]
fn a_panic_in_on_actor_terminated_is_a_crash() {
    for policy in [RestartPolicy::Transient, RestartPolicy::Permanent] {
        let mut world = SimWorld::new(1);
        let (job, _) = start(&world, "a", policy);
        let watcher = world.system().start("watcher", Job, named("watcher"));
        world.send(&watcher, WatchJob).unwrap();

        world.send(&job, WatchPoison).unwrap();
        world.advance(Duration::from_secs(1));
        let heard = world.send(&watcher, Terminated).unwrap();
        assert_eq!(heard.len(), 1);
        assert!(heard[0].starts_with("job: Panicked("), "{heard:?}");
        assert_eq!(who(&mut world).as_deref(), Some("a 2"));
    }
}

/// Can't make its second and third actor.
struct Unreliable(Jobs);

impl ActorFactory for Unreliable {
    type Actor = Job;

    fn create(&mut self) -> (Job, JobState) {
        let job = self.0.create();
        assert!(
            !["b 2", "b 3"].contains(&job.1.name.as_str()),
            "crash requested by the test"
        );
        job
    }
}

/// Only ever makes one actor.
struct OnlyOne(Option<JobState>);

impl ActorFactory for OnlyOne {
    type Actor = Job;

    fn create(&mut self) -> (Job, JobState) {
        (Job, self.0.take().expect("crash requested by the test"))
    }
}

#[test]
fn a_panic_in_the_factory_is_a_crash() {
    let mut world = SimWorld::new(1);
    let created = Arc::new(AtomicU32::new(0));
    let factory = Unreliable(Jobs {
        name: "b",
        created: created.clone(),
    });
    let job = world
        .system()
        .start_with_config(LABEL, factory, config(RestartPolicy::Transient));

    let gone = time_to_restart(&mut world, &job);
    assert_eq!(who(&mut world).as_deref(), Some("b 4"));
    // 100 ms, 200 ms and 400 ms.
    assert!(
        gone >= FIRST_DELAY * 7 && gone < FIRST_DELAY * 8,
        "{gone:?}"
    );
}

#[test]
fn murmer_gives_up_on_a_factory_that_keeps_panicking() {
    let mut world = SimWorld::new(1);
    let factory = OnlyOne(Some(named("only")));
    let job = world
        .system()
        .start_with_config(LABEL, factory, config(RestartPolicy::Permanent));

    let _ = world.send(&job, Crash);
    // It waits for the actor to come back, and fails when murmer gives up.
    let answer = world.send(&job, Name);
    assert!(
        matches!(answer, Err(SendError::ResponseDropped)),
        "{answer:?}"
    );
    // 100 ms, 200 ms and so on, five times.
    assert!(world.now() >= FIRST_DELAY * 31, "{:?}", world.now());

    // The label is free again.
    start(&world, "a", RestartPolicy::Transient);
    assert_eq!(who(&mut world).as_deref(), Some("a 1"));
}

// ---------------------------------------------------------------------------
// Visibility
// ---------------------------------------------------------------------------

#[test]
fn an_actor_that_restarts_can_be_public_or_private() {
    let mut world = SimWorld::new(1);
    let mut events = world.system().subscribe_events();
    let factory = || Jobs {
        name: "a",
        created: Arc::default(),
    };
    let config = config(RestartPolicy::Transient);
    let system = world.system();
    let public = system.start_public_with_config("public", factory(), config.clone());
    let private = system.start_private_with_config("private", factory(), config);
    for job in [public, private] {
        let _ = world.send(&job, Crash);
        world.advance(FIRST_DELAY);
    }

    let registered: Vec<_> = std::iter::from_fn(|| events.try_recv().ok())
        .filter_map(|event| match event {
            ActorEvent::Registered { visibility, .. } => Some(visibility),
            ActorEvent::Deregistered { .. } => None,
        })
        .collect();
    use Visibility::{Private, Public};
    assert_eq!(registered, [Public, Private, Public, Private]);
}
