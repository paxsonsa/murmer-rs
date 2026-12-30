//! What the metrics say about actors that come and go.
#![cfg(all(feature = "sim", feature = "monitor"))]

use std::time::Duration;

use metrics_exporter_prometheus::PrometheusBuilder;
use murmer::actor::ActorContext;
use murmer::prelude::*;
use murmer::{ActorFactory, ResponseRegistry, RestartPolicy, SimWorld, Visibility};

#[derive(Debug)]
struct Job;

impl Actor for Job {
    type State = ();
}

#[handlers]
impl Job {
    #[handler]
    fn crash(&self, _ctx: &ActorContext<Self>, _state: &mut ()) {
        panic!("crash requested by the test");
    }
}

struct Jobs;

impl ActorFactory for Jobs {
    type Actor = Job;

    fn create(&mut self) -> (Job, ()) {
        (Job, ())
    }
}

/// Run a test with a function that reads one of the metrics for `Job`.
fn with_metrics(test: impl FnOnce(&dyn Fn(&str) -> i64)) {
    let recorder = PrometheusBuilder::new().build_recorder();
    let metrics = recorder.handle();
    let read = |name: &str| {
        let text = metrics.render();
        let mut lines = text.lines().filter(|line| {
            line.starts_with(&format!("{name}{{")) && line.contains("metrics::Job\"")
        });
        let line = lines
            .next()
            .unwrap_or_else(|| panic!("no {name} in\n{text}"));
        assert_eq!(lines.next(), None);
        line.rsplit(' ').next().unwrap().parse().unwrap()
    };
    metrics::with_local_recorder(&recorder, || test(&read));
}

#[test]
fn a_restarted_actor_is_active_again() {
    with_metrics(|read| {
        let mut world = SimWorld::new(1);
        let job = world
            .system()
            .start_with_policy("job", Jobs, RestartPolicy::Transient);
        assert_eq!(read("murmer_actors_active"), 1);

        for crashes in 1..=3 {
            let _ = world.send(&job, Crash);
            assert_eq!(read("murmer_actors_active"), 0);
            world.advance(Duration::from_secs(5));
            assert_eq!(read("murmer_actors_active"), 1);
            assert_eq!(read("murmer_actors_restarts_total"), crashes);
        }
        assert_eq!(read("murmer_actors_started_total"), 1);

        world.system().receptionist().stop("job");
        world.pump();
        assert_eq!(read("murmer_actors_active"), 0);
    });
}

#[test]
fn an_actor_that_replaces_another_does_not_add_to_the_count() {
    with_metrics(|read| {
        let world = SimWorld::new(1);
        let receptionist = world.system().receptionist();
        let on_another_node = || {
            let (wire_tx, _) = tokio::sync::mpsc::unbounded_channel();
            receptionist.register_remote_from_node::<Job>(
                "job",
                wire_tx,
                ResponseRegistry::new(),
                "other",
                Visibility::Internal,
            );
        };
        on_another_node();
        on_another_node();
        assert_eq!(read("murmer_actors_active"), 1);

        for _ in 0..2 {
            receptionist.start("job", Job, ());
            assert_eq!(read("murmer_actors_active"), 1);
        }
        receptionist.stop("job");
        receptionist.deregister("job");
        assert_eq!(read("murmer_actors_active"), 0);
    });
}
