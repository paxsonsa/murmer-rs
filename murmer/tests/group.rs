//! Groups whose members have different types, and can come from other languages.
#![cfg(feature = "sim")]

use std::collections::BTreeSet;
use std::time::Duration;

use murmer::prelude::*;
use murmer::{Group, SimCluster, UntypedEndpoint};

/// Longer than the 5s periodic registry sync.
const ONE_SYNC: Duration = Duration::from_secs(6);

#[derive(Debug)]
struct Shouter;

impl Actor for Shouter {
    type State = ();
}

#[handlers]
impl Shouter {
    #[handler]
    fn convert(&mut self, ctx: &ActorContext<Self>, _state: &mut (), text: String) -> String {
        format!("{} by {}", text.to_uppercase(), ctx.label())
    }
}

/// Has no `#[handlers]`, so no node has its type registered. That's what an actor
/// written in another language looks like.
#[derive(Debug)]
struct Foreign;

impl Actor for Foreign {
    type State = ();
}

impl RemoteDispatch for Foreign {
    async fn dispatch_remote<'a>(
        &'a mut self,
        ctx: &'a ActorContext<Self>,
        _state: &'a mut (),
        message_type: &'a str,
        _payload: &'a [u8],
    ) -> Result<Vec<u8>, DispatchError> {
        assert_eq!(message_type, "@convert");
        let reply = rmp_serde::to_vec(&format!("foreign by {}", ctx.label())).unwrap();
        Ok([&[0], &reply[..]].concat())
    }
}

/// What they have in common.
#[murmer::remote]
trait Converter {
    fn convert(text: &str) -> String;
}

fn cluster() -> SimCluster {
    let mut cluster = SimCluster::builder(1).node("a").node("b").node("c").build();
    cluster.mesh();
    cluster
}

fn start_shouter(receptionist: &Receptionist, label: &str) {
    receptionist.start(label, Shouter, ());
    receptionist.check_in(label, ReceptionKey::<Shouter>::new("converters"));
}

fn start_foreign(receptionist: &Receptionist, label: &str) {
    receptionist.start(label, Foreign, ());
    receptionist.check_in(label, ReceptionKey::<Foreign>::new("converters"));
}

fn labels(group: &Group) -> Vec<String> {
    let members = group.members().into_iter();
    members.map(|m| m.label().to_string()).collect()
}

fn pick(group: &Group) -> String {
    group.pick().unwrap().label().to_string()
}

#[test]
fn a_group_mixes_types_from_every_node() {
    let mut cluster = cluster();
    let c = cluster.system("c").receptionist().clone();
    let early = c.group::<Converter>("converters");
    let mut typed = c.watched_listing(ReceptionKey::<Shouter>::new("converters"));
    assert!(early.is_empty() && early.pick().is_none());

    start_shouter(cluster.system("a").receptionist(), "x/shouter");
    start_foreign(cluster.system("b").receptionist(), "x/foreign");
    start_foreign(&c, "x/local");
    let other = ReceptionKey::<Shouter>::new("others");
    c.start("x/other", Shouter, ());
    c.check_in("x/other", other);
    cluster.advance(ONE_SYNC);

    let late = c.group::<Converter>("converters");
    for group in [early, late] {
        assert_eq!(group.len(), 3);
        let answers: BTreeSet<_> = cluster.block_on(async move {
            let mut answers = BTreeSet::new();
            for _ in 0..3 {
                let converter = group.pick().unwrap();
                answers.insert(converter.convert("hi").await.unwrap());
            }
            answers
        });
        let expected = [
            "HI by x/shouter",
            "foreign by x/foreign",
            "foreign by x/local",
        ];
        assert_eq!(answers, BTreeSet::from(expected.map(String::from)));
    }

    // A typed listing still only follows its own type.
    let Some(ListingEvent::Added { label, .. }) = typed.try_next() else {
        panic!("the typed listing missed its actor");
    };
    assert_eq!(label, "x/shouter");
    assert!(typed.try_next().is_none());
}

#[test]
fn members_take_turns_while_others_come_and_go() {
    let mut cluster = cluster();
    let a = cluster.system("a").receptionist().clone();
    let group: Group = a.group("converters");
    for label in ["x/1", "x/2", "x/4"] {
        start_shouter(&a, label);
    }
    // There's no need to wait for anything on the actor's own node.
    assert_eq!(labels(&group), ["x/1", "x/2", "x/4"]);

    while pick(&group) != "x/2" {}
    start_foreign(&a, "x/3");
    assert_eq!(
        [pick(&group), pick(&group), pick(&group)],
        ["x/3", "x/4", "x/1"]
    );

    // Its turn was next.
    a.stop("x/2");
    cluster.pump();
    assert_eq!(
        [pick(&group), pick(&group), pick(&group)],
        ["x/3", "x/4", "x/1"]
    );

    a.stop("x/1");
    a.stop("x/3");
    a.stop("x/4");
    cluster.pump();
    assert!(group.pick().is_none());
}

#[test]
fn a_member_leaves_with_its_node() {
    let mut cluster = cluster();
    start_foreign(cluster.system("a").receptionist(), "x/a");
    start_foreign(cluster.system("b").receptionist(), "x/b");
    cluster.advance(ONE_SYNC);
    let c = cluster.system("c").receptionist().clone();
    let group: Group = c.group("converters");
    assert_eq!(labels(&group), ["x/a", "x/b"]);

    let node = c.lookup_untyped("x/a").unwrap();
    assert!(node.actor_type().ends_with("Foreign"));
    let a = cluster.system("a").receptionist().node_id().to_string();
    c.prune_node(&a);
    assert_eq!(labels(&group), ["x/b"]);
}

/// Otherwise code that makes a group for every call would send them all to the
/// same member.
#[test]
fn the_first_pick_is_not_always_the_same_member() {
    let cluster = cluster();
    let a = cluster.system("a").receptionist();
    for n in 0..4 {
        start_shouter(a, &format!("x/{n}"));
    }
    let firsts = (0..100).map(|_| pick(&a.group::<UntypedEndpoint>("converters")));
    assert_eq!(firsts.collect::<BTreeSet<_>>().len(), 4);
}
