//! Calling handlers by name, which is how Rust and Python call each other.
//!
//! The caller has no message types. It sends MessagePack and gets MessagePack
//! back, from another node or from its own. In Rust, a `#[murmer::remote]` trait
//! does the encoding.
#![cfg(feature = "sim")]

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use murmer::prelude::*;
use murmer::{CallError, SimCluster, UntypedEndpoint};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Longer than the 5s periodic registry sync.
const ONE_SYNC: Duration = Duration::from_secs(6);

// ---------------------------------------------------------------------------
// A shop, with a handler for every shape of argument and return value
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Shop;

#[derive(Default)]
struct ShopState {
    sold: u32,
}

impl Actor for Shop {
    type State = ShopState;
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ShopError {
    SoldOut { sku: String },
}

/// The macro can't tell from the name that this is a `Result`.
type Sale = Result<u32, ShopError>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Item {
    sku: String,
    price: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = u32, remote = "shop::Refund")]
pub struct Refund {
    count: u32,
}

#[handlers]
impl Shop {
    #[handler]
    fn sell(
        &mut self,
        _ctx: &ActorContext<Self>,
        state: &mut ShopState,
        sku: String,
        count: u32,
    ) -> Sale {
        if sku == "lamp" {
            return Err(ShopError::SoldOut { sku });
        }
        state.sold += count;
        Ok(state.sold)
    }

    #[handler]
    fn r#return(&mut self, _ctx: &ActorContext<Self>, state: &mut ShopState, msg: Refund) -> u32 {
        state.sold -= msg.count;
        state.sold
    }

    #[handler]
    async fn sold(&mut self, _ctx: &ActorContext<Self>, state: &mut ShopState) -> u32 {
        tokio::task::yield_now().await;
        state.sold
    }

    #[handler]
    fn search(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut ShopState,
        text: String,
        limit: Option<u32>,
    ) -> String {
        format!("{text} {limit:?}")
    }

    #[handler]
    fn relabel(&mut self, _ctx: &ActorContext<Self>, _state: &mut ShopState, item: Item) -> Item {
        Item {
            sku: item.sku.to_uppercase(),
            ..item
        }
    }

    #[handler]
    fn photo(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut ShopState,
        raw: Vec<u8>,
    ) -> Vec<u8> {
        raw.into_iter().rev().collect()
    }

    #[handler]
    fn address(&mut self, _ctx: &ActorContext<Self>, _state: &mut ShopState) -> IpAddr {
        Ipv4Addr::LOCALHOST.into()
    }

    /// Looks like an encoded `Err`, but it isn't one.
    #[handler]
    fn tally(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut ShopState,
    ) -> BTreeMap<String, u32> {
        BTreeMap::from([("Err".into(), 1)])
    }

    #[handler]
    fn pack(&mut self, _ctx: &ActorContext<Self>, _state: &mut ShopState, r#box: String) -> String {
        r#box
    }

    #[handler]
    fn close(&mut self, _ctx: &ActorContext<Self>, _state: &mut ShopState) {}

    #[handler]
    fn burn(&mut self, _ctx: &ActorContext<Self>, _state: &mut ShopState) {
        panic!("fire");
    }
}

// ---------------------------------------------------------------------------
// An actor without `#[handlers]`, so no node has its type registered. That's
// what an actor written in another language looks like.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Foreign;

impl Actor for Foreign {
    type State = ();
}

impl RemoteDispatch for Foreign {
    async fn dispatch_remote<'a>(
        &'a mut self,
        _ctx: &'a ActorContext<Self>,
        _state: &'a mut (),
        message_type: &'a str,
        payload: &'a [u8],
    ) -> Result<Vec<u8>, DispatchError> {
        match message_type {
            "@echo" => Ok([&[0], payload].concat()),
            "@raise" => Ok([&[2], &pack("ValueError: no")[..]].concat()),
            "@garbled" => Ok(vec![7]),
            "@empty" => Ok(Vec::new()),
            other => Err(DispatchError::UnknownMessageType(other.into())),
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Two connected nodes. The shop runs on `host`.
fn cluster() -> SimCluster {
    let mut cluster = SimCluster::builder(1).node("host").node("caller").build();
    cluster.mesh();
    let host = cluster.system("host").receptionist();
    host.start("shop", Shop, ShopState::default());
    host.start("foreign", Foreign, ());
    cluster.advance(ONE_SYNC);
    cluster
}

fn raw(
    cluster: &mut SimCluster,
    node: &str,
    label: &str,
    handler: &'static str,
    args: Vec<u8>,
) -> Result<Vec<u8>, CallError> {
    let endpoint = cluster
        .system(node)
        .receptionist()
        .lookup_untyped(label)
        .unwrap_or_else(|| panic!("{node} does not know {label}"));
    cluster.block_on(async move { endpoint.call(handler, args).await })
}

/// Call the shop from the other node.
fn call(
    cluster: &mut SimCluster,
    handler: &'static str,
    args: impl Serialize,
) -> Result<Vec<u8>, CallError> {
    raw(cluster, "caller", "shop", handler, pack(args))
}

fn pack(value: impl Serialize) -> Vec<u8> {
    rmp_serde::to_vec_named(&value).unwrap()
}

fn unpack<T: DeserializeOwned>(reply: Result<Vec<u8>, CallError>) -> T {
    rmp_serde::from_slice(&reply.unwrap()).unwrap()
}

fn failure(reply: Result<Vec<u8>, CallError>) -> String {
    match reply {
        Err(CallError::Send(e)) => e.to_string(),
        other => panic!("expected the call to fail, got {other:?}"),
    }
}

/// `{"name": value, ..}` with one type of value.
fn named<V: Serialize>(
    args: impl IntoIterator<Item = (&'static str, V)>,
) -> BTreeMap<&'static str, V> {
    args.into_iter().collect()
}

const NONE: [(); 0] = [];

// ---------------------------------------------------------------------------
// Arguments
// ---------------------------------------------------------------------------

#[test]
fn arguments_go_in_order_or_by_name() {
    let mut cluster = cluster();
    #[derive(Serialize)]
    struct ByName {
        count: u32,
        sku: &'static str,
    }
    let in_order = call(&mut cluster, "sell", ("mug", 2));
    assert_eq!(unpack::<u32>(in_order), 2);
    let by_name = ByName {
        count: 3,
        sku: "mug",
    };
    assert_eq!(unpack::<u32>(call(&mut cluster, "sell", by_name)), 5);

    // A handler that takes a message struct gets its fields the same way.
    assert_eq!(unpack::<u32>(call(&mut cluster, "return", (1,))), 4);
    let by_name = named([("count", 1)]);
    assert_eq!(unpack::<u32>(call(&mut cluster, "return", by_name)), 3);

    // An async handler with no arguments.
    assert_eq!(unpack::<u32>(call(&mut cluster, "sold", NONE)), 3);
    // Names lose their `r#`, like `r#return` above.
    let by_name = named([("box", "small")]);
    assert_eq!(
        unpack::<String>(call(&mut cluster, "pack", by_name)),
        "small"
    );
}

#[test]
fn an_optional_argument_can_be_left_out_by_name() {
    let mut cluster = cluster();
    let reply = call(&mut cluster, "search", named([("text", "mug")]));
    assert_eq!(unpack::<String>(reply), "mug None");
}

#[test]
fn wrong_arguments_are_rejected() {
    let mut cluster = cluster();
    let mut rejected = |args: Vec<u8>, handler, expected: &str| {
        let reply = raw(&mut cluster, "caller", "shop", handler, args);
        let Err(CallError::WrongArguments(error)) = reply else {
            panic!("expected WrongArguments, got {reply:?}");
        };
        assert!(error.contains(expected), "{error:?} lacks {expected:?}");
    };
    rejected(pack(("mug",)), "sell", "invalid length 1");
    rejected(pack(("mug", 2, 3)), "sell", "expected 2");
    rejected(pack(("mug", "two")), "sell", "string \"two\", expected u32");
    rejected(pack(("mug", -1)), "sell", "integer `-1`, expected u32");
    rejected(
        pack(named([("sku", "mug")])),
        "sell",
        "missing field `count`",
    );
    // Without `deny_unknown_fields` this would run with no limit.
    rejected(
        pack(named([("text", "mug"), ("limt", "5")])),
        "search",
        "unknown field `limt`",
    );
    assert_eq!(unpack::<u32>(call(&mut cluster, "sold", NONE)), 0);
}

// ---------------------------------------------------------------------------
// Return values
// ---------------------------------------------------------------------------

#[test]
fn an_err_comes_back_as_an_error() {
    let mut cluster = cluster();
    let Err(CallError::Handler(error)) = call(&mut cluster, "sell", ("lamp", 1)) else {
        panic!("expected the handler's error");
    };
    let sold_out = ShopError::SoldOut { sku: "lamp".into() };
    assert_eq!(
        rmp_serde::from_slice::<ShopError>(&error).unwrap(),
        sold_out
    );

    let tally: BTreeMap<String, u32> = unpack(call(&mut cluster, "tally", NONE));
    assert_eq!(tally, BTreeMap::from([("Err".into(), 1)]));
}

#[test]
fn values_keep_their_shape() {
    let mut cluster = cluster();
    let item = Item {
        sku: "mug".into(),
        price: Some(4.5),
    };
    let relabeled = call(&mut cluster, "relabel", (&item,)).unwrap();
    // A map with field names, so the caller doesn't need the struct.
    let expected = Item {
        sku: "MUG".into(),
        ..item
    };
    assert_eq!(relabeled, pack(expected));

    let photo = call(&mut cluster, "photo", ([1u8, 2, 3],)).unwrap();
    assert_eq!(photo, [0xc4, 3, 3, 2, 1], "MessagePack bytes, not a list");
    assert_eq!(
        unpack::<String>(call(&mut cluster, "address", NONE)),
        "127.0.0.1"
    );
    assert_eq!(call(&mut cluster, "close", NONE).unwrap(), [0xc0], "nil");
}

// ---------------------------------------------------------------------------
// Failures
// ---------------------------------------------------------------------------

#[test]
fn an_unknown_handler_is_its_own_error() {
    let mut cluster = cluster();
    // `Shop::sold` is what a typed caller sends. It isn't a handler's name.
    for handler in ["restock", "Shop::sold", ""] {
        match call(&mut cluster, handler, NONE) {
            Err(CallError::UnknownHandler(name)) => assert_eq!(name, handler),
            other => panic!("expected UnknownHandler, got {other:?}"),
        }
    }
}

#[test]
fn a_panic_or_a_stopped_actor_fails_the_call() {
    let mut cluster = cluster();
    let panicked = failure(call(&mut cluster, "burn", NONE));
    assert!(panicked.contains("fire"), "{panicked}");

    let endpoint = cluster
        .system("host")
        .receptionist()
        .lookup_untyped("foreign");
    cluster.system("host").receptionist().stop("foreign");
    cluster.pump();
    let endpoint = endpoint.unwrap();
    let late = cluster.block_on(async move { endpoint.call("echo", pack(NONE)).await });
    assert!(matches!(
        late,
        Err(CallError::Send(SendError::MailboxClosed))
    ));
}

#[test]
fn a_reply_that_makes_no_sense_is_an_error() {
    let mut cluster = cluster();
    for handler in ["garbled", "empty"] {
        let reply = raw(&mut cluster, "caller", "foreign", handler, pack(NONE));
        assert!(failure(reply).starts_with("deserialization failed"));
    }
}

// ---------------------------------------------------------------------------
// Finding the actor
// ---------------------------------------------------------------------------

#[test]
fn it_works_the_same_on_the_actors_own_node() {
    let mut cluster = cluster();
    let sold = raw(&mut cluster, "host", "shop", "sell", pack(("mug", 2)));
    assert_eq!(unpack::<u32>(sold), 2);
    let sold_out = raw(&mut cluster, "host", "shop", "sell", pack(("lamp", 1)));
    assert!(matches!(sold_out, Err(CallError::Handler(_))));
    let unknown = raw(&mut cluster, "host", "shop", "restock", pack(NONE));
    assert!(matches!(unknown, Err(CallError::UnknownHandler(_))));
}

#[test]
fn a_node_can_call_an_actor_whose_type_it_does_not_have() {
    let mut cluster = cluster();
    let echo = raw(&mut cluster, "caller", "foreign", "echo", pack(("hi",)));
    assert_eq!(unpack::<(String,)>(echo).0, "hi");

    let caller = cluster.system("caller").receptionist().clone();
    assert!(caller.lookup::<Foreign>("foreign").is_none());
    let endpoint = caller.lookup_untyped("foreign").unwrap();
    assert!(endpoint.actor_type().ends_with("Foreign"));

    cluster.system("host").receptionist().stop("foreign");
    cluster.advance(ONE_SYNC);
    assert!(caller.lookup_untyped("foreign").is_none());
}

/// Watches the actor it is told to and remembers whether it's gone.
#[derive(Debug)]
struct Watcher;

impl Actor for Watcher {
    type State = bool;

    fn on_actor_terminated(&mut self, gone: &mut bool, _terminated: &ActorTerminated) {
        *gone = true;
    }
}

#[handlers]
impl Watcher {
    #[handler]
    fn watch(&mut self, ctx: &ActorContext<Self>, _gone: &mut bool, label: String) {
        ctx.watch(&label);
    }

    #[handler]
    fn gone(&mut self, _ctx: &ActorContext<Self>, gone: &mut bool) -> bool {
        *gone
    }
}

#[test]
fn an_actor_of_an_unknown_type_can_be_watched() {
    let mut cluster = cluster();
    let caller = cluster.system("caller").receptionist();
    assert!(caller.has_entry("foreign"));
    let watcher = caller.start("watcher", Watcher, false);

    let (watch, gone) = (watcher.clone(), watcher.clone());
    let watching = cluster.block_on(async move {
        watch.watch("foreign".into()).await?;
        gone.gone().await
    });
    assert!(!watching.unwrap());

    cluster.system("host").receptionist().stop("foreign");
    cluster.advance(ONE_SYNC);
    assert!(
        cluster
            .block_on(async move { watcher.gone().await })
            .unwrap()
    );
}

#[test]
fn a_private_actor_stays_hidden() {
    let mut cluster = cluster();
    let host = cluster.system("host").receptionist();
    host.start_private("safe", Shop, ShopState::default());
    cluster.advance(ONE_SYNC);
    let caller = cluster.system("caller").receptionist();
    assert!(caller.lookup_untyped("safe").is_none());
    assert!(caller.lookup_untyped("shop").is_some());
}

// ---------------------------------------------------------------------------
// Calling through a trait
// ---------------------------------------------------------------------------

/// The shop, as a program that doesn't have its type would describe it.
#[murmer::remote]
trait RemoteShop {
    /// The order doesn't matter, because arguments go by name.
    fn sell(count: u32, sku: &str) -> Result<u32, ShopError>;
    fn r#return(count: u32) -> u32;
    fn sold() -> u32;
    fn search(text: String, limit: Option<u32>) -> String;
    fn relabel(item: &Item) -> Item;
    fn photo(raw: Vec<u8>) -> Vec<u8>;
    fn address() -> IpAddr;
    fn tally() -> BTreeMap<String, u32>;
    fn pack(r#box: &str) -> String;
    fn close();
    fn burn();
}

/// Everything about this one is wrong. It has some of the same handlers, which must
/// not get in the way of `RemoteShop`.
#[murmer::remote]
trait WrongShop {
    fn restock();
    fn sell(sku: &str, amount: u32) -> Sale;
    fn sold() -> String;
    /// Has an `Err` that the trait doesn't mention.
    #[cfg(feature = "sim")]
    fn tally() -> u32;
    #[cfg(any())]
    fn hidden(missing: Type) -> u32;
}

#[murmer::remote]
trait RemoteForeign {
    fn echo(text: &str, numbers: (u8, f32)) -> BTreeMap<String, rmpv::Value>;
    fn raise() -> Result<u32, String>;
}

fn find<E: From<UntypedEndpoint>>(cluster: &SimCluster, node: &str, label: &str) -> E {
    let receptionist = cluster.system(node).receptionist();
    receptionist.lookup_as(label).unwrap()
}

#[test]
fn a_trait_describes_the_handlers() {
    let mut cluster = cluster();
    for node in ["caller", "host"] {
        let shop: RemoteShop = find(&cluster, node, "shop");
        cluster.block_on(async move {
            let before = shop.sold().await.unwrap();
            assert_eq!(shop.sell(3, "mug").await.unwrap(), Ok(before + 3));
            assert_eq!(shop.r#return(1).await.unwrap(), before + 2);
            let sold_out = ShopError::SoldOut { sku: "lamp".into() };
            assert_eq!(shop.sell(1, "lamp").await.unwrap(), Err(sold_out));

            let found = shop.search("mug".into(), None).await.unwrap();
            assert_eq!(found, "mug None");
            let item = Item {
                sku: "mug".into(),
                price: Some(4.5),
            };
            let relabeled = shop.relabel(&item).await.unwrap();
            assert_eq!((&*relabeled.sku, relabeled.price), ("MUG", item.price));
            assert_eq!(shop.photo(vec![1, 2, 3]).await.unwrap(), [3, 2, 1]);
            assert_eq!(shop.photo(vec![]).await.unwrap(), []);
            assert_eq!(shop.address().await.unwrap(), Ipv4Addr::LOCALHOST);
            assert_eq!(shop.tally().await.unwrap()["Err"], 1);
            assert_eq!(shop.pack("small").await.unwrap(), "small");
            shop.close().await.unwrap();
        });
    }
}

#[test]
fn a_trait_that_does_not_match_the_actor() {
    let mut cluster = cluster();
    let shop: WrongShop = find(&cluster, "caller", "shop");
    cluster.block_on(async move {
        let error = shop.restock().await.unwrap_err().to_string();
        assert!(
            error.contains("no handler named \"restock\", or"),
            "{error}"
        );
        let error = shop.sell("mug", 1).await.unwrap_err();
        assert!(matches!(error, SendError::RemoteError(_)));
        assert!(error.to_string().contains("unknown field `amount`"));
        let error = shop.sold().await.unwrap_err();
        assert!(matches!(error, SendError::DeserializationFailed(_)));
        assert!(error.to_string().contains("integer `0`, expected a string"));
        assert!(shop.tally().await.is_err());
    });
}

#[test]
fn an_exception_is_an_error() {
    let mut cluster = cluster();
    let foreign: RemoteForeign = find(&cluster, "caller", "foreign");
    cluster.block_on(async move {
        let sent = foreign.echo("hi", (1, 0.5)).await.unwrap();
        assert_eq!(sent["text"], "hi".into());
        assert_eq!(sent["numbers"].to_string(), "[1, 0.5]");

        // The trait's `Result` is for an `Err` that a handler returned. This isn't.
        let error = foreign.raise().await.unwrap_err();
        assert!(matches!(&error, SendError::RemoteError(e) if e == "ValueError: no"));
    });
    let raised = raw(&mut cluster, "caller", "foreign", "raise", pack(NONE));
    assert!(matches!(raised, Err(CallError::Raised(e)) if e == "ValueError: no"));
}

#[test]
fn losing_the_actor_looks_the_same_as_with_any_other_endpoint() {
    let mut cluster = cluster();
    let shop: RemoteShop = find(&cluster, "host", "shop");
    let burn = shop.clone();
    let burned = cluster.block_on(async move { burn.burn().await });
    assert!(burned.unwrap_err().to_string().contains("fire"));
    cluster.pump();
    let late = cluster.block_on(async move { shop.sold().await });
    assert!(matches!(late, Err(SendError::MailboxClosed)));
}

#[test]
fn an_argument_that_cannot_be_sent() {
    #[murmer::remote]
    trait Huge {
        fn sell(sku: u128, count: Unsendable) -> u32;
    }
    struct Unsendable;
    impl Serialize for Unsendable {
        fn serialize<S: serde::Serializer>(&self, _out: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("no way"))
        }
    }
    let mut cluster = cluster();
    let shop: Huge = find(&cluster, "caller", "shop");
    let error = cluster.block_on(async move { shop.sell(1, Unsendable).await });
    let Err(SendError::SerializationFailed(error)) = error else {
        panic!("expected SerializationFailed, got {error:?}");
    };
    assert_eq!(error, "`count`: no way");
}
