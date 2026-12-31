//! A node with Rust actors on it. `test_rust.py` starts this and calls them, and
//! has one of them call Python.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

use murmer::cluster::config::ClusterConfig;
use murmer::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Debug)]
struct Subject;

impl Actor for Subject {
    type State = ();
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Shape {
    Dot,
    Circle { radius: f64 },
}

/// One field for each kind of value.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Values {
    negative: i64,
    big: u64,
    float: f64,
    yes: bool,
    text: String,
    nothing: Option<u32>,
    bytes: Vec<u8>,
    list: Vec<(u32, String)>,
    by_number: BTreeMap<u32, String>,
    shapes: Vec<Shape>,
}

#[handlers]
impl Subject {
    /// Sends the values back, so they cross in both directions.
    #[handler]
    fn echo(&mut self, _ctx: &ActorContext<Self>, _state: &mut (), values: Values) -> Values {
        values
    }

    #[handler]
    fn by_point(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut (),
    ) -> BTreeMap<(i32, i32), IpAddr> {
        BTreeMap::from([((1, -2), Ipv4Addr::LOCALHOST.into())])
    }

    #[handler]
    async fn join(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut (),
        a: String,
        b: Option<String>,
    ) -> String {
        tokio::task::yield_now().await;
        a + &b.unwrap_or_default()
    }

    #[handler]
    fn draw(
        &mut self,
        _ctx: &ActorContext<Self>,
        _state: &mut (),
        shape: Shape,
    ) -> Result<(), Shape> {
        match shape {
            Shape::Dot => Ok(()),
            shape => Err(shape),
        }
    }

    #[handler]
    fn crash(&mut self, _ctx: &ActorContext<Self>, _state: &mut ()) {
        panic!("on purpose");
    }
}

/// The Python actors in `test_rust.py`.
#[murmer::remote]
trait Model {
    fn echo(values: &Values) -> Values;
    fn describe(size: u32, name: &str) -> String;
    fn nothing();
    fn fail(message: &str);
    fn unsendable();
    fn missing();
    fn wrong_name(txt: &str);
    fn wrong_type() -> u32;
    fn end_process();
}

/// Passes calls on to a Python actor. A `SendError` comes back as text.
#[derive(Debug)]
struct Relay;

impl Actor for Relay {
    type State = ();
}

#[handlers]
impl Relay {
    #[handler]
    async fn echo_from(
        &mut self,
        ctx: &ActorContext<Self>,
        _state: &mut (),
        label: String,
        values: Values,
    ) -> Result<Values, String> {
        let model = find(ctx, &label).await;
        model.echo(&values).await.map_err(|e| e.to_string())
    }

    /// Waits until the group has `count` members and calls each of them.
    #[handler]
    async fn echo_from_each(
        &mut self,
        ctx: &ActorContext<Self>,
        _state: &mut (),
        group: String,
        count: usize,
        values: Values,
    ) -> Result<Vec<Values>, String> {
        let models = ctx.receptionist().group::<Model>(&group);
        while models.len() < count {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let mut echoes = Vec::new();
        for _ in 0..count {
            let model = models.pick().ok_or("the group is empty")?;
            echoes.push(model.echo(&values).await.map_err(|e| e.to_string())?);
        }
        Ok(echoes)
    }

    /// Calls one of the others and returns the result as text.
    #[handler]
    async fn call(
        &mut self,
        ctx: &ActorContext<Self>,
        _state: &mut (),
        label: String,
        handler: String,
    ) -> Result<String, String> {
        let model = find(ctx, &label).await;
        let result = match &*handler {
            "describe" => model.describe(2, "ada").await,
            "nothing" => model.nothing().await.map(|()| "()".into()),
            "fail" => model.fail("on purpose").await.map(|()| "()".into()),
            "fail with a surrogate" => model.fail("surrogate").await.map(|()| "()".into()),
            "unsendable" => model.unsendable().await.map(|()| "()".into()),
            "missing" => model.missing().await.map(|()| "()".into()),
            "wrong_name" => model.wrong_name("hi").await.map(|()| "()".into()),
            "wrong_type" => model.wrong_type().await.map(|n| n.to_string()),
            "end_process" => model.end_process().await.map(|()| "()".into()),
            other => panic!("no call named {other}"),
        };
        result.map_err(|e| e.to_string())
    }
}

/// Registrations from other nodes can take 5 seconds to get here.
async fn find(ctx: &ActorContext<Relay>, label: &str) -> Model {
    loop {
        if let Some(model) = ctx.receptionist().lookup_as(label) {
            return model;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ClusterConfig::builder()
        .name("rust")
        .listen(([127, 0, 0, 1], 0))
        .cookie("murmer-py-test")
        .secret_key(iroh::SecretKey::generate())
        .build()?;
    let system = System::clustered_auto(config).await?;
    system.start("subject", Subject, ());
    system.start("doomed", Subject, ());
    system.start("relay", Relay, ());
    system.start_public("public", Subject, ());
    system.check_in("subject", ReceptionKey::<Subject>::new("models"));
    system.check_in("public", ReceptionKey::<Subject>::new("public models"));

    let (id, addr) = (system.endpoint_id(), system.local_addr());
    println!("seed: {}@{}", id.unwrap(), addr.unwrap());
    std::future::pending().await
}
