//! A node with a Rust actor on it. `test_rust.py` starts this and calls it.

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};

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

    let (id, addr) = (system.endpoint_id(), system.local_addr());
    println!("seed: {}@{}", id.unwrap(), addr.unwrap());
    std::future::pending().await
}
