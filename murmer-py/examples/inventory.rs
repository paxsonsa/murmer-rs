//! A Rust actor for `call_rust.py` to call.
//!
//!     cargo run --example inventory

use std::collections::BTreeMap;

use murmer::cluster::config::ClusterConfig;
use murmer::prelude::*;

// ANCHOR: actor
#[derive(Debug)]
struct Inventory;

#[derive(Default)]
struct Stock {
    counts: BTreeMap<String, u32>,
}

impl Actor for Inventory {
    type State = Stock;
}

#[handlers]
impl Inventory {
    #[handler]
    fn add(
        &mut self,
        _ctx: &ActorContext<Self>,
        stock: &mut Stock,
        item: String,
        count: u32,
    ) -> u32 {
        let have = stock.counts.entry(item).or_default();
        *have += count;
        *have
    }

    #[handler]
    fn take(
        &mut self,
        _ctx: &ActorContext<Self>,
        stock: &mut Stock,
        item: String,
        count: u32,
    ) -> Result<u32, String> {
        let have = stock.counts.entry(item).or_default();
        if *have < count {
            return Err(format!("only {have} left"));
        }
        *have -= count;
        Ok(*have)
    }
}
// ANCHOR_END: actor

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ClusterConfig::builder()
        .name("rust")
        .listen(([127, 0, 0, 1], 0))
        .cookie("inventory-demo")
        .secret_key(iroh::SecretKey::generate())
        .build()?;
    let system = System::clustered_auto(config).await?;
    system.start("inventory", Inventory, Stock::default());

    let (id, addr) = (system.endpoint_id(), system.local_addr());
    println!("seed: {}@{}", id.unwrap(), addr.unwrap());
    tokio::signal::ctrl_c().await?;
    system.shutdown().await;
    Ok(())
}
