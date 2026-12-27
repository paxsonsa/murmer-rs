//! Calls a Python actor.
//!
//! Start `embedder.py` first. It prints a seed address. In another terminal:
//!
//!     cargo run --example call_python <seed address>

use std::error::Error;
use std::time::Duration;

use murmer::cluster::config::ClusterConfig;
use murmer::prelude::*;

// ANCHOR: call
#[murmer::remote]
trait Embedder {
    fn embed(text: &str) -> Vec<f32>;
}

async fn embed(system: &System) -> Result<(), SendError> {
    // It can take a moment until this node knows about the actor.
    let embedder = loop {
        match system.lookup_as::<Embedder>("embedder") {
            Some(embedder) => break embedder,
            None => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };

    let vector = embedder.embed("hello world").await?;
    println!("vector: {vector:?}");

    if let Err(error) = embedder.embed("").await {
        println!("couldn't embed that: {error}");
    }
    Ok(())
}
// ANCHOR_END: call

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let seed = std::env::args().nth(1).ok_or("pass the seed address")?;
    let (id, addr) = seed.split_once('@').ok_or("expected <id>@<host:port>")?;
    let seed =
        iroh::EndpointAddr::from_parts(id.parse()?, [addr.parse().map(iroh::TransportAddr::Ip)?]);

    let config = ClusterConfig::builder()
        .name("rust")
        .listen(([127, 0, 0, 1], 0))
        .cookie("embedder-demo")
        .secret_key(iroh::SecretKey::generate())
        .seed_nodes([seed])
        .build()?;
    let system = System::clustered_auto(config).await?;
    embed(&system).await?;
    system.shutdown().await;
    Ok(())
}
