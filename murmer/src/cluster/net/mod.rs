//! The `Net` seam — abstract inter-node transport for deterministic multi-node
//! simulation.
//!
//! This is the network-layer analogue of the [`Runtime`](crate::runtime::Runtime)
//! seam: it abstracts the one transport primitive murmer actually uses — a
//! reliable, ordered, closeable bidirectional byte stream keyed by an abstract
//! node id — behind a trait, so the cluster can run either over real iroh/QUIC
//! (production) or over an in-memory deterministic fabric (simulation).
//!
//! [`ClusterSystem`](super::ClusterSystem) holds an `Arc<dyn Net>`:
//! [`super::transport::Transport`] implements `Net` over real iroh/QUIC for
//! production, and the `sim` fabric implements it in-memory for deterministic
//! tests. The iroh stream types are boxed behind [`SendHalf`]/[`RecvHalf`]
//! where they would otherwise leak.
//!
//! # Why one primitive
//!
//! murmer has no datagram path: foca's SWIM bytes are tunneled as
//! [`ControlMessage::Swim`](super::framing::ControlMessage) over the same
//! reliable control stream as the handshake, registry sync, and spawn commands.
//! So drop/latency/partition are injected at the message-and-connection layer
//! (close/fail whole streams, delay whole frames), not a packet layer — and
//! SWIM's failure detector fires naturally when the reliable channel underneath
//! it is cut.

pub mod iroh;
/// In-memory deterministic fabric for multi-node simulation (`feature = "sim"`).
#[cfg(feature = "sim")]
pub mod sim;
/// Ergonomic multi-node harness over the sim fabric (`feature = "sim"`).
#[cfg(feature = "sim")]
pub mod sim_cluster;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::ControlFlow;

use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::config::{NodeClass, NodeIdentity};
use super::error::ClusterError;
use super::framing::{self, ControlMessage, FrameCodec};
use crate::receptionist::RemoteCaller;

/// Abstract, transport-neutral node identity.
///
/// Replaces the authenticated peer identity that iroh exposes as `EndpointId`
/// (the thing handshake validation compares against `NodeIdentity`'s id). The
/// iroh impl wraps `iroh::EndpointId`; the sim impl wraps a synthetic, stable
/// per-node id rendered as a string.
///
/// Note: the cluster's pool/route key stays the `node_id_string`
/// ("`endpoint_id#incarnation`") — `NodeId` is only the identity type that flows
/// through discovery, handshake, and foca.
///
/// `Serialize`/`Deserialize` because it rides inside [`NodeIdentity`](super::config::NodeIdentity)
/// over the handshake and foca gossip — it serializes as its inner string.
#[derive(
    Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, serde::Serialize, serde::Deserialize,
)]
pub struct NodeId(pub String);

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Abstract dial target. Replaces `iroh::EndpointAddr` (id + socket hints). In
/// simulation the socket hints are meaningless and ignored; addressing collapses
/// to the id.
#[derive(Clone, Debug)]
pub struct PeerAddr {
    pub id: NodeId,
    /// Best-effort dial hints (host:port). May be empty / ignored in sim.
    ///
    /// A `Vec` (not a single hint) because `iroh::EndpointAddr` carries multiple
    /// `TransportAddr`s — mDNS and seed configs can advertise a multi-homed peer,
    /// and collapsing to one would silently degrade multi-homed dialing. The sim
    /// impl ignores this entirely.
    pub hint: Vec<SocketAddr>,
}

/// Connection lifecycle event delivered on the `Net`'s event channel.
#[derive(Clone, Debug)]
pub enum ConnectionEvent {
    /// A peer's connection became live (carries `node_id_string`).
    Connected(String),
    /// A peer's connection dropped (carries `node_id_string`).
    Disconnected(String),
}

/// A handshaked, live connection delivered into the cluster event loop — the
/// transport-neutral version of [`super::transport::IncomingConnection`].
pub struct IncomingConnection {
    pub remote_identity: NodeIdentity,
    pub connection: Box<dyn Connection>,
    pub control_tx: mpsc::UnboundedSender<ControlMessage>,
    /// The recv half of the handshake stream — still live, ready for the event
    /// loop to read ongoing control messages from.
    pub control_recv: Box<dyn RecvHalf>,
    pub node_class: NodeClass,
    pub node_metadata: HashMap<String, String>,
    pub is_edge_client: bool,
}

/// The endpoint owner: bind/connect, per-peer control channel, per-actor streams.
///
/// One-to-one with the public surface of [`super::transport::Transport`]. `bind`
/// / `connect_only` are impl-specific constructors (not trait methods) because
/// each impl needs different arguments (iroh: secret key, cookie, tuning,
/// allowlist; sim: a node id and a fabric handle) — they return the `Net` plus
/// its `incoming` and `connection_events` receivers.
#[async_trait]
pub trait Net: Send + Sync + 'static {
    /// This node's authenticated id.
    fn node_id(&self) -> NodeId;

    /// The bound listen address (after port-0 resolution). Synthetic in sim.
    fn local_addr(&self) -> SocketAddr;

    /// Dial and handshake a peer. `addr` abstracts `EndpointAddr`; in sim only
    /// `addr.id` matters.
    async fn connect(&self, addr: PeerAddr) -> Result<IncomingConnection, ClusterError>;

    /// Send a control message to a peer over its reliable control channel
    /// (foca SWIM, registry sync, pings, spawn commands all ride here).
    async fn send_control(&self, node_id: &str, msg: ControlMessage) -> Result<(), ClusterError>;

    /// Broadcast a control message to every connected peer.
    async fn broadcast_control(&self, msg: &ControlMessage);

    /// Open a fresh per-actor byte stream to a peer (remote dispatch rides here).
    async fn open_actor_stream(
        &self,
        node_id: &str,
    ) -> Result<(Box<dyn SendHalf>, Box<dyn RecvHalf>), ClusterError>;

    /// The set of currently-connected peer `node_id_string`s.
    async fn connected_nodes(&self) -> Vec<String>;

    /// Tear down the connection to a peer.
    async fn remove_connection(&self, node_id: &str);
}

/// A live connection to one peer. Streams are opened/accepted on it.
#[async_trait]
pub trait Connection: Send + Sync {
    /// The authenticated peer id.
    fn remote_id(&self) -> NodeId;

    /// Open a fresh outbound bidirectional stream.
    async fn open_bi(&self) -> Result<(Box<dyn SendHalf>, Box<dyn RecvHalf>), ClusterError>;

    /// Accept the next inbound bidirectional stream. `None` => connection closed
    /// (drives the accept loop's exit).
    async fn accept_bi(&self) -> Option<(Box<dyn SendHalf>, Box<dyn RecvHalf>)>;

    /// Close with a semantic code: 0 = duplicate/departed/stale, 1 = cookie
    /// mismatch, 2 = protocol mismatch, 3 = not on the allowlist, 4 = identity
    /// mismatch.
    fn close(&self, code: u32, reason: &[u8]);
}

/// The send half of a bidirectional byte stream. `FrameCodec` sits on top, so
/// writes are whole framed chunks of ordered bytes.
#[async_trait]
pub trait SendHalf: Send {
    /// Write a whole frame of bytes.
    async fn write_all(&mut self, buf: &[u8]) -> Result<(), ClusterError>;

    /// Half-close (finish) the send direction.
    fn finish(&mut self) -> Result<(), ClusterError>;
}

/// The recv half of a bidirectional byte stream. Raw ordered bytes — no message
/// boundaries (the codec reconstructs frames).
#[async_trait]
pub trait RecvHalf: Send {
    /// Read up to `buf.len()` bytes. `Ok(None)` = clean EOF / peer-close,
    /// `Err` = stream error. **Invariant:** bytes within a live stream are never
    /// reordered or lost; drop/partition fail the whole stream instead.
    async fn read(&mut self, buf: &mut [u8]) -> Result<Option<usize>, ClusterError>;
}

// =============================================================================
// CONTROL-STREAM PUMPS — transport-neutral framing loops
// =============================================================================
//
// These were `transport.rs` free fns over iroh `SendStream`/`RecvStream`; they
// only ever touched bytes (`FrameCodec`) plus a shutdown token, so they live
// here over the boxed seam halves and serve both the iroh and sim impls.

/// Background task: reads `ControlMessage`s from a channel and writes them as
/// length-prefixed frames to a [`SendHalf`].
pub async fn run_control_stream_writer(
    mut send: Box<dyn SendHalf>,
    mut rx: mpsc::UnboundedReceiver<ControlMessage>,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            // Deterministic branch priority: an unbiased `select!` here picks
            // between "write the queued frame" and "we were cancelled" using
            // Tokio's own RNG, which the sim seed does not control — so a
            // shutdown racing a queued write was silently nondeterministic.
            //
            // Shutdown wins deliberately. `SimCluster::crash` models an abrupt
            // crash by cancelling this token, and a crashed node that first
            // flushed its pending control frames would be an unrealistically
            // graceful corpse. Cancellation drops the queue, as a real crash
            // does. In the happy path `cancelled()` is pending, so the write
            // arm runs exactly as before.
            biased;
            _ = shutdown.cancelled() => break,
            msg = rx.recv() => {
                let Some(msg) = msg else { break };
                let frame = match framing::encode_message(&msg) {
                    Ok(f) => f,
                    Err(e) => {
                        tracing::error!("Failed to encode control message: {e}");
                        continue;
                    }
                };
                if let Err(e) = send.write_all(&frame).await {
                    tracing::warn!("Control stream write failed: {e}");
                    break;
                }
            }
        }
    }
    let _ = send.finish();
}

/// Read length-prefixed frames from `recv` until clean EOF or a read/stream
/// error, calling `on_frame` for each decoded frame and `on_read` with the byte
/// count of each raw read (for metrics). Returns `Ok(())` on clean EOF, `Err`
/// on a read error; stops early and returns `Ok(())` if `on_frame` signals
/// [`ControlFlow::Break`]. Owns the read scratch buffer ([`framing::FRAME_READ_BUF`]).
///
/// Shared by the read-only forwarder loops (control + response streams). The
/// actor stream and handshake keep bespoke loops: the actor stream's per-frame
/// action is async and writes back through its `SendHalf` (a sync `on_frame`
/// can't hold that await without boxing a future per frame), and the handshake
/// reads a concrete pre-`Net` iroh stream and hands it back live.
pub async fn pump_frames(
    recv: &mut dyn RecvHalf,
    codec: &mut FrameCodec,
    mut on_read: impl FnMut(usize),
    mut on_frame: impl FnMut(Vec<u8>) -> ControlFlow<()>,
) -> Result<(), ClusterError> {
    let mut buf = vec![0u8; framing::FRAME_READ_BUF];
    loop {
        match recv.read(&mut buf).await? {
            Some(n) => {
                on_read(n);
                codec.push_data(&buf[..n]);
                while let Some(frame) = codec.next_frame()? {
                    if on_frame(frame).is_break() {
                        return Ok(());
                    }
                }
            }
            None => return Ok(()),
        }
    }
}

/// Background task: reads length-prefixed frames from a [`RecvHalf`] and sends
/// them as `ControlMessage`s to the provided channel, tagged with `node_id`.
pub(crate) async fn run_control_stream_reader(
    mut recv: Box<dyn RecvHalf>,
    tx: mpsc::UnboundedSender<(String, ControlMessage)>,
    node_id: String,
    caller: RemoteCaller,
    shutdown: CancellationToken,
) {
    let mut codec = FrameCodec::new();
    let pump = pump_frames(
        recv.as_mut(),
        &mut codec,
        |_| {},
        |frame| match framing::decode_message::<ControlMessage>(&frame) {
            Ok(msg) if !msg.allowed_from(caller) => {
                tracing::warn!(
                    "Closing the control stream of edge client {node_id}: only members can send that"
                );
                ControlFlow::Break(())
            }
            Ok(msg) => {
                if tx.send((node_id.clone(), msg)).is_ok() {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(()) // channel closed — receiver gone
                }
            }
            Err(e) => {
                tracing::warn!("Failed to decode control message from {node_id}: {e}");
                ControlFlow::Continue(())
            }
        },
    );
    tokio::select! {
        // Deterministic branch priority, same reasoning as the writer above:
        // a cancelled node stops reading inbound frames rather than finishing
        // the pump, so a crash looks like a crash. `cancelled()` is pending in
        // the happy path, so the pump runs unchanged.
        biased;
        _ = shutdown.cancelled() => {}
        result = pump => match result {
            Ok(()) => tracing::debug!("Control stream from {node_id} closed"),
            Err(e) => tracing::warn!("Control stream read error from {node_id}: {e}"),
        },
    }
}
