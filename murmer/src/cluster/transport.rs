//! iroh transport layer — the production [`Net`] implementation.
//!
//! [`Transport`] owns an `iroh::Endpoint` and maintains a connection map keyed by
//! node id (endpoint id + incarnation). It handles:
//!
//! - Outbound connections with incarnation-based deduplication
//! - Incoming connection acceptance and the cookie/identity handshake
//! - Connection lifecycle events (opened, replaced, removed)
//!
//! Peers are identified and authenticated by their iroh [`EndpointId`] (an
//! ed25519 public key verified by iroh's TLS handshake). The zero-trust
//! allowlist is enforced at the iroh layer via an [`AllowlistHook`] before any
//! application bytes flow; the cookie is a secondary coarse gate (see `cookie.rs`).
//!
//! `Transport` implements the [`Net`] seam (`super::net`): all iroh stream and
//! connection types are wrapped in the boxed [`SendHalf`]/[`RecvHalf`]/
//! [`Connection`](super::net::Connection) trait objects at this boundary, so the
//! rest of the cluster (event loop, remote dispatch) is iroh-agnostic and can be
//! swapped for an in-memory deterministic fabric in simulation.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use iroh::endpoint::{
    ConnectError, ConnectingError, Connection, ConnectionError, IdleTimeout, Incoming,
    QuicTransportConfig, RecvStream, TransportErrorCode, VarInt, presets,
};
use iroh::{Endpoint, EndpointAddr, EndpointId, SecretKey, TransportAddr};
use tokio::sync::{RwLock, mpsc};
use tokio_util::sync::CancellationToken;

use crate::instrument;

use super::allowlist::Allowlist;
use super::config::{NodeClass, NodeIdentity, TransportTuning};
use super::cookie::Cookie;
use super::error::ClusterError;
use super::framing::{self, ControlMessage, FrameCodec, HandshakePayload, PROTOCOL_VERSION};
use super::net::iroh::{IrohConnection, IrohRecv, IrohSend};
use super::net::{
    self, ConnectionEvent, IncomingConnection, Net, NodeId, PeerAddr, RecvHalf, SendHalf,
};

/// ALPN identifying the murmer cluster protocol on iroh connections.
pub const MURMER_ALPN: &[u8] = b"murmer/cluster/2";

/// How long a peer has to finish the handshake once it is connected. Keep-alives
/// would let one that never does hold its connection open forever.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long to wait for a stream if the peer doesn't allow any more. Another one
/// may be about to close.
const STREAM_TIMEOUT: Duration = Duration::from_secs(5);

/// Convert an iroh [`EndpointAddr`] into the seam-neutral [`PeerAddr`] the
/// [`Net`] trait dials with. This is the iroh→seam direction (the inverse of
/// what [`Net::connect`] does internally); it lives here, at the iroh boundary,
/// so `net/mod.rs` stays free of iroh types.
///
/// `ip_addrs()` keeps only the direct IP sockets (relay/custom transport addrs
/// are dropped) — which is exactly what `PeerAddr.hint` models, and in
/// self-contained mode (relays disabled) those are the only addrs present.
pub fn peer_addr(addr: &EndpointAddr) -> PeerAddr {
    PeerAddr {
        id: NodeId(addr.id.to_string()),
        hint: addr.ip_addrs().copied().collect(),
    }
}

// =============================================================================
// TRANSPORT — iroh endpoint + connection pool
// =============================================================================

/// Manages a single connection to a peer node.
pub struct NodeConnection {
    pub connection: Connection,
    pub remote_identity: NodeIdentity,
    /// Send control messages to the peer via this channel — a background task
    /// writes them onto the control stream.
    pub control_tx: mpsc::UnboundedSender<ControlMessage>,
    /// Whether this node opened the connection, as opposed to the peer.
    pub dialed_by_us: bool,
}

impl NodeConnection {
    fn is_open(&self) -> bool {
        self.connection.close_reason().is_none()
    }
}

/// The transport layer: owns the iroh endpoint, accepts incoming connections,
/// connects to peers, and maintains a connection pool. This is the production
/// [`Net`] implementation.
pub struct Transport {
    endpoint: Endpoint,
    identity: NodeIdentity,
    cookie: Cookie,
    type_manifest: Vec<String>,
    node_class: NodeClass,
    node_metadata: HashMap<String, String>,
    connections: Arc<RwLock<HashMap<String, NodeConnection>>>,
    shutdown: CancellationToken,
    connection_events_tx: mpsc::UnboundedSender<ConnectionEvent>,
    allowlist: Allowlist,
    /// Whether this transport is a pure Edge client (no server, no actor hosting).
    is_edge_client: bool,
}

/// Translate murmer's [`TransportTuning`] into an iroh quic transport config.
fn build_transport_config(tuning: &TransportTuning) -> QuicTransportConfig {
    let mut builder = QuicTransportConfig::builder();
    builder = builder.initial_rtt(Duration::from_millis(tuning.initial_rtt_ms));
    builder = builder.max_idle_timeout(Some(
        IdleTimeout::try_from(Duration::from_secs(tuning.max_idle_timeout_secs))
            .expect("valid idle timeout"),
    ));
    if let Some(interval) = tuning.keep_alive_interval_secs {
        builder = builder.keep_alive_interval(Duration::from_secs(interval));
    }
    builder =
        builder.max_concurrent_bidi_streams(VarInt::from_u32(tuning.max_concurrent_bidi_streams));
    builder = builder.stream_receive_window(VarInt::from_u32(tuning.stream_receive_window));
    builder = builder.receive_window(VarInt::from_u32(tuning.receive_window));
    builder = builder.send_window(tuning.send_window);
    builder = builder.initial_mtu(tuning.initial_mtu);
    builder.build()
}

impl Transport {
    /// Bind an iroh endpoint and start accepting connections.
    ///
    /// Returns the Transport and a receiver for fully-handshaked incoming
    /// connections. The caller (ClusterSystem) processes those in its event loop.
    #[allow(clippy::too_many_arguments)]
    pub async fn bind(
        mut identity: NodeIdentity,
        secret_key: SecretKey,
        cookie: String,
        type_manifest: Vec<String>,
        node_class: NodeClass,
        node_metadata: HashMap<String, String>,
        tuning: TransportTuning,
        allowlist: Allowlist,
        shutdown: CancellationToken,
    ) -> Result<
        (
            Arc<Self>,
            mpsc::UnboundedReceiver<IncomingConnection>,
            mpsc::UnboundedReceiver<ConnectionEvent>,
        ),
        ClusterError,
    > {
        // Self-contained: Minimal preset = crypto provider + RelayMode::Disabled,
        // no n0 DNS / relay. The allowlist hook enforces zero-trust authorization
        // on both inbound and outbound connections.
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(secret_key)
            .alpns(vec![MURMER_ALPN.to_vec()])
            .transport_config(build_transport_config(&tuning))
            .hooks(allowlist.hook())
            .bind_addr(identity.socket_addr())
            .map_err(|e| ClusterError::Transport(e.to_string()))?
            .bind()
            .await
            .map_err(|e| ClusterError::Transport(e.to_string()))?;

        tracing::info!(
            endpoint_id = %identity.endpoint_id,
            addr = ?endpoint.bound_sockets(),
            "iroh transport bound"
        );

        // Peers dial the port in our identity, so replace a port of 0 with the
        // one we were given.
        if identity.port == 0 {
            let wants_ipv4 = identity.socket_addr().is_ipv4();
            if let Some(bound) = endpoint
                .bound_sockets()
                .into_iter()
                .find(|addr| addr.is_ipv4() == wants_ipv4)
            {
                identity.port = bound.port();
            }
        }

        let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
        let (connection_events_tx, connection_events_rx) = mpsc::unbounded_channel();

        let transport = Arc::new(Self {
            endpoint,
            identity,
            cookie: Cookie::new(&cookie),
            type_manifest,
            node_class,
            node_metadata,
            connections: Arc::new(RwLock::new(HashMap::new())),
            shutdown: shutdown.clone(),
            connection_events_tx,
            allowlist: allowlist.clone(),
            is_edge_client: false,
        });

        // Spawn the accept loop.
        let transport_clone = Arc::clone(&transport);
        tokio::spawn(async move {
            transport_clone.accept_loop(incoming_tx).await;
        });

        // Spawn the revocation handler: when a peer is removed from the allowlist,
        // drop any live connection to it (fail-fast — no grace period).
        if let Some(revoked_rx) = allowlist.subscribe_revocations() {
            let transport_clone = Arc::clone(&transport);
            tokio::spawn(async move {
                transport_clone.revocation_loop(revoked_rx).await;
            });
        }

        Ok((transport, incoming_rx, connection_events_rx))
    }

    /// Create a client-only transport that can connect to cluster nodes but does
    /// not accept incoming connections (no accept loop). Edge clients use this.
    #[allow(clippy::too_many_arguments)]
    pub async fn connect_only(
        identity: NodeIdentity,
        secret_key: SecretKey,
        cookie: String,
        node_class: NodeClass,
        node_metadata: HashMap<String, String>,
        tuning: TransportTuning,
        allowlist: Allowlist,
        shutdown: CancellationToken,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<ConnectionEvent>), ClusterError> {
        // Bind on an ephemeral port. No accept loop is spawned.
        let endpoint = Endpoint::builder(presets::Minimal)
            .secret_key(secret_key)
            .alpns(vec![MURMER_ALPN.to_vec()])
            .transport_config(build_transport_config(&tuning))
            .hooks(allowlist.hook())
            .bind()
            .await
            .map_err(|e| ClusterError::Transport(e.to_string()))?;

        let (connection_events_tx, connection_events_rx) = mpsc::unbounded_channel();

        let transport = Arc::new(Self {
            endpoint,
            identity,
            cookie: Cookie::new(&cookie),
            type_manifest: Vec::new(),
            node_class,
            node_metadata,
            connections: Arc::new(RwLock::new(HashMap::new())),
            shutdown,
            connection_events_tx,
            allowlist,
            is_edge_client: true,
        });

        Ok((transport, connection_events_rx))
    }

    // =========================================================================
    // INTERNAL
    // =========================================================================

    /// This node's identity, with the port it is actually bound to.
    pub fn identity(&self) -> &NodeIdentity {
        &self.identity
    }

    /// Close the endpoint and wait until the peers know, for a few seconds at most.
    pub(crate) async fn close(&self) {
        self.endpoint.close().await;
    }

    fn handshake_payload(&self) -> HandshakePayload {
        HandshakePayload {
            identity: self.identity.clone(),
            type_manifest: self.type_manifest.clone(),
            protocol_version: PROTOCOL_VERSION,
            node_class: self.node_class.clone(),
            node_metadata: self.node_metadata.clone(),
            is_edge_client: self.is_edge_client,
        }
    }

    /// Validate a peer's handshake: protocol version, and — critically — that the
    /// identity it *claims* matches the iroh-authenticated endpoint id.
    fn validate_handshake(
        &self,
        connection: &Connection,
        peer: &HandshakePayload,
        expected_id: EndpointId,
    ) -> Result<(), ClusterError> {
        let authenticated_id = connection.remote_id();

        // The handshake's claimed identity must match the cryptographically
        // authenticated endpoint id — a peer cannot lie about who it is. The
        // claimed id is a `NodeId`; map the iroh-authenticated key into one to
        // compare (this is the iroh boundary that owns `EndpointId ⇄ NodeId`).
        if peer.identity.endpoint_id != NodeId(authenticated_id.to_string()) {
            connection.close(VarInt::from_u32(4), b"identity mismatch");
            return Err(ClusterError::HandshakeFailed(format!(
                "claimed identity {} != authenticated key {authenticated_id}",
                peer.identity.endpoint_id
            )));
        }
        // For outbound dials, the peer we reached must be the one we intended.
        if authenticated_id != expected_id {
            connection.close(VarInt::from_u32(4), b"unexpected peer");
            return Err(ClusterError::HandshakeFailed(format!(
                "connected to {authenticated_id}, expected {expected_id}"
            )));
        }
        if peer.protocol_version != PROTOCOL_VERSION {
            connection.close(VarInt::from_u32(2), b"protocol version mismatch");
            return Err(ClusterError::HandshakeFailed(format!(
                "protocol mismatch: local={PROTOCOL_VERSION}, remote={}",
                peer.protocol_version
            )));
        }
        Ok(())
    }

    /// Whether we hold an open connection to this exact incarnation of a node.
    async fn is_connected_to(&self, peer: &NodeIdentity) -> bool {
        self.connections
            .read()
            .await
            .get(&peer.node_id_string())
            .is_some_and(NodeConnection::is_open)
    }

    /// Incarnation-aware dedup keyed on endpoint id, then insert the connection.
    ///
    /// If two nodes dial each other at once, both dials can succeed.
    /// [`new_connection_wins`] settles which one they keep.
    async fn dedup_and_store(
        &self,
        connection: &Connection,
        remote_identity: &NodeIdentity,
        node_key: &str,
        control_out_tx: &mpsc::UnboundedSender<ControlMessage>,
        dialed_by_us: bool,
    ) -> Result<(), ClusterError> {
        let mut conns = self.connections.write().await;

        // The peer was on the allowlist when it connected, but may have been
        // removed during the handshake. We hold the lock, so a removal after this
        // check finds the connection in the pool and drops it.
        let remote_id = connection.remote_id();
        if !self.allowlist.is_allowed(&remote_id) {
            connection.close(VarInt::from_u32(3), b"endpoint not in allowlist");
            return Err(ClusterError::NotInAllowlist(remote_id.to_string()));
        }

        // Find an existing connection to the same endpoint id (any incarnation).
        let stale_key = conns
            .iter()
            .find(|(_, nc)| nc.remote_identity.endpoint_id == remote_identity.endpoint_id)
            .map(|(key, nc)| {
                let replace = !nc.is_open()
                    || new_connection_wins(
                        nc.dialed_by_us,
                        dialed_by_us,
                        self.identity.endpoint_id < remote_identity.endpoint_id,
                    );
                (key.clone(), nc.remote_identity.incarnation, replace)
            });

        if let Some((existing_key, existing_nid, replace)) = stale_key {
            if existing_nid == remote_identity.incarnation && !replace {
                connection.close(VarInt::from_u32(0), b"duplicate connection");
                return Err(ClusterError::Transport(format!(
                    "already connected to {} (same incarnation)",
                    remote_identity.endpoint_id
                )));
            }
            // The node restarted, the old connection died, or it lost the
            // tie-break above. Tear down the old one.
            if let Some(old) = conns.remove(&existing_key) {
                old.connection.close(VarInt::from_u32(0), b"replaced");
                tracing::info!(
                    "Replaced connection {existing_key} (nid {existing_nid}) with a new one (nid {})",
                    remote_identity.incarnation
                );
                instrument::connection_closed();
                let _ = self
                    .connection_events_tx
                    .send(ConnectionEvent::Disconnected(existing_key));
            }
        }

        conns.insert(
            node_key.to_string(),
            NodeConnection {
                connection: connection.clone(),
                remote_identity: remote_identity.clone(),
                control_tx: control_out_tx.clone(),
                dialed_by_us,
            },
        );
        Ok(())
    }

    async fn accept_loop(self: Arc<Self>, incoming_tx: mpsc::UnboundedSender<IncomingConnection>) {
        loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    let Some(incoming) = incoming else {
                        tracing::info!("iroh endpoint closed");
                        break;
                    };
                    let transport = Arc::clone(&self);
                    let tx = incoming_tx.clone();
                    tokio::spawn(async move {
                        match transport.handle_incoming(incoming).await {
                            Ok(ic) => { let _ = tx.send(ic); }
                            Err(e) => tracing::warn!("Failed to accept connection: {e}"),
                        }
                    });
                }
                _ = self.shutdown.cancelled() => {
                    tracing::info!("Transport shutting down");
                    break;
                }
            }
        }
    }

    /// Drop live connections to peers revoked from the allowlist.
    ///
    /// A message only means that the allowlist changed. The channel forgets the
    /// oldest ones when many peers are revoked at once, so this goes by the
    /// allowlist and not by the ids it is sent.
    async fn revocation_loop(
        self: Arc<Self>,
        mut revoked_rx: tokio::sync::broadcast::Receiver<EndpointId>,
    ) {
        loop {
            tokio::select! {
                msg = revoked_rx.recv() => {
                    if let Err(tokio::sync::broadcast::error::RecvError::Closed) = msg {
                        break;
                    }
                    let keys: Vec<String> = {
                        let conns = self.connections.read().await;
                        conns
                            .iter()
                            .filter(|(_, nc)| !self.allowlist.is_allowed(&nc.connection.remote_id()))
                            .map(|(k, _)| k.clone())
                            .collect()
                    };
                    for key in keys {
                        tracing::warn!(node = %key, "revoking connection (removed from allowlist)");
                        self.remove_connection(&key).await;
                    }
                }
                _ = self.shutdown.cancelled() => break,
            }
        }
    }

    async fn handle_incoming(
        &self,
        incoming: Incoming,
    ) -> Result<IncomingConnection, ClusterError> {
        let connection = incoming.await.map_err(accept_error)?;
        let remote_id = connection.remote_id();
        tracing::debug!(endpoint_id = %remote_id, "Incoming connection");

        let (send, peer_handshake, recv) = in_time(async {
            // Accept the first bidirectional stream — this is the control stream.
            let (mut send, mut recv) = connection
                .accept_bi()
                .await
                .map_err(|e| ClusterError::Connection(e.to_string()))?;
            self.cookie
                .exchange_proofs(&connection, &mut send, &mut recv)
                .await?;

            // Read peer's handshake — recv stream stays alive.
            let (peer_handshake, recv) = read_handshake(recv).await?;
            Ok((send, peer_handshake, recv))
        })
        .await?;

        // Validate against the authenticated key (expected == actual for inbound).
        self.validate_handshake(&connection, &peer_handshake, remote_id)?;

        // Turn away a duplicate before answering its handshake. The dialer only
        // keeps a connection we answered, so it can't end up with one we dropped.
        if self.is_connected_to(&peer_handshake.identity).await {
            connection.close(VarInt::from_u32(0), b"duplicate connection");
            return Err(ClusterError::Transport(format!(
                "already connected to {remote_id} (same incarnation)"
            )));
        }

        // Send our handshake response.
        let frame = framing::encode_message(&ControlMessage::Handshake(self.handshake_payload()))
            .map_err(ClusterError::Serialization)?;
        let mut send = send;
        send.write_all(&frame)
            .await
            .map_err(|e| ClusterError::Transport(e.to_string()))?;

        let remote_identity = peer_handshake.identity.clone();
        let node_key = remote_identity.node_id_string();
        let (control_out_tx, control_out_rx) = mpsc::unbounded_channel();
        tokio::spawn(net::run_control_stream_writer(
            Box::new(IrohSend(send)),
            control_out_rx,
            self.shutdown.clone(),
        ));

        self.dedup_and_store(
            &connection,
            &remote_identity,
            &node_key,
            &control_out_tx,
            false,
        )
        .await?;

        instrument::connection_opened();
        let _ = self
            .connection_events_tx
            .send(ConnectionEvent::Connected(node_key));

        tracing::info!("Accepted connection from {remote_identity}");

        Ok(IncomingConnection {
            remote_identity,
            connection: Box::new(IrohConnection(connection)),
            control_tx: control_out_tx,
            control_recv: Box::new(IrohRecv(recv)),
            node_class: peer_handshake.node_class,
            node_metadata: peer_handshake.node_metadata,
            is_edge_client: peer_handshake.is_edge_client,
        })
    }
}

// =============================================================================
// NET IMPL — the iroh production transport behind the seam
// =============================================================================

#[async_trait]
impl Net for Transport {
    fn node_id(&self) -> NodeId {
        // The stable, authenticated identity. The pool/route key elsewhere is the
        // `node_id_string` (endpoint id + incarnation); `NodeId` is the identity
        // that flows through discovery/handshake.
        self.identity.endpoint_id.clone()
    }

    /// The actual bound listen address (useful when binding to port 0).
    fn local_addr(&self) -> SocketAddr {
        self.endpoint
            .bound_sockets()
            .into_iter()
            .next()
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    /// Connect to a peer node by its abstract [`PeerAddr`] (node id + address
    /// hints), perform the handshake, and store the connection.
    ///
    /// The `PeerAddr` is converted to an iroh [`EndpointAddr`] at this boundary:
    /// `id` is the endpoint id's string form and `hint` carries direct-dial
    /// socket addresses.
    ///
    /// Incarnation-aware dedup: after the iroh handshake completes and the
    /// remote `NodeIdentity` is known, we check whether we already hold a
    /// connection for that endpoint id. Same incarnation → duplicate, rejected.
    /// Different incarnation → the node restarted; the old connection is replaced.
    async fn connect(&self, addr: PeerAddr) -> Result<IncomingConnection, ClusterError> {
        let target_id: EndpointId =
            addr.id.0.parse().map_err(|_| {
                ClusterError::Transport(format!("invalid endpoint id: {}", addr.id))
            })?;
        let endpoint_addr =
            EndpointAddr::from_parts(target_id, addr.hint.iter().copied().map(TransportAddr::Ip));

        let connection = self
            .endpoint
            .connect(endpoint_addr, MURMER_ALPN)
            .await
            .map_err(connect_error)?;

        let our_handshake = self.handshake_payload();
        let frame = framing::encode_message(&ControlMessage::Handshake(our_handshake))
            .map_err(ClusterError::Serialization)?;
        let handshake = in_time(async {
            // Open the control stream (stream 0). The peer hears nothing about us
            // until it has proved that it has the cookie.
            let (mut send, mut recv) = connection
                .open_bi()
                .await
                .map_err(|e| ClusterError::Connection(e.to_string()))?;
            self.cookie
                .exchange_proofs(&connection, &mut send, &mut recv)
                .await?;
            send.write_all(&frame)
                .await
                .map_err(|e| ClusterError::Transport(e.to_string()))?;

            // Read the peer's handshake response — recv stream stays alive.
            let (peer_handshake, recv) = read_handshake(recv).await?;
            Ok((send, peer_handshake, recv))
        });
        let (send, peer_handshake, recv) = handshake
            .await
            .map_err(|e| refusal(&connection).unwrap_or(e))?;

        self.validate_handshake(&connection, &peer_handshake, target_id)?;

        let remote_identity = peer_handshake.identity.clone();
        let node_key = remote_identity.node_id_string();
        let (control_out_tx, control_out_rx) = mpsc::unbounded_channel();
        tokio::spawn(net::run_control_stream_writer(
            Box::new(IrohSend(send)),
            control_out_rx,
            self.shutdown.clone(),
        ));

        self.dedup_and_store(
            &connection,
            &remote_identity,
            &node_key,
            &control_out_tx,
            true,
        )
        .await?;

        instrument::connection_opened();
        let _ = self
            .connection_events_tx
            .send(ConnectionEvent::Connected(node_key));

        Ok(IncomingConnection {
            remote_identity,
            connection: Box::new(IrohConnection(connection)),
            control_tx: control_out_tx,
            control_recv: Box::new(IrohRecv(recv)),
            node_class: peer_handshake.node_class,
            node_metadata: peer_handshake.node_metadata,
            is_edge_client: peer_handshake.is_edge_client,
        })
    }

    /// Send a control message to a specific peer.
    async fn send_control(&self, node_id: &str, msg: ControlMessage) -> Result<(), ClusterError> {
        let conns = self.connections.read().await;
        let nc = conns
            .get(node_id)
            .ok_or_else(|| ClusterError::NodeNotFound(node_id.to_string()))?;
        nc.control_tx
            .send(msg)
            .map_err(|_| ClusterError::Transport("control channel closed".into()))?;
        Ok(())
    }

    /// Send a control message to all connected peers.
    async fn broadcast_control(&self, msg: &ControlMessage) {
        let conns = self.connections.read().await;
        for (node_id, nc) in conns.iter() {
            if nc.control_tx.send(msg.clone()).is_err() {
                tracing::warn!("Failed to send control message to {node_id}");
            }
        }
    }

    /// Open a new bidirectional stream to a peer for actor messaging.
    async fn open_actor_stream(
        &self,
        node_id: &str,
    ) -> Result<(Box<dyn SendHalf>, Box<dyn RecvHalf>), ClusterError> {
        // Let go of the lock before waiting for a stream. Nobody can connect or
        // send a control message while somebody waits for the write lock.
        let connection = {
            let conns = self.connections.read().await;
            let nc = conns
                .get(node_id)
                .ok_or_else(|| ClusterError::NodeNotFound(node_id.to_string()))?;
            nc.connection.clone()
        };
        let (send, recv) = tokio::time::timeout(STREAM_TIMEOUT, connection.open_bi())
            .await
            .map_err(|_| {
                ClusterError::Timeout(format!(
                    "{node_id} doesn't allow any more streams, see \
                     `max_concurrent_bidi_streams` in its `TransportTuning`"
                ))
            })?
            .map_err(|e| ClusterError::Connection(e.to_string()))?;
        Ok((Box::new(IrohSend(send)), Box::new(IrohRecv(recv))))
    }

    /// List all connected node IDs. A closed connection stays in the pool until
    /// it is replaced or its node is pruned, but it doesn't count as connected.
    async fn connected_nodes(&self) -> Vec<String> {
        let conns = self.connections.read().await;
        conns
            .iter()
            .filter(|(_, nc)| nc.is_open())
            .map(|(node_id, _)| node_id.clone())
            .collect()
    }

    /// Remove a connection (called when a peer departs or fails).
    async fn remove_connection(&self, node_id: &str) {
        let mut conns = self.connections.write().await;
        if let Some(nc) = conns.remove(node_id) {
            nc.connection.close(VarInt::from_u32(0), b"node departed");
            instrument::connection_closed();
            let _ = self
                .connection_events_tx
                .send(ConnectionEvent::Disconnected(node_id.to_string()));
        }
    }
}

// The iroh endpoint closes itself when its last handle is dropped, so no
// explicit `Drop` is needed here (and `Endpoint::close` is async — unusable
// from `Drop` anyway).

// =============================================================================
// HELPERS
// =============================================================================

/// Whether a second connection to a node should replace the open one we hold.
///
/// This only happens when both nodes dialed at once. Each side then has to drop
/// the same connection, or they close both. They see the two arrive in any
/// order, so the rule can't depend on that. The one dialed by the node with the
/// lower endpoint id wins. Two dials from the same side are a plain duplicate,
/// and the first one stays.
fn new_connection_wins(
    existing_dialed_by_us: bool,
    new_dialed_by_us: bool,
    we_are_lower: bool,
) -> bool {
    existing_dialed_by_us != new_dialed_by_us && new_dialed_by_us == we_are_lower
}

/// Why the peer closed the connection, if it did that because it refuses us.
fn refusal(connection: &Connection) -> Option<ClusterError> {
    let Some(ConnectionError::ApplicationClosed(close)) = connection.close_reason() else {
        return None;
    };
    let why = match close.error_code.into_inner() {
        1 => "the cookie is wrong",
        2 => "it uses another protocol version",
        3 => "our key is not on its allowlist",
        _ => return None,
    };
    Some(ClusterError::Refused(format!(
        "{} refused the connection: {why}",
        connection.remote_id()
    )))
}

/// Why dialing a peer failed.
fn connect_error(error: ConnectError) -> ClusterError {
    let cause = match &error {
        ConnectError::Connection { source, .. }
        | ConnectError::Connecting {
            source: ConnectingError::ConnectionError { source, .. },
            ..
        } => Some(source),
        _ => None,
    };
    other_protocol_version(cause).unwrap_or_else(|| ClusterError::Transport(error.to_string()))
}

/// Why a peer that dialed us didn't get through.
fn accept_error(error: ConnectingError) -> ClusterError {
    let cause = match &error {
        ConnectingError::ConnectionError { source, .. } => Some(source),
        _ => None,
    };
    other_protocol_version(cause).unwrap_or_else(|| ClusterError::Connection(error.to_string()))
}

/// Nodes agree on [`MURMER_ALPN`] during the TLS handshake. If they can't, all
/// that TLS says is `no_application_protocol`.
fn other_protocol_version(cause: Option<&ConnectionError>) -> Option<ClusterError> {
    let code = match cause? {
        ConnectionError::TransportError(error) => error.code,
        ConnectionError::ConnectionClosed(close) => close.error_code,
        _ => return None,
    };
    const NO_APPLICATION_PROTOCOL: u8 = 120;
    (code == TransportErrorCode::crypto(NO_APPLICATION_PROTOCOL)).then(|| {
        ClusterError::Refused(format!(
            "the peer doesn't speak protocol version {PROTOCOL_VERSION}, \
             so it probably runs another version of murmer"
        ))
    })
}

/// Fail if the peer takes longer than [`HANDSHAKE_TIMEOUT`].
async fn in_time<T>(
    handshake: impl Future<Output = Result<T, ClusterError>>,
) -> Result<T, ClusterError> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake)
        .await
        .unwrap_or_else(|_| Err(ClusterError::Timeout("no handshake from the peer".into())))
}

/// Read and validate a handshake from an iroh receive stream.
/// Returns the handshake payload AND the still-live recv stream so the caller
/// can continue reading control messages from it.
async fn read_handshake(
    mut recv: RecvStream,
) -> Result<(HandshakePayload, RecvStream), ClusterError> {
    let mut codec = FrameCodec::new();
    let mut buf = vec![0u8; framing::FRAME_READ_BUF];

    let frame = loop {
        match recv
            .read(&mut buf)
            .await
            .map_err(|e| ClusterError::HandshakeFailed(e.to_string()))?
        {
            Some(n) => {
                codec.push_data(&buf[..n]);
                if let Some(frame) = codec
                    .next_frame()
                    .map_err(|e| ClusterError::HandshakeFailed(e.to_string()))?
                {
                    break frame;
                }
            }
            None => {
                return Err(ClusterError::HandshakeFailed(
                    "stream closed before handshake complete".into(),
                ));
            }
        }
    };

    let msg: ControlMessage =
        framing::decode_message(&frame).map_err(ClusterError::Deserialization)?;

    match msg {
        ControlMessage::Handshake(payload) => Ok((payload, recv)),
        other => Err(ClusterError::HandshakeFailed(format!(
            "expected Handshake, got {other:?}"
        ))),
    }
}

// =============================================================================
// ALLOWLIST INTEGRATION TESTS — prove the zero-trust security property
// =============================================================================

#[cfg(test)]
mod allowlist_tests {
    use super::*;
    use crate::cluster::allowlist::{Allowlist, add_to_file, remove_from_file, write_file};
    use crate::cluster::config::AllowlistMode;
    use iroh::SecretKey;
    use std::collections::HashSet;

    fn install_crypto() {
        crate::cluster::install_default_crypto();
    }

    fn tmp(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "murmer-allow-it-{tag}-{}-{}.txt",
            std::process::id(),
            tag
        ))
    }

    /// Bind a transport with a given allowlist; returns the transport, its
    /// inbound-connection receiver, and its identity.
    async fn bind_node(
        name: &str,
        allowlist: Allowlist,
        shutdown: CancellationToken,
    ) -> (
        Arc<Transport>,
        mpsc::UnboundedReceiver<IncomingConnection>,
        NodeIdentity,
    ) {
        let sk = SecretKey::generate();
        let identity = NodeIdentity::new(name, sk.public(), "127.0.0.1", 0);
        let (t, incoming, _events) = Transport::bind(
            identity.clone(),
            sk,
            "it-cookie".to_string(),
            vec![],
            NodeClass::Worker,
            HashMap::new(),
            TransportTuning::default(),
            allowlist,
            shutdown,
        )
        .await
        .expect("bind");
        (t, incoming, identity)
    }

    /// The bound node's identity as an iroh [`EndpointId`] — for allowlist files,
    /// which authorize raw ed25519 keys. The `NodeId` holds the key's string form,
    /// so it round-trips.
    fn eid(id: &NodeIdentity) -> EndpointId {
        id.endpoint_id
            .0
            .parse()
            .expect("test node id is a valid key")
    }

    /// The abstract [`PeerAddr`] to dial a bound node on loopback: its node id
    /// plus the bound socket as the dial hint.
    fn dial_addr(t: &Transport, id: &NodeIdentity) -> PeerAddr {
        PeerAddr {
            id: id.endpoint_id.clone(),
            hint: vec![t.local_addr()],
        }
    }

    #[tokio::test]
    async fn an_ephemeral_port_is_resolved_in_the_identity() {
        install_crypto();
        let shutdown = CancellationToken::new();
        let (t, _in, requested) = bind_node("a", Allowlist::open(), shutdown.clone()).await;

        assert_eq!(requested.port, 0);
        assert_eq!(t.identity().port, t.local_addr().port());
        shutdown.cancel();
    }

    #[test]
    fn both_sides_of_a_crossed_dial_keep_the_same_connection() {
        // One connection dialed by the lower node, one by the higher. Each side
        // can see them arrive in either order.
        for we_are_lower in [true, false] {
            let from_lower = we_are_lower; // is the lower node's dial ours?
            let from_higher = !we_are_lower;
            assert!(
                new_connection_wins(from_higher, from_lower, we_are_lower),
                "the lower node's dial replaces the other"
            );
            assert!(
                !new_connection_wins(from_lower, from_higher, we_are_lower),
                "and is never replaced by it"
            );
            // A repeated dial from the same side never replaces a live connection.
            assert!(!new_connection_wins(true, true, we_are_lower));
            assert!(!new_connection_wins(false, false, we_are_lower));
        }
    }

    #[tokio::test]
    async fn nodes_that_dial_each_other_at_once_keep_one_live_connection() {
        install_crypto();
        for round in 0..5 {
            let shutdown = CancellationToken::new();
            let (a, _a_in, a_id) = bind_node("a", Allowlist::open(), shutdown.clone()).await;
            let (b, _b_in, b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

            // Hold on to the results. Dropping one would close its connection.
            let (_from_a, _from_b) = tokio::join!(
                a.connect(dial_addr(&b, &b_id)),
                b.connect(dial_addr(&a, &a_id)),
            );
            // Let any close of the losing connection reach the other side.
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert_eq!(
                a.connected_nodes().await,
                [b_id.node_id_string()],
                "round {round}: a lost its connection"
            );
            assert_eq!(
                b.connected_nodes().await,
                [a_id.node_id_string()],
                "round {round}: b lost its connection"
            );
            shutdown.cancel();
        }
    }

    #[tokio::test]
    async fn rejects_peer_not_in_allowlist() {
        install_crypto();
        let shutdown = CancellationToken::new();

        // A enforces an EMPTY allowlist — it trusts nobody.
        let path = tmp("reject");
        write_file(&path, &HashSet::new()).unwrap();
        let a_allow =
            Allowlist::new(AllowlistMode::Enforced(path.clone()), shutdown.clone()).unwrap();
        let (a, _a_in, a_id) = bind_node("a", a_allow, shutdown.clone()).await;

        // B is open and dials A.
        let (b, _b_in, _b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

        let result = b.connect(dial_addr(&a, &a_id)).await;
        assert!(result.is_err(), "A must reject a peer not in its allowlist");
        assert!(a.connected_nodes().await.is_empty());

        shutdown.cancel();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn permits_peer_in_allowlist() {
        install_crypto();
        let shutdown = CancellationToken::new();

        let (b, _b_in, b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

        // A enforces an allowlist containing B's id.
        let path = tmp("permit");
        let mut set = HashSet::new();
        set.insert(eid(&b_id));
        write_file(&path, &set).unwrap();
        let a_allow =
            Allowlist::new(AllowlistMode::Enforced(path.clone()), shutdown.clone()).unwrap();
        let (a, _a_in, a_id) = bind_node("a", a_allow, shutdown.clone()).await;

        let result = b.connect(dial_addr(&a, &a_id)).await;
        assert!(
            result.is_ok(),
            "A must accept an allowlisted peer: {:?}",
            result.err()
        );

        shutdown.cancel();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn hot_add_lets_a_previously_rejected_peer_join() {
        install_crypto();
        let shutdown = CancellationToken::new();

        let (b, _b_in, b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

        // A starts trusting nobody.
        let path = tmp("hotadd");
        write_file(&path, &HashSet::new()).unwrap();
        let a_allow =
            Allowlist::new(AllowlistMode::Enforced(path.clone()), shutdown.clone()).unwrap();
        let (a, _a_in, a_id) = bind_node("a", a_allow, shutdown.clone()).await;

        assert!(
            b.connect(dial_addr(&a, &a_id)).await.is_err(),
            "rejected before add"
        );

        // Hot-add B to A's allowlist file — no restart.
        add_to_file(&path, eid(&b_id)).unwrap();
        // Wait past the 1s file-watch poll.
        tokio::time::sleep(Duration::from_millis(1500)).await;

        assert!(
            b.connect(dial_addr(&a, &a_id)).await.is_ok(),
            "B should join after being hot-added, without A restarting"
        );

        shutdown.cancel();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn revokes_live_connection_on_removal() {
        install_crypto();
        let shutdown = CancellationToken::new();

        let (b, _b_in, b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

        let path = tmp("revoke");
        let mut set = HashSet::new();
        set.insert(eid(&b_id));
        write_file(&path, &set).unwrap();
        let a_allow =
            Allowlist::new(AllowlistMode::Enforced(path.clone()), shutdown.clone()).unwrap();
        let (a, mut a_in, a_id) = bind_node("a", a_allow, shutdown.clone()).await;

        // Establish the connection and let A register it (A learns of inbound
        // connections via its incoming-connection receiver).
        assert!(b.connect(dial_addr(&a, &a_id)).await.is_ok());
        let _ic = tokio::time::timeout(Duration::from_secs(2), a_in.recv())
            .await
            .expect("A should accept inbound")
            .expect("incoming connection");
        assert_eq!(a.connected_nodes().await.len(), 1, "A holds the connection");

        // Revoke B by removing it from the file; A's watcher drops the connection.
        remove_from_file(&path, &eid(&b_id)).unwrap();
        let mut revoked = false;
        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(200)).await;
            if a.connected_nodes().await.is_empty() {
                revoked = true;
                break;
            }
        }
        assert!(revoked, "A must drop the live connection when B is revoked");

        shutdown.cancel();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn revoking_many_peers_at_once_drops_all_of_them() {
        install_crypto();
        let shutdown = CancellationToken::new();
        let (b, _b_in, b_id) = bind_node("b", Allowlist::open(), shutdown.clone()).await;

        // B, and more peers than the revocation channel has room for.
        let path = tmp("revoke-many");
        let mut set: HashSet<_> = (0..1000).map(|_| SecretKey::generate().public()).collect();
        set.insert(eid(&b_id));
        write_file(&path, &set).unwrap();
        let a_allow =
            Allowlist::new(AllowlistMode::Enforced(path.clone()), shutdown.clone()).unwrap();
        let (a, mut a_in, a_id) = bind_node("a", a_allow, shutdown.clone()).await;

        assert!(b.connect(dial_addr(&a, &a_id)).await.is_ok());
        let _ic = a_in.recv().await.expect("A should accept B");

        write_file(&path, &HashSet::new()).unwrap();
        let dropped = tokio::time::timeout(Duration::from_secs(5), async {
            while !a.connected_nodes().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        assert!(dropped.await.is_ok(), "A still talks to a revoked peer");

        shutdown.cancel();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn a_peer_that_never_sends_its_handshake_is_dropped() {
        install_crypto();
        let shutdown = CancellationToken::new();
        let (a, _a_in, a_id) = bind_node("a", Allowlist::open(), shutdown.clone()).await;

        // Its keep-alives would hold the connection open forever.
        let silent = Endpoint::builder(presets::Minimal)
            .transport_config(build_transport_config(&TransportTuning::default()))
            .bind()
            .await
            .unwrap();
        let addr = EndpointAddr::from_parts(eid(&a_id), [TransportAddr::Ip(a.local_addr())]);
        let connection = silent.connect(addr, MURMER_ALPN).await.unwrap();

        // Longer than the idle timeout, to be sure that isn't what closed it.
        let closed = tokio::time::timeout(Duration::from_secs(40), connection.closed()).await;
        assert!(closed.is_ok(), "A is still waiting for a handshake");
        shutdown.cancel();
    }
}
