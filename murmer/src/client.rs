//! Edge client for connecting to a murmer cluster.
//!
//! [`MurmerClient`] connects to a cluster node as a lightweight Edge client
//! and provides access to public actors without running any actors itself.
//! Edge clients do not participate in cluster gossip (SWIM) and receive
//! only public actor registrations via pull-based sync.
//!
//! # When to use
//!
//! Use `MurmerClient` when you want to:
//! - Front actor services with a REST/gRPC API gateway
//! - Build CLI tools that interact with a running cluster
//! - Connect monitoring dashboards to live actor state
//! - Write integration tests that exercise actors from outside the cluster
//!
//! # Example
//!
//! ```rust,ignore
//! use murmer::client::{MurmerClient, ClientOptions};
//! use std::time::Duration;
//!
//! // The node's id comes from `murmer id`.
//! let address: std::net::SocketAddr = "10.0.0.5:9000".parse()?;
//! let server = iroh::EndpointAddr::new(node_id).with_ip_addr(address);
//!
//! // Short-lived: connect, use, disconnect
//! let client = MurmerClient::connect(server.clone(), "cluster-cookie").await?;
//! let ep = client.lookup::<UserService>("api/users").unwrap();
//! let user = ep.send(GetUser { id: 42 }).await?;
//!
//! // Long-lived gateway: refresh every 30 seconds
//! let client = MurmerClient::connect_with_options(
//!     server,
//!     "cluster-cookie".into(),
//!     ClientOptions {
//!         sync_interval: Some(Duration::from_secs(30)),
//!         ..Default::default()
//!     },
//! ).await?;
//!
//! // Wait for an actor to become available (e.g., registered after connect)
//! let ep = client
//!     .lookup_wait::<UserService>("api/users", Duration::from_secs(5))
//!     .await?;
//! ```
//!
//! # Visibility
//!
//! Edge clients only discover actors registered as [`crate::receptionist::Visibility`]`::Public`.
//! Use [`crate::System::start_public()`] on the cluster side to expose actors to Edge clients.
//!
//! A client only sees the actors hosted by the node it connected to. Nodes don't
//! forward calls for each other.
//!
//! # Scalability
//!
//! Edge clients use pull-based sync — the server only responds to `RegistrySyncRequest`
//! messages, never fans out to all connected clients. 1000 idle Edge clients add
//! near-zero server overhead. Version vectors ensure pull responses are deltas after
//! the first sync.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use iroh::{EndpointAddr, SecretKey};

use crate::actor::Actor;
use crate::cluster::allowlist::Allowlist;
use crate::cluster::config::{NodeClass, NodeIdentity, TransportTuning};
use crate::cluster::error::ClusterError;
use crate::cluster::framing::ControlMessage;
use crate::cluster::membership::ClusterEvent;
use crate::cluster::net::{Net, RecvHalf, run_control_stream_reader};
use crate::cluster::sync::{TypeRegistry, apply_remote_ops};
use crate::cluster::transport::{Transport, peer_addr};
use crate::endpoint::Endpoint;
use crate::group::Group;
use crate::receptionist::{Receptionist, ReceptionistConfig, RemoteCaller};
use crate::untyped::UntypedEndpoint;

// =============================================================================
// ClientOptions
// =============================================================================

/// Options for [`MurmerClient::connect_with_options`].
#[derive(Default)]
pub struct ClientOptions {
    /// Type registry for creating remote actor endpoints.
    ///
    /// Defaults to [`TypeRegistry::from_auto()`], which auto-discovers all
    /// actor types annotated with `#[handlers]` via the linkme slice.
    pub type_registry: Option<TypeRegistry>,

    /// QUIC transport tuning parameters.
    ///
    /// Defaults to LAN-optimized settings via [`TransportTuning::default()`].
    pub transport_tuning: TransportTuning,

    /// Periodic pull interval.
    ///
    /// - `None` — pull once on connect only (default; ideal for short-lived clients,
    ///   CLI tools, and tests)
    /// - `Some(d)` — re-pull every `d` to pick up new actor registrations (ideal for
    ///   long-lived gateways and dashboards)
    pub sync_interval: Option<Duration>,

    /// The client's key, for a node with an allowlist. Load one with
    /// [`identity_key::load_or_generate`](crate::cluster::identity_key::load_or_generate).
    ///
    /// Defaults to a new key every time. Two clients can't use the same key at
    /// once: the node closes the first connection when the second one connects.
    pub secret_key: Option<SecretKey>,
}

/// How long [`MurmerClient::connect`] waits for the list of actors.
const FIRST_PULL_TIMEOUT: Duration = Duration::from_secs(10);

/// How often [`MurmerClient::lookup_wait`] asks the node.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

// =============================================================================
// MurmerClient
// =============================================================================

/// A lightweight Edge client that connects to a murmer cluster and accesses public actors.
///
/// Dropping the client disconnects it, so keep it for as long as you use the
/// endpoints you got from it.
///
/// See the [module documentation](self) for usage examples and design rationale.
pub struct MurmerClient {
    receptionist: Receptionist,
    /// Asks the event loop for a pull. It answers once the node has.
    pulls: mpsc::UnboundedSender<oneshot::Sender<()>>,
    /// Cancelled when the client is disconnected or loses its connection.
    shutdown: CancellationToken,
    /// Cancelled when the event loop has closed the connection.
    done: CancellationToken,
}

impl Drop for MurmerClient {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

impl MurmerClient {
    /// Connect to a cluster node as an Edge client.
    ///
    /// Returns once it has the list of public actors, so [`lookup`](Self::lookup)
    /// works right away. Use [`lookup_wait`](Self::lookup_wait) if the actor may
    /// not be registered yet.
    pub async fn connect(
        addr: EndpointAddr,
        cookie: impl Into<String>,
    ) -> Result<Self, ClusterError> {
        Self::connect_with_options(addr, cookie.into(), ClientOptions::default()).await
    }

    /// Connect with custom options. `addr` is the server's iroh endpoint address
    /// (its endpoint id plus a direct-address hint) — edge clients dial by key.
    pub async fn connect_with_options(
        addr: EndpointAddr,
        cookie: String,
        options: ClientOptions,
    ) -> Result<Self, ClusterError> {
        let shutdown = CancellationToken::new();
        let type_registry = Arc::new(
            options
                .type_registry
                .unwrap_or_else(TypeRegistry::from_auto),
        );

        // Edge clients only dial out, so their own allowlist is open. The *server*
        // enforces the allowlist against this client's key.
        let secret_key = options.secret_key.unwrap_or_else(SecretKey::generate);
        let identity = NodeIdentity::new(
            format!("edge-{}", rand::random::<u32>()),
            secret_key.public(),
            "0.0.0.0",
            0,
        );

        let (transport, _conn_events) = Transport::connect_only(
            identity,
            secret_key,
            cookie,
            NodeClass::Edge,
            HashMap::new(),
            options.transport_tuning,
            Allowlist::open(),
            shutdown.clone(),
        )
        .await?;
        let ic = match transport.connect(peer_addr(&addr)).await {
            Ok(ic) => ic,
            Err(e) => {
                transport.close().await;
                return Err(e);
            }
        };

        let local_addr = transport.local_addr();
        let receptionist = Receptionist::with_config(ReceptionistConfig {
            node_id: local_addr.to_string(),
            origin_addr: local_addr.to_string(),
            ..Default::default()
        });
        let (pulls, pull_rx) = mpsc::unbounded_channel();
        let client = Self {
            receptionist: receptionist.clone(),
            pulls,
            shutdown: shutdown.clone(),
            done: CancellationToken::new(),
        };
        spawn_edge_event_loop(
            ic.control_recv,
            transport,
            receptionist,
            type_registry,
            ic.remote_identity.node_id_string(),
            options.sync_interval,
            pull_rx,
            shutdown,
            client.done.clone(),
        );

        tokio::time::timeout(FIRST_PULL_TIMEOUT, client.pull())
            .await
            .map_err(|_| ClusterError::Timeout("the node didn't send its actors".into()))??;
        Ok(client)
    }

    /// Ask the node what has changed, and wait until we know.
    async fn pull(&self) -> Result<(), ClusterError> {
        let (done, pulled) = oneshot::channel();
        // Both only fail if the event loop has ended.
        let _ = self.pulls.send(done);
        pulled
            .await
            .map_err(|_| ClusterError::Connection("the connection to the node is closed".into()))
    }

    /// Look up a public actor by label.
    ///
    /// This uses the list from the last pull, so it can return an actor that has
    /// stopped since. [`lookup_wait`](Self::lookup_wait) asks the node first.
    /// Returns `None` once the client is disconnected.
    pub fn lookup<A: Actor + 'static>(&self, label: &str) -> Option<Endpoint<A>> {
        self.receptionist.lookup(label)
    }

    /// Look up a public actor by label and treat it as the one that a
    /// [`#[murmer::remote]`](crate::remote) trait describes.
    ///
    /// See [`Receptionist::lookup_as`].
    pub fn lookup_as<E: From<UntypedEndpoint>>(&self, label: &str) -> Option<E> {
        self.receptionist.lookup_as(label)
    }

    /// Follow a group. It has the group's public members on the node.
    ///
    /// Like [`lookup`](Self::lookup), it only knows what the last pull brought. If
    /// you keep the group, set a [`sync_interval`](ClientOptions::sync_interval).
    ///
    /// See [`Receptionist::group`].
    pub fn group<E: From<UntypedEndpoint>>(&self, name: &str) -> Group<E> {
        self.receptionist.group(name)
    }

    /// Wait for a public actor to become available.
    ///
    /// Asks the node which actors there are, and again every 500 ms until this
    /// one is there. If it was replaced since the last pull, you get the new one.
    ///
    /// # Errors
    ///
    /// Returns [`ClusterError::Timeout`] if the actor does not appear within
    /// the given duration, and [`ClusterError::Connection`] if the client is
    /// disconnected.
    pub async fn lookup_wait<A: Actor + 'static>(
        &self,
        label: &str,
        timeout: Duration,
    ) -> Result<Endpoint<A>, ClusterError> {
        self.wait_until(label, timeout, || self.lookup(label)).await
    }

    /// Wait for a public actor to become available, like
    /// [`lookup_wait`](Self::lookup_wait), and treat it as the one that a
    /// [`#[murmer::remote]`](crate::remote) trait describes.
    pub async fn lookup_as_wait<E: From<UntypedEndpoint>>(
        &self,
        label: &str,
        timeout: Duration,
    ) -> Result<E, ClusterError> {
        self.wait_until(label, timeout, || self.lookup_as(label))
            .await
    }

    async fn wait_until<E>(
        &self,
        label: &str,
        timeout: Duration,
        find: impl Fn() -> Option<E>,
    ) -> Result<E, ClusterError> {
        let found = async {
            loop {
                self.pull().await?;
                if let Some(found) = find() {
                    return Ok(found);
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        };
        tokio::time::timeout(timeout, found)
            .await
            .unwrap_or_else(|_| {
                Err(ClusterError::Timeout(format!(
                    "actor '{label}' not available after {timeout:?}"
                )))
            })
    }

    /// Disconnect, and wait until the node knows. If the node doesn't answer
    /// anymore, this gives up after a few seconds at most.
    ///
    /// After this, calls to the endpoints you got from the client fail.
    pub async fn disconnect(&self) {
        self.shutdown.cancel();
        self.done.cancelled().await;
    }

    /// Returns `false` once the client is disconnected, or has noticed that it
    /// lost its connection.
    ///
    /// If the node shuts down, the client knows right away. If the node is killed
    /// or the network is down, it takes about
    /// [`max_idle_timeout_secs`](TransportTuning::max_idle_timeout_secs), which
    /// is 30 seconds by default.
    pub fn is_connected(&self) -> bool {
        !self.shutdown.is_cancelled()
    }

    /// Wait until the client is disconnected or loses its connection.
    ///
    /// A client doesn't reconnect. Make a new one with
    /// [`connect`](Self::connect), and look your actors up again.
    pub async fn closed(&self) {
        self.shutdown.cancelled().await;
    }
}

// =============================================================================
// EDGE EVENT LOOP
// =============================================================================

/// Spawns the Edge client's event loop.
///
/// It applies the ops that the node sends, and asks for them. The node never
/// sends any on its own. When the loop ends, so does the client.
#[allow(clippy::too_many_arguments)]
fn spawn_edge_event_loop(
    control_recv: Box<dyn RecvHalf>,
    transport: Arc<Transport>,
    receptionist: Receptionist,
    type_registry: Arc<TypeRegistry>,
    server_node_id: String,
    sync_interval: Option<Duration>,
    mut pull_rx: mpsc::UnboundedReceiver<oneshot::Sender<()>>,
    shutdown: CancellationToken,
    done: CancellationToken,
) {
    let (control_in_tx, mut control_in_rx) = mpsc::unbounded_channel::<(String, ControlMessage)>();

    tokio::spawn(run_control_stream_reader(
        control_recv,
        control_in_tx,
        server_node_id.clone(),
        RemoteCaller::Member,
        shutdown.clone(),
    ));

    let mut sync_timer = sync_interval
        .map(|every| tokio::time::interval_at(tokio::time::Instant::now() + every, every));

    // Nobody subscribes to cluster events on an edge client, but
    // `apply_remote_ops` needs somewhere to send them.
    let (event_tx, _) = broadcast::channel::<ClusterEvent>(1);
    let net: Arc<dyn Net> = transport.clone();

    tokio::spawn(async move {
        let _done = done.drop_guard();
        // Whoever waits for a pull, oldest first. The node answers in order, so
        // the pong for a ping comes after the ops we requested before it.
        let mut waiting: VecDeque<oneshot::Sender<()>> = VecDeque::new();

        loop {
            let pull = tokio::select! {
                message = control_in_rx.recv() => {
                    match message.map(|(_, message)| message) {
                        Some(ControlMessage::RegistrySync(ops)) => apply_remote_ops(
                            ops,
                            &receptionist,
                            &type_registry,
                            &server_node_id,
                            &event_tx,
                            &net,
                        ),
                        Some(ControlMessage::Pong) => {
                            if let Some(waiter) = waiting.pop_front() {
                                let _ = waiter.send(());
                            }
                        }
                        // The rest is for cluster members.
                        Some(_) => {}
                        // The node shuts down, or the connection is lost.
                        None => break,
                    }
                    continue;
                }
                Some(waiter) = pull_rx.recv() => Some(waiter),
                _ = async { sync_timer.as_mut().unwrap().tick().await }, if sync_timer.is_some() => None,
                _ = shutdown.cancelled() => break,
            };

            let request = ControlMessage::RegistrySyncRequest(receptionist.version_vector());
            let mut sent = net.send_control(&server_node_id, request).await;
            if let Some(waiter) = pull {
                waiting.push_back(waiter);
                sent = sent.and(
                    net.send_control(&server_node_id, ControlMessage::Ping)
                        .await,
                );
            }
            if sent.is_err() {
                break;
            }
        }

        tracing::debug!("Disconnected from {server_node_id}");
        transport.remove_connection(&server_node_id).await;
        receptionist.prune_node(&server_node_id);
        shutdown.cancel();
        transport.close().await;
    });
}
