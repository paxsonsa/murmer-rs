//! System — unified entry point for local and clustered actor systems.
//!
//! `System` provides a single API surface that works identically whether
//! you're running actors in a single process or across a multi-node cluster.
//! Your actor code never changes — only the system construction differs.
//!
//! # Local development
//!
//! ```rust,ignore
//! let system = System::local();
//! let room = system.start("room/main", ChatRoom, state);
//! room.send(PostMessage { ... }).await?;
//! ```
//!
//! # Clustered deployment
//!
//! ```rust,ignore
//! let system = System::clustered(config, type_registry).await?;
//! let room = system.start("room/main", ChatRoom, state);
//! room.send(PostMessage { ... }).await?;  // identical API
//! ```
//!
//! # Design rationale
//!
//! In BEAM/OTP, you write a GenServer and it works the same regardless of
//! whether it runs on the local node or a remote one. The topology is a
//! deployment concern, not a code concern. `System` brings that same
//! philosophy to murmer: write your actors once, and swap between local
//! and distributed execution by changing a single line at startup.

use crate::cluster::ClusterSystem;
use crate::cluster::config::ClusterConfig;
use crate::cluster::error::ClusterError;
use crate::cluster::sync::{SpawnRegistry, TypeRegistry};
use crate::group::Group;
use crate::lifecycle::{ActorFactory, RestartConfig, RestartPolicy};
use crate::listing::{Listing, ReceptionKey};
use crate::ready::ReadyHandle;
use crate::receptionist::{ActorEvent, Receptionist};
use crate::{Actor, Endpoint, RemoteDispatch, UntypedEndpoint};

/// A unified actor system that can run locally or as part of a cluster.
///
/// All actor operations go through the same methods regardless of mode.
/// The only difference is construction:
///
/// - [`System::local()`] — in-memory, no networking
/// - [`System::clustered()`] — QUIC transport, SWIM membership, registry replication
///
/// # Examples
///
/// ```rust,ignore
/// use murmer::prelude::*;
///
/// // Local system — no networking, instant startup
/// let system = System::local();
///
/// // Start an actor
/// let counter = system.start("counter/main", Counter, CounterState { count: 0 });
///
/// // Send a message
/// let result = counter.send(Increment { amount: 5 }).await?;
///
/// // Look up an actor by label
/// if let Some(ep) = system.lookup::<Counter>("counter/main") {
///     let count = ep.send(GetCount).await?;
/// }
/// ```
pub struct System {
    inner: SystemInner,
}

enum SystemInner {
    Local { receptionist: Receptionist },
    Clustered { cluster: Box<ClusterSystem> },
}

impl System {
    /// Create a local system with no networking.
    ///
    /// All actors run in the same process and communicate through in-memory
    /// channels. Zero serialization cost, instant startup. Ideal for
    /// development and testing.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let system = System::local();
    /// let ep = system.start("greeter/main", Greeter, GreeterState::default());
    /// let reply = ep.send(Greet { name: "world".into() }).await?;
    /// ```
    pub fn local() -> Self {
        Self {
            inner: SystemInner::Local {
                receptionist: Receptionist::new(),
            },
        }
    }

    /// Create a local system on a custom [`Runtime`](crate::runtime::Runtime).
    ///
    /// Behaves exactly like [`local()`](Self::local) but routes every supervisor
    /// task, scheduled timer, and background loop through the supplied runtime.
    /// Pair it with a deterministic `SimRuntime` (feature `sim`) to drive the
    /// whole node from a seed — this is what [`SimWorld`](crate::sim::SimWorld)
    /// uses under the hood.
    pub fn with_runtime(runtime: std::sync::Arc<dyn crate::runtime::Runtime>) -> Self {
        Self {
            inner: SystemInner::Local {
                receptionist: Receptionist::with_config_and_runtime(
                    crate::receptionist::ReceptionistConfig::default(),
                    runtime,
                ),
            },
        }
    }

    /// Create a clustered system with QUIC transport and automatic discovery.
    ///
    /// Binds a QUIC listener, starts SWIM membership, and begins peer
    /// discovery according to the config. Actors started on this system
    /// are discoverable by other nodes in the cluster.
    pub async fn clustered(
        config: ClusterConfig,
        type_registry: TypeRegistry,
        spawn_registry: SpawnRegistry,
    ) -> Result<Self, ClusterError> {
        let cluster = ClusterSystem::start(config, type_registry, spawn_registry).await?;
        Ok(Self {
            inner: SystemInner::Clustered {
                cluster: Box::new(cluster),
            },
        })
    }

    /// Like [`clustered`](Self::clustered) but on an explicit [`Runtime`]
    /// (`crate::runtime::Runtime`) — the deterministic `SimRuntime` under
    /// simulation, so the whole cluster runs on the virtual clock. The entire
    /// cluster (event loop, foca timers, spawned stream handlers) is driven by
    /// `runtime`. `clustered` is the production (Tokio) path.
    pub async fn clustered_with_runtime(
        config: ClusterConfig,
        type_registry: TypeRegistry,
        spawn_registry: SpawnRegistry,
        runtime: std::sync::Arc<dyn crate::runtime::Runtime>,
    ) -> Result<Self, ClusterError> {
        let cluster =
            ClusterSystem::start_with_runtime(config, type_registry, spawn_registry, runtime)
                .await?;
        Ok(Self {
            inner: SystemInner::Clustered {
                cluster: Box::new(cluster),
            },
        })
    }

    /// Create a clustered system with auto-discovered type registry.
    ///
    /// Uses [`TypeRegistry::from_auto()`] to automatically register all actor
    /// types annotated with `#[handlers]` — no manual registry setup needed.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = ClusterConfig::builder()
    ///     .listen("127.0.0.1:9001".parse()?)
    ///     .cookie("secret")
    ///     .build()?;
    /// let system = System::clustered_auto(config).await?;
    /// ```
    pub async fn clustered_auto(config: ClusterConfig) -> Result<Self, ClusterError> {
        Self::clustered(config, TypeRegistry::from_auto(), SpawnRegistry::new()).await
    }

    // =========================================================================
    // ACTOR LIFECYCLE
    // =========================================================================

    /// Start an actor and return its endpoint.
    ///
    /// The returned `Endpoint<A>` works identically in both local and
    /// clustered modes. In local mode, messages are dispatched through
    /// in-memory channels. In clustered mode, the actor is also registered
    /// for discovery by remote nodes.
    ///
    /// If another actor on this node has the label, the new one replaces it and
    /// the old one stops.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let counter = system.start("counter/0", Counter, CounterState { count: 0 });
    /// let value = counter.send(Increment { amount: 1 }).await?;
    /// assert_eq!(value, 1);
    /// ```
    pub fn start<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.receptionist().start(label, actor, state)
    }

    /// Start a public actor visible to Edge clients and all cluster members.
    ///
    /// Identical to [`start()`](Self::start) but marks the actor as
    /// [`Visibility`](crate::Visibility)`::Public`, making it discoverable by Edge clients
    /// connected via `MurmerClient`.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = system.start_public("api/users", UserService, UserServiceState::new());
    /// ```
    pub fn start_public<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.receptionist().start_public(label, actor, state)
    }

    /// Start a private actor visible only on this node.
    ///
    /// Private actors are never replicated and cannot be discovered remotely.
    /// Use for utility actors that are purely node-local implementation details.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = system.start_private("node/metrics", MetricsCollector, state);
    /// ```
    pub fn start_private<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.receptionist().start_private(label, actor, state)
    }

    /// Prepare an actor for deferred start.
    ///
    /// Returns an `Endpoint<A>` that can immediately queue messages, and a
    /// [`ReadyHandle`] whose `start()` method spawns the supervisor.
    /// If the `ReadyHandle` is dropped without calling `start()`, the actor
    /// is automatically deregistered.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let (endpoint, ready) = system.prepare("cache/0", Cache, CacheState::new());
    /// endpoint.send(Warmup { key: "users".into() }).await.ok(); // queues
    /// ready.start(); // now processes queued messages
    /// ```
    pub fn prepare<A>(
        &self,
        label: &str,
        actor: A,
        state: A::State,
    ) -> (Endpoint<A>, ReadyHandle<A>)
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.receptionist().prepare(label, actor, state)
    }

    /// Start an actor with a simple restart policy.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = system.start_with_policy("worker/0", WorkerFactory, RestartPolicy::Transient);
    /// ```
    pub fn start_with_policy<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        policy: RestartPolicy,
    ) -> Endpoint<F::Actor>
    where
        F::Actor: RemoteDispatch,
    {
        self.receptionist()
            .start_with_policy(label, factory, policy)
    }

    /// Start an actor with full restart configuration (policy, limits, backoff).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = RestartConfig {
    ///     policy: RestartPolicy::Transient,
    ///     max_restarts: 3,
    ///     window: Duration::from_secs(30),
    ///     ..Default::default()
    /// };
    /// let ep = system.start_with_config("worker/0", WorkerFactory, config);
    /// ```
    pub fn start_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor>
    where
        F::Actor: RemoteDispatch,
    {
        self.receptionist()
            .start_with_config(label, factory, config)
    }

    /// Like [`start_with_config`](Self::start_with_config), for a public actor.
    /// See [`start_public`](Self::start_public).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = RestartConfig {
    ///     policy: RestartPolicy::Transient,
    ///     ..Default::default()
    /// };
    /// let ep = system.start_public_with_config("api/users", UserServiceFactory, config);
    /// ```
    pub fn start_public_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor> {
        self.receptionist()
            .start_public_with_config(label, factory, config)
    }

    /// Like [`start_with_config`](Self::start_with_config), for a private actor.
    /// See [`start_private`](Self::start_private).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = RestartConfig {
    ///     policy: RestartPolicy::Transient,
    ///     ..Default::default()
    /// };
    /// let ep = system.start_private_with_config("node/cache", CacheFactory, config);
    /// ```
    pub fn start_private_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor> {
        self.receptionist()
            .start_private_with_config(label, factory, config)
    }

    // =========================================================================
    // ACTOR LOOKUP & DISCOVERY
    // =========================================================================

    /// Look up an actor by label.
    ///
    /// Returns `None` if no actor with the given label exists, or if the
    /// type doesn't match. In clustered mode, this also finds actors on
    /// remote nodes that have been replicated to the local registry.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Type-safe: the caller specifies the expected actor type
    /// if let Some(counter) = system.lookup::<Counter>("counter/main") {
    ///     let count = counter.send(GetCount).await?;
    /// }
    ///
    /// // Returns None if the type doesn't match
    /// assert!(system.lookup::<ChatRoom>("counter/main").is_none());
    /// ```
    pub fn lookup<A: Actor + 'static>(&self, label: &str) -> Option<Endpoint<A>> {
        self.receptionist().lookup(label)
    }

    /// Look up an actor of any type by label, to call its handlers by name.
    ///
    /// See [`untyped`](crate::untyped).
    pub fn lookup_untyped(&self, label: &str) -> Option<UntypedEndpoint> {
        self.receptionist().lookup_untyped(label)
    }

    /// Look up an actor by label and treat it as the one that a
    /// [`#[murmer::remote]`](crate::remote) trait describes.
    ///
    /// See [`Receptionist::lookup_as`].
    pub fn lookup_as<E: From<UntypedEndpoint>>(&self, label: &str) -> Option<E> {
        self.receptionist().lookup_as(label)
    }

    /// Convenience: declare (or idempotently re-assert) a cluster singleton via
    /// the local Coordinator and return the granted ownership.
    ///
    /// Requires a `Coordinator` started under the well-known `"coordinator"`
    /// label (see [`crate::app::bridge::start_coordinator`]). For full control —
    /// a custom coordinator label or an injected
    /// [`GenerationSource`](crate::app::singleton::GenerationSource) — build the
    /// `CoordinatorState` with `with_generation_source` and drive the
    /// `Coordinator` endpoint directly.
    #[cfg(feature = "app")]
    pub async fn start_singleton(
        &self,
        spec: crate::app::singleton::SingletonSpec,
    ) -> Result<crate::app::singleton::SingletonOwnership, String> {
        use crate::app::coordinator::{Coordinator, StartSingleton};
        let coordinator = self
            .lookup::<Coordinator>("coordinator")
            .ok_or_else(|| "no Coordinator registered under \"coordinator\"".to_string())?;
        match coordinator.send_async(StartSingleton { spec }).await {
            Ok(result) => result,
            Err(e) => Err(format!("StartSingleton send failed: {e}")),
        }
    }

    /// Check an actor into a reception key group for discovery.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let key = ReceptionKey::<Worker>::new("workers");
    /// system.check_in("worker/0", key);
    /// ```
    pub fn check_in<A: Actor + 'static>(&self, label: &str, key: ReceptionKey<A>) {
        self.receptionist().check_in(label, key);
    }

    /// Subscribe to a reception key and receive endpoints as actors check in.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let key = ReceptionKey::<Worker>::new("workers");
    /// let mut listing = system.listing(key);
    /// while let Some(ep) = listing.next().await {
    ///     ep.send(Ping).await.ok();
    /// }
    /// ```
    pub fn listing<A: Actor + 'static>(&self, key: ReceptionKey<A>) -> Listing<A> {
        self.receptionist().listing(key)
    }

    /// Follow a group whose members can be of any type, or in any language.
    ///
    /// See [`Receptionist::group`].
    pub fn group<E: From<UntypedEndpoint>>(&self, name: &str) -> Group<E> {
        self.receptionist().group(name)
    }

    /// Subscribe to lifecycle events (registrations and deregistrations).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let mut events = system.subscribe_events();
    /// tokio::spawn(async move {
    ///     while let Some(event) = events.recv().await {
    ///         println!("{event:?}");
    ///     }
    /// });
    /// ```
    pub fn subscribe_events(&self) -> tokio::sync::mpsc::UnboundedReceiver<ActorEvent> {
        self.receptionist().subscribe_events()
    }

    // =========================================================================
    // LIFECYCLE
    // =========================================================================

    /// Stop an actor by label.
    ///
    /// Also works on an actor that has crashed and is waiting to restart. Either
    /// way, a [`Permanent`](RestartPolicy::Permanent) actor comes back.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// system.stop("worker/0");
    /// ```
    pub fn stop(&self, label: &str) {
        self.receptionist().stop(label);
    }

    /// Shut down the system gracefully.
    ///
    /// In clustered mode, broadcasts a departure message to peers before
    /// shutting down. In local mode, this is a no-op (actors are cleaned
    /// up when the system is dropped).
    pub async fn shutdown(&self) {
        match &self.inner {
            SystemInner::Local { .. } => {}
            SystemInner::Clustered { cluster } => {
                cluster.shutdown().await;
            }
        }
    }

    /// Get a reference to the underlying receptionist.
    ///
    /// Useful for advanced operations like `register_remote` or direct
    /// OpLog access. For typical use, prefer the `System` methods.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let receptionist = system.receptionist();
    /// let has_it = receptionist.has_entry("counter/0");
    /// ```
    pub fn receptionist(&self) -> &Receptionist {
        match &self.inner {
            SystemInner::Local { receptionist } => receptionist,
            SystemInner::Clustered { cluster } => cluster.receptionist(),
        }
    }

    /// Returns `true` if this is a clustered system.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// if system.is_clustered() {
    ///     println!("Running on: {:?}", system.local_addr());
    /// }
    /// ```
    pub fn is_clustered(&self) -> bool {
        matches!(self.inner, SystemInner::Clustered { .. })
    }

    /// Access the underlying `ClusterSystem`, if this is a clustered system.
    ///
    /// Returns `None` for local systems. Used by orchestration (`app` module)
    /// to access the transport and event bus.
    pub fn cluster_system(&self) -> Option<&ClusterSystem> {
        match &self.inner {
            SystemInner::Local { .. } => None,
            SystemInner::Clustered { cluster } => Some(cluster),
        }
    }

    /// Returns the local QUIC address if this is a clustered system.
    ///
    /// Useful for reading the OS-assigned port after binding to `127.0.0.1:0`,
    /// e.g. to pass as a seed address to other nodes in tests.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let addr = system.local_addr().expect("not clustered");
    /// println!("Listening on {addr}");
    /// ```
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        match &self.inner {
            SystemInner::Local { .. } => None,
            SystemInner::Clustered { cluster } => Some(cluster.local_addr()),
        }
    }

    /// This node's iroh endpoint id, if clustered. Combine with [`local_addr`]
    /// to build an [`iroh::EndpointAddr`] other nodes can use as a seed.
    ///
    /// [`local_addr`]: Self::local_addr
    pub fn endpoint_id(&self) -> Option<iroh::EndpointId> {
        match &self.inner {
            SystemInner::Local { .. } => None,
            // The identity now carries a transport-neutral `NodeId`; parse it back
            // into an iroh key for this iroh-typed convenience accessor.
            SystemInner::Clustered { cluster } => cluster.identity().endpoint_id.0.parse().ok(),
        }
    }

    /// This node's iroh [`EndpointAddr`](iroh::EndpointAddr) (endpoint id +
    /// bound address) — a ready-made seed for other nodes to dial. `None` if not
    /// clustered.
    pub fn endpoint_addr(&self) -> Option<iroh::EndpointAddr> {
        match &self.inner {
            SystemInner::Local { .. } => None,
            SystemInner::Clustered { cluster } => {
                cluster.identity().endpoint_id.0.parse().ok().map(|id| {
                    iroh::EndpointAddr::from_parts(
                        id,
                        [iroh::TransportAddr::Ip(cluster.local_addr())],
                    )
                })
            }
        }
    }
}
