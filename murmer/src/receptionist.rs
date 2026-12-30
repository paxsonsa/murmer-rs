//! Receptionist — type-erased actor registry with typed lookup.
//!
//! The [`Receptionist`] is the central coordination point for all actors in a
//! murmer system. It provides:
//!
//! - **Start actors**: `receptionist.start("label", actor, state)` spawns a supervised actor
//! - **Lookup actors**: `receptionist.lookup::<A>("label")` returns a typed `Endpoint<A>`
//! - **Lifecycle events**: subscribe to registration/deregistration notifications
//! - **Group discovery**: check actors into [`ReceptionKey`] groups
//!   and subscribe via [`Listing`] streams
//! - **Supervision**: `start_with_config` enables restart policies with backoff
//! - **Distributed replication**: OpLog-based sync with version vectors
//! - **Node pruning**: remove all actors from a departed cluster node
//!
//! # Type erasure with safe downcasts
//!
//! Internally, the receptionist stores entries as type-erased `ActorEntry` values
//! (no actor type parameter). At lookup time, the caller provides the expected type
//! via `lookup::<A>()`, and a `TypeId` guard ensures the internal downcast is safe.
//! This design means the receptionist never needs to be generic over actor types.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use serde::{Deserialize, Serialize};

use crate::actor::{Actor, ActorContext, RemoteDispatch};
use crate::endpoint::Endpoint;
use crate::group::{Group, GroupSink};
use crate::instrument;
use crate::lifecycle::{
    ActorFactory, ActorTerminated, RestartConfig, RestartPolicy, SystemSignal, TerminateHook,
    TerminationReason, WatchEntry,
};
use crate::listing::{
    ErasedListingSender, ErasedReceptionKey, ErasedWatchedListingSender, Listing, ReceptionKey,
    TypedListingSender, TypedWatchedListingSender, WatchedListing,
};
use crate::oplog::{Op, OpLog, OpType, VersionVector};
use crate::ready::ReadyHandle;
use crate::runtime::{Runtime, SpawnHandle, TokioRuntime};
use crate::supervisor::{extract_panic_message, run_supervisor, should_restart};
use crate::untyped::{Route, UntypedEndpoint};
use crate::wire::{DispatchRequest, EnvelopeProxy, RemoteInvocation, ResponseRegistry};

// =============================================================================
// LIFECYCLE EVENTS
// =============================================================================

/// Lifecycle events. Fully type-erased — subscribers don't need to know the
/// actor type. If they want an endpoint, they call `lookup::<A>()` with the
/// type they expect.
///
/// # Examples
///
/// ```rust,ignore
/// let mut events = receptionist.subscribe();
/// tokio::spawn(async move {
///     while let Some(event) = events.recv().await {
///         match event {
///             ActorEvent::Registered { label, actor_type, visibility } => {
///                 println!("Actor {label} ({actor_type}) registered");
///             }
///             ActorEvent::Deregistered { label, actor_type } => {
///                 println!("Actor {label} ({actor_type}) deregistered");
///             }
///         }
///     }
/// });
/// ```
#[derive(Debug, Clone)]
pub enum ActorEvent {
    Registered {
        label: String,
        actor_type: String,
        visibility: Visibility,
    },
    Deregistered {
        label: String,
        actor_type: String,
    },
}

// =============================================================================
// VISIBILITY — who can see and call an actor
// =============================================================================

/// Controls who can see an actor, and who can call it.
///
/// | Variant | Edge clients | Cluster members | Other nodes |
/// |---------|-------------|-----------------|-------------|
/// | `Public` | Yes | Yes | Yes (replicated) |
/// | `Internal` | No | Yes | Yes (replicated) |
/// | `Private` | No | No | No (never replicated) |
///
/// The default is `Internal`. Use `Public` to expose actors to Edge clients
/// connected via `MurmerClient`. Use `Private` for utility actors that are
/// purely node-local implementation details — they will never appear in
/// any remote node's receptionist.
///
/// Nodes check this on every call from another machine, so knowing a label isn't
/// enough to reach a hidden actor. An Edge client says that it is one when it
/// connects, though, and anyone holding the cookie (and an allowed key) can
/// connect as a full member instead. They still can't call `Private` actors.
///
/// # Examples
///
/// ```rust,ignore
/// // Private utility actor — node-local only
/// let metrics = system.start_private("node/metrics", MetricsCollector, state);
///
/// // Internal cluster actor — visible to cluster, not Edge clients (default)
/// let router = system.start("routing/shard-0", ShardRouter, state);
///
/// // Public API actor — visible to everyone including Edge clients
/// let api = system.start_public("api/users", UserService, state);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Visibility {
    /// Visible to all cluster members, and to Edge clients connected to this
    /// node. Replicated via OpLog to every node.
    Public,
    /// Visible to full cluster members only, not Edge clients (default).
    /// Replicated via OpLog to every node.
    #[default]
    Internal,
    /// Node-local only. Never replicated. Invisible to all remote nodes
    /// and Edge clients. Use for utility actors that are purely internal
    /// to the node (e.g., connection managers, local caches, metrics collectors).
    Private,
}

/// What kind of peer a call from another machine came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RemoteCaller {
    Member,
    EdgeClient,
}

impl Visibility {
    fn allows(self, caller: RemoteCaller) -> bool {
        match self {
            Visibility::Public => true,
            Visibility::Internal => caller == RemoteCaller::Member,
            Visibility::Private => false,
        }
    }
}

// =============================================================================
// ENDPOINT FACTORY — type-erased endpoint creation
// =============================================================================

/// Type-erased endpoint factory stored in the receptionist.
/// Created at registration time when the actor type is known.
/// Used at lookup time to produce a typed Endpoint<A>.
pub(crate) trait ErasedEndpointFactory: Send + Sync {
    fn create_endpoint_any(&self) -> Box<dyn Any + Send>;
}

pub(crate) struct LocalEndpointFactory<A: Actor> {
    mailbox_tx: mpsc::UnboundedSender<Box<dyn EnvelopeProxy<A>>>,
}

impl<A: Actor + 'static> ErasedEndpointFactory for LocalEndpointFactory<A> {
    fn create_endpoint_any(&self) -> Box<dyn Any + Send> {
        Box::new(Endpoint::<A>::local(self.mailbox_tx.clone()))
    }
}

// =============================================================================
// ACTOR ENTRY
// =============================================================================

/// Stands in for the type of an actor whose type this program doesn't have. No
/// typed lookup or listing can match it.
struct UnknownActor;

/// What the receptionist stores per actor. No actor type parameter.
pub(crate) struct ActorEntry {
    pub(crate) label: String,
    pub(crate) type_id: TypeId,
    pub(crate) actor_type_name: String,
    pub(crate) location: EntryLocation,
    pub(crate) keys: Vec<ErasedReceptionKey>,
    pub(crate) node_id: String,
    pub(crate) visibility: Visibility,
}

impl ActorEntry {
    fn dispatch_sender(&self) -> Option<mpsc::UnboundedSender<DispatchRequest>> {
        match &self.location {
            EntryLocation::Local { dispatch_tx, .. } => Some(dispatch_tx.clone()),
            EntryLocation::Remote { .. } => None,
        }
    }

    pub(crate) fn untyped_endpoint(&self) -> UntypedEndpoint {
        let route = match &self.location {
            EntryLocation::Local { dispatch_tx, .. } => Route::Local {
                dispatch_tx: dispatch_tx.clone(),
            },
            EntryLocation::Remote {
                wire_tx,
                response_registry,
            } => Route::Remote {
                wire_tx: wire_tx.clone(),
                response_registry: response_registry.clone(),
            },
        };
        UntypedEndpoint::new(self.label.clone(), self.actor_type_name.clone(), route)
    }
}

pub(crate) enum EntryLocation {
    Local {
        /// Produces typed Endpoint<A> at lookup time (via internal downcast)
        endpoint_factory: Box<dyn ErasedEndpointFactory>,
        /// Non-generic channel for routing incoming remote messages
        dispatch_tx: mpsc::UnboundedSender<DispatchRequest>,
        /// Shutdown signal for the supervisor. Dropping it stops the actor too.
        shutdown_tx: Option<oneshot::Sender<()>>,
        /// Which life of which actor this is. A label can be used again.
        life_id: u64,
    },
    Remote {
        wire_tx: mpsc::UnboundedSender<RemoteInvocation>,
        response_registry: ResponseRegistry,
    },
}

// =============================================================================
// RECEPTIONIST CONFIG
// =============================================================================

/// Receptionist configuration for clustering features.
///
/// # Examples
///
/// ```rust,ignore
/// use murmer::receptionist::ReceptionistConfig;
/// use std::time::Duration;
///
/// let config = ReceptionistConfig {
///     node_id: "node-1".to_string(),
///     origin_addr: "192.168.1.10:9001".to_string(),
///     flush_interval: Some(Duration::from_millis(50)),
///     blip_window: Some(Duration::from_millis(200)),
/// };
/// let receptionist = Receptionist::with_config(config);
/// ```
#[derive(Debug, Clone)]
pub struct ReceptionistConfig {
    pub node_id: String,
    /// "host:port" of this node — embedded in Register ops so remote nodes
    /// can route back to the actor's home node.
    pub origin_addr: String,
    /// If set, listing notifications are batched and flushed on this interval.
    pub flush_interval: Option<Duration>,
    /// If set, oplog entries are delayed by this window. If the actor deregisters
    /// before the window expires, the op is never committed (blip avoidance).
    pub blip_window: Option<Duration>,
}

impl Default for ReceptionistConfig {
    fn default() -> Self {
        Self {
            node_id: "local".to_string(),
            origin_addr: "127.0.0.1:0".to_string(),
            flush_interval: None,
            blip_window: None,
        }
    }
}

// =============================================================================
// DEREGISTER GUARD
// =============================================================================

/// Deregister guard — dropped when the supervisor exits, triggering auto-deregister.
/// Carries the termination reason so watches receive accurate information.
///
/// It only removes its own entry. If another actor has taken the label since,
/// that one stays.
pub(crate) struct DeregisterGuard {
    pub(crate) receptionist: Receptionist,
    pub(crate) label: String,
    pub(crate) life_id: u64,
    pub(crate) reason: Arc<Mutex<TerminationReason>>,
}

impl DeregisterGuard {
    /// Deregister the actor now. Returns the groups it was in, so that a restart
    /// can put it back.
    fn deregister(self) -> Vec<ErasedReceptionKey> {
        // Dropping `self` tries again and finds nothing.
        self.remove_entry()
    }

    fn remove_entry(&self) -> Vec<ErasedReceptionKey> {
        let reason = self.reason.lock().unwrap().clone();
        self.receptionist.remove_entry(&self.label, reason, |entry| {
            matches!(entry.location, EntryLocation::Local { life_id, .. } if life_id == self.life_id)
        })
    }
}

impl Drop for DeregisterGuard {
    fn drop(&mut self) {
        self.remove_entry();
    }
}

/// Where a local actor's calls wait for it. The queues outlive a restart.
pub(crate) struct Queues<A: Actor + 'static> {
    mailbox: mpsc::UnboundedReceiver<Box<dyn EnvelopeProxy<A>>>,
    dispatch: mpsc::UnboundedReceiver<DispatchRequest>,
}

impl<A: Actor + 'static> Queues<A> {
    /// Fail the calls that the actor didn't get to.
    ///
    /// Dropping the queues does the same, except for a call that is being sent at
    /// that very moment. It can land in the queue afterwards, and then its caller
    /// waits forever. `recv` returns `None` only when there are no such calls left.
    async fn close(mut self) {
        self.mailbox.close();
        self.dispatch.close();
        while self.mailbox.recv().await.is_some() {}
        while self.dispatch.recv().await.is_some() {}
    }
}

/// One life of a local actor, from being registered to stopping or crashing.
pub(crate) struct Life<A: Actor + 'static> {
    ctx: ActorContext<A>,
    shutdown_rx: oneshot::Receiver<()>,
    system_rx: mpsc::UnboundedReceiver<SystemSignal>,
    exit_reason: Arc<Mutex<TerminationReason>>,
    guard: DeregisterGuard,
}

/// Decides how soon an actor may restart, and when it has restarted too often.
struct Restarts<'a> {
    config: &'a RestartConfig,
    /// When it restarted, for as long as that counts towards the limit.
    recent: VecDeque<Duration>,
    delay: Duration,
}

impl<'a> Restarts<'a> {
    fn new(config: &'a RestartConfig) -> Self {
        Self {
            config,
            recent: VecDeque::new(),
            delay: config.backoff.initial,
        }
    }

    fn reset_delay(&mut self) {
        self.delay = self.config.backoff.initial;
    }

    /// Use up one restart and return the delay before it. `None` if there have been
    /// too many.
    fn next(&mut self, now: Duration) -> Option<Duration> {
        let window = self.config.window;
        self.recent.retain(|at| now.saturating_sub(*at) <= window);
        if self.recent.len() >= self.config.max_restarts as usize {
            return None;
        }
        self.recent.push_back(now);

        let backoff = &self.config.backoff;
        let next = (self.delay.as_secs_f64() * backoff.multiplier).min(backoff.max.as_secs_f64());
        Some(std::mem::replace(
            &mut self.delay,
            Duration::from_secs_f64(next),
        ))
    }
}

impl<A: Actor + RemoteDispatch + 'static> Life<A> {
    pub(crate) fn runtime(&self) -> Arc<dyn Runtime> {
        self.ctx.receptionist.runtime().clone()
    }

    /// Run an actor that doesn't restart.
    pub(crate) async fn run_once(self, actor: A, state: A::State, queues: Queues<A>) {
        let (queues, guard) = self.run(actor, state, queues).await;
        drop(guard);
        queues.close().await;
    }

    /// Run the actor until it ends. It stays registered for as long as the caller
    /// keeps the guard, which also has the reason.
    async fn run(
        self,
        actor: A,
        state: A::State,
        queues: Queues<A>,
    ) -> (Queues<A>, DeregisterGuard) {
        let guard = self.guard;
        let (mailbox, dispatch) = run_supervisor(
            actor,
            state,
            self.ctx,
            queues.mailbox,
            queues.dispatch,
            self.shutdown_rx,
            self.system_rx,
            self.exit_reason,
        )
        .await;
        (Queues { mailbox, dispatch }, guard)
    }
}

/// Kept in the registry for each actor that may restart. Dropping it tells the
/// actor's restart loop to give up, whether the actor is running, crashing or
/// waiting for the delay.
struct RestartTicket {
    /// `false` if the actor's policy brings it back from a stop as well.
    ends_on_stop: bool,
    _valid: oneshot::Sender<()>,
}

impl RestartTicket {
    fn new(policy: &RestartPolicy) -> (Self, TicketHolder) {
        let (tx, rx) = oneshot::channel();
        let ticket = Self {
            ends_on_stop: !should_restart(policy, &TerminationReason::Stopped),
            _valid: tx,
        };
        (ticket, TicketHolder(rx))
    }
}

/// The restart loop's side of a [`RestartTicket`].
struct TicketHolder(oneshot::Receiver<()>);

impl TicketHolder {
    fn is_valid(&mut self) -> bool {
        matches!(self.0.try_recv(), Err(oneshot::error::TryRecvError::Empty))
    }

    /// Returns once the ticket is no longer valid.
    async fn revoked(&mut self) {
        let _ = (&mut self.0).await;
    }
}

/// Pending listing notification for delayed flush.
struct PendingListingNotification {
    label: String,
    key_id: String,
    type_id: TypeId,
}

struct ReceptionistInner {
    config: ReceptionistConfig,
    // BTreeMap (not HashMap): iteration order over entries is observable — the
    // listing()/watched_listing() backfill loops emit endpoints into the listing
    // channel in iteration order, which a deterministic sim must reproduce.
    // Keyed by label (String: Ord), so by-key access is unchanged.
    entries: Mutex<BTreeMap<String, ActorEntry>>,
    event_subscribers: Mutex<Vec<mpsc::UnboundedSender<ActorEvent>>>,
    listing_subscribers: Mutex<Vec<Box<dyn ErasedListingSender>>>,
    watched_listing_subscribers: Mutex<Vec<Box<dyn ErasedWatchedListingSender>>>,
    oplog: Mutex<OpLog>,
    observed_versions: Mutex<VersionVector>,
    watches: Mutex<HashMap<String, Vec<WatchEntry>>>,
    pending_notifications: Mutex<Vec<PendingListingNotification>>,
    blip_pending: Mutex<HashMap<String, SpawnHandle>>,
    last_life_id: AtomicU64,
    /// By label. Only change it while holding the `entries` lock.
    restart_tickets: Mutex<HashMap<String, RestartTicket>>,
    /// The runtime seam: all supervisor/background spawns and timers go through
    /// this, so a deterministic `SimRuntime` can drive the whole node.
    runtime: Arc<dyn Runtime>,
    /// Fault-injection seam: awaited between a supervisor's loop exiting and its
    /// `DeregisterGuard` firing. `None` in production (one uncontended lock per
    /// actor exit). Behind a `Mutex` rather than in `ReceptionistConfig` so a
    /// test can install it on an already-built system, and swap it between
    /// scenario phases.
    terminate_hook: Mutex<Option<Arc<dyn TerminateHook>>>,
}

// =============================================================================
// RECEPTIONIST
// =============================================================================

/// The receptionist: type-erased actor registry with typed lookup,
/// subscription-based discovery, and distributed replication support.
///
/// Cheap to clone (wraps Arc).
///
/// # Examples
///
/// ```rust,ignore
/// let receptionist = Receptionist::new();
///
/// // Start an actor
/// let ep = receptionist.start("counter/0", Counter, CounterState { count: 0 });
///
/// // Look it up later
/// let ep: Option<Endpoint<Counter>> = receptionist.lookup("counter/0");
///
/// // Subscribe to lifecycle events
/// let mut events = receptionist.subscribe();
///
/// // Group discovery with reception keys
/// let key = ReceptionKey::<Counter>::new("counters");
/// receptionist.check_in("counter/0", key.clone());
/// let mut listing = receptionist.listing(key);
/// ```
#[derive(Clone)]
pub struct Receptionist {
    inner: Arc<ReceptionistInner>,
}

impl Receptionist {
    pub fn new() -> Self {
        Self::with_config(ReceptionistConfig::default())
    }

    pub fn with_node_id(node_id: impl Into<String>) -> Self {
        Self::with_config(ReceptionistConfig {
            node_id: node_id.into(),
            ..Default::default()
        })
    }

    pub fn with_config(config: ReceptionistConfig) -> Self {
        Self::with_config_and_runtime(config, Arc::new(TokioRuntime))
    }

    /// Build a receptionist on a specific [`Runtime`]. The runtime drives every
    /// supervisor task, scheduled timer, and the notification-flush loop, so a
    /// deterministic runtime makes the whole node deterministic.
    pub fn with_config_and_runtime(config: ReceptionistConfig, runtime: Arc<dyn Runtime>) -> Self {
        let node_id = config.node_id.clone();
        let flush_interval = config.flush_interval;

        let receptionist = Self {
            inner: Arc::new(ReceptionistInner {
                config,
                entries: Mutex::new(BTreeMap::new()),
                event_subscribers: Mutex::new(Vec::new()),
                listing_subscribers: Mutex::new(Vec::new()),
                watched_listing_subscribers: Mutex::new(Vec::new()),
                oplog: Mutex::new(OpLog::new(node_id)),
                observed_versions: Mutex::new(VersionVector::new()),
                watches: Mutex::new(HashMap::new()),
                pending_notifications: Mutex::new(Vec::new()),
                blip_pending: Mutex::new(HashMap::new()),
                last_life_id: AtomicU64::new(0),
                restart_tickets: Mutex::new(HashMap::new()),
                runtime,
                terminate_hook: Mutex::new(None),
            }),
        };

        // Spawn the flush task if configured. A self-rescheduling sleep loop
        // (rather than a tokio interval) keeps it on the runtime seam.
        if let Some(interval) = flush_interval {
            let r = receptionist.clone();
            let runtime = receptionist.inner.runtime.clone();
            receptionist.inner.runtime.spawn(Box::pin(async move {
                loop {
                    runtime.sleep(interval).await;
                    r.flush_pending_notifications();
                }
            }));
        }

        receptionist
    }

    /// The runtime seam this receptionist (and its actors) run on.
    pub fn runtime(&self) -> &Arc<dyn Runtime> {
        &self.inner.runtime
    }

    /// Install (or clear, with `None`) the [`TerminateHook`] for actors on this
    /// receptionist — the fault-injection seam that widens the window between a
    /// supervisor exiting and the actor leaving the registry.
    ///
    /// Takes effect for every actor that terminates after this call; an actor
    /// already waiting inside a previously-installed hook is unaffected.
    ///
    /// See [`TerminateHook`] for the contract — in particular that it fires for
    /// *all* actors on the node, so a hook targeting one actor must filter on
    /// the label it is passed.
    pub fn set_terminate_hook(&self, hook: Option<Arc<dyn TerminateHook>>) {
        *self.inner.terminate_hook.lock().unwrap() = hook;
    }

    /// The currently installed [`TerminateHook`], if any.
    pub(crate) fn terminate_hook(&self) -> Option<Arc<dyn TerminateHook>> {
        self.inner.terminate_hook.lock().unwrap().clone()
    }

    pub fn node_id(&self) -> &str {
        &self.inner.config.node_id
    }

    // =========================================================================
    // CORE REGISTRATION & LOOKUP
    // =========================================================================

    /// Start a local actor, register it, and return its typed endpoint.
    /// Uses `Temporary` restart policy (never restarts).
    ///
    /// If another actor on this node has the label, the new one replaces it and
    /// the old one stops.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = receptionist.start("counter/0", Counter, CounterState { count: 0 });
    /// let count = ep.send(Increment { amount: 1 }).await?;
    /// ```
    pub fn start<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.start_with_visibility(label, actor, state, Visibility::Internal)
    }

    /// Start a public actor visible to Edge clients and all cluster members.
    ///
    /// Identical to [`start()`](Self::start) but marks the actor as
    /// [`Visibility::Public`], making it discoverable by Edge clients.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = receptionist.start_public("api/users", UserService, UserServiceState::new());
    /// ```
    pub fn start_public<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.start_with_visibility(label, actor, state, Visibility::Public)
    }

    /// Start a private actor visible only on this node.
    ///
    /// Private actors are never replicated via OpLog. They do not appear in
    /// any remote node's receptionist or in Edge client discovery. Use for
    /// utility actors that are purely node-local implementation details —
    /// connection managers, local caches, per-node workers, metrics collectors.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = receptionist.start_private("node/metrics", MetricsCollector, state);
    /// ```
    pub fn start_private<A>(&self, label: &str, actor: A, state: A::State) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        self.start_with_visibility(label, actor, state, Visibility::Private)
    }

    fn start_with_visibility<A>(
        &self,
        label: &str,
        actor: A,
        state: A::State,
        visibility: Visibility,
    ) -> Endpoint<A>
    where
        A: Actor + RemoteDispatch + 'static,
    {
        let (mailbox_tx, mailbox) = mpsc::unbounded_channel();
        let (dispatch_tx, dispatch) = mpsc::unbounded_channel();
        let queues = Queues { mailbox, dispatch };
        let (entry, life) = self.new_life::<A>(label, visibility, &mailbox_tx, &dispatch_tx);
        self.register_local(entry, None);

        self.inner
            .runtime
            .spawn(Box::pin(life.run_once(actor, state, queues)));

        Endpoint::local(mailbox_tx)
    }

    /// Make the registry entry for a local actor, and what its supervisor needs
    /// to run it. An actor that restarts gets a new pair each time, for the same
    /// two queues.
    fn new_life<A>(
        &self,
        label: &str,
        visibility: Visibility,
        mailbox_tx: &mpsc::UnboundedSender<Box<dyn EnvelopeProxy<A>>>,
        dispatch_tx: &mpsc::UnboundedSender<DispatchRequest>,
    ) -> (ActorEntry, Life<A>)
    where
        A: Actor + RemoteDispatch + 'static,
    {
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let (system_tx, system_rx) = mpsc::unbounded_channel();
        let exit_reason = Arc::new(Mutex::new(TerminationReason::Stopped));
        let life_id = self.inner.last_life_id.fetch_add(1, Ordering::Relaxed) + 1;

        let entry = ActorEntry {
            label: label.to_string(),
            type_id: TypeId::of::<A>(),
            actor_type_name: std::any::type_name::<A>().to_string(),
            location: EntryLocation::Local {
                endpoint_factory: Box::new(LocalEndpointFactory {
                    mailbox_tx: mailbox_tx.clone(),
                }),
                dispatch_tx: dispatch_tx.clone(),
                shutdown_tx: Some(shutdown_tx),
                life_id,
            },
            keys: Vec::new(),
            node_id: self.inner.config.node_id.clone(),
            visibility,
        };
        let life = Life {
            ctx: ActorContext {
                label: label.to_string(),
                node_id: self.inner.config.node_id.clone(),
                mailbox_tx: mailbox_tx.clone(),
                receptionist: self.clone(),
                system_tx,
                reply_token: std::sync::Mutex::new(None),
            },
            shutdown_rx,
            system_rx,
            exit_reason: exit_reason.clone(),
            guard: DeregisterGuard {
                receptionist: self.clone(),
                label: label.to_string(),
                life_id,
                reason: exit_reason,
            },
        };
        (entry, life)
    }

    /// Put a new actor in the registry. If another local actor has the label,
    /// that one is removed first, which also stops it. If one is waiting to
    /// restart under the label, it no longer will.
    fn register_local(&self, entry: ActorEntry, ticket: Option<RestartTicket>) {
        instrument::actor_started(&entry.actor_type_name);
        let mut entries = self.inner.entries.lock().unwrap();
        let mut tickets = self.inner.restart_tickets.lock().unwrap();
        match ticket {
            Some(ticket) => tickets.insert(entry.label.clone(), ticket),
            None => tickets.remove(&entry.label),
        };
        drop(tickets);
        self.remove_locked(
            &mut entries,
            &entry.label,
            TerminationReason::Stopped,
            |old| matches!(old.location, EntryLocation::Local { .. }),
        );
        self.insert_local(&mut entries, entry);
    }

    /// Add a local actor's entry and announce it. The caller keeps the entries
    /// locked, so the label can't change hands halfway.
    fn insert_local(&self, entries: &mut BTreeMap<String, ActorEntry>, entry: ActorEntry) {
        // Record in oplog (respects blip window if configured)
        self.record_register_op(&entry);

        instrument::receptionist_registration();
        self.emit(ActorEvent::Registered {
            label: entry.label.clone(),
            actor_type: entry.actor_type_name.clone(),
            visibility: entry.visibility,
        });
        self.insert_locked(entries, entry);
    }

    /// Everything that adds an entry goes through here, so that the number of
    /// active actors stays right.
    fn insert_locked(&self, entries: &mut BTreeMap<String, ActorEntry>, entry: ActorEntry) {
        instrument::actors_active_add(&entry.actor_type_name, 1.0);
        if let Some(old) = entries.insert(entry.label.clone(), entry) {
            instrument::actors_active_add(&old.actor_type_name, -1.0);
        }
    }

    /// Prepare a local actor for deferred start.
    ///
    /// Like [`start()`](Self::start), this creates channels, registers the actor
    /// in the receptionist, and returns a typed `Endpoint<A>`. However, instead
    /// of spawning the supervisor immediately, it returns a [`ReadyHandle`] that
    /// the caller can use to spawn the supervisor later.
    ///
    /// Messages sent to the endpoint queue in the unbounded mailbox until
    /// [`ReadyHandle::start()`] is called. If the `ReadyHandle` is dropped
    /// without calling `start()`, the actor is automatically deregistered.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let (ep, ready) = receptionist.prepare("cache/0", Cache, CacheState::new());
    /// ep.send(Warmup { key: "users".into() }).await.ok(); // queues
    /// ready.start(); // begins processing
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
        let (mailbox_tx, mailbox) = mpsc::unbounded_channel();
        let (dispatch_tx, dispatch) = mpsc::unbounded_channel();
        let (entry, life) =
            self.new_life::<A>(label, Visibility::Internal, &mailbox_tx, &dispatch_tx);
        self.register_local(entry, None);

        // The deregister guard is part of the actor's life, so dropping the
        // handle without starting it deregisters the actor.
        let ready = ReadyHandle::new(actor, state, life, Queues { mailbox, dispatch });

        (Endpoint::local(mailbox_tx), ready)
    }

    /// Start an actor with a restart policy and factory.
    ///
    /// The factory is called to create each incarnation of the actor (initial + restarts).
    /// The returned endpoint remains valid across restarts — the underlying mailbox
    /// channel is reused so existing `Endpoint<A>` handles keep working.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let ep = receptionist.start_with_policy("worker/0", WorkerFactory, RestartPolicy::Transient);
    /// ```
    pub fn start_with_policy<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        policy: RestartPolicy,
    ) -> Endpoint<F::Actor> {
        self.start_with_config(
            label,
            factory,
            RestartConfig {
                policy,
                ..Default::default()
            },
        )
    }

    /// Start an actor with full restart configuration (limits, backoff, policy).
    ///
    /// Like `start_with_policy`, the returned endpoint remains valid across restarts.
    /// When the restart limit is exceeded within the configured window, the actor
    /// terminates with `TerminationReason::RestartLimitExceeded` and watchers are notified.
    ///
    /// The delay before a restart grows each time. It starts over once the actor
    /// has run for a whole `window` without crashing.
    ///
    /// The actor is [`Visibility::Internal`]. For the other two, use
    /// [`start_public_with_config`](Self::start_public_with_config) and
    /// [`start_private_with_config`](Self::start_private_with_config).
    pub fn start_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor> {
        self.start_with_restarts(label, factory, config, Visibility::Internal)
    }

    /// Like [`start_with_config`](Self::start_with_config), for an actor that is
    /// [`Visibility::Public`], so Edge clients can call it.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = RestartConfig {
    ///     policy: RestartPolicy::Transient,
    ///     ..Default::default()
    /// };
    /// let ep = receptionist.start_public_with_config("api/users", UserServiceFactory, config);
    /// ```
    pub fn start_public_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor> {
        self.start_with_restarts(label, factory, config, Visibility::Public)
    }

    /// Like [`start_with_config`](Self::start_with_config), for an actor that is
    /// [`Visibility::Private`], so only this node can call it.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let config = RestartConfig {
    ///     policy: RestartPolicy::Transient,
    ///     ..Default::default()
    /// };
    /// let ep = receptionist.start_private_with_config("node/cache", CacheFactory, config);
    /// ```
    pub fn start_private_with_config<F: ActorFactory>(
        &self,
        label: &str,
        factory: F,
        config: RestartConfig,
    ) -> Endpoint<F::Actor> {
        self.start_with_restarts(label, factory, config, Visibility::Private)
    }

    fn start_with_restarts<F: ActorFactory>(
        &self,
        label: &str,
        mut factory: F,
        config: RestartConfig,
        visibility: Visibility,
    ) -> Endpoint<F::Actor> {
        // The two queues outlive a restart, so endpoints keep working.
        let (mailbox_tx, mailbox) = mpsc::unbounded_channel();
        let (dispatch_tx, dispatch) = mpsc::unbounded_channel();
        let mut queues = Queues { mailbox, dispatch };
        let endpoint = Endpoint::local(mailbox_tx.clone());

        let (mut actor, mut state) = factory.create();
        let (entry, mut life) =
            self.new_life::<F::Actor>(label, visibility, &mailbox_tx, &dispatch_tx);
        let (registered_ticket, mut ticket) = RestartTicket::new(&config.policy);
        self.register_local(entry, Some(registered_ticket));

        let receptionist = self.clone();
        let label = label.to_string();
        let runtime = self.inner.runtime.clone();

        self.inner.runtime.spawn(Box::pin(async move {
            let mut restarts = Restarts::new(&config);

            'lives: loop {
                // Virtual time from the runtime seam (Duration since start), not
                // wall-clock Instant — so restart-rate limiting is deterministic
                // under simulation.
                let started = runtime.now();
                let guard;
                (queues, guard) = life.run(actor, state, queues).await;
                let mut reason = guard.reason.lock().unwrap().clone();
                if !should_restart(&config.policy, &reason) || !ticket.is_valid() {
                    break;
                }
                // It ran for a whole window, so this is a new problem.
                if runtime.now().saturating_sub(started) > config.window {
                    restarts.reset_delay();
                }

                let mut guard = Some(guard);
                let mut groups = Vec::new();
                (actor, state) = loop {
                    let Some(delay) = restarts.next(runtime.now()) else {
                        instrument::actor_restart_limit_exceeded(std::any::type_name::<F::Actor>());
                        tracing::error!(
                            "Actor {label} ended again after {} restarts within {:?}, giving up: {reason:?}",
                            config.max_restarts,
                            config.window,
                        );
                        if let Some(guard) = guard {
                            *guard.reason.lock().unwrap() = TerminationReason::RestartLimitExceeded;
                        }
                        break 'lives;
                    };
                    if let Some(guard) = guard.take() {
                        groups = guard.deregister();
                    }
                    tokio::select! {
                        biased;
                        _ = ticket.revoked() => break 'lives,
                        _ = runtime.sleep(delay) => {}
                    }
                    match catch_unwind(AssertUnwindSafe(|| factory.create())) {
                        Ok(created) => break created,
                        // As if the new actor had crashed right away.
                        Err(panic_info) => {
                            reason = TerminationReason::Panicked(extract_panic_message(&panic_info));
                        }
                    }
                };

                let mut entry;
                (entry, life) = receptionist.new_life::<F::Actor>(
                    &label,
                    visibility,
                    &mailbox_tx,
                    &dispatch_tx,
                );

                let mut entries = receptionist.inner.entries.lock().unwrap();
                if !ticket.is_valid() {
                    break;
                }
                for key in groups {
                    receptionist.add_to_group(&mut entry, &key.id);
                }
                // Peers dropped the actor when it was deregistered, so this
                // announces it again.
                receptionist.insert_local(&mut entries, entry);
                instrument::actor_restarted(std::any::type_name::<F::Actor>());
            }

            // The actor is gone for good. If the ticket isn't valid, the one in
            // the registry belongs to another actor.
            {
                let _entries = receptionist.inner.entries.lock().unwrap();
                if ticket.is_valid() {
                    let mut tickets = receptionist.inner.restart_tickets.lock().unwrap();
                    tickets.remove(&label);
                }
            }
            queues.close().await;
        }));

        endpoint
    }

    /// Register a remote actor (discovered via cluster gossip).
    pub fn register_remote<A: Actor + 'static>(
        &self,
        label: &str,
        wire_tx: mpsc::UnboundedSender<RemoteInvocation>,
        response_registry: ResponseRegistry,
    ) {
        self.register_remote_from_node::<A>(
            label,
            wire_tx,
            response_registry,
            &self.inner.config.node_id.clone(),
            Visibility::Internal,
        );
    }

    /// Register a remote actor from a specific node with a given visibility.
    ///
    /// This only changes this node's view of the cluster. It writes nothing to
    /// the OpLog, because an op's `node_id` is where peers open their actor
    /// streams, so only the node that hosts an actor may announce it.
    pub fn register_remote_from_node<A: Actor + 'static>(
        &self,
        label: &str,
        wire_tx: mpsc::UnboundedSender<RemoteInvocation>,
        response_registry: ResponseRegistry,
        node_id: &str,
        visibility: Visibility,
    ) {
        self.insert_remote_entry(ActorEntry {
            label: label.to_string(),
            type_id: TypeId::of::<A>(),
            actor_type_name: std::any::type_name::<A>().to_string(),
            location: EntryLocation::Remote {
                wire_tx,
                response_registry,
            },
            keys: Vec::new(),
            node_id: node_id.to_string(),
            visibility,
        });
    }

    /// Register a remote actor whose type this program doesn't have, such as one
    /// written in another language. Only [`lookup_untyped`](Self::lookup_untyped)
    /// finds it.
    pub(crate) fn register_untyped_from_node(
        &self,
        label: &str,
        actor_type_name: &str,
        wire_tx: mpsc::UnboundedSender<RemoteInvocation>,
        response_registry: ResponseRegistry,
        node_id: &str,
        visibility: Visibility,
    ) {
        self.insert_remote_entry(ActorEntry {
            label: label.to_string(),
            type_id: TypeId::of::<UnknownActor>(),
            actor_type_name: actor_type_name.to_string(),
            location: EntryLocation::Remote {
                wire_tx,
                response_registry,
            },
            keys: Vec::new(),
            node_id: node_id.to_string(),
            visibility,
        });
    }

    fn insert_remote_entry(&self, entry: ActorEntry) {
        let registered = ActorEvent::Registered {
            label: entry.label.clone(),
            actor_type: entry.actor_type_name.clone(),
            visibility: entry.visibility,
        };
        instrument::actor_started(&entry.actor_type_name);
        instrument::receptionist_registration();
        self.insert_locked(&mut self.inner.entries.lock().unwrap(), entry);
        self.emit(registered);
    }

    /// Deregister an actor. Idempotent — no-op if already gone.
    pub fn deregister(&self, label: &str) {
        self.deregister_with_reason(label, TerminationReason::Stopped);
    }

    /// Deregister an actor with a specific termination reason.
    /// Fires any watches registered for this actor.
    pub fn deregister_with_reason(&self, label: &str, reason: TerminationReason) {
        let mut entries = self.inner.entries.lock().unwrap();
        self.stop_restarting(label);
        self.remove_locked(&mut entries, label, reason, |_| true);
    }

    /// Keep an actor from restarting, now that somebody has stopped it. The
    /// caller holds the entries lock. Does nothing if the actor's policy is to
    /// restart after a stop.
    fn stop_restarting(&self, label: &str) {
        let mut tickets = self.inner.restart_tickets.lock().unwrap();
        if tickets.get(label).is_some_and(|ticket| ticket.ends_on_stop) {
            tickets.remove(label);
        }
    }

    /// Remove `label` if its entry satisfies `matches`, and tell everyone who
    /// was following it. Returns the groups it was in.
    fn remove_entry(
        &self,
        label: &str,
        reason: TerminationReason,
        matches: impl FnOnce(&ActorEntry) -> bool,
    ) -> Vec<ErasedReceptionKey> {
        let mut entries = self.inner.entries.lock().unwrap();
        self.remove_locked(&mut entries, label, reason, matches)
    }

    /// The caller keeps the entries locked, so a concurrent `start` of the same
    /// label can't log its Register before our Remove.
    fn remove_locked(
        &self,
        entries: &mut BTreeMap<String, ActorEntry>,
        label: &str,
        reason: TerminationReason,
        matches: impl FnOnce(&ActorEntry) -> bool,
    ) -> Vec<ErasedReceptionKey> {
        if !entries.get(label).is_some_and(matches) {
            return Vec::new();
        }

        // Cancel any pending blip timer
        if let Some(handle) = self.inner.blip_pending.lock().unwrap().remove(label) {
            handle.abort();
        }

        if let Some(entry) = entries.remove(label) {
            let reason_str = match &reason {
                TerminationReason::Stopped => "stopped",
                TerminationReason::Panicked(_) => "panicked",
                TerminationReason::RestartLimitExceeded => "restart_limit_exceeded",
            };
            instrument::actor_stopped(&entry.actor_type_name, reason_str);
            instrument::actors_active_add(&entry.actor_type_name, -1.0);
            instrument::receptionist_deregistration();

            // Record remove op in oplog (immediate, no blip window for removes).
            // Only for actors we announced: ours, and not private.
            if matches!(entry.location, EntryLocation::Local { .. })
                && entry.visibility != Visibility::Private
            {
                self.inner.oplog.lock().unwrap().append(OpType::Remove {
                    label: label.to_string(),
                });
            }

            // Fire watches (one-shot: remove drains the list).
            // Each watcher gets its own ActorTerminated with its specific tag.
            if let Some(watchers) = self.inner.watches.lock().unwrap().remove(label) {
                for watcher in watchers {
                    let terminated = ActorTerminated {
                        label: label.to_string(),
                        reason: reason.clone(),
                        tag: watcher.tag,
                    };
                    let _ = watcher
                        .system_tx
                        .send(SystemSignal::ActorTerminated(terminated));
                }
            }

            // Notify watched listing subscribers of removal
            if !entry.keys.is_empty() {
                let mut watched_subs = self.inner.watched_listing_subscribers.lock().unwrap();
                watched_subs.retain(|sub| !sub.is_closed());
                for sub in watched_subs.iter() {
                    // Only notify if the entry had a matching key
                    if entry.keys.iter().any(|k| sub.wants(&k.id, k.type_id)) {
                        sub.try_send_removed(label);
                    }
                }
            }

            self.emit(ActorEvent::Deregistered {
                label: entry.label,
                actor_type: entry.actor_type_name,
            });
            return entry.keys;
        }
        Vec::new()
    }

    /// Register a watch on an actor. Erlang semantics: if the watched actor
    /// doesn't exist, fires immediately.
    pub(crate) fn add_watch(
        &self,
        watched_label: &str,
        watcher_label: &str,
        system_tx: mpsc::UnboundedSender<SystemSignal>,
    ) {
        self.add_watch_inner(watched_label, watcher_label, system_tx, None);
    }

    /// Register a tagged watch on an actor.
    ///
    /// Like [`add_watch`](Self::add_watch) but the `tag` is delivered in
    /// [`ActorTerminated::tag`] so the watcher can identify which role terminated
    /// without parsing the label string.
    pub(crate) fn add_watch_with_tag(
        &self,
        watched_label: &str,
        watcher_label: &str,
        system_tx: mpsc::UnboundedSender<SystemSignal>,
        tag: String,
    ) {
        self.add_watch_inner(watched_label, watcher_label, system_tx, Some(tag));
    }

    fn add_watch_inner(
        &self,
        watched_label: &str,
        watcher_label: &str,
        system_tx: mpsc::UnboundedSender<SystemSignal>,
        tag: Option<String>,
    ) {
        let exists = self
            .inner
            .entries
            .lock()
            .unwrap()
            .contains_key(watched_label);
        if !exists {
            // Erlang semantics: immediate fire if watched actor doesn't exist
            let _ = system_tx.send(SystemSignal::ActorTerminated(ActorTerminated {
                label: watched_label.to_string(),
                reason: TerminationReason::Stopped,
                tag,
            }));
            return;
        }

        self.inner
            .watches
            .lock()
            .unwrap()
            .entry(watched_label.to_string())
            .or_default()
            .push(WatchEntry {
                watcher_label: watcher_label.to_string(),
                system_tx,
                tag,
            });
    }

    /// Stop a local actor gracefully. Sends shutdown signal to supervisor.
    /// The supervisor will exit, and the DeregisterGuard will auto-deregister.
    ///
    /// Also works on an actor that has crashed and is waiting to restart. Either
    /// way, a [`Permanent`](RestartPolicy::Permanent) actor comes back.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// receptionist.stop("worker/0");
    /// ```
    pub fn stop(&self, label: &str) {
        let mut entries = self.inner.entries.lock().unwrap();
        self.stop_restarting(label);
        if let Some(entry) = entries.get_mut(label)
            && let EntryLocation::Local { shutdown_tx, .. } = &mut entry.location
            && let Some(tx) = shutdown_tx.take()
        {
            let _ = tx.send(());
        }
        // Don't remove entry here — the supervisor's DeregisterGuard will handle it
    }

    /// Lookup an actor by label. **The caller provides the expected type.**
    /// Returns `None` if not found or if the type doesn't match.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// if let Some(counter) = receptionist.lookup::<Counter>("counter/0") {
    ///     let count = counter.send(GetCount).await?;
    /// }
    /// ```
    pub fn lookup<A: Actor + 'static>(&self, label: &str) -> Option<Endpoint<A>> {
        instrument::receptionist_lookup();
        let entries = self.inner.entries.lock().unwrap();
        let entry = entries.get(label)?;

        // TypeId guard — ensures the downcast inside is safe
        if entry.type_id != TypeId::of::<A>() {
            return None;
        }

        match &entry.location {
            EntryLocation::Local {
                endpoint_factory, ..
            } => {
                let any_endpoint = endpoint_factory.create_endpoint_any();
                any_endpoint.downcast::<Endpoint<A>>().ok().map(|b| *b)
            }
            EntryLocation::Remote {
                wire_tx,
                response_registry,
            } => Some(Endpoint::remote(
                entry.label.clone(),
                wire_tx.clone(),
                response_registry.clone(),
            )),
        }
    }

    /// Look up an actor of any type by label, to call its handlers by name.
    ///
    /// Unlike [`lookup`](Self::lookup), this finds actors whose type this program
    /// doesn't have. See [`untyped`](crate::untyped).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let counter = receptionist.lookup_untyped("counter/0").unwrap();
    /// let reply = counter.call("increment", rmp_serde::to_vec(&(1,))?).await?;
    /// ```
    pub fn lookup_untyped(&self, label: &str) -> Option<UntypedEndpoint> {
        instrument::receptionist_lookup();
        let entries = self.inner.entries.lock().unwrap();
        entries.get(label).map(ActorEntry::untyped_endpoint)
    }

    /// Look up an actor by label and treat it as the one that a
    /// [`#[murmer::remote]`](crate::remote) trait describes.
    ///
    /// Unlike [`lookup`](Self::lookup), this can't check the actor's type. If it
    /// isn't the one you meant, the calls return errors.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// #[murmer::remote]
    /// trait Embedder {
    ///     fn embed(text: String) -> Vec<f32>;
    /// }
    ///
    /// let embedder = receptionist.lookup_as::<Embedder>("embedder").unwrap();
    /// let vector = embedder.embed("hello".into()).await?;
    /// ```
    pub fn lookup_as<E: From<UntypedEndpoint>>(&self, label: &str) -> Option<E> {
        self.lookup_untyped(label).map(E::from)
    }

    /// Get the dispatch channel for a call from another machine. Returns `None`
    /// if there is no such local actor, or if its visibility rules `caller` out.
    pub(crate) fn dispatch_sender_for(
        &self,
        label: &str,
        caller: RemoteCaller,
    ) -> Option<mpsc::UnboundedSender<DispatchRequest>> {
        let entries = self.inner.entries.lock().unwrap();
        let entry = entries.get(label)?;
        if !entry.visibility.allows(caller) {
            tracing::warn!(
                "Refused a call to {label}: {:?} actor, {caller:?} caller",
                entry.visibility
            );
            return None;
        }
        entry.dispatch_sender()
    }

    /// Get the dispatch channel for routing incoming remote messages
    /// to a local actor's supervisor. Doesn't check the actor's [`Visibility`].
    pub fn get_dispatch_sender(
        &self,
        label: &str,
    ) -> Option<mpsc::UnboundedSender<DispatchRequest>> {
        self.inner
            .entries
            .lock()
            .unwrap()
            .get(label)?
            .dispatch_sender()
    }

    /// Check if an entry exists for the given label.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// assert!(receptionist.has_entry("counter/0"));
    /// assert!(!receptionist.has_entry("nonexistent"));
    /// ```
    pub fn has_entry(&self, label: &str) -> bool {
        self.inner.entries.lock().unwrap().contains_key(label)
    }

    /// Make room for `node_id`'s registration of `label`. Returns `false` if
    /// the label is already taken by a local actor or by that same node.
    ///
    /// A remote entry owned by a different node is dropped. The label has moved,
    /// and keeping the old entry would leave it pointing at the wrong node.
    pub(crate) fn claim_label_for(&self, label: &str, node_id: &str) -> bool {
        self.remove_entry(label, TerminationReason::Stopped, |entry| {
            matches!(entry.location, EntryLocation::Remote { .. }) && entry.node_id != node_id
        });
        !self.has_entry(label)
    }

    // =========================================================================
    // LIFECYCLE EVENTS
    // =========================================================================

    /// Subscribe to lifecycle events (type-erased).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let mut events = receptionist.subscribe_events();
    /// tokio::spawn(async move {
    ///     while let Some(event) = events.recv().await {
    ///         println!("{event:?}");
    ///     }
    /// });
    /// ```
    pub fn subscribe_events(&self) -> mpsc::UnboundedReceiver<ActorEvent> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.inner.event_subscribers.lock().unwrap().push(tx);
        rx
    }

    fn emit(&self, event: ActorEvent) {
        let mut subs = self.inner.event_subscribers.lock().unwrap();
        subs.retain(|tx| tx.send(event.clone()).is_ok());
    }

    // =========================================================================
    // RECEPTION KEYS & LISTINGS
    // =========================================================================

    /// Check in an actor with a group key. The actor must already be
    /// registered (via `start()` or `register_remote()`).
    ///
    /// Multiple actors can share the same key. This is how you build
    /// actor groups — register several actors with the same key, then
    /// subscribe to the key to discover them all.
    ///
    /// In a cluster, call this on the node that runs the actor. The other nodes
    /// learn about it with their next registry sync, unless the actor is
    /// [`Private`](Visibility::Private). Checking in another node's actor only
    /// changes this node's view. Repeating a check-in does nothing.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let key = ReceptionKey::<Worker>::new("workers");
    /// receptionist.check_in("worker/0", key.clone());
    /// receptionist.check_in("worker/1", key.clone());
    /// ```
    pub fn check_in<A: Actor + 'static>(&self, label: &str, key: ReceptionKey<A>) {
        let mut entries = self.inner.entries.lock().unwrap();
        let Some(entry) = entries.get_mut(label) else {
            return;
        };
        if entry.type_id != TypeId::of::<A>() || !self.add_to_group(entry, &key.id) {
            return;
        }

        // Peers learn an actor's groups from its Register op, so log it again.
        // If the first one is still waiting out the blip window, it will have
        // this group in it.
        if !self.inner.blip_pending.lock().unwrap().contains_key(label) {
            self.announce(entry);
        }
    }

    /// Add another node's actor to the groups that node says it is in. Returns
    /// `false` if we have no actor from `node_id` under `label`.
    pub(crate) fn add_to_remote_groups(
        &self,
        label: &str,
        node_id: &str,
        key_ids: &[String],
    ) -> bool {
        let mut entries = self.inner.entries.lock().unwrap();
        let Some(entry) = entries.get_mut(label) else {
            return false;
        };
        if !matches!(entry.location, EntryLocation::Remote { .. }) || entry.node_id != node_id {
            return false;
        }
        for key_id in key_ids {
            self.add_to_group(entry, key_id);
        }
        true
    }

    /// Put `entry` in a group and tell the group's listings. Returns `false` if
    /// it was in the group already.
    ///
    /// The caller holds the entries lock, so a listing that is being created
    /// gets the actor exactly once.
    fn add_to_group(&self, entry: &mut ActorEntry, key_id: &str) -> bool {
        if entry.keys.iter().any(|k| k.id == key_id) {
            return false;
        }
        entry.keys.push(ErasedReceptionKey {
            id: key_id.to_string(),
            type_id: entry.type_id,
        });

        if self.inner.config.flush_interval.is_some() {
            // Delayed flush mode: buffer the notification
            self.inner
                .pending_notifications
                .lock()
                .unwrap()
                .push(PendingListingNotification {
                    label: entry.label.clone(),
                    key_id: key_id.to_string(),
                    type_id: entry.type_id,
                });
        } else {
            // Immediate mode: notify now
            let mut listing_subs = self.inner.listing_subscribers.lock().unwrap();
            listing_subs.retain(|sub| !sub.is_closed());
            for sub in listing_subs.iter() {
                if sub.key_id() == key_id && sub.actor_type_id() == entry.type_id {
                    sub.try_send_from_entry(entry);
                }
            }
        }

        // Notify watched listing subscribers (always immediate, no buffering)
        let mut watched_subs = self.inner.watched_listing_subscribers.lock().unwrap();
        watched_subs.retain(|sub| !sub.is_closed());
        for sub in watched_subs.iter() {
            if sub.wants(key_id, entry.type_id) {
                sub.try_send_added(entry);
            }
        }
        true
    }

    /// Get a live listing of actors registered with the given key.
    ///
    /// Returns existing matches immediately (backfill), then streams
    /// new actors as they check in with the matching key.
    ///
    /// Analogous to Swift's `receptionist.listing(of: key)`.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// let key = ReceptionKey::<Worker>::new("workers");
    /// let mut listing = receptionist.listing(key);
    /// while let Some(ep) = listing.next().await {
    ///     ep.send(Ping).await.ok();
    /// }
    /// ```
    pub fn listing<A: Actor + 'static>(&self, key: ReceptionKey<A>) -> Listing<A> {
        let (tx, rx) = mpsc::unbounded_channel();

        // Lock both atomically: entries → listing_subscribers
        // This prevents a race where an actor checks in between
        // backfill and subscription registration.
        let entries = self.inner.entries.lock().unwrap();
        let mut listing_subs = self.inner.listing_subscribers.lock().unwrap();

        // Backfill: send all existing actors that match this key
        for entry in entries.values() {
            if entry.type_id == TypeId::of::<A>()
                && entry
                    .keys
                    .iter()
                    .any(|k| k.id == key.id && k.type_id == TypeId::of::<A>())
            {
                let temp_sender = TypedListingSender::<A> {
                    key_id: key.id.clone(),
                    tx: tx.clone(),
                };
                temp_sender.try_send_from_entry(entry);
            }
        }

        // Register for future notifications
        listing_subs.push(Box::new(TypedListingSender::<A> {
            key_id: key.id.clone(),
            tx,
        }));

        // Clean up closed subscribers while we have the lock
        listing_subs.retain(|sub| !sub.is_closed());

        Listing::new(rx)
    }

    /// Get a watched listing that streams both additions and removals with labels.
    ///
    /// Unlike [`listing`](Self::listing), this returns [`ListingEvent`](crate::ListingEvent) values
    /// that include the actor's label and distinguish between additions and
    /// removals. Use this to build reactive pools that auto-track membership.
    ///
    /// Backfills existing matches as `Added` events, then streams live updates.
    pub fn watched_listing<A: Actor + 'static>(&self, key: ReceptionKey<A>) -> WatchedListing<A> {
        let (tx, rx) = mpsc::unbounded_channel();

        // Lock atomically: entries → watched_listing_subscribers
        let entries = self.inner.entries.lock().unwrap();
        let mut watched_subs = self.inner.watched_listing_subscribers.lock().unwrap();

        // Backfill: send Added events for all existing matches
        for entry in entries.values() {
            if entry.type_id == TypeId::of::<A>()
                && entry
                    .keys
                    .iter()
                    .any(|k| k.id == key.id && k.type_id == TypeId::of::<A>())
            {
                let temp_sender = TypedWatchedListingSender::<A> {
                    key_id: key.id.clone(),
                    tx: tx.clone(),
                };
                temp_sender.try_send_added(entry);
            }
        }

        // Register for future add + remove notifications
        watched_subs.push(Box::new(TypedWatchedListingSender::<A> {
            key_id: key.id.clone(),
            tx,
        }));

        watched_subs.retain(|sub| !sub.is_closed());

        WatchedListing::new(rx)
    }

    /// Follow a group whose members can be of any type, or in any language.
    ///
    /// A [`listing`](Self::listing) only has the actors of one type. This has every
    /// actor that checked in with a [`ReceptionKey`] of that name, whatever type
    /// the key was for. See [`group`](crate::group).
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// #[murmer::remote]
    /// trait Embedder {
    ///     fn embed(text: &str) -> Vec<f32>;
    /// }
    ///
    /// let embedders = receptionist.group::<Embedder>("embedders");
    /// if let Some(embedder) = embedders.pick() {
    ///     let vector = embedder.embed("hello").await?;
    /// }
    /// ```
    pub fn group<E: From<UntypedEndpoint>>(&self, name: &str) -> Group<E> {
        let members = Arc::default();
        let sink = GroupSink::new(name, &members);

        // Same lock order as `watched_listing`, and for the same reason.
        let entries = self.inner.entries.lock().unwrap();
        let mut watched_subs = self.inner.watched_listing_subscribers.lock().unwrap();
        for entry in entries.values() {
            if entry.keys.iter().any(|k| sink.wants(&k.id, k.type_id)) {
                sink.try_send_added(entry);
            }
        }
        watched_subs.retain(|sub| !sub.is_closed());
        watched_subs.push(Box::new(sink));

        Group::new(members, self.inner.runtime.rng_u64())
    }

    // =========================================================================
    // OPLOG REPLICATION
    // =========================================================================

    /// Get this receptionist's current version vector.
    /// Includes our own latest sequence + observed sequences from peers.
    pub fn version_vector(&self) -> VersionVector {
        let mut vv = self.inner.observed_versions.lock().unwrap().clone();
        let oplog = self.inner.oplog.lock().unwrap();
        let latest = oplog.latest_seq();
        if latest > 0 {
            vv.update(&self.inner.config.node_id, latest);
        }
        vv
    }

    /// Get ops from our local log that the peer hasn't seen yet.
    /// The peer provides their version vector so we know what to send.
    pub fn ops_since(&self, peer_versions: &VersionVector) -> Vec<Op> {
        let oplog = self.inner.oplog.lock().unwrap();
        let peer_has_seen = peer_versions.get(&self.inner.config.node_id);
        oplog.ops_since(peer_has_seen).to_vec()
    }

    /// Get only public-actor ops that the peer hasn't seen yet.
    ///
    /// Used for Edge client sync — Edge clients only receive `Public` actors.
    /// Remove ops are always propagated regardless of visibility so Edge clients
    /// are notified when a public actor they know about is removed.
    pub fn public_ops_since(&self, peer_versions: &VersionVector) -> Vec<Op> {
        let oplog = self.inner.oplog.lock().unwrap();
        let peer_has_seen = peer_versions.get(&self.inner.config.node_id);
        oplog
            .ops_since(peer_has_seen)
            .iter()
            .filter(|op| match &op.op_type {
                OpType::Register {
                    visibility: Visibility::Public,
                    ..
                } => true,
                OpType::Register { .. } => false,
                OpType::Remove { .. } => true,
            })
            .cloned()
            .collect()
    }

    /// Apply operations received from a remote peer.
    /// Uses version vectors for deduplication — already-seen ops are skipped.
    pub fn apply_ops(&self, ops: Vec<Op>) {
        for op in &ops {
            self.apply_op(op);
        }
    }

    /// Apply one op from a remote peer. Returns `false` if we had already seen it.
    pub(crate) fn apply_op(&self, op: &Op) -> bool {
        {
            let mut versions = self.inner.observed_versions.lock().unwrap();
            let already_seen = versions.get(&op.node_id) >= op.seq;
            if already_seen {
                return false;
            }
            versions.update(&op.node_id, op.seq);
        }

        match &op.op_type {
            OpType::Register {
                label,
                actor_type_name,
                key_ids,
                visibility,
                ..
            } => {
                // An actor we already have, logged again because it joined a group
                if self.add_to_remote_groups(label, &op.node_id, key_ids) {
                    return true;
                }
                // For remote ops, we emit an event but don't create a full entry
                // (the actual entry would be created by register_remote when
                // the connection is established).
                self.emit(ActorEvent::Registered {
                    label: label.clone(),
                    actor_type: actor_type_name.clone(),
                    visibility: *visibility,
                });
            }
            OpType::Remove { label } => {
                // A node can only take back its own actors. The label may belong
                // to a local actor or to another node by now.
                self.remove_entry(label, TerminationReason::Stopped, |entry| {
                    matches!(entry.location, EntryLocation::Remote { .. })
                        && entry.node_id == op.node_id
                });
            }
        }
        true
    }

    /// Remove all actors owned by a specific node.
    /// Used when the cluster detects a node has left or crashed.
    ///
    /// Also forgets which of the node's ops we have seen. If it was only a lost
    /// connection, the node comes back with the same log, and we need all of it
    /// again to rebuild the entries removed here.
    ///
    /// Returns the labels of actors that were removed, so the orchestrator
    /// can determine which `ActorSpec`s need re-placement.
    pub fn prune_node(&self, node_id: &str) -> Vec<String> {
        self.inner.observed_versions.lock().unwrap().forget(node_id);

        let labels_to_remove: Vec<String> = {
            let entries = self.inner.entries.lock().unwrap();
            entries
                .values()
                .filter(|e| e.node_id == node_id)
                .map(|e| e.label.clone())
                .collect()
        };

        for label in &labels_to_remove {
            // This handles watches + event emission
            self.remove_entry(label, TerminationReason::Stopped, |e| e.node_id == node_id);
        }

        labels_to_remove
    }

    /// Get a snapshot of the oplog for inspection/testing.
    pub fn oplog_snapshot(&self) -> Vec<Op> {
        self.inner.oplog.lock().unwrap().ops.clone()
    }

    // =========================================================================
    // DELAYED FLUSH & BLIP AVOIDANCE
    // =========================================================================

    /// Announce an actor that is being registered, once it has lived through the
    /// blip window if one is configured.
    fn record_register_op(&self, entry: &ActorEntry) {
        let Some(window) = self.inner.config.blip_window else {
            // No blip window: commit immediately
            self.announce(entry);
            return;
        };

        // Blip avoidance: delay the oplog entry
        let receptionist = self.clone();
        let label = entry.label.clone();
        // Routed through the Runtime seam so the blip debounce is sim-runnable:
        // a raw tokio::spawn + tokio::time::sleep would panic under SimWorld
        // (no reactor / no timer driver), and `runtime.sleep` runs on virtual
        // time under sim. This path is reachable only when a consumer sets a
        // non-default `blip_window`.
        let runtime = self.inner.runtime.clone();
        let sleep_rt = runtime.clone();

        // Held until the handle is in, so that the task can't finish first and
        // leave a handle behind that nothing removes.
        let mut blip_pending = self.inner.blip_pending.lock().unwrap();
        let handle = runtime.spawn(Box::pin(async move {
            sleep_rt.sleep(window).await;

            // If the actor is still registered after the window, commit the op.
            // Both happen under the entries lock, so a `check_in` at the same
            // moment either gets its group into this op or logs its own.
            let entries = receptionist.inner.entries.lock().unwrap();
            if let Some(entry) = entries.get(&label) {
                receptionist.announce(entry);
            }
            receptionist
                .inner
                .blip_pending
                .lock()
                .unwrap()
                .remove(&label);
        }));
        blip_pending.insert(entry.label.clone(), handle);
    }

    /// Log that an actor is registered, and which groups it is in. Peers read
    /// this from our oplog.
    ///
    /// Does nothing for a private actor, which exists only on this node, or for
    /// another node's actor, which only that node may announce.
    fn announce(&self, entry: &ActorEntry) {
        if !matches!(entry.location, EntryLocation::Local { .. })
            || entry.visibility == Visibility::Private
        {
            return;
        }
        self.inner.oplog.lock().unwrap().append(OpType::Register {
            label: entry.label.clone(),
            actor_type_name: entry.actor_type_name.clone(),
            key_ids: entry.keys.iter().map(|k| k.id.clone()).collect(),
            origin_addr: self.inner.config.origin_addr.clone(),
            visibility: entry.visibility,
        });
    }

    /// Flush pending listing notifications (called by the flush timer task).
    fn flush_pending_notifications(&self) {
        let pending: Vec<PendingListingNotification> = {
            let mut pending = self.inner.pending_notifications.lock().unwrap();
            std::mem::take(&mut *pending)
        };

        if pending.is_empty() {
            return;
        }

        let entries = self.inner.entries.lock().unwrap();
        let mut listing_subs = self.inner.listing_subscribers.lock().unwrap();
        listing_subs.retain(|sub| !sub.is_closed());

        for notif in &pending {
            if let Some(entry) = entries.get(&notif.label) {
                for sub in listing_subs.iter() {
                    if sub.key_id() == notif.key_id && sub.actor_type_id() == notif.type_id {
                        sub.try_send_from_entry(entry);
                    }
                }
            }
        }
    }
}

impl Default for Receptionist {
    fn default() -> Self {
        Self::new()
    }
}
