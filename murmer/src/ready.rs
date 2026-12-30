//! ReadyHandle — deferred actor startup.
//!
//! [`ReadyHandle`] is returned by [`Receptionist::prepare()`](crate::Receptionist::prepare)
//! and [`System::prepare()`](crate::System::prepare). It represents an actor that is
//! registered in the receptionist (and therefore discoverable / message-queueable)
//! but whose supervisor has not yet been spawned.
//!
//! Messages sent to the actor's endpoint will queue in the unbounded mailbox
//! channel until [`ReadyHandle::start()`] is called to spawn the supervisor.
//!
//! If the `ReadyHandle` is dropped without calling `start()`, the internal
//! `DeregisterGuard` fires and the actor is automatically removed from the
//! receptionist.

use crate::actor::{Actor, RemoteDispatch};
use crate::receptionist::{Life, Queues};

/// A handle to a prepared (but not yet running) actor.
///
/// The actor is already registered in the receptionist and its endpoint is
/// functional — messages sent to the endpoint queue in the unbounded mailbox.
/// Calling [`start()`](ReadyHandle::start) spawns the supervisor which begins
/// draining the mailbox and processing messages.
///
/// Dropping without calling `start()` automatically deregisters the actor.
///
/// # Examples
///
/// ```rust,ignore
/// // Prepare an actor — it's discoverable but not processing yet
/// let (endpoint, ready) = system.prepare("cache/0", Cache, CacheState::new());
///
/// // Messages sent now will queue in the mailbox
/// endpoint.send(Warmup { key: "users".into() }).await.ok();
///
/// // Start processing — queued messages drain in order
/// ready.start();
/// ```
pub struct ReadyHandle<A: Actor + RemoteDispatch + 'static> {
    actor: A,
    state: A::State,
    life: Life<A>,
    queues: Queues<A>,
}

impl<A: Actor + RemoteDispatch + 'static> ReadyHandle<A> {
    /// Create a new ReadyHandle. Called internally by `Receptionist::prepare()`.
    pub(crate) fn new(actor: A, state: A::State, life: Life<A>, queues: Queues<A>) -> Self {
        Self {
            actor,
            state,
            life,
            queues,
        }
    }

    /// Spawn the supervisor, beginning message processing.
    ///
    /// All messages that were queued in the mailbox while the actor was in
    /// the prepared state will be processed in order.
    ///
    /// This consumes the `ReadyHandle`. The `DeregisterGuard` ownership
    /// transfers to the supervisor task — when the supervisor exits, the
    /// guard fires and deregisters the actor.
    pub fn start(self) {
        // Route through the runtime seam (not tokio::spawn directly) so a
        // deferred-start actor runs on whatever runtime the system was built
        // with — including a deterministic sim runtime.
        let runtime = self.life.runtime();
        runtime.spawn(Box::pin(self.life.run_once(
            self.actor,
            self.state,
            self.queues,
        )));
    }
}
