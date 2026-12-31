//! Wire types for remote message dispatch.
//!
//! These types define the protocol for sending messages between nodes:
//!
//! - [`RemoteInvocation`] — a serialized message heading to a remote actor
//! - [`RemoteResponse`] — the serialized response coming back
//! - [`DispatchRequest`] — internal routing from the wire layer to a local supervisor
//! - [`SendError`] — errors that can occur during message delivery
//! - [`ResponseRegistry`] — correlates in-flight call IDs to response channels
//!
//! # Wire protocol
//!
//! Messages are serialized with bincode. Each invocation carries a `call_id` for
//! response correlation, the target `actor_label`, and a `message_type` string
//! (the `RemoteMessage::TYPE_ID`) so the receiver knows which type to deserialize into.
//!
//! # Envelope pattern (local dispatch)
//!
//! For local actors, the [`EnvelopeProxy`] trait provides zero-cost type-erased
//! dispatch. A `TypedEnvelope<M>` wraps the concrete message and a oneshot
//! channel for the response, then erases the message type behind `dyn EnvelopeProxy<A>`.

use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::actor::{Actor, ActorContext, AsyncHandler, DispatchError, Handler, Message};
use crate::instrument;
use crate::untyped::ANY_BY_NAME;

// =============================================================================
// WIRE TYPES
// =============================================================================

/// What crosses the wire — analogous to Swift's InvocationMessage.
///
/// # Examples
///
/// ```rust,ignore
/// let invocation = RemoteInvocation {
///     call_id: 42,
///     actor_label: "counter/0".to_string(),
///     message_type: "counter::Increment".to_string(),
///     payload: bincode::serde::encode_to_vec(&msg, bincode::config::standard())?,
/// };
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteInvocation {
    pub call_id: u64,
    pub actor_label: String,
    pub message_type: String,
    pub payload: Vec<u8>,
}

/// Response from the remote side.
///
/// # Examples
///
/// ```rust,ignore
/// let response = RemoteResponse {
///     call_id: 42,
///     result: Ok(serialized_result),
/// };
/// // Or on error:
/// let response = RemoteResponse {
///     call_id: 42,
///     result: Err("actor not found".to_string()),
/// };
/// ```
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteResponse {
    pub call_id: u64,
    pub result: Result<Vec<u8>, String>,
}

impl RemoteResponse {
    /// The answer to a call that the actor ended without answering. It crosses the
    /// wire as text, like every other error.
    pub(crate) fn dropped(call_id: u64) -> Self {
        Self {
            call_id,
            result: Err(SendError::ResponseDropped.to_string()),
        }
    }

    fn is_dropped(&self) -> bool {
        matches!(&self.result, Err(e) if *e == SendError::ResponseDropped.to_string())
    }
}

/// Internal: routes an incoming remote invocation to a local actor's supervisor.
///
/// # Examples
///
/// ```rust,ignore
/// let (tx, rx) = oneshot::channel();
/// let request = DispatchRequest::new(remote_invocation, tx);
/// dispatch_channel.send(request).ok();
/// let response = rx.await?;
/// ```
pub struct DispatchRequest {
    pub invocation: RemoteInvocation,
    pub(crate) respond_to: RespondTo,
}

impl DispatchRequest {
    pub fn new(invocation: RemoteInvocation, respond_to: oneshot::Sender<RemoteResponse>) -> Self {
        Self {
            invocation,
            respond_to: RespondTo::Caller(respond_to),
        }
    }
}

pub(crate) enum RespondTo {
    Caller(oneshot::Sender<RemoteResponse>),
    /// A stream that holds back its next call until it hears about this one.
    Stream(oneshot::Sender<StreamResponse>),
}

pub(crate) enum StreamResponse {
    Now(RemoteResponse),
    /// The handler took over the reply. The stream can go on with its next call.
    Later(oneshot::Receiver<RemoteResponse>),
}

// =============================================================================
// SEND ERROR
// =============================================================================

/// Errors that can occur when sending a message via an [`Endpoint`](crate::Endpoint).
///
/// # Variants
///
/// - `MailboxClosed` — the actor has stopped and its mailbox channel is closed.
/// - `ResponseDropped` — the actor processed the message but the response channel was dropped
///   (typically because the actor panicked during handling).
/// - `WireClosed` — the QUIC stream to the remote node is closed.
/// - `SerializationFailed` / `DeserializationFailed` — bincode encoding/decoding error.
/// - `RemoteError` — the remote actor returned an error (e.g., dispatch failure or panic).
///
/// # Examples
///
/// ```rust,ignore
/// match endpoint.send(MyMessage).await {
///     Ok(result) => println!("Got: {result:?}"),
///     Err(SendError::MailboxClosed) => println!("Actor is gone"),
///     Err(SendError::RemoteError(msg)) => println!("Remote error: {msg}"),
///     Err(e) => println!("Other error: {e}"),
/// }
/// ```
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("actor mailbox closed")]
    MailboxClosed,
    #[error("response channel dropped")]
    ResponseDropped,
    #[error("wire connection closed")]
    WireClosed,
    #[error("serialization failed: {0}")]
    SerializationFailed(String),
    #[error("deserialization failed: {0}")]
    DeserializationFailed(String),
    #[error("remote error: {0}")]
    RemoteError(String),
}

// =============================================================================
// REPLY SENDER — shared, consumable reply channel
// =============================================================================

/// A shared, consumable reply channel for reply control.
///
/// Get one from [`ActorContext::reply_sender`]. It works the same for a caller on
/// another node. If every clone is dropped without sending, the caller gets
/// [`SendError::ResponseDropped`].
///
/// # Examples
///
/// ```rust,ignore
/// impl AsyncHandler<LongRunning> for MyActor {
///     async fn handle(&self, ctx: &ActorContext<Self>, state: &mut MyState, msg: LongRunning) -> String {
///         let sender = ctx.reply_sender::<String>();
///         ctx.spawn(async move {
///             let result = do_expensive_work().await;
///             sender.send(result);  // reply from a background task
///         });
///         String::new()  // ignored — reply_sender owns the channel
///     }
/// }
/// ```
pub struct ReplySender<R: Send + 'static> {
    /// Shared by the envelope, which replies when the handler returns, and the
    /// handler. Whoever takes it first is the one who replies.
    inner: Arc<Mutex<Option<ReplyTo<R>>>>,
}

enum ReplyTo<R> {
    /// A typed call on the same node.
    Value(oneshot::Sender<R>),
    /// A call that came in as bytes.
    Bytes(EncodedCall, EncodeReply<R>),
}

/// Encodes a reply. The text is a message type, which decides the format.
pub(crate) type EncodeReply<R> = fn(&R, &str) -> Result<Vec<u8>, DispatchError>;

/// A call that wants its reply encoded.
pub(crate) struct EncodedCall {
    pub(crate) call_id: u64,
    pub(crate) by_name: bool,
    pub(crate) respond_to: RespondTo,
}

impl EncodedCall {
    /// Returns whether a value was sent and someone was still waiting for it.
    pub(crate) fn respond(self, result: Result<Vec<u8>, String>) -> bool {
        let is_value = result.is_ok();
        let response = RemoteResponse {
            call_id: self.call_id,
            result,
        };
        let sent = match self.respond_to {
            RespondTo::Caller(caller) => caller.send(response).is_ok(),
            RespondTo::Stream(stream) => stream.send(StreamResponse::Now(response)).is_ok(),
        };
        sent && is_value
    }

    /// Don't hold up the stream's next call until this one has its response.
    fn respond_later(self) -> Self {
        let RespondTo::Stream(stream) = self.respond_to else {
            return self;
        };
        let (respond_to, response) = oneshot::channel();
        // If the stream is gone, `respond` finds out.
        let _ = stream.send(StreamResponse::Later(response));
        Self {
            respond_to: RespondTo::Caller(respond_to),
            ..self
        }
    }
}

/// The reply that the current message still needs. [`ActorContext`] holds it while
/// the handler runs.
pub(crate) enum ReplyToken {
    /// A `ReplySender<R>`.
    Typed(Box<dyn Any + Send>),
    /// Turns into a `ReplySender<R>` when the handler asks for one. `encode` is an
    /// `EncodeReply<R>`. It's `None` if the actor's `RemoteDispatch` doesn't come
    /// from `#[handlers]`.
    Encoded {
        call: EncodedCall,
        encode: Option<&'static (dyn Any + Send + Sync)>,
    },
}

impl<R: Send + 'static> Clone for ReplySender<R> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<R: Send + 'static> ReplySender<R> {
    /// Create a new ReplySender from a oneshot::Sender.
    pub fn new(sender: oneshot::Sender<R>) -> Self {
        Self::to(ReplyTo::Value(sender))
    }

    pub(crate) fn encoded(call: EncodedCall, encode: EncodeReply<R>) -> Self {
        Self::to(ReplyTo::Bytes(call, encode))
    }

    fn to(reply_to: ReplyTo<R>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Some(reply_to))),
        }
    }

    /// Send a reply, consuming the channel. Returns true if the reply was sent.
    /// Returns false if the channel was already consumed or the receiver dropped.
    ///
    /// If the caller is on another node, true only means that the reply is on its
    /// way. The connection can still break.
    pub fn send(&self, value: R) -> bool {
        // Encoding runs the user's code, so let go of the lock first.
        let reply_to = self.inner.lock().unwrap().take();
        match reply_to {
            Some(ReplyTo::Value(sender)) => sender.send(value).is_ok(),
            Some(ReplyTo::Bytes(call, encode)) => {
                let message_type = if call.by_name { ANY_BY_NAME } else { "" };
                let result = encode(&value, message_type);
                call.respond(result.map_err(|e| e.to_string()))
            }
            None => false,
        }
    }

    /// For a handler that replies some other time. See [`EncodedCall::respond_later`].
    pub(crate) fn later(self) -> Self {
        let mut reply_to = self.inner.lock().unwrap();
        *reply_to = reply_to.take().map(|reply_to| match reply_to {
            ReplyTo::Bytes(call, encode) => ReplyTo::Bytes(call.respond_later(), encode),
            local => local,
        });
        drop(reply_to);
        self
    }

    /// Check if the reply has already been sent.
    pub fn is_consumed(&self) -> bool {
        self.inner.lock().unwrap().is_none()
    }
}

impl<R: Send + 'static> Drop for ReplySender<R> {
    fn drop(&mut self) {
        // Only warn if this is the last Arc reference and the sender wasn't consumed.
        // This detects forgotten replies from reply_sender().
        if Arc::strong_count(&self.inner) == 1 && !self.is_consumed() {
            tracing::warn!("ReplySender dropped without sending a reply (forgotten reply?)");
        }
    }
}

// =============================================================================
// ENVELOPE — type-erased local message dispatch
// =============================================================================

/// Type-erased message that can be dispatched to an actor.
///
/// Returns a pinned future so that both sync and async handlers can be
/// dispatched through the same trait-object interface.
pub trait EnvelopeProxy<A: Actor>: Send {
    fn handle<'a>(
        self: Box<Self>,
        ctx: &'a ActorContext<A>,
        actor: &'a mut A,
        state: &'a mut A::State,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
}

/// Envelope for sync [`Handler`] messages.
pub(crate) struct TypedEnvelope<M: Message> {
    pub(crate) message: M,
    pub(crate) respond_to: oneshot::Sender<M::Result>,
}

impl<A, M> EnvelopeProxy<A> for TypedEnvelope<M>
where
    A: Handler<M>,
    M: Message,
{
    fn handle<'a>(
        self: Box<Self>,
        ctx: &'a ActorContext<A>,
        actor: &'a mut A,
        state: &'a mut A::State,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let reply = ReplySender::new(self.respond_to);

            // Inject the reply token so ctx.reply() / ctx.forward() can use it
            *ctx.reply_token.lock().unwrap() = Some(ReplyToken::Typed(Box::new(reply.clone())));

            let result = actor.handle(ctx, state, self.message);

            // Check if the handler claimed the reply (via reply/reply_sender/forward).
            // If the token was taken from the slot, the handler owns the reply channel.
            let token_was_claimed = ctx.reply_token.lock().unwrap().take().is_none();

            if !token_was_claimed {
                // Nobody touched the token — auto-reply with the return value
                reply.send(result);
            }
        })
    }
}

/// Envelope for async [`AsyncHandler`] messages.
pub(crate) struct AsyncTypedEnvelope<M: Message> {
    pub(crate) message: M,
    pub(crate) respond_to: oneshot::Sender<M::Result>,
}

impl<A, M> EnvelopeProxy<A> for AsyncTypedEnvelope<M>
where
    A: AsyncHandler<M>,
    M: Message,
{
    fn handle<'a>(
        self: Box<Self>,
        ctx: &'a ActorContext<A>,
        actor: &'a mut A,
        state: &'a mut A::State,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let reply = ReplySender::new(self.respond_to);

            // Inject the reply token so ctx.reply() / ctx.forward() can use it
            *ctx.reply_token.lock().unwrap() = Some(ReplyToken::Typed(Box::new(reply.clone())));

            let result = actor.handle(ctx, state, self.message).await;

            // Check if the handler claimed the reply
            let token_was_claimed = ctx.reply_token.lock().unwrap().take().is_none();

            if !token_was_claimed {
                reply.send(result);
            }
        })
    }
}

/// Envelope for forwarded messages (via `ctx.forward()`).
/// Uses a `ReplySender` instead of a raw `oneshot::Sender`.
pub(crate) struct ForwardedEnvelope<M: Message> {
    pub(crate) message: M,
    pub(crate) reply_sender: ReplySender<M::Result>,
}

impl<A, M> EnvelopeProxy<A> for ForwardedEnvelope<M>
where
    A: Handler<M>,
    M: Message,
{
    fn handle<'a>(
        self: Box<Self>,
        ctx: &'a ActorContext<A>,
        actor: &'a mut A,
        state: &'a mut A::State,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            // Same reply-token injection as TypedEnvelope
            *ctx.reply_token.lock().unwrap() =
                Some(ReplyToken::Typed(Box::new(self.reply_sender.clone())));

            let result = actor.handle(ctx, state, self.message);

            let token_was_claimed = ctx.reply_token.lock().unwrap().take().is_none();

            if !token_was_claimed {
                self.reply_sender.send(result);
            }
        })
    }
}

// =============================================================================
// RESPONSE REGISTRY — correlates wire responses to in-flight calls
// =============================================================================

/// Correlates in-flight remote calls to their response channels.
///
/// Each remote `send()` registers a call ID and a `oneshot::Sender` here.
/// When the response arrives from the wire, `complete()` routes it to the
/// waiting caller. If the connection drops, `fail_all()` sends errors to
/// every pending caller so they don't hang.
#[derive(Clone)]
pub struct ResponseRegistry {
    inner: Arc<Mutex<HashMap<u64, oneshot::Sender<RemoteResponse>>>>,
}

impl ResponseRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn register(&self, call_id: u64, tx: oneshot::Sender<RemoteResponse>) {
        let mut map = self.inner.lock().unwrap();
        map.insert(call_id, tx);
        instrument::inflight_calls_set(map.len() as f64);
    }

    pub fn complete(&self, response: RemoteResponse) {
        let mut map = self.inner.lock().unwrap();
        if let Some(tx) = map.remove(&response.call_id) {
            instrument::inflight_calls_set(map.len() as f64);
            drop(map);
            // Without a response, the caller gets `ResponseDropped`, the same as
            // on the actor's own node.
            if !response.is_dropped() {
                let _ = tx.send(response);
            }
        }
    }

    /// Fail all pending responses — called when the connection is lost.
    /// Each pending caller receives an error response so they surface the
    /// failure immediately instead of waiting forever.
    pub fn fail_all(&self, error_msg: &str) {
        let mut map = self.inner.lock().unwrap();
        let count = map.len() as u64;
        for (call_id, tx) in map.drain() {
            let response = RemoteResponse {
                call_id,
                result: Err(error_msg.to_string()),
            };
            if !response.is_dropped() {
                let _ = tx.send(response);
            }
        }
        instrument::inflight_calls_set(0.0);
        instrument::dead_letters(count);
    }
}

impl Default for ResponseRegistry {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// UTILITIES
// =============================================================================

pub(crate) fn next_call_id() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}
