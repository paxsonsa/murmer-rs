//! Calling an actor by handler name, without its Rust type.
//!
//! An [`Endpoint<A>`](crate::Endpoint) needs the actor's type at compile time. A
//! caller that doesn't have it, like a Python program, uses an
//! [`UntypedEndpoint`]. It names the handler as a string and sends the arguments
//! as [MessagePack](https://msgpack.org), which can be read without knowing the
//! message type.
//!
//! Every `#[handlers]` actor can be called this way. There's nothing to turn on.
//!
//! # On the wire
//!
//! It's an ordinary [`RemoteInvocation`]. Only two fields differ from a typed
//! call:
//!
//! - `message_type` is `@` and the handler's name, like `@increment`. A typed
//!   call has the message's `TYPE_ID` there, like `Counter::increment`.
//! - `payload` is MessagePack instead of bincode. An array holds the arguments in
//!   order, and a map holds them by parameter name.
//!
//! The reply is one byte and then a MessagePack value. The byte says whether the
//! value is what the handler returned or what was inside the `Err` it returned.
//!
//! A node that runs murmer 0.5.3 or older doesn't know these message types. It
//! answers with an error, and the caller gets [`CallError::UnknownHandler`].

use rmp_serde::config::BytesMode;
use rmp_serde::decode::Error;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};

use crate::actor::DispatchError;
use crate::instrument;
use crate::wire::{DispatchRequest, RemoteInvocation, ResponseRegistry, SendError, next_call_id};

/// Starts the message type of a call by name. A `TYPE_ID` is a Rust path, so it
/// can't start with this.
const BY_NAME: char = '@';

/// The first byte of a reply: the handler returned this value.
const VALUE: u8 = 0;
/// The first byte of a reply: the handler returned an `Err` with this in it.
const ERROR: u8 = 1;

// =============================================================================
// CALLING
// =============================================================================

/// A handle to an actor of any type, local or remote.
///
/// Get one from [`Receptionist::lookup_untyped`](crate::Receptionist::lookup_untyped).
///
/// # Examples
///
/// ```rust,ignore
/// let counter = system.lookup_untyped("counter/main").unwrap();
/// let reply = counter.call("increment", rmp_serde::to_vec(&(5,))?).await?;
/// let count: i64 = rmp_serde::from_slice(&reply)?;
/// ```
#[derive(Clone)]
pub struct UntypedEndpoint {
    label: String,
    actor_type: String,
    route: Route,
}

#[derive(Clone)]
pub(crate) enum Route {
    Local {
        dispatch_tx: mpsc::UnboundedSender<DispatchRequest>,
    },
    Remote {
        wire_tx: mpsc::UnboundedSender<RemoteInvocation>,
        response_registry: ResponseRegistry,
    },
}

/// Why a call through an [`UntypedEndpoint`] has no return value.
#[derive(Debug, thiserror::Error)]
pub enum CallError {
    /// The actor can't be called with this name. Either it has no such handler,
    /// or its node runs a murmer version that is too old.
    #[error("no handler named {0:?}")]
    UnknownHandler(String),
    /// The handler doesn't take these arguments, so it didn't run.
    #[error("wrong arguments: {0}")]
    WrongArguments(String),
    /// The handler ran and returned an `Err`. This is what was in it, as
    /// MessagePack.
    #[error("the handler returned an error")]
    Handler(Vec<u8>),
    #[error(transparent)]
    Send(#[from] SendError),
}

impl UntypedEndpoint {
    pub(crate) fn new(label: String, actor_type: String, route: Route) -> Self {
        Self {
            label,
            actor_type,
            route,
        }
    }

    /// The name of the actor's type, as the node that hosts it sees it.
    pub fn actor_type(&self) -> &str {
        &self.actor_type
    }

    /// Call a handler by name and return its value as MessagePack.
    ///
    /// `args` is a MessagePack array with the arguments in order, or a map with
    /// the arguments by parameter name. For a handler that takes a message struct,
    /// use the struct's fields.
    pub async fn call(&self, handler: &str, args: Vec<u8>) -> Result<Vec<u8>, CallError> {
        let reply = self.send(format!("{BY_NAME}{handler}"), args).await;
        let mut reply = reply.map_err(|e| {
            instrument::send_error(&self.actor_type, "call_by_name_failed");
            refusal(&e, handler).unwrap_or(CallError::Send(e))
        })?;

        if reply.is_empty() {
            let e = SendError::DeserializationFailed("the reply is empty".into());
            return Err(e.into());
        }
        match reply.remove(0) {
            VALUE => Ok(reply),
            ERROR => Err(CallError::Handler(reply)),
            other => {
                let e = format!("the reply starts with {other}, expected 0 or 1");
                Err(SendError::DeserializationFailed(e).into())
            }
        }
    }

    async fn send(&self, message_type: String, payload: Vec<u8>) -> Result<Vec<u8>, SendError> {
        let (respond_to, response) = oneshot::channel();
        let call_id = next_call_id();
        let invocation = RemoteInvocation {
            call_id,
            actor_label: self.label.clone(),
            message_type,
            payload,
        };
        match &self.route {
            Route::Local { dispatch_tx } => {
                instrument::send_local(&self.actor_type);
                let request = DispatchRequest {
                    invocation,
                    respond_to,
                };
                dispatch_tx
                    .send(request)
                    .map_err(|_| SendError::MailboxClosed)?;
            }
            Route::Remote {
                wire_tx,
                response_registry,
            } => {
                instrument::send_remote(&self.actor_type);
                response_registry.register(call_id, respond_to);
                wire_tx
                    .send(invocation)
                    .map_err(|_| SendError::WireClosed)?;
            }
        }
        let response = response.await.map_err(|_| SendError::ResponseDropped)?;
        response.result.map_err(SendError::RemoteError)
    }
}

/// Whether the actor turned the call down before running the handler. A
/// [`DispatchError`] crosses the wire as text, so compare it with the text.
fn refusal(error: &SendError, handler: &str) -> Option<CallError> {
    let SendError::RemoteError(error) = error else {
        return None;
    };
    let unknown = DispatchError::UnknownMessageType(format!("{BY_NAME}{handler}"));
    if *error == unknown.to_string() {
        return Some(CallError::UnknownHandler(handler.to_string()));
    }
    let undecodable = DispatchError::DeserializeFailed(String::new()).to_string();
    let why = error.strip_prefix(&undecodable)?;
    Some(CallError::WrongArguments(why.to_string()))
}

// =============================================================================
// ANSWERING — what `#[handlers]` generates calls to
// =============================================================================

/// Decode a message in the format its message type calls for.
#[doc(hidden)]
pub fn decode<M: DeserializeOwned>(message_type: &str, payload: &[u8]) -> Result<M, DispatchError> {
    let message = if message_type.starts_with(BY_NAME) {
        let mut decoder = rmp_serde::Deserializer::from_read_ref(payload).with_human_readable();
        M::deserialize(&mut decoder).map_err(|e| match e {
            Error::TypeMismatch(_) | Error::OutOfRange => {
                explain::<M>(payload).unwrap_or_else(|| e.to_string())
            }
            e => e.to_string(),
        })
    } else {
        bincode::serde::decode_from_slice(payload, bincode::config::standard())
            .map(|(message, _)| message)
            .map_err(|e| e.to_string())
    };
    message.map_err(DispatchError::DeserializeFailed)
}

/// Say which value in `payload` has the wrong type. rmp-serde only gives its
/// "marker". Decoding through a [`rmpv::Value`] is slower, but the error has the
/// value that was sent and the type it should have been.
fn explain<M: DeserializeOwned>(mut payload: &[u8]) -> Option<String> {
    let value = rmpv::decode::read_value(&mut payload).ok()?;
    let rmpv::ext::Error::Syntax(error) = rmpv::ext::from_value::<M>(value).err()?;
    Some(error)
}

/// What a handler returned, ready to encode in the format of its request.
///
/// A caller by name has to be able to tell an `Err` from a value, and once it's
/// encoded an `Err` looks like any other enum. So `Result` gets its own `encode`.
/// Calling `(&Returned(&value)).encode(..)` with both traits in scope picks
/// [`EncodeResult`] for a `Result`, because method lookup tries it first, and
/// [`EncodeValue`] for everything else.
#[doc(hidden)]
pub struct Returned<'a, R>(pub &'a R);

#[doc(hidden)]
pub trait EncodeResult {
    fn encode(&self, message_type: &str) -> Result<Vec<u8>, DispatchError>;
}

#[doc(hidden)]
pub trait EncodeValue {
    fn encode(&self, message_type: &str) -> Result<Vec<u8>, DispatchError>;
}

impl<T: Serialize, E: Serialize> EncodeResult for Returned<'_, Result<T, E>> {
    fn encode(&self, message_type: &str) -> Result<Vec<u8>, DispatchError> {
        if !message_type.starts_with(BY_NAME) {
            return to_bincode(self.0);
        }
        match self.0 {
            Ok(value) => to_msgpack(VALUE, value),
            Err(error) => to_msgpack(ERROR, error),
        }
    }
}

impl<R: Serialize> EncodeValue for &Returned<'_, R> {
    fn encode(&self, message_type: &str) -> Result<Vec<u8>, DispatchError> {
        if !message_type.starts_with(BY_NAME) {
            return to_bincode(self.0);
        }
        to_msgpack(VALUE, self.0)
    }
}

fn to_bincode<T: Serialize>(value: &T) -> Result<Vec<u8>, DispatchError> {
    bincode::serde::encode_to_vec(value, bincode::config::standard())
        .map_err(|e| DispatchError::SerializeFailed(e.to_string()))
}

fn to_msgpack<T: Serialize>(tag: u8, value: &T) -> Result<Vec<u8>, DispatchError> {
    let mut reply = vec![tag];
    let mut serializer = rmp_serde::Serializer::new(&mut reply)
        .with_struct_map()
        // Text for IP addresses, UUIDs and the like, instead of raw bytes.
        .with_human_readable()
        // serde treats a `Vec<u8>` as a list of numbers. Send it as bytes.
        .with_bytes(BytesMode::ForceIterables);
    value
        .serialize(&mut serializer)
        .map_err(|e| DispatchError::SerializeFailed(e.to_string()))?;
    Ok(reply)
}
