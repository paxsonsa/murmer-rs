//! Node receiver — routes incoming remote invocations to local actors.
//!
//! [`run_node_receiver`] bridges the network layer to the receptionist.
//! It reads [`RemoteInvocation`] messages from a
//! channel, looks up the target actor's dispatch channel via the receptionist,
//! and forwards the request. Responses are sent back through the response channel.
//!
//! In the real cluster implementation, this role is handled by the inbound
//! stream handlers in the cluster event loop (`cluster::mod`'s
//! `handle_incoming_stream` / `handle_actor_stream_after_init`), which operate
//! over the [`Net`](crate::cluster::net::Net) seam. This function is primarily
//! used for testing and simulated multi-node scenarios.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_util::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{mpsc, oneshot};

use crate::receptionist::{Receptionist, RemoteCaller};
use crate::wire::{DispatchRequest, RemoteInvocation, RemoteResponse, RespondTo, StreamResponse};

/// The calls from one stream that still need a response.
///
/// It gives an actor one call at a time. Otherwise a node that makes a lot of calls
/// would fill the actor's queue, and calls from other nodes would have to wait for
/// all of them. If a handler takes over the reply to send it later, the next call
/// can go ahead, because the reply might depend on it.
#[derive(Default)]
pub(crate) struct OpenCalls {
    current: Option<(u64, oneshot::Receiver<StreamResponse>)>,
    later: FuturesUnordered<LateResponse>,
}

impl OpenCalls {
    pub(crate) fn is_empty(&self) -> bool {
        self.current.is_none() && self.later.is_empty()
    }

    /// Whether the actor can have the next call.
    pub(crate) fn is_ready(&self) -> bool {
        self.current.is_none()
    }

    /// Give a call to the actor. If the actor is gone, the call gets a response
    /// that says so.
    pub(crate) fn start(
        &mut self,
        dispatch_tx: &mpsc::UnboundedSender<DispatchRequest>,
        invocation: RemoteInvocation,
    ) {
        let call_id = invocation.call_id;
        let (respond_to, response) = oneshot::channel();
        // If this fails, it drops `respond_to`.
        let _ = dispatch_tx.send(DispatchRequest {
            invocation,
            respond_to: RespondTo::Stream(respond_to),
        });
        self.current = Some((call_id, response));
    }

    /// The next response. `None` if there isn't one yet, but the actor can have
    /// another call. Waits forever if there are no calls.
    pub(crate) async fn next(&mut self) -> Option<RemoteResponse> {
        let Some((call_id, response)) = &mut self.current else {
            return match self.later.next().await {
                None => std::future::pending().await,
                response => response,
            };
        };
        let call_id = *call_id;
        tokio::select! {
            biased;
            response = response => {
                self.current = None;
                match response {
                    Ok(StreamResponse::Now(response)) => Some(response),
                    Ok(StreamResponse::Later(response)) => {
                        self.later.push(LateResponse { call_id, response });
                        None
                    }
                    Err(_) => Some(RemoteResponse::dropped(call_id)),
                }
            }
            Some(response) = self.later.next() => Some(response),
        }
    }
}

/// Resolves to an error if the handler lets go of the reply without sending one.
struct LateResponse {
    call_id: u64,
    response: oneshot::Receiver<RemoteResponse>,
}

impl Future for LateResponse {
    type Output = RemoteResponse;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<RemoteResponse> {
        let call_id = self.call_id;
        Pin::new(&mut self.response)
            .poll(cx)
            .map(|response| response.unwrap_or(RemoteResponse::dropped(call_id)))
    }
}

/// Simulates the receiving side of a node. Routes incoming RemoteInvocations
/// to the correct actor via the receptionist's dispatch channel.
pub async fn run_node_receiver(
    receptionist: Arc<Receptionist>,
    mut wire_rx: mpsc::UnboundedReceiver<RemoteInvocation>,
    response_tx: mpsc::UnboundedSender<RemoteResponse>,
) {
    let mut calls = OpenCalls::default();
    let mut open = true;

    while open || !calls.is_empty() {
        let invocation = tokio::select! {
            biased;
            response = calls.next() => {
                if let Some(response) = response {
                    let _ = response_tx.send(response);
                }
                continue;
            }
            invocation = wire_rx.recv(), if open && calls.is_ready() => invocation,
        };
        let Some(invocation) = invocation else {
            open = false;
            continue;
        };

        match receptionist.dispatch_sender_for(&invocation.actor_label, RemoteCaller::Member) {
            Some(tx) => calls.start(&tx, invocation),
            None => {
                let response = RemoteResponse {
                    call_id: invocation.call_id,
                    result: Err(format!("actor not found: {}", invocation.actor_label)),
                };
                let _ = response_tx.send(response);
            }
        }
    }
}
