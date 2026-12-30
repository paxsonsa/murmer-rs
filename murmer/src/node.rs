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

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use crate::receptionist::{Receptionist, RemoteCaller};
use crate::wire::{DispatchRequest, RemoteInvocation, RemoteResponse};

/// Simulates the receiving side of a node. Routes incoming RemoteInvocations
/// to the correct actor via the receptionist's dispatch channel.
pub async fn run_node_receiver(
    receptionist: Arc<Receptionist>,
    mut wire_rx: mpsc::UnboundedReceiver<RemoteInvocation>,
    response_tx: mpsc::UnboundedSender<RemoteResponse>,
) {
    while let Some(invocation) = wire_rx.recv().await {
        let dispatch_tx =
            receptionist.dispatch_sender_for(&invocation.actor_label, RemoteCaller::Member);

        match dispatch_tx {
            Some(tx) => {
                let (resp_tx, resp_rx) = oneshot::channel();
                let call_id = invocation.call_id;
                let request = DispatchRequest {
                    invocation,
                    respond_to: resp_tx,
                };
                // If this fails, so does `resp_rx`.
                let _ = tx.send(request);
                let response = resp_rx.await;
                let _ = response_tx.send(response.unwrap_or(RemoteResponse::dropped(call_id)));
            }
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
