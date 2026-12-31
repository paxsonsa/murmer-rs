//! Remote actor streams — multiplexed byte streams for actor messaging.
//!
//! Each remote actor gets a dedicated stream over the [`Net`] seam. This module
//! provides the outbound side: [`run_actor_stream_writer`] serializes messages,
//! writes them to a stream, and reads responses back. The inbound side
//! (`handle_incoming_stream` / `handle_actor_stream_after_init`) lives in the
//! cluster event loop (`super`).

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};

use crate::instrument;
use crate::runtime::Runtime;
use crate::{RemoteInvocation, RemoteResponse, ResponseRegistry, SendError};

use super::error::ClusterError;
use super::framing::{self, FrameCodec, StreamInit};
use super::net::{Net, RecvHalf};

// =============================================================================
// OUTBOUND — sends RemoteInvocations over a QUIC stream to a remote actor
// =============================================================================

/// Bridges a local `Endpoint::Remote`'s wire channel to a QUIC stream.
///
/// 1. Waits for the first RemoteInvocation from `invocation_rx`
/// 2. Opens a bidirectional QUIC stream to the remote node
/// 3. Sends `StreamInit { actor_label }` as the first frame
/// 4. Serializes the invocations and writes them to the stream
/// 5. Reads RemoteResponses from the stream, routes to ResponseRegistry
///
/// A node only allows a number of streams at once, so actors that nobody calls
/// must not take one.
///
/// **Fail-fast:** If any I/O operation fails, or the remote node closes the
/// stream, the task exits, failing all pending responses so callers see the
/// error right away instead of hanging. Closing `invocation_rx` causes future
/// `wire_tx.send()` calls to return an error, which propagates back to
/// the `Endpoint` as a `SendError`.
pub async fn run_actor_stream_writer(
    net: Arc<dyn Net>,
    runtime: Arc<dyn Runtime>,
    remote_node_id: String,
    actor_label: String,
    mut invocation_rx: mpsc::UnboundedReceiver<RemoteInvocation>,
    response_registry: ResponseRegistry,
) {
    let why_closed = write_invocations(
        net,
        runtime,
        &remote_node_id,
        &actor_label,
        &mut invocation_rx,
        &response_registry,
    )
    .await;

    // A caller registers its call and then queues it. Once the queue is closed
    // and empty, the registry has every call that will never get a response.
    invocation_rx.close();
    while invocation_rx.recv().await.is_some() {}
    response_registry.fail_all(&why_closed);
    tracing::debug!("Actor stream writer for {actor_label} on {remote_node_id} closed");
}

/// Write to the stream until it can't be used any more, and return why.
async fn write_invocations(
    net: Arc<dyn Net>,
    runtime: Arc<dyn Runtime>,
    remote_node_id: &str,
    actor_label: &str,
    invocation_rx: &mut mpsc::UnboundedReceiver<RemoteInvocation>,
    response_registry: &ResponseRegistry,
) -> String {
    let closed = format!("actor stream to {remote_node_id} for {actor_label} closed");
    let Some(mut call) = invocation_rx.recv().await else {
        return closed;
    };

    // Open a stream to the remote node
    let (mut send, recv) = loop {
        let why = match net.open_actor_stream(remote_node_id).await {
            Ok(streams) => break streams,
            Err(e) => e,
        };
        tracing::error!("Failed to open actor stream to {remote_node_id} for {actor_label}: {why}");

        let ClusterError::Timeout(_) = why else {
            // The remote node is gone, and no call got to it.
            return SendError::ResponseDropped.to_string();
        };

        // The remote node is out of streams. A later call may get one, so only
        // fail the calls that are here now.
        let mut waiting = Some(call);
        while let Some(call) = waiting {
            response_registry.complete(RemoteResponse {
                call_id: call.call_id,
                result: Err(why.to_string()),
            });
            instrument::dead_letters(1);
            waiting = invocation_rx.try_recv().ok();
        }
        match invocation_rx.recv().await {
            Some(next) => call = next,
            None => return closed,
        }
    };
    instrument::stream_opened();

    // Send StreamInit
    let init = StreamInit {
        actor_label: actor_label.to_string(),
    };
    let frame = match framing::encode_message(&init) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!("Failed to encode StreamInit: {e}");
            return format!("StreamInit encode failed: {e}");
        }
    };
    if let Err(e) = send.write_all(&frame).await {
        tracing::error!("Failed to send StreamInit for {actor_label}: {e}");
        return format!("StreamInit send failed: {e}");
    }

    // Spawn the response reader on the runtime seam (TokioRuntime in prod, the
    // deterministic SimRuntime under simulation) so the remote path runs under
    // either — `tokio::spawn` here would panic with no Tokio reactor in sim.
    let registry_clone = response_registry.clone();
    let label_clone = actor_label.to_string();
    let (reader_running, mut reader_ended) = oneshot::channel::<()>();
    let reader_handle = runtime.spawn(Box::pin(async move {
        read_responses(recv, registry_clone, label_clone).await;
        drop(reader_running);
    }));

    // Write invocations to the stream using the lean wire format.
    // The payload bytes are written directly — no double-serialization.
    let mut next = Some(call);
    while let Some(invocation) = next {
        let frame = framing::encode_invocation_frame(
            invocation.call_id,
            &invocation.message_type,
            &invocation.payload,
        );
        instrument::network_bytes_sent(frame.len() as u64);
        if let Err(e) = send.write_all(&frame).await {
            tracing::error!("Actor stream write failed for {actor_label}: {e} — closing stream");
            break;
        }
        next = tokio::select! {
            biased;
            // The remote node closed the stream. It won't answer anything we
            // write now, and the write itself may still succeed.
            _ = &mut reader_ended => break,
            invocation = invocation_rx.recv() => invocation,
        };
    }

    // Clean up: finish the send side and abort the response reader.
    let _ = send.finish();
    reader_handle.abort();
    instrument::stream_closed();
    closed
}

/// Read RemoteResponses from the QUIC stream and route them via ResponseRegistry.
///
/// When the stream closes or errors, any remaining pending responses are
/// failed so callers don't hang.
async fn read_responses(
    mut recv: Box<dyn RecvHalf>,
    response_registry: ResponseRegistry,
    actor_label: String,
) {
    let mut codec = FrameCodec::new();

    let close_reason = match super::net::pump_frames(
        recv.as_mut(),
        &mut codec,
        |n| instrument::network_bytes_received(n as u64),
        |frame| {
            match framing::decode_response_frame(&frame) {
                Ok(decoded) => response_registry.complete(RemoteResponse {
                    call_id: decoded.call_id,
                    result: decoded.result.map(|bytes| bytes.to_vec()),
                }),
                Err(e) => tracing::warn!("Failed to decode response for {actor_label}: {e}"),
            }
            std::ops::ControlFlow::Continue(())
        },
    )
    .await
    {
        Ok(()) => {
            tracing::debug!("Response stream for {actor_label} closed");
            "response stream closed by peer".to_string()
        }
        Err(e) => {
            tracing::error!("Response stream read error for {actor_label}: {e}");
            format!("response stream error: {e}")
        }
    };

    // Fail any pending responses that haven't been completed yet
    response_registry.fail_all(&close_reason);
}
