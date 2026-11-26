//! Python bindings for murmer.
//!
//! The native module is intentionally thin. It exposes two classes, `System`
//! and `Endpoint`, that move opaque byte payloads around. Everything a Python
//! user sees (the `@handler` decorator, codecs, the endpoint proxy, error
//! types) lives in the pure-Python `murmer` package layered on top.
//!
//! # How a Python actor maps onto murmer
//!
//! murmer keys actors by Rust type, so every Python actor is hosted by the
//! same Rust actor type, [`PyActor`]. It has exactly one message:
//!
//! ```text
//! Call { method: String, payload: Vec<u8> } -> Result<Vec<u8>, String>
//! ```
//!
//! `method` names a `@handler` method on the Python object and `payload` is
//! the codec-encoded `(args, kwargs)`. Because that message goes through the
//! ordinary `#[handlers]` machinery, Python actors get local dispatch, remote
//! dispatch over QUIC, registry replication, and visibility for free.
//!
//! # Threads
//!
//! - Sync Python handlers run on tokio's blocking pool, so a slow handler never
//!   stalls the workers that drive SWIM and QUIC.
//! - `async def` handlers are scheduled onto the asyncio loop the `System` was
//!   created on, which lets a handler `await` other actors.
//!
//! Either way the supervisor awaits the result before taking the next message,
//! so an actor still processes one message at a time.

use std::future::Future;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;

use murmer::cluster::config::{ClusterConfig, Discovery};
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::prelude::*;
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3_async_runtimes::TaskLocals;
use pyo3_async_runtimes::tokio::{future_into_py, get_runtime};

create_exception!(
    murmer,
    MurmerError,
    PyException,
    "Base class for murmer errors."
);
create_exception!(
    murmer,
    ActorUnavailable,
    MurmerError,
    "The target actor is stopped or its node is unreachable."
);

// =============================================================================
// PyActor — the one Rust actor type that hosts every Python actor
// =============================================================================

/// Hosts a Python object as a murmer actor.
#[derive(Debug)]
pub struct PyActor;

pub struct PyActorState {
    /// The Python-side host object. It must expose
    /// `_murmer_dispatch(method: str, payload: bytes)` returning either `bytes`
    /// (sync handler) or an awaitable resolving to `bytes` (async handler).
    host: Arc<Py<PyAny>>,
    /// The asyncio loop (and contextvars context) async handlers run on.
    locals: TaskLocals,
}

impl Actor for PyActor {
    type State = PyActorState;
}

#[handlers]
impl PyActor {
    #[handler]
    async fn call(
        &mut self,
        _ctx: &ActorContext<Self>,
        state: &mut PyActorState,
        method: String,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, String> {
        invoke(state.host.clone(), state.locals.clone(), method, payload).await
    }
}

type PyFuture = Pin<Box<dyn Future<Output = PyResult<Py<PyAny>>> + Send>>;

/// What calling into Python produced.
enum Step {
    /// A sync handler ran to completion.
    Done(Vec<u8>),
    /// An async handler returned a coroutine, now scheduled on the asyncio loop.
    Pending(PyFuture),
}

async fn invoke(
    host: Arc<Py<PyAny>>,
    locals: TaskLocals,
    method: String,
    payload: Vec<u8>,
) -> Result<Vec<u8>, String> {
    let step = tokio::task::spawn_blocking(move || {
        Python::attach(|py| -> PyResult<Step> {
            let out = host
                .bind(py)
                .call_method1("_murmer_dispatch", (method, PyBytes::new(py, &payload)))?;
            if out.is_instance_of::<PyBytes>() {
                Ok(Step::Done(out.cast::<PyBytes>()?.as_bytes().to_vec()))
            } else {
                let fut = pyo3_async_runtimes::into_future_with_locals(&locals, out)?;
                Ok(Step::Pending(Box::pin(fut)))
            }
        })
    })
    .await
    .map_err(|e| format!("python handler task failed: {e}"))?
    .map_err(|e| format!("python dispatch failed: {e}"))?;

    match step {
        Step::Done(bytes) => Ok(bytes),
        Step::Pending(fut) => {
            let out = fut
                .await
                .map_err(|e| format!("python async handler failed: {e}"))?;
            Python::attach(|py| {
                out.bind(py)
                    .cast::<PyBytes>()
                    .map(|b| b.as_bytes().to_vec())
                    .map_err(|e| format!("python handler must resolve to bytes: {e}"))
            })
        }
    }
}

// =============================================================================
// System
// =============================================================================

/// A murmer actor system. Create with `System.local()` or
/// `await System.clustered(...)` from inside a running asyncio loop.
#[pyclass(name = "System", module = "murmer._murmer", frozen)]
pub struct PySystem {
    system: Arc<System>,
    locals: TaskLocals,
}

fn running_locals(py: Python<'_>) -> PyResult<TaskLocals> {
    TaskLocals::with_running_loop(py)?.copy_context(py)
}

fn resolve_addr(s: &str) -> PyResult<SocketAddr> {
    s.to_socket_addrs()
        .ok()
        .and_then(|mut addrs| addrs.next())
        .ok_or_else(|| PyValueError::new_err(format!("invalid address {s:?}, expected host:port")))
}

/// Parse a `<endpoint_id>@<host:port>` seed, the same format the Rust examples use.
fn parse_seed(s: &str) -> PyResult<iroh::EndpointAddr> {
    let (id, addr) = s.split_once('@').ok_or_else(|| {
        PyValueError::new_err(format!(
            "invalid seed {s:?}, expected <endpoint_id>@<host:port>"
        ))
    })?;
    let id: iroh::EndpointId = id
        .parse()
        .map_err(|e| PyValueError::new_err(format!("invalid endpoint id in seed {s:?}: {e}")))?;
    Ok(iroh::EndpointAddr::from_parts(
        id,
        [iroh::TransportAddr::Ip(resolve_addr(addr)?)],
    ))
}

/// The cluster needs to know how to build a remote endpoint for `PyActor` when
/// another node's registration replicates here. `#[handlers]` already emits a
/// linkme entry for that, but registering explicitly keeps the binding from
/// depending on link-time collection working inside a Python extension module.
fn type_registry() -> TypeRegistry {
    let mut registry = TypeRegistry::from_auto();
    registry.register(
        std::any::type_name::<PyActor>(),
        Box::new(
            |receptionist, label, wire_tx, response_registry, node_id, visibility| {
                receptionist.register_remote_from_node::<PyActor>(
                    label,
                    wire_tx,
                    response_registry,
                    node_id,
                    visibility,
                );
            },
        ),
    );
    registry
}

#[pymethods]
impl PySystem {
    /// An in-process system with no networking.
    #[staticmethod]
    fn local(py: Python<'_>) -> PyResult<Self> {
        let locals = running_locals(py)?;
        let _rt = get_runtime().enter();
        Ok(Self {
            system: Arc::new(System::local()),
            locals,
        })
    }

    /// Start a clustered node. Returns an awaitable resolving to a `System`.
    #[staticmethod]
    #[pyo3(signature = (*, listen, cookie, name=None, seeds=Vec::new(), key_path=None,
                        ephemeral_key=false, allowlist=None, advertise=None, mdns=None))]
    #[allow(clippy::too_many_arguments)]
    fn clustered<'py>(
        py: Python<'py>,
        listen: &str,
        cookie: String,
        name: Option<String>,
        seeds: Vec<String>,
        key_path: Option<String>,
        ephemeral_key: bool,
        allowlist: Option<String>,
        advertise: Option<String>,
        mdns: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let locals = running_locals(py)?;

        let mut builder = ClusterConfig::builder()
            .listen(resolve_addr(listen)?)
            .cookie(cookie);
        if let Some(name) = name {
            builder = builder.name(name);
        }
        if let Some(addr) = advertise {
            builder = builder.advertise(resolve_addr(&addr)?);
        }
        if ephemeral_key {
            if key_path.is_some() {
                return Err(PyValueError::new_err(
                    "pass either key_path or ephemeral_key, not both",
                ));
            }
            builder = builder.secret_key(iroh::SecretKey::generate());
        } else if let Some(path) = key_path {
            builder = builder.key_path(path);
        }
        if let Some(path) = allowlist {
            builder = builder.allowlist(path);
        }
        // Order matters: `seed_nodes` upgrades an existing Mdns setting to Both.
        if let Some(service_name) = mdns {
            builder = builder.discovery(Discovery::Mdns { service_name });
        }
        if !seeds.is_empty() {
            let seeds = seeds
                .iter()
                .map(|s| parse_seed(s))
                .collect::<PyResult<Vec<_>>>()?;
            builder = builder.seed_nodes(seeds);
        }
        let config = builder.build().map_err(MurmerError::new_err)?;

        future_into_py(py, async move {
            let system = System::clustered(config, type_registry(), SpawnRegistry::new())
                .await
                .map_err(|e| MurmerError::new_err(e.to_string()))?;
            Ok(PySystem {
                system: Arc::new(system),
                locals,
            })
        })
    }

    /// Start `host` as an actor under `label`.
    #[pyo3(signature = (label, host, visibility="internal"))]
    fn start(&self, label: &str, host: Py<PyAny>, visibility: &str) -> PyResult<PyEndpoint> {
        if self.system.receptionist().has_entry(label) {
            return Err(MurmerError::new_err(format!(
                "label {label:?} is already registered"
            )));
        }
        let state = PyActorState {
            host: Arc::new(host),
            locals: self.locals.clone(),
        };
        let _rt = get_runtime().enter();
        let ep = match visibility {
            "internal" => self.system.start(label, PyActor, state),
            "public" => self.system.start_public(label, PyActor, state),
            "private" => self.system.start_private(label, PyActor, state),
            other => {
                return Err(PyValueError::new_err(format!(
                    "invalid visibility {other:?}, expected internal, public, or private"
                )));
            }
        };
        Ok(PyEndpoint { ep })
    }

    /// Look up an actor by label, local or remote. `None` if not known here.
    fn lookup(&self, label: &str) -> Option<PyEndpoint> {
        self.system
            .lookup::<PyActor>(label)
            .map(|ep| PyEndpoint { ep })
    }

    /// Stop a local actor by label.
    fn stop(&self, label: &str) {
        self.system.stop(label);
    }

    /// Leave the cluster gracefully. Returns an awaitable.
    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let system = self.system.clone();
        future_into_py(py, async move {
            system.shutdown().await;
            Ok(())
        })
    }

    #[getter]
    fn is_clustered(&self) -> bool {
        self.system.is_clustered()
    }

    /// This node's id in the registry (`"local"` for a local system).
    #[getter]
    fn node_id(&self) -> String {
        self.system.receptionist().node_id().to_string()
    }

    /// The bound `host:port`, or `None` for a local system.
    #[getter]
    fn local_addr(&self) -> Option<String> {
        self.system.local_addr().map(|a| a.to_string())
    }

    /// This node's public endpoint id, or `None` for a local system.
    #[getter]
    fn endpoint_id(&self) -> Option<String> {
        self.system.endpoint_id().map(|id| id.to_string())
    }

    /// `<endpoint_id>@<host:port>`, ready to pass as a seed to another node.
    #[getter]
    fn seed_addr(&self) -> Option<String> {
        let id = self.system.endpoint_id()?;
        let addr = self.system.local_addr()?;
        Some(format!("{id}@{addr}"))
    }
}

// =============================================================================
// Endpoint
// =============================================================================

/// A handle to a Python actor, local or remote.
#[pyclass(name = "Endpoint", module = "murmer._murmer", frozen)]
pub struct PyEndpoint {
    ep: Endpoint<PyActor>,
}

#[pymethods]
impl PyEndpoint {
    /// Send `payload` to handler `method`. Returns an awaitable resolving to
    /// the handler's reply bytes.
    fn call<'py>(
        &self,
        py: Python<'py>,
        method: String,
        payload: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        let ep = self.ep.clone();
        let payload = payload.to_vec();
        future_into_py(py, async move {
            match ep.call(method, payload).await {
                Ok(Ok(bytes)) => Ok(Python::attach(|py| PyBytes::new(py, &bytes).unbind())),
                Ok(Err(msg)) => Err(MurmerError::new_err(msg)),
                Err(
                    e @ (SendError::MailboxClosed
                    | SendError::ResponseDropped
                    | SendError::WireClosed),
                ) => Err(ActorUnavailable::new_err(e.to_string())),
                Err(e) => Err(MurmerError::new_err(e.to_string())),
            }
        })
    }
}

/// Print murmer's Rust-side logs to stderr.
///
/// `filter` uses `tracing` directive syntax: a level such as `"info"`, or
/// per-module levels such as `"warn,murmer::cluster=debug"`. Call it once,
/// before creating a `System`. Without it the Rust side is silent.
#[pyfunction]
#[pyo3(signature = (filter="info"))]
fn init_logging(filter: &str) -> PyResult<()> {
    let filter = tracing_subscriber::EnvFilter::try_new(filter)
        .map_err(|e| PyValueError::new_err(format!("invalid log filter {filter:?}: {e}")))?;
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(|e| MurmerError::new_err(format!("logging is already initialized: {e}")))
}

#[pymodule]
fn _murmer(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(init_logging, m)?)?;
    m.add_class::<PySystem>()?;
    m.add_class::<PyEndpoint>()?;
    m.add("MurmerError", m.py().get_type::<MurmerError>())?;
    m.add("ActorUnavailable", m.py().get_type::<ActorUnavailable>())?;
    Ok(())
}
