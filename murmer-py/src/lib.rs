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
//! the codec-encoded `(args, kwargs)`. It's an ordinary murmer message, so Python
//! actors get local dispatch, remote dispatch over QUIC, registry replication, and
//! visibility for free.
//!
//! # Calls between Rust and Python
//!
//! A Rust actor is any other type. This module doesn't have those types, so it
//! calls their handlers by name (see `murmer::untyped`). A Rust program doesn't have
//! [`PyActor`], so it calls Python handlers the same way.
//!
//! Those calls carry MessagePack in both directions, whatever codec the Python
//! nodes use. `msgpack.rs` converts it to and from Python values.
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
//!
//! The tokio threads keep running while Python exits, so they only enter Python
//! through [`with_python`], which stops letting them in at that point.

mod msgpack;

use std::future::Future;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{Arc, LazyLock, PoisonError, RwLock};
use std::time::Duration;

use murmer::client::{ClientOptions, MurmerClient};
use murmer::cluster::config::{ClusterConfig, Discovery, TransportTuning};
use murmer::cluster::error::ClusterError;
use murmer::cluster::identity_key;
use murmer::cluster::sync::{SpawnRegistry, TypeRegistry};
use murmer::prelude::*;
use murmer::untyped::{self, EncodeResult};
use murmer::{CallError, Group, UntypedEndpoint};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3::{IntoPyObjectExt, intern};
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::{AbortHandle, JoinSet};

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
create_exception!(
    murmer,
    UnknownHandler,
    MurmerError,
    "The actor has no handler with that name."
);

// =============================================================================
// Between tokio and Python
// =============================================================================

/// Runs every murmer system in this process.
static RUNTIME: LazyLock<Runtime> =
    LazyLock::new(|| Runtime::new().expect("failed to start the tokio runtime"));

/// True until Python starts to exit. A thread holds a read lock for as long as
/// it is inside Python.
static PYTHON_IS_UP: RwLock<bool> = RwLock::new(true);

/// Run `f` inside Python, on a thread that is allowed to block.
///
/// This is the only way tokio code may enter Python. The tokio threads outlive
/// the interpreter, and entering Python while it shuts down crashes the process.
/// Once Python starts to exit this never resolves, because returning an error
/// would only send the caller back into Python to report it.
async fn with_python<R: Send + 'static>(f: impl FnOnce(Python<'_>) -> R + Send + 'static) -> R {
    let ran = tokio::task::spawn_blocking(move || {
        let is_up = PYTHON_IS_UP.read().unwrap_or_else(PoisonError::into_inner);
        is_up.then(|| Python::attach(f))
    });
    match ran.await {
        Ok(Some(out)) => out,
        Ok(None) => std::future::pending().await,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

/// Runs from `atexit`, while Python still works. Waits for the threads that are
/// inside Python to leave, and keeps any more from entering.
#[pyfunction]
fn close_python(py: Python<'_>) {
    py.detach(|| *PYTHON_IS_UP.write().unwrap_or_else(PoisonError::into_inner) = false);
}

/// The asyncio loop a system was created on, and the contextvars it had then.
/// Async handlers run there.
#[derive(Clone)]
struct EventLoop {
    event_loop: Arc<Py<PyAny>>,
    context: Arc<Py<PyAny>>,
}

impl EventLoop {
    /// Fails with `RuntimeError` when no loop is running.
    fn running(py: Python<'_>) -> PyResult<Self> {
        let event_loop = running_loop(py)?.unbind();
        let context = py.import("contextvars")?.call_method0("copy_context")?;
        Ok(Self {
            event_loop: Arc::new(event_loop),
            context: Arc::new(context.unbind()),
        })
    }

    /// Schedule `coroutine` from any thread. Its result goes to `reply`.
    fn spawn(&self, coroutine: Bound<'_, PyAny>, reply: Reply) -> PyResult<()> {
        let py = coroutine.py();
        let schedule = py.import("asyncio")?.getattr("run_coroutine_threadsafe")?;
        // A context can only be entered once at a time, so each call gets a copy.
        self.context
            .bind(py)
            .call_method0("copy")?
            .call_method1("run", (schedule, coroutine, self.event_loop.bind(py)))?
            .call_method1("add_done_callback", (reply,))?;
        Ok(())
    }
}

fn running_loop(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
    py.import("asyncio")?.call_method0("get_running_loop")
}

type ReplyBytes = Result<Vec<u8>, String>;

/// Passes an async handler's result back to the actor that is waiting for it.
#[pyclass]
struct Reply(Option<oneshot::Sender<ReplyBytes>>);

#[pymethods]
impl Reply {
    fn __call__(&mut self, done: &Bound<'_, PyAny>) {
        let result = done
            .call_method0("result")
            .and_then(|out| Ok(out.cast::<PyBytes>()?.as_bytes().to_vec()))
            .map_err(|e| format!("python async handler failed: {e}"));
        if let Some(reply) = self.0.take() {
            // The actor may have stopped waiting. That's fine.
            let _ = reply.send(result);
        }
    }
}

/// Run `fut` on tokio and return an asyncio future for its result. Cancelling
/// the asyncio future drops `fut`.
fn into_awaitable<'py, T>(
    py: Python<'py>,
    fut: impl Future<Output = PyResult<T>> + Send + 'static,
) -> PyResult<Bound<'py, PyAny>>
where
    T: for<'a> IntoPyObject<'a> + Send + 'static,
{
    let event_loop = running_loop(py)?;
    let awaitable = event_loop.call_method0("create_future")?;
    let (event_loop, waiting) = (event_loop.unbind(), awaitable.clone().unbind());

    let task = RUNTIME.spawn(async move {
        // In a set, so that a panic comes back as an error and dropping this
        // task drops `fut` too.
        let mut running = JoinSet::new();
        running.spawn(fut);
        let result = match running.join_next().await {
            Some(Ok(result)) => result,
            _ => Err(MurmerError::new_err("murmer panicked during the call")),
        };
        with_python(move |py| {
            let (method, value) = match result.and_then(|value| value.into_py_any(py)) {
                Ok(value) => (intern!(py, "set_result"), value),
                Err(e) => (intern!(py, "set_exception"), e.into_value(py).into_any()),
            };
            // This only fails if the loop has closed, and then nobody is waiting.
            let _ = wrap_pyfunction!(resolve, py).and_then(|resolve| {
                event_loop.bind(py).call_method1(
                    intern!(py, "call_soon_threadsafe"),
                    (resolve, waiting, method, value),
                )
            });
        })
        .await;
    });
    awaitable.call_method1("add_done_callback", (AbortTask(task.abort_handle()),))?;
    Ok(awaitable)
}

/// Runs on the loop's own thread, where nothing can cancel `waiting` between the
/// check and the call.
#[pyfunction]
fn resolve(waiting: &Bound<'_, PyAny>, method: &str, value: Bound<'_, PyAny>) -> PyResult<()> {
    if !waiting.call_method0("done")?.is_truthy()? {
        waiting.call_method1(method, (value,))?;
    }
    Ok(())
}

/// Does nothing if the task already finished.
#[pyclass(frozen)]
struct AbortTask(AbortHandle);

#[pymethods]
impl AbortTask {
    fn __call__(&self, _done: &Bound<'_, PyAny>) {
        self.0.abort();
    }
}

// =============================================================================
// PyActor — the one Rust actor type that hosts every Python actor
// =============================================================================

/// Hosts a Python object as a murmer actor.
#[derive(Debug)]
pub struct PyActor;

pub struct PyActorState {
    /// The Python-side host object. It must expose
    /// `_murmer_dispatch(method: str, payload: bytes)` returning either `bytes`
    /// (sync handler) or an awaitable resolving to `bytes` (async handler),
    /// `_murmer_terminated(label: str)` returning the same but with no bytes in it,
    /// and `_murmer_stopped()`.
    host: Arc<Py<PyAny>>,
    event_loop: EventLoop,
    /// Set once this actor watches another one.
    me: Option<Endpoint<PyActor>>,
}

/// The supervisor drops the state once the actor has handled its last message,
/// however it was stopped.
impl Drop for PyActorState {
    fn drop(&mut self) {
        let host = self.host.clone();
        RUNTIME.spawn(with_python(move |py| {
            let host = host.bind(py);
            if let Err(e) = host.call_method0("_murmer_stopped") {
                e.write_unraisable(py, Some(host));
            }
        }));
    }
}

impl Actor for PyActor {
    type State = PyActorState;

    /// This can't wait for Python, so it puts the news in the mailbox. That way it
    /// also gets its turn like any other message.
    fn on_actor_terminated(&mut self, state: &mut PyActorState, terminated: &ActorTerminated) {
        let (me, label) = (state.me.clone(), terminated.label.clone());
        if let Some(me) = me {
            RUNTIME.spawn(async move { me.send_async(Terminated { label }).await });
        }
    }
}

/// A call from another Python actor or program.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = ReplyBytes, remote = "PyActor::call")]
struct Call {
    method: String,
    payload: Vec<u8>,
}

impl AsyncHandler<Call> for PyActor {
    async fn handle(
        &mut self,
        _ctx: &ActorContext<Self>,
        state: &mut PyActorState,
        call: Call,
    ) -> ReplyBytes {
        invoke(state, call).await
    }
}

// The next two have to be `RemoteMessage`s to go through an `Endpoint`, but
// `dispatch_remote` doesn't take them, so no other node can send them.

/// `ctx.watch(label)` in Python.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "PyActor::watch")]
struct Watch {
    label: String,
}

impl AsyncHandler<Watch> for PyActor {
    async fn handle(
        &mut self,
        ctx: &ActorContext<Self>,
        state: &mut PyActorState,
        Watch { label }: Watch,
    ) {
        state.me.get_or_insert_with(|| ctx.endpoint());
        ctx.watch(&label);
    }
}

/// An actor that this one watches has stopped.
#[derive(Debug, Clone, Serialize, Deserialize, Message)]
#[message(result = (), remote = "PyActor::terminated")]
struct Terminated {
    label: String,
}

impl AsyncHandler<Terminated> for PyActor {
    async fn handle(
        &mut self,
        ctx: &ActorContext<Self>,
        state: &mut PyActorState,
        Terminated { label }: Terminated,
    ) {
        let told = run_host(state, move |host| {
            host.call_method1("_murmer_terminated", (label,))
        });
        if let Err(e) = told.await {
            tracing::warn!("{:?} couldn't handle a termination: {e}", ctx.label());
        }
    }
}

/// `#[handlers]` can't write this one, because it doesn't know the names of the
/// Python handlers.
impl RemoteDispatch for PyActor {
    async fn dispatch_remote<'a>(
        &'a mut self,
        ctx: &'a ActorContext<Self>,
        state: &'a mut PyActorState,
        message_type: &'a str,
        payload: &'a [u8],
    ) -> Result<Vec<u8>, DispatchError> {
        if message_type == Call::TYPE_ID {
            let call: Call = untyped::decode(message_type, payload)?;
            let reply = self.handle(ctx, state, call).await;
            return untyped::Returned(&reply).encode(message_type);
        }
        let unknown = || DispatchError::UnknownMessageType(message_type.into());
        if untyped::handler_name(message_type).is_none() {
            return Err(unknown());
        }

        // From Rust. The host sees the `@` in the name too, and answers in
        // MessagePack. A value is in the right format already, but an error isn't.
        let call = Call {
            method: message_type.into(),
            payload: payload.into(),
        };
        let error = match invoke(state, call).await {
            Ok(reply) if reply.first() != Some(&ERR) => return Ok(reply),
            Ok(reply) => match serde_json::from_slice(&reply[1..]) {
                Ok(ErrorRecord { kind, .. }) if kind == "murmer.UnknownHandler" => {
                    return Err(unknown());
                }
                Ok(ErrorRecord { kind, message, .. }) if kind == "murmer.ActorUnavailable" => {
                    message
                }
                Ok(ErrorRecord {
                    kind,
                    message,
                    traceback,
                }) => {
                    // A Python caller gets the traceback, but Rust has no place for it.
                    let label = ctx.label();
                    tracing::warn!("{label:?} raised an exception for a Rust caller\n{traceback}");
                    format!("{kind}: {message}")
                }
                // Python allows text in an exception that isn't valid Unicode.
                Err(_) => String::from_utf8_lossy(&reply[1..]).into_owned(),
            },
            Err(error) => error,
        };
        untyped::raise(&error)
    }
}

/// What `_encode_error` in `__init__.py` writes.
#[derive(Deserialize)]
struct ErrorRecord {
    #[serde(rename = "type")]
    kind: String,
    message: String,
    traceback: String,
}

async fn invoke(state: &PyActorState, Call { method, payload }: Call) -> ReplyBytes {
    run_host(state, move |host| {
        let payload = PyBytes::new(host.py(), &payload);
        host.call_method1("_murmer_dispatch", (method, payload))
    })
    .await
}

/// Run `f` with the host object. If that gives a coroutine, wait for its result.
async fn run_host(
    state: &PyActorState,
    f: impl for<'py> FnOnce(&Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> + Send + 'static,
) -> ReplyBytes {
    let (host, event_loop) = (state.host.clone(), state.event_loop.clone());
    let (reply, replied) = oneshot::channel();
    // `Some` if a regular handler ran to completion. `None` if an async handler
    // is now running on the loop and will answer through `reply`.
    let done = with_python(move |py| {
        let dispatch = || -> PyResult<Option<Vec<u8>>> {
            let out = f(host.bind(py))?;
            if let Ok(bytes) = out.cast::<PyBytes>() {
                return Ok(Some(bytes.as_bytes().to_vec()));
            }
            event_loop.spawn(out, Reply(Some(reply)))?;
            Ok(None)
        };
        // Formatting a Python error needs Python, so do it in here.
        dispatch().map_err(|e| format!("python dispatch failed: {e}"))
    })
    .await?;

    match done {
        Some(bytes) => Ok(bytes),
        None => replied
            .await
            .unwrap_or_else(|_| Err("the event loop closed during the call".into())),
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
    event_loop: EventLoop,
}

fn resolve_addr(s: &str) -> PyResult<SocketAddr> {
    s.to_socket_addrs()
        .ok()
        .and_then(|mut addrs| addrs.next())
        .ok_or_else(|| PyValueError::new_err(format!("invalid address {s:?}, expected host:port")))
}

/// Parse a `<endpoint_id>@<host:port>`, the same format the Rust examples use.
fn parse_node_addr(s: &str) -> PyResult<iroh::EndpointAddr> {
    let (id, addr) = s.split_once('@').ok_or_else(|| {
        PyValueError::new_err(format!(
            "invalid node address {s:?}, expected <endpoint_id>@<host:port>"
        ))
    })?;
    let id: iroh::EndpointId = id
        .parse()
        .map_err(|e| PyValueError::new_err(format!("invalid endpoint id in {s:?}: {e}")))?;
    Ok(iroh::EndpointAddr::from_parts(
        id,
        [iroh::TransportAddr::Ip(resolve_addr(addr)?)],
    ))
}

/// The cluster needs to know how to build a remote endpoint for `PyActor` when
/// another node's registration replicates here. `#[handlers]` does this for other
/// actor types.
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
        let event_loop = EventLoop::running(py)?;
        let _rt = RUNTIME.enter();
        Ok(Self {
            system: Arc::new(System::local()),
            event_loop,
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
        let event_loop = EventLoop::running(py)?;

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
                .map(|s| parse_node_addr(s))
                .collect::<PyResult<Vec<_>>>()?;
            builder = builder.seed_nodes(seeds);
        }
        let config = builder.build().map_err(MurmerError::new_err)?;

        into_awaitable(py, async move {
            let system = System::clustered(config, type_registry(), SpawnRegistry::new())
                .await
                .map_err(|e| MurmerError::new_err(e.to_string()))?;
            Ok(PySystem {
                system: Arc::new(system),
                event_loop,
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
            event_loop: self.event_loop.clone(),
            me: None,
        };
        let _rt = RUNTIME.enter();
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
        Ok(PyEndpoint {
            target: Target::Python(ep),
            client: None,
        })
    }

    /// Look up an actor by label, local or remote. `None` if not known here.
    fn lookup(&self, label: &str) -> Option<PyEndpoint> {
        Origin::System(self.system.clone()).endpoint(self.system.lookup_untyped(label)?)
    }

    /// Put an actor on this node in a group.
    fn check_in(&self, label: &str, group: &str) -> PyResult<()> {
        if self
            .system
            .receptionist()
            .get_dispatch_sender(label)
            .is_none()
        {
            let error = format!("no actor {label:?} on this node");
            return Err(MurmerError::new_err(error));
        }
        let key = ReceptionKey::<PyActor>::new(group);
        self.system.check_in(label, key);
        Ok(())
    }

    /// Follow a group.
    fn group(&self, name: &str) -> PyGroup {
        PyGroup {
            group: self.system.group(name),
            origin: Origin::System(self.system.clone()),
        }
    }

    /// Have `watcher`, an actor on this node, hear about it when `label` stops.
    fn watch(&self, watcher: &str, label: String) {
        // If the watcher has stopped, there's nobody left to tell.
        if let Some(watcher) = self.system.lookup::<PyActor>(watcher) {
            RUNTIME.spawn(async move { watcher.send_async(Watch { label }).await });
        }
    }

    /// Stop a local actor by label.
    fn stop(&self, label: &str) {
        self.system.stop(label);
    }

    /// Leave the cluster gracefully. Returns an awaitable.
    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let system = self.system.clone();
        into_awaitable(py, async move {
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
// Client
// =============================================================================

/// How often a client asks its node which actors there are. Nodes ask each other
/// just as often.
const CLIENT_SYNC_INTERVAL: Duration = Duration::from_secs(5);

/// How long a node can be silent before its clients give up on it, in seconds.
const CLIENT_IDLE_TIMEOUT: u64 = 10;

/// Calls the public actors on one node. Create with `await Client.connect(...)`
/// from inside a running asyncio loop.
#[pyclass(name = "Client", module = "murmer._murmer", frozen)]
pub struct PyClient(Arc<MurmerClient>);

#[pymethods]
impl PyClient {
    /// Returns an awaitable resolving to a `Client`.
    #[staticmethod]
    fn connect<'py>(
        py: Python<'py>,
        address: String,
        cookie: String,
        key_path: Option<String>,
        timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let node = parse_node_addr(&address)?;
        let timeout = duration(timeout)?;
        murmer::cluster::install_default_crypto();
        let secret_key = key_path
            .map(identity_key::load_or_generate)
            .transpose()
            .map_err(client_error)?;
        let options = ClientOptions {
            type_registry: Some(type_registry()),
            transport_tuning: TransportTuning {
                max_idle_timeout_secs: CLIENT_IDLE_TIMEOUT,
                keep_alive_interval_secs: Some(CLIENT_IDLE_TIMEOUT / 3),
                ..Default::default()
            },
            sync_interval: Some(CLIENT_SYNC_INTERVAL),
            secret_key,
        };
        into_awaitable(py, async move {
            let client = MurmerClient::connect_with_options(node, cookie, options);
            match tokio::time::timeout(timeout, client).await {
                Ok(Ok(client)) => Ok(Self(Arc::new(client))),
                Err(_) | Ok(Err(ClusterError::Timeout(_))) => {
                    Err(PyTimeoutError::new_err(format!("no answer from {address}")))
                }
                Ok(Err(e)) => Err(client_error(e)),
            }
        })
    }

    fn lookup(&self, label: &str) -> Option<PyEndpoint> {
        Origin::Client(self.0.clone()).endpoint(self.0.lookup_as(label)?)
    }

    /// Ask the node for the actor until it's there. Returns an awaitable.
    fn wait_for<'py>(
        &self,
        py: Python<'py>,
        label: String,
        timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.0.clone();
        let wait = duration(timeout)?;
        into_awaitable(py, async move {
            match client.lookup_as_wait(&label, wait).await {
                Ok(found) => Origin::Client(client)
                    .endpoint(found)
                    .ok_or_else(|| ActorUnavailable::new_err(format!("{label:?} has stopped"))),
                Err(ClusterError::Timeout(_)) => Err(PyTimeoutError::new_err(format!(
                    "no public actor {label:?} on that node after {timeout}s"
                ))),
                Err(e) => Err(client_error(e)),
            }
        })
    }

    /// Follow a group.
    fn group(&self, name: &str) -> PyGroup {
        PyGroup {
            group: self.0.group(name),
            origin: Origin::Client(self.0.clone()),
        }
    }

    /// Returns an awaitable that finishes when the client is disconnected.
    fn wait_closed<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.0.clone();
        into_awaitable(py, async move {
            client.closed().await;
            Ok(())
        })
    }

    #[getter]
    fn is_connected(&self) -> bool {
        self.0.is_connected()
    }

    /// Disconnect. Returns an awaitable.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.0.clone();
        into_awaitable(py, async move {
            client.disconnect().await;
            Ok(())
        })
    }
}

fn duration(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|e| PyValueError::new_err(format!("invalid timeout {seconds}: {e}")))
}

fn client_error(e: ClusterError) -> PyErr {
    match e {
        ClusterError::Connection(why) => ActorUnavailable::new_err(why),
        e => MurmerError::new_err(e.to_string()),
    }
}

// =============================================================================
// Group
// =============================================================================

/// Where a group or an endpoint came from.
enum Origin {
    System(Arc<System>),
    Client(Arc<MurmerClient>),
}

impl Origin {
    /// `None` if `any` is a Python actor that has stopped in the meantime.
    fn endpoint(&self, any: UntypedEndpoint) -> Option<PyEndpoint> {
        // Decide by the type and not by whether the lookup works. Otherwise a Python
        // actor that has stopped would look like a Rust one.
        let target = if any.actor_type() == std::any::type_name::<PyActor>() {
            Target::Python(match self {
                Self::System(system) => system.lookup(any.label())?,
                Self::Client(client) => client.lookup(any.label())?,
            })
        } else {
            Target::Rust(any)
        };
        let client = match self {
            Self::System(_) => None,
            Self::Client(client) => Some(client.clone()),
        };
        Some(PyEndpoint { target, client })
    }
}

/// The actors in a group. Each one comes with its label.
#[pyclass(name = "Group", module = "murmer._murmer", frozen)]
pub struct PyGroup {
    group: Group,
    origin: Origin,
}

#[pymethods]
impl PyGroup {
    /// The next member, or `None` if the group is empty.
    fn pick(&self) -> Option<(String, PyEndpoint)> {
        // A member can stop between the pick and the lookup in `labeled`.
        (0..self.group.len()).find_map(|_| self.labeled(self.group.pick()?))
    }

    fn members(&self) -> Vec<(String, PyEndpoint)> {
        let members = self.group.members().into_iter();
        members.filter_map(|member| self.labeled(member)).collect()
    }
}

impl PyGroup {
    fn labeled(&self, member: UntypedEndpoint) -> Option<(String, PyEndpoint)> {
        let label = member.label().to_string();
        Some((label, self.origin.endpoint(member)?))
    }
}

// =============================================================================
// Endpoint
// =============================================================================

/// Reply bytes that become a Python `bytes` once we are inside Python.
struct ReplyPayload(Vec<u8>);

impl<'py> IntoPyObject<'py> for ReplyPayload {
    type Target = PyBytes;
    type Output = Bound<'py, PyBytes>;
    type Error = std::convert::Infallible;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        Ok(PyBytes::new(py, &self.0))
    }
}

// The first byte of a reply. A Python actor's `_Host` writes the first two itself.
const OK: u8 = 0;
const ERR: u8 = 1;
const WRONG_ARGUMENTS: u8 = 2;

/// A handle to an actor, local or remote.
#[pyclass(name = "Endpoint", module = "murmer._murmer", frozen)]
pub struct PyEndpoint {
    target: Target,
    /// The client it came from. It would disconnect if nobody kept it.
    client: Option<Arc<MurmerClient>>,
}

enum Target {
    Python(Endpoint<PyActor>),
    Rust(UntypedEndpoint),
}

#[pymethods]
impl PyEndpoint {
    /// Whether the actor is written in Rust, so its arguments have to go through
    /// `pack` and its replies through `unpack`.
    #[getter]
    fn is_rust(&self) -> bool {
        matches!(self.target, Target::Rust(_))
    }

    /// Send `payload` to handler `method`. Returns an awaitable resolving to
    /// the handler's reply bytes, which start with a tag.
    fn call<'py>(
        &self,
        py: Python<'py>,
        method: String,
        payload: &[u8],
    ) -> PyResult<Bound<'py, PyAny>> {
        if self.client.as_ref().is_some_and(|c| !c.is_connected()) {
            return Err(ActorUnavailable::new_err("the client is not connected"));
        }
        let payload = payload.to_vec();
        match &self.target {
            Target::Python(ep) => {
                let ep = ep.clone();
                into_awaitable(py, async move {
                    match ep.send_async(Call { method, payload }).await {
                        Ok(Ok(bytes)) => Ok(ReplyPayload(bytes)),
                        Ok(Err(msg)) => Err(MurmerError::new_err(msg)),
                        Err(e) => Err(send_error(e)),
                    }
                })
            }
            Target::Rust(ep) => {
                let ep = ep.clone();
                into_awaitable(py, async move { call_rust(ep, &method, payload).await })
            }
        }
    }
}

async fn call_rust(ep: UntypedEndpoint, method: &str, args: Vec<u8>) -> PyResult<ReplyPayload> {
    let (tag, body) = match ep.call(method, args).await {
        Ok(value) => (OK, value),
        Err(CallError::Handler(error)) => (ERR, error),
        Err(CallError::WrongArguments(why)) => (WRONG_ARGUMENTS, why.into_bytes()),
        Err(CallError::UnknownHandler(_)) => {
            return Err(UnknownHandler::new_err(format!(
                "{} has no handler {method:?}, or its node runs murmer 0.5.3 or older",
                ep.actor_type()
            )));
        }
        Err(CallError::Raised(error)) => return Err(MurmerError::new_err(error)),
        Err(CallError::Send(e)) => return Err(send_error(e)),
    };
    Ok(ReplyPayload([&[tag], &body[..]].concat()))
}

fn send_error(e: SendError) -> PyErr {
    match e {
        SendError::MailboxClosed | SendError::ResponseDropped | SendError::WireClosed => {
            ActorUnavailable::new_err(e.to_string())
        }
        e => MurmerError::new_err(e.to_string()),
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
    m.add_class::<PyClient>()?;
    m.add_class::<PyGroup>()?;
    m.add_class::<PyEndpoint>()?;
    m.add_function(wrap_pyfunction!(msgpack::pack, m)?)?;
    m.add_function(wrap_pyfunction!(msgpack::unpack, m)?)?;
    m.add("MurmerError", m.py().get_type::<MurmerError>())?;
    m.add("ActorUnavailable", m.py().get_type::<ActorUnavailable>())?;
    m.add("UnknownHandler", m.py().get_type::<UnknownHandler>())?;
    m.py()
        .import("atexit")?
        .call_method1("register", (wrap_pyfunction!(close_python, m)?,))?;
    Ok(())
}
