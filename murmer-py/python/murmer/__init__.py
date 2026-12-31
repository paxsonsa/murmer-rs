"""murmer: write clustered actor services in Python.

    import asyncio
    import murmer

    class Counter(murmer.Actor):
        def __init__(self):
            self.count = 0

        @murmer.handler
        def increment(self, amount: int) -> int:
            self.count += amount
            return self.count

    async def main():
        system = await murmer.System.clustered(cookie="secret", ephemeral_key=True)
        counter = system.start("counter/main", Counter())
        print(await counter.increment(5))

    asyncio.run(main())

An actor is any object with methods marked ``@handler``. Starting it returns an
``Endpoint``. Calling ``endpoint.some_handler(*args)`` sends a message and
awaits the reply, and it reads the same whether the actor is in this process or
on another node, and whether it's written in Python or in Rust.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import pickle
import traceback
from typing import TYPE_CHECKING, Any, Callable, Iterable, Protocol

from . import _murmer as _native
from ._murmer import ActorUnavailable, MurmerError, UnknownHandler, init_logging

if TYPE_CHECKING:
    from ._process import ProcessHost

__all__ = [
    "Actor",
    "Client",
    "ActorUnavailable",
    "Codec",
    "Context",
    "Endpoint",
    "Group",
    "HandlerError",
    "JsonCodec",
    "MurmerError",
    "PickleCodec",
    "System",
    "UnknownHandler",
    "handler",
    "init_logging",
]

# Every reply starts with one tag byte. Handler exceptions travel as a small
# JSON record no matter which codec the cluster uses, so an error is always
# readable even if the codecs on two nodes disagree.
_OK = b"\x00"
_ERR = b"\x01"
# Only a call to a Rust actor gets this one. The rest of the reply is the reason.
_WRONG_ARGUMENTS = b"\x02"
_UNKNOWN_HANDLER = "murmer.UnknownHandler"
_UNAVAILABLE = "murmer.ActorUnavailable"

_log = logging.getLogger("murmer")


# =============================================================================
# Errors
# =============================================================================


class HandlerError(MurmerError):
    """A handler raised an exception, or returned an ``Err`` if it's a Rust one.
    The actor keeps running.

    ``type_name``, ``message`` and ``traceback`` describe the original
    exception as text. The exception object itself is not shipped across
    the wire.

    For a Rust handler, ``type_name`` is ``"Err"`` and ``error`` is the value
    that was in the ``Err``.
    """

    def __init__(self, type_name: str, message: str, tb: str = "", error: Any = None) -> None:
        super().__init__(f"{type_name}: {message}")
        self.type_name = type_name
        self.message = message
        self.traceback = tb
        self.error = error


# =============================================================================
# Codecs
# =============================================================================


class Codec(Protocol):
    """Turns handler arguments and return values into bytes.

    Every Python node in a cluster has to use the same codec. Calls between Python
    and Rust don't use it. They always send MessagePack.
    """

    def dumps(self, obj: Any) -> bytes: ...

    def loads(self, data: bytes) -> Any: ...


class JsonCodec:
    """The default. Safe to use with peers you don't fully trust.

    Arguments and return values must be JSON types. Tuples arrive as lists.
    """

    def dumps(self, obj: Any) -> bytes:
        return json.dumps(obj, separators=(",", ":")).encode()

    def loads(self, data: bytes) -> Any:
        return json.loads(data)


class PickleCodec:
    """Sends arbitrary Python objects.

    Unpickling runs code chosen by the sender. Only use this when every node
    and every edge client that can reach your actors is trusted.
    """

    def dumps(self, obj: Any) -> bytes:
        return pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)

    def loads(self, data: bytes) -> Any:
        return pickle.loads(data)


class _RustCodec:
    """For calls from Rust. The arguments are a dict by name, or a list in order."""

    def dumps(self, obj: Any) -> bytes:
        return _native.pack(obj)

    def loads(self, data: bytes) -> tuple[list, dict]:
        args = _native.unpack(data)
        return ([], args) if isinstance(args, dict) else (args, {})


# =============================================================================
# Actors
# =============================================================================


def handler(fn: Callable) -> Callable:
    """Mark a method as callable through an ``Endpoint``.

    Only marked methods are reachable from other actors and nodes. Use
    ``async def`` for a handler that needs to await other actors.
    """
    fn.__murmer_handler__ = True
    return fn


class Context:
    """What an actor knows about where it is running."""

    __slots__ = ("label", "system", "_can_watch")

    def __init__(self, label: str, system: "System") -> None:
        self.label = label
        self.system = system
        self._can_watch = False

    @property
    def node_id(self) -> str:
        return self.system.node_id

    def stop(self) -> None:
        """Ask this actor to stop after the current message."""
        self.system.stop(self.label)

    def watch(self, label: str) -> None:
        """Call this actor's ``on_actor_terminated(label)`` once ``label`` stops.

        ``label`` can be on any node, and it also counts as stopped if its node is
        gone. If there's no such actor, the call comes right away. It comes once,
        so watch again if you start a new actor with the same label.
        """
        if not self._can_watch:
            raise TypeError(f"{self.label!r} needs an on_actor_terminated method to watch actors")
        self.system._raw.watch(self.label, label)


class Actor:
    """Optional base class. Subclasses get ``self.ctx`` set when started.

    To use ``self.ctx.watch``, define ``on_actor_terminated(self, label)``. It can be
    ``async def``. The actor runs it like a handler, so never in the middle of one.
    """

    ctx: Context


def _collect_handlers(actor: Any) -> dict[str, Callable]:
    handlers = {}
    for name, attr in inspect.getmembers(type(actor)):
        if getattr(attr, "__murmer_handler__", False):
            handlers[name] = getattr(actor, name)
    return handlers


def _encode_error(type_name: str, message: str, tb: str = "") -> bytes:
    record = {"type": type_name, "message": message, "traceback": tb}
    return _ERR + json.dumps(record).encode()


def _encode_exception(exc: BaseException) -> bytes:
    return _encode_error(type(exc).__qualname__, str(exc), traceback.format_exc())


class _Host:
    """The object the native side calls into. One per started actor."""

    __slots__ = ("_actor", "_codec", "_handlers")

    def __init__(self, actor: Any, label: str, system: "System") -> None:
        self._actor = actor
        self._codec = system._codec
        self._handlers = _collect_handlers(actor)
        if not self._handlers:
            raise TypeError(
                f"{type(actor).__name__} has no @murmer.handler methods, "
                "so nothing could ever call it"
            )
        if isinstance(actor, Actor):
            actor.ctx = Context(label, system)
            actor.ctx._can_watch = callable(getattr(actor, "on_actor_terminated", None))

    def _murmer_stopped(self) -> None:
        """The actor has handled its last message."""

    def _murmer_terminated(self, label: str):
        """An actor that this one watches has stopped. Nobody gets the reply, so it's
        empty, or a coroutine resolving to an empty one."""
        try:
            result = self._actor.on_actor_terminated(label)
        except Exception:
            return self._log_terminated(label)
        return self._finish_terminated(result, label) if inspect.isawaitable(result) else b""

    async def _finish_terminated(self, awaitable, label: str) -> bytes:
        try:
            await awaitable
        except Exception:
            return self._log_terminated(label)
        return b""

    def _log_terminated(self, label: str) -> bytes:
        name = type(self._actor).__name__
        _log.exception("%s.on_actor_terminated(%r) raised", name, label)
        return b""

    def _murmer_dispatch(self, method: str, payload: bytes):
        """Return reply bytes, or a coroutine resolving to them."""
        codec = self._codec
        if method.startswith("@"):
            # A call from Rust. See `PyActor::dispatch_remote` in lib.rs.
            method, codec = method[1:], _RustCodec()
        fn = self._handlers.get(method)
        if fn is None:
            name = type(self._actor).__name__
            return _encode_error(_UNKNOWN_HANDLER, f"{name} has no handler {method!r}")
        try:
            args, kwargs = codec.loads(payload)
            result = fn(*args, **kwargs)
        except Exception as exc:
            return _encode_exception(exc)
        if inspect.isawaitable(result):
            return self._finish(result, codec)
        return self._encode_ok(result, codec)

    async def _finish(self, awaitable, codec: Codec) -> bytes:
        try:
            return self._encode_ok(await awaitable, codec)
        except Exception as exc:
            return _encode_exception(exc)

    def _encode_ok(self, result: Any, codec: Codec) -> bytes:
        try:
            return _OK + codec.dumps(result)
        except Exception as exc:
            return _encode_exception(exc)


# =============================================================================
# Endpoint
# =============================================================================


class Endpoint:
    """A handle to an actor, local or remote.

    ``await endpoint.increment(5)`` is shorthand for
    ``await endpoint.ask("increment", 5)``.
    """

    __slots__ = ("_raw", "_codec", "label")

    def __init__(self, raw: _native.Endpoint, codec: Codec, label: str) -> None:
        self._raw = raw
        self._codec = codec
        self.label = label

    async def ask(self, method: str, *args: Any, **kwargs: Any) -> Any:
        """Call a handler and wait for its reply.

        For a Rust actor, pass every argument by position or every one by name.

        Raises ``HandlerError`` if the handler raised, ``UnknownHandler`` if
        there is no such handler, and ``ActorUnavailable`` if the actor has
        stopped or its node is gone. If the connection breaks or a remote actor
        stops during the call, it raises plain ``MurmerError``.
        """
        if self._raw.is_rust:
            return await self._ask_rust(method, args, kwargs)
        reply = await self._raw.call(method, self._codec.dumps((args, kwargs)))
        tag, body = reply[:1], reply[1:]
        if tag == _OK:
            return self._codec.loads(body)
        if tag != _ERR:
            raise MurmerError(f"malformed reply from {self.label!r}")
        record = json.loads(body)
        if record["type"] == _UNKNOWN_HANDLER:
            raise UnknownHandler(record["message"])
        if record["type"] == _UNAVAILABLE:
            raise ActorUnavailable(record["message"])
        raise HandlerError(record["type"], record["message"], record["traceback"])

    async def _ask_rust(self, method: str, args: tuple, kwargs: dict[str, Any]) -> Any:
        if args and kwargs:
            raise TypeError(
                f"{method}() is a Rust handler, so pass its arguments all by position "
                "or all by name"
            )
        reply = await self._raw.call(method, _native.pack(kwargs or args))
        tag, body = reply[:1], reply[1:]
        if tag == _WRONG_ARGUMENTS:
            raise HandlerError("TypeError", f"{method}(): {body.decode()}")
        value = _native.unpack(body)
        if tag == _OK:
            return value
        message = value if isinstance(value, str) else repr(value)
        raise HandlerError("Err", message, error=value)

    def __getattr__(self, name: str) -> Callable[..., Any]:
        if name.startswith("_"):
            raise AttributeError(name)

        def call(*args: Any, **kwargs: Any):
            return self.ask(name, *args, **kwargs)

        call.__name__ = name
        return call

    def __repr__(self) -> str:
        return f"<murmer.Endpoint {self.label!r}>"


# =============================================================================
# Group
# =============================================================================


class Group:
    """The actors that checked in to a group, on every node.

    It keeps itself up to date, so create it once and hold on to it.
    """

    __slots__ = ("_raw", "_codec", "name")

    def __init__(self, raw: _native.Group, codec: Codec, name: str) -> None:
        self._raw = raw
        self._codec = codec
        self.name = name

    @property
    def members(self) -> list[Endpoint]:
        """Everyone in the group right now, sorted by label."""
        return [Endpoint(raw, self._codec, label) for label, raw in self._raw.members()]

    def pick(self) -> Endpoint:
        """The next member. They take turns, and the first one is random.

        Raises ``ActorUnavailable`` if the group is empty.
        """
        picked = self._raw.pick()
        if picked is None:
            raise ActorUnavailable(f"no actors in group {self.name!r}")
        label, raw = picked
        return Endpoint(raw, self._codec, label)

    async def wait_for(self, count: int = 1, timeout: float = 10.0) -> list[Endpoint]:
        """Wait until the group has at least ``count`` members, then return them."""

        def enough() -> list[Endpoint] | None:
            members = self.members
            return members if len(members) >= count else None

        return await _wait_until(enough, timeout, f"fewer than {count} in group {self.name!r}")

    def __repr__(self) -> str:
        return f"<murmer.Group {self.name!r}>"


async def _wait_until(find: Callable[[], Any], timeout: float, problem: str) -> Any:
    """Return the first result of ``find`` that isn't ``None``."""
    now = asyncio.get_running_loop().time
    deadline = now() + timeout
    while (found := find()) is None:
        if now() >= deadline:
            raise TimeoutError(f"{problem} after {timeout}s")
        await asyncio.sleep(0.02)
    return found


# =============================================================================
# Client
# =============================================================================


class Client:
    """Calls the public actors on one node, without joining the cluster. Create one
    with ``await Client.connect(...)`` from inside a running asyncio loop.

    It stays connected for as long as you keep it, or an endpoint or group you got
    from it. It doesn't reconnect: once the connection is lost, calls raise
    ``ActorUnavailable`` and you need a new client.
    """

    def __init__(self, raw: _native.Client, codec: Codec) -> None:
        self._raw = raw
        self._codec = codec

    @classmethod
    async def connect(
        cls,
        address: str,
        *,
        cookie: str,
        key_path: str | None = None,
        codec: Codec | None = None,
        timeout: float = 10.0,
    ) -> "Client":
        """Connect to a node. ``address`` is the node's ``seed_addr``, and ``cookie``
        and ``codec`` have to be the ones that the node uses.

        A client gets a new key every time. If the node has an allowlist, pass a
        ``key_path`` and put that key's id on the list. murmer creates the file if
        it's missing. Two clients can't use the same key at once, because the node
        disconnects the first one.

        Raises ``TimeoutError`` if nobody answers, and ``MurmerError`` with the
        reason if the node refuses.
        """
        raw = await _native.Client.connect(address, cookie, key_path, timeout)
        return cls(raw, codec or JsonCodec())

    def lookup(self, label: str) -> Endpoint | None:
        """Find a public actor by label. ``None`` if the client doesn't know it.

        The client asks the node for changes every 5 seconds, so this can miss a new
        actor or return one that has just stopped. ``wait_for`` asks the node first.
        """
        raw = self._raw.lookup(label)
        return None if raw is None else Endpoint(raw, self._codec, label)

    async def wait_for(self, label: str, timeout: float = 10.0) -> Endpoint:
        """Ask the node for a public actor until it's there, then return its endpoint."""
        return Endpoint(await self._raw.wait_for(label, timeout), self._codec, label)

    def group(self, name: str) -> Group:
        """Follow a group. It has the group's public members on the node."""
        return Group(self._raw.group(name), self._codec, name)

    async def wait_closed(self) -> None:
        """Wait until the client is closed or loses its connection."""
        await self._raw.wait_closed()

    @property
    def is_connected(self) -> bool:
        """``False`` once the client is closed or has noticed that it lost its
        connection. If the node dies without a word, that takes 10 to 13 seconds.
        """
        return self._raw.is_connected

    async def close(self) -> None:
        """Disconnect from the node."""
        await self._raw.close()

    async def __aenter__(self) -> "Client":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()


# =============================================================================
# System
# =============================================================================


class System:
    """An actor system. Create one with ``System.local()`` or
    ``await System.clustered(...)`` from inside a running asyncio loop.
    """

    def __init__(self, raw: _native.System, codec: Codec) -> None:
        self._raw = raw
        self._codec = codec
        self._processes: set[ProcessHost] = set()

    @classmethod
    def local(cls, *, codec: Codec | None = None) -> "System":
        """An in-process system with no networking. Good for tests."""
        return cls(_native.System.local(), codec or JsonCodec())

    @classmethod
    async def clustered(
        cls,
        *,
        cookie: str,
        listen: str = "127.0.0.1:0",
        name: str | None = None,
        seeds: Iterable[str] = (),
        key_path: str | None = None,
        ephemeral_key: bool = False,
        allowlist: str | None = None,
        advertise: str | None = None,
        mdns: str | None = None,
        codec: Codec | None = None,
    ) -> "System":
        """Start a node that can join a cluster.

        ``cookie`` is the shared cluster secret. ``seeds`` are
        ``<endpoint_id>@<host:port>`` strings, which is what ``seed_addr``
        returns on a running node. ``mdns`` is a service name for discovery on
        the local network.

        The node's identity is a key file, ``./murmer-node.key`` unless
        ``key_path`` says otherwise. Two nodes sharing a key file look like the
        same node, so give each its own, or pass ``ephemeral_key=True`` for a
        fresh identity on every start.
        """
        raw = await _native.System.clustered(
            listen=listen,
            cookie=cookie,
            name=name,
            seeds=list(seeds),
            key_path=key_path,
            ephemeral_key=ephemeral_key,
            allowlist=allowlist,
            advertise=advertise,
            mdns=mdns,
        )
        return cls(raw, codec or JsonCodec())

    def start(self, label: str, actor: Any, *, visibility: str = "internal") -> Endpoint:
        """Start ``actor`` under ``label`` and return its endpoint.

        ``visibility`` is ``"internal"`` (the cluster can see it),
        ``"public"`` (edge clients too) or ``"private"`` (this node only).
        """
        host = _Host(actor, label, self)
        return Endpoint(self._raw.start(label, host, visibility), self._codec, label)

    async def start_process(
        self,
        label: str,
        factory: Callable[..., Any],
        /,
        *args: Any,
        visibility: str = "internal",
        restart: bool = False,
        **kwargs: Any,
    ) -> Endpoint:
        """Start an actor in its own process and return its endpoint.

        Use it for an actor that does heavy work in Python code, so it can't slow
        this process down. Pass the class and its arguments, not an instance:
        ``await system.start_process("report", ReportBuilder, "a4")``. The new
        process creates the actor, so the class has to be importable from a file
        and the arguments have to be picklable. Guard your script with
        ``if __name__ == "__main__":``, because the new process imports it too.

        Raises ``HandlerError`` if creating the actor raises. If the process dies
        later, the actor is gone and calls raise ``ActorUnavailable``.

        Pass ``restart=True`` to start a new process when that happens. It creates
        the actor again from the same arguments, so the old state is lost. The label,
        the groups and every endpoint keep working. The call it was working on raises
        ``ActorUnavailable``, and the others wait. murmer gives up if the process dies
        again after 5 restarts in a row.
        """
        from ._process import ProcessHost

        if not callable(factory):
            name = type(factory).__name__
            raise TypeError(f"pass the class {name}, not an instance of it")
        if not isinstance(restart, bool):
            raise TypeError(f"restart has to be True or False, not {restart!r}")
        host = ProcessHost(self, label, factory, args, kwargs, restart=restart)
        try:
            await asyncio.wrap_future(host.ready)
            raw = self._raw.start(label, host, visibility)
        except BaseException:
            host.kill()
            raise
        host.registered()
        return Endpoint(raw, self._codec, label)

    def lookup(self, label: str) -> Endpoint | None:
        """Find an actor by label on any node. ``None`` if it isn't known here yet."""
        raw = self._raw.lookup(label)
        return None if raw is None else Endpoint(raw, self._codec, label)

    async def wait_for(self, label: str, timeout: float = 10.0) -> Endpoint:
        """Wait until ``label`` is known here, then return its endpoint.

        Registrations from other nodes take a moment to replicate, so use this
        instead of ``lookup`` right after a node joins.
        """
        return await _wait_until(lambda: self.lookup(label), timeout, f"no actor {label!r}")

    def check_in(self, label: str, group: str) -> None:
        """Put an actor on this node in a group. It leaves when it stops.

        An actor can be in several groups. A group can have actors from every node,
        with different classes, and Rust actors too.
        """
        self._raw.check_in(label, group)

    def group(self, name: str) -> Group:
        """Follow a group, to share work between its members."""
        return Group(self._raw.group(name), self._codec, name)

    def stop(self, label: str) -> None:
        """Stop a local actor."""
        self._raw.stop(label)

    async def shutdown(self) -> None:
        """Leave the cluster gracefully, and end the processes this system started.

        A process that is still working gets 5 seconds to finish its call.
        """
        await self._raw.shutdown()
        if self._processes:
            from ._process import close_all

            await asyncio.to_thread(close_all, self._processes)

    @property
    def is_clustered(self) -> bool:
        return self._raw.is_clustered

    @property
    def node_id(self) -> str:
        return self._raw.node_id

    @property
    def local_addr(self) -> str | None:
        """The bound ``host:port``, or ``None`` for a local system."""
        return self._raw.local_addr

    @property
    def endpoint_id(self) -> str | None:
        """This node's public id. Safe to share."""
        return self._raw.endpoint_id

    @property
    def seed_addr(self) -> str | None:
        """``<endpoint_id>@<host:port>``, ready to hand to another node as a seed."""
        return self._raw.seed_addr

    async def __aenter__(self) -> "System":
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.shutdown()
