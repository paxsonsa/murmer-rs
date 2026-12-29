"""Runs an actor in its own process. ``System.start_process`` is the way in.

The actor is registered in this process like any other one. Its ``ProcessHost``
passes each call down a pipe, and ``_run`` answers it in the child process. The
messages are tuples that start with one of these:

    to the child:    call, terminated, answer, exit
    to the parent:   ready, reply, lookup, ask, stop, check_in, pick, members, watch

The child is not a cluster node. When its actor calls another actor, the request
goes back up the pipe and the parent makes the call.

Each end of the pipe has a thread that does nothing but read, so neither side can
block the other by not listening.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import functools
import itertools
import multiprocessing
import os
import queue
import signal
import threading
import time
import traceback
from concurrent.futures import Future
from multiprocessing.connection import Connection, wait
from typing import Any, Callable, Iterable

from . import (
    _UNAVAILABLE,
    ActorUnavailable,
    Codec,
    HandlerError,
    MurmerError,
    System,
    _encode_error,
    _encode_exception,
    _Host,
    _log,
    _native,
)

# Forking would copy this process while tokio's threads are running in it.
_SPAWN = multiprocessing.get_context("spawn")

# How long a process gets to finish its current call when the system shuts down
# or the program exits.
GRACE = 5.0

# How long to wait before each restart. If the process dies once more after the
# last one, the actor is gone.
RESTART_DELAYS = (0.1, 0.2, 0.4, 0.8, 1.6)

# A process that was up for this many seconds starts over with the first delay.
STEADY = 60.0

# What a child knows about the system without asking.
_FACTS = ("is_clustered", "node_id", "local_addr", "endpoint_id", "seed_addr")

_running: set[ProcessHost] = set()


class _Pipe:
    """One end of the pipe. Any thread can send, but only one may receive."""

    def __init__(self, connection: Connection) -> None:
        self.connection = connection
        self._sending = threading.Lock()

    def send(self, *message: Any) -> None:
        with self._sending:
            self.connection.send(message)


def _settle(future: Future, result: Any) -> None:
    """Finish ``future``, unless whoever was waiting has given up."""
    if future.set_running_or_notify_cancel():
        if isinstance(result, BaseException):
            future.set_exception(result)
        else:
            future.set_result(result)


# =============================================================================
# The parent's side
# =============================================================================


class _Child:
    """One process that runs the actor, and this side of the pipe to it."""

    def __init__(
        self,
        system: System,
        label: str,
        loop: asyncio.AbstractEventLoop,
        factory: Callable,
        args: tuple,
        kwargs: dict,
    ) -> None:
        self._system = system
        self._label = label
        self._loop = loop
        self._groups: dict[str, _native.Group] = {}
        self._watching: list[str] = []
        self.replies: queue.SimpleQueue[bytes | None] = queue.SimpleQueue()

        ours, theirs = _SPAWN.Pipe()
        self._pipe = _Pipe(ours)
        facts = {name: getattr(system, name) for name in _FACTS}
        self.process = _SPAWN.Process(
            target=_main,
            args=(theirs, facts, system._codec, label, factory, args, kwargs),
            name=f"murmer {label}",
            daemon=True,
        )
        try:
            self.process.start()
        finally:
            theirs.close()

    def send(self, *message: Any) -> bool:
        """``False`` if the process is gone and can't have seen all of it."""
        try:
            self._pipe.send(*message)
        except OSError:
            return False
        return True

    def exited(self) -> str:
        return f"the process for {self._label!r} exited with code {self.process.exitcode}"

    def wait_until_ready(self) -> MurmerError | None:
        """``None`` once the actor exists. If that fails, the process is dead."""
        error = None
        pipe = self._pipe.connection
        with contextlib.suppress(EOFError, OSError):
            # On Windows the pipe stays open if the process dies before it picks up
            # its end, so watch the process too until the first message.
            if pipe in wait([pipe, self.process.sentinel]):
                _, *raised = pipe.recv()
                if not raised:
                    return None
                error = HandlerError(*raised)
                self.process.kill()  # It has nothing left to do.
        self.process.join()
        return error or MurmerError(f"{self.exited()} before the actor started")

    def read(self) -> None:
        """Do what the process asks, until it's dead."""
        with contextlib.suppress(EOFError, OSError):
            while True:
                kind, *rest = self._pipe.connection.recv()
                getattr(self, f"_on_{kind}")(*rest)
        self.process.join()

    def _on_reply(self, reply: bytes) -> None:
        self.replies.put(reply)

    def _on_stop(self, label: str) -> None:
        self._system.stop(label)

    def _on_lookup(self, request: int, label: str) -> None:
        endpoint = self._system.lookup(label)
        self._answer(request, None if endpoint is None else endpoint._raw.is_rust)

    def _on_check_in(self, request: int, label: str, group: str) -> None:
        try:
            self._answer(request, self._system.check_in(label, group))
        except MurmerError as exc:
            self._answer(request, exc)

    def _on_pick(self, request: int, group: str) -> None:
        picked = self._group(group).pick()
        self._answer(request, picked and (picked[0], picked[1].is_rust))

    def _on_members(self, request: int, group: str) -> None:
        members = self._group(group).members()
        self._answer(request, [(label, raw.is_rust) for label, raw in members])

    def _group(self, name: str) -> _native.Group:
        # Keep it, because it knows whose turn it is.
        if name not in self._groups:
            self._groups[name] = self._system._raw.group(name)
        return self._groups[name]

    def _on_watch(self, watcher: str, label: str) -> None:
        self._watching.append(label)
        self._system._raw.watch(watcher, label)

    def unwatch(self, label: str) -> bool:
        """End one watch. ``False`` if an earlier process asked for it, not this one."""
        try:
            self._watching.remove(label)
        except ValueError:
            return False
        return True

    def _on_ask(self, request: int, label: str, method: str, payload: bytes) -> None:
        ask = self._ask(request, label, method, payload)
        try:
            asyncio.run_coroutine_threadsafe(ask, self._loop)
        except RuntimeError as exc:  # The loop has closed.
            ask.close()
            self._answer(request, MurmerError(str(exc)))

    async def _ask(self, request: int, label: str, method: str, payload: bytes) -> None:
        answer: Any
        endpoint = self._system.lookup(label)
        try:
            if endpoint is None:
                raise ActorUnavailable(f"no actor {label!r}")
            answer = await endpoint._raw.call(method, payload)
        except MurmerError as exc:
            answer = exc
        # A big answer takes a while to send, so keep it off the event loop.
        await asyncio.to_thread(self._answer, request, answer)

    def _answer(self, request: int, answer: Any) -> None:
        self.send("answer", request, answer)


class ProcessHost:
    """Stands in for ``_Host`` when the actor is in another process.

    With ``restart``, this outlives the process. The actor stays registered and only
    ``child`` changes, so nobody else has to know.
    """

    def __init__(
        self,
        system: System,
        label: str,
        factory: Callable,
        args: tuple,
        kwargs: dict,
        *,
        restart: bool,
    ) -> None:
        self._system = system
        self._label = label
        self._loop = asyncio.get_running_loop()
        new_child = functools.partial(_Child, system, label, self._loop, factory, args, kwargs)
        # Don't hold on to the arguments if nobody needs them again.
        self._new_child = new_child if restart else None

        # Guards the rest, and wakes the threads that wait for a change.
        self._changed = threading.Condition()
        self._up = False  # The child takes calls.
        self._closing = False
        self._gone = False
        self._registered = False
        self._why = ""
        self.child = new_child()

        self.ready: Future[None] = Future()
        self.reader = threading.Thread(target=self._read, name=f"murmer {label}", daemon=True)
        system._processes.add(self)
        _running.add(self)
        self.reader.start()

    def _murmer_dispatch(self, method: str, payload: bytes) -> bytes:
        return self._request("call", method, payload)

    def _murmer_terminated(self, label: str) -> bytes:
        return self._request("terminated", label)

    def _request(self, kind: str, *rest: Any) -> bytes:
        while (child := self._wait_for_child()) is not None:
            if kind == "terminated" and not child.unwatch(*rest):
                return b""
            sent = child.send(kind, *rest)
            reply = child.replies.get()  # None if the process died.
            if reply is not None:
                return reply
            if sent:
                # It may have done some of the work, so don't try again.
                return _encode_error(_UNAVAILABLE, child.exited())
        return _encode_error(_UNAVAILABLE, self._why)

    def _wait_for_child(self) -> _Child | None:
        """The process to send a call to. ``None`` if there won't be another one."""
        with self._changed:
            self._changed.wait_for(lambda: self._up or self._gone)
            return self.child if self._up else None

    def _murmer_stopped(self) -> None:
        self.close()

    def registered(self) -> None:
        """The actor is in the registry now, so take it out if the process dies."""
        self._registered = True
        if self._gone:
            self._system.stop(self._label)

    def close(self) -> None:
        """Ask the process to exit once it finishes its current call."""
        self._close()
        self.child.send("exit")

    def kill(self) -> None:
        self._close()
        self.child.process.kill()

    def _close(self) -> None:
        with self._changed:
            self._closing = True
            self._changed.notify_all()

    def _read(self) -> None:
        """Runs in a thread of its own for as long as the actor lives."""
        error = self.child.wait_until_ready()
        _settle(self.ready, error)
        if error is None:
            self._run()
        with self._changed:
            self._gone = True
            self._changed.notify_all()
        self._system._processes.discard(self)
        _running.discard(self)
        if self._registered and not self._closing:
            self._system.stop(self._label)

    def _run(self) -> None:
        """Take calls until the process dies, then start over if we can."""
        restarts = 0
        error: Exception | None = None
        while True:
            if error is None:
                started = time.monotonic()
                self._take_calls()
                if time.monotonic() - started >= STEADY:
                    restarts = 0
                self._why = self.child.exited()
            else:
                self._why = f"couldn't start {self._label!r} again: {error}"

            # `close` has to come before the new process exists, or find it here.
            with self._changed:
                if self._new_child is None or not self._wait_to_restart(restarts, error):
                    return
                restarts += 1
                try:
                    self.child = self._new_child()
                except Exception as exc:
                    error = exc
                    continue
            error = self.child.wait_until_ready()

    def _take_calls(self) -> None:
        with self._changed:
            self._up = True
            self._changed.notify_all()
        self.child.read()
        with self._changed:
            self._up = False
        self.child.replies.put(None)

    def _wait_to_restart(self, restarts: int, error: Exception | None) -> bool:
        """``False`` if the actor was stopped or has run out of restarts."""
        if self._stopping():
            return False
        # What the constructor raised, if that's the problem.
        details = "\n" + error.traceback if isinstance(error, HandlerError) else ""
        if restarts == len(RESTART_DELAYS):
            _log.error("%s, after %d restarts in a row. Giving up.%s", self._why, restarts, details)
            return False
        delay = RESTART_DELAYS[restarts]
        _log.warning("%s. Starting it again in %s seconds.%s", self._why, delay, details)
        self._changed.wait_for(lambda: self._closing, delay)
        return not self._stopping()

    def _stopping(self) -> bool:
        # Without its event loop the program is about to exit, and then a new process
        # can't import the script anymore.
        return self._closing or self._loop.is_closed()


def close_all(hosts: Iterable[ProcessHost]) -> None:
    """End these processes. Blocks for up to ``GRACE`` seconds if they're busy."""
    hosts = list(hosts)
    for host in hosts:
        host.close()
    deadline = time.monotonic() + GRACE
    for host in hosts:
        host.reader.join(max(0.0, deadline - time.monotonic()))
    for host in hosts:
        if host.reader.is_alive():
            host.kill()
    for host in hosts:
        host.reader.join()


# The last hook registered runs first, so this frees any thread that is waiting on
# a process before the native side waits for that thread.
atexit.register(close_all, _running)


# =============================================================================
# The child's side
# =============================================================================


class _Parent:
    """The system as the child sees it. Stands in for the native ``System``."""

    def __init__(self, pipe: _Pipe, facts: dict[str, Any]) -> None:
        self._pipe = pipe
        self._ids = itertools.count()
        self._waiting: dict[int, Future] = {}
        self.__dict__.update(facts)

    def lookup(self, label: str) -> _ParentEndpoint | None:
        is_rust = self.request("lookup", label).result()
        return None if is_rust is None else _ParentEndpoint(self, label, is_rust)

    def stop(self, label: str) -> None:
        self._pipe.send("stop", label)

    def check_in(self, label: str, group: str) -> None:
        self.request("check_in", label, group).result()

    def group(self, name: str) -> _ParentGroup:
        return _ParentGroup(self, name)

    def watch(self, watcher: str, label: str) -> None:
        self._pipe.send("watch", watcher, label)

    def request(self, kind: str, *rest: Any) -> Future:
        request, future = next(self._ids), Future()
        self._waiting[request] = future
        self._pipe.send(kind, request, *rest)
        return future

    def answered(self, request: int, answer: Any) -> None:
        _settle(self._waiting.pop(request), answer)


class _ParentEndpoint:
    """Stands in for the native ``Endpoint``."""

    def __init__(self, parent: _Parent, label: str, is_rust: bool) -> None:
        self._parent = parent
        self._label = label
        self.is_rust = is_rust

    def call(self, method: str, payload: bytes) -> asyncio.Future:
        return asyncio.wrap_future(self._parent.request("ask", self._label, method, payload))


class _ParentGroup:
    """Stands in for the native ``Group``."""

    def __init__(self, parent: _Parent, name: str) -> None:
        self._parent = parent
        self._name = name

    def pick(self) -> tuple[str, _ParentEndpoint] | None:
        picked = self._parent.request("pick", self._name).result()
        return None if picked is None else self._labeled(*picked)

    def members(self) -> list[tuple[str, _ParentEndpoint]]:
        members = self._parent.request("members", self._name).result()
        return [self._labeled(*member) for member in members]

    def _labeled(self, label: str, is_rust: bool) -> tuple[str, _ParentEndpoint]:
        return label, _ParentEndpoint(self._parent, label, is_rust)


class _ChildSystem(System):
    """What ``ctx.system`` is for an actor in its own process."""

    def start(self, *args: Any, **kwargs: Any) -> Any:
        raise MurmerError("an actor in its own process can't start other actors")

    async def start_process(self, *args: Any, **kwargs: Any) -> Any:
        raise MurmerError("an actor in its own process can't start other actors")

    async def shutdown(self) -> None:
        raise MurmerError("an actor in its own process can't shut the system down")


def _main(connection: Connection, *args: Any) -> None:
    # Ctrl+C reaches every process in the terminal. Let the parent handle it.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    asyncio.run(_run(_Pipe(connection), *args))


async def _run(
    pipe: _Pipe,
    facts: dict[str, Any],
    codec: Codec,
    label: str,
    factory: Callable,
    args: tuple,
    kwargs: dict,
) -> None:
    parent = _Parent(pipe, facts)
    messages: asyncio.Queue[tuple] = asyncio.Queue()
    threading.Thread(
        target=_listen, args=(pipe, parent, asyncio.get_running_loop(), messages), daemon=True
    ).start()

    try:
        host = _Host(factory(*args, **kwargs), label, _ChildSystem(parent, codec))
    except Exception as exc:
        pipe.send("ready", type(exc).__qualname__, str(exc), traceback.format_exc())
        return
    pipe.send("ready")

    answer = {"call": host._murmer_dispatch, "terminated": host._murmer_terminated}
    while (message := await messages.get())[0] != "exit":
        kind, *rest = message
        reply = answer[kind](*rest)
        if not isinstance(reply, bytes):
            try:
                reply = await reply
            except asyncio.CancelledError as exc:
                reply = _encode_exception(exc)
        pipe.send("reply", reply)


def _listen(
    pipe: _Pipe, parent: _Parent, loop: asyncio.AbstractEventLoop, messages: asyncio.Queue
) -> None:
    while True:
        try:
            message = pipe.connection.recv()
        except (EOFError, OSError):
            # The parent is gone, so nobody wants what the actor is working on.
            os._exit(1)
        if message[0] == "answer":
            parent.answered(*message[1:])
        else:
            loop.call_soon_threadsafe(messages.put_nowait, message)
