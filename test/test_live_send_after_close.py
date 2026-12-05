# SPDX-License-Identifier: Apache-2.0
"""A live session that ends while ICE is still checking: what aioice leaves
behind, and what the publisher and the bridge's loop do about it.

aioice's `close()` closes its sockets and leaves its connectivity checks
running. Every check still in flight retransmits once onto the closed
socket, which asyncio logs as an ERROR traceback; and with the server's
candidates trickled and never ended, the check loop itself polls until the
process ends. `live._end_remote_candidates` ends the candidates right after
the close, so aioice winds its checks down itself. `live.drop_sends_after_close`
turns what still sends on the closed socket into one DEBUG line, and leaves
everything else asyncio reports as it was.

The first half works on aioice's `StunProtocol` alone and is deterministic:
one request, one closed socket, one retransmission timer. The second half is
the whole publisher against a second aiortc peer in this process, whose
answer names unreachable candidates first, so that checks are still in
flight when the publisher stops.

Not `caplog`: pytest disables propagation for every logger in this suite
(see test_live.py's `_CapturingHandler`), so the records are taken from the
two loggers themselves.
"""

import asyncio  # noqa: I001
import contextlib
import functools
import gc
import logging
import socket
from dataclasses import dataclass
from typing import List

import aioice.ice
import pytest
from aioice import stun
from aioice.ice import StunProtocol
from aiortc import RTCConfiguration, RTCPeerConnection, RTCSessionDescription

from fleetless_bridge import live
from fleetless_bridge.camera import LatestFrameHolder
from fleetless_bridge.live import LivePublisher, LiveStartError, drop_sends_after_close
from fleetless_bridge.livekit_signal import JoinInfo
from test_live import (
    _capturing,
    _FakeConnection,
    _FakeIceTransport,
    _FakeSender,
    _FakeSignal,
    _FakeTrack,
    _FakeTransceiver,
    _publisher,
)

DROPPED = "A send on a closed live connection was dropped ({})"
ABANDONED = "A request on a closed live connection was abandoned ({})"


@dataclass
class _Line:
    name: str
    levelno: int
    message: str
    exception: str


class _Records(logging.Handler):
    """Keeps what a record says, and never the record: a record holds its
    traceback, the traceback the frames, and the frames what an abandoned
    connection left behind, which would then be collected in some later
    test, or at the interpreter's exit, instead of here."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        exc = record.exc_info[1] if record.exc_info else None
        self.records.append(
            _Line(
                name=record.name,
                levelno=record.levelno,
                message=record.getMessage(),
                exception="" if exc is None else "{}: {}".format(type(exc).__name__, exc),
            )
        )


class _Logs:
    """What `asyncio` writes at ERROR, and the backstop's DEBUG lines on
    `fleetless_bridge.live` (a dropped send, an abandoned request), for as
    long as the `with` lasts."""

    def __enter__(self):
        self._asyncio = _Records()
        self._live = _Records()
        self._asyncio_logger = logging.getLogger("asyncio")
        self._live_logger = logging.getLogger("fleetless_bridge.live")
        self._live_level = self._live_logger.level
        self._asyncio_logger.addHandler(self._asyncio)
        self._live_logger.addHandler(self._live)
        self._live_logger.setLevel(logging.DEBUG)
        return self

    def __exit__(self, *exc_info):
        self._asyncio_logger.removeHandler(self._asyncio)
        self._live_logger.removeHandler(self._live)
        self._live_logger.setLevel(self._live_level)

    def asyncio_errors(self) -> List[str]:
        return [line.message for line in self.asyncio_error_lines()]

    def asyncio_error_lines(self) -> List[_Line]:
        return [line for line in self._asyncio.records if line.levelno >= logging.ERROR]

    def dropped(self) -> List[str]:
        prefixes = (DROPPED.split("(")[0], ABANDONED.split("(")[0])
        return [
            line.message
            for line in self._live.records
            if line.levelno == logging.DEBUG and line.message.startswith(prefixes)
        ]


# --- one STUN request, one closed socket -------------------------------------


class _Receiver:
    """The `Connection` a `StunProtocol` reports to. Nothing arrives here:
    the request goes to a socket that never answers."""

    def __str__(self):
        return "receiver"

    def data_received(self, data, component):
        pass

    def request_received(self, message, addr, protocol, raw_data):
        pass


async def _stun_protocol():
    _, protocol = await asyncio.get_running_loop().create_datagram_endpoint(
        lambda: StunProtocol(_Receiver()), local_addr=("127.0.0.1", 0)
    )
    return protocol


def _binding_request():
    return stun.Message(message_method=stun.Method.BINDING, message_class=stun.Class.REQUEST)


@pytest.fixture
def silent_address():
    """A bound UDP socket that never reads, so a request to it is never
    answered and never refused."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    yield sock.getsockname()
    sock.close()


@pytest.mark.parametrize("installed", [True, False], ids=["installed", "control"])
def test_a_retransmission_onto_a_closed_socket_is_one_debug_line(silent_address, installed):
    async def scenario():
        if installed:
            drop_sends_after_close(asyncio.get_running_loop())
        protocol = await _stun_protocol()
        request = asyncio.ensure_future(protocol.request(_binding_request(), silent_address))
        await asyncio.sleep(0.05)
        await protocol.close()
        # Past the first retransmission: aioice's RETRY_RTO is 0.5 s.
        await asyncio.sleep(0.8)
        # It never ends by itself: the retransmission raised before it could
        # arm the next one or fail the request.
        assert not request.done()
        request.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await request

    with _Logs() as logs:
        asyncio.run(scenario())
    if installed:
        assert logs.asyncio_errors() == []
        assert logs.dropped() == [DROPPED.format("Transaction.__retry")]
    else:
        errors = logs.asyncio_errors()
        assert len(errors) == 1, errors
        assert errors[0].startswith("Exception in callback Transaction.__retry()")
        assert logs.dropped() == []


@pytest.mark.parametrize("installed", [True, False], ids=["installed", "control"])
def test_a_request_started_after_the_close_is_one_debug_line(silent_address, installed):
    async def scenario():
        if installed:
            drop_sends_after_close(asyncio.get_running_loop())
        protocol = await _stun_protocol()
        await protocol.close()
        request = asyncio.ensure_future(protocol.request(_binding_request(), silent_address))
        await asyncio.sleep(0.05)
        assert request.done()
        # Nobody retrieves its exception: asyncio reports it when the task
        # is collected.
        del request
        gc.collect()

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    if installed:
        assert logs.asyncio_errors() == []
        assert logs.dropped() == [DROPPED.format("StunProtocol.request")]
    else:
        errors = logs.asyncio_errors()
        assert len(errors) == 1, errors
        assert errors[0].startswith("Task exception was never retrieved")
        assert logs.dropped() == []


@pytest.mark.parametrize("installed", [True, False], ids=["installed", "control"])
def test_the_request_a_dropped_retransmission_leaves_is_one_debug_line(silent_address, installed):
    """The request of the first test, not cancelled this time but left, the
    way aioice leaves a check it has lost track of. Its retransmission
    raised, so it waits for good; once nothing holds it, it is collected
    pending."""

    async def scenario():
        if installed:
            drop_sends_after_close(asyncio.get_running_loop())
        protocol = await _stun_protocol()
        request = asyncio.ensure_future(protocol.request(_binding_request(), silent_address))
        await asyncio.sleep(0.05)
        await protocol.close()
        await asyncio.sleep(0.8)
        assert not request.done()
        del request, protocol
        gc.collect()

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    if installed:
        assert logs.asyncio_errors() == []
        assert logs.dropped() == [
            DROPPED.format("Transaction.__retry"),
            ABANDONED.format("StunProtocol.request"),
        ]
    else:
        assert [error.split("\n")[0] for error in logs.asyncio_errors()] == [
            "Exception in callback Transaction.__retry()",
            "Task was destroyed but it is pending!",
        ]
        assert logs.dropped() == []


async def _waits_on(request):
    return await request


def _abandoned(silent_address, order):
    """A request left waiting for good, collected in the `order` given.

    The collector finalises a garbage cycle in no fixed order. `task-first`:
    the chain of awaited coroutines is still whole, so it ends in the STUN
    transaction (asked about while the request is still waiting, which is
    the same picture). `coroutine-first`: the task's own coroutine is closed,
    and nothing of the chain is left. `cut-in-the-middle`: an outer
    coroutine of aioice's, like a connectivity check, still waits on a
    request the collector already closed. `outside-aioice`: the same request,
    waited on by a coroutine that is not aioice's."""

    async def scenario():
        loop = asyncio.get_running_loop()
        drop_sends_after_close(loop)
        protocol = await _stun_protocol()
        inner = protocol.request(_binding_request(), silent_address)
        if order == "cut-in-the-middle":
            outer = _compiled(
                "async def check_start(request):\n    return await request\n",
                "/usr/lib/python3/dist-packages/aioice/ice.py",
                "check_start",
            )(inner)
        elif order == "outside-aioice":
            outer = _waits_on(inner)
        else:
            outer = inner
        task = asyncio.ensure_future(outer)
        await asyncio.sleep(0.05)
        if order == "task-first":
            loop.call_exception_handler(
                {"message": "Task was destroyed but it is pending!", "task": task}
            )
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            await protocol.close()
            return
        await protocol.close()
        await asyncio.sleep(0.8)
        assert not task.done()
        if order == "coroutine-first":
            task.get_coro().close()
        elif order == "cut-in-the-middle":
            task.get_coro().cr_await.close()
        del task, protocol, inner, outer
        gc.collect()

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    return logs


@pytest.mark.parametrize(
    "order, name",
    [
        ("task-first", "StunProtocol.request"),
        ("coroutine-first", "StunProtocol.request"),
        ("cut-in-the-middle", "check_start"),
    ],
)
def test_an_abandoned_request_is_recognised_whichever_the_collector_finalises_first(
    silent_address, order, name
):
    logs = _abandoned(silent_address, order)
    assert logs.asyncio_errors() == []
    retransmission = [] if order == "task-first" else [DROPPED.format("Transaction.__retry")]
    assert logs.dropped() == retransmission + [ABANDONED.format(name)]  # noqa: RUF005


def test_a_request_waited_on_from_outside_aioice_keeps_its_error_line(silent_address):
    logs = _abandoned(silent_address, "outside-aioice")
    assert [error.split("\n")[0] for error in logs.asyncio_errors()] == [
        "Task was destroyed but it is pending!"
    ]
    assert logs.dropped() == [DROPPED.format("Transaction.__retry")]


@pytest.mark.parametrize("closed_first", [False, True], ids=["task-first", "coroutine-first"])
def test_a_task_destroyed_pending_outside_aioice_keeps_its_error_line(closed_first):
    async def waits_for_good(future):
        await future

    async def scenario():
        drop_sends_after_close(asyncio.get_running_loop())
        waiting = asyncio.ensure_future(waits_for_good(asyncio.get_running_loop().create_future()))
        await asyncio.sleep(0.01)
        assert not waiting.done()
        if closed_first:
            waiting.get_coro().close()
        del waiting
        gc.collect()

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    assert [error.split("\n")[0] for error in logs.asyncio_errors()] == [
        "Task was destroyed but it is pending!"
    ]
    assert logs.dropped() == []


@pytest.mark.parametrize(
    "file, name, abandoned",
    [
        ("stun.py", "run", True),
        ("ice.py", "request", True),
        ("ice.py", "check_start", True),
        ("ice.py", "query_consent", True),
        ("ice.py", "get_event", False),
        ("ice.py", "run", False),
        ("stun.py", "request", False),
    ],
)
def test_a_closed_coroutine_of_aioice_counts_only_if_it_waits_on_a_stun_transaction(
    file, name, abandoned
):
    """Where the collector closed the task's own coroutine first, which a
    plain collection does, the coroutine's file and name are all that is
    left. Only aioice's four that wait on a STUN transaction count, each in
    its own file."""
    waits = _compiled(
        "async def {}(future):\n    return await future\n".format(name),
        "/usr/lib/python3/dist-packages/aioice/" + file,
        name,
    )

    async def scenario():
        drop_sends_after_close(asyncio.get_running_loop())
        waiting = asyncio.ensure_future(waits(asyncio.get_running_loop().create_future()))
        await asyncio.sleep(0.01)
        assert not waiting.done()
        waiting.get_coro().close()
        del waiting
        gc.collect()

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    if abandoned:
        assert logs.asyncio_errors() == []
        assert logs.dropped() == [ABANDONED.format(name)]
    else:
        assert [error.split("\n")[0] for error in logs.asyncio_errors()] == [
            "Task was destroyed but it is pending!"
        ]
        assert logs.dropped() == []


@pytest.mark.parametrize("order", ["collected", "whole-chain"])
def test_a_real_connections_pending_get_event_keeps_its_error_line(order):
    """An aioice task that waits on something other than a STUN transaction:
    `Connection.get_event` on its event queue, the connection dropped and
    no STUN anywhere. `collected`: a plain collection. `whole-chain`: asked
    about while it still waits, so the chain is whole and ends in asyncio's
    queue."""

    async def scenario():
        loop = asyncio.get_running_loop()
        drop_sends_after_close(loop)
        connection = aioice.ice.Connection(ice_controlling=True)
        waiting = asyncio.ensure_future(connection.get_event())
        await asyncio.sleep(0.01)
        assert not waiting.done()
        if order == "whole-chain":
            loop.call_exception_handler(
                {"message": "Task was destroyed but it is pending!", "task": waiting}
            )
            waiting.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await waiting
            return
        del waiting, connection
        gc.collect()
        await asyncio.sleep(0)

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
    assert [error.split("\n")[0] for error in logs.asyncio_errors()] == [
        "Task was destroyed but it is pending!"
    ]
    assert logs.dropped() == []


# --- what does not have the shape --------------------------------------------


def _plain_attribute_error():
    # The message of a closed transport's, and no asyncio or aioice frame.
    nothing = None
    return nothing.sendto


def _plain_value_error():
    raise ValueError("not a send")


async def _send_on_a_closed_plain_transport():
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        asyncio.DatagramProtocol, local_addr=("127.0.0.1", 0)
    )
    transport.close()
    # `connection_lost` runs on the next turn of the loop; from then on the
    # transport holds neither its socket nor its loop.
    await asyncio.sleep(0.01)
    loop.call_soon(transport.sendto, b"x", ("127.0.0.1", 9))


async def _plain_callback(callback):
    asyncio.get_running_loop().call_soon(callback)


_UNMATCHED = {
    "an AttributeError in a plain callback": lambda: _plain_callback(_plain_attribute_error),
    "sendto on a closed transport without aioice": _send_on_a_closed_plain_transport,
    "a ValueError in a callback": lambda: _plain_callback(_plain_value_error),
}


def _error_records(failure, installed):
    async def scenario():
        if installed:
            drop_sends_after_close(asyncio.get_running_loop())
        await failure()
        await asyncio.sleep(0.05)

    with _Logs() as logs:
        asyncio.run(scenario())
    return logs


@pytest.mark.parametrize("name", list(_UNMATCHED))
def test_what_does_not_have_the_shape_keeps_its_error_line_unchanged(name):
    with_handler = _error_records(_UNMATCHED[name], installed=True)
    without = _error_records(_UNMATCHED[name], installed=False)

    def described(logs):
        return [
            (line.name, line.levelno, line.message, line.exception)
            for line in logs.asyncio_error_lines()
        ]

    assert len(described(without)) == 1, described(without)
    assert described(with_handler) == described(without)
    assert with_handler.dropped() == []


# --- the handler never raises --------------------------------------------------


def _compiled(source, filename, name):
    namespace = {}
    exec(compile(source, filename, "exec"), namespace)
    return namespace[name]


def _exception_with_the_shape():
    """An `AttributeError` raised in a function `sendto` of a file
    `asyncio/selector_events.py`, called from a file under `aioice`: the
    frames the handler reads, without aioice's own code."""
    sendto = _compiled(
        "def sendto():\n"
        "    raise AttributeError(\"'NoneType' object has no attribute 'sendto'\")\n",
        "/usr/lib/python3/asyncio/selector_events.py",
        "sendto",
    )
    send_stun = _compiled(
        "def send_stun(sendto):\n    sendto()\n",
        "/usr/lib/python3/dist-packages/aioice/ice.py",
        "send_stun",
    )
    try:
        send_stun(sendto)
    except AttributeError as exc:
        return exc
    raise AssertionError("send_stun did not raise")


class _HandleThatCannotBeRead:
    @property
    def _callback(self):
        raise RuntimeError("cannot be read")


def test_the_handler_never_raises_and_hands_on_what_it_cannot_read():
    async def scenario():
        loop = asyncio.get_running_loop()
        drop_sends_after_close(loop)
        nameless = asyncio.Handle(functools.partial(int), (), loop)
        loop.call_exception_handler({"message": "nothing to look at"})
        loop.call_exception_handler(
            {"message": "no traceback", "exception": AttributeError("no traceback")}
        )
        loop.call_exception_handler(
            {"message": "a nameless handle", "exception": ValueError("x"), "handle": nameless}
        )
        loop.call_exception_handler(
            {"message": "dropped", "exception": _exception_with_the_shape(), "handle": nameless}
        )
        loop.call_exception_handler(
            {
                "message": "a handle that cannot be read",
                "exception": _exception_with_the_shape(),
                "handle": _HandleThatCannotBeRead(),
            }
        )

    with _Logs() as logs:
        asyncio.run(scenario())
    first_lines = [message.split("\n")[0] for message in logs.asyncio_errors()]
    assert first_lines == [
        "nothing to look at",
        "no traceback",
        "a nameless handle",
        "a handle that cannot be read",
    ]
    assert logs.dropped() == [DROPPED.format("unknown")]


# --- the teardown ends the candidates -----------------------------------------


class _TwoTransceivers(_FakeConnection):
    """A connection with two transceivers, each on an ICE transport of its
    own, that records when it is closed and can be told to fail closing."""

    def __init__(self, first, second, events, *, fail_close=None):
        super().__init__(sender=_FakeSender(ice_transport=first))
        self._second = _FakeTransceiver(_FakeSender(ice_transport=second))
        self._events = events
        self._fail_close = fail_close

    def getTransceivers(self):
        return [_FakeTransceiver(self.sender), self._second]

    async def close(self):
        self._events.append("pc.close")
        await super().close()
        if self._fail_close is not None:
            raise self._fail_close


def _two_transceivers_stopped(*, fail_close=None):
    events = []
    first = _FakeIceTransport(events=events)
    second = _FakeIceTransport(events=events)

    async def scenario():
        connection = _TwoTransceivers(first, second, events, fail_close=fail_close)
        pub = _publisher(_FakeSignal(), connection, _FakeTrack())
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    return events, first, second, [line for line in handler.messages if line.startswith("Error")]


def test_the_teardown_ends_the_candidates_of_every_ice_transport_after_the_close():
    events, first, second, errors = _two_transceivers_stopped()
    assert events == [
        "pc.close",
        ("addRemoteCandidate", first, None),
        ("addRemoteCandidate", second, None),
    ]
    assert errors == []


def test_a_close_that_raises_still_ends_the_candidates():
    events, first, second, errors = _two_transceivers_stopped(
        fail_close=RuntimeError("wss://media.example/rtc?access_token=tok-1")
    )
    assert events == [
        "pc.close",
        ("addRemoteCandidate", first, None),
        ("addRemoteCandidate", second, None),
    ]
    assert errors == ["Error closing a live peer connection: RuntimeError"]


def test_an_end_of_candidates_that_raises_is_named_and_the_teardown_goes_on():
    ice = _FakeIceTransport(fail=RuntimeError("wss://media.example/rtc?access_token=tok-1"))
    connection = _FakeConnection(sender=_FakeSender(ice_transport=ice))
    signal = _FakeSignal()

    async def scenario():
        pub = _publisher(signal, connection, _FakeTrack())
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    said = [line for line in handler.messages if line.startswith("Error")]
    assert said == ["Error ending the ICE candidates of a live connection: RuntimeError"]
    assert not [line for line in handler.messages if "tok-1" in line]
    assert connection.close_calls == 1
    assert signal.close_calls == 1


def test_a_connection_without_a_remote_description_is_closed_without_it():
    ice = _FakeIceTransport()
    connection = _FakeConnection(sender=_FakeSender(ice_transport=ice))

    async def scenario():
        pub = _publisher(
            _FakeSignal(fail_offer=RuntimeError("no answer")), connection, _FakeTrack()
        )
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "tok-1")

    asyncio.run(scenario())
    assert ice.remote_candidates == []
    assert connection.close_calls == 1


# --- the publisher, end to end -------------------------------------------------

#: The answer's unreachable candidates: host candidates in 192.0.2.0/24
#: (TEST-NET-1, which nobody answers), above every real one.
UNREACHABLE_CANDIDATES = 8
#: When the answering side's real candidates arrive, the way LiveKit trickles
#: its own after the answer. Every stop in the window comes before it.
TRICKLE_AFTER_S = 0.3
#: What a stop is given to show what it left: past every retransmission a
#: check in flight at the stop has left, then a collection.
SETTLE_S = 2.0
#: How long a check loop that is still running would be counted for.
POLL_WINDOW_S = 0.5


class _UnreachableFirstSignal:
    """The room conversation, played by a second peer connection in this
    process. Its answer names `UNREACHABLE_CANDIDATES` candidates nobody
    answers, above its own, which follow `TRICKLE_AFTER_S` later as trickle:
    the publisher's checks are in flight for as long as a test needs."""

    def __init__(self, answering):
        self._answering = answering
        self._callbacks = {}
        self._trickle = None

    def bind(self, callbacks):
        self._callbacks = callbacks
        return self

    async def connect(self):
        return JoinInfo(room_sid="RM_1", room_name="room-1", server_version="1.13.5")

    async def add_track(self, cid, name, width, height, *, source="CAMERA", bitrate=None):
        return {"cid": cid, "track": {"sid": "TR_camera", "name": name}}

    async def send_offer(self, sdp):
        await self._answering.setRemoteDescription(RTCSessionDescription(sdp=sdp, type="offer"))
        await self._answering.setLocalDescription(await self._answering.createAnswer())
        lines = self._answering.localDescription.sdp.split("\r\n")
        own = [line[len("a=") :] for line in lines if line.startswith("a=candidate:")]
        mid = next(line[len("a=mid:") :] for line in lines if line.startswith("a=mid:"))
        kept = [
            line
            for line in lines
            if not line.startswith("a=candidate:") and line != "a=end-of-candidates"
        ]
        unreachable = [
            "a=candidate:U{0} 1 udp {1} 192.0.2.{2} {3} typ host".format(
                index, 2147483647 - index, 10 + index, 40000 + index
            )
            for index in range(UNREACHABLE_CANDIDATES)
        ]
        at = next(i for i, line in enumerate(kept) if line.startswith("a=mid:")) + 1

        def trickle():
            for candidate in own:
                self._callbacks["on_trickle"](
                    {"candidate": candidate, "sdpMid": mid, "sdpMLineIndex": 0}
                )

        self._trickle = asyncio.get_running_loop().call_later(TRICKLE_AFTER_S, trickle)
        return "\r\n".join(kept[:at] + unreachable + kept[at:])

    async def close(self):
        if self._trickle is not None:
            self._trickle.cancel()


@dataclass
class _Left:
    """What one stop left behind."""

    state_at_stop: str
    errors: List[str]
    dropped: List[str]
    pending: List[str]
    check_loop_calls: int


@pytest.fixture
def check_loop_calls(monkeypatch):
    """How often any aioice connection runs its check loop's step."""
    calls = [0]
    original = aioice.ice.Connection.check_periodic

    def counting(self):
        calls[0] += 1
        return original(self)

    monkeypatch.setattr(aioice.ice.Connection, "check_periodic", counting)
    return calls


async def _until(condition, timeout, what):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("timed out waiting for " + what)
        await asyncio.sleep(0.02)


async def _stop_while_checking(delay, logs, calls):
    """Start a publisher, stop it `delay` s after `start()` returned (`None`:
    once ICE has completed), and say what the stop left behind."""
    answering = RTCPeerConnection(RTCConfiguration(iceServers=[]))
    signal = _UnreachableFirstSignal(answering)
    connections = []

    def connection_factory(ice_servers):
        connection = RTCPeerConnection(RTCConfiguration(iceServers=[]))
        connections.append(connection)
        return connection

    publisher = LivePublisher(
        holder=LatestFrameHolder(),
        width=64,
        height=48,
        fps=10,
        bitrate_kbps=300,
        connection_factory=connection_factory,
        signal_factory=lambda url, token, **callbacks: signal.bind(callbacks),
    )
    errors_before, dropped_before = len(logs.asyncio_errors()), len(logs.dropped())
    await publisher.start("wss://media.example", "room-1", "test-token")
    if delay is None:
        await _until(
            lambda: connections[0].iceConnectionState in ("completed", "connected"),
            10.0,
            "ICE to complete",
        )
    else:
        await asyncio.sleep(delay)
    state_at_stop = connections[0].iceConnectionState
    await publisher.stop()
    await answering.close()
    await asyncio.sleep(SETTLE_S)
    gc.collect()
    calls[0] = 0
    await asyncio.sleep(POLL_WINDOW_S)
    current = asyncio.current_task()
    pending = sorted(
        getattr(task.get_coro(), "__qualname__", repr(task))
        for task in asyncio.all_tasks()
        if task is not current and not task.done()
    )
    return _Left(
        state_at_stop=state_at_stop,
        errors=logs.asyncio_errors()[errors_before:],
        dropped=logs.dropped()[dropped_before:],
        pending=pending,
        check_loop_calls=calls[0],
    )


def test_a_publisher_stopped_while_ice_is_checking_leaves_nothing_behind(check_loop_calls):
    """The bridge's configuration: the publisher as shipped, and the handler
    on the loop as `main.py` installs it. Nothing reaches the handler either:
    the ended candidates leave aioice nothing to send after the close."""
    delays = (0, 0.05, 0.1, 0.2, None)
    left = {}

    async def scenario():
        drop_sends_after_close(asyncio.get_running_loop())
        for delay in delays:
            left[delay] = await _stop_while_checking(delay, logs, check_loop_calls)

    with _Logs() as logs:
        asyncio.run(scenario())
        gc.collect()
        after_the_loop = logs.asyncio_errors()

    assert {delay: left[delay].state_at_stop for delay in delays} == {
        0: "checking",
        0.05: "checking",
        0.1: "checking",
        0.2: "checking",
        None: "completed",
    }
    assert {
        delay: (stop.errors, stop.dropped, stop.pending, stop.check_loop_calls)
        for delay, stop in left.items()
    } == {delay: ([], [], [], 0) for delay in delays}
    assert after_the_loop == []


def test_without_either_the_same_stop_leaves_a_burst_and_a_check_loop_running(
    check_loop_calls, monkeypatch
):
    """The control for the test above: the candidates are not ended, and no
    handler is installed."""

    async def not_ended(pc):
        return None

    monkeypatch.setattr(live, "_end_remote_candidates", not_ended)

    async def scenario():
        return await _stop_while_checking(0.2, logs, check_loop_calls)

    with _Logs() as logs:
        left = asyncio.run(scenario())
        # What the ended loop left behind is collected here, into this
        # test's records, and not into a later test's.
        gc.collect()

    assert left.state_at_stop == "checking"
    assert left.errors, "no traceback: the stop did not land while checks were in flight"
    assert all(
        error.startswith("Exception in callback Transaction.__retry()") for error in left.errors
    ), left.errors
    assert "RTCPeerConnection.__connect" in left.pending
    assert left.check_loop_calls > 0
