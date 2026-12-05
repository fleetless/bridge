# SPDX-License-Identifier: Apache-2.0
"""Live video publish to LiveKit — the orchestration only: join, publish,
negotiate, feed frames from camera.LatestFrameHolder, and what to report when
any of that fails. `signal_factory`/`connection_factory`/`track_factory` are
injectable seams shaped like client.py's own `connect`, so none of this needs
a real LiveKit server. The room conversation itself is test_livekit_signal.py's
subject; the one real smoke test against the dev server lives outside the
automated suite, same split as the physical webcam.

`CameraTrack` is tested for real, not through a fake: it is a local object
with no network of its own, and the two things it decides — when a frame is
produced and what timestamp it carries — are exactly what a fake would have
to invent.
"""

import asyncio
import concurrent.futures
import gc
import logging
import re
import time
import traceback
import weakref

import numpy as np
import pytest
from aioice import stun
from aiortc import RTCIceGatherer, RTCIceServer, RTCPeerConnection
from aiortc.mediastreams import MediaStreamError

from fleetless_bridge.camera import LatestFrameHolder
from fleetless_bridge.live import (
    EARLY_FRAME_MIN_INTERVAL_S,
    SENDER_ENCODER_ATTR,
    CameraTrack,
    LivePublisher,
    LiveStartError,
    _default_connection_factory,
    _ice_servers_without_stun,
)
from fleetless_bridge.livekit_signal import IceServer, JoinInfo

ANSWER_SDP = "v=0\r\no=- 0 0 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\n"


# --- fakes -------------------------------------------------------------------


class _FakeEncoder:
    def __init__(self, target_bitrate=3_000_000):
        self.target_bitrate = target_bitrate


class _FakeIceTransport:
    """The `RTCIceTransport` under a sender's DTLS transport: what the
    teardown tells it about remote candidates after the close."""

    def __init__(self, *, fail=None, events=None):
        self.remote_candidates = []
        self._fail = fail
        self._events = events

    async def addRemoteCandidate(self, candidate):
        if self._events is not None:
            self._events.append(("addRemoteCandidate", self, candidate))
        if self._fail is not None:
            raise self._fail
        self.remote_candidates.append(candidate)


class _FakeDtlsTransport:
    def __init__(self, ice_transport):
        self.transport = ice_transport


class _FakeTransceiver:
    def __init__(self, sender):
        self.sender = sender


class _FakeSender:
    """The `RTCRtpSender` half `LivePublisher` touches: the track it pulls
    from, the keyframe request, the private attribute the encoder lives
    behind, and the transports under it."""

    def __init__(self, *, encoder=None, with_encoder_attr=True, ice_transport=None):
        self.replaced = []
        self.keyframes = 0
        self.transport = _FakeDtlsTransport(
            ice_transport if ice_transport is not None else _FakeIceTransport()
        )
        if with_encoder_attr:
            setattr(self, SENDER_ENCODER_ATTR, encoder)

    def replaceTrack(self, track):
        self.replaced.append(track)

    def _send_keyframe(self):
        self.keyframes += 1


class _FakeOffer:
    def __init__(self, sdp):
        self.sdp = sdp
        self.type = "offer"


class _FakeConnection:
    def __init__(self, *, ice_servers=(), fail_offer=False, fail_local=None, sender=None):
        self.ice_servers = ice_servers
        self.added_tracks = []
        self.local_descriptions = []
        self.remote_descriptions = []
        self.remote_candidates = []
        self.close_calls = 0
        self.connectionState = "new"
        self.localDescription = _FakeOffer("v=0\r\nlocal-offer\r\n")
        self._handlers = {}
        self._fail_offer = fail_offer
        self._fail_local = fail_local
        self.sender = sender if sender is not None else _FakeSender()

    def on(self, event, callback):
        self._handlers[event] = callback
        return callback

    def fire(self, event, *args):
        handler = self._handlers.get(event)
        if handler is not None:
            handler(*args)

    def addTrack(self, track):
        self.added_tracks.append(track)
        return self.sender

    def getTransceivers(self):
        return [_FakeTransceiver(self.sender)]

    @property
    def remoteDescription(self):
        return self.remote_descriptions[-1] if self.remote_descriptions else None

    async def createOffer(self):
        if self._fail_offer:
            raise RuntimeError("no transceiver")
        return _FakeOffer("v=0\r\nlocal-offer\r\n")

    async def setLocalDescription(self, description):
        self.local_descriptions.append(description)
        if self._fail_local is not None:
            raise self._fail_local

    async def setRemoteDescription(self, description):
        # The real one awaits I/O, which lets anything already queued on the
        # loop run *before* the description is applied. Without this yield the
        # harness cannot reach that state at all: a candidate handed over too
        # early would still be delivered late enough to be accepted, and the
        # test would pass for a publisher that does not hold candidates.
        await asyncio.sleep(0)
        self.remote_descriptions.append(description)

    async def addIceCandidate(self, candidate):
        # aiortc 1.14.0 refuses a candidate offered before the remote
        # description is applied — "addIceCandidate called without remote
        # description", warned and dropped. Modelled here rather than
        # described, because without it a candidate handed over too early
        # arrives anyway and the test cannot tell the two states apart.
        if not self.remote_descriptions:
            raise RuntimeError("addIceCandidate called without remote description")
        self.remote_candidates.append(candidate)

    async def close(self):
        self.close_calls += 1
        self.connectionState = "closed"
        self.fire("connectionstatechange")


class _FakeSignal:
    """The `SignalClient` half `LivePublisher` drives, plus `fire_*` so a test
    can play the server's side of a callback."""

    def __init__(
        self,
        *,
        join=None,
        fail_connect=None,
        fail_add_track=None,
        fail_offer=None,
        track_sid="TR_camera",
        trickle_with_answer=(),
    ):
        self.calls = []
        self._trickle_with_answer = list(trickle_with_answer)
        self.close_calls = 0
        self.callbacks = {}
        #: Set by `_publisher`'s `signal_factory` the moment `start()` builds
        #: this signal -- (url, token) as start() actually forwarded them.
        self.connect_args = None
        self._join = join or JoinInfo(
            room_sid="RM_1",
            room_name="room-1",
            server_version="1.13.5",
            ice_servers=(IceServer(urls=("stun:stun.example:3478",)),),
        )
        self._fail_connect = fail_connect
        self._fail_add_track = fail_add_track
        self._fail_offer = fail_offer
        self._track_sid = track_sid

    async def connect(self):
        self.calls.append("connect")
        if self._fail_connect is not None:
            raise self._fail_connect
        return self._join

    async def add_track(self, cid, name, width, height, *, source="CAMERA", bitrate=None):
        self.calls.append(("add_track", cid, name, width, height, bitrate))
        if self._fail_add_track is not None:
            raise self._fail_add_track
        return {"cid": cid, "track": {"sid": self._track_sid, "name": name}}

    async def send_offer(self, sdp):
        self.calls.append(("send_offer", sdp))
        if self._fail_offer is not None:
            raise self._fail_offer
        # The real server trickles the moment it answers — before this side has
        # finished applying that answer. Reproduced here, not just described:
        # that window is where the candidates aiortc 1.14.0 refuses arrive.
        for init in self._trickle_with_answer:
            self.fire("on_trickle", init)
        return ANSWER_SDP

    async def close(self):
        self.close_calls += 1

    def fire(self, which, argument):
        callback = self.callbacks.get(which)
        if callback is not None:
            callback(argument)


class _FakeTrack:
    """Stands in for `CameraTrack` so a test can see exactly which frames were
    pushed, which a track being pulled by a real encoder cannot reveal."""

    def __init__(self, *, fail_first_n=0):
        self.id = "fake-track-id"
        self.pushed = []
        self.stop_calls = 0
        self.early_frame_requests = 0
        self._fail_first_n = fail_first_n

    def request_early_frame(self):
        self.early_frame_requests += 1

    def push(self, rgb):
        if self._fail_first_n > 0:
            self._fail_first_n -= 1
            raise RuntimeError("push failed")
        self.pushed.append(rgb)

    def stop(self):
        self.stop_calls += 1


def _solid_frame(height=4, width=6):
    return np.zeros((height, width, 3), dtype=np.uint8)


def _publisher(signal, connection, track, **kwargs):
    def signal_factory(url, token, **callbacks):
        # This hop has changed shape before (room.connect(url, token) ->
        # signal_factory(url, token) -> signal_url()) -- exactly what an
        # assertion is for. Checks start() forwarded what it was given, not,
        # say, room_name where token belongs (adjacent parameters, same type).
        signal.connect_args = (url, token)
        signal.callbacks = callbacks
        return signal

    def connection_factory(ice_servers):
        selected = connection.pop(0) if isinstance(connection, list) else connection
        selected.ice_servers = tuple(ice_servers)
        return selected

    def track_factory(width, height, fps, bitrate_kbps):
        if isinstance(track, Exception):
            raise track
        return track

    return LivePublisher(
        holder=kwargs.pop("holder", LatestFrameHolder()),
        width=kwargs.pop("width", 64),
        height=kwargs.pop("height", 48),
        fps=kwargs.pop("fps", 10),
        bitrate_kbps=kwargs.pop("bitrate_kbps", 500),
        signal_factory=signal_factory,
        connection_factory=connection_factory,
        track_factory=track_factory,
        **kwargs,
    )


class _CapturingHandler(logging.Handler):
    """Collects everything this module logs, at any level.

    Not `caplog`: this suite has established repeatedly (`test_main.py`,
    `test_client_writer.py`, `test_livekit_signal.py`) that pytest disables
    propagation for every logger here, so a `caplog` assertion would pass
    unconditionally -- the worst state for a check whose job is noticing a
    missing line.
    """

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def _capturing():
    handler = _CapturingHandler()
    watched = logging.getLogger("fleetless_bridge.live")
    watched.addHandler(handler)
    watched.setLevel(logging.DEBUG)
    return handler, watched


def _started(**kwargs):
    """A publisher that has completed `start()`, with its three fakes."""
    signal = kwargs.pop("signal", None) or _FakeSignal()
    connection = kwargs.pop("connection", None) or _FakeConnection()
    track = kwargs.pop("track", None) or _FakeTrack()
    pub = _publisher(signal, connection, track, **kwargs)
    return pub, signal, connection, track


# --- start -------------------------------------------------------------------


def _turn_failure(code=508, reason="Insufficient Capacity"):
    response = stun.Message(
        stun.Method.ALLOCATE,
        stun.Class.ERROR,
        attributes={"ERROR-CODE": (code, reason)},
    )
    return stun.TransactionFailed(response)


def _turn_join():
    return JoinInfo(
        room_sid="RM_1",
        room_name="room-1",
        ice_servers=(
            IceServer(urls=("stun:stun.example:3478",)),
            IceServer(
                urls=("turns:turn.example:443?transport=tcp", "stun:second.example:3478"),
                username="test-user",
                credential="test-credential",
            ),
        ),
    )


def test_turn_fallback_reuses_session_and_track_without_reporting_loss():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection()
        track = _FakeTrack()
        lost = []
        handler, watched = _capturing()
        try:
            pub = _publisher(signal, [first, second], track, on_lost=lost.append)
            await pub.start("wss://media.example", "room-1", "test-token")
            first.connectionState = "failed"
            first.fire("connectionstatechange")
            before_stop = (signal.close_calls, lost[:], handler.messages[:])
            await pub.stop()
            return signal, first, second, track, before_stop
        finally:
            watched.removeHandler(handler)

    signal, first, second, track, (signal_closes, lost, messages) = asyncio.run(scenario())
    assert first.close_calls == 1
    assert second.added_tracks == [track]
    assert first.added_tracks == [track]
    # Host candidates only: the retry asks neither the relay that just failed
    # nor a STUN server.
    assert second.ice_servers == ()
    assert [
        call for call in signal.calls if isinstance(call, tuple) and call[0] == "add_track"
    ] == [
        ("add_track", "fake-track-id", "camera", 64, 48, 500_000),
    ]
    assert (
        len([call for call in signal.calls if isinstance(call, tuple) and call[0] == "send_offer"])
        == 1
    )
    assert signal.calls.count("connect") == 1
    assert signal_closes == 0
    assert lost == []
    assert not any("disconnected unexpectedly" in message for message in messages)


@pytest.mark.parametrize(
    "second_failure, error_type",
    [
        (RuntimeError("test-token must stay private"), "RuntimeError"),
        (_turn_failure(), "TransactionFailed"),
        (stun.TransactionTimeout(), "TransactionTimeout"),
    ],
)
def test_turn_fallback_reports_second_failure_and_tears_down(second_failure, error_type):
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection(fail_local=second_failure)
        connections = [first, second]
        track = _FakeTrack()
        pub = _publisher(signal, connections, track)
        token = "test-token"
        with pytest.raises(LiveStartError, match=rf"\({error_type}\)") as caught:
            await pub.start("wss://media.example", "room-1", token)
        return first, second, signal, track, connections, caught.value

    first, second, signal, track, connections, error = asyncio.run(scenario())
    assert first.close_calls == 1
    assert second.close_calls == 1
    assert signal.close_calls == 1
    assert track.stop_calls == 1
    assert connections == []
    assert "test-token" not in "".join(
        traceback.format_exception(type(error), error, error.__traceback__)
    )


@pytest.mark.parametrize(
    "join, failure",
    [
        (_turn_join(), RuntimeError("not a TURN transaction")),
        (JoinInfo(ice_servers=(IceServer(urls=("stun:stun.example:3478",)),)), _turn_failure()),
        (JoinInfo(ice_servers=()), stun.TransactionTimeout()),
    ],
)
def test_turn_fallback_does_not_retry_unrelated_gathering_failures(join, failure):
    """The trigger is a TURN transaction failing for a `join` that named a TURN
    server. Anything else failing, or the same failure with no relay in the
    `join` to blame it on, is not this path's to retry."""

    async def scenario():
        signal = _FakeSignal(join=join)
        first = _FakeConnection(fail_local=failure)
        second = _FakeConnection()
        pub = _publisher(signal, [first, second], _FakeTrack())
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "test-token")
        return first, second, signal

    first, second, signal = asyncio.run(scenario())
    assert first.close_calls == 1
    assert second.close_calls == 0
    assert signal.close_calls == 1


@pytest.mark.parametrize(
    "urls",
    [
        ("turn:turn.example:3478",),
        ("TURNS:turn.example:443?transport=tcp",),
        ("turn:turn.example:3478", "https://other.example/ice"),
        ("turn:turn.example:3478", "stuns:secure.example:5349"),
        ("turn:turn.example:3478", "STUN:stun.example:3478"),
    ],
)
def test_turn_fallback_retries_when_the_join_named_no_stun_server(urls):
    """The retry used to need a `stun:` URL to fall back on and gave up
    without one. It asks no server now, so a `join` that names a relay and
    nothing else is retried like any other."""

    async def scenario():
        signal = _FakeSignal(join=JoinInfo(ice_servers=(IceServer(urls=urls),)))
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection()
        track = _FakeTrack()
        pub = _publisher(signal, [first, second], track)
        await pub.start("wss://media.example", "room-1", "test-token")
        await pub.stop()
        return first, second, track

    first, second, track = asyncio.run(scenario())
    assert first.close_calls == 1
    assert second.added_tracks == [track]
    assert second.ice_servers == ()


def test_turn_fallback_hands_the_second_connection_no_ice_server():
    async def scenario():
        join = JoinInfo(
            ice_servers=(
                IceServer(
                    urls=(
                        "turn:turn.example:3478",
                        "https://other.example/ice",
                        "stun:stun.example:3478",
                    )
                ),
                IceServer(
                    urls=(
                        "stuns:secure.example:5349",
                        "STUN:upper.example:3478",
                        "STUNS:upper.example:5349",
                        "ftp://other.example/ice",
                    )
                ),
            )
        )
        signal = _FakeSignal(join=join)
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection()
        pub = _publisher(signal, [first, second], _FakeTrack())
        await pub.start("wss://media.example", "room-1", "test-token")
        await pub.stop()
        return second

    second = asyncio.run(scenario())
    assert second.ice_servers == ()

    # The same argument through the factory production uses: a real peer
    # connection that asks neither a relay nor a STUN server. A fake peer
    # alone accepts anything it is handed.
    async def real_peer():
        pc = _default_connection_factory(second.ice_servers)
        try:
            return _gathering_servers(pc)
        finally:
            await pc.close()

    assert asyncio.run(real_peer()) == (None, None)


def test_turn_fallback_logs_timeout_without_credentials():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(fail_local=stun.TransactionTimeout())
        second = _FakeConnection()
        handler, watched = _capturing()
        try:
            pub = _publisher(signal, [first, second], _FakeTrack())
            await pub.start("wss://media.example", "room-1", "test-token")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    messages = asyncio.run(scenario())
    warnings = [message for message in messages if "TURN" in message]
    assert len(warnings) == 1
    assert "timed out" in warnings[0]
    assert warnings[0].endswith("retrying without TURN")
    assert "turns:turn.example:443" in warnings[0]
    assert not any(
        secret in "".join(messages)
        for secret in (
            "test-user",
            "test-credential",
            "test-token",
            "transport=tcp",
        )
    )


def test_turn_fallback_logs_code_and_redacts_reason_and_url_query():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(
            fail_local=_turn_failure(
                reason="test-user test-credential test-token "
                "test%2Duser test%2Dcredential test%2Dtoken\nFORGED LOG LINE"
            )
        )
        second = _FakeConnection()
        handler, watched = _capturing()
        try:
            pub = _publisher(signal, [first, second], _FakeTrack())
            await pub.start("wss://media.example", "room-1", "test-token")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    messages = asyncio.run(scenario())
    warnings = [message for message in messages if "TURN" in message]
    assert len(warnings) == 1
    assert "508" in warnings[0]
    assert warnings[0].endswith("retrying without TURN")
    assert "turns:turn.example:443" in warnings[0]
    assert "Insufficient Capacity" in warnings[0]
    assert not any(
        secret in "".join(messages)
        for secret in (
            "test-user",
            "test-credential",
            "test-token",
            "transport=tcp",
            "test%2Duser",
            "test%2Dcredential",
            "test%2Dtoken",
            "FORGED LOG LINE",
        )
    )
    assert "\n" not in warnings[0]


def test_turn_fallback_rejects_untrusted_error_code():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(
            fail_local=_turn_failure(code="508\nFORGED LOG LINE", reason="untrusted reason")
        )
        second = _FakeConnection()
        handler, watched = _capturing()
        try:
            pub = _publisher(signal, [first, second], _FakeTrack())
            await pub.start("wss://media.example", "room-1", "test-token")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    messages = asyncio.run(scenario())
    warnings = [message for message in messages if "TURN" in message]
    assert len(warnings) == 1
    assert "unknown TURN error" in warnings[0]
    assert "FORGED LOG LINE" not in "\n".join(messages)
    assert "untrusted reason" not in "\n".join(messages)
    assert "\n" not in warnings[0]


def test_turn_fallback_redacts_unsafe_turn_address():
    async def scenario():
        join = JoinInfo(
            ice_servers=(
                IceServer(urls=("stun:stun.example:3478",)),
                IceServer(urls=("turns:test%2Dtoken.example:443?transport=tcp",)),
            )
        )
        signal = _FakeSignal(join=join)
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection()
        handler, watched = _capturing()
        try:
            pub = _publisher(signal, [first, second], _FakeTrack())
            await pub.start("wss://media.example", "room-1", "test-token")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    messages = asyncio.run(scenario())
    warnings = [message for message in messages if "TURN" in message]
    assert len(warnings) == 1
    assert "[redacted]" in warnings[0]
    assert "test%2Dtoken" not in "\n".join(messages)
    assert "transport=tcp" not in "\n".join(messages)


def test_start_joins_publishes_and_negotiates():
    async def scenario():
        pub, signal, connection, track = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        return signal, connection, track

    signal, connection, track = asyncio.run(scenario())
    # start() must forward exactly the url and token it was given -- not
    # room_name (adjacent parameter, same type), not a stale token from an
    # earlier call.
    assert signal.connect_args == ("wss://media.example", "tok-1")
    assert signal.calls == [
        "connect",
        # `addTrack` before the offer: LiveKit answers an offer for an
        # untold-about track with nothing at all -- order is the contract,
        # not a preference.
        ("add_track", "fake-track-id", "camera", 64, 48, 500_000),
        ("send_offer", "v=0\r\nlocal-offer\r\n"),
    ]
    assert connection.added_tracks == [track]
    assert len(connection.local_descriptions) == 1
    assert [d.sdp for d in connection.remote_descriptions] == [ANSWER_SDP]
    assert connection.remote_descriptions[0].type == "answer"


def test_the_configured_bitrate_reaches_add_track_in_bits_per_second():
    """`bitrate_kbps` is the constructor's unit; `add_track`'s `bitrate` is
    bits per second. This is the one call site doing that conversion -- a
    swapped factor would under- or over-declare the layer by 1000x, while
    every other test's default (500 kbps -> 500_000) stays right by
    coincidence."""

    async def scenario():
        pub, signal, connection, track = _started(bitrate_kbps=250)  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        return signal

    signal = asyncio.run(scenario())
    assert ("add_track", "fake-track-id", "camera", 64, 48, 250_000) in signal.calls


def test_the_ice_servers_from_join_reach_the_connection_factory():
    """The cloud says where its TURN is, in `join`. A publisher that built its
    peer connection without them would work on the dev stack (host-networked,
    every candidate local) and fail on a robot behind NAT — the one case the
    servers exist for."""

    async def scenario():
        signal = _FakeSignal(
            join=JoinInfo(
                room_sid="RM_1",
                room_name="room-1",
                ice_servers=(
                    IceServer(urls=("stun:stun.example:3478",)),
                    IceServer(urls=("turn:turn.example:3478",), username="u", credential="c"),
                ),
            )
        )
        pub, signal, connection, _ = _started(signal=signal)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        return connection

    connection = asyncio.run(scenario())
    assert [s.urls for s in connection.ice_servers] == [
        ("stun:stun.example:3478",),
        ("turn:turn.example:3478",),
    ]
    assert connection.ice_servers[1].username == "u"
    assert connection.ice_servers[1].credential == "c"


# --- the ICE servers the robot asks ---------------------------------------------


def _gathering_servers(pc):
    """The STUN and TURN server a real peer connection will ask while it
    gathers, read where aiortc keeps them: on the aioice connection behind the
    sender's transport."""
    sender = pc.addTrack(CameraTrack(64, 48, 10))
    ice = sender.transport.transport.iceGatherer._connection
    return ice.stun_server, ice.turn_server


def test_the_default_factory_keeps_turn_and_drops_stun():
    """No STUN from the robot: it only ever connects to a media server it can
    reach itself, directly or through TURN, and that server learns the robot's
    address from the first connectivity check. A reflexive candidate adds
    nothing, and asking for one costs the full gathering timeout on every
    interface that reaches no STUN server."""
    servers = _ice_servers_without_stun(
        (
            IceServer(urls=("stun:stun.example:3478", "STUN:upper.example:3478")),
            IceServer(urls=("stuns:secure.example:5349", "STUNS:upper.example:5349")),
            IceServer(
                urls=(
                    "stun:second.example:3478",
                    "turn:turn.example:3478?transport=udp",
                    "turns:turn.example:443?transport=tcp",
                ),
                username="u",
                credential="c",
            ),
        )
    )
    assert [(server.urls, server.username, server.credential) for server in servers] == [
        (
            ["turn:turn.example:3478?transport=udp", "turns:turn.example:443?transport=tcp"],
            "u",
            "c",
        ),
    ]

    async def real_peer():
        pc = _default_connection_factory(
            (
                IceServer(urls=("stun:stun.example:3478",)),
                IceServer(
                    urls=("turn:turn.example:3478?transport=udp",), username="u", credential="c"
                ),
            )
        )
        try:
            return _gathering_servers(pc)
        finally:
            await pc.close()

    assert asyncio.run(real_peer()) == (None, ("turn.example", 3478))


def test_a_stun_only_join_yields_an_empty_list_and_never_none():
    """`iceServers=None` does not mean "none" to aiortc: it means "yours", and
    upstream's own list is a public STUN server. Ubuntu's packages ship that
    list empty, so the trap is shut on a robot today and open on any aiortc
    installed from upstream. It is put back here on purpose: with it open, a
    peer connection given no configuration asks the built-in server, and the
    one from the default factory still asks nobody."""
    stun_only = (IceServer(urls=("stun:stun.example:3478", "stuns:secure.example:5349")),)
    assert _ice_servers_without_stun(stun_only) == []
    assert _ice_servers_without_stun(()) == []

    async def real_peers():
        unconfigured = RTCPeerConnection()
        ours = _default_connection_factory(stun_only)
        try:
            return _gathering_servers(unconfigured), _gathering_servers(ours)
        finally:
            await unconfigured.close()
            await ours.close()

    original = RTCIceGatherer.getDefaultIceServers
    RTCIceGatherer.getDefaultIceServers = classmethod(
        lambda cls: [RTCIceServer(urls="stun:builtin.example:3478")]
    )
    try:
        unconfigured, ours = asyncio.run(real_peers())
    finally:
        RTCIceGatherer.getDefaultIceServers = original
    # The control: the trap is open and this read can see what falls into it.
    assert unconfigured == (("builtin.example", 3478), None)
    assert ours == (None, None)


def test_gathering_does_not_wait_for_a_stun_server_that_never_answers():
    """192.0.2.1 is reserved for documentation and answers nobody. aioice asks
    the STUN server from every host address and then waits five seconds for
    all the answers together, so one address without a route to it used to
    cost every start those five seconds. A real peer connection, because the
    wait is aioice's and no fake has it."""

    async def scenario():
        pc = _default_connection_factory((IceServer(urls=("stun:192.0.2.1:3478",)),))
        try:
            pc.addTrack(CameraTrack(64, 48, 10))
            offer = await pc.createOffer()
            started = time.monotonic()
            await pc.setLocalDescription(offer)
            return time.monotonic() - started
        finally:
            await pc.close()

    assert asyncio.run(scenario()) < 1.0


# --- the start line ------------------------------------------------------------

START_LINE = re.compile(r"^Live publish for (\S+) ready in (\d+) ms$")


def _start_lines(messages):
    return [m.groups() for m in map(START_LINE.match, messages) if m is not None]


def test_a_start_logs_one_line_with_the_slug_and_the_time_it_took():
    """The one number that says how long a viewer waited on this side. It
    counts from the instant the command arrived, not from the call to
    `start()`: whatever the caller did in between is part of the wait."""

    async def scenario():
        handler, watched = _capturing()
        try:
            pub, _, _, _ = _started(slug="front", received_s=time.monotonic() - 0.2)
            await pub.start("wss://media.example", "room-1", "tok-1")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    lines = _start_lines(asyncio.run(scenario()))
    assert len(lines) == 1, lines
    slug, milliseconds = lines[0]
    assert slug == "front"
    # The fakes answer at once, so everything above 200 is this test's own
    # head start and everything far above it would be a wrong clock.
    assert 200 <= int(milliseconds) < 1200


def test_the_start_line_carries_neither_the_url_nor_the_token():
    async def scenario():
        handler, watched = _capturing()
        try:
            pub, _, _, _ = _started(slug="front")
            await pub.start("wss://media.example", "room-1", "tok-secret-1")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    messages = asyncio.run(scenario())
    assert len(_start_lines(messages)) == 1
    assert not any("media.example" in m or "tok-secret-1" in m for m in messages)


def test_without_a_received_instant_the_start_line_counts_from_start():
    """The live proof builds a publisher with no command behind it. The line
    still has to say something true: the time `start()` itself took."""

    async def scenario():
        handler, watched = _capturing()
        try:
            pub, _, _, _ = _started(slug="proof")
            await pub.start("wss://media.example", "room-1", "tok-1")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    lines = _start_lines(asyncio.run(scenario()))
    assert len(lines) == 1, lines
    assert lines[0][0] == "proof"
    assert int(lines[0][1]) < 1000


def test_a_start_that_falls_back_from_turn_still_logs_one_start_line():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        handler, watched = _capturing()
        try:
            pub = _publisher(
                signal,
                [_FakeConnection(fail_local=_turn_failure()), _FakeConnection()],
                _FakeTrack(),
                slug="front",
            )
            await pub.start("wss://media.example", "room-1", "test-token")
            await pub.stop()
            return handler.messages
        finally:
            watched.removeHandler(handler)

    assert len(_start_lines(asyncio.run(scenario()))) == 1


def test_a_failed_start_logs_no_start_line():
    """ "Ready" is a claim. A start that raised must not make it."""

    async def scenario():
        handler, watched = _capturing()
        try:
            pub, _, _, _ = _started(slug="front", connection=_FakeConnection(fail_offer=True))
            with pytest.raises(LiveStartError):
                await pub.start("wss://media.example", "room-1", "tok-1")
            return handler.messages
        finally:
            watched.removeHandler(handler)

    assert _start_lines(asyncio.run(scenario())) == []


def test_start_raises_live_start_error_when_the_join_fails():
    async def scenario():
        signal = _FakeSignal(fail_connect=RuntimeError("connection refused"))
        pub, signal, _, _ = _started(signal=signal)
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "tok-1")
        return signal

    signal = asyncio.run(scenario())
    assert signal.close_calls == 1  # nothing half-open is left behind


def test_a_join_failures_raw_message_reaches_neither_the_error_nor_its_traceback():
    """`token` is a credential, and LiveStartError's own docstring says its
    message becomes `bridgeCameraState.error.message`, sent to the cloud, not
    merely logged. The token rides in the signalling URL's query string, and a
    refused WebSocket handshake puts that whole URL into the library
    exception's text. So the message must not quote it **and** the exception
    must not chain it: a chained cause prints in full in every later
    traceback."""

    # Deliberately low-entropy and says what it is: a realistic secret here
    # is a secret-scanner finding forever, and an always-red instrument stops
    # being read. The test needs a distinctive string, not a realistic one.
    token = "not-a-real-token"

    async def scenario():
        signal = _FakeSignal(
            fail_connect=RuntimeError(
                "401, url=URL('ws://media.example/rtc?access_token=" + token + "')"
            )
        )
        pub, _, _, _ = _started(signal=signal)
        with pytest.raises(LiveStartError) as excinfo:
            await pub.start("wss://media.example", "room-1", token)
        error = excinfo.value
        return str(error), "".join(
            traceback.format_exception(type(error), error, error.__traceback__)
        )

    message, rendered = asyncio.run(scenario())
    assert token not in message
    assert token not in rendered
    assert "RuntimeError" in message  # the type name is what is kept instead


def test_a_publish_failures_raw_message_reaches_neither_the_error_nor_its_traceback():
    """The same rule past the join. The session is authenticated by then, so an
    exception from here is less likely to carry the token — but "less likely"
    is not the standard when the message goes to the cloud."""

    token = "not-a-real-token"

    async def scenario():
        signal = _FakeSignal(
            fail_offer=RuntimeError(
                "offer refused for ws://media.example/rtc?access_token=" + token
            )
        )
        pub, _, _, _ = _started(signal=signal)
        with pytest.raises(LiveStartError) as excinfo:
            await pub.start("wss://media.example", "room-1", token)
        error = excinfo.value
        return str(error), "".join(
            traceback.format_exception(type(error), error, error.__traceback__)
        )

    message, rendered = asyncio.run(scenario())
    assert token not in message
    assert token not in rendered


def test_a_failed_add_track_is_reported_and_tears_both_halves_down():
    async def scenario():
        signal = _FakeSignal(fail_add_track=RuntimeError("publish refused"))
        pub, signal, connection, track = _started(signal=signal)
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "tok-1")
        return signal, connection, track

    signal, connection, track = asyncio.run(scenario())
    # A track that could not be published must not leave a half-open session
    # behind — nothing left listening for it to clean up.
    assert signal.close_calls == 1
    assert connection.close_calls == 1
    assert track.stop_calls == 1


def test_a_failed_offer_is_reported_and_tears_both_halves_down():
    async def scenario():
        pub, signal, connection, _ = _started(connection=_FakeConnection(fail_offer=True))
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "tok-1")
        return signal, connection

    signal, connection = asyncio.run(scenario())
    assert signal.close_calls == 1
    assert connection.close_calls == 1


def test_a_track_factory_failure_is_reported_as_live_start_error_and_tears_down():
    """A raise from `track_factory` used to escape `start()` as a plain
    exception — past the point the session was already open, which
    ros_runtime.py's `except live.LiveStartError` never caught, leaving a
    connected session neither `stop_live` nor `stop_all_live` could ever
    reach."""

    async def scenario():
        pub, signal, connection, _ = _started(track=RuntimeError("no camera hardware"))
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "tok-1")
        return signal, connection

    signal, connection = asyncio.run(scenario())
    assert signal.close_calls == 1
    assert connection.close_calls == 1


# --- stop ---------------------------------------------------------------------


def test_stop_closes_the_connection_and_the_signalling_socket():
    async def scenario():
        pub, signal, connection, track = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        return signal, connection, track

    signal, connection, track = asyncio.run(scenario())
    assert connection.close_calls == 1
    assert signal.close_calls == 1
    assert track.stop_calls == 1


def test_stop_before_start_does_not_raise():
    async def scenario():
        pub, _, _, _ = _started()
        await pub.stop()  # must not raise

    asyncio.run(scenario())


def test_stop_is_idempotent():
    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        await pub.stop()
        return signal, connection

    signal, connection = asyncio.run(scenario())
    assert connection.close_calls == 1
    assert signal.close_calls == 1


# --- frame feed -----------------------------------------------------------------


def test_a_frame_already_in_the_holder_at_start_is_pushed():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, _, _, track = _started(holder=holder, fps=50)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.1)
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    assert len(track.pushed) >= 1


def test_a_pushed_frame_is_rgb():
    """`_push_frame` takes BGR (the rest of this package's format); the
    encoder gets RGB24. Skip the swap and nothing downstream reports it -- a
    swapped frame encodes and decodes perfectly and only looks wrong."""

    async def scenario():
        holder = LatestFrameHolder()
        bgr = np.zeros((2, 2, 3), dtype=np.uint8)
        bgr[:, :, 0] = 255  # blue in BGR
        holder.set(bgr, timestamp_ms=100)
        pub, _, _, track = _started(holder=holder, fps=50)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.1)
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    assert track.pushed
    # Blue in BGR must arrive as blue in RGB: the last channel, not the first.
    assert track.pushed[0][0, 0].tolist() == [0, 0, 255]


def test_the_same_frame_is_not_pushed_twice():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, _, _, track = _started(holder=holder, fps=50)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.15)  # several feed ticks, no new frame arrives
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    assert len(track.pushed) == 1


def test_a_new_frame_replaces_the_old_one_in_the_next_push():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, _, _, track = _started(holder=holder, fps=50)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.05)
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.05)
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    assert len(track.pushed) >= 2


def test_nothing_is_pushed_before_any_frame_exists():
    async def scenario():
        pub, _, _, track = _started(holder=LatestFrameHolder(), fps=50)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.1)
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    assert track.pushed == []


def test_feed_frames_survives_a_push_failure_and_keeps_running():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        # Fails on the very first push; a crashed loop would never get to the
        # second, later frame at all.
        pub, _, _, track = _started(holder=holder, fps=50, track=_FakeTrack(fail_first_n=1))
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.05)
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.05)
        await pub.stop()
        return track

    track = asyncio.run(scenario())
    # The first push failed and was swallowed; the second (a genuinely new
    # frame) still reached the track — proof the loop kept running rather than
    # dying silently on the first bad push.
    assert len(track.pushed) >= 1


# --- a loss must be reported, not inferred ---------------------------------


def test_a_signalling_socket_that_ends_invokes_on_lost():
    async def scenario():
        lost = []
        pub, signal, _, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_closed", "the signalling socket failed (ClientError)")
        await asyncio.sleep(0)
        await pub.stop()
        return lost

    lost = asyncio.run(scenario())
    assert len(lost) == 1
    assert "ClientError" in lost[0]


def test_a_failed_peer_connection_invokes_on_lost():
    async def scenario():
        lost = []
        pub, _, connection, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        connection.connectionState = "failed"
        connection.fire("connectionstatechange")
        await asyncio.sleep(0)
        await pub.stop()
        return lost

    lost = asyncio.run(scenario())
    assert len(lost) == 1
    assert "failed" in lost[0]


def test_a_server_initiated_leave_invokes_on_lost():
    async def scenario():
        lost = []
        pub, signal, _, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_leave", {"reason": "SERVER_SHUTDOWN"})
        await asyncio.sleep(0)
        await pub.stop()
        return lost

    lost = asyncio.run(scenario())
    assert len(lost) == 1
    assert "SERVER_SHUTDOWN" in lost[0]


def test_one_loss_seen_three_ways_is_reported_once():
    """Tearing down after a loss makes the *other* two notices fire in turn:
    closing the peer connection is a state change, closing the socket is a
    socket that ended. Without the latch the cloud hears about one loss three
    times, and `_on_live_lost` answers each with a `bridgeCameraState`."""

    async def scenario():
        lost = []
        pub, signal, connection, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_closed", "the signalling socket ended")
        connection.connectionState = "failed"
        connection.fire("connectionstatechange")
        signal.fire("on_leave", {"reason": "SERVER_SHUTDOWN"})
        await asyncio.sleep(0)
        await pub.stop()
        return lost

    lost = asyncio.run(scenario())
    assert len(lost) == 1


def test_calling_stop_does_not_invoke_on_lost():
    """A disconnect *we* asked for (stop()) is not a loss to report — the
    caller (ros_runtime.stop_live/stop_all_live) already knows and is already
    handling it; on_lost exists for the disconnect nobody asked for."""

    async def scenario():
        lost = []
        pub, signal, connection, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()
        # Both halves also report an end for a self-initiated stop; fired here
        # because the fakes do not do so on their own.
        signal.fire("on_closed", "closed by the bridge")
        connection.fire("connectionstatechange")
        return lost

    lost = asyncio.run(scenario())
    assert lost == []


def test_a_loss_tears_the_session_down_and_stops_the_feed():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, track = _started(
            holder=holder, fps=200, on_lost=lambda reason: None
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        before = len(track.pushed)
        signal.fire("on_closed", "the signalling socket ended")
        await asyncio.sleep(0.1)
        after = len(track.pushed)
        await pub.stop()
        return before, after, signal, connection

    before, after, signal, connection = asyncio.run(scenario())
    # No more frames pushed into a track whose session is already gone, and
    # both halves closed exactly once across the loss and the stop after it.
    assert after == before
    assert connection.close_calls == 1
    assert signal.close_calls == 1


# --- remote ICE candidates -----------------------------------------------------


def test_a_remote_candidate_reaches_the_peer_connection():
    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire(
            "on_trickle",
            {
                "candidate": "candidate:1 1 udp 2130706431 10.0.0.1 42000 typ host",
                "sdpMid": "0",
                "sdpMLineIndex": 0,
            },
        )
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await pub.stop()
        return connection

    connection = asyncio.run(scenario())
    assert len(connection.remote_candidates) == 1
    assert connection.remote_candidates[0].sdpMid == "0"


def test_a_candidate_that_arrives_before_the_answer_is_applied_is_not_dropped():
    """The server trickles as soon as it has answered. aiortc 1.14.0 refuses a
    candidate offered before `setRemoteDescription` has been applied and warns
    instead; 1.3.0 and 1.6.0 accept it, so the window is invisible on two of
    the three distributions and costs candidates on the third — and behind NAT
    the relay candidate can be one of them."""

    early = {
        "candidate": "candidate:9 1 udp 41885439 203.0.113.7 3478 typ relay",
        "sdpMid": "0",
        "sdpMLineIndex": 0,
    }

    async def scenario():
        signal = _FakeSignal(trickle_with_answer=[early])
        pub, _, connection, _ = _started(signal=signal)
        await pub.start("wss://media.example", "room-1", "tok-1")
        # Ordering, not just arrival: the candidate must reach the connection
        # after the answer, which is the whole point of holding it.
        applied_before = len(connection.remote_descriptions)
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await pub.stop()
        return connection, applied_before

    connection, applied_before = asyncio.run(scenario())
    assert applied_before == 1
    assert [c.foundation for c in connection.remote_candidates] == ["9"]


def test_an_unusable_remote_candidate_does_not_end_the_session():
    async def scenario():
        lost = []
        pub, signal, connection, _ = _started(on_lost=lost.append)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_trickle", {"candidate": "nonsense", "sdpMid": "0"})
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        await pub.stop()
        return connection, lost

    connection, lost = asyncio.run(scenario())
    assert connection.remote_candidates == []
    assert lost == []


class _GatedConnection(_FakeConnection):
    """`_FakeConnection`, with each `addIceCandidate` held at a gate until the
    test opens it. The gate is kept only by a weak reference: the event loop
    holds a task weakly too, so whatever else holds the waiting task is what
    keeps it."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.gates = []

    async def addIceCandidate(self, candidate):
        gate = asyncio.get_running_loop().create_future()
        self.gates.append(weakref.ref(gate))
        await gate
        await super().addIceCandidate(candidate)

    def open_gates(self):
        """Opens every gate still in existence; returns how many it found."""
        opened = 0
        for ref in self.gates:
            gate = ref()
            if gate is not None and not gate.done():
                gate.set_result(None)
                opened += 1
        return opened


_TRICKLED = {
    "candidate": "candidate:1 1 udp 2130706431 10.0.0.1 42000 typ host",
    "sdpMid": "0",
    "sdpMLineIndex": 0,
}


async def _until_gated(connection):
    for _ in range(20):
        if connection.gates:
            return
        await asyncio.sleep(0)
    raise AssertionError("the candidate never reached the peer connection")


def _trickled_after_the_answer(signal):
    signal.fire("on_trickle", _TRICKLED)


def _trickled_with_the_answer(signal):
    # Already held by `start()` and handed over once the answer is applied.
    pass


CANDIDATE_SITES = [
    pytest.param(_trickled_after_the_answer, (), id="after_the_answer"),
    pytest.param(_trickled_with_the_answer, (_TRICKLED,), id="with_the_answer"),
]


@pytest.mark.parametrize("trickle, with_answer", CANDIDATE_SITES)
def test_a_candidate_whose_add_waits_still_reaches_the_peer_connection(trickle, with_answer):
    async def scenario():
        connection = _GatedConnection()
        pub, signal, _, _ = _started(
            connection=connection, signal=_FakeSignal(trickle_with_answer=with_answer)
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        trickle(signal)
        await _until_gated(connection)
        # Held here, so nothing but this test decides when it may finish.
        held = [ref() for ref in connection.gates]
        before = len(connection.remote_candidates)
        assert connection.open_gates() == 1
        for _ in range(5):
            await asyncio.sleep(0)
        del held
        after = len(connection.remote_candidates)
        await pub.stop()
        return before, after

    assert asyncio.run(scenario()) == (0, 1)


@pytest.mark.parametrize("trickle, with_answer", CANDIDATE_SITES)
def test_a_candidate_whose_add_waits_survives_a_garbage_collection(trickle, with_answer):
    """The loop holds a task only weakly. A candidate's task that nothing else
    holds, waiting on something that only it holds, is a cycle the collector
    frees mid-flight, and behind NAT the relay candidate can be the one lost.
    The publisher keeps each one until it is done."""

    async def scenario():
        connection = _GatedConnection()
        pub, signal, _, _ = _started(
            connection=connection, signal=_FakeSignal(trickle_with_answer=with_answer)
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        trickle(signal)
        await _until_gated(connection)
        gc.collect()
        opened = connection.open_gates()
        for _ in range(5):
            await asyncio.sleep(0)
        added = len(connection.remote_candidates)
        await pub.stop()
        return opened, added

    assert asyncio.run(scenario()) == (1, 1)


@pytest.mark.parametrize("trickle, with_answer", CANDIDATE_SITES)
def test_a_stop_ends_a_candidate_whose_add_still_waits(trickle, with_answer):
    """The session's teardown cancels an add still in flight and waits for it,
    so none is left running against a closed connection."""

    async def scenario():
        connection = _GatedConnection()
        pub, signal, _, _ = _started(
            connection=connection, signal=_FakeSignal(trickle_with_answer=with_answer)
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        trickle(signal)
        await _until_gated(connection)
        gate = connection.gates[0]()
        await pub.stop()
        return gate.cancelled(), len(connection.remote_candidates), len(pub._candidate_tasks)

    assert asyncio.run(scenario()) == (True, 0, 0)


# --- subscribedQualityUpdate ---------------------------------------------------


def _quality(*enabled, track_sid="TR_camera"):
    return {
        "trackSid": track_sid,
        # protojson omits `false`, so an unsubscribed layer arrives with no
        # `enabled` key at all — which is what these fixtures reproduce.
        "subscribedQualities": [
            ({"quality": q, "enabled": True} if on else {"quality": q})
            for q, on in zip(("LOW", "MEDIUM", "HIGH"), enabled)  # noqa: B905
        ],
    }


def test_no_subscribed_layer_pauses_the_encoder_and_the_feed():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, track = _started(holder=holder, fps=200)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, True))
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        before = len(track.pushed)
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.05)
        after = len(track.pushed)
        await pub.stop()
        return connection.sender, before, after

    sender, before, after = asyncio.run(scenario())
    assert sender.replaced[-1] is None  # the encoder has nothing to pull from
    assert after == before  # and the colour conversion stopped too


def test_an_all_off_update_with_no_prior_subscription_pauses_the_feed():
    """livekit-server v1.13.5, given a track published with no declared
    layers, sends exactly one all-off `subscribedQualityUpdate` and never
    another, whatever the real subscription state is -- a fact 3c.3's
    workaround handled by holding that message until a layer had once
    reported subscribed, before ever pausing. `add_track`'s `bitrate` (3c.4)
    declares one layer instead, fixing the problem at its source: a track
    published to an empty room now gets an honest all-off as its first
    update, on a real LiveKit server. A latch tuned to the old bug would
    still keep publishing into that empty room -- the one case pausing
    exists for -- so there is no latch any more, and the very first update
    this publisher sees is already enough to pause it."""

    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, track = _started(holder=holder, fps=200)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, False))
        before = len(track.pushed)
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.05)
        after = len(track.pushed)
        await pub.stop()
        return connection.sender, before, after

    sender, before, after = asyncio.run(scenario())
    assert sender.replaced[-1] is None  # paused on the first update it ever saw
    assert after == before  # and the colour conversion stopped too


def test_a_subscribed_layer_resumes_the_feed_and_asks_for_a_keyframe():
    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, track = _started(holder=holder, fps=200)
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, True))
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.02)
        while_paused = len(track.pushed)
        signal.fire("on_quality_update", _quality(False, False, True))
        holder.set(_solid_frame(), timestamp_ms=300)
        await asyncio.sleep(0.05)
        await pub.stop()
        return connection.sender, track, while_paused

    sender, track, while_paused = asyncio.run(scenario())
    assert sender.replaced == [None, track]
    assert sender.keyframes == 1
    # The frame set while paused was never pushed; the one set after the resume
    # was. Without the second half this passes for a publisher that resumed the
    # sender and left the feed loop paused for ever.
    assert while_paused == 1
    assert len(track.pushed) == 2


def test_paused_says_whether_anybody_is_subscribed():
    """`paused` is what the camera source reads to decide whether a message
    is worth converting for live at all (ros_runtime.py, `conversion_wanted`).
    Not paused from the start: a publisher that has heard nothing yet still
    has its first picture to send."""

    async def scenario():
        pub, signal, connection, track = _started()  # noqa: RUF059
        seen = [pub.paused]
        await pub.start("wss://media.example", "room-1", "tok-1")
        seen.append(pub.paused)
        signal.fire("on_quality_update", _quality(False, False, False))
        seen.append(pub.paused)
        signal.fire("on_quality_update", _quality(False, False, True))
        seen.append(pub.paused)
        await pub.stop()
        return seen

    assert asyncio.run(scenario()) == [False, False, True, False]


def test_a_resume_tells_whoever_asked_to_hear_of_it_once():
    """`on_resume` is how the camera's newest held message gets converted the
    moment somebody watches again. Once per resume: not at the start, not on
    the pause, and not for an update that changes nothing."""

    async def scenario():
        resumes = []
        pub, signal, connection, track = _started(on_resume=lambda: resumes.append(pub.paused))  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, True))  # already running
        at_start = list(resumes)
        signal.fire("on_quality_update", _quality(False, False, False))
        on_pause = list(resumes)
        signal.fire("on_quality_update", _quality(False, False, True))
        signal.fire("on_quality_update", _quality(False, True, True))  # still subscribed
        after_resume = list(resumes)
        signal.fire("on_quality_update", _quality(False, False, False))
        signal.fire("on_quality_update", _quality(True, False, False))
        await pub.stop()
        return at_start, on_pause, after_resume, resumes

    at_start, on_pause, after_resume, resumes = asyncio.run(scenario())
    assert at_start == [] and on_pause == []
    # Called with the publisher already unpaused: a message that arrives from
    # here on is converted as it comes, so the call only has to cover what was
    # held before it.
    assert after_resume == [False]
    assert resumes == [False, False]


def test_a_resume_hook_that_fails_does_not_cost_the_resume():
    async def scenario():
        def explode():
            raise RuntimeError("the camera went away")

        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, track = _started(holder=holder, fps=200, on_resume=explode)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)  # the first frame goes out
        signal.fire("on_quality_update", _quality(False, False, False))
        before = len(track.pushed)
        signal.fire("on_quality_update", _quality(False, False, True))
        holder.set(_solid_frame(), timestamp_ms=200)
        await asyncio.sleep(0.05)
        await pub.stop()
        return connection.sender, track, pub.paused, before

    sender, track, paused, before = asyncio.run(scenario())
    assert paused is False
    assert sender.replaced == [None, track]
    assert sender.keyframes == 1
    assert before == 1 and len(track.pushed) == 2  # the feed runs again


def test_a_resume_before_the_track_is_published_is_still_heard():
    """The flag and the hook do not wait for a sender: a publisher told
    "nobody" and then "somebody" while it is still joining has to end up
    unpaused, with the held message asked for."""
    resumes = []
    pub, signal, connection, track = _started(on_resume=lambda: resumes.append(True))  # noqa: RUF059
    pub._set_paused(True)
    pub._set_paused(False)
    assert pub.paused is False
    assert resumes == [True]


# --- the first frame after a resume ------------------------------------------
#
# The sender pulls from the track the moment it has it back, and the track
# hands out the last frame it was given: the one from before the pause. So the
# track goes back only once the camera's held message has been converted and
# pushed -- `on_resume` returns the future of that conversion.


def _coloured_frame(value, height=4, width=6):
    frame = np.zeros((height, width, 3), dtype=np.uint8)
    frame[:, :] = value
    return frame


class _RecordingTrack(_FakeTrack):
    def __init__(self, order):
        super().__init__()
        self._order = order

    def push(self, rgb):
        super().push(rgb)
        self._order.append(("push", int(rgb[0, 0, 0])))


class _RecordingSender(_FakeSender):
    def __init__(self, order):
        super().__init__()
        self._order = order

    def replaceTrack(self, track):
        super().replaceTrack(track)
        self._order.append(("track", track is not None))

    def _send_keyframe(self):
        super()._send_keyframe()
        self._order.append(("keyframe",))


def _paused_with_a_held_message(*, fps=4, held=None, on_resume=None):
    """A started publisher that has pushed one frame (value 1) and is paused,
    with a camera that holds a message whose conversion `held` stands for.

    4 fps unless a test asks otherwise: a resume waits for that conversion
    for one frame interval at most, and at 250 ms the wait outlasts every
    pause these tests make before they let it land."""
    order = []
    holder = LatestFrameHolder()
    holder.set(_coloured_frame(1), timestamp_ms=100)
    held = held if held is not None else concurrent.futures.Future()
    pub, signal, connection, track = _started(
        holder=holder,
        fps=fps,
        connection=_FakeConnection(sender=_RecordingSender(order)),
        track=_RecordingTrack(order),
        on_resume=on_resume if on_resume is not None else (lambda: held),
    )
    return pub, signal, connection.sender, track, holder, held, order


def test_a_resume_hands_the_track_back_only_once_the_held_message_is_on_it():
    async def scenario():
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message()  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        await asyncio.sleep(0.02)
        waiting = (pub.paused, list(order))

        # The conversion lands: the newest frame is in the holder, and its future is done.
        holder.set(_coloured_frame(2), timestamp_ms=200)
        held.set_result(None)
        await asyncio.sleep(0.02)
        await pub.stop()
        return waiting, order

    waiting, order = asyncio.run(scenario())
    # Unpaused at once -- the camera converts again from this moment -- and
    # nothing handed to the sender yet.
    assert waiting == (False, [])
    # The held message's picture first, then the track, then the keyframe;
    # and that picture once, whoever pushed it.
    assert order == [("push", 2), ("track", True), ("keyframe",)]


def test_a_conversion_that_takes_too_long_does_not_hold_the_resume():
    async def scenario():
        # 10 fps: the wait is one frame interval, 100 ms.
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message(fps=10)  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        await asyncio.sleep(0.03)
        early = list(order)
        await asyncio.sleep(0.2)
        late = list(order)
        cancelled = held.cancelled()
        await pub.stop()
        return early, late, cancelled

    handler, watched = _capturing()
    try:
        early, late, cancelled = asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    assert early == []  # still inside the wait
    assert late == [("track", True), ("keyframe",)]  # resumed as it always was
    # The conversion itself is left alone: it still lands, a moment later.
    assert cancelled is False
    assert [m for m in handler.messages if "newest frame" in m] == [
        "Resuming live without waiting longer for the camera's newest frame: TimeoutError"
    ]


def test_the_wait_is_never_longer_than_a_quarter_second_however_slow_the_camera():
    async def scenario():
        # 1 fps: a frame interval is a whole second, and nobody who has just
        # come back should sit that long without a picture.
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message(fps=1)  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        await asyncio.sleep(0.15)
        early = list(order)
        await asyncio.sleep(0.25)
        late = list(order)
        await pub.stop()
        return early, late

    early, late = asyncio.run(scenario())
    assert early == []
    assert late == [("track", True), ("keyframe",)]


def test_a_conversion_that_fails_does_not_hold_the_resume():
    async def scenario():
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message()  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        held.set_exception(RuntimeError("a credential: hunter2"))
        await asyncio.sleep(0.02)
        await pub.stop()
        return order

    handler, watched = _capturing()
    try:
        order = asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    assert order == [("track", True), ("keyframe",)]
    messages = [m for m in handler.messages if "newest frame" in m]
    assert messages == [
        "Resuming live without waiting longer for the camera's newest frame: RuntimeError"
    ]
    assert "hunter2" not in " ".join(messages)  # by type name, like every other log line here


def test_a_pause_during_the_wait_takes_the_resume_back():
    async def scenario():
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message()  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        signal.fire(
            "on_quality_update", _quality(False, False, False)
        )  # gone again before the frame landed
        holder.set(_coloured_frame(2), timestamp_ms=200)
        held.set_result(None)
        await asyncio.sleep(0.05)
        await pub.stop()
        return pub.paused, order

    paused, order = asyncio.run(scenario())
    assert paused is True
    # The track never went back, no keyframe was asked for, nothing was pushed.
    assert order == [("track", False)]


def test_a_stop_during_the_wait_hands_nothing_back():
    async def scenario():
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message()  # noqa: RUF059
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        await pub.stop()
        held.set_result(None)
        await asyncio.sleep(0.05)
        return order

    assert asyncio.run(scenario()) == []


def test_a_second_resume_while_the_first_still_waits_hands_the_track_back_once():
    async def scenario():
        first, second = concurrent.futures.Future(), concurrent.futures.Future()
        answers = [first, second]
        pub, signal, sender, track, holder, held, order = _paused_with_a_held_message(  # noqa: RUF059
            on_resume=lambda: answers.pop(0)
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.02)
        signal.fire("on_quality_update", _quality(False, False, False))
        del order[:]

        signal.fire("on_quality_update", _quality(False, False, True))
        signal.fire("on_quality_update", _quality(False, False, False))
        signal.fire("on_quality_update", _quality(False, False, True))
        first.set_result(None)  # the resume that was taken back
        await asyncio.sleep(0.02)
        between = list(order)
        second.set_result(None)
        await asyncio.sleep(0.02)
        await pub.stop()
        return between, order

    between, order = asyncio.run(scenario())
    assert between == [("track", False)]
    assert order == [("track", False), ("track", True), ("keyframe",)]


def test_a_quality_update_carrying_no_layers_changes_nothing():
    """`{}` and "every layer is off" look alike — protojson omits `false` — and
    they are opposites. A message with nothing in it must not pause a working
    stream."""

    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", {"trackSid": "TR_camera"})
        signal.fire("on_quality_update", {"trackSid": "TR_camera", "subscribedQualities": []})
        await asyncio.sleep(0)
        await pub.stop()
        return connection.sender

    sender = asyncio.run(scenario())
    assert sender.replaced == []


def test_a_quality_update_about_another_track_is_ignored():
    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        # Our own track is subscribed, and an all-off update WOULD pause —
        # which is what makes the sid the only reason nothing happens below.
        signal.fire("on_quality_update", _quality(False, False, True))
        signal.fire(
            "on_quality_update", _quality(False, False, False, track_sid="TR_somebody_else")
        )
        await asyncio.sleep(0)
        await pub.stop()
        return connection.sender

    sender = asyncio.run(scenario())
    assert sender.replaced == []  # resume is a no-op when nothing was paused


def test_the_same_subscription_state_twice_does_not_touch_the_sender_twice():
    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, True))
        signal.fire("on_quality_update", _quality(False, False, False))
        signal.fire("on_quality_update", _quality(False, False, False))
        await asyncio.sleep(0)
        await pub.stop()
        return connection.sender

    sender = asyncio.run(scenario())
    assert sender.replaced == [None]


def test_subscribed_codecs_are_read_as_well_as_subscribed_qualities():
    """A multi-codec publish reports the layers under `subscribedCodecs`
    instead. Reading only the flat list would pause a stream somebody is
    watching."""

    async def scenario():
        pub, signal, connection, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire(
            "on_quality_update",
            {
                "trackSid": "TR_camera",
                "subscribedCodecs": [
                    {"codec": "vp8", "qualities": [{"quality": "HIGH", "enabled": True}]}
                ],
            },
        )
        await asyncio.sleep(0)
        signal.fire(
            "on_quality_update",
            {
                "trackSid": "TR_camera",
                "subscribedCodecs": [{"codec": "vp8", "qualities": [{"quality": "HIGH"}]}],
            },
        )
        await asyncio.sleep(0)
        await pub.stop()
        return connection.sender

    sender = asyncio.run(scenario())
    # The first said "watched" and the second did not. Reading only
    # `subscribedQualities` would have seen neither.
    assert sender.replaced == [None]


# --- a keyframe request -------------------------------------------------------


def test_the_publisher_makes_a_keyframe_request_wake_the_track():
    """A viewer that lost a keyframe asks for another (PLI), and aiortc's
    sender answers by flagging the next frame it encodes. That frame is the
    track's to produce, and the track was asleep until its next tick. The
    publisher makes the same request wake it."""

    async def scenario():
        pub, _, connection, track = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        before = (connection.sender.keyframes, track.early_frame_requests)
        connection.sender._send_keyframe()  # what aiortc calls on a PLI
        connection.sender._send_keyframe()
        after = (connection.sender.keyframes, track.early_frame_requests)
        await pub.stop()
        return before, after

    before, after = asyncio.run(scenario())
    assert before == (0, 0)
    # aiortc's own flag is still set every time; the track decides for itself
    # how often it lets itself be woken.
    assert after == (2, 2)


def test_a_keyframe_request_reaches_a_real_track_through_the_publisher():
    """Both halves together, with the real track: 2 fps, a request 100 ms
    into the interval, and the frame is there long before the tick."""

    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        track = CameraTrack(6, 4, 2)
        pub, _, connection, _ = _started(holder=holder, fps=2, track=track)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.wait_for(track.recv(), 1.0)
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.1)
        waiting = not pending.done()
        asked = time.monotonic()
        connection.sender._send_keyframe()
        await asyncio.wait_for(pending, 1.0)
        answered_in = time.monotonic() - asked
        await pub.stop()
        return waiting, answered_in

    waiting, answered_in = asyncio.run(scenario())
    assert waiting is True
    assert answered_in < 0.2  # the tick was 400 ms away


def test_a_resume_also_wakes_the_track():
    """A resume asks for a keyframe through the same method, so the viewer
    that came back gets its first frame without the tick as well."""

    async def scenario():
        pub, signal, connection, track = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        signal.fire("on_quality_update", _quality(False, False, False))
        signal.fire("on_quality_update", _quality(False, False, True))
        await pub.stop()
        return connection.sender.keyframes, track.early_frame_requests

    assert asyncio.run(scenario()) == (1, 1)


def test_the_turn_fallback_hooks_the_sender_that_is_finally_used():
    async def scenario():
        signal = _FakeSignal(join=_turn_join())
        first = _FakeConnection(fail_local=_turn_failure())
        second = _FakeConnection()
        track = _FakeTrack()
        pub = _publisher(signal, [first, second], track)
        await pub.start("wss://media.example", "room-1", "test-token")
        first.sender._send_keyframe()
        abandoned = track.early_frame_requests
        second.sender._send_keyframe()
        await pub.stop()
        return abandoned, track.early_frame_requests

    assert asyncio.run(scenario()) == (0, 1)


class _SenderWithoutKeyframeRequest:
    """An aiortc that has renamed the method a PLI ends in."""

    def __init__(self):
        self.replaced = []
        setattr(self, SENDER_ENCODER_ATTR, None)

    def replaceTrack(self, track):
        self.replaced.append(track)


class _TrackThatCannotBeWoken:
    def __init__(self):
        self.id = "fake-track-id"
        self.pushed = []

    def push(self, rgb):
        self.pushed.append(rgb)

    def stop(self):
        pass


@pytest.mark.parametrize(
    "sender, track",
    [
        (_SenderWithoutKeyframeRequest, _FakeTrack),
        (_FakeSender, _TrackThatCannotBeWoken),
    ],
)
def test_a_sender_or_track_that_cannot_be_hooked_says_so_once_and_the_session_runs(sender, track):
    """The hook reaches into aiortc's sender by a private name. A version
    without it must cost the early keyframe and nothing else: one line, and a
    session that starts, feeds, pauses, resumes and stops as before."""

    async def scenario():
        holder = LatestFrameHolder()
        holder.set(_solid_frame(), timestamp_ms=100)
        pub, signal, connection, used_track = _started(
            holder=holder,
            fps=50,
            connection=_FakeConnection(sender=sender()),
            track=track(),
        )
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.05)
        signal.fire("on_quality_update", _quality(False, False, False))
        signal.fire("on_quality_update", _quality(False, False, True))
        await pub.stop()
        return connection.sender, used_track

    handler, watched = _capturing()
    try:
        used_sender, used_track = asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    lines = [m for m in handler.messages if "keyframe request" in m]
    assert len(lines) == 1, handler.messages
    assert "waits for the next frame" in lines[0]
    assert len(used_track.pushed) == 1
    assert used_sender.replaced == [None, used_track]
    assert not any("Could not" in m for m in handler.messages)


def test_a_sender_and_track_that_can_be_hooked_say_nothing():
    """The control: a line that is logged on the ordinary case is a line
    nobody reads."""

    async def scenario():
        pub, _, _, _ = _started()
        await pub.start("wss://media.example", "room-1", "tok-1")
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    assert [m for m in handler.messages if "keyframe request" in m] == []


# --- the bitrate budget --------------------------------------------------------


def test_the_budget_is_applied_to_the_encoder():
    async def scenario():
        encoder = _FakeEncoder(target_bitrate=3_000_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()
        return encoder

    encoder = asyncio.run(scenario())
    assert encoder.target_bitrate == 800_000


def test_a_below_budget_starting_value_is_raised_to_the_budget():
    """The old code only ever *lowered* the target (`if target >
    budget_bps`), so a budget above the encoder's construction-time default
    (VP8 500 kbps, H264 1 Mbps) was never reached -- 800 kbps configured,
    500 kbps encoded for the whole session, however long it ran. The fix sets
    the target unconditionally, so a below-budget starting value rises to
    meet it, within the codec's own clamp (which _FakeEncoder does not model,
    by design -- proved instead against the real aiortc encoder in
    tools/live-proof)."""

    async def scenario():
        encoder = _FakeEncoder(target_bitrate=500_000)  # aiortc's VP8 default
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()
        return encoder

    encoder = asyncio.run(scenario())
    assert encoder.target_bitrate == 800_000


def test_an_estimate_below_the_budget_is_reasserted_back_to_it():
    """A REMB that estimates less than the budget is not left alone: the
    budget is reasserted every tick regardless of direction, so the encoder's
    target tracks the configured budget, not whatever a receiver last
    reported. (What actually bounds the robot's uplink under real congestion
    is the REMB continuing to arrive and being re-read next tick, same as the
    raise-direction case above -- there is no separate "respect a lower REMB"
    path any more.)"""

    async def scenario():
        encoder = _FakeEncoder(target_bitrate=300_000)  # what a REMB does
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()
        return encoder

    encoder = asyncio.run(scenario())
    assert encoder.target_bitrate == 800_000


def test_the_budget_is_reasserted_after_the_receivers_estimate_overwrites_it():
    """aiortc writes the receiver's estimate straight onto the same attribute
    on every REMB, so a budget applied once survives until the first feedback
    packet and no longer."""

    async def scenario():
        encoder = _FakeEncoder(target_bitrate=3_000_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        applied_once = encoder.target_bitrate
        encoder.target_bitrate = 2_500_000  # what a REMB does
        await asyncio.sleep(0.05)
        await pub.stop()
        return applied_once, encoder.target_bitrate

    applied_once, after_remb = asyncio.run(scenario())
    assert applied_once == 800_000
    assert after_remb == 800_000


def test_set_bitrate_kbps_moves_the_budget_the_loop_re_asserts():
    """Low-bandwidth mode's `reduce` lever. The budget used to be read once,
    before the loop, so a setter that only wrote the field would have changed
    nothing for the rest of the session."""

    async def scenario():
        encoder = _FakeEncoder(target_bitrate=3_000_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        configured = encoder.target_bitrate
        pub.set_bitrate_kbps(300)
        await asyncio.sleep(0.05)
        reduced = encoder.target_bitrate
        pub.set_bitrate_kbps(800)
        await asyncio.sleep(0.05)
        await pub.stop()
        return configured, reduced, encoder.target_bitrate

    configured, reduced, restored = asyncio.run(scenario())
    assert (configured, reduced, restored) == (800_000, 300_000, 800_000)


def test_an_encoder_that_does_not_exist_yet_is_not_an_error():
    """The sender builds its encoder on the first frame it encodes, so a camera
    that has not produced one has a `None` there for as long as that lasts."""

    async def scenario():
        connection = _FakeConnection(sender=_FakeSender(encoder=None))
        pub, _, _, _ = _started(connection=connection, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()

    asyncio.run(scenario())  # must not raise


def test_an_aiortc_that_hides_its_encoder_elsewhere_says_so():
    """The attribute is aiortc's own private spelling. A version that renames
    it must degrade to "the budget is not applied", said out loud, rather than
    to a silent full-rate publish."""

    async def scenario():
        connection = _FakeConnection(sender=_FakeSender(with_encoder_attr=False))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    warnings = [m for m in handler.messages if SENDER_ENCODER_ATTR in m]
    assert len(warnings) == 1
    assert "800" in warnings[0]  # the budget that is not being applied


def test_an_aiortc_that_keeps_its_encoder_where_expected_says_nothing():
    """The other half: a warning that fires on the ordinary case is a warning
    nobody reads, and this pair is what separates "the guard noticed" from
    "the guard always fires"."""

    async def scenario():
        connection = _FakeConnection(sender=_FakeSender(encoder=_FakeEncoder()))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    assert [m for m in handler.messages if SENDER_ENCODER_ATTR in m] == []


# `_FakeEncoder`'s class name matches neither key in `ENCODER_CLAMP_BPS`
# (by design -- it models what LivePublisher reads and writes, not aiortc's
# class hierarchy), so the clamp-logging tests below need a fake whose
# `type(...).__name__` is one aiortc actually uses. Subclassing rather than
# renaming keeps every test above unaffected.
class Vp8Encoder(_FakeEncoder):
    pass


class H264Encoder(_FakeEncoder):
    pass


def test_a_configured_bitrate_above_the_codecs_clamp_is_logged_once():
    """`bitrate_kbps: 2000` encodes at VP8's 1.5 Mbps ceiling with nothing
    at runtime saying so -- the docstring states the clamp, the log didn't.
    `_bitrate_interval_s` is fast enough that `_hold_bitrate_budget` ticks
    several times over the sleep below; the log line must appear exactly
    once regardless."""

    async def scenario():
        encoder = Vp8Encoder(target_bitrate=500_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=2000, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.05)  # several ticks of the 0.01s hold interval
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    lines = [m for m in handler.messages if "clamp" in m]
    assert len(lines) == 1, lines
    assert "2000" in lines[0] and "2000000" in lines[0]  # configured kbps and bps
    assert "1500000" in lines[0]  # VP8's own ceiling
    assert "Vp8Encoder" in lines[0]


def test_a_configured_bitrate_within_the_codecs_clamp_is_not_logged():
    """The control for the test above: a budget inside VP8's own bounds is
    the ordinary case, and must not print anything about a clamp."""

    async def scenario():
        encoder = Vp8Encoder(target_bitrate=500_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=800, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.05)
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    assert [m for m in handler.messages if "clamp" in m] == []


def test_a_configured_bitrate_above_h264s_clamp_names_h264_not_vp8():
    """The clamp differs per codec (VP8 1.5 Mbps, H264 3 Mbps) -- proves the
    log reads the negotiated encoder's own class rather than always
    reporting VP8's bound regardless of which codec is actually in use."""

    async def scenario():
        encoder = H264Encoder(target_bitrate=1_000_000)
        connection = _FakeConnection(sender=_FakeSender(encoder=encoder))
        pub, _, _, _ = _started(connection=connection, bitrate_kbps=4000, bitrate_interval_s=0.01)
        await pub.start("wss://media.example", "room-1", "tok-1")
        await asyncio.sleep(0.03)
        await pub.stop()

    handler, watched = _capturing()
    try:
        asyncio.run(scenario())
    finally:
        watched.removeHandler(handler)
    lines = [m for m in handler.messages if "clamp" in m]
    assert len(lines) == 1, lines
    assert "H264Encoder" in lines[0]
    assert "3000000" in lines[0]  # H264's own ceiling, not VP8's


# --- CameraTrack ---------------------------------------------------------------


def test_the_track_produces_nothing_before_the_camera_has():
    """No black rectangle: a viewer watching one and believing it is live is
    the failure the whole live path exists to avoid."""

    async def scenario():
        track = CameraTrack(4, 6, 30)
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.05)
        started = pending.done()
        track.push(np.zeros((6, 4, 3), dtype=np.uint8))
        frame = await asyncio.wait_for(pending, 1.0)
        return started, frame

    started, frame = asyncio.run(scenario())
    assert started is False
    assert (frame.width, frame.height) == (4, 6)


def test_the_track_hands_over_the_pixels_it_was_given():
    async def scenario():
        track = CameraTrack(2, 2, 30)
        rgb = np.zeros((2, 2, 3), dtype=np.uint8)
        rgb[:, :, 0] = 200  # red
        track.push(rgb)
        frame = await track.recv()
        return frame.to_ndarray(format="rgb24")

    out = asyncio.run(scenario())
    assert out[0, 0].tolist() == [200, 0, 0]


def test_the_track_paces_itself_at_the_configured_rate():
    async def scenario():
        track = CameraTrack(2, 2, 20)  # 50 ms apart
        track.push(np.zeros((2, 2, 3), dtype=np.uint8))
        await track.recv()
        started = time.monotonic()
        await track.recv()
        return time.monotonic() - started

    elapsed = asyncio.run(scenario())
    assert elapsed >= 0.04


def test_a_gap_does_not_become_a_burst_of_backdated_frames():
    """The reason the timestamps are not `VideoStreamTrack.next_timestamp`'s:
    that helper advances a fixed step per call and sleeps the difference to
    wall time, so after a gap it returns frames as fast as the encoder can take
    them, each stamped in the past. Here a gap is a gap."""

    async def scenario():
        track = CameraTrack(2, 2, 20)
        track.push(np.zeros((2, 2, 3), dtype=np.uint8))
        first = await track.recv()
        await asyncio.sleep(0.3)  # the encoder was not pulling
        started = time.monotonic()
        second = await track.recv()
        immediate = time.monotonic() - started
        third_started = time.monotonic()
        await track.recv()
        third = time.monotonic() - third_started
        return first.pts, second.pts, immediate, third

    first_pts, second_pts, immediate, third = asyncio.run(scenario())
    # The frame after the gap is produced at once (nothing to catch up on) and
    # carries the time that actually passed, not one fixed step.
    assert immediate < 0.05
    assert second_pts - first_pts > 0.25 * 90000
    # And the one after it is paced normally again rather than racing.
    assert third >= 0.04


def test_stopping_the_track_wakes_a_recv_waiting_for_the_first_frame():
    """Otherwise the sender's own task never finishes and `pc.close()` waits
    for it — a stop that hangs on a camera that never produced a frame."""

    async def scenario():
        track = CameraTrack(2, 2, 30)
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.01)
        track.stop()
        with pytest.raises(MediaStreamError):
            await asyncio.wait_for(pending, 1.0)

    asyncio.run(scenario())


def test_a_stopped_track_refuses_to_produce_more_frames():
    async def scenario():
        track = CameraTrack(2, 2, 30)
        track.push(np.zeros((2, 2, 3), dtype=np.uint8))
        await track.recv()
        track.stop()
        with pytest.raises(MediaStreamError):
            await track.recv()

    asyncio.run(scenario())


# --- CameraTrack: a frame ahead of the tick --------------------------------------


def _paced_track(fps=2):
    track = CameraTrack(2, 2, fps)
    track.push(np.zeros((2, 2, 3), dtype=np.uint8))
    return track


def test_a_keyframe_request_makes_the_track_produce_a_frame_before_the_tick():
    """At 2 fps the next frame is up to 500 ms away, and a keyframe request
    used to wait for it. Every lost keyframe cost a viewer that again."""

    async def scenario():
        track = _paced_track()
        first = await track.recv()
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.1)  # mid-interval
        waiting = not pending.done()
        asked = time.monotonic()
        track.request_early_frame()
        second = await asyncio.wait_for(pending, 1.0)
        return waiting, time.monotonic() - asked, second.pts - first.pts

    waiting, answered_in, pts_step = asyncio.run(scenario())
    assert waiting is True
    assert answered_in < 0.2  # the tick was 400 ms away
    # The timestamp is the time the frame was really produced: about 100 ms
    # after the first, and in any case short of the 500 ms of the tick it
    # did not wait for.
    assert 0.08 * 90000 < pts_step < 0.45 * 90000


def test_the_frame_after_an_early_one_is_a_whole_interval_later():
    """An early frame moves the pacing with it. The old tick, 400 ms after
    the early frame, would make two frames of one interval: the rate the
    camera is configured for is a ceiling, apart from the early frame itself."""

    async def scenario():
        track = _paced_track()
        await track.recv()
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.1)
        track.request_early_frame()
        await asyncio.wait_for(pending, 1.0)
        started = time.monotonic()
        await track.recv()
        return time.monotonic() - started

    assert asyncio.run(scenario()) >= 0.45


def test_a_second_request_within_a_second_waits_for_the_tick():
    """One early frame a second. A viewer on a bad link asks again and again,
    and each answer is a keyframe: without the limit the stream would turn
    into keyframes at whatever rate the requests arrive."""

    async def scenario():
        track = _paced_track()
        await track.recv()
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.05)
        track.request_early_frame()
        await asyncio.wait_for(pending, 1.0)  # the one early frame
        early_at = time.monotonic()

        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.1)
        track.request_early_frame()  # about 100 ms after the early frame
        await asyncio.wait_for(pending, 1.0)
        return time.monotonic() - early_at

    # The tick is 500 ms after the early frame, and the time is taken from
    # there and not from the request: a slow machine stretching the sleep
    # above cannot shorten what is asserted.
    assert asyncio.run(scenario()) >= 0.45


def test_a_request_after_the_second_has_passed_is_answered_early_again():
    async def scenario():
        track = _paced_track()
        await track.recv()
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.05)
        track.request_early_frame()
        await asyncio.wait_for(pending, 1.0)
        early_at = time.monotonic()

        await track.recv()  # 500 ms
        await track.recv()  # 1000 ms
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.1)  # 1100 ms after the early frame
        since_early = time.monotonic() - early_at
        asked = time.monotonic()
        track.request_early_frame()
        await asyncio.wait_for(pending, 1.0)
        return since_early, time.monotonic() - asked

    since_early, answered_in = asyncio.run(scenario())
    assert since_early >= EARLY_FRAME_MIN_INTERVAL_S
    assert answered_in < 0.2


def test_a_request_answered_by_a_frame_that_was_due_anyway_uses_nothing_up():
    """The limit counts early frames, not requests. A request that arrives
    while nothing is waiting is answered by the next frame, on time, and the
    one after it can still be answered early."""

    async def scenario():
        track = _paced_track(fps=5)
        await track.recv()
        await asyncio.sleep(0.25)  # the encoder was not pulling; a frame is overdue
        track.request_early_frame()
        await track.recv()  # due anyway: returns at once, and is not an early frame

        pending = asyncio.ensure_future(track.recv())
        asked = time.monotonic()
        track.request_early_frame()
        await asyncio.wait_for(pending, 1.0)
        first_answer = time.monotonic() - asked

        # And a request left over from before a frame does not shorten the
        # wait for the frame after it.
        started = time.monotonic()
        await track.recv()
        return first_answer, time.monotonic() - started

    first_answer, paced = asyncio.run(scenario())
    assert first_answer < 0.1  # the tick was 200 ms away
    assert paced >= 0.18


def test_a_request_before_the_camera_has_produced_anything_is_harmless():
    async def scenario():
        track = CameraTrack(2, 2, 20)
        pending = asyncio.ensure_future(track.recv())
        await asyncio.sleep(0.01)
        track.request_early_frame()
        await asyncio.sleep(0.02)
        still_waiting = not pending.done()
        track.push(np.zeros((2, 2, 3), dtype=np.uint8))
        await asyncio.wait_for(pending, 1.0)
        started = time.monotonic()
        await track.recv()
        return still_waiting, time.monotonic() - started

    still_waiting, paced = asyncio.run(scenario())
    assert still_waiting is True  # no frame is invented to answer it
    assert paced >= 0.04  # and the second frame is paced as ever


def test_without_requests_the_pacing_and_the_timestamps_are_what_they_were():
    """Five frames at 5 fps: each a tick after the one before, each stamped
    with that tick. This is the behaviour the early frame must not touch.

    At 5 fps and not faster: a frame is stamped with its tick only while the
    loop gets back to `recv()` before that tick is due. A loop that comes a
    whole interval late stamps the time it really is, and the gaps below are
    then off by whatever it was late -- rightly so, and nothing this test is
    about. 200 ms is an interval a busy machine does not sleep through; the
    50 ms of 20 fps was one it sometimes did."""

    async def scenario():
        track = _paced_track(fps=5)
        started = time.monotonic()
        frames = [await track.recv() for _ in range(5)]
        return time.monotonic() - started, [frame.pts for frame in frames]

    elapsed, pts = asyncio.run(scenario())
    assert elapsed >= 0.79  # four intervals of 200 ms
    assert pts[0] == 0
    # One interval per frame, in the 90 kHz clock: the timestamp is the tick
    # the frame was due at, not the moment the loop got round to it, which is
    # later by tens of clock units at the least. The one unit of slack is the
    # float arithmetic's, truncated to an integer.
    gaps = [b - a for a, b in zip(pts, pts[1:])]  # noqa: B905, RUF007
    assert all(abs(gap - 18000) <= 1 for gap in gaps), gaps
