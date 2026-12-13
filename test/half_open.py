# SPDX-License-Identifier: Apache-2.0
"""Stand-ins that stop answering without a FIN or an RST, for
`test_half_open.py` (fleetless/fleetless#1485).

A peer that a Wi-Fi roam or a lost NAT mapping has cut off sends nothing more,
not even the end of the connection, and reads nothing more. On 127.0.0.1 the
same state is a peer that stops reading and says nothing: the bridge's bytes
fill the peer's receive buffer and then its own send buffer, and nothing
arrives. No packet filter is needed, and nothing outside the test's process is
touched.

- `full_listener`: a port whose accept queue is full, so a SYN is dropped and
  the TCP connect itself never completes.
- `mute_server`: accepts the TCP connection and never writes a byte, so a TLS
  ClientHello or a WebSocket upgrade waits for an answer that never comes.
- `go_silent`: the cloud's end of a `fake_cloud` session stops reading.
- `TurnStandIn`: a TURN server over TCP or TLS that answers ALLOCATE and then, on
  `go_silent()`, stops reading and answering. Behind it a real aiortc peer
  connection, which is what holds a live session's teardown when the relay
  goes quiet.
- `AnsweringSignal`: the LiveKit signalling half `LivePublisher` drives, whose
  answer comes from a second, real peer connection, so the publisher's own
  connection gets a real remote description and does everything a live
  session does.
- `LiveRos`: a `FakeRos` around the bridge's own `RuntimeLive`, which starts
  live for its cameras when the first cloud session is greeted and stops them
  from `stop_all_live`, as `RosRuntime` does.
"""

import asyncio  # noqa: I001
import contextlib
import socket
import ssl
import struct
import subprocess
import types

from aioice import stun
from aiortc import RTCPeerConnection, RTCSessionDescription

from fleetless_bridge.camera import LatestFrameHolder
from fleetless_bridge.live import LivePublisher
from fleetless_bridge.livekit_signal import IceServer, JoinInfo
from fleetless_bridge.runtime_live import RuntimeLive

from test_client_datapoints import FakeRos


def full_listener():
    """A listening socket whose accept queue is full, and the sockets that
    fill it. Linux drops a SYN for a full queue rather than refusing it, so a
    connect to the port waits as it would for a host that has gone away."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(0)
    port = listener.getsockname()[1]
    fillers = []
    for _ in range(3):
        filler = socket.socket()
        filler.setblocking(False)
        with contextlib.suppress(BlockingIOError):
            filler.connect(("127.0.0.1", port))
        fillers.append(filler)
    return listener, fillers, port


async def mute_server():
    """A server that accepts, reads what arrives, and never writes. Returns
    the server and its port; close the server when done."""

    async def handle(reader, writer):
        try:
            while await reader.read(65536):
                pass
        except (ConnectionError, OSError):
            pass
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


def go_silent(session):
    """The cloud's end of `session` stops reading. Nothing is sent from here
    on either, because the behaviour sends nothing more."""
    session._ws._transport.pause_reading()


def reset(session):
    """Ends `session` with an RST, as the field log's `Connection reset by
    peer` did."""
    transport = session._ws._transport
    sock = transport.get_extra_info("socket")
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    transport.abort()


def relay_certificate(directory):
    """A throwaway self-signed certificate for 127.0.0.1 and its key, written
    to `directory`, for `TurnStandIn(tls=...)`. aiortc opens `turns:` with
    Python's default context, which trusts it once `SSL_CERT_FILE` names it."""
    cert = str(directory / "relay.crt")
    key = str(directory / "relay.key")
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-keyout",
            key,
            "-out",
            cert,
            "-subj",
            "/CN=127.0.0.1",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
        ],
        check=True,
        capture_output=True,
    )
    return cert, key


class _TurnProtocol(asyncio.Protocol):
    def __init__(self, stand_in):
        self._stand_in = stand_in
        self._buffer = b""
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport
        # A connection made while silent is read, and what it says dropped:
        # the same silence to the bridge, and its close is still seen.
        self._stand_in.connections.append(self)

    def connection_lost(self, exc):
        self._stand_in.lost += 1

    def data_received(self, data):
        if self._stand_in.silent:
            return
        self._buffer += data
        while len(self._buffer) >= 20:
            length = struct.unpack("!H", self._buffer[2:4])[0]
            if len(self._buffer) < 20 + length:
                return
            raw, self._buffer = self._buffer[: 20 + length], self._buffer[20 + length :]
            message = stun.parse_message(raw)
            if message.message_method == stun.Method.ALLOCATE:
                answer = stun.Message(
                    message_method=stun.Method.ALLOCATE,
                    message_class=stun.Class.RESPONSE,
                    transaction_id=message.transaction_id,
                )
                answer.attributes["XOR-RELAYED-ADDRESS"] = ("127.0.0.1", 9)
                answer.attributes["XOR-MAPPED-ADDRESS"] = ("127.0.0.1", 9)
                answer.attributes["LIFETIME"] = 600
                self.transport.write(bytes(answer))
                self._stand_in.allocations += 1
            # Anything else (a permission, a channel, the delete) is left
            # unanswered, as a relay that went away leaves it.


class TurnStandIn:
    """A TURN server on 127.0.0.1, over TCP or, given a certificate and its key,
    over TLS (`turns:`, as LiveKit's `join` names it), that answers ALLOCATE
    until `go_silent()`, and from then on reads and answers nothing."""

    def __init__(self, tls=None):
        self.connections = []
        self.lost = 0
        self.allocations = 0
        self.silent = False
        self._tls = tls
        self._server = None
        self.port = None

    async def start(self):
        loop = asyncio.get_running_loop()
        context = None
        if self._tls is not None:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*self._tls)
        self._server = await loop.create_server(
            lambda: _TurnProtocol(self), "127.0.0.1", 0, ssl=context
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    def go_silent(self):
        self.silent = True
        for connection in self.connections:
            connection.transport.pause_reading()

    def ice_server(self):
        return IceServer(
            urls=(
                "{}:127.0.0.1:{}?transport=tcp".format(
                    "turn" if self._tls is None else "turns", self.port
                ),
            ),
            username="user",
            credential="secret",
        )

    def close(self):
        for connection in self.connections:
            connection.transport.abort()
        self._server.close()


class AnsweringSignal:
    """`SignalClient` as `LivePublisher` drives it, answered by a real peer
    connection of its own."""

    def __init__(self, ice_servers):
        self._ice_servers = tuple(ice_servers)
        self.answerer = None

    async def connect(self):
        return JoinInfo(room_sid="RM_1", room_name="room-1", ice_servers=self._ice_servers)

    async def add_track(self, cid, name, width, height, *, source="CAMERA", bitrate=None):
        return {"cid": cid, "track": {"sid": "TR_camera", "name": name}}

    async def send_offer(self, sdp):
        self.answerer = RTCPeerConnection()
        await self.answerer.setRemoteDescription(RTCSessionDescription(sdp=sdp, type="offer"))
        await self.answerer.setLocalDescription(await self.answerer.createAnswer())
        return self.answerer.localDescription.sdp

    async def close(self):
        if self.answerer is not None:
            await self.answerer.close()


class _Runtime:
    """What `RuntimeLive` reads from the `RosRuntime` it belongs to, for
    cameras that hold no frame yet and that nothing refuses."""

    def __init__(self, slugs):
        cameras = {
            slug: types.SimpleNamespace(
                latest=LatestFrameHolder(),
                width=64,
                height=48,
                fps=10,
                bitrate_kbps=500,
                passes_through=False,
                last_source_error=None,
                h264_stream=None,
            )
            for slug in slugs
        }
        self._camera_part = types.SimpleNamespace(
            _cameras=cameras, _newest_frame_ms=lambda entry: None
        )
        self._snapshot_part = types.SimpleNamespace(convert_newest_raw_frame=lambda slug: None)
        self._lb_active = False
        self._lb_bitrate_kbps = 0
        self._lb_camera = "stop"
        self._live_encoder = "software"
        self.camera_states = types.SimpleNamespace(put=lambda update: None)


class LiveRos(FakeRos):
    """The bridge's own `RuntimeLive` for the cameras `slugs`, each relayed
    through `turn`, its signalling `AnsweringSignal`. When the first cloud
    session is greeted every camera is started as a `camera_start` starts it,
    and `stop_all_live` is `RuntimeLive`'s, as `RosRuntime` forwards it."""

    def __init__(self, turn, slugs=("front",), **kwargs):
        super().__init__(**kwargs)
        self._turn = turn
        self.slugs = tuple(slugs)
        self.publishers = []
        self.live = RuntimeLive(_Runtime(self.slugs), self._publisher)
        self._starting = None
        self.live_started = asyncio.Event()
        self.live_stopping = asyncio.Event()
        self.live_stopped = asyncio.Event()

    def _publisher(self, **kwargs):
        def signal_factory(url, token, **callbacks):
            return AnsweringSignal([self._turn.ice_server()])

        publisher = LivePublisher(signal_factory=signal_factory, **kwargs)
        self.publishers.append(publisher)
        return publisher

    def set_connected(self, connected):
        super().set_connected(connected)
        if connected and self._starting is None:
            self._starting = asyncio.ensure_future(self._start())

    async def _start(self):
        await asyncio.gather(
            *(
                self.live.start_live(slug, "wss://livekit.invalid", "room-1", "token", slug)
                for slug in self.slugs
            )
        )
        if len(self.live._live_publishers) == len(self.slugs):
            self.live_started.set()

    def connected_publishers(self):
        """How many of the committed publishers have their connection up."""
        return sum(
            1
            for publisher in self.live._live_publishers.values()
            if publisher._pc is not None and publisher._pc.connectionState == "connected"
        )

    def starting(self):
        """Whether a start has not finished yet."""
        return bool(self.live._live_starting)

    async def stop_all_live(self):
        await super().stop_all_live()
        if self.live_stopping.is_set():
            await self.live.stop_all_live()
            return
        self.live_stopping.set()
        await self.live.stop_all_live()
        self.live_stopped.set()
