# SPDX-License-Identifier: Apache-2.0
"""The websocket's send buffer and the link rate read from the kernel.

fleetless/fleetless#1479: on a slow uplink a pong waited behind hundreds of
kilobytes of snapshots the kernel had accepted and not yet sent. These tests
drive the real adapter (`websocket_connect`) against a local aiohttp server.
"""

import asyncio
import socket
import struct
import time

import pytest

from fleetless_bridge import link_rate
from fleetless_bridge.client import websocket_connect
from fleetless_bridge.link_rate import NOTSENT_LOWAT_BYTES

TCPI_NOTSENT_BYTES_OFFSET = 144


async def _silent_server(done: asyncio.Event):
    """A WebSocket server whose handler accepts the upgrade and never
    receives: aiohttp's reader pauses past 64 KiB, so the peer stops reading
    and the client's kernel is left holding whatever it accepted."""
    from aiohttp import web

    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await done.wait()
        return ws

    app = web.Application()
    app.router.add_get("/ws", handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    port = listener.getsockname()[1]
    await web.SockSite(runner, listener).start()
    return runner, "ws://127.0.0.1:{}/ws".format(port)


def _notsent_bytes(sock) -> int:
    raw = sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 232)
    return struct.unpack_from("I", raw, TCPI_NOTSENT_BYTES_OFFSET)[0]


async def _fill_until_stalled(ws, stall_s: float = 0.5, limit_s: float = 30.0) -> None:
    """Sends 256 kB binary frames until one `send()` has not returned for
    `stall_s`: the kernel has taken all it will take."""
    frame = b"\0" * 256_000
    returned = [time.monotonic()]

    async def sender():
        while True:
            await ws.send(frame)
            returned[0] = time.monotonic()

    task = asyncio.ensure_future(sender())
    deadline = time.monotonic() + limit_s
    try:
        while time.monotonic() - returned[0] < stall_s:
            assert time.monotonic() < deadline, "the peer never stopped taking frames"
            assert not task.done(), task.exception()
            await asyncio.sleep(0.05)
    finally:
        task.cancel()
        try:  # noqa: SIM105
            await task
        except asyncio.CancelledError:
            pass


def test_a_peer_that_stops_reading_leaves_at_most_the_mark_and_a_segment_unsent():
    async def scenario():
        done = asyncio.Event()
        runner, url = await _silent_server(done)
        try:
            ws = await websocket_connect(url, heartbeat=None)
            try:
                await _fill_until_stalled(ws)
                return _notsent_bytes(ws.tcp_socket)
            finally:
                # Not `ws.close()`: its close frame would queue behind
                # everything the peer is not reading.
                await ws._session.close()
        finally:
            done.set()
            await runner.cleanup()

    notsent = asyncio.run(scenario())
    assert notsent <= NOTSENT_LOWAT_BYTES + 65536, notsent


class _RecordingLog:
    """`link_rate`'s logger, as a list of `(level, sentence)`."""

    def __init__(self) -> None:
        self.lines = []

    def __getattr__(self, level):
        def record(fmt, *args, **kwargs):
            self.lines.append((level, fmt % args if args else str(fmt)))

        return record


@pytest.fixture
def logged(monkeypatch):
    """Every test starts as a fresh process would, nothing warned yet, and
    sees what `link_rate` logs."""
    monkeypatch.setattr(link_rate, "_warned_lowat", False)
    recording = _RecordingLog()
    monkeypatch.setattr(link_rate, "log", recording)
    return recording.lines


async def _connect_and_close(url):
    ws = await websocket_connect(url, heartbeat=None)
    await ws._session.close()
    return ws


async def _with_server(scenario):
    done = asyncio.Event()
    runner, url = await _silent_server(done)
    try:
        return await scenario(url)
    finally:
        done.set()
        await runner.cleanup()


def test_the_websocket_socket_carries_the_mark(logged):
    async def scenario(url):
        ws = await websocket_connect(url, heartbeat=None)
        try:
            return ws.tcp_socket.getsockopt(socket.IPPROTO_TCP, socket.TCP_NOTSENT_LOWAT)
        finally:
            await ws._session.close()

    assert asyncio.run(_with_server(scenario)) == NOTSENT_LOWAT_BYTES


def _lowat_warnings(lines):
    return [m for level, m in lines if level == "warning" and "send buffer is not bounded" in m]


def test_a_python_without_the_option_connects_and_warns_once(monkeypatch, logged):
    monkeypatch.delattr(socket, "TCP_NOTSENT_LOWAT")

    async def scenario(url):
        await _connect_and_close(url)
        await _connect_and_close(url)

    asyncio.run(_with_server(scenario))
    assert len(_lowat_warnings(logged)) == 1


class _RefusingSocket:
    def setsockopt(self, *args):
        raise OSError(92, "Protocol not available")


def test_a_kernel_that_refuses_the_option_connects_and_warns_once(logged):
    link_rate.bound_send_buffer(_RefusingSocket())
    link_rate.bound_send_buffer(_RefusingSocket())
    assert len(_lowat_warnings(logged)) == 1
    assert "Protocol not available" in _lowat_warnings(logged)[0]


def test_a_kernel_that_refuses_the_option_still_opens_the_session(monkeypatch, logged):
    """The real adapter, with the socket's `setsockopt` failing: the
    connection opens both times and one warning is logged across them."""
    real_bound = link_rate.bound_send_buffer
    monkeypatch.setattr(
        "fleetless_bridge.client.bound_send_buffer",
        lambda sock: real_bound(_RefusingSocket()),
    )

    async def scenario(url):
        first = await _connect_and_close(url)
        second = await _connect_and_close(url)
        return first, second

    first, second = asyncio.run(_with_server(scenario))
    assert first.tcp_socket is not None and second.tcp_socket is not None
    assert len(_lowat_warnings(logged)) == 1


def test_a_transport_without_a_socket_is_left_alone(monkeypatch, logged):
    import aiohttp

    monkeypatch.setattr(
        aiohttp.ClientWebSocketResponse, "get_extra_info", lambda self, name, default=None: None
    )

    async def scenario(url):
        return await _connect_and_close(url)

    ws = asyncio.run(_with_server(scenario))
    assert ws.tcp_socket is None
    assert not logged
