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

from fleetless_bridge.client import websocket_connect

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
                return _notsent_bytes(ws._ws.get_extra_info("socket"))
            finally:
                # Not `ws.close()`: its close frame would queue behind
                # everything the peer is not reading.
                await ws._session.close()
        finally:
            done.set()
            await runner.cleanup()

    notsent = asyncio.run(scenario())
    assert notsent <= 16384 + 65536, notsent
