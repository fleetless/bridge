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

import fleetless_bridge.client as client_module
from fleetless_bridge import link_rate
from fleetless_bridge.client import BridgeClient, websocket_connect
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


async def _abandon(ws) -> None:
    """Drops a connection whose peer stopped reading. Not `ws.close()`: its
    close frame would queue behind everything the peer is not reading. And
    the socket goes down before the session closes: aiohttp 3.13's
    `ClientSession.close()` otherwise waits for that same peer."""
    ws.tcp_socket.shutdown(socket.SHUT_RDWR)
    await asyncio.wait_for(ws._session.close(), timeout=5.0)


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
                await _abandon(ws)
        finally:
            done.set()
            await runner.cleanup()

    notsent = asyncio.run(scenario())
    # The literal, not `NOTSENT_LOWAT_BYTES`: a bound that moves with the
    # constant passes a 1 MiB mark (1,075,067 bytes unsent).
    assert notsent <= 16384 + 65536, notsent


def test_a_close_against_a_peer_that_stopped_reading_closes_the_socket(monkeypatch):
    """asyncio's transport, told to close, waits for the peer to take what it
    still holds. A peer that stopped reading never does: without the abort
    in `_Socket.close`, the fd stayed open after the close, one per reconnect.
    The close itself must still end at `CLOSE_TIMEOUT_S`, and leave nothing
    for asyncio's default handler to print."""
    monkeypatch.setattr(client_module, "CLOSE_TIMEOUT_S", 1.0)

    async def scenario():
        unhandled = []
        asyncio.get_running_loop().set_exception_handler(
            lambda loop, context: unhandled.append(context)
        )
        done = asyncio.Event()
        runner, url = await _silent_server(done)
        try:
            ws = await websocket_connect(url, heartbeat=None)
            try:
                # Cancels the sender, as `_cancel_pump(writer)` does before
                # `_close`.
                await _fill_until_stalled(ws)
                started = time.monotonic()
                await asyncio.wait_for(BridgeClient._close(None, ws), timeout=10.0)
                elapsed = time.monotonic() - started
                fd = ws.tcp_socket.fileno()
                await asyncio.sleep(0.2)
                return elapsed, fd, unhandled
            finally:
                if ws.tcp_socket.fileno() != -1:
                    await _abandon(ws)
        finally:
            done.set()
            await runner.cleanup()

    elapsed, fd, unhandled = asyncio.run(scenario())
    assert fd == -1
    assert elapsed < 1.0 + 0.5, elapsed
    assert unhandled == []


def test_a_send_cut_off_by_the_close_is_a_failed_send(monkeypatch):
    """The close that aborts the transport also wakes a send still waiting to
    drain. Its bytes were discarded with the transport, so it must fail: a
    job update reported as sent would be marked delivered, and the cloud would
    never hear how the job ended."""
    monkeypatch.setattr(client_module, "CLOSE_TIMEOUT_S", 1.0)

    class JobLike:
        def __init__(self):
            self.count = 0
            self.sent = []
            self.failed = []

        def try_next(self):
            self.count += 1
            return b"\0" * 256_000

        def on_sent(self, payload):
            self.sent.append(self.count)

        def on_send_failure(self, payload):
            self.failed.append(self.count)

    async def scenario():
        done = asyncio.Event()
        runner, url = await _silent_server(done)
        try:
            ws = await websocket_connect(url, heartbeat=None)
            source = JobLike()
            writer = client_module.PrioritizedWriter(ws, sources=[(1, source)])
            task = asyncio.ensure_future(writer.run())
            try:
                last = (len(source.sent), time.monotonic())
                while time.monotonic() - last[1] < 0.5:
                    await asyncio.sleep(0.05)
                    if len(source.sent) != last[0]:
                        last = (len(source.sent), time.monotonic())
                in_flight = source.count
                # As `_pump_control`'s error path does: close with the writer running.
                await asyncio.wait_for(BridgeClient._close(None, ws), timeout=10.0)
                await asyncio.wait_for(task, timeout=5.0)
                return in_flight, source
            finally:
                task.cancel()
                if ws.tcp_socket.fileno() != -1:
                    await _abandon(ws)
        finally:
            done.set()
            await runner.cleanup()

    in_flight, source = asyncio.run(scenario())
    assert in_flight not in source.sent
    assert source.failed == [in_flight]


def test_an_abort_without_the_connection_leaves_a_send_alone():
    """An aiohttp without `ws._response` gives `_Socket` no connection, so
    `_abort` drops nothing: a send that returns afterwards left like any
    other. Failed, it would be put back, and the cloud would get it twice."""

    class Ws:
        async def send_bytes(self, payload):
            pass

    ws = client_module._Socket(None, Ws())
    ws._abort()
    asyncio.run(ws.send(b"frame"))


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


# --- read_tcp_info ------------------------------------------------------------


def _tcp_info_bytes(delivery_rate=0, app_limited=False, bytes_acked=0, notsent=0, length=232):
    raw = bytearray(232)
    raw[7] = 0xA0 | (0x01 if app_limited else 0x00)  # rcv_wscale in the high bits
    struct.pack_into("<Q", raw, 120, bytes_acked)
    struct.pack_into("<I", raw, 144, notsent)
    struct.pack_into("<Q", raw, 160, delivery_rate)
    return bytes(raw[:length])


class _RecordedSocket:
    def __init__(self, raw):
        self.raw = raw
        self.asked = []

    def getsockopt(self, level, option, length):
        self.asked.append((level, option, length))
        if isinstance(self.raw, Exception):
            raise self.raw
        return self.raw


@pytest.fixture
def tcp_info_logged(monkeypatch):
    monkeypatch.setattr(link_rate, "_warned_tcp_info", False)
    recording = _RecordingLog()
    monkeypatch.setattr(link_rate, "log", recording)
    return recording.lines


def _rate_warnings(lines):
    return [m for level, m in lines if level == "warning" and "link rate is not readable" in m]


def test_tcp_info_is_read_with_the_app_limited_bit_clear(tcp_info_logged):
    sock = _RecordedSocket(_tcp_info_bytes(375_000, False, 12_345_678_901, 16_000))
    info = link_rate.read_tcp_info(sock)
    assert info == link_rate.TcpInfo(
        delivery_rate=375_000, app_limited=False, bytes_acked=12_345_678_901, notsent=16_000
    )
    assert sock.asked == [(socket.IPPROTO_TCP, socket.TCP_INFO, 232)]
    assert not tcp_info_logged


def test_tcp_info_is_read_with_the_app_limited_bit_set(tcp_info_logged):
    info = link_rate.read_tcp_info(_RecordedSocket(_tcp_info_bytes(9_000_000, True)))
    assert info.app_limited is True
    assert info.delivery_rate == 9_000_000


def test_a_tcp_info_of_168_bytes_is_enough(tcp_info_logged):
    info = link_rate.read_tcp_info(_RecordedSocket(_tcp_info_bytes(400_000, length=168)))
    assert info.delivery_rate == 400_000


def test_a_tcp_info_too_short_for_the_delivery_rate_is_none_and_warns_once(tcp_info_logged):
    sock = _RecordedSocket(_tcp_info_bytes(400_000, length=100))
    assert link_rate.read_tcp_info(sock) is None
    assert link_rate.read_tcp_info(sock) is None
    assert len(_rate_warnings(tcp_info_logged)) == 1
    assert "100 bytes" in _rate_warnings(tcp_info_logged)[0]


def test_a_failing_tcp_info_is_none_and_warns_once(tcp_info_logged):
    sock = _RecordedSocket(OSError(9, "Bad file descriptor"))
    assert link_rate.read_tcp_info(sock) is None
    assert link_rate.read_tcp_info(sock) is None
    assert len(_rate_warnings(tcp_info_logged)) == 1


def test_a_python_without_tcp_info_is_none(monkeypatch, tcp_info_logged):
    monkeypatch.delattr(socket, "TCP_INFO")
    assert link_rate.read_tcp_info(_RecordedSocket(_tcp_info_bytes())) is None
    assert len(_rate_warnings(tcp_info_logged)) == 1


def test_a_failed_read_without_warn_says_nothing(tcp_info_logged):
    assert link_rate.read_tcp_info(_RecordedSocket(OSError(9, "closed")), warn=False) is None
    assert not tcp_info_logged


def test_tcp_info_is_read_from_a_real_connection():
    """The offsets against this kernel: a fresh connection has acked nothing
    and has nothing unsent."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    client = socket.create_connection(listener.getsockname())
    server, _ = listener.accept()
    try:
        client.sendall(b"x" * 1000)
        server.recv(1000)
        deadline = time.monotonic() + 2.0
        info = link_rate.read_tcp_info(client)
        while info.bytes_acked < 1000 and time.monotonic() < deadline:
            time.sleep(0.01)
            info = link_rate.read_tcp_info(client)
        assert info.notsent == 0
        assert 1000 <= info.bytes_acked <= 1001
    finally:
        client.close()
        server.close()
        listener.close()


# --- LinkRate -------------------------------------------------------------------


class _Kernel:
    """Scripted `tcp_info` readings and the clock they are read at."""

    def __init__(self):
        self.now = 1000.0
        self.acked = 0
        self.notsent = 0
        self.delivery_rate = 0
        self.app_limited = False
        self.readable = True
        self.warn_asked = []

    def read(self, sock, warn=True):
        self.warn_asked.append(warn)
        if not self.readable:
            return None
        return link_rate.TcpInfo(self.delivery_rate, self.app_limited, self.acked, self.notsent)

    def clock(self):
        return self.now


def _link(kernel):
    return link_rate.LinkRate(object(), clock=kernel.clock, read=kernel.read)


def _step(rate, kernel, seconds=1.0, acked_per_s=0, notsent=0, delivery_rate=0, app_limited=False):
    """Samples every 50 ms for `seconds` with the given readings."""
    for _ in range(round(seconds / 0.05)):
        kernel.now += 0.05
        kernel.acked += int(acked_per_s * 0.05)
        kernel.notsent = notsent
        kernel.delivery_rate = delivery_rate
        kernel.app_limited = app_limited
        rate.sample()


def test_nothing_read_is_no_estimate():
    kernel = _Kernel()
    rate = _link(kernel)
    assert rate.estimate() is None
    rate.sample()
    assert rate.estimate() is None


def test_a_busy_link_gives_its_goodput():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    # Always something unsent, 375 kB/s acked; the delivery rate reads high.
    _step(rate, kernel, 3.0, acked_per_s=375_000, notsent=40_000, delivery_rate=800_000)
    assert rate.estimate() == pytest.approx(375_000, rel=0.01)


def test_the_goodput_follows_a_drop_within_its_two_busy_seconds():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 3.0, acked_per_s=750_000, notsent=40_000, delivery_rate=800_000)
    _step(rate, kernel, 2.1, acked_per_s=190_000, notsent=40_000, delivery_rate=800_000)
    assert rate.estimate() == pytest.approx(190_000, rel=0.01)


def test_an_idle_link_gives_the_windows_largest_delivery_rate():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 1.0, acked_per_s=10_000, delivery_rate=2_000_000)
    _step(rate, kernel, 1.0, acked_per_s=10_000, delivery_rate=6_000_000)
    _step(rate, kernel, 1.0, acked_per_s=10_000, delivery_rate=3_000_000)
    assert rate.estimate() == 6_000_000


def test_a_link_busy_under_a_fifth_of_the_window_gives_the_delivery_rate():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 0.5, acked_per_s=200_000, notsent=40_000, delivery_rate=5_000_000)
    _step(rate, kernel, 4.5, acked_per_s=1_000, delivery_rate=5_000_000)
    assert rate.estimate() == 5_000_000


def test_a_link_busy_a_quarter_of_the_window_gives_its_goodput():
    """`BUSY_SHARE_MIN` is 0.2, not more: at 0.4 the goodput takes over too
    late after the link's rate drops, and a pong waits a second behind
    snapshots (fleetless/fleetless#1479)."""
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 3.75, acked_per_s=1_000, delivery_rate=5_000_000)
    _step(rate, kernel, 1.25, acked_per_s=200_000, notsent=40_000, delivery_rate=5_000_000)
    assert rate.estimate() == pytest.approx(200_000, rel=0.01)


def test_app_limited_delivery_rates_are_ignored():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 1.0, delivery_rate=3_000_000)
    _step(rate, kernel, 1.0, delivery_rate=9_000_000, app_limited=True)
    assert rate.estimate() == 3_000_000


def test_only_app_limited_rates_are_no_estimate():
    kernel = _Kernel()
    rate = _link(kernel)
    _step(rate, kernel, 1.0, delivery_rate=9_000_000, app_limited=True)
    assert rate.estimate() is None


def test_a_reading_older_than_five_seconds_drops_out():
    kernel = _Kernel()
    rate = _link(kernel)
    _step(rate, kernel, 0.5, delivery_rate=6_000_000)
    _step(rate, kernel, 4.0, delivery_rate=2_000_000)
    assert rate.estimate() == 6_000_000
    _step(rate, kernel, 1.1, delivery_rate=2_000_000)
    assert rate.estimate() == 2_000_000


def test_busy_seconds_older_than_five_seconds_drop_out():
    kernel = _Kernel()
    rate = _link(kernel)
    rate.sample()
    _step(rate, kernel, 2.0, acked_per_s=375_000, notsent=40_000, delivery_rate=4_000_000)
    _step(rate, kernel, 5.1, acked_per_s=0, delivery_rate=0)
    assert rate.estimate() is None


def test_the_window_stays_bounded_after_ten_thousand_samples():
    kernel = _Kernel()
    rate = _link(kernel)
    for i in range(10_000):
        kernel.now += 0.05
        kernel.acked += 10_000
        kernel.notsent = 40_000 if i % 3 else 0
        kernel.delivery_rate = 1_000_000 - i  # falling: every reading stays in the max deque
        rate.sample()
    assert len(rate._intervals) <= 101
    assert len(rate._rates) <= 101
    assert rate._seconds == pytest.approx(sum(i[1] for i in rate._intervals))


def test_the_window_is_bounded_even_by_a_clock_that_stands_still():
    kernel = _Kernel()
    rate = _link(kernel)
    for _ in range(10_000):
        kernel.now += 1e-6
        rate.sample()
    assert len(rate._intervals) <= link_rate.LinkRate.MAX_INTERVALS


def test_only_a_failed_read_before_the_first_reading_may_warn():
    kernel = _Kernel()
    rate = _link(kernel)
    kernel.readable = False
    rate.sample()
    kernel.readable = True
    rate.sample()
    kernel.readable = False
    rate.sample()
    assert kernel.warn_asked == [True, True, False]


def test_run_without_a_socket_returns_at_once():
    asyncio.run(asyncio.wait_for(link_rate.LinkRate(None).run(), timeout=1.0))


def test_run_samples_until_cancelled():
    kernel = _Kernel()
    rate = link_rate.LinkRate(object(), read=kernel.read)

    async def scenario():
        task = asyncio.ensure_future(rate.run())
        await asyncio.sleep(0.3)
        task.cancel()
        try:  # noqa: SIM105
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())
    assert 3 <= len(kernel.warn_asked) <= 8
