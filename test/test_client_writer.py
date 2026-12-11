# SPDX-License-Identifier: Apache-2.0
"""`PrioritizedWriter` — the one writer that owns the socket.

Tests it directly here, against `TimedWs` (a fake socket whose `send()`
takes a fixed, known time), `FakeLinkRate` (the link's rate, as the test
sets it) and small `FakeSource` stand-ins for the duck-typed `WriterSource` contract
(`try_next`/`on_sent`/`on_send_failure`). `test_client_writer_wiring.py`
covers `BridgeClient` building and driving a real one.
"""

import asyncio

import pytest
from helpers import TimedWs

import fleetless_bridge.client as client_module
from fleetless_bridge.camera import SNAPSHOT_MAX_BYTES
from fleetless_bridge.client import (
    MAX_SEND_OCCUPANCY_S,
    SNAPSHOT_OCCUPANCY_S,
    PrioritizedWriter,
)
from fleetless_bridge.link_rate import LinkRate


class FakeSource:
    """A pull source: `try_next()` hands back queued items one at a time,
    `None` once empty. Records what the writer reports back through
    `on_sent`/`on_send_failure`, the same way `JobManager` tracks delivery
    and put-back."""

    def __init__(self, items=None):
        self._items = list(items or [])
        self.sent = []
        self.failed = []

    def try_next(self):
        if self._items:
            return self._items.pop(0)
        return None

    def on_sent(self, item):
        self.sent.append(item)

    def on_send_failure(self, item):
        self.failed.append(item)


class FailingWs:
    """A socket whose every send raises immediately — for exercising the
    writer's failure path without waiting out a real disconnect."""

    async def send(self, payload) -> None:
        raise OSError("connection reset")


async def _run_briefly(writer: PrioritizedWriter, seconds: float = 0.3) -> None:
    """Runs `writer.run()` for a bounded window, then cancels it — for
    tests that only care about a burst of sends, not about `run()` ending
    on its own."""
    task = asyncio.ensure_future(writer.run())
    await asyncio.sleep(seconds)
    task.cancel()
    try:  # noqa: SIM105
        await task
    except asyncio.CancelledError:
        pass


def test_a_lower_tier_item_enqueued_later_still_goes_first():
    # A send is already in flight (TimedWs: 0.1 s) when tier 3 ("bulk")
    # then tier 0 ("pong") are enqueued. Tier order, not arrival order,
    # must decide what goes out next: pong before bulk.
    async def scenario():
        ws = TimedWs(0.1)
        writer = PrioritizedWriter(ws, sources=[])
        writer.enqueue(0, "first-accepted")
        task = asyncio.ensure_future(writer.run())
        await asyncio.sleep(0.02)  # the first send is now in flight
        writer.enqueue(3, "bulk")
        writer.enqueue(0, "pong")
        await asyncio.sleep(0.3)
        task.cancel()
        try:  # noqa: SIM105
            await task
        except asyncio.CancelledError:
            pass
        return ws.sent

    sent = asyncio.run(scenario())
    assert sent == ["first-accepted", "pong", "bulk"]


class FakeLinkRate:
    """Stands in for `link_rate.LinkRate`: `estimate()` is whatever the test
    sets, and `run()` records that the writer sampled it and stopped it."""

    def __init__(self, estimate=None):
        self.rate = estimate
        self.started = 0
        self.cancelled = 0

    def estimate(self):
        return self.rate

    async def run(self):
        self.started += 1
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise


def test_the_rate_estimate_is_the_link_rates():
    writer = PrioritizedWriter(TimedWs(0.0), sources=[], link_rate=FakeLinkRate(375_000.0))
    assert writer.rate_estimate() == 375_000.0
    assert writer.snapshot_max_bytes() == int(375_000 * SNAPSHOT_OCCUPANCY_S)


def test_a_session_without_a_reading_asks_at_the_ceiling():
    """The session's first snapshot, a kernel without `tcp_info`, a socket
    that is not TCP: no rate, and the snapshot is asked for at the
    wire-format ceiling. Its own transfer gives the kernel a reading."""
    without_reading = PrioritizedWriter(TimedWs(0.0), sources=[], link_rate=FakeLinkRate(None))
    without_link_rate = PrioritizedWriter(TimedWs(0.0), sources=[])
    assert without_reading.rate_estimate() is None
    assert without_reading.snapshot_max_bytes() == SNAPSHOT_MAX_BYTES
    assert without_link_rate.rate_estimate() is None
    assert without_link_rate.snapshot_max_bytes() == SNAPSHOT_MAX_BYTES


def test_sends_never_set_the_rate_estimate():
    """`send()`'s timing is no measurement of the link: with the kernel's
    unsent bytes bounded, a send returns before most of its bytes left the
    robot (it read 319 MB/s on a 375 kB/s link). Large and small sends, push
    and pulled, leave a writer without a `link_rate` without a rate."""

    async def scenario():
        ws = TimedWs(0.01)
        source = FakeSource([b"p" * 900, b"q" * 300_000])
        writer = PrioritizedWriter(ws, sources=[(1, source)])
        for size in (10, 4000, 100_000, 400_000):
            writer.enqueue(0, b"x" * size)
        await _run_briefly(writer, 0.5)
        return writer.rate_estimate(), writer.snapshot_max_bytes(), len(ws.sent)

    rate, max_bytes, sent_count = asyncio.run(scenario())
    assert sent_count == 6, "the writer did not actually send the frames: {}".format(sent_count)
    assert rate is None, rate
    assert max_bytes == SNAPSHOT_MAX_BYTES


def test_snapshot_max_bytes_follows_the_rate():
    link_rate = FakeLinkRate(375_000.0)
    writer = PrioritizedWriter(TimedWs(0.0), sources=[], link_rate=link_rate)
    slow = writer.snapshot_max_bytes()
    link_rate.rate = 1_500_000.0
    fast = writer.snapshot_max_bytes()
    link_rate.rate = 100_000_000.0
    clamped = writer.snapshot_max_bytes()
    assert (slow, fast) == (93_750, 375_000)
    assert clamped == SNAPSHOT_MAX_BYTES


def test_a_snapshot_budget_is_a_quarter_second_not_the_must_deliver_budget():
    """The two budgets stay apart: a snapshot holds the link for at most
    `SNAPSHOT_OCCUPANCY_S`, a tier 0-4 frame may project to
    `MAX_SEND_OCCUPANCY_S` before it is even warned about."""
    assert SNAPSHOT_OCCUPANCY_S == 0.25
    assert MAX_SEND_OCCUPANCY_S == 2.0


def test_the_link_rate_is_sampled_while_the_writer_runs_and_stopped_after():
    async def scenario():
        link_rate = FakeLinkRate(None)
        writer = PrioritizedWriter(TimedWs(0.0), sources=[], link_rate=link_rate)
        await _run_briefly(writer, 0.1)
        await asyncio.sleep(0)
        return link_rate.started, link_rate.cancelled

    assert asyncio.run(scenario()) == (1, 1)


def test_the_link_rate_also_stops_when_a_send_fails():
    """A send that fails at once ends `run()` before the sampler ever ran:
    nothing of it may be left pending."""

    async def scenario():
        link_rate = FakeLinkRate(None)
        writer = PrioritizedWriter(
            FailingWs(), sources=[(0, FakeSource(["doomed"]))], link_rate=link_rate
        )
        await asyncio.wait_for(writer.run(), timeout=2.0)
        await asyncio.sleep(0)
        others = asyncio.all_tasks() - {asyncio.current_task()}
        return link_rate.started == link_rate.cancelled, [t for t in others if not t.done()]

    stopped, pending = asyncio.run(scenario())
    assert stopped
    assert pending == []


def test_the_writer_reads_the_rate_of_its_sockets_tcp_socket():
    """A socket that has a TCP socket (`_Socket.tcp_socket`) gets a
    `LinkRate` on it without the caller building one; a fake without one
    gets none."""

    class TcpWs(TimedWs):
        tcp_socket = object()

    with_socket = PrioritizedWriter(TcpWs(0.0), sources=[])
    without = PrioritizedWriter(TimedWs(0.0), sources=[])
    assert isinstance(with_socket._link_rate, LinkRate)
    assert with_socket._link_rate._sock is TcpWs.tcp_socket
    assert without._link_rate is None


def test_a_tier2_frame_of_one_seconds_rate_logs_no_warning(monkeypatch):
    warnings = []
    monkeypatch.setattr(client_module.log, "warning", lambda fmt, *a: warnings.append(fmt % a))

    async def scenario():
        ws = TimedWs(0.0)
        writer = PrioritizedWriter(ws, sources=[], link_rate=FakeLinkRate(300_000.0))
        writer.enqueue(2, b"t" * 300_000)
        await _run_briefly(writer, 0.2)
        return ws.sent

    assert len(asyncio.run(scenario())) == 1
    assert not [w for w in warnings if "occupancy budget" in w]


def test_an_oversized_tier3_payload_is_sent_with_a_warning(monkeypatch):
    # The link reads 1_000_000 B/s; a 2_000_000-byte tier-3 payload then
    # projects to 2 s, over a 1 s test budget. Tier <= 4 is must-deliver: it
    # goes out anyway, with a warning naming bytes, rate and projected
    # seconds.
    #
    # Not `caplog`: this suite has already found (see
    # `test_client_datapoints.py`'s `_RecordingLog`, `test_camera_sources.py`'s
    # `capfd`-based tests) that `caplog` does not reliably see records from
    # this module in this environment — a `caplog`-only version would be the
    # exact "cannot fail" instrument shape to avoid. Monkeypatch
    # the module-level `log` instead, the pattern already established for
    # `client.py`.
    class RecordingLog:
        def __init__(self):
            self.warnings = []

        def warning(self, fmt, *args):
            self.warnings.append(fmt % args if args else fmt)

        def __getattr__(self, name):
            return lambda *a, **kw: None

    recording_log = RecordingLog()
    monkeypatch.setattr(client_module, "log", recording_log)

    async def scenario():
        ws = TimedWs(0.01)
        writer = PrioritizedWriter(
            ws, sources=[], max_occupancy_s=1.0, link_rate=FakeLinkRate(1_000_000.0)
        )
        writer.enqueue(3, b"y" * 2_000_000)
        await _run_briefly(writer, 0.3)
        return ws.sent

    sent = asyncio.run(scenario())

    assert b"y" * 2_000_000 in sent
    assert len(recording_log.warnings) == 1
    message = recording_log.warnings[0]
    assert "2000000" in message  # the payload size
    assert "tier 3" in message
    assert "occupancy budget" in message  # names the budget it exceeded
    assert "at 1000000 B/s" in message
    assert "2.0 s" in message


def test_send_failure_calls_on_send_failure_and_ends_run():
    async def scenario():
        source = FakeSource(["doomed"])
        writer = PrioritizedWriter(FailingWs(), sources=[(0, source)])
        # run() must return on its own — not raise, not hang — the moment
        # the send fails.
        await asyncio.wait_for(writer.run(), timeout=2.0)
        return source

    source = asyncio.run(scenario())
    assert source.failed == ["doomed"]
    assert source.sent == []


def test_sources_are_scanned_in_tier_order_not_registration_order():
    # Registered with the higher tier first; the writer must still ask the
    # tier-0 source before the tier-3 one.
    async def scenario():
        ws = TimedWs(0.01)
        tier3 = FakeSource(["bulk"])
        tier0 = FakeSource(["pong"])
        writer = PrioritizedWriter(ws, sources=[(3, tier3), (0, tier0)])
        await _run_briefly(writer, 0.2)
        return ws.sent

    sent = asyncio.run(scenario())
    assert sent == ["pong", "bulk"]


def test_a_hanging_snapshot_pull_never_delays_a_pong():
    """The tier-5 pull must not be awaited inline. `RosRuntime.
    next_snapshot` goes through `_submit_async`, which queues behind
    whatever the ROS executor is already doing and gives up only after
    `WORK_TIMEOUT_S` (ten seconds). This writer is the only sender, so an
    inline await would leave a `pong` already sitting in tier 0 unsent for
    up to those ten seconds — and the cloud closes the socket after about
    six. The pull runs as its own task instead: at most one in flight,
    harvested by a later scan.

    `started == 1` is the second half of the claim, not incidental: a
    fresh pull per tick would park a default-executor thread per tick
    against a wedged ROS executor and exhaust that pool, taking every
    other `_submit_async` caller down with it."""

    class HangingSnapshots:
        def __init__(self):
            self.started = 0

        async def next(self, max_bytes):
            self.started += 1
            await asyncio.sleep(30)  # far longer than this test, or the cloud's patience
            return b"never arrives"

    async def scenario():
        ws = TimedWs(0.01)
        snapshots = HangingSnapshots()
        writer = PrioritizedWriter(ws, sources=[], snapshot_source=snapshots)
        task = asyncio.ensure_future(writer.run())
        # Several ticks: the pull is in flight and going nowhere.
        await asyncio.sleep(0.9)
        writer.enqueue(0, "pong")
        await asyncio.sleep(0.2)
        alive = not task.done()
        task.cancel()
        try:  # noqa: SIM105
            await task
        except asyncio.CancelledError:
            pass
        return ws.sent, alive, snapshots.started

    sent, alive, started = asyncio.run(scenario())
    assert sent == ["pong"]
    assert alive, "run() ended while a pull was merely slow"
    assert started == 1, started


def test_a_raising_source_closes_the_socket_and_ends_run(monkeypatch):
    # A broken source (try_next raises) must not leave run()'s exception
    # unhandled — `client.py` drives run() as fire-and-forget, and an
    # unretrieved exception there would end the writer silently while the
    # bridge stays connected and stops sending anything. Same defect shape
    # `_pump_control`'s 2.0.1 fix closed off in the receive loop (see
    # client.py's own docstring there); same fix here: catch once, log,
    # close the socket so `_converse` notices, and return.
    class RaisingSource:
        def try_next(self):
            raise RuntimeError("source is broken")

        def on_sent(self, item):
            pass

        def on_send_failure(self, item):
            pass

    class RecordingCloseWs:
        def __init__(self):
            self.closed = False

        async def send(self, payload):
            raise AssertionError("nothing should ever be sent")

        async def close(self):
            self.closed = True

    class RecordingLog:
        def __init__(self):
            self.exceptions = []

        def exception(self, fmt, *args):
            self.exceptions.append(fmt % args if args else fmt)

        def __getattr__(self, name):
            return lambda *a, **kw: None

    recording_log = RecordingLog()
    monkeypatch.setattr(client_module, "log", recording_log)

    async def scenario():
        ws = RecordingCloseWs()
        writer = PrioritizedWriter(ws, sources=[(0, RaisingSource())])
        # run() must return on its own — not raise, not hang.
        await asyncio.wait_for(writer.run(), timeout=2.0)
        return ws

    ws = asyncio.run(scenario())
    assert ws.closed
    assert len(recording_log.exceptions) == 1


def test_cancelling_the_writer_stops_it_even_when_a_wake_just_fired():
    """A cancel arriving in the same loop iteration as a `wake()` must still
    end `run()`.

    This is the interleaving `BridgeClient._converse`'s `finally` produces
    at the end of every busy session — `enqueue()` sets `_wake`, then the
    teardown cancels the writer — and `_tick` used to lose it. On Python
    3.10, ROS Humble's interpreter, `asyncio.wait_for` catches the
    cancellation and, if its inner future is already done, returns that
    result instead of re-raising (CPython bpo-37658). The writer then ran
    on forever, `_cancel_pump`'s `await task` never returned, and the
    session hung on teardown with no reconnect to deliver what was queued.

    `wait_for(..., 2.0)` rather than a bare `await`: the failure mode is a
    hang, and a test that reproduces a hang by hanging reports nothing."""

    async def scenario():
        writer = PrioritizedWriter(TimedWs(0.0), sources=[])
        task = asyncio.ensure_future(writer.run())
        # Long enough for the writer to be parked in `_tick` with an
        # `Event.wait` of its own outstanding — the only state in which
        # anything could be swallowed.
        await asyncio.sleep(0.05)
        # Both in one synchronous stretch, so the event resolves and the
        # cancel is delivered without a loop turn between them.
        writer.enqueue(0, "x")
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(scenario())
