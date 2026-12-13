# SPDX-License-Identifier: Apache-2.0
"""A connection that stops answering without a FIN or an RST, in every phase of
its life, ends in a reconnect within a stated bound, and a SIGTERM while one
hangs ends the bridge with exit 0 within a stated bound
(fleetless/fleetless#1485).

The stand-ins are in `half_open.py`. Each phase names the clock that ends it:

====================================  ==========================================
phase                                 what ends it
====================================  ==========================================
(a) the TCP connect, the TLS          `handshake_timeout`, around the whole
    handshake                         `connect` in `_open`
(b) the WebSocket upgrade             the same
(c) after `hello_ok`, idle            `idle_timeout` in `_recv`; then
                                      `CLOSE_TIMEOUT_S` for the close
(d) the same with the send buffer     the same: the receive side's clock does
    full                              not depend on the send side
(e) the session after a reset, with   the session's teardown stops every
    live sessions whose TURN relay    camera together, each stop waiting for
    stopped answering, or starts      its peer connection's close at most
    still waiting for its ALLOCATE    `PEER_CONNECTION_CLOSE_TIMEOUT_S`, and
                                      cancels a start still joining, which
                                      stops its half-joined publisher the same
                                      way
====================================  ==========================================

(a) to (d) were bounded already in 6.6.7, and these tests pin that. (e) was not:
the peer connection's close waits for aioice to delete the TURN allocation
(63.5 s of retries) and then for the relay's TCP or TLS socket to close, which
over TLS on Python 3.10 takes until the kernel gives up on it. That is the
field report's eight minutes with no log line, and the SIGTERM that did not
end them. The cameras were stopped one after another, so k of them waited k
such closes, and a start still gathering against the silent relay held the
session end for aioice's 63.5 s on Humble and Jazzy.
"""

import asyncio  # noqa: I001
import contextlib
import datetime
import fcntl
import gc
import os
import queue
import signal
import struct
import subprocess
import sys
import termios
import textwrap
import threading
import time
import weakref

import fleetless_bridge.client as client_module
import fleetless_bridge.live_close as live_close_module
import pytest
from fake_cloud import FakeCloud, accepts, sequence
from fleetless_bridge.client import BridgeClient, StopReason, websocket_connect
from fleetless_bridge.config import BridgeConfig
from fleetless_bridge.link_rate import NOTSENT_LOWAT_BYTES
from fleetless_bridge.live_close import PEER_CONNECTION_CLOSE_TIMEOUT_S
from half_open import (
    LiveRos,
    TurnStandIn,
    full_listener,
    go_silent,
    mute_server,
    relay_certificate,
    reset,
)
from helpers import RecordingSleep

from test_client_credential_audit import _RecordingLog

HANDSHAKE_TIMEOUT_S = 2.0
IDLE_TIMEOUT_S = 2.0
#: What a bound may be late by on a loaded CI runner: scheduling, not a clock.
MARGIN_S = 2.0
#: How long a test waits before it calls a missing reconnect a failure.
GIVE_UP_S = 30.0

TEST_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_DIR = os.path.dirname(TEST_DIR)


class _Attempts:
    """`websocket_connect`, recording when each connection attempt began."""

    def __init__(self):
        self.started = []

    async def __call__(self, url):
        self.started.append(time.monotonic())
        return await websocket_connect(url)


def _client(url, attempts, **kwargs):
    kwargs.setdefault("handshake_timeout", HANDSHAKE_TIMEOUT_S)
    kwargs.setdefault("idle_timeout", IDLE_TIMEOUT_S)
    return BridgeClient(
        BridgeConfig(token="frt_test_token", cloud_url=url),
        connect=attempts,
        sleep=RecordingSleep(),
        **kwargs,
    )


async def _until(condition, what, give_up_s=GIVE_UP_S):
    deadline = time.monotonic() + give_up_s
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("{} did not happen within {:.0f} s".format(what, give_up_s))
        await asyncio.sleep(0.01)


async def _stop(client, task):
    client.stop()
    return await asyncio.wait_for(task, timeout=GIVE_UP_S)


@pytest.fixture
def logged(monkeypatch):
    recording = _RecordingLog()
    monkeypatch.setattr(client_module, "log", recording)
    return recording.messages


# --- (a) and (b): the connection never opens ---------------------------------


def _second_attempt_after(url):
    """Seconds from the first connection attempt to the second."""

    async def scenario():
        attempts = _Attempts()
        client = _client(url, attempts)
        task = asyncio.ensure_future(client.run())
        await _until(lambda: len(attempts.started) >= 2, "a second connection attempt")
        assert await _stop(client, task) is StopReason.SHUTDOWN
        return attempts.started[1] - attempts.started[0]

    return asyncio.run(scenario())


def test_a_tcp_connect_that_is_never_answered_is_given_up_and_retried(logged):
    """(a) A SYN dropped: the TCP connect never completes."""
    listener, fillers, port = full_listener()
    try:
        elapsed = _second_attempt_after("ws://127.0.0.1:{}/bridge".format(port))
    finally:
        for sock in [*fillers, listener]:
            sock.close()
    assert HANDSHAKE_TIMEOUT_S - 0.1 <= elapsed <= HANDSHAKE_TIMEOUT_S + MARGIN_S, elapsed
    assert any(m.startswith("Could not open a connection") for m in logged), logged


def _against_a_mute_server(scheme):
    async def scenario():
        server, port = await mute_server()
        try:
            url = "{}://127.0.0.1:{}/bridge".format(scheme, port)
            return await asyncio.get_running_loop().run_in_executor(
                None, _second_attempt_after, url
            )
        finally:
            server.close()

    return asyncio.run(scenario())


def test_a_tls_handshake_that_is_never_answered_is_given_up_and_retried(logged):
    """(a) The TCP connection opens, and the ClientHello gets no answer."""
    elapsed = _against_a_mute_server("wss")
    assert HANDSHAKE_TIMEOUT_S - 0.1 <= elapsed <= HANDSHAKE_TIMEOUT_S + MARGIN_S, elapsed
    assert any(m.startswith("Could not open a connection") for m in logged), logged


def test_a_websocket_upgrade_that_is_never_answered_is_given_up_and_retried(logged):
    """(b) The upgrade request gets no answer."""
    elapsed = _against_a_mute_server("ws")
    assert HANDSHAKE_TIMEOUT_S - 0.1 <= elapsed <= HANDSHAKE_TIMEOUT_S + MARGIN_S, elapsed
    assert any(m.startswith("Could not open a connection") for m in logged), logged


# --- (c) and (d): after hello_ok ------------------------------------------------


def _silent_after_hello(release):
    async def behavior(session):
        await session.recv_hello()
        await session.accept()
        go_silent(session)
        await release.wait()
        # Its reading is paused, so a close would wait out aiohttp's own
        # timeout for a close frame it cannot read.
        session.abort()

    return behavior


def _unsent_bytes(sock):
    """What the kernel still holds to send on `sock` (SIOCOUTQ)."""
    return struct.unpack("i", fcntl.ioctl(sock.fileno(), termios.TIOCOUTQ, b"\0" * 4))[0]


def _session_after_hello_goes_silent(monkeypatch, flood):
    """Seconds from the greeting to the second connection attempt, and what
    the first socket still held to send when the session gave up on it."""
    monkeypatch.setattr(client_module, "CLOSE_TIMEOUT_S", 1.0)
    unsent = []
    original_close = BridgeClient._close

    async def close(self, ws):
        if getattr(ws, "tcp_socket", None) is not None and ws.tcp_socket.fileno() != -1:
            unsent.append(_unsent_bytes(ws.tcp_socket))
        await original_close(self, ws)

    monkeypatch.setattr(BridgeClient, "_close", close)
    if flood:
        original_build = BridgeClient._build_writer

        def build(self, ws):
            writer = original_build(self, ws)
            if fillers:
                return writer  # the session after the reconnect is left alone

            async def fill():
                # Snapshots' worth of backfill, as in the field report: more than any
                # send buffer takes.
                while True:
                    if self.robot_id is not None:
                        for _ in range(8):
                            writer.enqueue(client_module._TIER_BACKFILL, b"\0" * 200_000)
                    await asyncio.sleep(0.1)

            fillers.append(asyncio.ensure_future(fill()))
            return writer

        fillers = []
        monkeypatch.setattr(BridgeClient, "_build_writer", build)

    async def scenario():
        release = asyncio.Event()
        async with FakeCloud(sequence(_silent_after_hello(release), accepts())) as cloud:
            attempts = _Attempts()
            client = _client(cloud.url, attempts)
            task = asyncio.ensure_future(client.run())
            await _until(lambda: client.robot_id is not None, "the greeting")
            greeted = time.monotonic()
            await _until(lambda: len(attempts.started) >= 2, "a second connection attempt")
            elapsed = attempts.started[1] - greeted
            assert await _stop(client, task) is StopReason.SHUTDOWN
            release.set()
            if flood:
                for filler in fillers:
                    filler.cancel()
            return elapsed

    return asyncio.run(scenario()), unsent


def test_a_session_whose_cloud_goes_silent_after_hello_reconnects(monkeypatch, logged):
    """(c) Greeted, then nothing more: no frame, no pong, no FIN."""
    elapsed, _ = _session_after_hello_goes_silent(monkeypatch, flood=False)
    bound = IDLE_TIMEOUT_S + client_module.CLOSE_TIMEOUT_S + MARGIN_S
    assert IDLE_TIMEOUT_S - 0.1 <= elapsed <= bound, elapsed
    assert any("treating the connection as dead" in m for m in logged), logged


def test_a_session_with_a_full_send_buffer_reconnects(monkeypatch, logged):
    """(d) As (c), with the bridge sending more than the link takes, so the
    session ends with the send buffer full, as the field report's did (Send-Q 1326,
    every segment retransmitted)."""
    elapsed, unsent = _session_after_hello_goes_silent(monkeypatch, flood=True)
    bound = IDLE_TIMEOUT_S + client_module.CLOSE_TIMEOUT_S + MARGIN_S
    assert IDLE_TIMEOUT_S - 0.1 <= elapsed <= bound, elapsed
    assert any("treating the connection as dead" in m for m in logged), logged
    # The control: the link was full, not merely in use. The bridge keeps at
    # most `NOTSENT_LOWAT_BYTES` and a segment unsent (`bound_send_buffer`);
    # writes stall once the kernel holds that much.
    assert unsent and unsent[0] >= NOTSENT_LOWAT_BYTES, unsent


# --- (e): the teardown after a reset, with a live session -----------------------


def _resets_when(release):
    async def behavior(session):
        await session.recv_hello()
        await session.accept()
        await release.wait()
        reset(session)

    return behavior


@pytest.fixture(params=["tcp", "tls"])
def relay_tls(request, tmp_path, monkeypatch):
    """`None` for a TURN relay over TCP; for one over TLS, the certificate and
    key `TurnStandIn` serves, trusted through `SSL_CERT_FILE`. Over TLS the
    close also waits for the relay's close_notify, which on Python 3.10
    (Humble) never comes: the field report's case."""
    if request.param == "tcp":
        return None
    tls = relay_certificate(tmp_path)
    monkeypatch.setenv("SSL_CERT_FILE", tls[0])
    return tls


def _reset_with_live_on_a_silent_relay(relay_tls, slugs, joining, before_reset=None):
    """The cloud connection is reset while live runs for `slugs`, or, with
    `joining`, while their starts still wait for the relay's ALLOCATE, and the
    TURN relay has stopped answering. Returns the seconds from the reset to
    the reconnect (`None`: none within the bound and 5 s more), the reason
    the client stopped, and the publishers."""
    bound = PEER_CONNECTION_CLOSE_TIMEOUT_S + MARGIN_S

    async def scenario():
        turn = await TurnStandIn(relay_tls).start()
        if joining:
            turn.go_silent()
        release = asyncio.Event()
        async with FakeCloud(sequence(_resets_when(release), accepts())) as cloud:
            attempts = _Attempts()
            ros = LiveRos(turn, slugs)
            client = _client(cloud.url, attempts, ros=ros)
            task = asyncio.ensure_future(client.run())
            elapsed = None
            closed = None
            try:
                if joining:
                    await _until(
                        lambda: len(turn.connections) >= len(slugs) and ros.starting(),
                        "every start waiting for the relay",
                        GIVE_UP_S,
                    )
                    # Long enough for every ALLOCATE to have gone out.
                    await asyncio.sleep(0.5)
                    assert ros.starting() and turn.allocations == 0
                else:
                    await asyncio.wait_for(ros.live_started.wait(), timeout=GIVE_UP_S)
                    await _until(
                        lambda: ros.connected_publishers() == len(slugs),
                        "every live connection up",
                        GIVE_UP_S,
                    )
                    assert turn.allocations == len(slugs)
                    turn.go_silent()
                if before_reset is not None:
                    before_reset()
                reset_at = time.monotonic()
                release.set()
                with contextlib.suppress(AssertionError):
                    await _until(lambda: len(attempts.started) >= 2, "a reconnect", bound + 5.0)
                if len(attempts.started) >= 2:
                    elapsed = attempts.started[1] - reset_at
                # The relay's side sees a close a moment after the bridge's.
                with contextlib.suppress(AssertionError):
                    await _until(lambda: turn.lost >= len(slugs), "the relay sockets closed", 1.0)
                closed = turn.lost
            finally:
                # The relay goes away for good, which ends a close still
                # waiting for it. A join aioice still retries is not ended by
                # that: a stop that does not end is left to the assertions.
                turn.close()
                reason = None
                with contextlib.suppress(asyncio.TimeoutError):
                    reason = await _stop(client, task)
            return elapsed, reason, ros, closed

    elapsed, reason, ros, closed = asyncio.run(scenario())
    assert elapsed is not None, "no reconnect within {:.0f} s of the reset".format(bound + 5.0)
    assert elapsed <= bound, elapsed
    assert reason is StopReason.SHUTDOWN
    assert ros.live_stopped.is_set()
    assert ros.live._live_publishers == {} and ros.live._live_joins == {}
    assert len(ros.publishers) == len(slugs)
    if joining:
        # Every socket a cancelled join had opened to the relay was closed by
        # the session's end, before the reconnect: none waits for the relay.
        assert closed == len(slugs), closed
    return ros


def test_a_reset_with_a_live_session_on_a_silent_relay_reconnects(monkeypatch, relay_tls):
    """(e) The field report's sequence: the cloud connection is reset while a live
    session runs, and the live session's TURN relay has stopped answering
    too. The session's teardown stops the live session, whose peer connection
    waits for the relay; the reconnect waits for the teardown. aioice gives
    the allocation's delete 63.5 s, and over TLS the relay's socket then
    holds the close until the kernel gives up on it (Python 3.10) or 30 s
    more. Here: one bound for the close, and the reconnect right after it."""
    warnings = _RecordingLog()
    monkeypatch.setattr(live_close_module, "log", warnings)
    _reset_with_live_on_a_silent_relay(relay_tls, ["front"], joining=False)
    assert [m for m in warnings.messages if m.startswith("A live peer connection did not close")]


def test_a_reset_with_three_live_cameras_on_a_silent_relay_reconnects_within_one_bound(
    monkeypatch,
):
    """(e) with three cameras live: their stops run together, so the session
    end waits for one bounded close, not three after one another."""
    warnings = _RecordingLog()
    monkeypatch.setattr(live_close_module, "log", warnings)
    _reset_with_live_on_a_silent_relay(None, ["front", "rear", "arm"], joining=False)
    closes = [m for m in warnings.messages if m.startswith("A live peer connection did not close")]
    assert len(closes) == 3, warnings.messages


def test_a_reset_while_a_live_start_waits_for_a_silent_relay_reconnects(relay_tls):
    """(e) with a `camera_start` still joining: its TURN ALLOCATE is never
    answered. aioice gathers for 63.5 s on Humble and Jazzy (5 s on Lyrical),
    and the session end used to wait for the start. It cancels the join
    instead, and the start stops its half-joined publisher, within the same
    bound."""
    _reset_with_live_on_a_silent_relay(relay_tls, ["front"], joining=True)


def test_a_dead_weakref_proxy_in_the_process_does_not_keep_a_relay_socket_open():
    """The relay socket a cancelled join left open is looked for among every
    object the collector tracks, and a dead `weakref.proxy` is one that
    `isinstance` cannot ask its class: it raises `ReferenceError`. That one
    object used to end the scan, and the socket stayed open.

    The proxy is made just before the reset, after a collection has moved the
    join's relay client to an older generation, so the scan meets the proxy
    first."""

    class Gone:
        pass

    dead = []

    def leave_a_dead_proxy():
        gc.collect()
        gone = Gone()
        dead.append(weakref.proxy(gone))
        del gone
        assert any(candidate is dead[0] for candidate in gc.get_objects())
        with pytest.raises(ReferenceError):
            isinstance(dead[0], int)

    _reset_with_live_on_a_silent_relay(
        None, ["front"], joining=True, before_reset=leave_a_dead_proxy
    )
    assert dead


# --- SIGTERM while the teardown hangs -------------------------------------------

#: The bridge, as `main()` runs it, with `RosRuntime` replaced by `LiveRos` and
#: the cloud and the relay in a thread of their own. It prints LIVE-STOPPING
#: once the session's teardown is waiting for the live session's stop.
_BRIDGE = textwrap.dedent(
    """
    import asyncio, os, sys, threading
    sys.path[:0] = [{test_dir!r}, {repo_dir!r}]

    import fleetless_bridge.ros_runtime as ros_runtime
    from fleetless_bridge import main as entry
    from fake_cloud import FakeCloud, accepts, sequence
    from half_open import LiveRos, TurnStandIn, reset

    server_loop = asyncio.new_event_loop()
    ready = threading.Event()
    reset_now = threading.Event()
    servers = {{}}

    async def resets_on_request(session):
        await session.recv_hello()
        await session.accept()
        while not reset_now.is_set():
            await asyncio.sleep(0.01)
        reset(session)

    def serve():
        asyncio.set_event_loop(server_loop)

        async def setup():
            servers["turn"] = await TurnStandIn({tls!r}).start()
            if {case!r} != "live":
                servers["turn"].go_silent()
            servers["cloud"] = FakeCloud(sequence(resets_on_request, accepts()))
            await servers["cloud"].__aenter__()

        server_loop.run_until_complete(setup())
        ready.set()
        server_loop.run_forever()

    threading.Thread(target=serve, daemon=True).start()
    ready.wait()

    class Ros(LiveRos):
        def start(self, loop):
            loop.create_task(self._cut_off())

        def stop(self):
            pass

        def stopping(self):
            pass

        async def _cut_off(self):
            if {case!r} != "live":
                while not (servers["turn"].connections and self.starting()):
                    await asyncio.sleep(0.05)
                await asyncio.sleep(0.5)
                if {case!r} == "joining-unreset":
                    print("JOINING", flush=True)
                    return
            else:
                await self.live_started.wait()
                while self.connected_publishers() < 1:
                    await asyncio.sleep(0.05)
                server_loop.call_soon_threadsafe(servers["turn"].go_silent)
                await asyncio.sleep(0.2)
            reset_now.set()

        async def stop_all_live(self):
            if not self.live_stopping.is_set():
                print("LIVE-STOPPING", flush=True)
            await super().stop_all_live()

    ros_runtime.RosRuntime = lambda: Ros(servers["turn"])
    os.environ["FLEETLESS_TOKEN"] = "frt_test_token"
    os.environ["FLEETLESS_CLOUD_URL"] = servers["cloud"].url + "/bridge"
    entry.main()
    """
)


#: What the child's interpreter may take to start, up to the stand-in's first
#: line, and to exit after "Bridge stopped". Neither is the bridge's bound; a
#: CPU starved to an eighth of a core takes seconds for each.
_START_S = 2 * GIVE_UP_S
_EXIT_S = 10.0


def _logged_at(text, phrase):
    """The time, in seconds, of the first log line of `text` that says
    `phrase`, from the line's own timestamp (`2026-12-13 01:38:53,930 ...`)."""
    line = next(line for line in text.splitlines() if phrase in line)
    stamp = datetime.datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S,%f")
    return stamp.timestamp()


@pytest.mark.parametrize("case", ["live", "joining", "joining-unreset"])
def test_sigterm_while_a_live_teardown_hangs_ends_the_bridge_with_exit_0(relay_tls, case):
    """The field report's SIGTERM: logged, and then nothing, because the stop waits for
    the session's teardown and the teardown for the relay. The same with a
    `camera_start` still joining, whose ALLOCATE the relay never answers: after
    a reset, and (`joining-unreset`) with the SIGTERM itself ending the session.
    Bound: the close's own bound, and what the rest of the stop takes.

    Nothing is logged as an error after the stop: a relay socket a cancelled
    join left open used to log, on Python 3.10 over TLS, `Fatal error on SSL
    transport` once the loop had closed.

    The bound is the bridge's: from its own "Received SIGTERM" to its "Bridge
    stopped", read off its log. The exit after that is the interpreter's
    (unloading aiortc, av and their threads), and a starved CPU stretches it
    by seconds; it gets `_EXIT_S` of its own, and the start `_START_S`."""
    ready = "JOINING" if case == "joining-unreset" else "LIVE-STOPPING"
    bound = PEER_CONNECTION_CLOSE_TIMEOUT_S + 3.0
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            _BRIDGE.format(test_dir=TEST_DIR, repo_dir=REPO_DIR, tls=relay_tls, case=case),
        ],
        cwd=REPO_DIR,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    lines = queue.Queue()
    reader = threading.Thread(
        target=lambda: [lines.put(line) for line in child.stdout], daemon=True
    )
    reader.start()
    output = []
    try:
        deadline = time.monotonic() + _START_S
        while not output or output[-1].strip() != ready:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (child.poll() is not None and lines.empty()):
                pytest.fail("the live teardown never began:\n{}".format("".join(output)))
            with contextlib.suppress(queue.Empty):
                output.append(lines.get(timeout=min(remaining, 0.1)))
        # Well inside the close, or the join: aioice is still retrying.
        time.sleep(0.5)
        child.send_signal(signal.SIGTERM)
        sent = time.monotonic()
        try:
            child.wait(timeout=bound + _EXIT_S)
        except subprocess.TimeoutExpired:
            pytest.fail(
                "the bridge was still running {:.0f} s after SIGTERM:\n{}".format(
                    bound + _EXIT_S, "".join(output)
                )
            )
        elapsed = time.monotonic() - sent
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
        reader.join(timeout=5.0)
        while not lines.empty():
            output.append(lines.get())
        child.stdout.close()
    assert child.returncode == 0, "".join(output)
    text = "".join(output)
    assert "Received SIGTERM" in text and "Bridge stopped" in text, text
    stopped_after = _logged_at(text, "Bridge stopped") - _logged_at(text, "Received SIGTERM")
    assert 0 <= stopped_after <= bound, (stopped_after, text)
    assert elapsed <= bound + _EXIT_S, elapsed
    assert "Fatal error" not in text and "Traceback" not in text, text
