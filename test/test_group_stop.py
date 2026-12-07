# SPDX-License-Identifier: Apache-2.0
"""A stop sent to the bridge's whole process group: a clean stop, no crash.

systemd stops a unit by signalling every process in its control group
(`KillMode=control-group`, the default), and `kill -TERM -<pgid>` does the
same to a process group. The failsafe process gets the SIGTERM together with
the bridge, fires every armed failsafe and exits, usually before the
bridge's own stop reaches its watchdog. That is the bridge's stop, not a
crash: no ERROR line saying the failsafe process ended, failed or did not
start, and no replacement process (fleetless/fleetless#1124, the area C
review's finding 1: 18 of 19 such stops logged one before).

Every bridge here runs as `python3 -m fleetless_bridge.main` in a session of
its own, against the suite's fake cloud, and is stopped with
`os.killpg(<its pid>, SIGTERM)`: the group is the bridge's own, never this
test's.
"""

import asyncio  # noqa: I001
import logging
import os
import pathlib
import signal
import subprocess
import sys
import time
from dataclasses import dataclass, field
from typing import List, Optional, Set

import pytest
from fake_cloud import FakeCloud, accepts
from geometry_msgs.msg import Twist

from fleetless_bridge.failsafe import (
    GROUP_STOP_GRACE_S,
    REASON_CRASHED,
    STATE_FAILED,
    STATE_OK,
    FailsafeWatchdog,
)
from test_early_stop import ROOT, SIDE_BY_SIDE, _bridge_env, _error_lines, _tail, _indented
from test_ros_runtime import WITNESS_PROCESS_READY_TIMEOUT_S, _start_witness_process
from test_ros_runtime_failsafe import _rx

#: The watchdog's verdict on its first self-test: from here on the failsafe
#: process runs its loop, and a SIGTERM makes it say `terminating`.
_WATCHDOG_UP = "failsafe watchdog: self-test late by"

#: The bridge's first log line, after the imports and before ROS.
_ITS_START = "Starting fleetless_bridge"

_IT_STOPPED = "Bridge stopped"

#: The lines a stop must not write: the failsafe process judged crashed, or
#: not started. `_error_lines` catches them by their level; named here too,
#: so that a failure says which.
_CRASH_LINES = (
    "the failsafe process ended (exit code",
    "Failsafe watchdog failed",
    "did not start",
)

#: How long a bridge is waited for to reach a moment, and to stop.
REACHED_WITHIN_S = 60.0
STOPPED_WITHIN_S = 30.0

#: Stops while the watchdog is up, connected and idle: before the fix, nearly
#: every one of them logged the crash.
STOPS_WHILE_UP = 6

#: Stops in the start, counted from the bridge's first log line: before the
#: failsafe process exists, while it imports, and around its self-test.
STARTUP_MOMENTS = (0.3, 0.75, 1.0, 1.5, 2.0, 3.0, 4.5, 6.0)


@dataclass
class _GroupStop:
    what: str
    reached: bool = False
    exit_code: Optional[int] = None
    failsafe_pids: Set[int] = field(default_factory=set)
    output: str = ""

    def problems(self) -> List[str]:
        if not self.reached:
            return ["never reached the moment (exit code {})".format(self.exit_code)]
        found = []
        if self.exit_code is None:
            found.append("still running {:.0f} s after the signal".format(STOPPED_WITHIN_S))
        elif self.exit_code != 0:
            found.append("exit code {}".format(self.exit_code))
        if "Traceback" in self.output:
            found.append("a stack trace")
        for line in _CRASH_LINES:
            if line in self.output:
                found.append("`{}` in the log".format(line))
        if _error_lines(self.output):
            found.append("a log line at error level")
        if self.output.count(_IT_STOPPED) != 1:
            found.append("`{}` logged {} times".format(_IT_STOPPED, self.output.count(_IT_STOPPED)))
        if len(self.failsafe_pids) > 1:
            found.append(
                "{} failsafe processes, a replacement among them".format(len(self.failsafe_pids))
            )
        return found

    def describe(self) -> str:
        return "{}: {}\n{}".format(
            self.what, ", ".join(self.problems()), _indented(_tail(self.output, 20))
        )


def _failsafe_processes(pgid: int) -> Set[int]:
    """The failsafe processes in the process group `pgid`, by their PIDs."""
    found = set()
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open("/proc/{}/stat".format(entry)) as f:
                fields = f.read().rsplit(")", 1)[1].split()
            if int(fields[2]) != pgid or fields[0] == "Z":
                continue
            with open("/proc/{}/cmdline".format(entry), "rb") as f:
                if b"fleetless_bridge.failsafe_process" in f.read():
                    found.add(int(entry))
        except (OSError, ValueError, IndexError):
            continue
    return found


async def _group_stop(
    what: str, wait_for: str, after_s: float, cloud_url: str, workdir: pathlib.Path
) -> _GroupStop:
    workdir.mkdir()
    log_path = workdir / "bridge.log"
    with open(log_path, "wb") as log_file:
        bridge = subprocess.Popen(
            [sys.executable, "-m", "fleetless_bridge.main"],
            cwd=str(ROOT),
            env=_bridge_env(cloud_url, workdir),
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            # A group of its own, led by the bridge: the signal below reaches
            # the bridge and its failsafe process, and nothing of this test.
            start_new_session=True,
        )
    result = _GroupStop(what)
    pgid = bridge.pid
    try:
        born = time.monotonic()
        while bridge.poll() is None and time.monotonic() - born < REACHED_WITHIN_S:
            if wait_for in log_path.read_text(errors="replace"):
                result.reached = True
                break
            await asyncio.sleep(0.005)
        if result.reached:
            signal_at = time.monotonic() + after_s
            while time.monotonic() < signal_at:
                result.failsafe_pids |= _failsafe_processes(pgid)
                await asyncio.sleep(0.002)
            os.killpg(pgid, signal.SIGTERM)
            sent = time.monotonic()
            while bridge.poll() is None and time.monotonic() - sent < STOPPED_WITHIN_S:
                result.failsafe_pids |= _failsafe_processes(pgid)
                await asyncio.sleep(0.002)
    finally:
        if bridge.poll() is None:
            os.killpg(pgid, signal.SIGKILL)  # the bridge's own group, as above
        else:
            result.exit_code = bridge.returncode
        bridge.wait()
        # Nothing of the group may be left behind; a straggler is killed so
        # that the next test starts clean, and still counts as a problem.
        try:
            os.killpg(pgid, signal.SIGKILL)
            result.output = "a process of the group was left behind\n"
        except ProcessLookupError:
            pass
    result.output += log_path.read_text(errors="replace")
    return result


async def _never_reads(session) -> None:
    """A cloud that stops reading once it greeted the bridge: the bridge's
    close waits for an answer that never comes (`CLOSE_TIMEOUT_S`), as it
    waits for a slow cloud, and its runtime's stop comes seconds after the
    signal."""
    await asyncio.sleep(3600)


async def _stops(moments, tmp_path, then=None) -> List[_GroupStop]:
    async with FakeCloud(accepts(then=then)) as cloud:
        turn = asyncio.Semaphore(SIDE_BY_SIDE)

        async def one(index, what, wait_for, after_s):
            async with turn:
                return await _group_stop(
                    what, wait_for, after_s, cloud.url, tmp_path / "stop-{:02d}".format(index)
                )

        return await asyncio.gather(*(one(i, *m) for i, m in enumerate(moments)))


def _assert_clean(stops: List[_GroupStop]) -> None:
    failed = [stop for stop in stops if stop.problems()]
    assert not failed, "{} of {} group stops were not clean:\n\n{}".format(
        len(failed), len(stops), "\n\n".join(stop.describe() for stop in failed)
    )


@pytest.mark.parametrize(
    "then",
    [
        pytest.param(None, id="a-cloud-that-answers-the-close"),
        # Without the fix every stop here logged the crash, and a replacement
        # process started while the bridge was stopping.
        pytest.param(_never_reads, id="a-cloud-that-never-answers-the-close"),
    ],
)
def test_a_group_stop_of_a_running_bridge_is_no_failsafe_crash(tmp_path, then):
    moments = [
        ("{:.2f} s after the watchdog was up".format(after), _WATCHDOG_UP, after)
        for after in [0.2 + 0.3 * n for n in range(STOPS_WHILE_UP)]
    ]
    stops = asyncio.run(_stops(moments, tmp_path, then))
    _assert_clean(stops)
    assert all(len(stop.failsafe_pids) == 1 for stop in stops), [s.failsafe_pids for s in stops]


def test_a_group_stop_during_the_start_is_no_failsafe_crash(tmp_path):
    moments = [
        ("{:.2f} s after its first log line".format(after), _ITS_START, after)
        for after in STARTUP_MOMENTS
    ]
    _assert_clean(asyncio.run(_stops(moments, tmp_path)))


# --- the seams, in the watchdog itself ---------------------------------------
#
# The race above, one order at a time: the process ends before the bridge's
# stop reaches the watchdog, after it, and with no stop at all.

_ENDED_WITH_THE_STOP = "Failsafe watchdog: the failsafe process ended with the bridge's stop"


class _Logged(logging.Handler):
    def __init__(self):
        super().__init__()
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def lines(self, level=logging.DEBUG):
        return [r.getMessage() for r in self.records if r.levelno >= level]


@pytest.fixture
def logged():
    handler = _Logged()
    logger = logging.getLogger("fleetless_bridge.failsafe")
    logger.addHandler(handler)
    previous = logger.level
    logger.setLevel(logging.DEBUG)
    yield handler
    logger.setLevel(previous)
    logger.removeHandler(handler)


def _until(condition, timeout_s, what):
    deadline = time.monotonic() + timeout_s
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("not {} within {:.0f} s".format(what, timeout_s))
        time.sleep(0.01)


def _gone(pid):
    """Whether our child `pid` has exited (gone, or a zombie not reaped yet)."""
    try:
        with open("/proc/{}/stat".format(pid)) as f:
            return f.read().rsplit(")", 1)[1].split()[0] == "Z"
    except FileNotFoundError:
        return True


@pytest.fixture
def watchdog():
    created = []

    def make(**kwargs):
        dog = FailsafeWatchdog("group_stop_unit", **kwargs)
        created.append(dog)
        return dog

    yield make
    for dog in created:
        dog.stop()


def _up(watchdog, **kwargs):
    dog = watchdog(**kwargs)
    dog.start()
    _until(lambda: dog.state == STATE_OK, 30.0, "ok")
    return dog


@pytest.mark.parametrize("stop_after_s", [None, 0.0, 0.3, GROUP_STOP_GRACE_S * 0.8])
def test_a_process_that_ended_on_the_group_s_sigterm_is_no_crash(watchdog, logged, stop_after_s):
    """`None`: the bridge heard the stop first (`stopping()` before the
    signal reached the process). Otherwise the process ended first, and the
    stop came that long after: within the grace, so no crash either way.

    "That long after" counts from where the supervisor starts its grace:
    when it reads the process's end (`_ended_with_the_bridge`). Counted
    from this test's own `_gone()` poll instead, the supervisor's wake-up
    and the poll interval ate into the 0.2 s the `0.8` case leaves, and a
    loaded machine lost it (fleetless/fleetless#1393)."""
    dog = _up(watchdog)
    # Only the stop is judged here: on a loaded machine the start's self-test
    # can run late, which is said at ERROR and retried until `_up` sees it ok.
    logged.records.clear()
    pid = dog.pid
    grace_started = []  # when the supervisor's grace began, by the same clock
    judge = dog._ended_with_the_bridge

    def ended_with_the_bridge():
        grace_started.append(time.monotonic())
        return judge()

    dog._ended_with_the_bridge = ended_with_the_bridge
    if stop_after_s is None:
        dog.stopping()
    os.kill(pid, signal.SIGTERM)  # our own child, by its PID
    _until(lambda: _gone(pid), 5.0, "gone")
    if stop_after_s is not None:
        _until(lambda: grace_started, 5.0, "the supervisor saw the process end")
        time.sleep(max(0.0, grace_started[0] + stop_after_s - time.monotonic()))
        dog.stopping()
    _until(lambda: not dog._supervisor.is_alive(), 5.0, "the supervisor ended")
    dog.stop()
    assert logged.lines(logging.ERROR) == []
    assert _ENDED_WITH_THE_STOP in logged.lines(logging.INFO)
    assert dog.state == STATE_OK
    assert dog.pid == pid  # no replacement


def test_a_process_that_ended_before_stop_was_called_is_no_crash(watchdog, logged):
    """Without `stopping()`: the runtime's own `stop()` is what comes."""
    dog = _up(watchdog)
    pid = dog.pid
    os.kill(pid, signal.SIGTERM)  # our own child, by its PID
    _until(lambda: _gone(pid), 5.0, "gone")
    time.sleep(0.2)
    dog.stop()
    assert logged.lines(logging.ERROR) == []
    assert dog.pid == pid


def test_a_process_ended_by_a_sigterm_without_a_stop_is_still_a_crash(watchdog, logged):
    """A SIGTERM to the process alone, and no stop: after the grace it is
    `crashed`, and a new process takes over, as before."""
    dog = _up(watchdog)
    pid = dog.pid
    os.kill(pid, signal.SIGTERM)  # our own child, by its PID
    _until(lambda: dog.state == STATE_FAILED, GROUP_STOP_GRACE_S + 5.0, "failed")
    assert dog.snapshot()[1] == REASON_CRASHED
    _until(lambda: dog.state == STATE_OK, 30.0, "back")
    assert dog.pid != pid
    assert any("the failsafe process ended" in line for line in logged.lines(logging.ERROR))
    assert _ENDED_WITH_THE_STOP not in logged.lines()


def test_a_process_that_ended_while_starting_with_the_stop_did_start(watchdog, logged):
    """Ended before `ready` (or before its self-test or writers) with the
    stop: nothing was owed, and it is no `did not start`."""
    dog = watchdog()
    dog.start()
    _until(lambda: dog.pid is not None, 20.0, "spawned")
    pid = dog.pid
    os.kill(pid, signal.SIGTERM)  # our own child, by its PID
    dog.stopping()
    _until(lambda: _gone(pid), 25.0, "gone")
    _until(lambda: not dog._supervisor.is_alive(), 5.0, "the supervisor ended")
    dog.stop()
    assert logged.lines(logging.ERROR) == []
    assert dog.pid == pid


def test_a_process_killed_owing_a_failsafe_during_the_stop_is_still_replaced(watchdog, logged):
    """Ended without `terminating` while a failsafe was owed: it sent
    nothing, so the stop is no excuse. It is `crashed`, and the stop waits
    for the replacement that sends what it owed."""
    dog = _up(watchdog)
    dog.arm("drive", "/group_stop_unit/cmd_vel", "geometry_msgs/msg/Twist", {}, 60_000)
    _until(lambda: dog.subscription_count("drive") >= 0, 20.0, "the writer")
    assert dog.publish("drive", Twist())
    pid = dog.pid
    dog.stopping()
    os.kill(pid, signal.SIGKILL)  # our own child, by its PID
    _until(lambda: dog.state == STATE_FAILED, 5.0, "failed")
    dog.stop()
    assert dog.snapshot()[1] == REASON_CRASHED
    assert dog.pid != pid
    assert _ENDED_WITH_THE_STOP not in logged.lines()


_DRIVE_TOPIC = "/group_stop_unit/cmd_vel"


def _driven(dog):
    """`drive` armed, matched by a robot's subscriber in a process of its
    own, and commanded once: from here on its failsafe is owed until it
    goes out. Returns the witness; the caller stops it, or this does if a
    step on the way fails."""
    witness = _start_witness_process(_DRIVE_TOPIC)
    try:
        witness.wait_for(
            "ready", WITNESS_PROCESS_READY_TIMEOUT_S, "the witness process never became ready"
        )
        dog.arm("drive", _DRIVE_TOPIC, "geometry_msgs/msg/Twist", {}, 60_000)
        _until(lambda: dog.subscription_count("drive") >= 1, 20.0, "the witness matched")
        command = Twist()
        command.linear.x = 1.0
        assert dog.publish("drive", command)
        _until(lambda: [x for _, x in _rx(witness)] == [1.0], 10.0, "the command received")
    except BaseException:
        witness.stop()
        raise
    return witness


def test_a_replacement_stopped_before_it_read_its_arms_still_sends_the_owed_failsafe(
    watchdog, logged
):
    """A process crashes owing `drive`'s failsafe, and the group's SIGTERM
    reaches its replacement after `ready`, before it read its arms: it says
    `terminating` with nothing armed and fires nothing. That is a start that
    failed, not a stop, and the next replacement sends what was owed while
    the runtime's stop is still on its way (as behind a slow cloud close)."""
    dog = _up(watchdog)
    witness = _driven(dog)
    try:
        signalled = []
        original_await = dog._await

        def group_stop_after_ready(conn, kind, timeout_s):
            message = original_await(conn, kind, timeout_s)
            if kind == "ready" and not signalled:
                signalled.append(dog.pid)
                os.kill(dog.pid, signal.SIGTERM)  # our own child, by its PID
                dog.stopping()
            return message

        dog._await = group_stop_after_ready
        crashed = dog.pid
        os.kill(crashed, signal.SIGKILL)  # our own child, by its PID
        _until(lambda: 0.0 in [x for _, x in _rx(witness)], 20.0, "the owed failsafe received")
        dog.stop()
        assert [x for _, x in _rx(witness)][:2] == [1.0, 0.0]
        assert dog.pid not in (crashed, signalled[0])
        assert any(
            "a new failsafe process did not start" in line for line in logged.lines(logging.ERROR)
        )
        assert _ENDED_WITH_THE_STOP not in logged.lines()
    finally:
        witness.stop()


def test_a_group_stop_while_the_process_waits_for_its_readers_is_no_failure(watchdog, logged):
    """The group's SIGTERM while `drive` is driven, and its reader never
    acknowledges the parting failsafe (`never_acked`): the process says
    `terminating`, fires, and waits for the acknowledgement longer than the
    alive check's second, saying nothing meanwhile. That is its way out, not
    silence: no `not_alive`, and no new process while the bridge stops."""
    dog = _up(watchdog, options={"never_acked": True})
    witness = _driven(dog)
    try:
        pid = dog.pid
        os.kill(pid, signal.SIGTERM)  # our own child, by its PID
        dog.stopping()
        pids = {pid}
        until = time.monotonic() + 3.0  # the runtime's stop, behind a slow close
        while time.monotonic() < until:
            pids.add(dog.pid)
            time.sleep(0.01)
        dog.stop()
        assert 0.0 in [x for _, x in _rx(witness)]
        assert logged.lines(logging.ERROR) == []
        assert pids == {pid}
    finally:
        witness.stop()
