# SPDX-License-Identifier: Apache-2.0
"""The work queue's account of itself (fleetless/fleetless#1238): a job whose
waiter timed out gets one WARNING line that says why — H1 lost wake-up, H2
head-of-line, H3 slow job, H4 waiter — and the queue writes an INFO summary
an hour.

Each cause is made to happen for real, against a spinning runtime (the
`run(body)` harness of `test_ros_runtime.py`), with a short timeout:

- H1: the `_trigger_guard` seam loses one wake-up, and the `_drain_by_net`
  seam takes the safety net away, which would otherwise take the job
  within a second;
- H2: a job ahead of it holds the executor;
- H3: the job itself outlasts the timeout;
- H4: the waiter is made to give up on a job that has finished.

The safety net itself: a lost wake-up costs a job at most one 1 Hz tick,
and a stress run holds every job to that bound.

The log is read by a handler on the module logger: `caplog` does not see
this module's records in this test container (see `test_ros_runtime.py`).
"""

import asyncio  # noqa: I001
import concurrent.futures
import contextlib
import functools
import logging
import random
import re
import threading
import time
from unittest import mock

import pytest
import rclpy
from conftest import wait_until
from helpers import by_slug
from sensor_msgs.msg import BatteryState

from fleetless_bridge.ros_runtime import (
    _WAIT_TIMEOUT_ERRORS,
    WORK_SUMMARY_INTERVAL_S,
    _work_kind,
)
from fleetless_bridge.runtime_seams import home, inside, where
from test_ros_runtime import _dp, run

_LINE = re.compile(
    r"^work queue: job (?P<kind>\S+) waited (?P<waited>[0-9.]+) s: (?P<cause>H[1-4]) \((?P<reason>.*)\)$"  # noqa: E501
)


class _Records(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def messages(self, level):
        return [r.getMessage() for r in self.records if r.levelno == level]

    def stalls(self):
        return [
            _LINE.match(m)
            for m in self.messages(logging.WARNING)
            if m.startswith("work queue: job ")
        ]

    def summaries(self):
        return [m for m in self.messages(logging.INFO) if m.startswith("work queue, last ")]


@pytest.fixture
def records():
    handler = _Records()
    logger = logging.getLogger("fleetless_bridge.ros_runtime")
    level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)


@contextlib.contextmanager
def _lost_wake_ups(rt, net=False):
    """Every wake-up inside is lost (`_trigger_guard`), and with `net=False`
    the safety net is gone too (`_drain_by_net`): a queued job then waits
    for the next wake-up outside, or for its timeout."""
    inside(rt)._trigger_guard = lambda: None
    if not net:
        inside(rt)._drain_by_net = lambda: None
    try:
        yield
    finally:
        del inside(rt)._trigger_guard  # the class's own again
        if not net:
            del inside(rt)._drain_by_net


def _one_stall(records):
    stalls = records.stalls()
    assert len(stalls) == 1, records.messages(logging.WARNING)
    assert stalls[0] is not None, records.messages(logging.WARNING)
    return stalls[0]


def _keep_publishing(topic, hz):
    """Publishes a battery value on `topic` at `hz` from a thread of its
    own until the returned function is called: the executor then has a
    subscription callback to serve all the while."""
    stop = threading.Event()
    node = rclpy.create_node("test_work_queue_publisher_{}".format(id(stop)))
    publisher = node.create_publisher(BatteryState, topic, 10)

    def loop():
        msg = BatteryState()
        while not stop.is_set():
            msg.percentage = (msg.percentage + 1.0) % 100.0
            publisher.publish(msg)
            stop.wait(1.0 / hz)

    thread = threading.Thread(target=loop, name="test-work-queue-publisher", daemon=True)
    thread.start()

    def done():
        stop.set()
        thread.join(timeout=5.0)
        node.destroy_node()

    return done


# --- the four causes ---------------------------------------------------------


def test_a_lost_wake_up_is_h1_while_the_executor_serves_subscriptions(records):
    """The guard condition is never triggered for one job, so no drain runs
    for it, while a 20 Hz subscription keeps the executor busy. The line
    says H1, that no drain looked, and how old the newest subscription
    callback is: under 2 s, the evidence that the executor was not stuck.
    The lost job runs with the next wake-up."""
    ran = []

    async def body(rt):
        await rt.apply_config(by_slug([_dp("battery", topic="/work_queue_battery")]))
        done = _keep_publishing("/work_queue_battery", hz=20)
        try:
            await asyncio.get_running_loop().run_in_executor(
                None, wait_until, lambda: inside(rt)._last_subscription_at is not None
            )
            with _lost_wake_ups(rt):  # noqa: SIM117
                with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                    await inside(rt)._submit_async(lambda: ran.append("lost"), timeout=0.5)
            assert ran == []
            assert await inside(rt)._submit_async(lambda: "next") == "next"
            assert ran == ["lost"]
        finally:
            done()

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H1"
    assert line["kind"] == "test_a_lost_wake_up_is_h1_while_the_executor_serves_subscriptions.body"
    assert float(line["waited"]) >= 0.5
    assert line["reason"].startswith(
        "no drain since its enqueue, 1 jobs queued, 0 drain looks since its enqueue, "
        "newest subscription callback "
    )
    age = float(re.search(r"newest subscription callback ([0-9.]+) s ago", line["reason"]).group(1))
    assert age < 2.0


def test_a_lost_wake_up_without_subscriptions_says_so(records):
    async def body(rt):
        with _lost_wake_ups(rt):  # noqa: SIM117
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                await inside(rt)._submit_async(lambda: None, timeout=0.3)

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H1"
    assert line["reason"] == (
        "no drain since its enqueue, 1 jobs queued, 0 drain looks since its enqueue, "
        "no subscription callback yet"
    )


def test_a_job_behind_one_that_holds_the_executor_is_h2(records):
    release = threading.Event()

    def hold_the_executor():
        release.wait(5.0)

    async def body(rt):
        inside(rt)._enqueue(hold_the_executor)
        await asyncio.get_running_loop().run_in_executor(
            None, wait_until, lambda: inside(rt)._work_running is not None
        )
        try:
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                await inside(rt)._submit_async(lambda: None, timeout=0.5)
        finally:
            release.set()

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H2"
    assert re.fullmatch(
        r"behind test_a_job_behind_one_that_holds_the_executor_is_h2\.hold_the_executor "
        r"running for [0-9.]+ s, 1 jobs queued, [0-9]+ drain looks since its enqueue, "
        r"(newest subscription callback [0-9.]+ s ago|no subscription callback yet)",
        line["reason"],
    ), line["reason"]


def test_a_job_that_outlasts_its_timeout_is_h3(records):
    async def body(rt):
        with pytest.raises(_WAIT_TIMEOUT_ERRORS):
            await inside(rt)._submit_async(lambda: time.sleep(1.0), timeout=0.5)

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H3"
    assert re.fullmatch(
        r"taken after [0-9.]+ s, running for [0-9.]+ s"
        r", [0-9]+ jobs queued, [0-9]+ drain looks since its enqueue, "
        r"(newest subscription callback [0-9.]+ s ago|no subscription callback yet)",
        line["reason"],
    ), line["reason"]


def test_a_finished_job_whose_waiter_timed_out_is_h4(records):
    """The waiter is made to wait for the job and then give up on it: the
    job finished in time, and the waiter did not see it."""

    async def body(rt):
        loop = asyncio.get_running_loop()
        real = loop.run_in_executor

        def late_waiter(executor, result, timeout):
            def wait_then_give_up():
                result(5.0)
                raise concurrent.futures.TimeoutError()

            return real(executor, wait_then_give_up)

        with mock.patch.object(loop, "run_in_executor", late_waiter):  # noqa: SIM117
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                await inside(rt)._submit_async(lambda: "done", timeout=0.5)

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H4"
    assert re.fullmatch(
        r"done after [0-9.]+ s; the waiter did not see it"
        r", [0-9]+ jobs queued, [0-9]+ drain looks since its enqueue, "
        r"(newest subscription callback [0-9.]+ s ago|no subscription callback yet)",
        line["reason"],
    ), line["reason"]


def test_the_blocking_waiter_of_stop_reports_the_same_way(records):
    async def body(rt):
        with _lost_wake_ups(rt):  # noqa: SIM117
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                inside(rt)._submit(lambda: None, timeout=0.3)

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H1"
    assert line["kind"] == "test_the_blocking_waiter_of_stop_reports_the_same_way.body"


def test_a_job_that_raises_a_timeout_of_its_own_writes_no_line(records):
    """A job may itself raise a timeout (a socket's, a nested future's);
    the waiter re-raises it as it is, and that is no stall."""

    def own_timeout():
        raise TimeoutError("the job's own")

    def nested_timeout():
        concurrent.futures.Future().result(timeout=0.01)

    async def body(rt):
        with pytest.raises(TimeoutError, match="the job's own"):
            await inside(rt)._submit_async(own_timeout, timeout=2.0)
        with pytest.raises(_WAIT_TIMEOUT_ERRORS):
            await inside(rt)._submit_async(nested_timeout, timeout=2.0)
        with pytest.raises(TimeoutError, match="the job's own"):
            inside(rt)._submit(own_timeout, timeout=2.0)

    run(body)
    assert records.stalls() == []


def test_a_job_that_answers_in_time_writes_no_line(records):
    async def body(rt):
        for _ in range(20):
            assert await inside(rt)._submit_async(lambda: 1, timeout=2.0) == 1

    run(body)
    assert records.stalls() == []


# --- the safety net ----------------------------------------------------------

# The bound for a job whose wake-up was lost: one tick of the 1 Hz heartbeat
# timer, and 0.1 s for the timer's own lateness.
_NET_BOUND_S = 1.1


def test_without_the_net_a_lost_wake_up_waits_for_the_next_one(records):
    """The loss the net is for, reproduced with the net taken away: the job
    is still queued after two and a half heartbeat ticks and runs only with
    the next wake-up. Without the net, that or its own timeout is all it
    gets."""

    async def body(rt):
        with _lost_wake_ups(rt):
            job = inside(rt)._enqueue_job(lambda: "lost")
            await asyncio.sleep(2.5)
            assert job.taken_at is None
        assert await inside(rt)._submit_async(lambda: "next") == "next"
        assert job.future.result(timeout=0) == "lost"
        return job

    job = run(body)
    assert not job.by_net
    assert job.taken_at - job.enqueued_at >= 2.5
    assert records.stalls() == []


def test_the_net_takes_a_job_whose_wake_up_was_lost_within_one_tick(records):
    """The job runs although nothing woke the executor for it, within
    1.1 s of its enqueue, and the summary counts what the net took. Three
    times over: the first job falls at a random point of the tick, the next
    two right after one, so they wait almost a whole period, the worst
    case for the bound."""

    async def body(rt):
        assert inside(rt)._job_heartbeat_timer.timer_period_ns == 1_000_000_000
        loop = asyncio.get_running_loop()
        jobs = []
        for n in range(3):
            with _lost_wake_ups(rt, net=True):
                job = inside(rt)._enqueue_job(lambda n=n: n)
            assert await loop.run_in_executor(None, job.future.result, 5.0) == n
            jobs.append(job)
        await inside(rt)._submit_async(inside(rt)._log_work_summary)
        return jobs

    jobs = run(body)
    for job in jobs:
        assert job.by_net
        assert job.taken_at - job.enqueued_at <= _NET_BOUND_S, job.taken_at - job.enqueued_at
    assert records.stalls() == []
    (summary,) = records.summaries()
    assert re.search(r", \d+ jobs taken \(3 by the safety net\), ", summary), summary


def test_a_job_the_net_took_says_so_when_it_times_out(records):
    async def body(rt):
        with _lost_wake_ups(rt, net=True):  # noqa: SIM117
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                await inside(rt)._submit_async(lambda: time.sleep(2.5), timeout=2.0)

    run(body)
    line = _one_stall(records)
    assert line["cause"] == "H3"
    assert re.fullmatch(
        r"taken after [0-9.]+ s, running for [0-9.]+ s, taken by the safety net"
        r", 0 jobs queued, [0-9]+ drain looks since its enqueue, "
        r"(newest subscription callback [0-9.]+ s ago|no subscription callback yet)",
        line["reason"],
    ), line["reason"]


def test_under_load_every_job_is_taken_within_one_tick_of_its_turn(records):
    """The stress run: for 60 s four threads enqueue while the executor
    serves a 50 Hz subscription. For the last 1.5 s of every 10 s every
    wake-up is lost, longer than a tick, so only the net can take the jobs
    enqueued then; without it they wait past the bound. Every job is taken
    within the bound of its turn: its enqueue, or the end of the job ahead
    of it, whichever is later. The jobs ahead are what the bound adds to
    its second."""
    jobs = []
    lock = threading.Lock()

    async def body(rt):
        await rt.apply_config(by_slug([_dp("battery", topic="/work_queue_stress")]))
        done = _keep_publishing("/work_queue_stress", hz=50)
        stop = threading.Event()
        trigger = inside(rt)._trigger_guard
        started = time.monotonic()
        lifted = threading.Event()

        def lossy_trigger():
            if lifted.is_set() or (time.monotonic() - started) % 10.0 < 8.5:
                trigger()

        def enqueue_until_stopped(seed):
            pace = random.Random(seed)
            mine = []
            while not stop.is_set():
                mine.append(inside(rt)._enqueue_job(lambda: None))
                stop.wait(pace.uniform(0.0, 0.2))
            with lock:
                jobs.extend(mine)

        inside(rt)._trigger_guard = lossy_trigger
        try:
            loop = asyncio.get_running_loop()
            threads = asyncio.gather(
                *(loop.run_in_executor(None, enqueue_until_stopped, n) for n in range(4))
            )
            await asyncio.sleep(60.0)
            stop.set()
            await threads
            # The loss ends, and one wake-up takes whatever the last window
            # left: without the net, late, so the bound below says so.
            lifted.set()
            await inside(rt)._submit_async(lambda: None)
            await loop.run_in_executor(
                None, lambda: [job.future.result(timeout=5.0) for job in list(jobs)]
            )
            assert time.monotonic() - inside(rt)._last_subscription_at < 2.0
        finally:
            stop.set()
            del inside(rt)._trigger_guard
            done()

    run(body)
    assert len(jobs) > 1000
    jobs.sort(key=lambda job: job.taken_at)
    ahead_done = 0.0
    late = []
    for job in jobs:
        turn = max(job.enqueued_at, ahead_done)
        if job.taken_at - turn > _NET_BOUND_S:
            late.append(job.taken_at - turn)
        ahead_done = job.done_at
    assert late == [], "{} of {} jobs late, worst {:.3f} s".format(len(late), len(jobs), max(late))
    assert any(job.by_net for job in jobs)
    assert records.stalls() == []


# --- what a job is called ------------------------------------------------------


def _named(qualname):
    def fn():
        return None

    fn.__qualname__ = qualname
    return fn


def test_the_kind_is_the_method_a_job_was_written_in_never_its_arguments():
    assert _work_kind(_named("RosRuntime.next_snapshot.<locals>.<lambda>")) == "next_snapshot"
    assert _work_kind(_named("RosRuntime._rebuild_caps")) == "_rebuild_caps"
    assert _work_kind(_named("RosRuntime.stop.<locals>.teardown")) == "stop.teardown"
    assert _work_kind(_named("<lambda>")) == "<lambda>"
    assert _work_kind(home("_destroy_all_cameras")._destroy_all_cameras) == "_destroy_all_cameras"
    assert _work_kind(functools.partial(print, "frt_secret")) == "partial"
    secret = "job-with-a-secret"
    assert secret not in _work_kind(lambda: print(secret))  # noqa: T201


#: The methods that hand the queue a job as themselves, a bound method.
_QUEUED_AS_THEMSELVES = (
    "_check_urdf_availability",
    "_destroy_all_actions",
    "_destroy_all_cameras",
    "_destroy_all_publishers",
    "_destroy_all_services",
    "_destroy_all_subscriptions",
    "_rebuild_caps",
    "_report_current_camera_health",
)

#: The methods that hand the queue a lambda written in them.
_QUEUED_AS_LAMBDAS = (
    "_create_camera",
    "_on_job_delivered",
    "apply_actions",
    "apply_cameras",
    "apply_config",
    "apply_publishers",
    "apply_services",
    "cancel_job",
    "convert_newest_raw_frame",
    "graph_snapshot",
    "invoke",
    "job_query",
    "next_snapshot",
    "publish",
    "resolve_types",
)


@pytest.mark.parametrize("name", _QUEUED_AS_THEMSELVES)
def test_a_method_queued_as_itself_is_named_by_its_own_name(name):
    """A stall line names the job the same, whichever class of the runtime
    the method is written in."""
    assert _work_kind(getattr(home(name), name)) == name


@pytest.mark.parametrize("name", _QUEUED_AS_LAMBDAS)
def test_a_lambda_is_named_by_the_method_it_was_written_in(name):
    method = getattr(home(name), name)
    assert _work_kind(_named(method.__qualname__ + ".<locals>.<lambda>")) == name


def test_stop_tears_down_the_publishers_first_each_kind_as_a_job_of_its_own():
    """The publishers' parting failsafes go out before anything else is torn
    down, each kind in a job of its own. That a kind that fails to go takes
    no other kind with it is the next test's."""
    torn_down = []

    async def body(rt):
        seam = inside(rt)
        submit = seam._submit

        def recording(fn, timeout):
            torn_down.append(fn.__name__)
            return submit(fn, timeout=timeout)

        seam._submit = recording

    run(body)
    assert torn_down == [
        "_destroy_all_publishers",
        "_destroy_all_subscriptions",
        "_destroy_all_actions",
        "_destroy_all_services",
        "_destroy_all_cameras",
    ]


_TEARDOWNS = (
    "_destroy_all_publishers",
    "_destroy_all_subscriptions",
    "_destroy_all_actions",
    "_destroy_all_services",
    "_destroy_all_cameras",
)


@pytest.mark.parametrize("failing", _TEARDOWNS)
def test_a_kind_that_fails_to_go_on_stop_takes_no_other_kind_with_it(records, failing):
    """One kind's teardown raises on the executor thread; `stop()` logs it
    and every other kind is still torn down, the failsafe stopped and ROS
    shut down. One `try` around all five would leave the kinds after the
    failing one standing, a camera thread inside `rclpy.shutdown()` among
    them.

    **What makes this fail**: move `stop()`'s `try` from around each
    teardown to around the whole loop."""
    ran = []
    failsafe_stopped = []

    async def body(rt):
        seam = inside(rt)
        submit = seam._submit

        def failing_on_the_executor(name):
            def teardown():
                raise RuntimeError("{} would not go".format(name))

            return teardown

        def one_failing(fn, timeout):
            name = fn.__name__
            if name == failing:
                return submit(failing_on_the_executor(name), timeout=timeout)
            result = submit(fn, timeout=timeout)
            ran.append(name)
            return result

        seam._submit = one_failing
        failsafe = seam._failsafe
        stop = failsafe.stop

        def recording_stop():
            failsafe_stopped.append(True)
            return stop()

        failsafe.stop = recording_stop

    run(body)
    assert ran == [name for name in _TEARDOWNS if name != failing]
    assert failsafe_stopped == [True]
    assert [m for m in records.messages(logging.ERROR) if m.startswith("Error during ")] == [
        "Error during {} on shutdown".format(failing)
    ]
    assert not rclpy.ok()


# --- the hourly summary --------------------------------------------------------


def test_the_summary_names_the_periods_counters_and_starts_again(records):
    async def body(rt):
        assert inside(rt)._work_summary_timer.timer_period_ns == int(WORK_SUMMARY_INTERVAL_S * 1e9)
        for _ in range(5):
            await inside(rt)._submit_async(lambda: None)
        with _lost_wake_ups(rt):  # noqa: SIM117
            with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                await inside(rt)._submit_async(lambda: None, timeout=0.3)
        await inside(rt)._submit_async(inside(rt)._log_work_summary)
        await inside(rt)._submit_async(inside(rt)._log_work_summary)

    run(body)
    first, second = records.summaries()
    match = re.fullmatch(
        r"work queue, last \d+ min: (\d+) triggers, (\d+) drains \((\d+) empty\), "
        r"(\d+) jobs taken \(0 by the safety net\), longest wait to be taken ([0-9.]+) s, stalls H1 1, H2 0, H3 0, H4 0",  # noqa: E501
        first,
    )
    assert match, first
    triggers, drains, empty, taken, longest = match.groups()  # noqa: RUF059
    assert int(triggers) >= 7 and int(taken) >= 7 and int(drains) >= 1
    assert float(longest) >= 0.3  # the lost job waited for the next wake-up
    assert re.fullmatch(
        r"work queue, last 0 min: 1 triggers, 1 drains \(0 empty\), "
        r"1 jobs taken \(0 by the safety net\), longest wait to be taken [0-9.]+ s, stalls H1 0, H2 0, H3 0, H4 0",  # noqa: E501
        second,
    ), second


def test_a_failure_to_record_reaches_no_caller_and_is_logged_once(records, monkeypatch):
    def broken(fn):
        raise RuntimeError("the bookkeeping broke")

    async def body(rt):
        monkeypatch.setattr(where("_work_kind"), broken)
        with _lost_wake_ups(rt):
            for _ in range(2):
                with pytest.raises(_WAIT_TIMEOUT_ERRORS):
                    await inside(rt)._submit_async(lambda: None, timeout=0.2)
        assert await inside(rt)._submit_async(lambda: "still works") == "still works"
        await inside(rt)._submit_async(inside(rt)._log_work_summary)

    run(body)
    assert records.stalls() == []
    errors = [m for m in records.messages(logging.ERROR) if m.startswith("work queue:")]
    assert errors == [
        "work queue: a stall could not be recorded; it is counted in the hourly summary "
        "from now on, not logged again"
    ]
    (summary,) = records.summaries()
    assert summary.endswith("stalls H1 0, H2 0, H3 0, H4 0, 2 recording failures"), summary


# --- the fast path -------------------------------------------------------------


def test_every_job_from_many_threads_is_taken_and_finished(records):
    jobs = []
    lock = threading.Lock()

    async def body(rt):
        def enqueue_many(start):
            mine = [inside(rt)._enqueue_job(lambda i=i: i) for i in range(start, start + 500)]
            with lock:
                jobs.extend(mine)

        loop = asyncio.get_running_loop()
        await asyncio.gather(*(loop.run_in_executor(None, enqueue_many, n * 500) for n in range(4)))
        results = await loop.run_in_executor(
            None, lambda: sorted(job.future.result(timeout=10.0) for job in jobs)
        )
        assert results == list(range(2000))

    run(body)
    assert len(jobs) == 2000
    for job in jobs:
        assert job.enqueued_at <= job.taken_at <= job.done_at
    assert records.stalls() == []
