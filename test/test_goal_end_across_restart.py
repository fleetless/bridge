# SPDX-License-Identifier: Apache-2.0
"""A restarted bridge reports how a goal ended (fleetless#1487).

The bridge stores a goal's terminal status beside the time it saw the end
(`goal_state.py`). After a restart, the action server's answer still wins;
only when the server no longer knows the goal, or the request fails, does
the stored status stand in for it, with a `null` result and
`result_omitted: {reason: 'not_kept'}`. Without one, `lost`/
`job_unknown_to_bridge` as before."""

import asyncio  # noqa: I001
import json
import logging
import pathlib
import tempfile
import threading
import time
from types import SimpleNamespace

import pytest
import rclpy
from action_msgs.msg import GoalStatus
from conftest import wait_until
from example_interfaces.action import Fibonacci
from helpers import by_slug, drain_until, drain_until_terminal
from rclpy.action import ActionServer, GoalResponse
from rclpy.executors import MultiThreadedExecutor

from fleetless_bridge import ros_runtime
from fleetless_bridge.client import _JobSource
from fleetless_bridge.goal_state import load_terminal_statuses, mapping_path, save_mapping
from fleetless_bridge.jobs import JobUpdate
from fleetless_bridge.protocol import JobStatusEntry, fit_job_status, fit_job_update
from fleetless_bridge.ros_runtime import RosRuntime
from fleetless_bridge.runtime_goals import GoalTracker
from fleetless_bridge.runtime_seams import inside
from schemas import validate_frame
from test_ros_runtime import (
    RESTART_SETTLE_TIMEOUT_S,
    _action_cfg,
    _check_both_at,
    _FakeResultService,
    _on_executor,
    _start_fibonacci_server,
    _status_array,
)

GOAL_ID = "11111111-1111-4111-8111-111111111111"
NOT_KEPT = {"reason": "not_kept"}
# A real id: the frames are checked against the contract, which wants a UUID.
JOB = "00000000-0000-4000-8000-0000000014e7"


def _failed_request(_index=0):
    def result():
        raise RuntimeError("the request timed out")

    return SimpleNamespace(result=result)


def _unknown_answer():
    return SimpleNamespace(
        result=lambda: SimpleNamespace(status=GoalStatus.STATUS_UNKNOWN, result=Fibonacci.Result())
    )


def _settle_after_restart(stored, answer, ros_name):
    """A persisted goal, with `stored` as its stored end (or none), re-attached
    by a fresh runtime whose result request `answer` settles. Returns the
    update, the persisted statuses before the answer, and the cloud's
    `job_query` answer while the update is still undelivered."""
    cfg = _action_cfg("count", ros_name=ros_name)

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        observed = {JOB: time.time()} if stored is not None else {}
        statuses = {JOB: stored} if stored is not None else {}
        save_mapping(mapping_path(state_dir), {JOB: ("count", GOAL_ID)}, observed, statuses)
        rt = RosRuntime(node_name="test_goal_end_{}".format(id(object())), goal_state_dir=state_dir)
        try:
            rt.start(asyncio.get_event_loop())
            rt.set_connected(True)
            await rt.apply_actions(by_slug([cfg]))
            tracker = inside(rt)._actions["count"].tracker

            def match_and_ask():
                service = _FakeResultService(tracker)
                inside(rt)._check_reconciled_goals()
                return service

            service = _on_executor(rt, match_and_ask)
            persisted = load_terminal_statuses(mapping_path(state_dir))
            _on_executor(rt, lambda: answer(service))
            update = await asyncio.wait_for(rt.jobs.updates.get(), timeout=2.0)
            entries, _unknown = await rt.job_query([JOB])
            return update, persisted, entries
        finally:
            rt.stop()

    return asyncio.run(body())


def _answer_unknown(service):
    service.requests[0][1](_unknown_answer())


def _answer_failed(service):
    service.requests[0][1](_failed_request())


@pytest.mark.parametrize("answer", [_answer_unknown, _answer_failed], ids=["unknown", "failed"])
@pytest.mark.parametrize(
    "stored, state, error_code",
    [
        ("succeeded", "succeeded", None),
        ("cancelled", "cancelled", None),
        ("aborted", "failed", "action_failed"),
    ],
)
def test_a_stored_end_is_reported_when_the_server_cannot_answer(stored, state, error_code, answer):
    update, persisted, entries = _settle_after_restart(
        stored, answer, "/count_stored_{}_{}".format(stored, answer.__name__)
    )
    assert persisted == {JOB: stored}
    assert update.job_id == JOB
    assert update.state == state
    assert (update.error[0] if update.error else None) == error_code
    assert update.result is None
    assert update.result_omitted == NOT_KEPT
    # On the wire: the job_update frame the client sends, and the job_status
    # entry for a cloud that asks before that frame is delivered.
    frame = json.loads(_JobSource(_holding(update)).try_next())
    assert (frame["state"], frame["result"], frame["result_omitted"]) == (state, None, NOT_KEPT)
    validate_frame("bridge-job-update", frame)
    assert [(e.job_id, e.state, e.result_omitted) for e in entries] == [(JOB, state, NOT_KEPT)]


@pytest.mark.parametrize(
    "stored, state, error_code",
    [
        ("succeeded", "succeeded", None),
        ("cancelled", "cancelled", None),
        ("aborted", "failed", "action_failed"),
        (None, "lost", "job_lost"),
    ],
)
def test_a_stored_end_is_reported_when_the_server_never_answers(stored, state, error_code):
    """The action server is not back within the deadline after a restart
    (nav2 slow to start, or gone): the end this bridge stored, not
    `lost`/`job_lost`, which would replace an end the cloud may already hold
    (fleetless/fleetless#1487, review r-1487-d2). Without a stored end,
    `lost`/`job_lost` as before."""
    cfg = _action_cfg("count", ros_name="/count_never_back_{}".format(stored))

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        statuses = {JOB: stored} if stored is not None else {}
        observed = {JOB: time.time()}
        save_mapping(mapping_path(state_dir), {JOB: ("count", GOAL_ID)}, observed, statuses)
        name = "test_never_back_{}".format(id(object()))
        rt = RosRuntime(node_name=name, goal_state_dir=state_dir)
        try:
            rt.start(asyncio.get_event_loop())
            rt.set_connected(True)
            await rt.apply_actions(by_slug([cfg]))
            deadline = inside(rt)._reconciling[JOB].deadline
            _check_both_at(rt, deadline)
            return await asyncio.wait_for(rt.jobs.updates.get(), timeout=2.0)
        finally:
            rt.stop()

    update = asyncio.run(body())
    assert (update.job_id, update.state) == (JOB, state)
    assert (update.error[0] if update.error else None) == error_code
    assert update.result is None
    assert update.result_omitted == (NOT_KEPT if stored is not None else None)
    if stored is None:
        assert update.error[1] == (
            "the goal ended, but its action server's result service did not answer "
            "within 33s of the bridge restarting"
        )


def _holding(update):
    """A stand-in for the runtime whose job queue holds just `update`."""
    queue = [update]
    return SimpleNamespace(
        jobs=SimpleNamespace(
            updates=SimpleNamespace(try_get=lambda: queue.pop() if queue else None)
        )
    )


@pytest.mark.parametrize("answer", [_answer_unknown, _answer_failed], ids=["unknown", "failed"])
def test_without_a_stored_end_the_job_is_lost_as_before(answer):
    update, _persisted, _entries = _settle_after_restart(
        None, answer, "/count_nothing_stored_{}".format(answer.__name__)
    )
    assert (update.state, update.error[0]) == ("lost", "job_unknown_to_bridge")
    assert update.result_omitted is None


def test_the_server_wins_over_the_stored_end():
    update, _persisted, _entries = _settle_after_restart(
        "aborted",
        lambda service: service.answer(0, GoalStatus.STATUS_SUCCEEDED),
        "/count_server_wins",
    )
    assert update.state == "succeeded"
    assert update.result == {"sequence": []}
    assert update.result_omitted is None


@pytest.mark.parametrize(
    "answer, line",
    [
        (_answer_unknown, "the action server no longer knows this goal"),
        (_answer_failed, "the result request failed: the request timed out"),
    ],
    ids=["unknown", "failed"],
)
def test_each_case_has_its_own_log_line(answer, line):
    """A handler on the module logger: `caplog` does not see it here (see
    `test_ros_runtime.reattached_lines`)."""
    records = []
    handler = logging.Handler(level=logging.WARNING)
    handler.emit = records.append
    logger = logging.getLogger("fleetless_bridge.ros_runtime")
    logger.addHandler(handler)
    try:
        _settle_after_restart(None, answer, "/count_log_{}".format(answer.__name__))
    finally:
        logger.removeHandler(handler)
    lines = [r.getMessage() for r in records if JOB in r.getMessage()]
    other = (
        "the result request failed"
        if line.startswith("the action server")
        else "no longer knows this goal"
    )
    assert [m for m in lines if line in m]
    assert not [m for m in lines if other in m]


def test_the_tracker_stores_the_status_it_saw():
    """The first terminal status of an own goal is stored with its time,
    as its word."""
    cfg = _action_cfg("count", ros_name="/count_stores_the_status")

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        save_mapping(mapping_path(state_dir), {"job-1": ("count", GOAL_ID)})
        rt = RosRuntime(node_name="test_goal_end_stores", goal_state_dir=state_dir)
        try:
            rt.start(asyncio.get_event_loop())
            await rt.apply_actions(by_slug([cfg]))
            tracker = inside(rt)._actions["count"].tracker
            _on_executor(
                rt, lambda: tracker._on_status(_status_array((GOAL_ID, GoalStatus.STATUS_ABORTED)))
            )
            # A later, different status changes nothing: the first one counts.
            _on_executor(
                rt,
                lambda: tracker._on_status(_status_array((GOAL_ID, GoalStatus.STATUS_SUCCEEDED))),
            )
            return json.loads(mapping_path(state_dir).read_text(encoding="utf-8"))
        finally:
            rt.stop()

    raw = asyncio.run(body())
    assert raw["job-1"][:2] == ["count", GOAL_ID]
    assert raw["job-1"][3] == "aborted"


def test_not_kept_reaches_the_frames_as_the_contract_shapes_it():
    payload, shrink = fit_job_update(
        "00000000-0000-4000-8000-000000000001",
        "count",
        "failed",
        timestamp_ms=1_795_000_000_000,
        goal_id=GOAL_ID,
        error=("action_failed", "the action was aborted"),
        result_omitted=NOT_KEPT,
    )
    frame = json.loads(payload)
    assert frame["result"] is None
    assert frame["result_omitted"] == NOT_KEPT
    assert not shrink.shrunk
    validate_frame("bridge-job-update", frame)
    status, _shrinks = fit_job_status(
        "q1",
        [
            JobStatusEntry(
                job_id="00000000-0000-4000-8000-000000000001",
                state="succeeded",
                result_omitted=NOT_KEPT,
            )
        ],
        [],
    )
    status_frame = json.loads(status)
    assert status_frame["jobs"][0]["result_omitted"] == NOT_KEPT
    validate_frame("bridge-job-status", status_frame)


def _start_aborting_server(action_name, step_delay=0.3):
    """A Fibonacci server that aborts each goal after `step_delay`, on its own
    context so it outlives a `RosRuntime.stop()`. Returns `stop()`."""
    context = rclpy.Context()
    rclpy.init(context=context, args=[])
    node = rclpy.create_node("test_aborting_server_{}".format(id(object())), context=context)
    executor = MultiThreadedExecutor(context=context)
    executor.add_node(node)

    def execute(goal_handle):
        time.sleep(step_delay)
        goal_handle.abort()
        return Fibonacci.Result()

    server = ActionServer(
        node, Fibonacci, action_name, execute, goal_callback=lambda _r: GoalResponse.ACCEPT
    )
    thread = threading.Thread(target=executor.spin, daemon=True)
    thread.start()
    stopped = []

    def stop():
        if stopped:
            return
        stopped.append(True)
        server.destroy()
        executor.shutdown(timeout_sec=5.0)
        node.destroy_node()
        rclpy.shutdown(context=context)
        thread.join(timeout=5.0)

    return stop


def _hold_terminal_status_snapshots(monkeypatch):
    """Makes the bridge receive a goal's result before its terminal status,
    as with an rclcpp_action server (nav2): `on_terminal_state` there sends
    the result, then publishes the status. rclpy publishes the status first,
    so the tracker holds back every snapshot naming an ended goal until
    `release()`, which hands them over in order. Patched on the class, since
    the status subscription binds the method when the tracker is made."""
    original = GoalTracker._on_status
    held = []
    released = []

    def on_status(tracker, msg):
        if not released and any(e.status in _ENDED for e in msg.status_list):
            held.append((tracker, msg))
            return
        original(tracker, msg)

    def release():
        released.append(True)
        for tracker, msg in held:
            original(tracker, msg)

    monkeypatch.setattr(GoalTracker, "_on_status", on_status)
    return release


_ENDED = (GoalStatus.STATUS_SUCCEEDED, GoalStatus.STATUS_ABORTED, GoalStatus.STATUS_CANCELED)


async def _learn_the_abort(rt, state_dir, release, send_into_a_dead_link=False):
    """Drains `rt` until the job fails, then checks the end is stored. With
    the snapshots held back (`release`), it is stored before any terminal
    status reached the tracker, from the result alone; the late snapshots
    then change nothing."""
    run = await drain_until_terminal(rt, timeout=15.0)
    assert (run[-1].state, run[-1].error[0]) == ("failed", "action_failed")
    if release is not None:
        assert load_terminal_statuses(mapping_path(state_dir)) == {"job-1": "aborted"}
        _on_executor(rt, release)
    wait_until(lambda: load_terminal_statuses(mapping_path(state_dir)) == {"job-1": "aborted"})
    if send_into_a_dead_link:
        _send_into_a_dead_link(rt, run[-1])
        await asyncio.sleep(0.3)
        assert load_terminal_statuses(mapping_path(state_dir)) == {"job-1": "aborted"}
    return run


def _send_into_a_dead_link(rt, end):
    """What client.py does when `ws.send()` accepts the end into a link that
    died silently: the job is retired and the end held, never proved."""
    rt.jobs.mark_delivered(end)
    rt.jobs.hold_sent_end(end, now=time.monotonic())


@pytest.mark.parametrize(
    "order",
    [
        "status_before_result",
        "result_before_status",
        "reattached_result_before_status",
        "sent_into_a_dead_link",
    ],
)
def test_an_abort_unreported_before_a_restart_is_reported_after_it(request, monkeypatch, order):
    """The robot aborts the goal while the cloud is unreachable; the bridge
    restarts before the end is delivered, and the action server it finds no
    longer knows the goal. The job ends `failed`/`action_failed`, with
    `result_omitted: not_kept`, not `lost` (fleetless#1485, #1487).

    Both orders in which the bridge can learn the end: the status first
    (rclpy servers) and the result first (rclcpp_action servers, nav2). With
    the result first, the report forgets the goal before its status
    arrives, so the end must be stored from the result: without that, this
    case ends `lost` every time. The result reaches the bridge on two paths,
    for a goal it sent (`_on_action_result`) and for one it re-attached
    after an earlier restart (`_settle_reconciled_goal`); the third case is
    the second path. The fourth: the end was sent, but into a link that had
    died silently, and the bridge restarted before a frame proved it
    (fleetless/fleetless#1487). Keep all four."""
    release = (
        _hold_terminal_status_snapshots(monkeypatch) if "result_before_status" in order else None
    )
    reattached = order.startswith("reattached")

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        # Re-attached: the goal outlives the first runtime.
        stop_server = _start_aborting_server("/count", step_delay=3.0 if reattached else 0.3)
        request.addfinalizer(stop_server)
        rt1 = RosRuntime(
            node_name="test_unreported_abort_before_{}_{}".format(order, id(object())),
            goal_state_dir=state_dir,
        )
        try:
            rt1.start(asyncio.get_event_loop())
            rt1.set_connected(False)
            await rt1.apply_actions(by_slug([_action_cfg("count")]))
            wait_until(lambda: inside(rt1)._actions["count"].client.server_is_ready())
            await rt1.invoke("job-1", "count", {"order": 3}, patience_ms=15000)
            if reattached:
                await drain_until(rt1, lambda u: u[-1].state == "running", timeout=10.0)
            else:
                await _learn_the_abort(rt1, state_dir, release, order == "sent_into_a_dead_link")
        finally:
            rt1.stop()  # never delivered: the cloud was unreachable
        if reattached:
            rt_mid = RosRuntime(
                node_name="test_unreported_abort_reattached_{}".format(id(object())),
                goal_state_dir=state_dir,
            )
            try:
                rt_mid.start(asyncio.get_event_loop())
                rt_mid.set_connected(False)
                await rt_mid.apply_actions(by_slug([_action_cfg("count")]))
                await _learn_the_abort(rt_mid, state_dir, release)
            finally:
                rt_mid.stop()  # restarted again before the end was delivered
        stop_server()

        # A fresh server on the same name: it never heard of the goal.
        stop_new_server = _start_fibonacci_server(steps=2, step_delay=0.02, own_context=True)
        request.addfinalizer(stop_new_server)
        rt2 = RosRuntime(
            node_name="test_unreported_abort_after_{}".format(id(object())),
            goal_state_dir=state_dir,
        )
        try:
            rt2.start(asyncio.get_event_loop())
            rt2.set_connected(True)
            await rt2.apply_actions(by_slug([_action_cfg("count")]))
            updates = await drain_until_terminal(rt2, timeout=RESTART_SETTLE_TIMEOUT_S)
        finally:
            rt2.stop()
            stop_new_server()
        return updates

    updates = asyncio.run(body())
    last = updates[-1]
    assert last.job_id == "job-1"
    assert (last.state, last.error[0]) == ("failed", "action_failed")
    assert last.result is None
    assert last.result_omitted == NOT_KEPT


def test_a_job_query_about_a_sent_unproved_end_is_answered_from_it(request):
    """The cloud asks about a job whose end went into a link that died
    silently: the bridge has retired the job, but answers from the held end
    instead of calling the job unknown, which the cloud settles `lost`
    (fleetless/fleetless#1487)."""

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        stop_server = _start_aborting_server("/count", step_delay=0.3)
        request.addfinalizer(stop_server)
        rt = RosRuntime(
            node_name="test_query_sent_end_{}".format(id(object())),
            goal_state_dir=state_dir,
        )
        try:
            rt.start(asyncio.get_event_loop())
            rt.set_connected(False)
            await rt.apply_actions(by_slug([_action_cfg("count")]))
            wait_until(lambda: inside(rt)._actions["count"].client.server_is_ready())
            await rt.invoke("job-1", "count", {"order": 3}, patience_ms=15000)
            await _learn_the_abort(rt, state_dir, None, send_into_a_dead_link=True)
            return await rt.job_query(["job-1", "job-never"])
        finally:
            rt.stop()
            stop_server()

    entries, unknown = asyncio.run(body())
    assert unknown == ["job-never"]
    assert [(e.job_id, e.state, e.error[0]) for e in entries] == [
        ("job-1", "failed", "action_failed")
    ]


@pytest.mark.parametrize(
    "stored, state, error_code",
    [
        ("succeeded", "succeeded", None),
        ("aborted", "failed", "action_failed"),
        (None, "lost", "job_lost"),
    ],
)
def test_a_stored_end_is_reported_when_the_server_matches_but_never_answers(
    stored, state, error_code
):
    """The result service matched after a restart and was asked, but the
    hung server never answers within `TERMINAL_RESULT_WAIT_S`: the end this
    bridge stored, as at the deadline, not `lost`/`job_lost` (review
    r-1487-d2-r1). Without a stored end, `lost`/`job_lost` as before."""
    cfg = _action_cfg("count", ros_name="/count_matched_silent_{}".format(stored))

    async def body():
        state_dir = pathlib.Path(tempfile.mkdtemp())
        statuses = {JOB: stored} if stored is not None else {}
        observed = {JOB: time.time()}
        save_mapping(mapping_path(state_dir), {JOB: ("count", GOAL_ID)}, observed, statuses)
        name = "test_matched_silent_{}".format(id(object()))
        rt = RosRuntime(node_name=name, goal_state_dir=state_dir)
        try:
            rt.start(asyncio.get_event_loop())
            rt.set_connected(True)
            await rt.apply_actions(by_slug([cfg]))
            tracker = inside(rt)._actions["count"].tracker
            asked_at = inside(rt)._reconciling[JOB].attached_at + 1.0

            def match_and_ask():
                service = _FakeResultService(tracker)
                inside(rt)._check_reconciled_goals(asked_at)
                return service

            service = _on_executor(rt, match_and_ask)
            assert len(service.requests) == 1
            _check_both_at(rt, asked_at + ros_runtime.TERMINAL_RESULT_WAIT_S)
            return await asyncio.wait_for(rt.jobs.updates.get(), timeout=2.0)
        finally:
            rt.stop()

    update = asyncio.run(body())
    assert (update.job_id, update.state) == (JOB, state)
    assert (update.error[0] if update.error else None) == error_code
    assert update.result is None
    assert update.result_omitted == (NOT_KEPT if stored is not None else None)


_HELD_WITH_RESULT = dict(
    state="failed",
    feedback={"partial_sequence": [0, 1]},
    progress=0.5,
    result={"sequence": [0, 1]},
    error=("action_failed", "the action was aborted"),
)
_HELD_NOT_KEPT = dict(
    state="succeeded",
    feedback={"partial_sequence": [0, 1, 1]},
    progress=1.0,
    result_omitted=NOT_KEPT,
)


@pytest.mark.parametrize("low_bandwidth", [False, True], ids=["normal", "low_bandwidth"])
@pytest.mark.parametrize("held", [_HELD_WITH_RESULT, _HELD_NOT_KEPT], ids=["result", "not_kept"])
def test_a_job_query_answer_from_a_held_end_carries_all_of_it(held, low_bandwidth):
    """Everything the held end says goes into the answer: state, result,
    `result_omitted`, `progress` and `error`; `feedback` too, except in
    low-bandwidth mode, as for any other terminal job (review r-1487-d2)."""
    end = JobUpdate(job_id=JOB, slug="count", timestamp_ms=1, **held)

    async def body():
        rt = RosRuntime(node_name="test_query_held_{}".format(id(object())))
        try:
            rt.start(asyncio.get_event_loop())
            inside(rt)._lb_active = low_bandwidth
            rt.jobs.start(JOB, "count", "action")
            _send_into_a_dead_link(rt, end)
            return await rt.job_query([JOB])
        finally:
            rt.stop()

    entries, unknown = asyncio.run(body())
    assert unknown == []
    assert entries == [
        JobStatusEntry(
            job_id=JOB,
            state=end.state,
            feedback=None if low_bandwidth else end.feedback,
            progress=end.progress,
            result=end.result,
            error=end.error,
            result_omitted=end.result_omitted,
        )
    ]
