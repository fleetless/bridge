# SPDX-License-Identifier: Apache-2.0
"""Action goals by id, Fleetless's own and anyone else's: the status sets, the
goal-id conversions, cancel answers, and the tracker per published action.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

import concurrent.futures
import logging
import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional, Set

from action_msgs.msg import GoalStatus, GoalStatusArray
from action_msgs.srv import CancelGoal
from rclpy.qos import qos_profile_action_status_default
from unique_identifier_msgs.msg import UUID as RosUUID

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# The three ROS 2 action-goal statuses (action_msgs/msg/GoalStatus) that mean
# "still going" — the same set `_check_action_server_liveness` already
# walked via `_active_goals` before, now what `GoalTracker.active_goal_ids`
# filters on for own and external goals alike.
_ACTIVE_GOAL_STATUSES = frozenset(
    {GoalStatus.STATUS_ACCEPTED, GoalStatus.STATUS_EXECUTING, GoalStatus.STATUS_CANCELING}
)


_TERMINAL_GOAL_STATUSES = frozenset(
    {GoalStatus.STATUS_SUCCEEDED, GoalStatus.STATUS_ABORTED, GoalStatus.STATUS_CANCELED}
)

# A terminal status as `goal_state.py` stores it (`TERMINAL_STATUS_WORDS`).
_TERMINAL_STATUS_WORDS = {
    GoalStatus.STATUS_SUCCEEDED: "succeeded",
    GoalStatus.STATUS_ABORTED: "aborted",
    GoalStatus.STATUS_CANCELED: "cancelled",
}


def _goal_id_str(goal_id_msg) -> str:
    """A `unique_identifier_msgs/UUID` (16 raw bytes, as carried by every
    action status/feedback/result/cancel message) as the string every other
    goal id in this file is spelled — the ordinary `str(uuid.UUID(...))`
    formatting, so a goal id round-trips identically whether it came from
    this process's own `uuid.uuid4()` or from the wire."""
    return str(uuid.UUID(bytes=bytes(goal_id_msg.uuid)))


def _goal_id_msg(goal_id: str) -> RosUUID:
    return RosUUID(uuid=list(uuid.UUID(goal_id).bytes))


def _cancel_return_code(response, goal_id: str) -> int:
    """The `CancelGoal` return code a response means for `goal_id`.

    rclpy's `ActionServer` answers a cancel its `cancel_callback` refused
    with `ERROR_NONE` and the goal left out of `goals_canceling`; rclcpp
    says `ERROR_REJECTED`. Both mean the server refused, and the cloud has
    to hear a refusal (`cancel_rejected`), not a success, so the first is
    read as the second."""
    code = int(response.return_code)
    if code == CancelGoal.Response.ERROR_NONE and not any(
        _goal_id_str(info.goal_id) == goal_id for info in response.goals_canceling
    ):
        return int(CancelGoal.Response.ERROR_REJECTED)
    return code


def _settle_cancel_answer(answer: "concurrent.futures.Future", code: Optional[int]) -> None:
    """Sets a cancel answer once; a second setter (or one after the
    asyncio side gave up waiting) is a no-op, never an error on the
    executor thread."""
    if answer.done():
        return
    try:  # noqa: SIM105
        answer.set_result(code)
    except concurrent.futures.InvalidStateError:
        pass


def _answer_from_ros_future(answer: "concurrent.futures.Future", ros_future, goal_id: str) -> None:
    """Done callback of a `CancelGoal` call: its return code for
    `goal_id`, or `None` when the call itself failed."""
    try:
        code: Optional[int] = _cancel_return_code(ros_future.result(), goal_id)
    except Exception:  # noqa: BLE001 - reported as no answer, not raised on the executor
        log.warning("The cancel request for goal %s failed", goal_id, exc_info=True)
        code = None
    _settle_cancel_answer(answer, code)


# How many just-forgotten own goal ids a `GoalTracker` remembers at most
# (`GoalTracker._recently_own`). Far above the goals one action runs at
# once; only a flood of goals that never reached a server comes near it.
_RECENTLY_OWN_LIMIT = 256


class GoalTracker:
    """Tracks every goal active on one published action — Fleetless's own
    and anyone else's alike — through the action's five low-level
    ROS 2 interfaces (`send_goal`, `status`, `feedback`, `get_result`,
    `cancel_goal`), keyed by goal id rather than by whatever rclpy's own
    `ActionClient` happens to hand back, since that only ever knows about
    goals *this* client itself sent.

    Sending a goal still goes through the ordinary, public `ActionClient`
    (`RuntimeJobs._invoke_action` keeps doing that, and now also passes it
    a bridge-chosen `goal_uuid` instead of taking rclpy's random one, so
    the tracker can be told the goal's id *before* the goal is even sent —
    see B3's persisted mapping). What this tracker adds is the other four
    interfaces, subscribed to and called directly by their fixed
    `rcl_action` wire names (`<action>/_action/status` etc., stable across
    every rclpy internal that builds `ActionClient` itself the same way),
    so a goal nobody here sent — accepted by the same action server,
    discovered on the shared `status` topic — is enumerated, fed feedback,
    resulted and cancelled the exact same way an own goal is.
    `register_own_goal`/`forget_own_goal` are how `_invoke_action`'s
    existing send path tells this tracker which goal ids are its own, so
    the discovery loop (B2) does not mistake them for someone else's."""

    def __init__(
        self,
        node,
        action_class: type,
        ros_name: str,
        on_terminal_status: Optional[Callable[[str, float, str], None]] = None,
        on_status: Optional[Callable[[], None]] = None,
    ) -> None:
        self._action_class = action_class
        self._ros_name = ros_name
        # goal_id (str) -> action_msgs.msg.GoalStatus.status (int), for
        # every goal `_action/status` has ever named, including one that
        # already ended — `active_goal_ids()` is the live filter over this.
        self._status: Dict[str, int] = {}
        # goal_id (str) -> the action's own Feedback message, latest only,
        # for goals the latest status snapshot names active (`_on_status`) —
        # `_emit_job_heartbeats` reads this for both own and external goals
        # alike; there is no separate, own-goal-only feedback path any
        # more — own and external goals go through the same code.
        self._feedback: Dict[str, Any] = {}
        # goal_id (str) -> the Fleetless job_id that sent it — the only
        # thing that tells an own goal apart from an external one once both
        # are enumerated by this same tracker.
        self._own_job_ids: Dict[str, str] = {}
        # First terminal status seen for an own goal. A later snapshot may
        # omit that goal, but its result can still be outstanding.
        self._terminal_seen_at: Dict[str, float] = {}
        self._on_terminal_status = on_terminal_status
        # Told after every status snapshot, so a goal nobody here sent makes
        # the watchdog tick exist (`RuntimeGoalWatch._arm_watchdog`).
        self._on_status_seen = on_status
        # Goal ids `forget_own_goal` just dropped, until a status snapshot
        # names the goal ended or no longer names it — see there. A dict
        # used as an ordered set, capped at `_RECENTLY_OWN_LIMIT` (oldest
        # out): a goal that never reached the server (rejected, never
        # sent) is never named by any snapshot, so nothing else would
        # ever drop it.
        self._recently_own: Dict[str, None] = {}
        self._status_sub = node.create_subscription(
            action_class.Impl.GoalStatusMessage,
            ros_name + "/_action/status",
            self._on_status,
            qos_profile_action_status_default,
        )
        self._feedback_sub = node.create_subscription(
            action_class.Impl.FeedbackMessage,
            ros_name + "/_action/feedback",
            self._on_feedback,
            10,
        )
        self._cancel_client = node.create_client(
            action_class.Impl.CancelGoalService,
            ros_name + "/_action/cancel_goal",
        )
        self._result_client = node.create_client(
            action_class.Impl.GetResultService,
            ros_name + "/_action/get_result",
        )

    def destroy(self, node) -> None:
        node.destroy_subscription(self._status_sub)
        node.destroy_subscription(self._feedback_sub)
        node.destroy_client(self._cancel_client)
        node.destroy_client(self._result_client)

    def _on_status(self, msg: GoalStatusArray) -> None:
        # Replaces wholesale, not merged — `GoalStatusArray` is the action
        # server's full current snapshot each time it publishes, not a
        # delta, and the server itself eventually stops naming a goal once
        # it ages out of its own registry (`result_timeout`). Merging
        # would let a goal that fell out of a later snapshot for that
        # reason keep reading "active" here forever.
        self._status = {
            _goal_id_str(entry.goal_info.goal_id): entry.status for entry in msg.status_list
        }
        now = time.monotonic()
        for goal_id, status in self._status.items():
            if (
                goal_id in self._own_job_ids
                and status in _TERMINAL_GOAL_STATUSES
                and goal_id not in self._terminal_seen_at
            ):
                self._terminal_seen_at[goal_id] = now
                if self._on_terminal_status is not None:
                    self._on_terminal_status(
                        self._own_job_ids[goal_id], time.time(), _TERMINAL_STATUS_WORDS[status]
                    )
        # Feedback is kept only for goals this snapshot names active:
        # `_feedback` is keyed by every goal id the feedback topic ever
        # named, external goals included, and nothing else ever forgets
        # one — on a busy action it would grow for the life of the
        # process. A goal's feedback arriving before the first snapshot
        # naming it survives until the next snapshot, which names it.
        active = {g for g, status in self._status.items() if status in _ACTIVE_GOAL_STATUSES}
        for goal_id in [g for g in self._feedback if g not in active]:
            del self._feedback[goal_id]
        for goal_id in [g for g in self._recently_own if g not in active]:
            del self._recently_own[goal_id]
        if self._on_status_seen is not None:
            self._on_status_seen()

    def _on_feedback(self, msg) -> None:
        self._feedback[_goal_id_str(msg.goal_id)] = msg.feedback

    def register_own_goal(self, goal_id: str, job_id: str) -> None:
        self._own_job_ids[goal_id] = job_id

    def forget_own_goal(self, goal_id: str) -> None:
        """Called once *any* job for this goal id is settled (any terminal
        state) — `RuntimeJobs._forget_goal_mapping` calls it uniformly
        for an own job and an external one alike, since both share the
        same `_job_goal_ids` map from protocol 5 on. Drops the goal from
        every part of this tracker's state, including `_status`: the
        genuine outcome (`_on_action_result`'s result future, an external
        goal's own terminal status, or a config-change settlement) is
        known and told to the cloud *before* this runs, and the
        `_action/status` topic's own transition to a terminal status is a
        second, independent, unsynchronised event — without this, a
        heartbeat tick landing in that narrow gap would still find the
        goal id `ACCEPTED`/`EXECUTING` here, now unattributed, and mint it
        a spurious second job for something that already ended.

        The same gap exists one snapshot later: a snapshot the server
        published just before the goal ended can arrive just after this,
        still naming the goal active. So the goal id is remembered as
        *recently own* until a snapshot names it ended or stops naming
        it; until then `external_goal_ids()` leaves it out, and the
        discovery tick does not mint it a job.

        The one case this *should* surface as external rather than drop
        silently — a config change that stops tracking an own goal the
        real action server is still genuinely running — still does: the
        config change destroys this tracker, and the new one's first
        status update names the goal, which the discovery loop picks up
        fresh, honestly unattributed."""
        if self._own_job_ids.pop(goal_id, None) is not None:
            self._recently_own[goal_id] = None
            while len(self._recently_own) > _RECENTLY_OWN_LIMIT:
                del self._recently_own[next(iter(self._recently_own))]
        self._feedback.pop(goal_id, None)
        self._status.pop(goal_id, None)
        self._terminal_seen_at.pop(goal_id, None)

    def job_id_for(self, goal_id: str) -> Optional[str]:
        return self._own_job_ids.get(goal_id)

    def is_own(self, goal_id: str) -> bool:
        return goal_id in self._own_job_ids

    def terminal_seen_at(self, goal_id: str) -> Optional[float]:
        """When this process first saw `goal_id` end, or `None`. A restarted
        process starts empty: the time a previous one saw it end is evidence
        that it ended, not a clock (`RuntimeGoalWatch._check_reconciled_goals`)."""
        return self._terminal_seen_at.get(goal_id)

    def active_goal_ids(self) -> Set[str]:
        """Every goal `_action/status` currently names
        `ACCEPTED`/`EXECUTING`/`CANCELING` — own and external alike."""
        return {g for g, status in self._status.items() if status in _ACTIVE_GOAL_STATUSES}

    def external_goal_ids(self) -> Set[str]:
        """The active goals this tracker cannot attribute to an own job —
        what the discovery tick reports as external jobs, and what a
        cancel for a job the bridge does not hold falls back to. An own
        goal just settled and forgotten is not one of them while a late
        snapshot may still name it active (`forget_own_goal`)."""
        return {
            g
            for g in self.active_goal_ids()
            if g not in self._own_job_ids and g not in self._recently_own
        }

    def feedback_for(self, goal_id: str) -> Any:
        return self._feedback.get(goal_id)

    def status_of(self, goal_id: str) -> Optional[int]:
        """The `action_msgs.msg.GoalStatus` value `_action/status` last
        reported for `goal_id`, or `None` if it has never been named at
        all. Read by the heartbeat to settle an external goal that just
        dropped out of `active_goal_ids()` — the terminal status the
        server itself reported, not a guess."""
        return self._status.get(goal_id)

    def cancel(self, goal_id: str) -> "concurrent.futures.Future":
        """Cancel by goal id, via the raw `cancel_goal`
        service — the one cancel path that works identically for an own
        goal (which also has a `ClientGoalHandle` reachable through
        `_active_goals`) and an external one (which has no handle at all,
        only this). No `service_is_ready()` gate, matching rclpy's own
        `ClientGoalHandle.cancel_goal_async()`: the request is handed to
        the middleware regardless, the same way `call_async` always does —
        gating on readiness here would silently drop a cancel issued in
        the ordinary, narrow window right after a goal (own or just
        discovered) becomes active, before this client's own service
        entity has finished matching.

        Returns a future for the server's return code
        (`_cancel_return_code`), set on the executor thread when the answer
        arrives; nothing bounds it here — `RosRuntime.cancel_job` does."""
        request = CancelGoal.Request()
        request.goal_info.goal_id = _goal_id_msg(goal_id)
        answer: "concurrent.futures.Future" = concurrent.futures.Future()
        ros_future = self._cancel_client.call_async(request)
        ros_future.add_done_callback(
            lambda fut, goal_id=goal_id: _answer_from_ros_future(answer, fut, goal_id)
        )
        return answer

    def cancel_service_ready(self) -> bool:
        """Whether the `cancel_goal` service is matched. `cancel` does not
        gate on it (see there); `RuntimeJobs._cancel_job` reads it only once
        the liveness check already holds the server gone."""
        return self._cancel_client.service_is_ready()

    def result_service_ready(self) -> bool:
        """Whether the `get_result` service is matched — `request_result`
        must not be called before: unlike `cancel`'s fire-and-forget send,
        a `get_result` request (plain request/response, not the status
        topic's transient-local durability) sent before the server-side
        endpoint has matched this brand-new client is genuinely dropped,
        and a freshly-restarted process always has a brand-new client.
        `RuntimeGoalWatch._check_reconciled_goals` polls this on its watchdog
        tick rather than blocking the executor thread in
        `wait_for_service`."""
        return self._result_client.service_is_ready()

    def request_result(self, goal_id: str, callback: Callable[[Any], None]) -> None:
        """Fetches a goal's result by id — the startup reconciliation
        path, for a persisted goal (still running, or ended while this
        process was down). `callback` receives the `rclpy.Future`, the
        same shape `add_done_callback` always hands one. Only once
        `result_service_ready()`."""
        request = self._action_class.Impl.GetResultService.Request()
        request.goal_id = _goal_id_msg(goal_id)
        future = self._result_client.call_async(request)
        future.add_done_callback(callback)


@dataclass
class _ReconciledGoal:
    """A persisted goal re-attached after a restart, from the config that
    created its slug's action until its job settles (`RuntimeGoalWatch._reconciling`).
    Every time is `time.monotonic()`. Executor-thread state."""

    slug: str
    goal_id: str
    # When `_reconcile_persisted_goals` re-attached it: the zero of the log
    # line `_end_reconciling` writes.
    attached_at: float
    # Past this the job settles `lost` (`_check_reconciled_goals`); `None`
    # while the goal is active, or once it is known to have ended and its
    # `get_result` is out (`TERMINAL_RESULT_WAIT_S` then decides).
    deadline: Optional[float]
    # Whether the previous process saw the goal end (the persisted time of
    # its first terminal status): evidence that it ended, never a clock.
    ended_before_restart: bool = False
    # What `deadline` counts from, for the message that settles it: the
    # config after the restart, or the last tick the goal was active.
    deadline_from: str = "restart"
    # When the tracker's result service was first seen matched, and when the
    # first `get_result` went out: the same tick, for the log line.
    ready_at: Optional[float] = None
    first_request_at: Optional[float] = None
    # Since when the latest request has gone unanswered while the goal was
    # not active — the server holds an active goal's request on purpose, so
    # each tick it is active moves this on (`RESULT_REQUEST_RETRY_S`).
    unanswered_since: Optional[float] = None
    requests: int = 0
    # How the job ended, set by `_emit_job` with its first terminal update:
    # the log line names it even when another path settled the job and the
    # update was delivered before the next tick ended the record.
    outcome: Optional[str] = None
