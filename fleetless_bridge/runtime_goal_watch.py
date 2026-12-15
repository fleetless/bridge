# SPDX-License-Identifier: Apache-2.0
"""The watchdog over running goals: deadlines, a lost action server, a
result that never arrives, and the goals a restart found persisted and has
to settle."""

from __future__ import annotations

import logging
import time
from typing import Dict, Optional, Set, Tuple

from action_msgs.msg import GoalStatus

from fleetless_bridge import sampling
from fleetless_bridge.runtime_entries import _ActionEntry
from fleetless_bridge.runtime_goal_events import _action_failed_message
from fleetless_bridge.runtime_goals import GoalTracker, _ReconciledGoal
from fleetless_bridge.runtime_jobs import external_job_id
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# How often the shared watchdog tick checks goals, service calls and terminal
# results while one of them is due (`_watchdog_needed`); there is no tick
# while nothing is. Each of those bounds is met within this of its deadline.
# The failsafe is not on it any more (`failsafe.py`).
WATCHDOG_INTERVAL_S = 0.01


# How long `server_is_ready()` must report "not ready" *without a single
# break* before a running goal's action server is declared gone
# (`_check_action_server_liveness`, ticked from the same shared watchdog as
# `_check_goal_timeouts`/`_check_service_timeouts` above). A single missed
# tick is not evidence of anything: DDS discovery is a real, unsynchronised
# process between two separate nodes, and a server that is genuinely still
# there can look briefly unmatched to the client for reasons that have
# nothing to do with it having died. 3 s is comfortably above any discovery
# hiccup this package has measured and short enough that a robot whose
# action server really did crash mid-goal is not left silently "running"
# for long: a job never stays "running" because nobody ever contradicts it.
ACTION_SERVER_LIVENESS_DEBOUNCE_S = 3.0


# How long `_check_action_server_liveness` waits for an action's first
# `server_is_ready() == True` before it stops treating "not ready" as
# "still discovering". The debounce above only starts once an action's
# server was seen ready (see `_ActionEntry.liveness_confirmed_ready`),
# because right after acceptance a healthy server can read not-ready for
# several seconds.
# Without a ceiling on that, a server that dies — or whose
# `server_is_ready()` raises — before it was ever seen ready would leave
# its job `running` forever, kept alive in the cloud by the heartbeat.
# 30 s is an order of magnitude above an ordinary post-acceptance
# discovery gap, and bounds that case at grace plus debounce.
ACTION_SERVER_DISCOVERY_GRACE_S = 30.0


# A terminal status proves the action stopped, but says nothing about the
# result payload. Give its result service this long to answer before reporting
# an unknown outcome. For a goal sent in this process the clock starts at the
# first terminal status, not at a later snapshot or a reconnect. For a goal a
# restarted process re-attached, it starts when that process first asked for
# the result, or first saw the goal end, whichever is later
# (`_check_reconciled_goals`): the time it was down is no wait, and the action
# server, not the bridge, knows how long it keeps a result (fleetless#1251).
TERMINAL_RESULT_WAIT_S = 10.0


# How long a re-attached goal's `get_result` may go unanswered before it is
# sent again (`_check_reconciled_goals`), while the goal is not active: an
# answer rmw dropped ("failed to send response") never comes, and asking
# changes nothing on the server. At most TERMINAL_RESULT_WAIT_S / this = 5
# requests before the bound above (fleetless#1251).
RESULT_REQUEST_RETRY_S = 2.0


class RuntimeGoalWatch(RuntimePart):
    """The runtime's watchdog over goals, and the settling of persisted ones."""

    _actions = Forwarded("_runtime._action_part")
    _active_goals = Forwarded("_runtime._job_part")
    _check_service_timeouts = Forwarded("_runtime._service_part")
    _emit_job = Forwarded("_runtime._job_part")
    _goal_deadlines = Forwarded("_runtime._job_part")
    _job_goal_ids = Forwarded("_runtime._job_part")
    _node = Forwarded("_runtime")
    _robot_id = Forwarded("_runtime")
    _service_deadlines = Forwarded("_runtime._service_part")
    _settle_terminal_result_unavailable = Forwarded("_runtime._goal_event_part")
    _stopped = Forwarded("_runtime")
    _terminal_observations = Forwarded("_runtime._job_part")
    _record_end_from_result = Forwarded("_runtime._job_part")
    _terminal_statuses = Forwarded("_runtime._job_part")
    _timed_out_job_ids = Forwarded("_runtime._job_part")
    jobs = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        # The tick for goals, service calls and terminal results; exists
        # only while one of them is due (`_arm_watchdog`).
        self._watchdog_timer = None
        # job_id -> (slug, goal_id): the persisted entries `start()` found,
        # registered as running jobs but not yet re-attached to their goal
        # — popped by `_reconcile_persisted_goals` once the slug's action
        # exists, or settled by `_settle_unreconciled_goals` when a config
        # no longer configures it. Executor-thread state after `start()`.
        self._unreconciled_goals: Dict[str, Tuple[str, str]] = {}
        # job_id -> `_ReconciledGoal` for a re-attached persisted goal whose
        # result has not arrived yet — `_check_reconciled_goals` sends its
        # `get_result` once the service is matched and, until the tracker
        # has seen the goal active (from then on the ordinary liveness
        # check watches it), bounds the wait: an action server that is
        # simply gone publishes no status and answers no `get_result`, so
        # nothing else would ever end the job. Executor-thread state.
        self._reconciling: Dict[str, _ReconciledGoal] = {}
        # job_ids `_check_action_server_liveness` has already settled
        # `lost`/`action_server_lost` for — never removed, same "answer a
        # yes/no question forever" reasoning as `_timed_out_job_ids` just
        # above, and consulted the same way: by `_on_action_result`, so a
        # late result callback rclpy still fires for a goal whose server
        # this bridge has already given up on is silently ignored rather
        # than re-contradicting a job the cloud was already told is over:
        # a late result after action_server_lost is ignored by the bridge.
        self._server_lost_job_ids: Set[str] = set()

    def _reconcile_persisted_goals(self, slug: str, entry: "_ActionEntry") -> None:
        """B3: whatever the persisted mapping (`goal_state.py`, read once
        in `start()`, where each entry was already registered as a
        `running` job so `hello` and `job_query` name it before any config
        arrives) still names for `slug`, re-attach to it via
        `get_result` on the tracker's raw service — the action server
        itself, not any local guess, is the source of truth:

        - **Still genuinely active:** the server defers its answer until
          the goal actually finishes (rclpy's own action server behaviour
          — a result future only resolves on a terminal status), so this
          eventually reports the real outcome exactly as it would for a
          goal sent this session. Meanwhile `register_own_goal` below
          already makes the ordinary 1 Hz heartbeat pick it up as
          `running` the moment `_action/status` reports it live again.
        - **Already ended while this process was down:** the server
          answers at once with the real terminal state and result — this
          is what re-fetches an outcome missed while the bridge was
          offline.
        - **The server no longer recognises the goal at all**
          (`GoalStatus.STATUS_UNKNOWN` — its result expired, or a
          different server entirely since the restart), or the request
          fails: the end this bridge stored, if it saw one, with
          `result_omitted: not_kept` (fleetless#1487); else `lost`/
          `job_unknown_to_bridge`.

        However long the restart took: the persisted time of the goal's
        end only says that it ended (`ended_before_restart`); the bound on
        its result starts in this process (`_check_reconciled_goals`), and
        the server's own `result_timeout` decides how long it can still
        answer (fleetless#1251)."""
        for job_id, (mapped_slug, goal_id) in list(self._unreconciled_goals.items()):
            if mapped_slug != slug:
                continue
            del self._unreconciled_goals[job_id]
            if self.jobs.state_of(job_id) != "running":
                continue  # already settled, nothing left to re-attach
            entry.tracker.register_own_goal(goal_id, job_id)
            now = time.monotonic()
            self._reconciling[job_id] = _ReconciledGoal(
                slug=slug,
                goal_id=goal_id,
                attached_at=now,
                deadline=now + ACTION_SERVER_DISCOVERY_GRACE_S + ACTION_SERVER_LIVENESS_DEBOUNCE_S,
                ended_before_restart=job_id in self._terminal_observations,
            )
        self._check_reconciled_goals()
        self._arm_watchdog()

    def _check_reconciled_goals(self, now: Optional[float] = None) -> None:
        """The watchdog half of `_reconcile_persisted_goals`, on every
        `_check_watchdogs` tick, per re-attached goal and in this order:

        - sends its `get_result` as soon as the tracker's result service is
          matched (a request sent earlier is dropped — see
          `GoalTracker.result_service_ready`);
        - while the tracker sees it active, disarms its deadline: the
          server is demonstrably there, and from then on
          `_check_action_server_liveness` watches it like any other goal
          (its result request, already sent or sent as soon as the service
          matches, answers when the goal ends, however long that takes);
        - once it is known to have ended — by the persisted time of its end
          or by a terminal status in this process — and its request is out,
          bounds the answer: `TERMINAL_RESULT_WAIT_S` from the later of the
          first request and the first terminal status this process saw,
          then `lost`/`job_lost` (`_settle_terminal_result_unavailable`).
          The time the bridge was down counts for nothing;
        - otherwise it has a deadline, `ACTION_SERVER_DISCOVERY_GRACE_S`
          plus `ACTION_SERVER_LIVENESS_DEBOUNCE_S` from the config that
          re-attached it, or from the last tick it was active if it was:
          past it the job ends `lost`/`job_lost` for a goal known to have
          ended (its result service never answered), else
          `lost`/`action_server_lost`, like a goal whose server vanished.
          A server that is gone publishes no status and answers no
          `get_result`; without this the job would be named `running` for
          ever;
        - a request unanswered for `RESULT_REQUEST_RETRY_S` while the goal
          is not active is sent again. The first answer settles the job; a
          later one finds it settled (`_on_reconciled_goal_result`).

        `now`: tests pass an injected clock, like
        `_check_terminal_result_timeouts`."""
        if not self._reconciling:
            return
        if now is None:
            now = time.monotonic()
        for job_id, goal in list(self._reconciling.items()):
            if self.jobs.state_of(job_id) != "running":
                self._end_reconciling(job_id)  # settled some other way
                continue
            entry = self._actions.get(goal.slug)
            if entry is None or entry.tracker is None:
                continue
            tracker = entry.tracker
            if goal.first_request_at is None and tracker.result_service_ready():
                goal.ready_at = now
                self._request_reconciled_result(job_id, goal, tracker, now)
            if goal.goal_id in tracker.active_goal_ids():
                goal.deadline = None
                if goal.first_request_at is not None:
                    goal.unanswered_since = now
                continue
            seen_terminal = tracker.terminal_seen_at(goal.goal_id)
            ended = goal.ended_before_restart or seen_terminal is not None
            if ended and goal.first_request_at is not None:
                goal.deadline = None
                since = goal.first_request_at
                if seen_terminal is not None and seen_terminal > since:
                    since = seen_terminal
                if now - since >= TERMINAL_RESULT_WAIT_S:
                    self._settle_unanswered_end(job_id, goal.slug)
                    continue
            elif goal.deadline is None:
                # Active until now, and nothing else bounds it any more.
                goal.deadline = (
                    now + ACTION_SERVER_DISCOVERY_GRACE_S + ACTION_SERVER_LIVENESS_DEBOUNCE_S
                )
                goal.deadline_from = "active"
            elif now >= goal.deadline:
                self._settle_reconciled_goal_at_deadline(job_id, goal, ended)
                continue
            if (
                goal.unanswered_since is not None
                and now - goal.unanswered_since >= RESULT_REQUEST_RETRY_S
                and tracker.result_service_ready()
            ):
                self._request_reconciled_result(job_id, goal, tracker, now)

    def _settle_reconciled_goal_at_deadline(
        self, job_id: str, goal: _ReconciledGoal, ended: bool
    ) -> None:
        bound = ACTION_SERVER_DISCOVERY_GRACE_S + ACTION_SERVER_LIVENESS_DEBOUNCE_S
        since = (
            "the bridge restarting" if goal.deadline_from == "restart" else "its last active status"
        )
        if ended and self._settle_stored_end(job_id, goal.slug):
            return
        if ended:
            error = (
                "job_lost",
                "the goal ended, but its action server's result service did not answer "
                "within {:.0f}s of {}".format(bound, since),
            )
        else:
            self._server_lost_job_ids.add(job_id)
            error = (
                "action_server_lost",
                "the action server for slug {!r} did not answer for this goal within "
                "{:.0f}s of {}".format(goal.slug, bound, since),
            )
        self._emit_job(job_id, goal.slug, "lost", error=error)
        self._end_reconciling(job_id)

    def _settle_unanswered_end(self, job_id: str, slug: str) -> None:
        """The result wait ran out for a re-attached goal that ended: its
        stored end (`_settle_stored_end`), else `lost`/`job_lost`."""
        if not self._settle_stored_end(job_id, slug):
            self._settle_terminal_result_unavailable(job_id, slug)

    def _settle_stored_end(self, job_id: str, slug: str) -> bool:
        """A re-attached goal that ended gets no result in time: at the
        deadline (its result service never matched) or at the result wait
        (it matched, and never answered). The end this bridge stored beats
        `lost`, which could replace an end the cloud already holds
        (fleetless/fleetless#1487, review r-1487-d2). False, and nothing
        settled, when none is stored."""
        if job_id not in self._terminal_statuses:
            return False
        self._settle_from_stored_status(job_id, slug, "")
        self._end_reconciling(job_id)
        return True

    def _request_reconciled_result(
        self, job_id: str, goal: _ReconciledGoal, tracker: "GoalTracker", now: float
    ) -> None:
        """Sends one `get_result` for a re-attached goal; the answer arrives
        on the executor thread (`_on_reconciled_goal_result`). Asking twice
        is safe: `get_result` changes nothing on the server, and rclpy's
        action server answers every request for a goal it holds."""
        goal.requests += 1
        if goal.first_request_at is None:
            goal.first_request_at = now
        goal.unanswered_since = now
        tracker.request_result(
            goal.goal_id,
            lambda future, job_id=job_id, slug=goal.slug: self._on_reconciled_goal_result(
                job_id, slug, future
            ),
        )

    def _end_reconciling(
        self,
        job_id: str,
        answered_at: Optional[float] = None,
        outcome: Optional[str] = None,
    ) -> None:
        """Drops the record of a re-attached goal and writes its one log
        line: the job, the slug, the seconds from the config that
        re-attached it to the result service matching, to the first request
        and to the answer, the number of requests, and how the job ended
        (its first terminal update, or `outcome`). No goal or result content.
        What a load run reads to tell a slow machine from a defect."""
        goal = self._reconciling.pop(job_id, None)
        if goal is None:
            return
        if outcome is None:
            outcome = goal.outcome
        if outcome is None:
            update = self.jobs.terminal_update_of(job_id)
            if update is None:
                outcome = "settled, already delivered"
            elif update.error is not None:
                outcome = "{}/{}".format(update.state, update.error[0])
            else:
                outcome = update.state

        def since(moment: Optional[float]) -> str:
            return "never" if moment is None else "{:+.2f}s".format(moment - goal.attached_at)

        log.info(
            "Re-attached job %r (slug %r): result service matched %s, first request %s, "
            "answer %s after the config; %d request%s; %s",
            job_id,
            goal.slug,
            since(goal.ready_at),
            since(goal.first_request_at),
            since(answered_at),
            goal.requests,
            "" if goal.requests == 1 else "s",
            outcome,
        )

    def _end_reconciling_at_stop(self) -> None:
        """`stop()`: a re-attached goal still waiting gets its log line too,
        so that a bridge stopped mid-wait still says where it was."""
        for job_id in list(self._reconciling):
            self._end_reconciling(job_id, outcome="still running when the bridge stopped")

    def _settle_unreconciled_goals(self) -> None:
        """After a config apply: a persisted job (`start()`) whose slug
        is not a configured action now can never be re-attached — its
        action is gone from the config, or failed to apply. Settled
        `lost`/`config_changed`, the word a running job gets when its slug
        is removed (`_settle_orphaned_job`): the bridge no longer watches
        the goal, so it cannot say how it ends. Its mapping entry goes once
        that is delivered, like any other."""
        for job_id, (slug, _goal_id) in list(self._unreconciled_goals.items()):
            if slug in self._actions:
                continue
            del self._unreconciled_goals[job_id]
            if self.jobs.state_of(job_id) != "running":
                continue
            self._emit_job(
                job_id,
                slug,
                "lost",
                error=(
                    "config_changed",
                    "the action configured for slug {!r} is no longer configured, so "
                    "the goal this job was running before the bridge restarted cannot "
                    "be followed".format(slug),
                ),
            )

    def _on_reconciled_goal_result(self, job_id: str, slug: str, future) -> None:
        answered_at = time.monotonic()
        if job_id in self._server_lost_job_ids or self.jobs.state_of(job_id) != "running":
            # Already settled — `action_server_lost` by the deadline above or
            # the liveness check, or `config_changed` — and the cloud told
            # so; a late result must not contradict it (same rule as
            # `_on_action_result`).
            self._end_reconciling(job_id)
            return
        try:
            self._settle_reconciled_goal(job_id, slug, future)
        finally:
            self._end_reconciling(job_id, answered_at=answered_at)

    def _settle_reconciled_goal(self, job_id: str, slug: str, future) -> None:
        """The action server's answer wins whenever it has one. Only when it
        no longer knows the goal, or the request failed, does a stored end
        (`_settle_from_stored_status`) stand in for it (fleetless#1487)."""
        try:
            response = future.result()
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            log.warning("Job %r (slug %r): the result request failed: %s", job_id, slug, exc)
            self._settle_from_stored_status(job_id, slug, str(exc))
            return
        if response.status == GoalStatus.STATUS_UNKNOWN:
            log.warning(
                "Job %r (slug %r): the action server no longer knows this goal", job_id, slug
            )
            self._settle_from_stored_status(
                job_id, slug, "the action server no longer recognises this goal"
            )
            return
        self._record_end_from_result(job_id, response.status)
        result_json = sampling.message_to_json(response.result)
        if response.status == GoalStatus.STATUS_SUCCEEDED:
            self._emit_job(job_id, slug, "succeeded", result=result_json)
        elif response.status == GoalStatus.STATUS_CANCELED:
            self._emit_job(job_id, slug, "cancelled", result=result_json)
        else:
            self._emit_job(
                job_id,
                slug,
                "failed",
                result=result_json,
                error=("action_failed", _action_failed_message(response.status)),
            )

    def _settle_from_stored_status(self, job_id: str, slug: str, why: str) -> None:
        """Reports the end `goal_state.py` stored for this goal, with a `null`
        result and `result_omitted: not_kept`: the bridge restarted after the
        goal ended, and the action server no longer had its result. Without a
        stored end, `lost`/`job_unknown_to_bridge` with `why`."""
        status = self._terminal_statuses.get(job_id)
        omitted = {"reason": "not_kept"}
        if status == "succeeded":
            self._emit_job(job_id, slug, "succeeded", result_omitted=omitted)
        elif status == "cancelled":
            self._emit_job(job_id, slug, "cancelled", result_omitted=omitted)
        elif status == "aborted":
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=("action_failed", _action_failed_message(GoalStatus.STATUS_ABORTED)),
                result_omitted=omitted,
            )
        else:
            self._emit_job(job_id, slug, "lost", error=("job_unknown_to_bridge", why))

    # --- the shared watchdog: one timer, runs on the executor ---------------

    def _check_watchdogs(self) -> None:
        """The watchdog tick, every `WATCHDOG_INTERVAL_S` while something is
        due (`_watchdog_needed`), and gone on the first tick on which nothing
        is. Five checks share it rather than each getting a timer of its
        own. The failsafe left it (`failsafe.py`)."""
        self._check_goal_timeouts()
        self._check_service_timeouts()
        self._check_terminal_result_timeouts()
        self._check_action_server_liveness()
        self._check_reconciled_goals()
        if not self._watchdog_needed():
            self._disarm_watchdog()

    def _watchdog_needed(self) -> bool:
        """Whether anything the tick watches is due: the one definition, asked
        after every change."""
        if self._goal_deadlines or self._service_deadlines or self._reconciling:
            return True
        for _job_id, _slug, state in self.jobs.active_jobs():
            if state == "running":
                return True
        for entry in self._actions.values():
            if entry.tracker is None:
                continue
            if entry.liveness_first_tick is not None or entry.tracker.active_goal_ids():
                return True
        return False

    def _arm_watchdog(self) -> None:
        """Creates the tick if something is due and it does not exist. Only on
        the executor thread (this file's rule for node entities)."""
        if self._watchdog_timer is not None or self._node is None or self._stopped:
            return
        if self._watchdog_needed():
            self._watchdog_timer = self._node.create_timer(
                WATCHDOG_INTERVAL_S, self._check_watchdogs
            )

    def _disarm_watchdog(self) -> None:
        timer, self._watchdog_timer = self._watchdog_timer, None
        if timer is not None:
            # Safe inside the timer's own callback on every distribution
            # (rclpy defers the destroy until the handle is not in use).
            self._node.destroy_timer(timer)

    def _check_goal_timeouts(self) -> None:
        """A goal still waiting on `_goal_deadlines` past its deadline gets
        reported `failed`/`goal_timeout` — which, once delivered
        (`jobs.mark_delivered`), frees the slug the same way any other
        terminal update does. `job_id` moves into `_timed_out_job_ids` at
        the same time, which is how `_on_goal_response`, if it still runs
        later for this `job_id`, knows to treat its own answer as a late
        arrival rather than an ordinary one (see there)."""
        now = time.monotonic()
        for job_id, (slug, deadline, patience_s) in list(self._goal_deadlines.items()):
            if now < deadline:
                continue
            del self._goal_deadlines[job_id]
            self._timed_out_job_ids.add(job_id)
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=(
                    "goal_timeout",
                    # patience_s: this job's own patience, not a
                    # shared constant — two concurrent invokes can carry
                    # different patience_ms, and this message must report
                    # the one that actually governed this job.
                    "the action server did not accept the goal within {:.0f}s".format(patience_s),
                ),
            )

    def _check_terminal_result_timeouts(self, now: Optional[float] = None) -> None:
        """Settle own goals whose observed terminal status outlived its result.

        This scan is independent of `active_goal_ids()`: a terminal goal
        leaves that set, and another active goal on the same action must not
        hide the missing result. Tests pass a clock value directly to check
        the exact boundary without changing the ROS executor's clock.

        A goal re-attached after a restart is not this scan's: its bound
        starts when this process asks for its result
        (`_check_reconciled_goals`).
        """
        if now is None:
            now = time.monotonic()
        for job_id, slug, state in self.jobs.active_jobs():
            if state != "running" or self.jobs.origin_of(job_id) == "external":
                continue
            if job_id in self._reconciling:
                continue
            goal_id = self._job_goal_ids.get(job_id)
            if goal_id is None:
                continue
            entry = self._actions.get(slug)
            if entry is None or entry.tracker is None:
                continue
            observed_at = entry.tracker.terminal_seen_at(goal_id)
            if observed_at is not None and now - observed_at >= TERMINAL_RESULT_WAIT_S:
                self._settle_terminal_result_unavailable(job_id, slug)

    def _slug_has_running_own_job(self, slug: str) -> bool:
        """Whether the bridge itself still holds a non-terminal *own* job
        for `slug` — read by `_check_action_server_liveness`'s "nothing
        to lose" branch to tell a genuine gap (no goal of any kind left
        on the action) from a tick where the tracker's own status view
        merely has not (yet, or again) caught up with a job the bridge
        knows perfectly well is still running (fleetless#92). `state_of`
        rather than `origin_of` alone: a job already settled but not yet
        delivered (e.g. this very method just declared it `lost`) must
        not count as "running" here, or the reset below would never run
        for it. External jobs never need this check on their own behalf
        — the tracker's status view is the *only* way this bridge ever
        learns of one, so a gap in that view already means none is
        known."""
        for job_id in self.jobs.job_ids_on(slug):
            if (
                self.jobs.origin_of(job_id) != "external"
                and self.jobs.state_of(job_id) == "running"
            ):
                return True
        return False

    def _check_action_server_liveness(self) -> None:
        """A goal already accepted gets no timeout, but it does get a
        liveness check — the gap `_check_goal_timeouts` deliberately does
        not cover, since that one only bounds *acceptance*.
        `entry.client.server_is_ready()` says whether *some* server is
        still matched on the graph for a slug's action name; `False` for
        `ACTION_SERVER_LIVENESS_DEBOUNCE_S` straight — not merely on the
        latest tick — settles *every* goal the tracker currently calls
        active on that action, own and external alike, together
        (`_settle_action_server_lost`): own goals end
        `action_server_lost` exactly as before, and its external goals are
        dropped the same way, since "is the server there" is one fact
        about the action, not a separate fact per goal on it.

        One debounce state per *action* now, not per job (`_ActionEntry`'s
        four `liveness_*` fields) — an action can hold several concurrent
        active goals, and they must debounce together, not restart the
        clock for each other as jobs come and go on it.

        **The debounce only starts once this action's server has been seen
        ready at least once** (`liveness_confirmed_ready`). Right after a
        goal is accepted, `server_is_ready()` on the very same
        `ActionClient` can still read `False` for several seconds —
        acceptance only needs the goal-service entity matched,
        `server_is_ready()` additionally waits on the cancel/result
        services and the feedback/status topics, and those can each finish
        matching independently and later, especially on a loaded machine.
        Treating that ordinary post-acceptance gap as indistinguishable
        from a genuinely vanished server would settle goals that never
        stopped being healthy — so a `False` reading before this action's
        server was ever confirmed ready is silently ignored, still
        discovering rather than lost — for at most
        `ACTION_SERVER_DISCOVERY_GRACE_S` after this check first saw a
        goal active on it. Past that, the debounce counts regardless: a
        server that never once answered ready is as gone as one that
        stopped.

        No cancel is attempted anywhere in this method, deliberately: a
        server this bridge cannot even discover has nothing on the other
        end of a cancel to receive it, and this is not a gap worth
        closing — Fleetless is not a safety layer, and the robot's own
        reflexes, e-stop and controller timeouts are what a genuinely
        uncontrollable robot depends on, not a cancel this bridge cannot
        deliver anyway.

        **An empty `active_goal_ids()` resets the debounce state only if
        the bridge also holds no non-terminal own job for this slug**
        (`_slug_has_running_own_job`, fleetless#92). The tracker's own
        status view can lag the bridge's: right after a goal is accepted
        `active_goal_ids()` reads empty for a tick or more although the
        job that goal belongs to is running (measured in fleetless#92),
        and nothing guarantees a later snapshot names it either — each
        snapshot replaces the last wholesale (`GoalTracker._on_status`).
        Resetting `liveness_confirmed_ready` on such a tick is harmless
        while it is still `False`; resetting it once it is `True` turns
        "seen ready" back into "never seen", so a server that vanishes
        moments later is reported only after
        `ACTION_SERVER_DISCOVERY_GRACE_S` + debounce (33s) instead of the
        3s debounce. The 33.02s CI failures in fleetless#92 were this
        reset wiping the liveness tests' hand-seeded `True` in the
        post-acceptance gap; a real `True` wiped by a later gap was not
        reproduced under load, so this guards a path that was shown
        possible, not one that was observed. A momentary gap in the
        tracker's own bookkeeping is not evidence the server is gone;
        "no goal of any kind left on the action" — this reset's actual
        job — is checked against the bridge's own held jobs instead, not
        only the tracker's. External goals are unaffected: an external goal is
        only ever known through the tracker's status view in the first
        place, so a gap in that view already means this method knows of
        no external goal to protect."""
        now = time.monotonic()
        for slug, entry in list(self._actions.items()):
            if entry.client is None or entry.tracker is None:
                continue
            active_goal_ids = entry.tracker.active_goal_ids()
            if not active_goal_ids:
                if self._slug_has_running_own_job(slug):
                    # The tracker's own status view is momentarily behind
                    # the bridge's — see this method's docstring — not
                    # evidence that nothing is left on this action.
                    # Neither reset nor evaluate the debounce this tick;
                    # the goal simply is not visible to
                    # `active_goal_ids()` yet.
                    continue
                # Nothing to lose right now — reset so a goal accepted
                # later starts its own discovery window rather than
                # inheriting a stale mid-debounce state from a previous,
                # unrelated goal on this same action.
                entry.liveness_since = None
                entry.liveness_confirmed_ready = False
                entry.liveness_first_tick = None
                entry.liveness_logged = False
                continue
            first_tick = entry.liveness_first_tick if entry.liveness_first_tick is not None else now
            entry.liveness_first_tick = first_tick
            try:
                ready = entry.client.server_is_ready()
            except Exception:  # noqa: BLE001 - treated as not-ready; see debounce below
                ready = False
                if not entry.liveness_logged:
                    log.exception(
                        "server_is_ready() raised for slug %r — treated as not-ready "
                        "for the %.0fs liveness debounce",
                        slug,
                        ACTION_SERVER_LIVENESS_DEBOUNCE_S,
                    )
                    entry.liveness_logged = True
            if ready:
                entry.liveness_confirmed_ready = True
                entry.liveness_since = None
                entry.liveness_logged = False
                continue
            if (
                not entry.liveness_confirmed_ready
                and now - first_tick < ACTION_SERVER_DISCOVERY_GRACE_S
            ):
                continue  # never yet seen ready — still discovering, not evidence of anything gone
            since = entry.liveness_since if entry.liveness_since is not None else now
            entry.liveness_since = since
            if now - since < ACTION_SERVER_LIVENESS_DEBOUNCE_S:
                continue
            self._settle_action_server_lost(slug, entry, active_goal_ids)

    def _settle_action_server_lost(
        self, slug: str, entry: "_ActionEntry", goal_ids: Set[str]
    ) -> None:
        """The debounce in `_check_action_server_liveness` just expired for
        `slug`'s action: its server has been unreachable for a straight
        `ACTION_SERVER_LIVENESS_DEBOUNCE_S`. Every goal `goal_ids` names —
        own and external alike — ends `lost`/`action_server_lost`, not
        `failed`: nobody here knows whether the robot actually reached its
        goal before the server vanished, and `lost` is the contract's own
        "outcome unknown" for an own goal (unchanged behaviour) and the
        honest end of a live-only external job that can no longer be
        anything else.

        The debounce state resets here too — the same action, reconfigured
        later with a fresh client, starts its own discovery window rather
        than inheriting an expired one."""
        entry.liveness_since = None
        entry.liveness_confirmed_ready = False
        entry.liveness_first_tick = None
        entry.liveness_logged = False
        error = (
            "action_server_lost",
            "the action server for slug {!r} has been unreachable for over {:.0f}s".format(
                slug, ACTION_SERVER_LIVENESS_DEBOUNCE_S
            ),
        )
        external_goal_ids = entry.tracker.external_goal_ids()
        for goal_id in list(goal_ids):
            job_id = entry.tracker.job_id_for(goal_id)
            if job_id is None:
                if goal_id not in external_goal_ids:
                    continue  # an own goal already settled
                if self._robot_id is None:
                    continue  # nothing to name this external goal with yet
                job_id = external_job_id(self._robot_id, slug, goal_id)
                self.jobs.register_external(job_id, slug)
                self._job_goal_ids[job_id] = goal_id
            self._active_goals.pop(job_id, None)
            self._server_lost_job_ids.add(job_id)
            self._emit_job(job_id, slug, "lost", error=error)
