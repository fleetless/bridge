# SPDX-License-Identifier: Apache-2.0
"""What an action server sends back for a goal: the accept or reject, the
feedback, the result, and the heartbeat of every running job; plus the job
query that answers from the same tables."""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional, Sequence, Tuple

from action_msgs.msg import GoalStatus

from fleetless_bridge import sampling
from fleetless_bridge.protocol import JobStatusEntry
from fleetless_bridge.runtime_assets import _CONTRACTS_CONSTANTS
from fleetless_bridge.runtime_goals import _goal_id_str
from fleetless_bridge.runtime_jobs import external_job_id
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


def _action_failed_message(status: Optional[int]) -> str:
    """The message of an `action_failed` error: ABORTED in words, since
    that is the one a server sends on purpose and its result usually says
    why; every other status as the number ROS gave, because the bridge
    knows no more about it than that."""
    if status == GoalStatus.STATUS_ABORTED:
        return "the action was aborted"
    return "the action ended with status {}".format(status)


# How often the bridge restates every running job's own last-known state —
# protocol 4 (contracts' `JOB_HEARTBEAT_INTERVAL_MS`): the cloud's own
# silence watchdog bounds the heartbeat, not the action, once a goal is
# accepted, so a healthy action that simply has
# nothing new to say must not go quiet on the wire even though nothing
# changed. Read from the vendored constants, not hand-typed, for the same
# reason every other constant on this page is: two `1000`s agreeing by
# coincidence is exactly the drift this file exists to rule out.
JOB_HEARTBEAT_INTERVAL_MS = _CONTRACTS_CONSTANTS["JOB_HEARTBEAT_INTERVAL_MS"]


class RuntimeGoalEvents(RuntimePart):
    """The runtime's handling of what an action server sends for a goal."""

    _actions = Forwarded("_runtime._action_part")
    _active_goals = Forwarded("_runtime._job_part")
    _answer_pending_cancels_from = Forwarded("_runtime._job_part")
    _arm_watchdog = Forwarded("_runtime._goal_watch_part")
    _drain_by_net = Forwarded("_runtime")
    _emit_job = Forwarded("_runtime._job_part")
    _end_reconciling = Forwarded("_runtime._goal_watch_part")
    _goal_deadlines = Forwarded("_runtime._job_part")
    _job_goal_ids = Forwarded("_runtime._job_part")
    _lb_active = Forwarded("_runtime")
    _pending_cancels = Forwarded("_runtime._job_part")
    _record_end_from_result = Forwarded("_runtime._job_part")
    _robot_id = Forwarded("_runtime")
    _server_lost_job_ids = Forwarded("_runtime._goal_watch_part")
    _settle_pending_cancel_answers = Forwarded("_runtime._job_part")
    _submit_async = Forwarded("_runtime")
    _timed_out_job_ids = Forwarded("_runtime._job_part")
    jobs = Forwarded("_runtime")

    async def job_query(self, job_ids: Sequence[str]) -> Tuple[List[JobStatusEntry], List[str]]:
        """Answers the cloud's `job_query`: for each id, this process's current
        answer — own or external, `self.jobs` does not distinguish for
        this purpose — or, for an id it has never heard of at all
        (never invoked, not in the persisted mapping, not an active
        external goal), a place in the second, `unknown_job_ids` list
        instead. A `running` job answers with its latest feedback and
        progress; a terminal-but-undelivered one with everything its
        queued terminal `job_update` says (result, error, feedback,
        progress) — the cloud applies a `job_status` entry like a
        `job_update`, so a bare terminal state would write the job down
        without the outcome the bridge already holds. In low-bandwidth
        mode `feedback` is `null` and `progress` stays, as for the
        heartbeat."""
        return await self._submit_async(lambda: self._job_query(job_ids))

    def _job_query(self, job_ids: Sequence[str]) -> Tuple[List[JobStatusEntry], List[str]]:
        entries: List[JobStatusEntry] = []
        unknown_job_ids: List[str] = []
        for job_id in job_ids:
            state = self.jobs.state_of(job_id)
            if state is None:
                # Sent, but its link not proved yet (fleetless/fleetless#1487):
                # the cloud asking is the sign it may not have arrived.
                held = self.jobs.sent_end_of(job_id)
                if held is None:
                    unknown_job_ids.append(job_id)
                    continue
                entries.append(
                    JobStatusEntry(
                        job_id=job_id,
                        state=held.state,
                        feedback=None if self._lb_active else held.feedback,
                        progress=held.progress,
                        result=held.result,
                        error=held.error,
                        result_omitted=held.result_omitted,
                    )
                )
                continue
            feedback_json: Any = None
            progress: Optional[float] = None
            result: Any = None
            error: Optional[Tuple[str, str]] = None
            result_omitted: Optional[Dict[str, Any]] = None
            terminal = self.jobs.terminal_update_of(job_id) if state != "running" else None
            if terminal is not None:
                feedback_json, progress = terminal.feedback, terminal.progress
                result, error = terminal.result, terminal.error
                result_omitted = terminal.result_omitted
            elif state == "running":
                slug = self.jobs.slug_for(job_id)
                goal_id = self._job_goal_ids.get(job_id)
                entry = self._actions.get(slug) if slug is not None else None
                if entry is not None and entry.tracker is not None and goal_id is not None:
                    feedback_msg = entry.tracker.feedback_for(goal_id)
                    if feedback_msg is not None:
                        feedback_json = sampling.message_to_json(feedback_msg)
                        progress = self._extract_progress(feedback_msg)
            if self._lb_active:
                feedback_json = None
            entries.append(
                JobStatusEntry(
                    job_id=job_id,
                    state=state,
                    feedback=feedback_json,
                    progress=progress,
                    result=result,
                    error=error,
                    result_omitted=result_omitted,
                )
            )
        return entries, unknown_job_ids

    # --- action goal lifecycle: every callback below runs on the executor --

    def _on_goal_response(self, job_id: str, slug: str, future) -> None:
        # Popped unconditionally: whatever this response turns out to be,
        # the deadline it was guarding against is resolved one way or
        # another. `late` means `_check_goal_timeouts` already got there
        # first and reported `goal_timeout` — this job_id has already been
        # told "never started" to the cloud, so a further "rejected"/
        # "running" of the ordinary kind would only contradict that; an
        # acceptance instead gets the special handling below.
        self._goal_deadlines.pop(job_id, None)
        late = job_id in self._timed_out_job_ids
        # resolved here regardless of outcome — a cancel that
        # arrived before acceptance is only actionable once we know
        # whether there is a goal to act on at all. `late`'s own automatic
        # corrective cancel below already covers that path unconditionally,
        # so this only has to be *applied* in the ordinary accepted branch.
        had_pending_cancel = job_id in self._pending_cancels
        self._pending_cancels.discard(job_id)

        try:
            goal_handle = future.result()
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            # No goal on any server: a remembered cancel reached nothing,
            # and nothing answered it.
            self._settle_pending_cancel_answers(job_id, None)
            if not late:
                self._emit_job(job_id, slug, "failed", error=("goal_send_failed", str(exc)))
            return
        if not goal_handle.accepted:
            self._settle_pending_cancel_answers(job_id, None)
            if not late:
                self._emit_job(
                    job_id,
                    slug,
                    "failed",
                    error=("goal_rejected", "the action server rejected the goal"),
                )
            return
        goal_id = self._job_goal_ids.get(job_id) or _goal_id_str(goal_handle.goal_id)

        if late:
            # Accepted after the cloud was already told this job never
            # started. The robot is about to execute a goal the platform
            # does not know exists — stop it if at all possible.
            log.error(
                "Job %r (slug %r) was accepted after its goal_timeout had "
                "already been reported — asking the server to cancel it",
                job_id,
                slug,
            )
            cancel_future = goal_handle.cancel_goal_async()
            cancel_future.add_done_callback(
                lambda fut, job_id=job_id, slug=slug: self._on_late_goal_cancel(job_id, slug, fut)
            )
            # A cancel remembered before the timeout is answered by this
            # corrective one: the same goal, one request.
            cancel_future.add_done_callback(
                lambda fut, job_id=job_id, goal_id=goal_id: self._answer_pending_cancels_from(
                    job_id, fut, goal_id
                )
            )
            return

        self._active_goals[job_id] = goal_handle
        self._emit_job(job_id, slug, "running")
        if had_pending_cancel:
            # The cancel that found no goal handle yet — the goal
            # exists now, so the caller's original request is honoured the
            # instant it can be. The eventual "cancelled" job_update still
            # comes from the ordinary result callback below, exactly as it
            # would have if this cancel had arrived a moment later.
            log.info(
                "Job %r (slug %r): applying the cancel that arrived before this goal was accepted",
                job_id,
                slug,
            )
            cancel_future = goal_handle.cancel_goal_async()
            cancel_future.add_done_callback(
                lambda fut, job_id=job_id, goal_id=goal_id: self._answer_pending_cancels_from(
                    job_id, fut, goal_id
                )
            )

        result_future = goal_handle.get_result_async()
        result_future.add_done_callback(
            lambda fut, job_id=job_id, slug=slug: self._on_action_result(job_id, slug, fut)
        )

    def _on_late_goal_cancel(self, job_id: str, slug: str, future) -> None:
        """Whether the corrective cancel `_on_goal_response` issued for a
        late acceptance actually worked. A confirmed cancel needs nothing
        further said — the cloud's `goal_timeout` stands, and the goal
        really is stopping, so it was even honestly optimistic. A cancel
        that failed or was refused leaves the goal running with nothing
        left able to stop it: worse than `goal_timeout`, which at least
        implied nothing was moving, so the cloud is told `lost` instead —
        a second, corrective job_update for a job_id it already believes
        closed (`lost` is a valid `job_update.state` on the wire)."""
        try:
            response = future.result()
        except Exception:  # noqa: BLE001 - reported to the caller, not raised here
            log.error(
                "Job %r (slug %r): the corrective cancel for a late-accepted "
                "goal itself failed — the robot may still be executing a "
                "goal the platform believes never started",
                job_id,
                slug,
                exc_info=True,
            )
            self._emit_job(
                job_id,
                slug,
                "lost",
                error=(
                    "goal_uncontrollable",
                    "a goal accepted after its timeout could not be cancelled",
                ),
            )
            return
        if not response.goals_canceling:
            log.error(
                "Job %r (slug %r): the action server refused to cancel a "
                "goal accepted after its timeout — the robot may still be "
                "executing a goal the platform believes never started",
                job_id,
                slug,
            )
            self._emit_job(
                job_id,
                slug,
                "lost",
                error=(
                    "goal_uncontrollable",
                    "a goal accepted after its timeout could not be cancelled",
                ),
            )
            return
        log.warning(
            "Job %r (slug %r): a goal accepted after its goal_timeout was "
            "already reported has been cancelled",
            job_id,
            slug,
        )

    @staticmethod
    def _extract_progress(feedback_msg) -> Optional[float]:
        """Best-effort only: a feedback message with a top-level `progress`
        field that is a number in `0..1` is forwarded as the job's progress;
        anything else — no such field, wrong type, out of range — is `None`.
        Never clamped or rescaled: `bridgeJobUpdate.progress` is contractually
        `0..1`, and a great many ROS feedback messages use `progress` for a
        percentage or a raw count instead, so a guessed unit would silently
        corrupt the field (or, worse, get the whole frame refused by the
        cloud's schema check, losing the feedback along with it)."""
        fields = type(feedback_msg).get_fields_and_field_types()
        if "progress" not in fields:
            return None
        value = getattr(feedback_msg, "progress", None)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        if not (0.0 <= value <= 1.0):
            return None
        return float(value)

    def _settle_terminal_result_unavailable(self, job_id: str, slug: str) -> None:
        """Called after a terminal goal status outlasts the bounded result wait.

        The status alone cannot establish the outcome. The caller owns the
        observation and timer; this path records the loss only once.
        """
        if self.jobs.state_of(job_id) != "running":
            return
        self._active_goals.pop(job_id, None)
        self._emit_job(
            job_id,
            slug,
            "lost",
            error=(
                "job_lost",
                "a terminal status was observed, but its result was unavailable within the bounded wait",  # noqa: E501
            ),
        )
        self._end_reconciling(job_id)

    def _on_action_result(self, job_id: str, slug: str, future) -> None:
        self._active_goals.pop(job_id, None)
        if job_id in self._server_lost_job_ids or self.jobs.state_of(job_id) != "running":
            # The job was already settled, whether by a vanished action
            # server or by an unavailable terminal result. A late result
            # must not contradict the terminal update already sent.
            return
        try:
            response = future.result()
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            self._emit_job(job_id, slug, "failed", error=("result_failed", str(exc)))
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

    def _emit_job_heartbeats(self) -> None:
        """The 1 Hz `job_update` heartbeat (`JOB_HEARTBEAT_INTERVAL_MS`,
        protocol 5) and, in the same pass, the discovery tick for external
        goals: for every configured action, the tracker's
        `active_goal_ids()` is asked for every goal currently
        `ACCEPTED`/`EXECUTING`/`CANCELING` on it — own and external alike,
        the same enumeration for both. An id the tracker cannot attribute
        to a job this process itself sent is a goal nobody here asked
        for: its Fleetless job id is derived (`external_job_id`,
        deterministic in robot/slug/goal id, so re-discovering the same
        goal never mints a second job) and registered with `self.jobs`
        the first time it is seen — no cloud round trip needed to "mint"
        it, the cloud does that itself on first receipt.

        One `job_update` per still-active goal per tick, `running`,
        carrying its latest known feedback/progress whether or not the
        action said anything new this second — `timestamp_ms` is this
        tick's own capture time, not the feedback's, so a heartbeat never
        undersells how stale its content is.

        **A goal that starts and fully ends between two ticks is never
        reported at all**: the
        tracker only ever offers a goal id here if `active_goal_ids()`
        calls it active *at this tick*, and one that both started and
        ended between ticks never is, at either tick. This is the one case
        where silence is correct, not a bug.

        **An external job that *was* active and just ended still gets one
        last, authoritative word.** Nothing else ever learns an external
        goal's outcome — there is no result-future callback for a goal
        this process never sent, unlike an own job's `_on_action_result` —
        so once its goal id drops out of `active_goal_ids()`, this same
        tick settles it from whatever terminal status `_action/status`
        last reported, keeping the "external jobs are live jobs" promise
        honest rather than leaving the cloud to time it out.

        An *own* goal heartbeats regardless of `self._robot_id` — nothing
        about reporting a job this process itself started needs the robot
        id. Only *minting* an external job needs it (external ids are
        derived from it); a foreign goal discovered before the first
        successful `hello_ok` is simply skipped for this tick and
        discovered again, identically, on the next one, once there is
        somewhere to tell the cloud about it at all.

        Before all that, the tick drains whatever is still queued
        (`_drain_by_net`)."""
        self._drain_by_net()
        # A backstop for an insertion that forgot to arm the watchdog tick,
        # never the path a bound depends on (each insertion arms it).
        self._arm_watchdog()
        if not self._actions:
            return
        timestamp_ms = sampling.capture_timestamp_ms()
        # In low-bandwidth mode `feedback` is null, `progress` stays — the
        # mode's whole point is trimming the bytes-heavy field, not the
        # number that tells an app how far along a job is.
        low_bandwidth = self._lb_active
        for slug, entry in list(self._actions.items()):
            if entry.tracker is None:
                continue
            external_goal_ids = entry.tracker.external_goal_ids()
            for goal_id in entry.tracker.active_goal_ids():
                job_id = entry.tracker.job_id_for(goal_id)
                if job_id is None:
                    if goal_id not in external_goal_ids:
                        continue  # an own goal just settled; a late snapshot still names it
                    if self._robot_id is None:
                        continue  # nothing to name this external goal with yet
                    job_id = external_job_id(self._robot_id, slug, goal_id)
                    self.jobs.register_external(job_id, slug)
                    self._job_goal_ids[job_id] = goal_id
                feedback_msg = entry.tracker.feedback_for(goal_id)
                if feedback_msg is None:
                    feedback_json, progress = None, None
                else:
                    feedback_json = sampling.message_to_json(feedback_msg)
                    progress = self._extract_progress(feedback_msg)
                self._emit_job(
                    job_id,
                    slug,
                    "running",
                    feedback=None if low_bandwidth else feedback_json,
                    progress=progress,
                    timestamp_ms=timestamp_ms,
                )
        for job_id, slug, state in self.jobs.active_jobs():
            if state != "running" or self.jobs.origin_of(job_id) != "external":
                continue
            goal_id = self._job_goal_ids.get(job_id)
            if goal_id is None:
                continue
            entry = self._actions.get(slug)
            if entry is None or entry.tracker is None or goal_id in entry.tracker.active_goal_ids():
                continue
            self._settle_external_goal(job_id, slug, entry.tracker.status_of(goal_id))

    def _settle_external_goal(self, job_id: str, slug: str, status: Optional[int]) -> None:
        """An external job whose goal just dropped out of
        `active_goal_ids()` — settled from the terminal status
        `_action/status` last reported for it, the only source of truth
        this process has for a goal it never sent. No result payload:
        the status topic carries only the enum, not the action's `Result`
        message — an external job's `result` stays `null` on every state,
        matching what it already is while `running`."""
        if status == GoalStatus.STATUS_SUCCEEDED:
            self._emit_job(job_id, slug, "succeeded")
        elif status == GoalStatus.STATUS_CANCELED:
            self._emit_job(job_id, slug, "cancelled")
        else:
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=("action_failed", _action_failed_message(status)),
            )
