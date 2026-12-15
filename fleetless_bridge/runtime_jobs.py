# SPDX-License-Identifier: Apache-2.0
"""Jobs: an invoke turned into an action goal or a service call, the
cancel of one, and the goal-to-job mapping that is persisted so a restart
can find its goals again."""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import pathlib
import time
import uuid
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from fleetless_bridge import params, sampling
from fleetless_bridge.goal_state import (
    load_terminal_observations,
    load_terminal_statuses,
    save_mapping,
)
from fleetless_bridge.jobs import JobUpdate
from fleetless_bridge.protocol import CancelOutcome, CancelResultEntry
from fleetless_bridge.runtime_goals import (
    _TERMINAL_STATUS_WORDS,
    GoalTracker,
    _answer_from_ros_future,
    _goal_id_msg,
    _settle_cancel_answer,
)
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# How often, at most, a failed write of the persisted goal mapping is
# logged (`RuntimeJobs._save_goal_mapping`). A state directory that cannot
# be written usually stays that way, and every own job would otherwise log
# the same line twice.
GOAL_STATE_ERROR_LOG_INTERVAL_S = 60.0


# jobs.py keeps its own, private copy of this same set (`_TERMINAL_STATES`)
# for the update queue's coalescing rules — this one is what `_emit_job`
# uses to decide when a job's persisted goal-id mapping (B3) and its
# tracker registration (B1) can be forgotten. Duplicated rather than
# imported: jobs.py's copy is a module-private implementation detail of the
# queue, not a shared vocabulary this file should reach into.
_JOB_TERMINAL_STATES = frozenset({"succeeded", "failed", "cancelled", "lost"})


# How long an invoked action may go unaccepted before the bridge gives up on
# its server ever answering — without this, a `send_goal_async()` whose server
# does not exist never resolves its response future: no `job_update` is ever
# emitted (not even `running`),
# `_active_goals` never gets an entry, and `cancel_job` becomes a silent
# no-op on top of it — the slug is wedged until the process restarts.
#
# superseded as the actual deadline by `cloudInvoke.patience_ms`, which
# is required on every invoke frame and travels with the call (see
# `_invoke_action`) — two independent 15 s constants (this one, and the
# cloud's own `commandTimeoutMs`) used to agree only by coincidence, with no
# way to tell whose deadline a caller had actually hit. Kept only as the
# number this used to be and the number `DEFAULT_PATIENCE_MS` in the wire
# contracts still is — not read anywhere in this file, and it stays that way:
# that reaches goal-acceptance timing with no `patience_ms` to use is a bug
# to fix, not a gap for this constant to quietly fill.
GOAL_ACCEPT_TIMEOUT_S = 15.0


# How long a `cancel` waits for the action server's `CancelGoal` answers
# before it sends its `cancel_result` anyway, a goal still unanswered listed
# with `return_code: null`. The cloud waits `JOB_HEARTBEAT_TIMEOUT_MS` (5 s)
# for that frame and then answers its caller without it, so this has to stay
# clearly below that: the executor hop and the link take the rest.
CANCEL_RESULT_TIMEOUT_S = 3.0


# A fixed, never-changing namespace UUID, local to the bridge — generated
# once, committed here, and never regenerated: every future external job id
# for every robot depends on it staying fixed, so a repeated report never
# mints a job twice. The cloud never needs to reconstruct this id
# independently — it trusts whatever id the bridge sends with
# `origin: 'external'` and mints an in-memory job the first time it sees
# one — so this does not need to live in contracts or match anything
# cloud-side.
EXTERNAL_JOB_NAMESPACE = uuid.UUID("239123fc-c772-444b-bf45-06ce6e04238d")


def external_job_id(robot_id: str, slug: str, goal_id: str) -> str:
    """The Fleetless job id for a goal this bridge discovered rather than
    sent. Deterministic in `(robot_id, slug, goal_id)`: the same
    triple always derives the same id, on this process or a fresh one
    after a restart — external goals are never persisted (`goal_state.py`),
    so this determinism, not a file, is what keeps a rediscovered goal from
    minting a second job for the same thing."""
    return str(uuid.uuid5(EXTERNAL_JOB_NAMESPACE, "{}|{}|{}".format(robot_id, slug, goal_id)))


class RuntimeJobs(RuntimePart):
    """The runtime's jobs: invoke, cancel, and the persisted goal mapping."""

    _actions = Forwarded("_runtime._action_part")
    _arm_watchdog = Forwarded("_runtime._goal_watch_part")
    _enqueue = Forwarded("_runtime")
    _guard = Forwarded("_runtime")
    _invoke_service = Forwarded("_runtime._service_part")
    _loop = Forwarded("_runtime")
    _max_tracked_jobs = Forwarded("_runtime")
    _on_goal_response = Forwarded("_runtime._goal_event_part")
    _reconciling = Forwarded("_runtime._goal_watch_part")
    _robot_id = Forwarded("_runtime")
    _services = Forwarded("_runtime._service_part")
    _stopped = Forwarded("_runtime")
    _submit_async = Forwarded("_runtime")
    jobs = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        # job_id -> the rclpy goal handle for a goal *this process itself
        # sent* — only ever populated for the life of that one
        # `get_result_async()` call (`_on_goal_response`/`_on_action_result`);
        # own-goal cancel and the 1 Hz heartbeat no longer read this — see
        # `GoalTracker`, `_cancel_job`, `_emit_job_heartbeats`.
        self._active_goals: Dict[str, object] = {}
        # job_id -> the ROS 2 goal id string this bridge reports for it —
        # for *both* an own job (minted by this process, before
        # `send_goal_async` is even issued — see `_goal_id_msg`) and an
        # external one (minted by the discovery loop the moment it is
        # first reported). `None`/absent for a service job (no ROS
        # goal exists) or a job settled before it ever had one. What
        # `_emit_job` reads for every `job_update`'s `goal_id` field, and
        # what `_cancel_job`/the discovery loop use to ask the tracker
        # about a specific job. Popped by `_forget_goal_mapping` once the
        # job reaches a terminal state.
        self._job_goal_ids: Dict[str, str] = {}
        # The in-memory mirror of the persisted job_id -> (slug, goal_id)
        # mapping (`goal_state.py`) — read once at `start()`, written back
        # (merged, never overwritten wholesale) on every own-goal send and
        # on every delivered terminal report (`_on_job_delivered`). Only Fleetless's own action jobs are ever entries  # noqa: E501
        # here; see `goal_state.py`'s own docstring for why an external
        # goal's restart-survival is not a promise this makes.
        self._goal_mapping: Dict[str, Tuple[str, str]] = {}
        self._terminal_observations: Dict[str, float] = {}
        self._terminal_statuses: Dict[str, str] = {}  # how each ended (`load_terminal_ends`)
        self._goal_mapping_path: Optional[pathlib.Path] = None
        # When `_save_goal_mapping` last logged a failed write — the
        # rate limit for that warning (`GOAL_STATE_ERROR_LOG_INTERVAL_S`).
        self._goal_mapping_error_logged_at: Optional[float] = None
        # job_id -> (slug, deadline, patience_s) for a goal sent but not yet
        # accepted or rejected — only ever touched on the executor thread
        # (set in `_invoke_action`, cleared in `_on_goal_response` or by the
        # watchdog below), same as `_active_goals`, so no lock is needed.
        # `patience_s` is this *specific* call's own patience — kept
        # alongside the deadline rather than read from one shared constant,
        # because there no longer is one: `cloudInvoke.patience_ms` is
        # required and travels with each call (see `_invoke_action`), and
        # `_check_goal_timeouts` needs the real number for its message,
        # not whatever a different, concurrent call happened to ask for.
        self._goal_deadlines: Dict[str, Tuple[str, float, float]] = {}
        # job_ids `_check_goal_timeouts` has already reported `goal_timeout`
        # for — never removed (job_ids are never reused, so nothing is ever
        # gained by pruning this set the way `JobManager._jobs` is pruned
        # on delivery — that set exists to bound memory, this one
        # exists to answer a yes/no question forever). Consulted by
        # `_on_goal_response` (a late accept must not report the ordinary
        # "rejected"/"running" outcomes for a job the cloud already
        # believes `goal_timeout`).
        self._timed_out_job_ids: Set[str] = set()
        # The liveness debounce itself (`ACTION_SERVER_LIVENESS_DEBOUNCE_S`,
        # `ACTION_SERVER_DISCOVERY_GRACE_S`) is no longer job-id-keyed state
        # here — moved into one state per *action* instead (an action can now
        # hold several concurrent goals, own and external, all of which
        # share one answer to "is the server there"): see
        # `_ActionEntry.liveness_since`/`.liveness_confirmed_ready`/
        # `.liveness_first_tick`/`.liveness_logged`, read and written only
        # by `_check_action_server_liveness`, and gone automatically with
        # the entry itself once the slug is destroyed or retargeted.
        # job_ids cancelled before the action server has answered
        # send_goal_async: `_active_goals[job_id]`
        # is only populated once accepted, in `_on_goal_response` — a
        # cancel arriving in that window (a real race: the cloud answers
        # the invoke's REST call the instant the job is minted, so a
        # caller can legitimately cancel before ROS has even answered)
        # used to find no goal handle and silently return, discarding a
        # cancel for the *right* job while the caller was told it worked.
        # Discarded (not left to accumulate — job_ids are never reused, but
        # this is a queue of *intent*, not a permanent record like
        # `_timed_out_job_ids`) the moment `_on_goal_response` resolves the
        # window one way or another, whether or not it was ever applied.
        self._pending_cancels: Set[str] = set()
        # job_id -> the answers every `cancel` that found the job's goal not
        # yet accepted is waiting on; settled with the server's return code
        # once the remembered cancel is applied, or `None` when the goal
        # never reached a server. Several cancels for one pending job share
        # one cancel request: the cancel stays idempotent.
        self._pending_cancel_answers: Dict[str, List["concurrent.futures.Future"]] = {}

    async def invoke(self, job_id: str, slug: str, params_dict: dict, patience_ms: int) -> None:
        """Starts the job the cloud already minted `job_id` for.
        Fire-and-forget from the caller's point of view: this returns once
        the goal has been *sent*, not once it is done — completion, feedback
        and cancellation all arrive later via `self.jobs.updates`, exactly
        like a datapoint sample arrives via `self.samples`.

        `patience_ms` is this call's own goal-acceptance deadline,
        required — see `cloudInvoke.patience_ms` and `_invoke_action`."""
        await self._submit_async(lambda: self._invoke(job_id, slug, params_dict, patience_ms))

    async def cancel_job(
        self, slug: str, job_id: Optional[str], own_only: bool = False
    ) -> CancelOutcome:
        """Cancel by slug, or by a specific job on that slug — a real ROS
        goal cancel — and what the action server answered, for the
        `cancel_result` that answers the cloud's `cancel`. Which goals are
        cancelled is `_cancel_job`'s: `job_id=None` every goal active on the
        action, a held `job_id` that job's goal alone, an id the bridge does
        not hold every *external* goal on the action, never an own one.
        With `own_only` (fleetless#84) only a job this bridge holds as its
        own is cancelled; any other id cancels nothing and is answered
        `goals=[]`.

        Each goal gets its server's `CancelGoal` return code, collected
        within `CANCEL_RESULT_TIMEOUT_S` of the call (all requests go out at
        once, so one bound covers them all); a goal whose server has not
        answered by then is listed with `None`. Nothing matched is
        `goals=[]` at once. A cancel that could not be sent at all — an
        unknown slug, a service (no ROS-level cancel), an action server
        gone — is `error` and `goals=[]`."""
        deadline = time.monotonic() + CANCEL_RESULT_TIMEOUT_S
        targets, error = await self._submit_async(lambda: self._cancel_job(slug, job_id, own_only))
        if error is not None:
            return CancelOutcome(goals=[], error=error)
        waiters = [asyncio.wrap_future(answer) for _, _, answer in targets]
        remaining = deadline - time.monotonic()
        if waiters and remaining > 0:
            await asyncio.wait(waiters, timeout=remaining)
        goals: List[CancelResultEntry] = []
        for (target_job_id, goal_id, _), waiter in zip(targets, waiters):  # noqa: B905
            code = None
            if waiter.done() and not waiter.cancelled() and waiter.exception() is None:
                code = waiter.result()
            goals.append(CancelResultEntry(job_id=target_job_id, goal_id=goal_id, return_code=code))
            log.info(
                "Cancel for slug %r (job %r): goal %s answered return code %s",
                slug,
                target_job_id,
                goal_id,
                "none within {:.1f}s".format(CANCEL_RESULT_TIMEOUT_S) if code is None else code,
            )
        return CancelOutcome(goals=goals, error=None)

    # --- commands: kicked off on the executor thread, finish via callbacks -

    def _invoke(self, job_id: str, slug: str, params_dict: dict, patience_ms: int) -> None:
        """Dispatches `slug` to whichever kind configured it — an action's
        goal lifecycle or a service's single call, both funnelled into the
        same job (only the REST/realtime layer above the bridge tells the
        two apart). An unmatched slug is `failed` rather
        than silently doing nothing — the cloud does not normally send one
        (permissions and existence are checked before the bridge ever sees a
        slug), but a config that changed underneath a stale cloud view must
        not go quiet.

        `patience_ms` bounds different things on the two paths: for an
        action it is goal-acceptance only (the run itself is unbounded, by
        design: an action runs to completion regardless of
        connection state); for a service it is the *entire* call (2n), since
        a service response has no accept/execute split to bound separately.

        Admission-checked first: this is the only place every
        `invoke` passes through regardless of kind, so it is where the
        bound on `self.jobs.tracked_count()` (`MAX_TRACKED_JOBS`) has to
        live. `_invoke` only ever runs while a session is open — `invoke`
        is dispatched from client.py's receive loop, which only exists for
        the life of a connected socket — so this bound can only ever bite
        while connected; it cannot fire against an offline bridge, because
        an offline bridge receives no invokes to admit or refuse."""
        queued = self.jobs.tracked_count()
        if queued >= self._max_tracked_jobs:
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=(
                    "job_queue_full",
                    "{} jobs are already queued for report; refusing until some are "
                    "delivered".format(self._max_tracked_jobs),
                ),
                # Structured, not just formatted into the message:
                # `jobQueueFullDetails` is the
                # documented payload for this code, and a refusal that only
                # carries prose forces every consumer to parse it back out —
                # which is exactly what happened the first time (three repos
                # agreeing about a shape none of them actually exchanged).
                details={"limit": self._max_tracked_jobs, "queued": queued},
            )
            return
        if slug in self._actions:
            self._invoke_action(job_id, slug, params_dict, patience_ms)
            return
        if slug in self._services:
            self._invoke_service(job_id, slug, params_dict, patience_ms)
            return
        self._emit_job(
            job_id,
            slug,
            "failed",
            error=("unknown_slug", "no action or service configured for slug {!r}".format(slug)),
        )

    def _invoke_action(self, job_id: str, slug: str, params_dict: dict, patience_ms: int) -> None:
        if job_id in self.jobs.job_ids_on(slug):
            return  # a redelivered invoke for the job already in flight
        entry = self._actions[slug]
        # The cloud enforces busy-per-slug before ever sending this; this
        # is the defensive fallback for a race it lost, and it covers
        # external goals too. Any goal active on the action counts, not only
        # the jobs held for the slug: an external goal is only registered
        # as a job at the next heartbeat tick, and not at all before the
        # first `hello_ok` names the robot.
        held = self.jobs.job_ids_on(slug)
        active_goal_ids = entry.tracker.active_goal_ids() if entry.tracker is not None else set()
        if held or active_goal_ids:
            if held:
                reason = "slug {!r} already has a running job ({})".format(slug, held[0])
            else:
                reason = "slug {!r}'s action already has an active goal ({})".format(
                    slug, sorted(active_goal_ids)[0]
                )
            self._emit_job(job_id, slug, "failed", error=("busy", reason))
            return

        try:
            goal_msg = params.build_from_template(
                entry.action_class.Goal,
                entry.message,
                entry.parameters,
                params_dict,
                shared=entry.shared_messages,
            )
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            self._emit_job(job_id, slug, "failed", error=("parameter_invalid", str(exc)))
            return

        self.jobs.start(job_id, slug, "action")
        # Armed before the goal is even sent: a server that never answers
        # must not wedge this slug forever. Cleared in
        # `_on_goal_response` the moment a real answer arrives, whichever
        # side wins the race with `_check_goal_timeouts`. `patience_ms`
        # is this call's own deadline — required on every invoke
        # frame, so there is no constant left to fall back to.
        patience_s = patience_ms / 1000.0
        self._goal_deadlines[job_id] = (slug, time.monotonic() + patience_s, patience_s)
        self._arm_watchdog()

        # The bridge chooses the goal id itself, rather than letting rclpy
        # generate a random one inside `send_goal_async` — so it is known,
        # and persisted (B3, "written before the goal is sent"), *before*
        # anything is sent at all. Registered with the tracker up front
        # too: `_on_status`/`_on_feedback` can start firing for this goal id
        # the instant the server accepts it, on the executor thread, quite
        # possibly before `send_goal_async`'s own done-callback below ever
        # runs — the tracker must already know this goal is ours by then,
        # or the discovery loop would mint it a second, external job.
        goal_id = str(uuid.uuid4())
        self._job_goal_ids[job_id] = goal_id
        if entry.tracker is not None:
            entry.tracker.register_own_goal(goal_id, job_id)
        self._goal_mapping[job_id] = (slug, goal_id)
        self._save_goal_mapping()

        send_future = entry.client.send_goal_async(goal_msg, goal_uuid=_goal_id_msg(goal_id))
        send_future.add_done_callback(
            lambda fut, job_id=job_id, slug=slug: self._on_goal_response(job_id, slug, fut)
        )

    def _cancel_job(
        self, slug: str, job_id: Optional[str], own_only: bool = False
    ) -> Tuple[List[Tuple[str, str, "concurrent.futures.Future"]], Optional[Tuple[str, str]]]:
        """Cancel by goal id, through the tracker — the one cancel
        path that works identically whether the job is Fleetless's own or
        `origin: external`, and whether or not this process holds a
        `ClientGoalHandle` for it (a reconciled-from-persistence own job
        never gets one).

        `job_id=None` means "whatever runs on `slug`" — and an action can
        run several goals at once (an own job and external goals, or
        several external ones), so it cancels every goal active on the
        action, and remembers the cancel for an own goal not yet accepted.

        A named `job_id` this process holds on `slug` cancels exactly that
        job. A named `job_id` it does not hold at all — typically a job
        the cloud holds `unknown` — cancels every *external* goal active
        on the action instead, since one of them may be that very job.
        Never an own goal: that is a different job this bridge knows, and
        cancelling it would cancel the wrong job.

        `own_only` (fleetless#84) is the cloud's own cancel — a republish's
        reset. It cancels the named job only if this bridge holds it as its
        own; an id it does not hold, or holds as an external goal, cancels
        nothing: only a user's explicit cancel may stop a goal Fleetless
        did not start. The parser never lets it arrive with `job_id=None`;
        should it, it cancels nothing rather than everything.

        Returns `(targets, error)`: one `(job_id, goal_id, answer)` per
        cancel request sent (or remembered, for a goal not yet accepted),
        `answer` a future for the server's return code; or no targets and
        an `(code, message)` error when nothing could be sent at all.
        `cancel_job` waits for the answers, bounded, off this thread."""
        targets: List[Tuple[str, str, "concurrent.futures.Future"]] = []
        entry = self._actions.get(slug)
        if entry is None:
            if slug in self._services:
                log.info(
                    "Cancel for slug %r (job %r): no ROS-level cancel exists for a service call",
                    slug,
                    job_id,
                )
                return targets, (
                    "not_cancellable",
                    "slug {!r} is a service, and a service call has no cancel".format(slug),
                )
            log.warning("Cancel for slug %r: no action is configured under it", slug)
            return targets, ("unknown_slug", "no action is configured under slug {!r}".format(slug))
        tracker = entry.tracker
        if tracker is None or (
            entry.liveness_since is not None and not tracker.cancel_service_ready()
        ):
            log.warning(
                "Cancel for slug %r (job %r): the action server is gone, nothing to send to",
                slug,
                job_id,
            )
            return targets, (
                "action_server_lost",
                "the action server for slug {!r} is not reachable".format(slug),
            )

        def send(target_job_id: Optional[str], goal_id: str) -> None:
            answer = tracker.cancel(goal_id)
            if target_job_id is None:
                # An external goal found before `hello_ok` named the robot:
                # cancelled all the same, but there is no job id to list it
                # under — the cloud cannot have asked about it either.
                log.warning(
                    "Cancel for slug %r: goal %s cancelled, but not listed — no robot id yet",
                    slug,
                    goal_id,
                )
                return
            targets.append((target_job_id, goal_id, answer))

        held = self.jobs.job_ids_on(slug)

        if own_only and (
            job_id is None or job_id not in held or self.jobs.origin_of(job_id) != "fleetless"
        ):
            log.info(
                "Cancel for slug %r named job %r, which is not this bridge's own — "
                "skipped: an own_only cancel never reaches another goal",
                slug,
                job_id,
            )
            return targets, None

        if job_id is None:
            return self._cancel_every_goal(slug, tracker, held, targets, send)

        if job_id not in held:
            external_goal_ids = tracker.external_goal_ids()
            if external_goal_ids:
                log.warning(
                    "Cancel for slug %r named job %r, which this bridge does not hold — "
                    "cancelling every external goal active on this action instead",
                    slug,
                    job_id,
                )
                for goal_id in sorted(external_goal_ids):
                    send(self._job_id_for_goal(slug, tracker, goal_id), goal_id)
                return targets, None
            # Distinguishable from the "nothing running" no-op above on
            # purpose: those two silences used to be the same message,
            # which is how a stale id and an idle slug both read as
            # "cancel did nothing", indistinguishably.
            log.warning(
                "Cancel for slug %r named job %r, which this bridge does not hold, and "
                "no external goal is active on the action — nothing to cancel",
                slug,
                job_id,
            )
            return targets, None

        target_goal_id = self._job_goal_ids.get(job_id)
        if job_id in self._goal_deadlines and target_goal_id is not None:
            targets.append((job_id, target_goal_id, self._remember_pending_cancel(slug, job_id)))
            return targets, None

        if target_goal_id is not None:
            # The eventual "cancelled" job_update comes from the ordinary
            # status/result path once the server confirms — this call only
            # has to ask, not report; exactly one place still decides a
            # job's terminal state.
            send(job_id, target_goal_id)
            return targets, None
        log.info(
            "Cancel for slug %r (job %r): no goal id is known for this job, nothing to cancel",
            slug,
            job_id,
        )
        return targets, None

    def _cancel_every_goal(
        self,
        slug: str,
        tracker: GoalTracker,
        held: List[str],
        targets: List[Tuple[str, str, "concurrent.futures.Future"]],
        send: Callable[[Optional[str], str], None],
    ) -> Tuple[List[Tuple[str, str, "concurrent.futures.Future"]], None]:
        """`_cancel_job` with no job named: every goal active on the action is
        sent a cancel, and an own goal not yet accepted has its cancel
        remembered for when it is."""
        active_goal_ids = tracker.active_goal_ids()
        pending = [
            held_id
            for held_id in held
            if held_id in self._goal_deadlines
            and self._job_goal_ids.get(held_id) not in active_goal_ids
        ]
        if not active_goal_ids and not pending:
            if held:
                log.info(
                    "Cancel for slug %r (job %r): no ROS-level cancel exists for this job",
                    slug,
                    held[0],
                )
            else:
                log.info("Cancel for slug %r: nothing running, silent no-op", slug)
            return targets, None
        for held_id in pending:
            targets.append(
                (
                    held_id,
                    self._job_goal_ids[held_id],
                    self._remember_pending_cancel(slug, held_id),
                )
            )
        for goal_id in sorted(active_goal_ids):
            send(self._job_id_for_goal(slug, tracker, goal_id), goal_id)
        return targets, None

    def _job_id_for_goal(self, slug: str, tracker: GoalTracker, goal_id: str) -> Optional[str]:
        """The job a goal active on `slug`'s action is listed under in a
        `cancel_result`: the own job that sent it, the job it last belonged
        to, or the id its external job is derived as — `None` only for an
        external goal before any robot id is known."""
        own = tracker.job_id_for(goal_id)
        if own is not None:
            return own
        for known_job_id, known_goal_id in self._job_goal_ids.items():
            if known_goal_id == goal_id:
                return known_job_id
        if self._robot_id is None:
            return None
        return external_job_id(self._robot_id, slug, goal_id)

    def _remember_pending_cancel(self, slug: str, job_id: str) -> "concurrent.futures.Future":
        """Sent, not yet accepted or rejected — there is no goal on the
        server to cancel *yet*, but there will be one, or a rejection that
        makes the question moot. Remembered rather than dropped;
        `_on_goal_response` applies it the instant the window closes
        either way. Returns the future the server's answer to that cancel
        settles (`None` if the goal never reaches a server)."""
        self._pending_cancels.add(job_id)
        answer: "concurrent.futures.Future" = concurrent.futures.Future()
        self._pending_cancel_answers.setdefault(job_id, []).append(answer)
        log.info(
            "Cancel for slug %r (job %r): the goal has not been "
            "accepted yet — remembered, will apply once it is",
            slug,
            job_id,
        )
        return answer

    def _settle_pending_cancel_answers(self, job_id: str, code: Optional[int]) -> None:
        for answer in self._pending_cancel_answers.pop(job_id, []):
            _settle_cancel_answer(answer, code)

    def _answer_pending_cancels_from(self, job_id: str, ros_future, goal_id: str) -> None:
        """Done callback of the cancel applied for a remembered one:
        every waiting `cancel` gets that one request's return code."""
        answers = self._pending_cancel_answers.pop(job_id, [])
        for answer in answers:
            _answer_from_ros_future(answer, ros_future, goal_id)

    def _emit_job(
        self,
        job_id: str,
        slug: str,
        state: str,
        *,
        feedback: Any = None,
        progress: Optional[float] = None,
        result: Any = None,
        error: Optional[Tuple[str, str]] = None,
        details: Any = None,
        timestamp_ms: Optional[int] = None,
        result_omitted: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Every word this bridge says about a job goes through here — which
        is also why `origin` and `goal_id` (protocol 5) need no new
        parameter at any call site: `origin` is always
        `self.jobs.origin_of(job_id)` (defaulting to `'fleetless'` for a
        job not yet started, e.g. `unknown_slug`/`job_queue_full`, which
        never has any other origin), and `goal_id` is always
        `self._job_goal_ids.get(job_id)` — set in `_invoke_action` before
        the goal is even sent (B3), so it is already correct by the time
        anything can be reported about it, and `None` again once a first
        terminal report has already forgotten it (`_forget_goal_mapping`) —
        the one case this loses precision is a second, corrective report
        for the same job_id (`_on_late_goal_cancel`), which then carries no
        goal_id; acceptable, since the job_id and its (unchanged) error are
        what that correction exists to convey."""
        resolved_goal_id = self._job_goal_ids.get(job_id)
        origin = self.jobs.origin_of(job_id) or "fleetless"
        self.jobs.emit(
            self._loop,
            JobUpdate(
                job_id=job_id,
                slug=slug,
                state=state,
                timestamp_ms=timestamp_ms
                if timestamp_ms is not None
                else sampling.capture_timestamp_ms(),
                feedback=feedback,
                progress=progress,
                result=result,
                error=error,
                details=details,
                origin=origin,
                goal_id=resolved_goal_id,
                result_omitted=result_omitted,
            ),
        )
        if state in _JOB_TERMINAL_STATES:
            reconciled = self._reconciling.get(job_id)
            if reconciled is not None and reconciled.outcome is None:
                reconciled.outcome = state if error is None else "{}/{}".format(state, error[0])
            self._forget_goal_mapping(job_id, slug)

    def _forget_goal_mapping(self, job_id: str, slug: str) -> None:
        """A job just reached a terminal state — the tracker no longer
        needs to tell this job's own goal apart from an external one.
        A no-op for a service job or an action job settled before it ever
        had a goal id — `self._job_goal_ids` simply has nothing to pop.

        The persisted mapping entry is **not** dropped here: it is kept
        until the job is terminal *and reported*. Its terminal update is
        only queued at this point; a process that dies before its delivery
        is confirmed would otherwise take the outcome with it, and the next
        process — finding no entry — could no longer name the job at all,
        so the cloud would settle it `lost`. `_on_job_delivered` drops the
        entry once delivery is confirmed."""
        goal_id = self._job_goal_ids.pop(job_id, None)
        if goal_id is None:
            return
        entry = self._actions.get(slug)
        if entry is not None and entry.tracker is not None:
            entry.tracker.forget_own_goal(goal_id)

    def _on_job_delivered(self, job_id: str) -> None:
        """`JobManager.on_finished`: `job_id`'s terminal update reached the
        cloud, as far as the bridge can tell: sent, and a frame arrived late
        enough after it to prove its link (`JobManager.confirm_sent_ends`,
        fleetless/fleetless#1487). Called on the asyncio thread, while the
        mapping is executor-thread state, so the removal is handed to the
        executor rather than done here. Nothing to hand over once the
        runtime is stopped: the entry then simply stays for the next
        process, which re-fetches and re-reports the outcome."""
        if self._guard is None or self._stopped:
            return
        try:
            self._enqueue(lambda: self._retire_goal_mapping(job_id))
        except Exception:  # noqa: BLE001 - shutting down; the entry stays for the next start
            log.debug(
                "Could not hand the mapping removal of job %r to the executor",
                job_id,
                exc_info=True,
            )

    def _retire_goal_mapping(self, job_id: str) -> None:
        if self._goal_mapping.pop(job_id, None) is not None:
            self._terminal_observations.pop(job_id, None)
            self._terminal_statuses.pop(job_id, None)
            self._save_goal_mapping()

    def load_terminal_ends(self, path: pathlib.Path) -> None:
        """At `start()`: when each persisted own goal was seen to end, and
        how, if the entry says (`goal_state.py`). The status is what a
        restarted bridge reports when the action server has forgotten the
        goal (fleetless#1487)."""
        self._terminal_observations = load_terminal_observations(path)
        self._terminal_statuses = load_terminal_statuses(path)

    def _record_terminal_observation(self, job_id: str, observed_wall: float, status: str) -> None:
        """The first terminal status the tracker saw for an own goal: when,
        and how it ended. An entry read back from an older file has the time
        and no status; the status then joins it."""
        if job_id not in self._goal_mapping:
            return
        changed = False
        if job_id not in self._terminal_observations:
            self._terminal_observations[job_id] = observed_wall
            changed = True
        if job_id not in self._terminal_statuses:
            self._terminal_statuses[job_id] = status
            changed = True
        if changed:
            self._save_goal_mapping()

    def _record_end_from_result(self, job_id: str, status: int) -> None:
        """The end a goal's result carries, stored as its terminal status is:
        rclcpp_action (nav2) sends the result before the status, and the
        report of the result forgets the goal, so that status is skipped."""
        word = _TERMINAL_STATUS_WORDS.get(status)
        if word is not None:
            self._record_terminal_observation(job_id, time.time(), word)

    def _save_goal_mapping(self) -> None:
        """Writes the persisted mapping, and never raises for a write that
        failed. Called from `_invoke_action` and from every delivered
        terminal report (`_retire_goal_mapping`) — both on the executor
        thread, the former sometimes inside an rclpy callback, where an
        exception kills the thread and with it every subscription,
        failsafe and job on the robot. The mapping only buys restart
        survival: a job whose entry could not be written still runs and
        reports normally in this process, and after a restart its goal is
        found through the external-goal path instead of being
        re-attached. Logged at most once per `GOAL_STATE_ERROR_LOG_INTERVAL_S`
        so a full disk does not flood the log with one line per job."""
        if self._goal_mapping_path is None:
            return
        try:
            save_mapping(
                self._goal_mapping_path,
                self._goal_mapping,
                self._terminal_observations,
                self._terminal_statuses,
            )
        except OSError:
            now = time.monotonic()
            last = self._goal_mapping_error_logged_at
            if last is None or now - last >= GOAL_STATE_ERROR_LOG_INTERVAL_S:
                self._goal_mapping_error_logged_at = now
                log.warning(
                    "Could not write the goal-state mapping at %s — own jobs keep "
                    "running, but will not be re-attached after a bridge restart "
                    "(they will reappear as external goals)",
                    self._goal_mapping_path,
                    exc_info=True,
                )
