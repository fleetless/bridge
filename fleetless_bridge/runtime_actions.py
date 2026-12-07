# SPDX-License-Identifier: Apache-2.0
"""The action clients the configuration asks for, and what becomes of a
job whose action is taken away while it runs."""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Mapping, Optional

from rclpy.action import ActionClient
from rosidl_runtime_py.utilities import get_action

from fleetless_bridge import params
from fleetless_bridge.protocol import (
    APPLY_ERROR_CODE_UNKNOWN,
    APPLY_ERROR_KIND_ACTION,
    ActionConfig,
    ApplyError,
)
from fleetless_bridge.runtime_entries import _ActionEntry
from fleetless_bridge.runtime_goals import GoalTracker
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


class RuntimeActions(RuntimePart):
    """The runtime's action clients."""

    _active_goals = Forwarded("_runtime._job_part")
    _arm_watchdog = Forwarded("_runtime._goal_watch_part")
    _emit_job = Forwarded("_runtime._job_part")
    _end_reconciling_at_stop = Forwarded("_runtime._goal_watch_part")
    _goal_deadlines = Forwarded("_runtime._job_part")
    _node = Forwarded("_runtime")
    _pending_cancels = Forwarded("_runtime._job_part")
    _reconcile_persisted_goals = Forwarded("_runtime._goal_watch_part")
    _record_terminal_observation = Forwarded("_runtime._job_part")
    _service_deadlines = Forwarded("_runtime._service_part")
    _settle_pending_cancel_answers = Forwarded("_runtime._job_part")
    _settle_unreconciled_goals = Forwarded("_runtime._goal_watch_part")
    _submit_async = Forwarded("_runtime")
    jobs = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        self._actions: Dict[str, _ActionEntry] = {}

    def _destroy_all_actions(self) -> None:
        self._end_reconciling_at_stop()
        for slug in list(self._actions):
            self._destroy_action(slug)

    async def apply_actions(
        self,
        actions: Mapping[str, ActionConfig],
        messages: Optional[Mapping[str, Any]] = None,
    ) -> List[ApplyError]:
        """Diffs `actions` against the live ActionClients, the same shape as
        `apply_config`. Returns an `ApplyError` for every slug that failed
        to apply.

        `messages` is the document's shared `messages:` map — what a
        `message: ${name}` on one of these entries refers to. It defaults to
        empty rather than being required, because a document that shares no
        template omits the section entirely."""
        return await self._submit_async(lambda: self._apply_actions(actions, messages or {}))

        # else: disconnected and unbuffered — dropped. The gap is the
        # honest answer for this configuration, not a bug.

    # --- jobs orphaned by a config change --------------------------

    def _settle_orphaned_job(self, slug: str, reason: str) -> None:
        """Settles whatever job is running on `slug` as `lost`, before the
        ROS client that was running it gets torn down. Without this, `_destroy_action`/`_destroy_service`
        silently orphan it: `ActionClient.destroy()` (and
        `node.destroy_client()`) stop the pending result callback from
        ever firing again, so no terminal `job_update` is ever emitted.
        `JobManager._by_slug` is only cleared by `finish()`, only reached
        from `mark_delivered()` — with no terminal update to deliver, it
        keeps naming this job forever: the slug refuses every future
        invoke as `busy`, `hello.active_jobs` reports it `running` after
        every reconnect (and the cloud's reconciliation deliberately
        leaves a named-and-running entry alone), and the job permanently
        holds one of `MAX_TRACKED_JOBS`'s slots — 200 configuration edits
        over the life of a process, on slugs nobody watches closely
        enough to notice, and the robot refuses all work.

        `lost`, not `cancelled`: destroying the client does not itself
        cancel a goal already accepted by the server (`ActionClient.
        destroy()` only stops listening for its outcome), so the bridge
        genuinely does not know whether the robot is still executing it —
        the same honesty `bridgeJobLost` already states for a dropped
        tracker, not the stronger, unverified claim `cancelled` would be.

        A no-op when nothing is running on `slug` — most config-apply
        destroys are of an idle slug, and this must not invent a job that
        was never there. `_active_goals`/`_goal_deadlines`/`_pending_cancels`
        are cleared too (action-only; harmless no-ops for a service's
        job_id) so the goal-timeout watchdog cannot later emit a second,
        contradictory update for a job already settled here, and a cancel
        remembered by that path cannot be applied to a goal handle that will
        now never arrive. `_service_deadlines` (2n) is cleared the same way,
        service-only this time — otherwise `_check_service_timeouts` could
        find this job_id's deadline still there after the slug's service
        was destroyed and emit a second, contradictory `service_timeout`
        for a job this method already settled as `lost`. `destroy_client`
        already stops the response callback from ever firing (same
        reasoning two paragraphs up for `ActionClient.destroy`), so there
        is no future left to hand to `remove_pending_request` here — only
        this dict entry needs clearing.

        **Also a no-op when the job already reached a terminal state**
        (found the same day this method shipped, going back into
        this file after being asked what was left unfiled). `running_job_id
        (slug)` answers "not yet delivered", not "still running" — the bridge
        keeps a job named here until `mark_delivered()` runs, on purpose,
        so a job that already `succeeded` but has not been sent yet is
        still found by this method exactly as if it were genuinely
        in-flight. Emitting `lost` for it would not merely be a vaguer
        second word (the goal_timeout-then-lost case is deliberately fine,
        see the test asserting that sequence) — it would silently
        replace a **true, already-established** outcome with a false one.
        Reproduced directly, three times over one job, before this guard
        existed: a real action ran to genuine completion, `succeeded` sat
        undelivered, and two later config changes touching its slug each
        overwrote it with `lost`/`config_changed`. `lost` must mean "this
        was running and I no longer know what happened to it", never
        "this slug's outcome merely has not reached the wire yet".

        One thing this guard is honest about rather than silent on: the
        reproduction above was driven by sequential calls in a test, not
        by the two threads that would produce this for real —
        `_apply_actions`/`_apply_services` run on the executor thread,
        `mark_delivered` runs on the asyncio thread right after `ws.send()`
        succeeds with no `await` between them, so in production the window
        is at most a few bytecodes wide under the GIL. Nobody has
        demonstrated it firing there. The guard exists because the check
        was simply absent, not because the race was measured — both facts
        belong here so neither gets overclaimed later."""  # noqa: E501
        # Every job held on the slug, not only the oldest: an action can
        # hold an own job and external goals, or several external goals,
        # at once, and each of them loses its tracker here.
        for job_id in self.jobs.job_ids_on(slug):
            if self.jobs.state_of(job_id) != "running":
                # Already terminal (or, if state_of returned None, already
                # delivered out from under us between the two calls) —
                # someone else has already said, or is about to say, the
                # true last word about this job. Nothing here may say a
                # different one.
                continue
            self._active_goals.pop(job_id, None)
            self._goal_deadlines.pop(job_id, None)
            self._pending_cancels.discard(job_id)
            self._settle_pending_cancel_answers(job_id, None)
            self._service_deadlines.pop(job_id, None)
            # No per-job liveness state to drop any more — it lives on the
            # `_ActionEntry`, which the caller destroys right after this
            # call returns; see `RosRuntime.__init__`'s note beside
            # `_server_lost_job_ids`.
            self._emit_job(job_id, slug, "lost", error=("config_changed", reason))

    # --- actions: apply, runs on the executor thread ------------------------

    def _apply_actions(
        self, actions: Mapping[str, ActionConfig], messages: Mapping[str, Any]
    ) -> List[ApplyError]:
        wanted = actions
        errors: List[ApplyError] = []

        # Same rule as datapoints: a retargeted or removed slug loses its old
        # ActionClient first, so a retarget never briefly holds two.
        for slug in list(self._actions):
            if slug not in wanted:
                self._settle_orphaned_job(
                    slug,
                    "the action configured for slug {!r} was removed".format(slug),
                )
                self._destroy_action(slug)
                continue
            existing = self._actions[slug]
            new = wanted[slug]
            if existing.ros_name != new.ros_name or existing.type_name != new.type:
                self._settle_orphaned_job(
                    slug,
                    "the action configured for slug {!r} was retargeted (ros_name or "
                    "type changed)".format(slug),
                )
                self._destroy_action(slug)

        for slug, cfg in wanted.items():
            try:
                if slug in self._actions:
                    # ros_name/type unchanged (else destroyed above) — only
                    # the message template and the declared parameters can
                    # have moved, and they only need re-validating, not a
                    # new client.
                    entry = self._actions[slug]
                    params.validate_template(
                        entry.action_class.Goal,
                        cfg.message,
                        cfg.parameters,
                        shared=messages,
                    )
                    entry.message = cfg.message
                    entry.parameters = cfg.parameters
                    entry.shared_messages = messages
                else:
                    self._create_action(slug, cfg, messages)
            except Exception as exc:  # noqa: BLE001 - one bad slug, not the whole apply
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_ACTION,
                        code=APPLY_ERROR_CODE_UNKNOWN,
                        message=str(exc),
                    )
                )
        self._settle_unreconciled_goals()
        return errors

    def _create_action(self, slug: str, cfg: ActionConfig, messages: Mapping[str, Any]) -> None:
        try:
            action_class = get_action(cfg.type)
        except Exception as exc:
            raise RuntimeError("unknown action type {!r}: {}".format(cfg.type, exc)) from exc

        # A Goal template that could never build this action's Goal is this
        # slug's error immediately — not a surprise the first time someone
        # invokes it (structural checks are the bridge's).
        params.validate_template(
            action_class.Goal,
            cfg.message,
            cfg.parameters,
            shared=messages,
        )

        client = ActionClient(self._node, action_class, cfg.ros_name)
        tracker = GoalTracker(
            self._node,
            action_class,
            cfg.ros_name,
            self._record_terminal_observation,
            on_status=self._arm_watchdog,
        )
        entry = _ActionEntry(
            ros_name=cfg.ros_name,
            type_name=cfg.type,
            action_class=action_class,
            message=cfg.message,
            parameters=cfg.parameters,
            shared_messages=messages,
            client=client,
            tracker=tracker,
        )
        self._actions[slug] = entry
        self._reconcile_persisted_goals(slug, entry)

    def _destroy_action(self, slug: str) -> None:
        entry = self._actions.pop(slug, None)
        if entry is None:
            return
        if entry.tracker is not None:
            entry.tracker.destroy(self._node)
        if entry.client is not None:
            entry.client.destroy()
