# SPDX-License-Identifier: Apache-2.0
"""Service clients, a call through one, and the deadline of each call."""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple

from rosidl_runtime_py.utilities import get_service

from fleetless_bridge import params, sampling
from fleetless_bridge.protocol import (
    APPLY_ERROR_CODE_UNKNOWN,
    APPLY_ERROR_KIND_SERVICE,
    ApplyError,
    ServiceConfig,
)
from fleetless_bridge.runtime_entries import _ServiceEntry
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


class RuntimeServices(RuntimePart):
    """The runtime's service clients and calls."""

    _arm_watchdog = Forwarded("_runtime._goal_watch_part")
    _emit_job = Forwarded("_runtime._job_part")
    _node = Forwarded("_runtime")
    _settle_orphaned_job = Forwarded("_runtime._action_part")
    _submit_async = Forwarded("_runtime")
    jobs = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        self._services: Dict[str, _ServiceEntry] = {}
        # job_id -> (slug, deadline, patience_s, call_future) for a service
        # call whose ROS response has not arrived yet (2n) — same shape and
        # same watchdog cadence as `_goal_deadlines`, but a different power:
        # a service call has no accept/execute split to bound only the first
        # half of, so this bounds the *whole* call, and on timeout
        # `_check_service_timeouts` calls `entry.client.remove_pending_request
        # (call_future)` — rclpy's own documented way to guarantee a future
        # never receives its response and never runs its done callback. That
        # is stronger than what the action path can do: `_goal_deadlines`
        # can only *report* a timeout early while `_on_goal_response` may
        # still fire later for real (the `late`/`_timed_out_job_ids` dance
        # exists to handle that). A service timeout, once declared, cannot
        # be contradicted afterward — there is no "late" case to guard here.
        self._service_deadlines: Dict[str, Tuple[str, float, float, Any]] = {}

    def _destroy_all_services(self) -> None:
        for slug in list(self._services):
            self._destroy_service(slug)

    async def apply_services(
        self,
        services: Mapping[str, ServiceConfig],
        messages: Optional[Mapping[str, Any]] = None,
    ) -> List[ApplyError]:
        """Diffs `services` against the live service clients, the same shape
        as `apply_actions`, `messages` included."""
        return await self._submit_async(lambda: self._apply_services(services, messages or {}))

    # --- services: apply, runs on the executor thread ------------------------

    def _apply_services(
        self, services: Mapping[str, ServiceConfig], messages: Mapping[str, Any]
    ) -> List[ApplyError]:
        wanted = services
        errors: List[ApplyError] = []

        for slug in list(self._services):
            if slug not in wanted:
                self._settle_orphaned_job(
                    slug,
                    "the service configured for slug {!r} was removed".format(slug),
                )
                self._destroy_service(slug)
                continue
            existing = self._services[slug]
            new = wanted[slug]
            if existing.ros_name != new.ros_name or existing.type_name != new.type:
                self._settle_orphaned_job(
                    slug,
                    "the service configured for slug {!r} was retargeted (ros_name or "
                    "type changed)".format(slug),
                )
                self._destroy_service(slug)

        for slug, cfg in wanted.items():
            try:
                if slug in self._services:
                    entry = self._services[slug]
                    params.validate_template(
                        entry.service_class.Request,
                        cfg.message,
                        cfg.parameters,
                        shared=messages,
                    )
                    entry.message = cfg.message
                    entry.parameters = cfg.parameters
                    entry.shared_messages = messages
                else:
                    self._create_service(slug, cfg, messages)
            except Exception as exc:  # noqa: BLE001 - one bad slug, not the whole apply
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_SERVICE,
                        code=APPLY_ERROR_CODE_UNKNOWN,
                        message=str(exc),
                    )
                )
        return errors

    def _create_service(self, slug: str, cfg: ServiceConfig, messages: Mapping[str, Any]) -> None:
        try:
            service_class = get_service(cfg.type)
        except Exception as exc:
            raise RuntimeError("unknown service type {!r}: {}".format(cfg.type, exc)) from exc

        # A Request template that could never build this service's Request
        # is this slug's error immediately, same reasoning as an action's
        # Goal.
        params.validate_template(
            service_class.Request,
            cfg.message,
            cfg.parameters,
            shared=messages,
        )

        client = self._node.create_client(service_class, cfg.ros_name)
        self._services[slug] = _ServiceEntry(
            ros_name=cfg.ros_name,
            type_name=cfg.type,
            service_class=service_class,
            message=cfg.message,
            parameters=cfg.parameters,
            shared_messages=messages,
            client=client,
        )

    def _destroy_service(self, slug: str) -> None:
        entry = self._services.pop(slug, None)
        if entry is not None and entry.client is not None:
            self._node.destroy_client(entry.client)

    def _invoke_service(self, job_id: str, slug: str, params_dict: dict, patience_ms: int) -> None:
        existing_job_id = self.jobs.running_job_id(slug)
        if existing_job_id is not None:
            if existing_job_id == job_id:
                return  # a redelivered invoke for the job already in flight
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=("busy", "slug {!r} already has a running job".format(slug)),
            )
            return

        entry = self._services[slug]
        if not entry.client.service_is_ready():
            # A non-blocking check, deliberately: waiting here would stall
            # the one executor thread every other slug also depends on.
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=("service_unavailable", "the ROS service is not available"),
            )
            return

        try:
            request = params.build_from_template(
                entry.service_class.Request,
                entry.message,
                entry.parameters,
                params_dict,
                shared=entry.shared_messages,
            )
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            self._emit_job(job_id, slug, "failed", error=("parameter_invalid", str(exc)))
            return

        self.jobs.start(job_id, slug, "service")
        self._emit_job(job_id, slug, "running")

        call_future = entry.client.call_async(request)
        # Armed before the response can possibly arrive, same reasoning as
        # `_invoke_action`'s `_goal_deadlines`: a service that never
        # answers must not wedge this slug forever (2n). Cleared in
        # `_on_service_result` the moment a real answer arrives, whichever
        # side wins the race with `_check_service_timeouts`.
        patience_s = patience_ms / 1000.0
        self._service_deadlines[job_id] = (
            slug,
            time.monotonic() + patience_s,
            patience_s,
            call_future,
        )
        self._arm_watchdog()
        call_future.add_done_callback(
            lambda fut, job_id=job_id, slug=slug: self._on_service_result(job_id, slug, fut)
        )

    def _on_service_result(self, job_id: str, slug: str, future) -> None:
        # Popped unconditionally, mirroring `_on_goal_response` — whatever
        # this callback turns out to be, the deadline it was guarding is
        # resolved. Unlike the action path there is no "late" branch to
        # consider here: `_check_service_timeouts` only ever declares a
        # timeout after calling `remove_pending_request`, which rclpy
        # documents as preventing this very callback from running at all —
        # so if this method is running, the timeout path did not already
        # fire for this job_id, and popping is pure bookkeeping, not a race
        # to adjudicate.
        self._service_deadlines.pop(job_id, None)
        try:
            response = future.result()
        except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
            self._emit_job(job_id, slug, "failed", error=("result_failed", str(exc)))
            return
        # A service call has no notion of feedback or progress, and no
        # platform-level "failed" outcome — a response-shaped `success` field
        # (e.g. std_srvs/Trigger) is domain data the caller reads themselves,
        # not something the bridge reinterprets as a job state.
        self._emit_job(job_id, slug, "succeeded", result=sampling.message_to_json(response))

    def _check_service_timeouts(self) -> None:
        """A service call still waiting on `_service_deadlines` past its
        deadline gets reported `failed`/`service_timeout` (2n) — and,
        first, has its `call_future` abandoned via `remove_pending_request`,
        rclpy's own public, documented way to guarantee that future never
        receives a response and never runs its done callback
        (`/opt/ros/<distro>/.../rclpy/client.py::Client.remove_pending_request`,
        present in rclpy on every distribution this package builds for).
        That is what makes this safe to declare *final*, unlike
        `_check_goal_timeouts`: there is no later, contradicting callback
        possible once this has run, so there is no `_timed_out_job_ids`-style
        set to consult here.

        `entry is None` (the service was retargeted/removed from under this
        call) should not be reachable — `_settle_orphaned_job` pops this
        job's deadline entry before destroying the client — but is handled
        rather than trusted, since a future that is never abandoned would
        otherwise pin this job's slot in `_service_deadlines` forever."""
        now = time.monotonic()
        for job_id, (slug, deadline, patience_s, call_future) in list(
            self._service_deadlines.items()
        ):
            if now < deadline:
                continue
            del self._service_deadlines[job_id]
            entry = self._services.get(slug)
            if entry is not None:
                entry.client.remove_pending_request(call_future)
            else:
                log.warning(
                    "Service timeout for job %r (slug %r): no service entry to abandon "
                    "the call on — the slug was retargeted or removed without settling "
                    "this deadline first",
                    job_id,
                    slug,
                )
            self._emit_job(
                job_id,
                slug,
                "failed",
                error=(
                    "service_timeout",
                    "the service did not respond within {:.0f}s".format(patience_s),
                ),
            )
