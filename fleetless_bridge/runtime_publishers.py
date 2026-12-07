# SPDX-License-Identifier: Apache-2.0
"""Publishers the cloud may publish through, and the refusal of a
message the failsafe holds back."""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Mapping, Optional

from rosidl_runtime_py.utilities import get_message

from fleetless_bridge import params
from fleetless_bridge.protocol import (
    APPLY_ERROR_CODE_UNKNOWN,
    APPLY_ERROR_KIND_PUBLISHER,
    ApplyError,
    PublisherConfig,
)
from fleetless_bridge.runtime_entries import _PublisherEntry
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


class RuntimePublishers(RuntimePart):
    """The runtime's publishers."""

    _failsafe = Forwarded("_runtime")
    _submit_async = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        self._publish_refusal_logged_at: Dict[str, float] = {}
        self._publishers: Dict[str, _PublisherEntry] = {}

    def _destroy_all_publishers(self) -> None:
        for slug in list(self._publishers):
            self._destroy_publisher(slug)

    async def apply_publishers(
        self,
        publishers: Mapping[str, PublisherConfig],
        messages: Optional[Mapping[str, Any]] = None,
    ) -> List[ApplyError]:
        """Diffs `publishers` against the live rclpy Publishers. Both the
               publish template and the failsafe are validated structurally here
        — a failsafe that cannot be built, or that still holds a
               placeholder nothing will ever fill, is caught now, not the first time
               the timer needs to fire it."""
        return await self._submit_async(lambda: self._apply_publishers(publishers, messages or {}))

    async def publish(self, slug: str, message_dict: dict) -> None:
        """Publishes a client's message on a configured publisher. No job
        is involved: a publish has no id, no lifecycle and no
        reply on the wire — it either lands on the topic or it does not, and
        a build failure is only ever a local log line, since there is
        nothing to report it back on. Also marks the publisher active for
        the failsafe timer."""
        await self._submit_async(lambda: self._publish(slug, message_dict))

    # --- publishers: apply + publish, run on the executor thread -------------

    def _apply_publishers(
        self, publishers: Mapping[str, PublisherConfig], messages: Mapping[str, Any]
    ) -> List[ApplyError]:
        wanted = publishers
        errors: List[ApplyError] = []

        for slug in list(self._publishers):
            if slug not in wanted:
                self._destroy_publisher(slug)
                continue
            existing = self._publishers[slug]
            new = wanted[slug]
            if existing.topic != new.topic or existing.type_name != new.type:
                self._destroy_publisher(slug)

        for slug, cfg in wanted.items():
            try:
                if slug in self._publishers:
                    entry = self._publishers[slug]
                    params.validate_template(
                        entry.message_class,
                        cfg.message,
                        cfg.parameters,
                        shared=messages,
                    )
                    failsafe_body = params.resolve_failsafe_body(
                        entry.message_class,
                        cfg.failsafe.message,
                        shared=messages,
                    )
                    entry.message = cfg.message
                    entry.parameters = cfg.parameters
                    entry.shared_messages = messages
                    entry.failsafe_body = failsafe_body
                    entry.timeout_ms = cfg.failsafe.timeout_ms
                    entry.quiet_timeout_ms = cfg.quiet_timeout_ms
                    # A changed body or `timeout_ms` re-arms in the process:
                    # a pending deadline is recomputed from the last publish.
                    self._failsafe.arm(
                        slug, entry.topic, entry.type_name, failsafe_body, entry.timeout_ms
                    )
                else:
                    self._create_publisher(slug, cfg, messages)
            except Exception as exc:  # noqa: BLE001 - one bad slug, not the whole apply
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_PUBLISHER,
                        code=APPLY_ERROR_CODE_UNKNOWN,
                        message=str(exc),
                    )
                )
        return errors

    def _create_publisher(
        self, slug: str, cfg: PublisherConfig, messages: Mapping[str, Any]
    ) -> None:
        try:
            message_class = get_message(cfg.type)
        except Exception as exc:
            raise RuntimeError("unknown message type {!r}: {}".format(cfg.type, exc)) from exc

        # Both structural checks the bridge owns: the publish
        # template must be able to build this message type at all, and the
        # failsafe must resolve to a placeholder-free body that builds —
        # caught here, not the first time the timer needs to fire it, which
        # is the worst possible moment to discover it does not.
        params.validate_template(message_class, cfg.message, cfg.parameters, shared=messages)
        failsafe_body = params.resolve_failsafe_body(
            message_class,
            cfg.failsafe.message,
            shared=messages,
        )

        # The writer itself is the failsafe process's: one writer per topic,
        # so the failsafe lands after every command before it.
        self._failsafe.arm(slug, cfg.topic, cfg.type, failsafe_body, cfg.failsafe.timeout_ms)
        self._publishers[slug] = _PublisherEntry(
            topic=cfg.topic,
            type_name=cfg.type,
            message_class=message_class,
            message=cfg.message,
            parameters=cfg.parameters,
            shared_messages=messages,
            failsafe_body=failsafe_body,
            timeout_ms=cfg.failsafe.timeout_ms,
            quiet_timeout_ms=cfg.quiet_timeout_ms,
        )

    def _destroy_publisher(self, slug: str) -> None:
        """Tears down a publisher: on removal, on a retarget (a destroy
        followed by a create under the new topic or type), and in `stop()`.
        An *armed* publisher (driven, and its failsafe not sent since) is
        about to lose the only thing that could ever stop it, so the failsafe
        process sends one last failsafe, and keeps the writer until its
        readers acknowledged it (`PARTING_FAILSAFE_ACK_TIMEOUT_S`). A
        publisher nobody used gets no parting shot: nothing was promised."""
        entry = self._publishers.pop(slug, None)
        if entry is None:
            return
        self._publish_refusal_logged_at.pop(slug, None)
        self._failsafe.disarm(slug)

    def _publish(self, slug: str, message_dict: dict) -> None:
        entry = self._publishers.get(slug)
        if entry is None:
            log.warning("publish for unconfigured publisher slug %r ignored", slug)
            return
        try:
            msg = params.build_from_template(
                entry.message_class,
                entry.message,
                entry.parameters,
                message_dict,
                shared=entry.shared_messages,
            )
        except Exception:  # noqa: BLE001 - nothing to report to; log and move on
            log.exception("Could not build a message for publisher slug %r", slug)
            return
        # The failsafe process publishes it on the topic's one writer, and
        # that publish re-arms the failsafe there. Refused while the watchdog
        # is not `ok`: fail closed.
        if not self._failsafe.publish(slug, msg):
            now = time.monotonic()
            if now - self._publish_refusal_logged_at.get(slug, -1e9) >= 1.0:
                self._publish_refusal_logged_at[slug] = now
                log.warning(
                    "Publisher slug %r: publish refused — the failsafe watchdog is %s",
                    slug,
                    self._failsafe.state,
                )
            return
        entry.last_activity_at = time.monotonic()
