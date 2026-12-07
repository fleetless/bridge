# SPDX-License-Identifier: Apache-2.0
"""The runtime's datapoint subscriptions: one per configured datapoint,
the sampler each runs through, and the backlog depth it answers with while
the link is down."""

from __future__ import annotations

import logging
import time
from typing import Dict, List, Mapping, Optional

from rosidl_runtime_py.utilities import get_message

from fleetless_bridge import sampling
from fleetless_bridge.protocol import (
    APPLY_ERROR_CODE_FIELD_PATH_INVALID,
    APPLY_ERROR_CODE_UNKNOWN,
    APPLY_ERROR_KIND_DATAPOINT,
    ApplyError,
    DatapointConfig,
    RetentionConfig,
)
from fleetless_bridge.runtime_entries import _Subscription
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


def _backlog_depth(retention: RetentionConfig) -> int:
    """How many samples this datapoint's disconnect buffer may hold.

    `retention.max_buffer_values` is optional on the wire and the parser
    leaves an absent one as `None` rather than picking a number for a caller
    it cannot see. This is that caller. An absent depth is `0` — the same
    "not buffered" answer the `buffer` defaulted to, and the only reading
    that does not allocate memory on a robot for a depth nobody chose.
    `retention.enabled` is a separate switch and is passed separately;
    contracts bounds a written `max_buffer_values` at `1..100_000`, so `0`
    here always means "absent", never "the developer asked for none"."""
    return retention.max_buffer_values or 0


class RuntimeSubscriptions(RuntimePart):
    """The runtime's datapoint subscriptions."""

    _connected = Forwarded("_runtime")
    _lb_active = Forwarded("_runtime")
    _lb_max_hz = Forwarded("_runtime")
    _loop = Forwarded("_runtime")
    _node = Forwarded("_runtime")
    _submit_async = Forwarded("_runtime")
    backlog = Forwarded("_runtime")
    samples = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        # The newest datapoint subscription callback, `time.monotonic()`:
        # what a stall line holds against "the executor was stuck".
        self._last_subscription_at: Optional[float] = None
        self._subscriptions: Dict[str, _Subscription] = {}

    def _destroy_all_subscriptions(self) -> None:
        for slug in list(self._subscriptions):
            self._destroy(slug)

    def _rebuild_caps(self) -> None:
        """Executor thread: every subscription's cap, against the settings
        that just changed."""
        for entry in self._subscriptions.values():
            entry.cap = self._cap_policy(entry.configured_hz, entry.keep, entry.cap)

    def _cap_policy(
        self,
        configured_hz: Optional[float],
        keep: bool,
        existing: Optional[sampling.RatePolicy] = None,
    ) -> Optional[sampling.RatePolicy]:
        """The mode's ceiling for one datapoint, or `None` where it does not
        bite: the mode is off, the datapoint says `keep`, or its own
        configured rate is already at or below the ceiling.

        Returning `None` whenever the configured rate is the smaller of the
        two is what makes the policy this does return equal to
        `min(rate_throttle_hz, datapoint_max_hz)`, which is the rate the mode
        promises for what goes live.

        A falsy `configured_hz` is "no ceiling configured" (sampling.py reads
        `None` and `0` the same way), so it never counts as slower than the
        cap — `0 <= 1.0` is arithmetically true and exactly backwards."""
        if not self._lb_active or keep:
            return None
        if configured_hz and configured_hz <= self._lb_max_hz:
            return None
        if isinstance(existing, sampling.AverageHzPolicy) and existing.hz == self._lb_max_hz:
            # The rate did not move, so neither should the credit. The client
            # rebuilds at every `hello_ok` and after every settings change,
            # including ones that change nothing, and a fresh policy starts
            # with a full credit — one extra sample per datapoint per
            # reconnect, on the link the mode exists to spare.
            return existing
        # An average, not a minimum gap: this ceiling is applied to what
        # `entry.rate` has already admitted, and a minimum gap asked about
        # such a grid settles at half the rate it was given — a 0.2 s
        # interval against arrivals every 0.18 s is never quite due, so it
        # takes every second one. See `AverageHzPolicy`.
        return sampling.AverageHzPolicy(self._lb_max_hz)

    async def apply_config(self, datapoints: Mapping[str, DatapointConfig]) -> List[ApplyError]:
        """Diffs `datapoints` — `doc.datapoints`, a mapping keyed by slug —
        against the live subscriptions. Returns an `ApplyError` for every
        slug that failed to apply; a slug not listed either succeeded or was
        unaffected."""
        return await self._submit_async(lambda: self._apply_config(datapoints))

    # --- config apply: runs on the executor thread -------------------------

    def _apply_config(self, datapoints: Mapping[str, DatapointConfig]) -> List[ApplyError]:
        wanted = datapoints
        errors: List[ApplyError] = []

        # A retargeted or removed slug loses its old subscription first, so a
        # retarget never briefly holds two subscriptions for the same slug.
        for slug in list(self._subscriptions):
            if slug not in wanted:
                self._destroy(slug)
                continue
            existing = self._subscriptions[slug]
            new = wanted[slug]
            if existing.topic != new.topic or existing.type_name != new.type:
                self._destroy(slug)

        for slug, dp in wanted.items():
            try:
                if slug in self._subscriptions:
                    # Topic and type are unchanged (else it was destroyed
                    # above) — only the sampler's parameters move.
                    self._update_sampler(slug, dp)
                else:
                    self._create(slug, dp)
            except sampling.FieldPathError as exc:
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_DATAPOINT,
                        code=APPLY_ERROR_CODE_FIELD_PATH_INVALID,
                        message=str(exc),
                    )
                )
            except Exception as exc:  # noqa: BLE001 - one bad slug, not the whole apply
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_DATAPOINT,
                        code=APPLY_ERROR_CODE_UNKNOWN,
                        message=str(exc),
                    )
                )
        return errors

    def _update_sampler(self, slug: str, dp: DatapointConfig) -> None:
        entry = self._subscriptions[slug]
        entry.field_type_str = sampling.resolve_field(entry.message_class, dp.field)
        entry.field = dp.field
        entry.scale = dp.numeric.scale
        entry.offset = dp.numeric.offset
        entry.rate = sampling.rate_policy(dp.rate_throttle_hz)
        entry.buffer_enabled = dp.retention.enabled
        entry.configured_hz = dp.rate_throttle_hz
        entry.keep = dp.low_bandwidth_keep
        entry.cap = self._cap_policy(dp.rate_throttle_hz, dp.low_bandwidth_keep)
        self.backlog.configure(slug, dp.retention.enabled, _backlog_depth(dp.retention))

    def _create(self, slug: str, dp: DatapointConfig) -> None:
        try:
            message_class = get_message(dp.type)
        except Exception as exc:
            raise RuntimeError("unknown type {!r}: {}".format(dp.type, exc)) from exc

        # Raises FieldPathError (a ValueError) if `dp.field` does not resolve
        # — surfaces as this slug's error, the others still apply.
        field_type_str = sampling.resolve_field(message_class, dp.field)

        entry = _Subscription(
            topic=dp.topic,
            type_name=dp.type,
            message_class=message_class,
            field=dp.field,
            field_type_str=field_type_str,
            scale=dp.numeric.scale,
            offset=dp.numeric.offset,
            rate=sampling.rate_policy(dp.rate_throttle_hz),
            buffer_enabled=dp.retention.enabled,
            configured_hz=dp.rate_throttle_hz,
            keep=dp.low_bandwidth_keep,
            cap=self._cap_policy(dp.rate_throttle_hz, dp.low_bandwidth_keep),
        )

        def callback(msg, slug=slug):
            self._on_message(slug, msg)

        entry.handle = self._node.create_subscription(message_class, dp.topic, callback, 10)
        self._subscriptions[slug] = entry
        self.backlog.configure(slug, dp.retention.enabled, _backlog_depth(dp.retention))

    def _destroy(self, slug: str) -> None:
        entry = self._subscriptions.pop(slug, None)
        if entry is not None and entry.handle is not None:
            self._node.destroy_subscription(entry.handle)
        self.backlog.remove(slug)

    # --- sampling: runs on the executor thread, as a subscription callback -

    def _on_message(self, slug: str, msg) -> None:
        # The executor is serving subscriptions: what a work-queue stall line
        # holds against "the executor was stuck" (`_classify_stall`).
        self._last_subscription_at = time.monotonic()
        # The capture instant, read before any conversion work — this is the
        # bridge capture time the wire protocol promises.
        timestamp_ms = sampling.capture_timestamp_ms()

        entry = self._subscriptions.get(slug)
        if entry is None:
            return  # torn down between message arrival and callback dispatch

        try:
            raw = sampling.extract_value(msg, entry.field)
            value = sampling.value_to_json(raw, entry.field_type_str)
            value = sampling.apply_scale_offset(value, entry.scale, entry.offset)
        except Exception:  # noqa: BLE001 - one malformed sample must not kill the subscription
            log.exception("Could not convert a sample for slug %r", slug)
            return

        now = time.monotonic()
        # **`entry.rate` is the one gate on the record, in every mode.** A
        # live send is part of what the cloud ends up holding, so it spends
        # the same `rate_throttle_hz` budget the backfill does. Deciding the
        # two separately makes the sets disjoint rather than nested and their
        # union larger than the configuration states — with a 50 Hz source,
        # 6 Hz configured and a 5 Hz ceiling, a 10 Hz record against a 6 Hz
        # budget. That direction is the expensive one: a bounded
        # `max_buffer_values` ring evicts real history sooner, and the
        # backfill after recovery is bigger than the link the mode exists to
        # spare can carry.
        if not entry.rate.should_send(value, now):
            return

        sample = sampling.Sample(slug, value, timestamp_ms)
        if self._connected:
            if entry.cap is not None and not entry.cap.should_send(value, now):
                # Low-bandwidth mode: recorded, but parked rather than sent.
                # The cap is `min(rate_throttle_hz, datapoint_max_hz)` —
                # `_cap_policy` returns `None` in every case where the
                # configured rate is the smaller of the two — and it is an
                # average rather than a minimum gap, because a minimum gap
                # asked about the grid `entry.rate` just produced settles at
                # half the rate it was given.
                if entry.buffer_enabled:
                    self.backlog.push(slug, sample)
                return
            # Live: someone is actually connected to receive it right now.
            self.samples.put_threadsafe(self._loop, sample)
        elif entry.buffer_enabled:
            # Disconnected and buffered: held for backfill on reconnect.
            self.backlog.push(slug, sample)
