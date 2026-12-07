# SPDX-License-Identifier: Apache-2.0
"""One unit of work for the executor thread, with the instants it passed.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

import concurrent.futures
from typing import Optional

# How long the asyncio side waits for the executor thread to get around to a
# submitted unit of work. Generous: it only has to rule out a genuinely stuck
# executor, not compete with normal apply/introspect latency.
WORK_TIMEOUT_S = 10.0


class _WorkJob:
    """One unit of work for the executor thread, with the three instants
    that say where it spent its time (`time.monotonic()`): queued, taken by
    a drain, finished. `looks_at_enqueue` is `RosRuntime._work_looks` at the
    append, both read under `_work_lock`: a larger count later means a drain
    looked at the queue while this job was in it. `by_net` says the safety
    net took it (`RosRuntime._drain_by_net`), not a wake-up.

    Three clock reads and a few attribute writes per job, nothing else: what
    a job did is only ever put into words when its waiter has timed out."""

    __slots__ = ("fn", "future", "enqueued_at", "taken_at", "done_at", "looks_at_enqueue", "by_net")  # noqa: RUF023

    def __init__(self, fn, future: "concurrent.futures.Future", enqueued_at: float) -> None:
        self.fn = fn
        self.future = future
        self.enqueued_at = enqueued_at
        self.taken_at: Optional[float] = None
        self.done_at: Optional[float] = None
        self.looks_at_enqueue = 0
        self.by_net = False
