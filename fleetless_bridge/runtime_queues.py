# SPDX-License-Identifier: Apache-2.0
"""The bounded handoffs from ROS callbacks to the client's send loop: datapoint
samples, camera states and the disconnect backlog.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

import asyncio
import threading
from collections import deque
from typing import Any, Callable, Deque, Dict, Optional, Tuple

from fleetless_bridge import sampling
from fleetless_bridge.protocol import CAMERA_STATE_CAUSE_SOURCE
from fleetless_bridge.runtime_cameras import CameraStateUpdate

DEFAULT_SAMPLE_QUEUE_SIZE = 1000


class SampleQueue:
    """The bounded, drop-oldest handoff from ROS callbacks to the client's
    send loop. `put_threadsafe` is the only method callable off the event
    loop thread; everything else assumes the caller already is on it.

    `on_put` is an optional zero-argument callback fired on the event loop
    thread whenever something lands here — `client.py` points it at its
    `PrioritizedWriter.wake` so the writer re-scans immediately instead of
    waiting out its idle tick. A settable attribute rather than a
    constructor-injected dependency because the writer does not exist yet
    when `RosRuntime` builds this queue, and deliberately a *callback*
    rather than an import: nothing in ros_runtime.py knows the writer
    exists, which is what keeps the ROS side testable without one."""

    def __init__(
        self,
        maxsize: int = DEFAULT_SAMPLE_QUEUE_SIZE,
        on_put: Optional[Callable[[], None]] = None,
    ) -> None:
        self._queue: "asyncio.Queue[sampling.Sample]" = asyncio.Queue(maxsize=maxsize)
        self._dropped = 0
        self.on_put = on_put

    def put_threadsafe(self, loop: asyncio.AbstractEventLoop, sample: sampling.Sample) -> None:
        loop.call_soon_threadsafe(self._put_dropping_oldest, sample)

    def _put_dropping_oldest(self, sample: sampling.Sample) -> None:
        if self._queue.full():
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:  # pragma: no cover - full() just said otherwise
                pass
            else:
                self._dropped += 1
        self._queue.put_nowait(sample)
        if self.on_put is not None:
            self.on_put()

    async def get(self) -> sampling.Sample:
        return await self._queue.get()

    def try_get(self) -> Optional[sampling.Sample]:
        """Non-blocking: `None` if nothing is live right now. The outgoing
        pump uses this to check "is a live sample immediately ready" before
        ever considering a backfill item — live always wins the race, it is
        never made to wait its turn behind a backlog."""
        try:
            return self._queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    def drain_drop_count(self) -> int:
        """Read-and-reset — the client calls this once per reconnect, so a
        long-running drop streak is reported as one number, not a log line
        per sample."""
        count, self._dropped = self._dropped, 0
        return count


class CameraStateQueue:
    """Latest-per-slug handoff for outgoing `bridgeCameraState` updates —
    except for the ones that answer a command, which are never coalesced.

    Replaces the unbounded `asyncio.Queue` this used to be — the one queue
    in this package that was a defect rather than a deliberate trade, fixed
    here by going latest-per-slug.
    A camera whose source keeps failing and recovering produces a state
    transition per flap; with the writer busy on a weak link, an unbounded
    queue grows one entry per flap and then delivers a *replay* of states
    that stopped being true minutes ago.

    So an unsolicited state is a **level**, and only the latest one per
    slug is worth queueing: a superseded level has no value once a newer
    one exists, the same reasoning `camera.LatestFrameHolder` uses one
    level up the camera pipeline. What that costs, stated rather than
    implied: an intermediate transition is genuinely lost, not summarized.
    The cloud's copy converges on the truth as soon as the freshest entry
    lands, which is what makes that acceptable for a level.

    A state carrying a `request_id` is not a level — it is the **answer to
    a command** (the pairing rule: the cloud sends `camera_start` /
    `camera_stop` with a `request_id` and waits for exactly one state
    echoing it). Coalescing one away leaves an operator's command
    permanently unanswered, which is not a stale reading the next update
    corrects; it is a reply that never comes. Found by
    `test_stop_live_stops_the_publisher_and_reports_publishing_false`,
    where a start and an immediate stop queued `(front, True, req-1)` and
    `(front, False, None)` and a pure latest-per-slug rule delivered only
    the second. So a request-answering update takes its own position in
    the queue, coalesces nothing and is coalesced by nothing.

    That is exactly the split `JobUpdateQueue` (jobs.py) already makes —
    terminal updates drop-nothing, non-terminal ones latest-per-job — and
    this class borrows its structure too: `_order` holds either a
    request-answering `CameraStateUpdate` directly or a key standing for
    "the latest unsolicited update of this kind for this slug is in
    `_pending`" (see `put` for the two kinds). The bound the design asked
    for is unaffected: a flapping source reports `cause='source'` with
    `request_id=None` by construction, so the unbounded-growth case is
    precisely the coalesced one, and the uncoalesced remainder is bounded
    by how many commands the cloud has outstanding.

    Insertion order is preserved: a coalesced update replaces its
    predecessor **in place** rather than jumping the queue, so a slug that
    keeps flapping cannot starve another slug's pending state.

    **Threading.** `put` is event-loop-thread only; anything on the
    executor thread calls `put_threadsafe(loop, update)` instead, the same
    split `SampleQueue` and `JobUpdateQueue` already use. This is not
    stylistic: `put` and `try_get` are multi-statement read-modify-writes
    over `_order`/`_pending` with no lock, and the interleavings are not
    theoretical. A `try_get` that pops a slug marker between `put`'s
    `_order.append(slug)` and its `_pending[slug] = update` raises
    `KeyError` out of the writer's `try_next`, which the writer answers by
    closing the socket; two concurrent `put`s that both see "not pending"
    append two markers for one entry, and the second `_pending.pop` fails
    the same way. The `on_put` hook is the other half: it ends in
    `asyncio.Event.set()`, which does not wake the selector when called
    off the loop thread, so a wake fired from the executor could be lost
    outright. Marshalling through `call_soon_threadsafe` fixes both at
    once — every mutation, and every `on_put`, runs on the loop thread.

    `on_put` is the same optional wake hook `SampleQueue` documents.

    **Residual, stated rather than implied.** The bound is real for the
    case it was built for — a flapping source reports `cause='source'`
    with `request_id=None`, so its growth is exactly the coalesced case.
    It does **not** hold against a cloud that loops `camera_start` on a
    slug this bridge has no camera for: `start_live`'s unknown-slug branch
    answers every one of those with an uncoalescible `request_id`-bearing
    state, and nothing here caps that. Deliberate, twice over: suppressing
    the answer would break the pairing rule (the cloud is waiting for
    exactly that frame, and a dropped one never comes), and the defence
    that actually applies lives on the cloud, which enforces that a slug
    is a granted camera before ever minting a token — this branch
    is the fallback for a race it lost, not a steady state. Backpressure
    on inbound frames is deliberately out of scope here; if
    that changes, this is where it would be felt."""

    def __init__(self, on_put: Optional[Callable[[], None]] = None) -> None:
        self._order: Deque[Any] = deque()
        self._pending: Dict[Tuple[str, bool], "CameraStateUpdate"] = {}
        self.on_put = on_put

    def put_threadsafe(self, loop: asyncio.AbstractEventLoop, update: "CameraStateUpdate") -> None:
        """The only method callable off the event loop thread — see the
        class docstring for the two races this closes."""
        loop.call_soon_threadsafe(self.put, update)

    def put(self, update: "CameraStateUpdate") -> None:
        if update.request_id is not None:
            self._order.append(update)
        else:
            # Two levels per slug, not one: what the source is doing
            # (`cause: source`) and what became of publishing (`live_lost`,
            # `config_change`). The cloud keeps them as two facets of the
            # camera's health, and only `live_lost` ends its sessions. A
            # stream that ends because the source turned unusable reports
            # both in the same moment; one slot for the two would deliver
            # whichever was queued last and lose the other fact.
            key = (update.slug, update.cause == CAMERA_STATE_CAUSE_SOURCE)
            if key not in self._pending:
                self._order.append(key)
            # Otherwise coalesced, not queued: the position this level
            # already holds is kept, only the payload it resolves to is
            # replaced.
            self._pending[key] = update
        if self.on_put is not None:
            self.on_put()

    def try_get(self) -> Optional["CameraStateUpdate"]:
        """Non-blocking: `None` when nothing is pending. The only accessor
        — there is no awaitable `get()`, because the one consumer is the
        writer's tier scan, which must never block on one source while a
        higher tier waits."""
        if not self._order:
            return None
        item = self._order.popleft()
        if isinstance(item, tuple):
            return self._pending.pop(item)
        return item


class BacklogStore:
    """Per-slug, bounded, drop-oldest backlog for datapoints configured with
    `retention.enabled` — filled while disconnected, and while connected for
    a sample low-bandwidth mode's ceiling held back (the
    subscription callback checks `buffer_enabled` and `RosRuntime._connected`
    before ever pushing here; an unbuffered datapoint never reaches this
    class at all, which is what makes its "gap" honest rather than merely
    unlucky). Drained once reconnected by the prioritized writer's tier-4
    source, which only gets a turn when every higher tier is empty — the
    50 ms floor between backfill sends that used to pace this is retired,
    because strict tier order does its job structurally (see
    `client.py`'s `_TIER_BACKFILL`). This class only holds the backlog and
    answers "is there anything"; it does not know or care about send
    ordering or connection state itself.

    A `Lock` guards every method: `configure`/`push` run on the executor
    thread (from config-apply and the subscription callback), `pop_any`/
    `has_pending` run on the asyncio side (the outgoing pump) — the same
    cross-thread shape `JobManager` has, for the same reason."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._backlogs: Dict[str, Deque[sampling.Sample]] = {}
        self._enabled: Dict[str, bool] = {}
        self._max_values: Dict[str, int] = {}

    def configure(self, slug: str, enabled: bool, max_values: int) -> None:
        """Called whenever a datapoint's config is (re)applied. Shrinking
        `max_values` below what is already buffered drops the oldest
        overflow immediately, the same rule `push` uses one at a time.

        **Switching `enabled` off empties the slug's backlog at once.** The
        same switch tells the cloud to stop storing the datapoint, so every
        sample still held here would be backfilled over the link, often a
        phone's, only to be thrown away on arrival. Switching it back on
        starts from empty."""
        with self._lock:
            self._enabled[slug] = enabled
            self._max_values[slug] = max_values
            backlog = self._backlogs.setdefault(slug, deque())
            if not enabled:
                backlog.clear()
            while len(backlog) > max_values:
                backlog.popleft()

    def remove(self, slug: str) -> None:
        with self._lock:
            self._backlogs.pop(slug, None)
            self._enabled.pop(slug, None)
            self._max_values.pop(slug, None)

    def push(self, slug: str, sample: sampling.Sample) -> None:
        with self._lock:
            if not self._enabled.get(slug, False):
                return  # unbuffered — the caller should not even reach here, but be sure
            max_values = self._max_values.get(slug, 0)
            if max_values <= 0:
                return
            backlog = self._backlogs.setdefault(slug, deque())
            if len(backlog) >= max_values:
                backlog.popleft()
            backlog.append(sample)

    def has_pending(self) -> bool:
        with self._lock:
            return any(self._backlogs.values())

    def pop_any(self) -> Optional[sampling.Sample]:
        """One sample from the first non-empty per-slug backlog. No
        ordering guarantee *across* slugs is promised (nothing promises an
        interleaving order between datapoints) — only within one
        slug's own backlog, which is FIFO by construction."""
        with self._lock:
            for backlog in self._backlogs.values():
                if backlog:
                    return backlog.popleft()
            return None
