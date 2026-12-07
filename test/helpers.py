# SPDX-License-Identifier: Apache-2.0
"""Small utilities the client and runtime tests share."""

import asyncio
import contextlib
import gc
import time

from fleetless_bridge.client import BridgeClient
from fleetless_bridge.config import BridgeConfig


class TimedWs:
    """Fixed time per send, so a pump's or writer's throughput estimate is a
    known number, not whatever the machine did. Shared by
    `test_client_snapshot_budget.py` (2.0.2's per-snapshot budget) and
    `test_client_writer.py` (the `PrioritizedWriter` that supersedes it) —
    one copy, not two drifting definitions.

    `elapsed` is what each send *actually* took, because "a known number"
    is only half true: `asyncio.sleep(0.1)` is a floor, not a duration, and
    on a loaded machine it overshoots by several percent. A test that
    compares a measured rate against the nominal one is then measuring the
    machine's timer, which it cannot assert anything about — read the
    matching `elapsed` entry instead and the claim stays about the
    arithmetic under test."""

    def __init__(self, seconds_per_send: float) -> None:
        self.sent = []
        self.elapsed = []
        self._seconds = seconds_per_send

    async def send(self, payload) -> None:
        started = time.monotonic()
        await asyncio.sleep(self._seconds)
        self.elapsed.append(time.monotonic() - started)
        self.sent.append(payload)


class RecordingSleep:
    """Stands in for asyncio.sleep in the backoff: records the delay, skips the
    wait. The real timing logic still runs — only the wait is skipped, so a
    test of the 30 s cap does not take 30 s.
    """

    def __init__(self) -> None:
        self.delays = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        await asyncio.sleep(0)  # yield, so a reconnect loop stays fair


def make_client(cloud, *, token="frt_test_token", **overrides) -> BridgeClient:
    """A client pointed at `cloud`, with timeouts short enough for a test."""
    overrides.setdefault("sleep", RecordingSleep())
    overrides.setdefault("handshake_timeout", 2.0)
    overrides.setdefault("idle_timeout", 2.0)
    return BridgeClient(
        BridgeConfig(token=token, cloud_url=cloud.url),
        **overrides,
    )


async def run_until(client, condition, timeout: float = 10.0):
    """Run the client until `condition()` holds, then stop it — returns the
    StopReason, or the client's own if it stops by itself first.
    """
    task = asyncio.ensure_future(client.run())
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while not condition() and not task.done():
        if loop.time() > deadline:
            task.cancel()
            raise AssertionError("the condition never became true")
        await asyncio.sleep(0.01)
    client.stop()
    return await asyncio.wait_for(task, timeout=timeout)


def by_slug(entries):
    """Converts a list of config entries into the slug-keyed mapping
    `RosRuntime`'s five `apply_*` methods have taken since 3.0 — the wire
    itself is a mapping now (`doc.datapoints` keyed by slug, not an array).
    Entries already carry their slug, so a test can write
    `[_dp("battery"), _dp("speed")]` without repeating each slug as a dict
    key too."""
    return {entry.slug: entry for entry in entries}


#: How long `drain_until` waits in all. The bridge's heartbeat repeats
#: `running` every second, so a job that never settles never runs out the
#: per-update `timeout`; this fails it with what it last said instead of
#: hanging the suite (fleetless#1393). A bound on a failure only, so generous:
#: a passing drain takes what the job takes.
DRAIN_DEADLINE_S = 30.0

TERMINAL_STATES = ("succeeded", "failed", "cancelled", "lost")


def terminal(updates):
    """The updates among `updates` with a terminal state (jobs.py's
    `_TERMINAL_STATES`; `lost` is terminal too)."""
    return [u for u in updates if u.state in TERMINAL_STATES]


async def drain_until(rt, done, timeout=5.0):
    """Collects `rt`'s job updates until `done(updates)` holds, and returns
    them all.

    Each update may take `timeout`, the whole drain `DRAIN_DEADLINE_S` or
    `timeout` if that is longer: a caller that waits longer for a single
    update cannot mean less for all of them. Either bound running out fails
    with the same message, naming which one and the last update seen."""
    updates = []
    started = time.monotonic()
    bound = max(timeout, DRAIN_DEADLINE_S)
    while True:
        left = started + bound - time.monotonic()
        try:
            update = await asyncio.wait_for(rt.jobs.updates.get(), timeout=min(timeout, left))
        except asyncio.TimeoutError:
            last = updates[-1] if updates else None
            raise AssertionError(
                "the job updates never settled: {} after {:.1f}s of {:.0f}s; "
                "{} updates, the last {}".format(
                    "nothing new for {:g}s".format(timeout) if left > timeout else "out of time",
                    time.monotonic() - started,
                    bound,
                    len(updates),
                    "{} {!r}".format(last.job_id, last.state) if last else "none",
                )
            ) from None
        updates.append(update)
        if done(updates):
            return updates


async def drain_until_terminal(rt, timeout=5.0):
    """Drains until an update with a terminal state arrives — the point is
    a job settling, as `lost` too, rather than never settling."""
    return await drain_until(rt, lambda updates: updates[-1].state in TERMINAL_STATES, timeout)


async def drain_until_settled(rt, jobs, timeout=5.0):
    """Drains until `jobs` different jobs have each reached a terminal state,
    and returns each one's first terminal update by job id."""

    def done(updates):
        return len({u.job_id for u in terminal(updates)}) >= jobs

    return {u.job_id: u for u in reversed(terminal(await drain_until(rt, done, timeout)))}


@contextlib.contextmanager
def no_gc():
    """No garbage collection inside the block, for a test that races a
    deadline shorter than a full collection. Late in a long run, one full
    collection holds the interpreter for about 70 ms; a test that gives the
    bridge 50 ms then loses to the collector, not to the bridge, and which
    test that happens to depends on where the collections fall, which any
    change to the code moves. The bridge's own behaviour is the same either
    way. The collector is back as it was when the block ends, however it
    ends."""
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if was_enabled:
            gc.enable()
