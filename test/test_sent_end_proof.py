# SPDX-License-Identifier: Apache-2.0
"""A sent end is kept until its link is proved (fleetless/fleetless#1487).

`ws.send()` succeeds into a link that died silently: the kernel buffers the
write, and the bridge notices only after the idle timeout. Before this, a
terminal `job_update` sent in that window counted as delivered, its
persisted goal mapping was dropped, and the cloud, which never got it,
settled the job `lost`. Now the end is held until a frame arrives late
enough after the send to prove the link, and sent again first on the next
session when none does. The slug is free at once either way.

Client-level, against the fake cloud with a real `JobManager` (rclpy-free);
the restart and `job_query` halves are in test_goal_end_across_restart.py."""

import asyncio
import dataclasses

from fake_cloud import FakeCloud, sequence
from helpers import make_client, run_until
from test_client_datapoints import FakeRos

from fleetless_bridge import jobs as jobs_module
from fleetless_bridge.jobs import JobManager, JobUpdate
from fleetless_bridge.protocol import BRIDGE_FRAME_MAX_BYTES

JOB = "00000000-0000-4000-8000-0000000014e8"
SLUG = "count"


def _end():
    return JobUpdate(
        job_id=JOB,
        slug=SLUG,
        state="failed",
        timestamp_ms=1786400000000,
        result={"sequence": [0, 1]},
        error=("action_failed", "The action server aborted the goal."),
    )


def _ros_with_real_jobs():
    fake_ros = FakeRos()
    fake_ros.jobs = JobManager()
    retired = []
    fake_ros.jobs.on_finished = retired.append
    fake_ros.jobs.start(JOB, SLUG, "action")
    return fake_ros, retired


def test_an_end_sent_into_a_silently_dead_link_goes_out_again_on_the_next_session():
    fake_ros, retired = _ros_with_real_jobs()
    box = {}

    async def first_connection(session):
        await session.recv_hello()
        await session.accept()
        fake_ros.jobs.emit(asyncio.get_event_loop(), _end())
        box["first"] = await session.recv_job_update()
        await asyncio.sleep(0.05)
        box["slug_free_after_send"] = fake_ros.jobs.running_job_id(SLUG) is None
        # The link is dead from here: the cloud says nothing more, and the
        # bridge gives up after its idle timeout.
        await asyncio.sleep(1.5)

    async def second_connection(session):
        box["hello"] = await session.recv_hello()
        box["retired_at_reconnect"] = list(retired)
        await session.accept()
        box["again"] = await session.recv_job_update()
        await session.drain()

    async def scenario():
        async with FakeCloud(sequence(first_connection, second_connection)) as cloud:
            client = make_client(cloud, ros=fake_ros, idle_timeout=0.5)
            await run_until(client, lambda: "again" in box)

    asyncio.run(scenario())
    assert box["first"]["job_id"] == JOB
    assert box["slug_free_after_send"]
    # Not proved, so the persisted mapping was not dropped...
    assert box["retired_at_reconnect"] == []
    # ...and the same end goes out again, first, on the next session.
    assert box["again"]["job_id"] == JOB
    assert box["again"]["state"] == "failed"
    assert box["again"]["result"] == {"sequence": [0, 1]}


def test_an_end_whose_link_stays_alive_is_confirmed_and_not_sent_again(monkeypatch):
    monkeypatch.setattr(jobs_module, "SENT_END_PROOF_MARGIN_S", 0.2)
    fake_ros, retired = _ros_with_real_jobs()
    box = {}

    async def first_connection(session):
        await session.recv_hello()
        await session.accept()
        fake_ros.jobs.emit(asyncio.get_event_loop(), _end())
        await session.recv_job_update()
        await asyncio.sleep(0.05)
        box["retired_right_after_send"] = list(retired)
        # The cloud keeps pinging past idle timeout + margin (0.5 + 0.2 s).
        for tick in range(12):
            await session.ping(tick)
            await asyncio.sleep(0.1)
        box["retired_after_proof"] = list(retired)
        await session.close(1000)

    async def second_connection(session):
        await session.recv_hello()
        await session.accept()
        try:
            box["again"] = await asyncio.wait_for(session.recv_job_update(), timeout=0.5)
        except asyncio.TimeoutError:
            box["again"] = None
        box["done"] = True
        await session.drain()

    async def scenario():
        async with FakeCloud(sequence(first_connection, second_connection)) as cloud:
            client = make_client(cloud, ros=fake_ros, idle_timeout=0.5)
            await run_until(client, lambda: "done" in box)

    asyncio.run(scenario())
    assert box["retired_right_after_send"] == []
    assert box["retired_after_proof"] == [JOB]
    assert box["again"] is None
    assert fake_ros.jobs.sent_end_of(JOB) is None


def test_an_end_the_writer_refuses_is_confirmed_at_once_and_not_sent_again():
    """A frame over the limit (only an absurd `error.details` gets one past
    `fit_job_update`) is refused by the writer. Holding it would send the
    same refused frame on every session, so it is confirmed at once: the
    mapping goes, and the next session sends nothing (review r-1487-d2)."""
    fake_ros, retired = _ros_with_real_jobs()
    refused = dataclasses.replace(_end(), details="x" * (BRIDGE_FRAME_MAX_BYTES + 1))
    box = {}

    async def first_connection(session):
        await session.recv_hello()
        await session.accept()
        fake_ros.jobs.emit(asyncio.get_event_loop(), refused)
        deadline = asyncio.get_event_loop().time() + 2.0
        while not retired and asyncio.get_event_loop().time() < deadline:
            await asyncio.sleep(0.02)
        box["retired"] = list(retired)
        box["held"] = fake_ros.jobs.sent_end_of(JOB)
        await session.close(1000)

    async def second_connection(session):
        await session.recv_hello()
        await session.accept()
        try:
            box["again"] = await asyncio.wait_for(session.recv_job_update(), timeout=0.5)
        except asyncio.TimeoutError:
            box["again"] = None
        box["done"] = True
        await session.drain()

    async def scenario():
        async with FakeCloud(sequence(first_connection, second_connection)) as cloud:
            client = make_client(cloud, ros=fake_ros, idle_timeout=0.5)
            await run_until(client, lambda: "done" in box)

    asyncio.run(scenario())
    assert box["retired"] == [JOB]
    assert box["held"] is None
    assert box["again"] is None
