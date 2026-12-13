# SPDX-License-Identifier: Apache-2.0
"""A live start and the cloud session that asked for it, on a real node
(fleetless/fleetless#1247, fleetless/fleetless#1485).

The rest of the start-and-session cases are in `test_ros_runtime.py`, whose
stand-in publisher these use.
"""

import asyncio

from helpers import by_slug
from test_ros_runtime import _camera_cfg, _fake_live_factory, _FakeLivePublisher, run

from fleetless_bridge.runtime_seams import inside


def test_a_start_spawned_as_its_session_ends_does_not_commit_after_it():
    """The client spawns `start_live` as it reads the `camera_start`, and the
    read that ends the session can reach `stop_all_live` before the spawned
    start's first step. Before the fix the start read the session then, took
    the next one for its own and committed with no session to stop it: the
    next session's `camera_start` found the slug "already live"."""
    _FakeLivePublisher.instances.clear()

    async def body(rt):
        await rt.apply_cameras(by_slug([_camera_cfg("front")]))
        start = asyncio.ensure_future(
            rt.start_live("front", "wss://media.example", "room-1", "tok-1", "req-1")
        )
        await rt.stop_all_live()
        await start
        return len(inside(rt)._live_publishers), len(_FakeLivePublisher.instances)

    committed_after_session_end, built = run(body, live_publisher_factory=_fake_live_factory())
    assert committed_after_session_end == 0
    assert built == 0
