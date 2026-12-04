# SPDX-License-Identifier: Apache-2.0
"""The client's fire-and-forget work: the seven places that hand a coroutine
to the loop and return at once (an invoke, a cancel, a publish, a camera
start and stop, an asset request, a `ros2 param set` of the low-bandwidth
section).

Each runtime call here waits behind a gate the test opens, so a test can see
the dispatch return before the work is done, and then see the work finish.
The gate is kept only by a weak reference: the event loop holds a task
weakly too, so whatever else holds the waiting task is what keeps it."""

import asyncio
import gc
import weakref

import pytest
from test_client_datapoints import FakeRos

from fleetless_bridge.client import BridgeClient
from fleetless_bridge.config import BridgeConfig
from fleetless_bridge.protocol import (
    CloudAssetRequest,
    CloudCameraStart,
    CloudCameraStop,
    CloudCancel,
    CloudInvoke,
    CloudPublish,
)

JOB_ID = "3f1e9a2c-6d4b-4f0a-9c8e-1b2a3c4d5e6f"


class _GatedRos(FakeRos):
    """`FakeRos`, with every call the dispatches make held at a gate until the
    test opens it, and recorded only after that."""

    def __init__(self) -> None:
        super().__init__()
        self.gates = []

    async def _gate(self) -> None:
        gate = asyncio.get_running_loop().create_future()
        self.gates.append(weakref.ref(gate))
        await gate

    def open_gates(self) -> int:
        """Opens every gate still in existence; returns how many it found."""
        opened = 0
        for ref in self.gates:
            gate = ref()
            if gate is not None and not gate.done():
                gate.set_result(None)
                opened += 1
        return opened

    async def invoke(self, job_id, slug, params, patience_ms):
        await self._gate()
        await super().invoke(job_id, slug, params, patience_ms)

    async def cancel_job(self, slug, job_id, own_only=False):
        await self._gate()
        return await super().cancel_job(slug, job_id, own_only=own_only)

    async def publish(self, slug, message):
        await self._gate()
        await super().publish(slug, message)

    async def start_live(self, slug, url, room, token, request_id):
        await self._gate()
        await super().start_live(slug, url, room, token, request_id)

    async def stop_live(self, slug, *, request_id=None):
        await self._gate()
        await super().stop_live(slug, request_id=request_id)

    async def sync_assets(self, sync_id, upload_url, token, meshes):
        await self._gate()
        await super().sync_assets(sync_id, upload_url, token, meshes)

    async def set_low_bandwidth(self, active, settings):
        await self._gate()
        await super().set_low_bandwidth(active, settings)


class _Writer:
    """The one thing `_answer_cancel` asks of a session's writer."""

    def __init__(self) -> None:
        self.frames = []

    def enqueue(self, tier, frame):
        self.frames.append((tier, frame))


def _invoke(client, ros, writer):
    client._dispatch_invoke(CloudInvoke(job_id=JOB_ID, slug="drive_to", params={}, patience_ms=0))
    return lambda: ros.invoke_calls == [(JOB_ID, "drive_to", {}, 0)]


def _cancel(client, ros, writer):
    client._dispatch_cancel(
        writer, CloudCancel(request_id="cancel-1", slug="drive_to", job_id=None)
    )
    return lambda: ros.cancel_calls == [("drive_to", None)] and len(writer.frames) == 1


def _publish(client, ros, writer):
    client._dispatch_publish(CloudPublish(slug="cmd_vel", message={"linear": {"x": 0.1}}))
    return lambda: ros.publish_calls == [("cmd_vel", {"linear": {"x": 0.1}})]


def _camera_start(client, ros, writer):
    client._dispatch_camera_start(
        CloudCameraStart(
            slug="front",
            url="wss://media.example",
            room="room-1",
            token="tok-1",
            request_id="req-1",
        )
    )
    return lambda: (
        ros.start_live_calls == [("front", "wss://media.example", "room-1", "tok-1", "req-1")]
    )


def _camera_stop(client, ros, writer):
    client._dispatch_camera_stop(CloudCameraStop(slug="front", request_id="req-2"))
    return lambda: ros.stop_live_calls == [("front", "req-2")]


def _asset_request(client, ros, writer):
    client._dispatch_asset_request(
        CloudAssetRequest(
            sync_id="sync-1",
            upload_url="https://cloud.example/upload",
            token="tok-2",
            meshes=("base.stl",),
        )
    )
    return lambda: (
        ros.sync_assets_calls
        == [("sync-1", "https://cloud.example/upload", "tok-2", ("base.stl",))]
    )


def _low_bandwidth_param_set(client, ros, writer):
    # What the runtime does after it accepted a `ros2 param set`.
    ros.low_bandwidth_callback(ros.low_bandwidth_params())
    return lambda: len(ros.low_bandwidth_calls) == 1


SITES = [
    pytest.param(_invoke, id="invoke"),
    pytest.param(_cancel, id="cancel"),
    pytest.param(_publish, id="publish"),
    pytest.param(_camera_start, id="camera_start"),
    pytest.param(_camera_stop, id="camera_stop"),
    pytest.param(_asset_request, id="asset_request"),
    pytest.param(_low_bandwidth_param_set, id="low_bandwidth_param_set"),
]


def _client(ros):
    return BridgeClient(
        BridgeConfig(token="frt_test_token", cloud_url="ws://127.0.0.1:9/b"), ros=ros
    )


async def _until_gated(ros, count=1):
    """Lets the dispatched task run up to its gate."""
    for _ in range(20):
        if len(ros.gates) >= count:
            return
        await asyncio.sleep(0)
    raise AssertionError("the dispatched work never reached the runtime")


@pytest.mark.parametrize("dispatch", SITES)
def test_a_dispatch_returns_before_its_work_and_the_work_finishes(dispatch):
    async def scenario():
        ros = _GatedRos()
        client = _client(ros)
        writer = _Writer()
        done = dispatch(client, ros, writer)
        await _until_gated(ros)
        # Held here, so nothing but this test decides when it may finish.
        held = [ref() for ref in ros.gates]
        before = done()
        assert ros.open_gates() == 1
        for _ in range(5):
            await asyncio.sleep(0)
        del held
        return before, done()

    before, after = asyncio.run(scenario())
    assert (before, after) == (False, True)


@pytest.mark.parametrize("dispatch", SITES)
def test_a_dispatch_whose_work_waits_survives_a_garbage_collection(dispatch):
    """The loop holds a task only weakly. A dispatched task that nothing else
    holds, waiting on something that only it holds, is a cycle the collector
    frees mid-flight: the invoke never reaches the robot, the cancel is never
    answered. The client keeps each one until it is done."""

    async def scenario():
        ros = _GatedRos()
        client = _client(ros)
        writer = _Writer()
        done = dispatch(client, ros, writer)
        await _until_gated(ros)
        gc.collect()
        opened = ros.open_gates()
        for _ in range(5):
            await asyncio.sleep(0)
        return opened, done()

    opened, finished = asyncio.run(scenario())
    assert (opened, finished) == (1, True)


@pytest.mark.parametrize("dispatch", SITES)
def test_a_finished_dispatch_is_not_kept(dispatch):
    async def scenario():
        ros = _GatedRos()
        client = _client(ros)
        done = dispatch(client, ros, _Writer())
        await _until_gated(ros)
        ros.open_gates()
        for _ in range(5):
            await asyncio.sleep(0)
        return done(), len(client._background)

    assert asyncio.run(scenario()) == (True, 0)
