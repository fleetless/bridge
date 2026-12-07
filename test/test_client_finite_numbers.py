# SPDX-License-Identifier: Apache-2.0
"""NaN, the infinities and integers past a float's range, from the cloud and
to it, over a whole session.

Python's decoder reads the bare tokens `NaN`, `Infinity` and `-Infinity`, and
reads a literal past a float's range, such as `1e999`, as an infinity. A frame
that carries one is refused whole, and the session goes on: the next frame is
read as if the refused one had never come. An integer past a float's range
is finite but raises at the first `float()` or division it meets, which
stopped the bridge; it is refused the same way. The handshake reads past such
a number, since it reads none. The parser's half of this is in
`test_protocol_refusals.py`; the ping's gauges, which read such a number as
nothing measured, are in `test_client_pingpong.py`.
"""

import asyncio
import json
import logging

import pytest
from fake_cloud import ROBOT_ID, FakeCloud
from helpers import make_client, run_until
from test_client_datapoints import FakeRos
from test_client_link_mode import Clock
from test_client_link_mode import _client as _link_mode_client

from fleetless_bridge.client import StopReason

NOT_FINITE = ["NaN", "Infinity", "-Infinity", "1e999", "-1e999"]
PAST_A_FLOAT = str(10**400)

_PUBLISHER = {
    "topic": "/cmd_vel",
    "type": "geometry_msgs/msg/Twist",
    "message": {"linear": {"x": "${speed}"}, "angular": {"z": 0.0}},
    "parameters": {"speed": {"type": "float64", "default": 0.0}},
    "failsafe": {"timeout_ms": 300, "message": {"linear": {"x": "@"}, "angular": {"z": 0.0}}},
    "quiet_timeout_ms": 2000,
}


def _config(version, failsafe_x):
    frame = {
        "type": "config",
        "version": version,
        "doc": {"fleetless": 1, "datapoints": {}, "publishers": {"drive": _PUBLISHER}},
    }
    return json.dumps(frame).replace('"@"', failsafe_x)


def _session(steps, fake_ros, done):
    """Runs `steps(session)` after the handshake, on one connection, until
    `done(cloud)` holds. Returns the cloud."""

    async def behavior(session):
        await session.recv_hello()
        await session.accept(ROBOT_ID)
        await steps(session)
        await session.drain()

    async def scenario():
        async with FakeCloud(behavior) as cloud:
            client = make_client(cloud, ros=fake_ros)
            await run_until(client, lambda: done(cloud))
            return cloud

    return asyncio.run(scenario())


def test_a_config_whose_failsafe_is_not_finite_is_refused_whole_and_nothing_is_applied():
    """The failsafe is what stops the robot when the cloud goes quiet; one
    that carried NaN would stop nothing. The config is refused as any config
    the parser cannot use is: nothing of it reaches ROS, no publisher is set
    up, no `config_applied` answers it. The same config with a finite
    failsafe, sent next on the same connection, is applied."""
    fake_ros = FakeRos()

    async def steps(session):
        for version, token in enumerate(NOT_FINITE, start=1):
            await session.send_raw(_config(version, token))
        await session.send_raw(_config(99, "0.0"))
        await session.recv_config_applied()
        await session.ping(7)
        await session.recv_pong()

    cloud = _session(steps, fake_ros, lambda cloud: cloud.pongs)
    # The first frame back answers the finite config: nothing answered the rest.
    assert [(c["version"], c["ok"]) for c in cloud.config_applied] == [(99, True)]
    assert len(fake_ros.applied_calls) == 1
    assert len(fake_ros.applied_publisher_calls) == 1
    failsafe = fake_ros.applied_publisher_calls[0]["drive"].failsafe.message
    assert failsafe == {"linear": {"x": 0.0}, "angular": {"z": 0.0}}
    assert cloud.connections == 1


def test_a_publish_that_is_not_finite_is_refused_and_the_session_goes_on():
    fake_ros = FakeRos()

    async def steps(session):
        for token in NOT_FINITE:
            await session.send_raw(
                '{"type":"publish","slug":"drive","message":{"speed":%s}}' % token
            )
        await session.send_publish("drive", {"speed": 0.5})
        await session.ping(7)
        await session.recv_pong()

    cloud = _session(steps, fake_ros, lambda cloud: cloud.pongs)
    assert fake_ros.publish_calls == [("drive", {"speed": 0.5})]
    assert cloud.connections == 1


def test_an_invoke_that_is_not_finite_is_refused_and_the_session_goes_on():
    fake_ros = FakeRos()
    job_id = "3f1e9a2c-6d4b-4f0a-9c8e-1b2a3c4d5e6f"

    async def steps(session):
        for token in NOT_FINITE:
            frame = {"type": "invoke", "job_id": job_id, "slug": "drive_to", "patience_ms": 5000}
            await session.send_raw(
                json.dumps({**frame, "params": {"x": "@"}}).replace('"@"', token)
            )
        await session.send_invoke(job_id, "drive_to", {"x": 0.5}, patience_ms=5000)
        await session.ping(7)
        await session.recv_pong()

    cloud = _session(steps, fake_ros, lambda cloud: cloud.pongs and fake_ros.invoke_calls)
    assert fake_ros.invoke_calls == [(job_id, "drive_to", {"x": 0.5}, 5000)]
    assert cloud.connections == 1


@pytest.mark.parametrize("token", NOT_FINITE)
def test_a_hello_ok_with_a_number_that_is_not_finite_still_binds_the_session(token):
    """The bridge reads no number in `hello_ok`; the binding it carries is
    worth more than a field it never reads."""

    async def behavior(session):
        await session.recv_hello()
        frame = {"type": "hello_ok", "robot_id": ROBOT_ID, "protocol": "@", "bridge": {"x": "@"}}
        await session.send_raw(json.dumps(frame).replace('"@"', token))
        await session.ping(7)
        await session.recv_pong()
        await session.drain()

    async def scenario():
        async with FakeCloud(behavior) as cloud:
            client = make_client(cloud)
            await run_until(client, lambda: cloud.pongs)
            return client.robot_id, cloud.connections

    assert asyncio.run(scenario()) == (ROBOT_ID, 1)


@pytest.mark.parametrize("token", NOT_FINITE)
def test_a_hello_error_with_a_number_that_is_not_finite_still_stops_the_bridge(token):
    """Refused, the rejection would go unseen and the bridge would retry a
    token the cloud has already turned down."""

    async def behavior(session):
        await session.recv_hello()
        frame = {"type": "hello_error", "code": "invalid_token", "message": "no", "x": "@"}
        await session.send_raw(json.dumps(frame).replace('"@"', token))
        await session.drain()

    async def scenario():
        async with FakeCloud(behavior) as cloud:
            client = make_client(cloud)
            reason = await asyncio.wait_for(client.run(), timeout=10)
            return reason, cloud.connections

    assert asyncio.run(scenario()) == (StopReason.REJECTED, 1)


def _strict(raw):
    """`raw` as the cloud's `JSON.parse` reads it: no `NaN`, no `Infinity`."""

    def refuse(token):
        raise ValueError("{} is not JSON".format(token))

    return json.loads(raw, parse_constant=refuse)


def test_a_sample_scaled_past_a_floats_range_goes_out_as_null():
    """21.5 times a scale of 1e308 is an infinity. It goes out as `null`,
    which the cloud reads, rather than as `Infinity`, which its
    `JSON.parse` refuses with the whole frame. The same reading under a
    scale of 2 goes out as 43.0. A real runtime, a real topic."""
    import threading

    import rclpy
    from rclpy.executors import SingleThreadedExecutor
    from std_msgs.msg import Float64

    from fleetless_bridge.ros_runtime import RosRuntime

    topic = "/finite_numbers_reading"
    datapoint = {"topic": topic, "type": "std_msgs/msg/Float64", "field": "data"}
    datapoints = {
        "overflowing": {**datapoint, "numeric": {"scale": 1e308}},
        "doubled": {**datapoint, "numeric": {"scale": 2.0}},
    }
    seen = {}

    async def behavior(session):
        await session.recv_hello()
        await session.accept(ROBOT_ID)
        await session.send_config(1, datapoints)
        while len(seen) < len(datapoints):
            raw = await session.recv_raw()
            frame = _strict(raw)
            if frame.get("type") == "datapoint":
                seen.setdefault(frame["slug"], frame["value"])
        await session.drain()

    async def scenario():
        rt = RosRuntime(node_name="test_finite_numbers_rt")
        rt.start(asyncio.get_event_loop())  # owns rclpy.init() from here on
        node = rclpy.create_node("test_finite_numbers_pub")
        executor = SingleThreadedExecutor()
        executor.add_node(node)
        thread = threading.Thread(target=executor.spin, daemon=True)
        thread.start()
        publisher = node.create_publisher(Float64, topic, 10)
        timer = node.create_timer(0.05, lambda: publisher.publish(Float64(data=21.5)))
        try:
            async with FakeCloud(behavior) as cloud:
                client = make_client(cloud, ros=rt)
                await run_until(client, lambda: len(seen) == len(datapoints), timeout=30.0)
        finally:
            timer.cancel()
            executor.shutdown()
            node.destroy_node()
            thread.join(timeout=5.0)
            rt.stop()

    asyncio.run(scenario())
    assert seen == {"overflowing": None, "doubled": 43.0}


def test_frames_with_an_integer_past_a_floats_range_are_refused_and_the_bridge_runs_on():
    """A config whose `rate_throttle_hz` no float holds stopped the bridge:
    the parser's `float()` raised out of `run()`. An invoke's `patience_ms`,
    divided by 1000.0, and a publish into a float field raised further on.
    Each is refused now, and the finite frames that follow are carried out
    on the same connection."""
    fake_ros = FakeRos()
    job_id = "3f1e9a2c-6d4b-4f0a-9c8e-1b2a3c4d5e6f"
    reading = {"topic": "/reading", "type": "std_msgs/msg/Float64", "field": "data"}

    async def steps(session):
        throttled = {**reading, "rate_throttle_hz": "@"}
        await session.send_raw(
            json.dumps(
                {
                    "type": "config",
                    "version": 1,
                    "doc": {"fleetless": 1, "datapoints": {"reading": throttled}},
                }
            ).replace('"@"', PAST_A_FLOAT)
        )
        await session.send_raw(
            '{"type":"invoke","job_id":"%s","slug":"drive_to","params":{},"patience_ms":%s}'
            % (job_id, PAST_A_FLOAT)
        )
        await session.send_raw(
            '{"type":"publish","slug":"drive","message":{"speed":%s}}' % PAST_A_FLOAT
        )
        await session.send_config(2, {"reading": {**reading, "rate_throttle_hz": 5}})
        await session.recv_config_applied()
        await session.send_invoke(job_id, "drive_to", {}, patience_ms=5000)
        await session.send_publish("drive", {"speed": 0.5})
        await session.ping(7)
        await session.recv_pong()

    cloud = _session(steps, fake_ros, lambda cloud: cloud.pongs and fake_ros.invoke_calls)
    assert [(c["version"], c["ok"]) for c in cloud.config_applied] == [(2, True)]
    assert len(fake_ros.applied_calls) == 1
    assert fake_ros.invoke_calls == [(job_id, "drive_to", {}, 5000)]
    assert fake_ros.publish_calls == [("drive", {"speed": 0.5})]
    assert cloud.connections == 1


def test_a_lag_past_a_floats_range_is_nothing_measured_and_the_mode_still_moves(caplog):
    """The ping is answered whatever its gauges carry. A lag no float holds
    used to be read, enter the low-bandwidth mode, and then break the log
    line that names it: the transition was lost, so neither the cloud nor
    the levers heard of a mode the controller was in. It reads as nothing
    measured now, like NaN, and a real lag then moves the mode as before."""
    clock = Clock()
    ros = FakeRos()
    ros.low_bandwidth_params_value["enter_after_s"] = 1

    async def scenario():
        box = {}

        async def behavior(session):
            await session.recv_hello()
            await session.accept()
            await session.recv_link_mode()
            # Pings a second apart, so the connection never goes quiet.
            for ts_ms in range(1, 6):
                await session.send_raw(
                    '{"type":"ping","ts_ms":%d,"latency_ms":50,"lag_ms":%s}' % (ts_ms, PAST_A_FLOAT)
                )
                await session.recv_pong()
                await clock.advance(1.0)
            box["quiet"] = list(cloud.link_modes)
            for ts_ms in range(6, 9):
                await session.ping(ts_ms, latency_ms=50, lag_ms=5000)
                await session.recv_pong()
                await clock.advance(1.0)
            box["moved"] = await session.recv_link_mode()
            await session.drain()

        async with FakeCloud(behavior) as cloud:
            client = _link_mode_client(cloud, clock, ros)
            await run_until(client, lambda: "moved" in box)
            box["connections"] = cloud.connections
        return box

    with caplog.at_level(logging.ERROR):
        box = asyncio.run(scenario())
    assert len(box["quiet"]) == 1
    assert box["moved"]["low_bandwidth"] is True and box["moved"]["reason"] == "lag"
    assert ros.low_bandwidth_calls[-1][0] is True
    assert box["connections"] == 1
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
