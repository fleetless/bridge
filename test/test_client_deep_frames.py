# SPDX-License-Identifier: Apache-2.0
"""Frames nested as deep as the JSON decoder goes, and one level deeper.

Python's decoder recurses once per level and raises `RecursionError` past a
limit of its own: about 940 levels on Humble's Python 3.10 (counted from the
caller's stack, so it moves with it), 10,000 on Jazzy's 3.12, and on Lyrical's
3.14 whatever the stack size allows: about 58,000 levels on the 8 MB thread
`fixed_stack` runs the session on, whatever `ulimit -s` says. One level past it
the parser refuses the frame. At the limit the frame decodes, and whatever
handles it next must not recurse its way out of `run()` either.
"""

import asyncio
import json
import sys

import pytest
from fake_cloud import ROBOT_ID, FakeCloud
from fixed_stack import on_a_fixed_stack
from helpers import make_client, run_until

import fleetless_bridge.client as client_module
from fleetless_bridge.client import MAX_INCOMING_FRAME_BYTES

_DEEP = "@@deep@@"

# One frame of each kind that carries a tree the cloud chose, with `_DEEP`
# where the tree goes.
_SHAPES = {
    "ping": {"type": "ping", "ts_ms": 1, "latency_ms": None, "lag_ms": None, "x": _DEEP},
    "a type from a newer cloud": {"type": "from_2027", "x": _DEEP},
    "publish": {"type": "publish", "slug": "drive", "message": {"linear": _DEEP}},
    "invoke": {
        "type": "invoke",
        "job_id": "job-1",
        "slug": "drive_to",
        "params": {"x": _DEEP},
        "patience_ms": 1000,
    },
    "config, shared message": {
        "type": "config",
        "version": 1,
        "doc": {"fleetless": 1, "messages": {"deep": _DEEP}},
    },
    "config, publisher": {
        "type": "config",
        "version": 2,
        "doc": {
            "fleetless": 1,
            "publishers": {
                "drive": {
                    "topic": "/cmd_vel",
                    "type": "geometry_msgs/msg/Twist",
                    "message": {"linear": {"x": "${speed}", "y": _DEEP}, "angular": {"z": 0}},
                    "parameters": {"speed": {"type": "float64", "default": 0.0}},
                    "failsafe": {
                        "timeout_ms": 300,
                        "message": {"linear": {"x": 0}, "angular": {"z": 0}},
                    },
                    "quiet_timeout_ms": 2000,
                }
            },
        },
    },
    # Refused at any depth. Below the decoder's limit the refusal sentence
    # holds the type's `repr`, which on Python 3.14 runs out of stack first.
    "a type that is a deep list": {"type": _DEEP},
}


def _frame(shape, depth):
    """`shape` as text, nested `depth` levels deep in all."""
    text = json.dumps(_SHAPES[shape])
    head = text[: text.index(json.dumps(_DEEP))]
    around = head.count("{") + head.count("[") - head.count("}") - head.count("]")
    inner = depth - around
    return text.replace(json.dumps(_DEEP), "[" * inner + "]" * inner)


def _deepest_decodable(shape):
    """The deepest `shape` the decoder takes when called one frame below the
    caller, as `parse_cloud_message` calls it."""
    low, high = 1, 64
    while True:
        if len(_frame(shape, high)) > MAX_INCOMING_FRAME_BYTES:
            raise AssertionError("the decoder takes {} at every size accepted".format(shape))
        try:
            json.loads(_frame(shape, high))
        except RecursionError:
            break
        low, high = high, high * 2
    while high - low > 1:
        middle = (low + high) // 2
        try:
            json.loads(_frame(shape, middle))
            low = middle
        except RecursionError:
            high = middle
    return low


def _decodes_every_frame_this_client_accepts():
    depth = MAX_INCOMING_FRAME_BYTES // 2
    try:
        json.loads("[" * depth + "]" * depth)
    except RecursionError:
        return False
    return True


def _stack_depth():
    frame, depth = sys._getframe(1), 0
    while frame is not None:
        frame, depth = frame.f_back, depth + 1
    return depth


def test_run_survives_every_frame_at_the_deepest_nesting_the_decoder_takes(monkeypatch):
    """Each frame at the deepest nesting the decoder takes on this stack is
    handled, each one level deeper is refused, and the session goes on.
    Without a ROS runtime, as every fake-cloud session: a template is not
    resolved against a ROS type here."""
    deepest = {}
    parsed_at = []
    parsed = []
    parse = client_module.parse_cloud_message

    def measuring_parse(frame):
        # Humble's limit counts the Python frames above the decoder, so the
        # limit is found here, on the client's own stack, once the session is
        # up. The probe calls the decoder as deep as `parse` does.
        parsed_at.append(_stack_depth())
        if not deepest and '"ts_ms": 5' in str(frame):
            for shape in _SHAPES:  # a loop: a generator would add a frame
                deepest[shape] = _deepest_decodable(shape)
        message = parse(frame)
        parsed.append(message)
        return message

    monkeypatch.setattr(client_module, "parse_cloud_message", measuring_parse)
    received = []

    async def scenario():
        async def sends_deep_frames(session):
            await session.recv_hello()
            await session.accept(ROBOT_ID)
            await session.ping(5)
            while {"type": "pong", "ts_ms": 5} not in received:
                received.append(await session.recv())
            for shape in _SHAPES:
                await session.send_raw(_frame(shape, deepest[shape]))
            for shape in _SHAPES:
                too_deep = _frame(shape, deepest[shape] + 1)
                await session.send_raw(too_deep.replace('"ts_ms": 1,', '"ts_ms": 2,'))
            await session.ping(99)
            while True:
                received.append(await session.recv())

        async with FakeCloud(sends_deep_frames) as cloud:
            client = make_client(cloud)
            await run_until(client, lambda: {"type": "pong", "ts_ms": 99} in received, timeout=30.0)
            return cloud.connections

    def session():
        if _decodes_every_frame_this_client_accepts():
            pytest.skip("no frame this client accepts is nested past this decoder's limit")
        return asyncio.run(scenario())

    connections = on_a_fixed_stack(session)
    assert connections == 1
    # Every frame parsed as deep in the stack as the limit was measured.
    assert len(set(parsed_at)) == 1, parsed_at
    at_limit = parsed[2 : 2 + len(_SHAPES)]
    assert [type(m).__name__ for m in at_limit] == [
        "Ping",
        "Unknown",
        "CloudPublish",
        "CloudInvoke",
        "Config",
        "Config",
        "Unknown",
    ]
    assert at_limit[1].reason == "unsupported message type 'from_2027'"
    # Humble and Jazzy write the deep type into the sentence; Lyrical cannot.
    assert at_limit[-1].reason.startswith("unsupported message type [[[") or (
        at_limit[-1].reason == "frame is nested too deep to decode"
    )
    past_limit = parsed[2 + len(_SHAPES) : 2 + 2 * len(_SHAPES)]
    assert {getattr(m, "reason", None) for m in past_limit} == {
        "frame is nested too deep to decode"
    }
    # The ping at the limit is answered and the one past it refused; both
    # configs at the limit are applied.
    assert [f["ts_ms"] for f in received if f["type"] == "pong"] == [5, 1, 99]
    applied = [(f["version"], f["ok"]) for f in received if f["type"] == "config_applied"]
    assert applied == [(1, True), (2, True)]
