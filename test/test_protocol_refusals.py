# SPDX-License-Identifier: Apache-2.0
"""What the parser refuses, or reads as nothing, instead of raising.

`parse_cloud_message` never raises: an exception from it leaves
`BridgeClient.run()` and stops the bridge. The session-level half of these is
in `test_client_pingpong.py` and `test_client_deep_frames.py`.
"""

import json

import pytest
from fixed_stack import on_a_fixed_stack

from fleetless_bridge.client import MAX_INCOMING_FRAME_BYTES
from fleetless_bridge.protocol import (
    CloudPublish,
    HelloError,
    HelloOk,
    Ping,
    Unknown,
    parse_cloud_message,
)

# What Python's decoder reads as NaN or an infinity: the bare tokens, which
# JSON does not have, and literals past a float's range, which it does.
NOT_FINITE = ["NaN", "Infinity", "-Infinity", "1e999", "-1e999"]
_NOT_FINITE = "frame has a number that is not finite"
# Integers no float holds, which `float()` and a division raise on: from
# `2**1024 - 2**970`, the least that rounds to an infinity, up.
_PAST_A_FLOAT = "frame has an integer past a float's range"
UNHOLDABLE = [pytest.param(token, _NOT_FINITE, id=token) for token in NOT_FINITE] + [
    pytest.param(str(10**400), _PAST_A_FLOAT, id="10**400"),
    pytest.param(str(-(10**400)), _PAST_A_FLOAT, id="-10**400"),
    pytest.param(str(2**1024 - 2**970), _PAST_A_FLOAT, id="2**1024-2**970"),
]


@pytest.mark.parametrize("gauge", NOT_FINITE)
def test_a_ping_with_a_nan_or_infinite_measurement_still_pings(gauge):
    """NaN and the infinities are JSON to Python's decoder, though not to
    the standard, and no integer holds them. They are dropped like any
    other unusable measurement, and the ping is answered: the one frame a
    number that is not finite does not refuse. NaN and Infinity used to
    raise."""
    message = parse_cloud_message(
        '{"type":"ping","ts_ms":5,"latency_ms":%s,"lag_ms":%s}' % (gauge, gauge)
    )
    assert message == Ping(ts_ms=5, latency_ms=None, lag_ms=None)


@pytest.mark.parametrize("gauge", [10**400, 2**1024 - 2**970])
def test_a_ping_gauge_past_a_floats_range_reads_as_nothing_measured(gauge):
    """Read as the integer, such a lag entered the low-bandwidth mode and
    then broke the log line that names it. Dropped now, like NaN."""
    message = parse_cloud_message(
        '{"type":"ping","ts_ms":5,"latency_ms":%d,"lag_ms":%d}' % (gauge, gauge)
    )
    assert message == Ping(ts_ms=5, latency_ms=None, lag_ms=None)


def test_a_ping_gauge_a_float_holds_however_large_is_read():
    """The bound is the decoder's: the largest integer `float()` holds is a
    reading, if an absurd one, and names itself in a log line."""
    largest = 2**1024 - 2**970 - 1
    message = parse_cloud_message(
        '{"type":"ping","ts_ms":5,"latency_ms":%d,"lag_ms":1e308}' % largest
    )
    assert message == Ping(ts_ms=5, latency_ms=largest, lag_ms=int(1e308))
    assert "{:.0f}".format(message.latency_ms)


def test_a_ping_whose_timestamp_no_float_holds_is_answered_with_it():
    """`ts_ms` goes back in the pong unread, so any integer is answered as it came."""
    message = parse_cloud_message('{"type":"ping","ts_ms":%d,"lag_ms":1}' % 10**400)
    assert message == Ping(ts_ms=10**400, latency_ms=None, lag_ms=1)


# Each shape nested `depth` levels deep.
_SHAPES = {
    "arrays": lambda depth: "[" * depth + "]" * depth,
    "objects": lambda depth: '{"a":' * depth + "1" + "}" * depth,
    "unclosed, in a ping": lambda depth: '{"type":"ping","ts_ms":7,"latency_ms":' + "[" * depth,
    "a type": lambda depth: '{"type":' + "[" * depth + "]" * depth + "}",
}


def _past_the_decoders_limit(shape):
    """A frame of `shape` the decoder refuses on this stack, or `None` if it
    takes every one this client would accept. Its limit is about 940 levels
    on Humble's Python 3.10 and 10,000 on Jazzy's 3.12; on Lyrical's 3.14 it
    is set by the stack, about 58,000 levels on `fixed_stack`'s."""
    depth = 1_000
    while len(_SHAPES[shape](depth)) <= MAX_INCOMING_FRAME_BYTES:
        try:
            json.loads(_SHAPES[shape](depth))
        except RecursionError:
            # Twice the first depth refused, so the parser's own frames
            # above the decoder cannot bring it back under the limit.
            return _SHAPES[shape](2 * depth)
        except ValueError:
            pass  # the unclosed ping, decoded to its end
        depth *= 4
    return None


@pytest.mark.parametrize("shape", list(_SHAPES))
def test_json_nested_past_the_decoders_limit_is_refused_not_raised(shape):
    """The decoder recurses once per level and raises `RecursionError` past
    its limit, which used to leave `BridgeClient.run()`."""

    def refuse():
        raw = _past_the_decoders_limit(shape)
        if raw is None:
            pytest.skip("no frame this client accepts is nested past this decoder's limit")
        return raw, parse_cloud_message(raw)

    raw, message = on_a_fixed_stack(refuse)
    assert message == Unknown(raw, "frame is nested too deep to decode")


_PUBLISHER = {
    "topic": "/cmd_vel",
    "type": "geometry_msgs/msg/Twist",
    "message": {"linear": {"x": "${speed}"}, "angular": {"z": 0.0}},
    "parameters": {"speed": {"type": "float64", "default": 0.0, "min_value": -1.0}},
    "failsafe": {"timeout_ms": 300, "message": {"linear": {"x": 0.0}, "angular": {"z": 0.0}}},
    "quiet_timeout_ms": 2000,
}
_DATAPOINT = {
    "topic": "/battery",
    "type": "sensor_msgs/msg/BatteryState",
    "field": "percentage",
    "rate_throttle_hz": 5.0,
    "numeric": {"scale": 100.0, "offset": 0.5},
}


def _config(section, slug, entry):
    return {"type": "config", "version": 1, "doc": {"fleetless": 1, section: {slug: entry}}}


def _with(frame, path, value):
    """`frame` with the value at `path` replaced, the rest left alone."""
    frame = json.loads(json.dumps(frame))
    target = frame
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return frame


# Every place a number reaches the robot or the uplink from, and two the
# bridge never reads: each frame is valid as written.
_PLACES = {
    "a publish value": (
        {"type": "publish", "slug": "drive", "message": {"speed": 0.5}},
        ("message", "speed"),
    ),
    "an invoke value": (
        {"type": "invoke", "job_id": "j1", "slug": "go", "params": {"x": 0.5}, "patience_ms": 5000},
        ("params", "x"),
    ),
    "a publisher's message": (
        _config("publishers", "drive", _PUBLISHER),
        ("doc", "publishers", "drive", "message", "angular", "z"),
    ),
    "a failsafe message": (
        _config("publishers", "drive", _PUBLISHER),
        ("doc", "publishers", "drive", "failsafe", "message", "linear", "x"),
    ),
    "a parameter default": (
        _config("publishers", "drive", _PUBLISHER),
        ("doc", "publishers", "drive", "parameters", "speed", "default"),
    ),
    "a parameter bound": (
        _config("publishers", "drive", _PUBLISHER),
        ("doc", "publishers", "drive", "parameters", "speed", "min_value"),
    ),
    "a shared message": (
        {"type": "config", "version": 1, "doc": {"fleetless": 1, "messages": {"stop": {"x": 0.0}}}},
        ("doc", "messages", "stop", "x"),
    ),
    "a rate throttle": (
        _config("datapoints", "battery", _DATAPOINT),
        ("doc", "datapoints", "battery", "rate_throttle_hz"),
    ),
    "a scale": (
        _config("datapoints", "battery", _DATAPOINT),
        ("doc", "datapoints", "battery", "numeric", "scale"),
    ),
    "an offset": (
        _config("datapoints", "battery", _DATAPOINT),
        ("doc", "datapoints", "battery", "numeric", "offset"),
    ),
    "a key no parser reads": (
        {"type": "cancel", "request_id": "r1", "slug": "go", "job_id": None, "x": 0.5},
        ("x",),
    ),
}


@pytest.mark.parametrize("token,sentence", UNHOLDABLE)
@pytest.mark.parametrize("place", list(_PLACES))
def test_a_number_no_float_holds_refuses_the_frame_wherever_it_sits(place, token, sentence):
    """NaN gets past the limits a robot sets on its own side
    (`std::clamp(NaN, lo, hi)` is NaN), and an infinity is no setpoint, so
    none reaches ROS, the failsafe included. An integer past a float's range
    raises at the first `float()` or division it meets, the parser's own
    `rate_throttle_hz` among them, which stopped the bridge. The frame is
    refused whole, as the parser refuses any frame it cannot use, at the
    decode, so that no field is missed. The same frame with a finite number
    in that place parses: the refusal is the number's."""
    frame, path = _PLACES[place]
    assert not isinstance(parse_cloud_message(json.dumps(_with(frame, path, 0.25))), Unknown)
    raw = json.dumps(_with(frame, path, "@")).replace('"@"', token)
    assert parse_cloud_message(raw) == Unknown(raw, sentence)


@pytest.mark.parametrize(
    "integer",
    [
        pytest.param(2**1024 - 2**970, id="2**1024-2**970"),
        pytest.param(-(10**400), id="-10**400"),
        pytest.param(10**4000, id="10**4000"),
    ],
)
def test_an_integer_past_a_floats_range_is_refused_wherever_it_starts(integer):
    """The decoder reads integers this way only in a frame where every 154th
    character shows two digits in a row with only digits between them, which
    a run of 309 digits always does. Moved through two strides of offsets,
    the integer is refused at every one."""
    for pad in range(2 * 154 + 1):
        raw = '{"type":"publish","slug":"drive","pad":"%s","message":{"x":[1,%d]}}' % (
            "a" * pad,
            integer,
        )
        assert parse_cloud_message(raw) == Unknown(raw, _PAST_A_FLOAT), pad


@pytest.mark.parametrize("token,sentence", UNHOLDABLE)
def test_the_handshake_reads_past_a_number_no_float_holds(token, sentence):
    """`hello_ok` and `hello_error` are read for their strings alone, and no
    number in either reaches ROS: refusing one would lose the binding, or
    miss the rejection. A field of the wrong type is passed over, as before."""
    hello_ok = '{"type":"hello_ok","robot_id":"r1","protocol":%s,"bridge":{"x":%s}}'
    assert parse_cloud_message(hello_ok % (token, token)) == HelloOk(
        robot_id="r1", protocol_status=None, sunset_at=None, latest_bridge_version=None
    )
    hello_error = '{"type":"hello_error","code":"invalid_token","message":"no","x":%s}'
    assert parse_cloud_message(hello_error % token) == HelloError(
        code="invalid_token", message="no"
    )


@pytest.mark.parametrize(
    "literal",
    [
        pytest.param("1e308", id="1e308"),
        pytest.param("-1.7976931348623157e308", id="-largest float"),
        pytest.param("5e-324", id="5e-324"),
        pytest.param("1e-400", id="1e-400"),
        pytest.param("1" + "0" * 307, id="10**307"),
        pytest.param(str(2**1024 - 2**970 - 1), id="largest integer a float holds"),
        pytest.param(str(-(2**1024 - 2**970 - 1)), id="-largest integer a float holds"),
    ],
)
def test_a_number_a_float_holds_however_large_passes_as_before(literal):
    """Bounds are the cloud's and the robot's to enforce, not the parser's.
    `1e-400` is below a float's range and reads as 0.0, which is finite. The
    largest integer a float holds reads as itself, not as the float."""
    message = parse_cloud_message('{"type":"publish","slug":"drive","message":{"x":%s}}' % literal)
    assert message == CloudPublish(slug="drive", message={"x": json.loads(literal)})


def test_an_unspoken_type_and_broken_json_are_refused_as_before():
    """Only a frame the parser would otherwise act on is refused for its
    number; what it refused before keeps its sentence."""
    unspoken = '{"type":"from_2027","x":NaN}'
    assert parse_cloud_message(unspoken) == Unknown(
        unspoken, "unsupported message type 'from_2027'"
    )
    broken = '{"type":"publish","x":1e999,'
    assert parse_cloud_message(broken) == Unknown(broken, "frame is not valid JSON")
    # Past Python's 4300-digit limit on reading an integer, as on main.
    too_long = '{"type":"publish","slug":"drive","message":{"x":%s}}' % ("1" * 4301)
    assert parse_cloud_message(too_long) == Unknown(too_long, "frame is not valid JSON")
