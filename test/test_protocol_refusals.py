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
from fleetless_bridge.protocol import Ping, Unknown, parse_cloud_message


@pytest.mark.parametrize("gauge", ["NaN", "Infinity", "-Infinity"])
def test_a_ping_with_a_nan_or_infinite_measurement_still_pings(gauge):
    """NaN and the infinities are JSON to Python's decoder, though not to
    the standard, and no integer holds them. They are dropped like any
    other unusable measurement; NaN and Infinity used to raise."""
    message = parse_cloud_message(
        '{"type":"ping","ts_ms":5,"latency_ms":%s,"lag_ms":%s}' % (gauge, gauge)
    )
    assert message == Ping(ts_ms=5, latency_ms=None, lag_ms=None)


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
