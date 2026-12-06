# SPDX-License-Identifier: Apache-2.0
"""What the parser refuses, or reads as nothing, instead of raising.

`parse_cloud_message` never raises: an exception from it leaves
`BridgeClient.run()` and stops the bridge. The session-level half of these is
in `test_client_pingpong.py` and `test_client_deep_frames.py`.
"""

import json

import pytest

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
}


def _past_the_decoders_limit(shape):
    """A depth of `shape` the decoder refuses here. Its limit is about 940
    levels on Humble's Python 3.10 and 10,000 on Jazzy's 3.12. On Lyrical's
    3.14 it is set by the stack size, so it differs between hosts: about
    58,000 with an 8 MB stack, and more on some CI runners."""
    depth = 1_000
    while depth < 50_000_000:
        try:
            json.loads(_SHAPES[shape](depth))
        except RecursionError:
            # Twice the first depth refused, so the parser's own frames
            # above the decoder cannot bring it back under the limit.
            return 2 * depth
        except ValueError:
            pass  # the unclosed ping, decoded to its end
        depth *= 4
    raise AssertionError("the decoder took {} nested in {:,} levels".format(shape, depth))


@pytest.mark.parametrize("shape", list(_SHAPES))
def test_json_nested_past_the_decoders_limit_is_refused_not_raised(shape):
    """The decoder recurses once per level and raises `RecursionError` past
    its limit, which used to leave `BridgeClient.run()`."""
    raw = _SHAPES[shape](_past_the_decoders_limit(shape))
    assert parse_cloud_message(raw) == Unknown(raw, "frame is nested too deep to decode")
