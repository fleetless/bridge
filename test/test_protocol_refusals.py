# SPDX-License-Identifier: Apache-2.0
"""What the parser refuses, or reads as nothing, instead of raising.

`parse_cloud_message` never raises: an exception from it leaves
`BridgeClient.run()` and stops the bridge. The session-level half of these is
in `test_client_pingpong.py`.
"""

import pytest

from fleetless_bridge.protocol import Ping, parse_cloud_message


@pytest.mark.parametrize("gauge", ["NaN", "Infinity", "-Infinity"])
def test_a_ping_with_a_nan_or_infinite_measurement_still_pings(gauge):
    """NaN and the infinities are JSON to Python's decoder, though not to
    the standard, and no integer holds them. They are dropped like any
    other unusable measurement; NaN and Infinity used to raise."""
    message = parse_cloud_message(
        '{"type":"ping","ts_ms":5,"latency_ms":%s,"lag_ms":%s}' % (gauge, gauge)
    )
    assert message == Ping(ts_ms=5, latency_ms=None, lag_ms=None)
