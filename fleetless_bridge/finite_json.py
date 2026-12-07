# SPDX-License-Identifier: Apache-2.0
"""A cloud frame's JSON, and whether every number in it is finite.

Python's decoder reads the bare tokens `NaN`, `Infinity` and `-Infinity`,
which JSON does not have, and turns a literal past a float's range, such as
`1e999`, which JSON does have, into an infinity. None of them belongs in a ROS
message: `std::clamp(NaN, lo, hi)` is NaN, so it gets past the limits a robot
sets on its own side. Caught here, while the text is decoded, so that no field
of any frame is missed.

`parse_cloud_message` refuses such a frame whole, except three, each of which
it reads without a number reaching ROS:

* `ping`, whose gauges read NaN, an infinity or an integer past a float's
  range as nothing measured, like any gauge the parser cannot use: the round
  trip is the ping's job, and its `ts_ms` goes back unread;
* `hello_ok` and `hello_error`, whose parsers read strings only. Refusing
  either over a field the bridge never reads would lose the binding, or miss
  the rejection.
"""

from __future__ import annotations

import json
from typing import Any, Tuple

# The least integer `float()` cannot hold: it rounds to an infinity, and raises.
PAST_A_FLOAT = 2**1024 - 2**970


class _NotFinite(Exception):
    """NaN, either infinity, or a literal past a float's range."""


def _finite_float(text: str) -> float:
    value = float(text)
    if value - value != 0:  # true only of NaN and the infinities
        raise _NotFinite(text)
    return value


# Integers keep the decoder's own reading: a Python int is never NaN or infinite.
_FINITE = json.JSONDecoder(parse_constant=_finite_float, parse_float=_finite_float)


def loads(raw: str) -> Tuple[Any, bool]:
    """The decoded frame, and whether every number in it is finite.

    A frame that is not is decoded a second time, as before, so the caller
    can still read its type and the three frames it reads anyway. Only such a
    frame takes the second pass, so a finite one costs no more than it did.
    Raises what `json.loads` raises."""
    try:
        return _FINITE.decode(raw), True
    except _NotFinite:
        return json.loads(raw), False
