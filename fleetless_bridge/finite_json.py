# SPDX-License-Identifier: Apache-2.0
"""A cloud frame's JSON, and whether every number in it is one a float holds.

Python's decoder reads the bare tokens `NaN`, `Infinity` and `-Infinity`,
which JSON does not have, and turns a literal past a float's range, such as
`1e999`, which JSON does have, into an infinity. None of them belongs in a ROS
message: `std::clamp(NaN, lo, hi)` is NaN, so it gets past the limits a robot
sets on its own side. Caught here, while the text is decoded, so that no field
of any frame is missed.

An integer past a float's range (a 401-digit one, say) is finite and stays a
Python int, but the first `float()` or division it meets raises
`OverflowError`: in the parser (`rate_throttle_hz`), or in the runtime
(`patience_ms / 1000.0`, a failsafe's `timeout_ms`, a camera's `fps`, a
`numeric.scale`, a float field's value). It is refused here too.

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
import re
from typing import Any, Optional, Tuple

# The least integer `float()` cannot hold: it rounds to an infinity, and raises.
PAST_A_FLOAT = 2**1024 - 2**970


class _Unholdable(Exception):
    """A number a float cannot hold; its argument is the refusal's sentence."""


def _finite_float(text: str) -> float:
    value = float(text)
    if value - value != 0:  # true only of NaN and the infinities
        raise _Unholdable("frame has a number that is not finite")
    return value


def _int_a_float_holds(text: str) -> int:
    value = int(text)
    # 308 digits stay below 1e308, short of a float's range; the sign is one more.
    if len(text) > 308 and abs(value) >= PAST_A_FLOAT:
        raise _Unholdable("frame has an integer past a float's range")
    return value


# Integers keep the decoder's own reading here, which costs nothing per integer.
_FINITE = json.JSONDecoder(parse_constant=_finite_float, parse_float=_finite_float)
# And are read through `_int_a_float_holds` here, a call per integer.
_HOLDABLE = json.JSONDecoder(
    parse_constant=_finite_float, parse_float=_finite_float, parse_int=_int_a_float_holds
)
# Overlapping: `123` among the samples is two pairs.
_TWO_DIGITS = re.compile(r"(?=[0-9][0-9])")


def _has_309_digits_in_a_row(raw: str, samples: str) -> bool:
    """Whether `raw` may hold an integer past a float's range, which has 309
    digits or more, given `samples`, every 154th character of it. Any 309
    characters in a row take in two consecutive multiples of 154, and the
    155 characters from one to the other. So such a run shows as two
    adjacent digits among the samples, with only digits between them. Never
    `False` for a frame that has one. `True` too for any run of 155 digits
    that starts at a multiple of 154, in a string as much as in a number
    (and `isdigit` takes any script's digits between the two samples).

    Such a frame takes the slower decoder, which reads it the same but for
    depth: each integer costs it a call, so a frame whose deepest value is
    an integer reaches the nesting limit 2 levels earlier on Python 3.10 and
    3 on 3.12 and 3.14. `parse_cloud_message` refuses it as nested too deep;
    nothing raises."""
    for pair in _TWO_DIGITS.finditer(samples):
        start = pair.start() * 154
        if raw[start : start + 155].isdigit():
            return True
    return False


def loads(raw: str) -> Tuple[Any, Optional[str]]:
    """The decoded frame, and `None`, or the sentence that refuses it if a
    number in it is one a float cannot hold.

    Such a frame is decoded a second time, as before, so the caller can still
    read its type and the three frames it reads anyway. Every other frame is
    decoded once. Raises what `json.loads` raises."""
    decoder = _FINITE
    # Shorter than 309 characters, or no two adjacent digits among every
    # 154th, as nearly every frame is: no integer past a float's range.
    if len(raw) > 308:
        samples = raw[::154]
        if _TWO_DIGITS.search(samples) and _has_309_digits_in_a_row(raw, samples):
            decoder = _HOLDABLE
    try:
        return decoder.decode(raw), None
    except _Unholdable as unholdable:
        return json.loads(raw), str(unholdable)
