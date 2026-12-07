# SPDX-License-Identifier: Apache-2.0
"""Field extraction, message -> JSON rules, scale/offset and rate policies —
real ROS message types throughout, not synthetic stand-ins, so the IDL
quirks (nested messages in short form, `float`/`double` not
`float32`/`float64`, `sequence<uint8>` for byte arrays) are real."""

import base64  # noqa: I001
import json

import pytest
from geometry_msgs.msg import PoseStamped
from sensor_msgs.msg import BatteryState, CompressedImage, JointState

from fleetless_bridge.protocol import datapoint_message
from fleetless_bridge.sampling import (
    FieldPathError,
    AverageHzPolicy,
    MaxHzPolicy,
    SendEveryPolicy,
    apply_scale_offset,
    extract_value,
    message_to_json,
    rate_policy,
    resolve_field,
    value_to_json,
)


# --- resolve_field ------------------------------------------------------------


def test_a_null_field_resolves_to_the_whole_message_type():
    assert resolve_field(BatteryState, None) == "sensor_msgs/msg/BatteryState"


def test_a_top_level_scalar_field_resolves_to_its_idl_type():
    assert resolve_field(BatteryState, "percentage") == "float"


def test_an_unknown_field_name_is_a_field_path_error():
    with pytest.raises(FieldPathError):
        resolve_field(BatteryState, "not_a_real_field")


def test_a_dotted_path_walks_through_a_nested_message():
    assert resolve_field(PoseStamped, "pose.position.x") == "double"


def test_indexing_into_a_sequence_field_resolves_to_the_item_type():
    assert resolve_field(JointState, "position[0]") == "double"


def test_indexing_into_a_non_array_field_is_a_field_path_error():
    with pytest.raises(FieldPathError):
        resolve_field(BatteryState, "percentage[0]")


def test_nested_arrays_are_rejected_ros_has_none():
    with pytest.raises(FieldPathError):
        resolve_field(JointState, "position[0][0]")


# --- extract_value + value_to_json --------------------------------------------


def test_extracting_a_scalar_field():
    msg = BatteryState()
    msg.percentage = 0.755
    assert extract_value(msg, "percentage") == pytest.approx(0.755)


def test_extracting_through_a_nested_message():
    msg = PoseStamped()
    msg.pose.position.x = 1.5
    assert extract_value(msg, "pose.position.x") == 1.5


def test_extracting_an_indexed_sequence_element():
    msg = JointState()
    msg.position = [1.0, 2.0, 3.0]
    assert extract_value(msg, "position[1]") == 2.0


def test_a_byte_sequence_becomes_base64():
    msg = CompressedImage()
    msg.data = [1, 2, 3, 255]
    value = extract_value(msg, "data")
    encoded = value_to_json(value, resolve_field(CompressedImage, "data"))
    assert encoded == base64.b64encode(bytes([1, 2, 3, 255])).decode("ascii")


def test_a_numeric_sequence_becomes_a_plain_list():
    msg = JointState()
    msg.position = [1.0, 2.0]
    value = extract_value(msg, "position")
    assert value_to_json(value, resolve_field(JointState, "position")) == [1.0, 2.0]


def test_whole_message_conversion_nests_messages_as_objects():
    msg = PoseStamped()
    msg.header.frame_id = "map"
    msg.header.stamp.sec = 7
    msg.header.stamp.nanosec = 500
    msg.pose.position.x = 1.0
    msg.pose.position.y = 2.0
    msg.pose.position.z = 3.0
    msg.pose.orientation.w = 1.0

    result = message_to_json(msg)

    # builtin_interfaces/Time has just sec/nanosec ints, so {sec, nanosec}
    # falls straight out of the generic nested-message rule.
    assert result["header"]["stamp"] == {"sec": 7, "nanosec": 500}
    assert result["header"]["frame_id"] == "map"
    assert result["pose"]["position"] == {"x": 1.0, "y": 2.0, "z": 3.0}
    assert result["pose"]["orientation"] == {"x": 0.0, "y": 0.0, "z": 0.0, "w": 1.0}


def test_a_field_pointing_at_a_nested_message_converts_just_that_subtree():
    msg = PoseStamped()
    msg.pose.position.x = 9.0
    value = extract_value(msg, "pose.position")
    assert value_to_json(value, resolve_field(PoseStamped, "pose.position")) == {
        "x": 9.0,
        "y": 0.0,
        "z": 0.0,
    }


# --- non-finite floats --------------------------------------------------------


def test_a_non_finite_scalar_field_becomes_null():
    """JSON has no `NaN`/`Infinity`. `json.dumps`' default `allow_nan=True`
    writes a bare literal Python accepts but `JSON.parse` refuses, so one
    unmeasured field costs the whole frame; `null` is the JSON reading of
    "not measured"."""
    msg = BatteryState()
    msg.percentage = float("nan")
    value = extract_value(msg, "percentage")
    assert value_to_json(value, resolve_field(BatteryState, "percentage")) is None


def test_non_finite_sequence_elements_become_null_and_finite_ones_stay():
    msg = JointState()
    msg.position = [1.0, float("nan"), float("inf"), float("-inf"), 2.0]
    value = extract_value(msg, "position")
    assert value_to_json(value, resolve_field(JointState, "position")) == [
        1.0,
        None,
        None,
        None,
        2.0,
    ]


def test_a_whole_message_maps_each_non_finite_field_to_null():
    msg = JointState()
    msg.position = [557.0875, 79.075]
    msg.effort = [float("nan"), float("nan")]
    msg.velocity = [float("inf"), float("-inf")]

    result = message_to_json(msg)

    assert result["position"] == [557.0875, 79.075]
    assert result["effort"] == [None, None]
    assert result["velocity"] == [None, None]


def test_a_datapoint_with_non_finite_floats_is_valid_json():
    """The wire claim: what a current bridge sends is valid JSON.
    `parse_constant` fires on a bare `NaN`/`Infinity` literal — exactly the
    tokens `JSON.parse` refuses — so this fails if one reaches the bytes."""
    msg = JointState()
    msg.effort = [float("nan"), float("nan")]
    frame = datapoint_message("joint_states", message_to_json(msg), 1234)

    def reject_bare_literal(literal):
        raise AssertionError("bare {} literal on the wire".format(literal))

    parsed = json.loads(frame, parse_constant=reject_bare_literal)
    assert parsed["value"]["effort"] == [None, None]


# --- scale/offset ---------------------------------------------------------------


def test_scale_and_offset_apply_to_a_numeric_value():
    assert apply_scale_offset(0.5, scale=100, offset=0) == pytest.approx(50.0)
    assert apply_scale_offset(10, scale=2, offset=3) == 23


def test_scale_and_offset_are_skipped_when_neither_is_set():
    assert apply_scale_offset(0.5, scale=None, offset=None) == 0.5


def test_scale_and_offset_never_touch_a_non_numeric_value():
    assert apply_scale_offset({"x": 1}, scale=100, offset=0) == {"x": 1}
    assert apply_scale_offset([1, 2], scale=100, offset=0) == [1, 2]


def test_scale_and_offset_never_touch_a_bool_even_though_its_an_int_in_python():
    assert apply_scale_offset(True, scale=100, offset=0) is True


def test_a_scaled_value_past_a_floats_range_goes_out_as_null():
    """Finite numbers can overflow: 21.5 times 1e308 is an infinity, which
    `json.dumps` writes as a bare `Infinity` and the cloud's `JSON.parse`
    refuses with the whole frame. `null`, as for any value that is not
    finite (`_finite_or_null`)."""
    assert apply_scale_offset(21.5, scale=1e308, offset=0) is None
    assert apply_scale_offset(21.5, scale=-1e308, offset=None) is None
    assert apply_scale_offset(1e308, scale=None, offset=1e308) is None
    assert apply_scale_offset(1.5, scale=1e308, offset=0) == 1.5e308


# --- rate policies ------------------------------------------------------------


def test_max_hz_sends_the_first_sample_then_drops_until_the_interval_passes():
    policy = MaxHzPolicy(hz=2.0)  # one sample every 0.5s
    assert policy.should_send(1, now=0.0) is True
    assert policy.should_send(2, now=0.2) is False
    assert policy.should_send(3, now=0.6) is True
    assert policy.should_send(4, now=0.65) is False


def test_max_hz_does_not_collapse_toward_half_rate_when_capped_near_the_source_rate():
    """A cap at the source's own rate lost about a third of samples in
    practice (10 Hz source, 10 Hz cap -> 6.58 Hz measured): a strict `>=`
    against the last *accepted* time makes one barely-early sample cost the
    next one too, and the baseline never advances on a rejection — so a
    source only fractionally faster (real jitter, not a faster source) keeps
    missing by a shrinking-then-resetting margin.

    Reproduced deterministically with a synthetic source 0.1% faster than
    the cap — not real jitter, same mechanism. Without tolerance this
    collapses toward half rate; the shape is what matters here, not the
    exact number."""
    policy = MaxHzPolicy(hz=10.0)  # one sample every 0.1s
    ticks = 200
    accepted = 0
    now = 0.0
    for i in range(ticks):
        now = i * 0.0999  # a source only trivially faster than the 10 Hz cap
        if policy.should_send(i, now=now):
            accepted += 1
    effective_hz = accepted / now
    # Only trivially faster than the 10 Hz cap: the rate should stay close
    # to 10 Hz, not collapse toward half — the unfixed policy measures
    # ~5.0 Hz on this exact sequence.
    assert effective_hz > 9.0


def test_no_ceiling_sends_a_repeated_value_rather_than_deduplicating_it():
    # Replaces a deduplicating policy. A battery steady at 87 % is the
    # ordinary case — most datapoints carry no rate_throttle_hz at all — and
    # dropping repeats made one publish once, then go silent for hours: an
    # empty history the customer is billed for, with retention on, and
    # nothing flagging a fault.
    policy = SendEveryPolicy()
    assert policy.should_send(87, now=0.0) is True
    assert policy.should_send(87, now=1.0) is True
    assert policy.should_send(87, now=2.0) is True


def test_no_ceiling_sends_a_repeated_whole_message_too():
    policy = SendEveryPolicy()
    assert policy.should_send({"x": 1}, now=0.0) is True
    assert policy.should_send({"x": 1}, now=1.0) is True


def test_rate_policy_builds_the_right_policy_from_the_wire_config():
    assert isinstance(rate_policy(5), MaxHzPolicy)


def test_no_ceiling_and_a_zero_ceiling_are_the_same_answer():
    """`0` is in range on the wire (`rate_throttle_hz` bounds `0..20`) and
    means the same as an omitted field: no throttling. Both must become "no
    policy" here — `MaxHzPolicy` divides by `hz`."""
    assert isinstance(rate_policy(None), SendEveryPolicy)
    assert isinstance(rate_policy(0), SendEveryPolicy)
    assert isinstance(rate_policy(0.0), SendEveryPolicy)


# --- AverageHzPolicy ----------------------------------------------------------


def test_average_hz_holds_its_rate_over_a_stream_that_is_already_throttled():
    """The reason this exists beside `MaxHzPolicy`.

    A minimum gap is exactly right for a ceiling on a raw topic and exactly
    wrong for one applied to a stream some other policy has already thinned:
    on a 5.56 Hz grid a 5 Hz minimum interval never falls due at the right
    moment, so every second sample is skipped and the result is 2.8 Hz, not
    5. Spending a credit instead makes the long-run rate the one asked for,
    whatever grid the arrivals land on."""
    policy = AverageHzPolicy(hz=5.0)
    grid = 0.18  # 5.56 Hz, what a 6 Hz MaxHzPolicy admits from a fast topic
    sent = sum(1 for i in range(200) if policy.should_send(i, i * grid))
    rate = sent / (200 * grid)
    assert 4.9 <= rate <= 5.1


def test_average_hz_lets_a_stream_slower_than_its_rate_through_untouched():
    policy = AverageHzPolicy(hz=5.0)
    assert all(policy.should_send(i, i * 0.5) for i in range(20))


def test_average_hz_does_not_bank_a_long_silence_into_a_burst():
    """Credit is capped, so a datapoint quiet for an hour does not come back
    with an hour of samples the ceiling was supposed to prevent."""
    policy = AverageHzPolicy(hz=5.0)
    policy.should_send(0, 0.0)
    burst = sum(1 for i in range(50) if policy.should_send(i, 3600.0))
    assert burst <= 2
