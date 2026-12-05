# SPDX-License-Identifier: Apache-2.0
"""What an applied config entry holds at runtime: a datapoint subscription, and
an action, service or publisher with its message template.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from fleetless_bridge import sampling
from fleetless_bridge.runtime_goals import GoalTracker


@dataclass
class _Subscription:
    topic: str
    type_name: str
    message_class: type
    field: Optional[str]
    field_type_str: str
    scale: Optional[float]
    offset: Optional[float]
    rate: sampling.RatePolicy
    buffer_enabled: bool = False
    #: What `rate_throttle_hz` asked for, kept alongside the policy built from
    #: it: low-bandwidth mode has to compare the configured rate against its
    #: own ceiling, and a `RatePolicy` does not say what rate it holds.
    configured_hz: Optional[float] = None
    #: `low_bandwidth: keep` — this datapoint is exempt from the mode's cap.
    keep: bool = False
    #: The mode's ceiling for this slug while it bites, else `None`. Held
    #: beside `rate` rather than overwriting it, so leaving the mode restores
    #: the configured rate with one assignment and no rebuild — but the two
    #: are never chained; see `_on_message`.
    cap: Optional[sampling.RatePolicy] = None
    handle: object = None  # the rclpy Subscription, set once created


# Every entry that builds a message carries two things the 3.0 format
# introduced: `message`, the template the developer wrote, and
# `shared_messages`, the `messages:` map a `message: ${name}` reference
# resolves against. The map is config-wide rather than per-entry, but it is
# stored per entry and refreshed on every apply so that an entry is complete on
# its own: `_invoke_action` and `_publish` run long after the apply that
# configured them, and a single
# runtime-level copy would have to be kept in step by five apply passes
# instead of by the three that actually build messages.


@dataclass
class _ActionEntry:
    ros_name: str
    type_name: str
    action_class: type
    # `{}` is an empty Goal, and it is the only spelling of one: the parser
    # normalises an absent `message` to `{}`, so None must not be reachable
    # here either — two spellings of "nothing to send" is one too many.
    message: object = field(default_factory=dict)
    parameters: dict = field(default_factory=dict)
    shared_messages: dict = field(default_factory=dict)
    client: object = None  # the rclpy ActionClient, set once created
    tracker: Optional[GoalTracker] = None
    # `_check_action_server_liveness`'s debounce state, one per *action*
    # rather than one per goal: `server_is_ready()` is a fact about
    # the action/client pair, not about any one goal on it, and an action
    # can now hold several concurrent active goals (own and/or external)
    # at once, all of which stop being discoverable together the moment
    # the server itself goes. See that method for how these four are used.
    liveness_since: Optional[float] = None
    liveness_confirmed_ready: bool = False
    liveness_first_tick: Optional[float] = None
    liveness_logged: bool = False


@dataclass
class _ServiceEntry:
    ros_name: str
    type_name: str
    service_class: type
    message: object = field(default_factory=dict)  # `{}` is an empty Request; see _ActionEntry
    parameters: dict = field(default_factory=dict)
    shared_messages: dict = field(default_factory=dict)
    client: object = None  # the rclpy Client, set once created


@dataclass
class _PublisherEntry:
    topic: str
    type_name: str
    message_class: type
    message: object = field(default_factory=dict)  # the publish template; see _ActionEntry
    parameters: dict = field(default_factory=dict)
    shared_messages: dict = field(default_factory=dict)
    # The failsafe as a finished tree — already dereferenced and already
    # proven to hold no placeholder (params.resolve_failsafe_body), because
    # the moment it is needed is an emergency.
    failsafe_body: object = None
    timeout_ms: int = 0
    quiet_timeout_ms: int = 0
    # When a client's publish last went out; `None` while nobody has
    # published. The failsafe process keeps its own clock; this one is for
    # reading, not for firing.
    last_activity_at: Optional[float] = None
