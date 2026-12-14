# SPDX-License-Identifier: Apache-2.0
"""The bridge half of the bridge ↔ cloud wire protocol.

The message shapes mirror the contracts artifacts (`bridge-hello`,
`bridge-pong`, `cloud-ping`, `cloud-hello-ok`, `cloud-hello-error`,
`cloud-config`, `bridge-config-applied`, `cloud-introspect-request`,
`bridge-introspect`, `cloud-type-request`, `bridge-type-definitions`,
`datapoint-frame`, `bridge-link-mode`, and the `cloud-invoke`,
`cloud-cancel`, `bridge-cancel-result`, `cloud-publish`,
`bridge-job-update`, `bridge-job-lost` — plus `bridge-hello` growing
`active_jobs`, `{job_id, slug, state}` per entry (renamed from
`active_job_ids`, the `cloud-invoke`/`cloud-cancel` gaining
`patience_ms`/`job_id`, and the `cloud-camera-start`/`-stop` gaining
`request_id`); copies of those schemas live in `test/contracts/schema/` and
the suite validates every frame against them in both directions.

Parsing is deliberately forgiving. A message this version does not understand
is reported as `Unknown` rather than raising, so that a newer cloud speaking a
richer protocol cannot take an older bridge off the air. The same leniency
applies to a `config` frame that is present but malformed in some field: the
whole frame becomes `Unknown` rather than raising, and rather than trying to
salvage individual datapoint entries — per-entry tolerance belongs to
*applying* a well-formed config (config.py), not to parsing the wire frame.

In 3.0, `doc` is the `fleetless.yaml` document, and every section in it
is a **mapping keyed by slug** rather than a list of entries carrying their
own slug. A parameter is likewise keyed by a short name, and that name is a
free-standing identifier — not a path into the message. What a caller's value
fills is decided by where the developer wrote `${name}` in the entry's
`message` template (`templates.py`), which is a wholesale replacement for the
dotted-field-path scheme below and does not migrate: no 2.x document stays
parseable.

Also new in 3.0: a camera's credentials live **inside its own source**, and
the wire-only `credentials` map beside `doc` is gone with the `credentials_ref`
that named into it. One place for a camera's password, so there is no second
place for it to disagree with.

Cameras: `cameraConfig.topic`/`.type` are replaced by `source`, a discriminated
union on `kind` (`ros | rtsp | mjpeg | v4l2`) — a breaking change,
deliberately not migrated: no 2.x document stays parseable.

Jobs: actions, services and publishers are jobs uniformly — a service call mints a job exactly like an action invoke, and
only the REST/realtime layer above the bridge tells them apart, so `Invoke`
covers both. Parameters are **flat on the wire, keyed by the parameter's own
short name**, for invoke, call *and* publish alike — `Publish`'s `message`
field is despite its name the same flat, caller-supplied shape as
`Invoke.params`, not a nested ROS message body. The nested whole messages are
a publisher's `message` and its `failsafe.message`, authored once by the
developer against the type — they live in `Config`, not in any per-command
frame.

The bridge → cloud direction is built rather than parsed. `graph` and
`definitions`/`unresolved` are accepted here as plain dicts/lists already
shaped like the contracts artifacts (`ros graph` and `type field tree`) — they
are assembled by `introspection.py`, which is where those shapes are defined
and kept in step with the schema; this module only frames them onto the wire.
"""  # noqa: E501

from __future__ import annotations

import json
import pathlib
import re
import struct
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    List,
    NamedTuple,
    Optional,
    Sequence,
    Tuple,
    TypedDict,
    Union,
)

from fleetless_bridge import finite_json


class FileLimit(TypedDict):
    max_bytes: int
    size_bytes: Optional[int]


AssetFailureTuple = Tuple[str, str, Optional[Dict[str, int]], Optional[FileLimit]]

# Read from the vendored contracts constants, not typed here: until 2026-09
# the `2` was a literal on both sides of the wire and one test stood between
# them and drift. `ros_runtime.py` loads the same file — two readers of one
# file is fine, two literals is not.
_CONSTANTS_PATH = pathlib.Path(__file__).with_name("contracts_constants.json")
with _CONSTANTS_PATH.open("r", encoding="utf-8") as _f:
    _CONSTANTS = json.load(_f)

#: The protocol version this bridge speaks, sent in every hello.
PROTOCOL_VERSION: int = _CONSTANTS["PROTOCOL_VERSION"]
#: The window the cloud serves: one entry per protocol version, saying which
#: bridge release first spoke it and when it was deprecated (`None` while it
#: is current). The cloud decides; this copy is what the package can answer
#: with offline.
PROTOCOL_VERSIONS: List[Dict[str, Any]] = _CONSTANTS["PROTOCOL_VERSIONS"]
#: The newest bridge release the contracts knew about when they were built —
#: one release behind after every bridge release, by construction.
LATEST_BRIDGE_VERSION: str = _CONSTANTS["LATEST_BRIDGE_VERSION"]
#: The fallbacks for every low-bandwidth setting, read rather than typed for
#: the reason above: these same eight values are the ROS parameters' defaults
#: and the console's placeholders, and a default written down twice ends up
#: disagreeing with itself. `link_mode.py` is what reads them.
LOW_BANDWIDTH_DEFAULTS: Dict[str, Any] = _CONSTANTS["LOW_BANDWIDTH_DEFAULTS"]
#: The fallbacks for the `live` section, read for the same reason. Two keys:
#: `max_packet_bytes`, the largest RTP packet the bridge sends, and `encoder`,
#: what encodes live video. `live_settings.py` is what reads them.
LIVE_DEFAULTS: Dict[str, Any] = _CONSTANTS["LIVE_DEFAULTS"]
#: The bounds of the same settings: `{"min": …, "max": …}` for a number,
#: `{"values": […]}` for a name. The cloud refuses a document outside them
#: when it is published; the bridge refuses a ROS parameter outside them with
#: the same numbers and the same list, read and not typed.
LIVE_BOUNDS: Dict[str, Dict[str, Any]] = _CONSTANTS["LIVE_BOUNDS"]
#: The largest text frame this bridge sends, in serialised UTF-8 bytes: the
#: cloud closes the socket at 2 MiB with 1009, and the bridge would reconnect
#: into the same frame. A datapoint value over it is dropped and reported
#: (`datapoint_dropped_message`), a job frame sheds feedback and then its
#: result (`fit_job_update`, `fit_job_status`), a graph is cut to fit
#: (`fit_introspect_message`), and the writer refuses anything else over it.
BRIDGE_FRAME_MAX_BYTES: int = _CONSTANTS["BRIDGE_FRAME_MAX_BYTES"]


def frame_bytes(payload: str) -> int:
    """The size the cloud's socket limit counts: the frame's UTF-8 bytes.
    `json.dumps` escapes to ASCII by default, so this equals `len(payload)`
    for every frame built here; it is measured anyway, because the limit is
    a byte limit and a frame built some other way need not be ASCII."""
    return len(payload.encode("utf-8"))


# The `fleetless.yaml` format version — `doc.fleetless`. Still a hand-kept
# literal on both sides of the wire, which `PROTOCOL_VERSION` above stopped
# being: contracts' `FLEETLESS_FORMAT_VERSION` exports no artifact constant
# to vendor, so there is nothing here to read it from.
# Deliberately not called a version anywhere it could be read as the
# published-configuration counter `Config.version` holds: those are two
# different numbers.
FLEETLESS_FORMAT_VERSION = 1

# A hello refused for one of these reasons will be refused again for as long as
# the robot's configuration stays as it is: retrying only hammers the cloud
# with a token it has already rejected.
#
# `protocol_mismatch` left this set with the version window: a cloud that
# refuses a version today may serve it after its own next deploy is rolled
# back, and a robot that exits leaves its supervisor respawning it every five
# seconds. The client waits out a long delay before that exit instead.
TERMINAL_HELLO_ERROR_CODES = frozenset({"invalid_token"})

#: The one hello-error code the client treats neither as terminal nor as an
#: ordinary retry: the refusal is about the package on disk, so the wait
#: before the exit is measured in minutes rather than seconds (`client.py`).
VERSION_REFUSED_CODE = "protocol_mismatch"

# Why a camera_state frame was sent (`bridgeCameraState.cause` in the wire
# contracts). Required on every frame, not just the unsolicited ones:
# {publishing: false, error: None} used to mean three different things — an
# answer to camera_stop, a stream stopped by a config change, and a source
# that recovered — distinguishable only by the cloud remembering what it saw
# before. Every sender already knows its own reason, so this says it rather
# than making the cloud infer it.
CAMERA_STATE_CAUSE_COMMAND = "command"  # answers a camera_start/camera_stop
CAMERA_STATE_CAUSE_SOURCE = "source"  # unsolicited: the source's own health changed
CAMERA_STATE_CAUSE_CONFIG_CHANGE = "config_change"  # a config change stopped this stream
CAMERA_STATE_CAUSE_LIVE_LOST = "live_lost"  # publishing ended unexpectedly after it started

# Why one `bridgeAssetProgress.failed` entry did not make it into the store
# (`assetFailure` in the wire contracts). Six producers wrote three
# different facts into a flat `string[]` indistinguishably —
# reconciliation could not tell "no longer referenced" from "referenced and
# not delivered", and the console printed all of them, including the
# literal `robot_description`, under "these meshes could not be resolved".
# `unresolvable` is the ONLY kind a reconciliation may treat as gone — see
# ros_runtime.py's own call sites for which producer emits which kind and
# why.
ASSET_FAILURE_KIND_UNRESOLVABLE = (
    "unresolvable"  # names nothing this bridge can find, or escapes its package
)
ASSET_FAILURE_KIND_UPLOAD_FAILED = "upload_failed"  # the bytes exist; the transfer did not succeed
# `refused` covers both "never attempted": the array's own
# collective-overflow sentinel, which has no numbers behind it, and an
# upload the robot's asset store had no room for, which carries the
# cloud's three. There was a fourth kind, `too_large`, for a per-file
# ceiling the bridge enforced itself; the store replaced it, and the
# bridge no longer knows a limit to compare anything against.
ASSET_FAILURE_KIND_REFUSED = "refused"  # never attempted — the store was full, the file was over the cloud's per-file limit, or a producer-side ceiling  # noqa: E501

# Which kind of exposure a `config_applied` error belongs to (contracts
# `applyErrorKind`) — a closed enum, unlike `ApplyError.code` below. Known at
# all five apply call sites (ros_runtime.py) and at `client.py`'s
# `_apply_or_report`, which used to receive only a human label for a log
# line ("the configuration", "the actions", ...) — not the kind, and "the
# configuration" was the datapoint pass.
APPLY_ERROR_KIND_DATAPOINT = "datapoint"
APPLY_ERROR_KIND_ACTION = "action"
APPLY_ERROR_KIND_SERVICE = "service"
APPLY_ERROR_KIND_PUBLISHER = "publisher"
APPLY_ERROR_KIND_CAMERA = "camera"
#: Not an exposure kind like the five above: the `low_bandwidth` section
#: configures the bridge rather than exposing anything, so it has no slug of
#: its own and names itself in both fields. It is a kind because a developer
#: reading a `config_applied` has to be able to tell a datapoint that would
#: not apply from a mode setting that would not resolve.
APPLY_ERROR_KIND_LOW_BANDWIDTH = "low_bandwidth"

# `ApplyError.code` values this bridge actually produces (contracts:
# deliberately a bounded string, not an enum — a classification the bridge
# introduces does not need the cloud taught first). Exactly the
# classifications the apply path really makes today; adding one
# without first checking where it would actually be raised from is exactly
# the defect this design avoids (see ros_runtime.py's five apply loops and
# client.py's `_apply_or_report`).
APPLY_ERROR_CODE_FIELD_PATH_INVALID = "field_path_invalid"  # FieldPathError (sampling.py)
APPLY_ERROR_CODE_WHOLE_KIND_FAILED = "whole_kind_failed"  # _apply_or_report's catch, slug '*'
APPLY_ERROR_CODE_UNKNOWN = "unknown"  # everything else the per-slug broad catch sees
# The `low_bandwidth` section did not resolve — `LowBandwidthSettings.resolve`
# raised, and the bridge kept the settings it had. Carried on
# `APPLY_ERROR_KIND_LOW_BANDWIDTH`, whose slug is the section's own name;
# the message is the sentence naming the key and the rule.
APPLY_ERROR_CODE_LOW_BANDWIDTH_INVALID = "low_bandwidth_invalid"

# Close codes the cloud uses (frozen with the cloud): 4000 supersede,
# 4002 hello timeout, 4003 pong timeout. Only supersede is terminal — it means
# another bridge now owns this robot, and reconnecting would kick that one off
# in turn, leaving two bridges trading the robot back and forth forever.
#
# **A literal, unlike the two below**, because contracts exports no constant
# for it: `exportedConstants` carries what a non-TypeScript consumer has to
# vendor, and supersede is not in it. One number on both sides of the wire
# with a test pinning it (test_client_reconnect.py), which is the
# arrangement the other two just left.
CLOSE_CODE_SUPERSEDED = 4000

# The cloud closes with this when the robot this connection was authenticated
# as no longer exists — a developer deleted it. Deliberately distinct
# from every other close code: a token that was valid a second ago is
# indistinguishable from one that was revoked unless the cloud says which,
# and without this code the bridge would reconnect forever against a robot
# that will never come back — a permanent load on the cloud, and a robot on
# someone's shelf whose logs say nothing more useful than "connection
# closed". Terminal, the same way CLOSE_CODE_SUPERSEDED is: nothing about
# this process starting over will change the answer.
CLOSE_CODE_ROBOT_DELETED: int = _CONSTANTS["CLOSE_ROBOT_DELETED"]

# The cloud closes with this when this robot's token was rotated in the
# console: the credential this process holds will be refused from now on,
# and no amount of reconnecting produces the new one. Its own code rather
# than `CLOSE_CODE_ROBOT_DELETED` because the two need different sentences
# on the robot's own logs — a deleted robot is somebody's decision to undo
# in the console, a rotated token is a restart with the new value, and an
# operator reading "this robot was deleted" would go looking for the wrong
# thing. Terminal for the same reason both the others are.
#
# **Read from the vendored constants, with the one above.** Both were
# hand-kept literals on either side of the wire until contracts started
# exporting them, which is the same drift `PROTOCOL_VERSION` was in: two
# numbers that agree today and a test standing between them and the day
# they do not.
CLOSE_CODE_TOKEN_ROTATED: int = _CONSTANTS["CLOSE_TOKEN_ROTATED"]


class ApplyError(NamedTuple):
    """One thing that did not apply during a config apply (`applyError` in
    the wire contracts). A `NamedTuple`, not a plain dataclass: every one of
    the five apply loops in ros_runtime.py already built a `(slug, message)`
    pair positionally
    (`errors.append((slug, str(exc)))`), and the existing suite reads a
    result back the same way (`errors[0][0]`) — widening the tuple in place
    keeps both call sites and that indexing working, while still giving
    every field a name for the entries that are new here (`kind`, `code`).

    `slug` is the exposure's slug, or `'*'` when `kind`'s whole apply pass
    raised before any individual slug was reached (`client.py`'s
    `_apply_or_report` catch) — a different claim from every other error:
    not "this slug is wrong" but "this kind was not applied at all and its
    slugs are in an unknown state".

    `code` is a bounded string, not an enum (contracts' own reasoning,
    matching `HelloError.code`): a string lets this bridge learn a new
    classification without the cloud being taught first. See the
    `APPLY_ERROR_CODE_*` constants above for the three this bridge produces
    today."""

    slug: str
    kind: str
    code: str
    message: str


@dataclass(frozen=True)
class HelloOk:
    """The cloud accepted the token and bound this connection to a robot.

    The window fields are optional on the wire (an older cloud sends none)
    and `None` here in that case."""

    robot_id: str
    protocol_status: Optional[str] = None
    sunset_at: Optional[str] = None
    latest_bridge_version: Optional[str] = None


@dataclass(frozen=True)
class HelloError:
    """The cloud refused the hello."""

    code: str
    message: str

    @property
    def terminal(self) -> bool:
        return self.code in TERMINAL_HELLO_ERROR_CODES


@dataclass(frozen=True)
class Ping:
    """The cloud's round-trip probe; `ts_ms` is the cloud's clock, not ours.

    Since protocol 3 it also carries the cloud's own two measurements of this
    link: `latency_ms`, the round trip of the last pong, and `lag_ms`, how far
    behind the datapoints are arriving. Both are the cloud's arithmetic, not
    the bridge's — only the cloud sees both ends — and both are `None` until
    it has something to measure, or when a protocol-2 cloud sends neither.
    `link_mode.py` weighs them against the dwell this side measures.
    """

    ts_ms: int
    latency_ms: Optional[int] = None
    lag_ms: Optional[int] = None


@dataclass(frozen=True)
class DatapointNumeric:
    """`numeric` — what to do with a numeric value before it is sent
    (`scale`, `offset`) and how to label it (`unit`). The group also carries
    `decimals`, which is display-only and deliberately not read here: the
    bridge sends the number, the console decides how many digits of it a
    person sees.

    Every member is optional, and an absent `numeric` is the same thing as an
    empty one — which is why `_parse_datapoint_config` produces this rather
    than `None` for a datapoint that has no `numeric` at all."""

    scale: Optional[float] = None
    offset: Optional[float] = None
    unit: Optional[str] = None


@dataclass(frozen=True)
class RetentionConfig:
    """`retention`, replacing the `buffer`.

    `enabled` is read on both sides. The cloud stores the datapoint's
    samples by it; the bridge switches the datapoint's buffer
    (`BacklogStore`) by it, and switching it off empties that buffer.
    `max_buffer_values` is the buffer's depth. `interval_seconds` is the
    cloud's alone: it is parsed here so the shape is read whole, and is
    **never read anywhere**; its own contracts doc comment says it is "how
    often a value is written to history — not how often it is sent".
    Contracts' `ROBOT_DATAPOINT_FIELDS` names the two the bridge acts on, and
    `test_ros_runtime.py` checks that list against what the runtime reads.

    `enabled` absent means off, which contracts states outright and gives the
    reason for: stored points are billed, so a default that turned history on
    would start charging for a value nobody asked to keep.

    `max_buffer_values` absent stays `None` rather than collapsing to `0`.
    Zero is a real depth ("buffer nothing") in `BacklogStore`, and absent is
    not that answer — it is no answer, and the caller that needs one picks it."""

    enabled: bool
    interval_seconds: Optional[int] = None
    max_buffer_values: Optional[int] = None


@dataclass(frozen=True)
class DatapointConfig:
    """One entry of a published config's `doc.datapoints`.

    `slug` is the mapping key `doc.datapoints` was read under, carried onto
    the entry so the five kinds keep one addressing story end to end.

    `rate_throttle_hz` is a plain ceiling, `None` meaning no throttling —
    which is also what a wire `0` means. The parser turns the one into the
    other, because `0` is in range on the wire and `MaxHzPolicy` divides by
    it.

    `low_bandwidth_keep` is the wire's `low_bandwidth: "keep"` as a flag: the
    field is a one-value enum on the wire, so there is nothing to carry but
    whether it is there. It exempts this datapoint from the low-bandwidth
    rate cap — the battery reading a stranded robot is judged by — and
    nothing else; its backfill still pauses with everyone else's."""

    slug: str
    topic: str
    type: str
    field: Optional[str]
    rate_throttle_hz: Optional[float]
    numeric: DatapointNumeric
    retention: RetentionConfig
    low_bandwidth_keep: bool = False


@dataclass(frozen=True)
class ParameterSpec:
    """One declared parameter of an action, service or publisher.

    A parameter is addressed by the short name it is keyed under in
    `parameters`, and that name is a free-standing identifier — not a path
    into the message. Where its value lands is decided by where the developer
    wrote `${name}` in the entry's `message` template.

    **A parameter is required exactly when it has no `default`.** There is no
    `required` field, here or on the wire: two spellings of one fact are two
    things to keep in agreement.

    `min_value`, `max_value`, `enum` and `regex` are enforced in the **cloud**,
    before anything reaches the robot. They are carried so the bridge holds
    the whole declaration, not so it can re-check them — a second enforcement
    point would be a second policy for one decision, and the later one always
    sees less."""

    type: str
    default: Optional[Union[str, float, bool]] = None
    min_value: Optional[float] = None
    max_value: Optional[float] = None
    enum: Optional[Tuple[Union[str, float], ...]] = None
    regex: Optional[str] = None
    description: Optional[str] = None


@dataclass(frozen=True)
class ActionConfig:
    """One entry of a published config's `doc.actions`.

    `message` is the Goal, written out in full, with `${name}` at the
    positions a caller may fill. **An absent `message` is an empty Goal**, not
    an error and not "send nothing": a Goal with no fields is the ordinary
    case for a great many actions, and the format's own reference example is
    exactly that. The parser normalises it to `{}` so nothing downstream has
    to remember which of two spellings it is looking at."""

    slug: str
    ros_name: str
    type: str
    message: Any
    parameters: Dict[str, ParameterSpec]


@dataclass(frozen=True)
class ServiceConfig:
    """One entry of a published config's `doc.services`. Same
    shape as `ActionConfig`, `message` included — `std_srvs/srv/Trigger` has
    no request fields at all, so an absent `message` (an empty Request) is
    the common case here rather than an edge one."""

    slug: str
    ros_name: str
    type: str
    message: Any
    parameters: Dict[str, ParameterSpec]


@dataclass(frozen=True)
class FailsafeConfig:
    """A publisher's failsafe: what to send, and how long a silence
    it takes to send it. `timeout_ms` used to be a sibling of `failsafe` on
    the publisher; it is inside it now, where the two halves of one decision
    sit together.

    `message` must resolve with no placeholder left in it — there is no
    caller to fill one, by construction.

    **The bridge is the only place that can check this in full.** The
    contracts refuse a placeholder in an *inline* failsafe body and says
    plainly that it cannot answer the case where `message` is a `${name}`
    reference into the shared `messages:` map —
    a schema over one publisher cannot see that map. The cloud's own
    whole-document validation is the other half; this side re-derives it after
    dereferencing, which is the only point at which the question is fully
    answerable. See `params.resolve_failsafe_body`.

    Getting this backwards is the dangerous direction: a comment saying the
    cloud already handles it is an invitation to delete the check that
    actually does."""

    timeout_ms: int
    message: Any


@dataclass(frozen=True)
class PublisherConfig:
    """One entry of a published config's `doc.publishers`.

    `message` is required here, unlike on an action or a service: a publisher
    with nothing to send is not a publisher.

    `quiet_timeout_ms` stays a sibling of `failsafe` rather than moving inside
    it — it answers a different question (how long another publisher's silence
    means this one may take the topic over), and grouping it with the failsafe
    timeout would suggest the two are variants of one setting."""

    slug: str
    topic: str
    type: str
    message: Any
    parameters: Dict[str, ParameterSpec]
    failsafe: FailsafeConfig
    quiet_timeout_ms: int


@dataclass(frozen=True)
class RosSource:
    """`kind: 'ros'` — a ROS image topic. `type` is
    `sensor_msgs/msg/Image` or `sensor_msgs/msg/CompressedImage`; the bridge
    subscribes to `topic` and converts either shape to the same BGR array
    (camera.py)."""

    topic: str
    type: str


@dataclass(frozen=True)
class RtspSource:
    """`kind: 'rtsp'`. `transport` is `'tcp'` or `'udp'`,
    defaulted to `'tcp'` by the cloud (contracts) but parsed leniently here
    too — same reasoning `_parse_retention` already gives for a defaulted
    field.

    `credentials` is the username/password pair as the developer
    wrote it **inside this source**, replacing the `credentials_ref` into a
    frame-level map that no longer exists. `None` means none was written,
    which still permits userinfo in `url` itself
    (camera_sources.resolve_credentials).

    `passthrough` is `True` only when the document says so: the bridge then
    forwards the camera's H.264 and neither decodes nor encodes video. Absent
    is `False`, today's decode and re-encode."""

    url: str
    transport: str
    credentials: Optional[Tuple[str, str]]
    passthrough: bool = False


@dataclass(frozen=True)
class MjpegSource:
    """`kind: 'mjpeg'` — a `multipart/x-mixed-replace` HTTP
    stream, optionally behind HTTP Basic auth (`credentials`, same shape and
    precedence as `RtspSource`)."""

    url: str
    credentials: Optional[Tuple[str, str]]


@dataclass(frozen=True)
class V4l2Source:
    """`kind: 'v4l2'` — a local capture device (e.g.
    `/dev/video0`). No network, no credentials."""

    device: str


CameraSource = Union[RosSource, RtspSource, MjpegSource, V4l2Source]


@dataclass(frozen=True)
class CameraConfig:
    """One entry of a published config's `doc.cameras`.
    `source` replaced `topic`/`type` — a breaking change, deliberately
    not migrated: no 2.x document stays parseable.
    `width`/`height`/`fps`/`bitrate_kbps` are the developer's control over
    the robot's own bandwidth — the bridge carries them, it does not
    choose them.

    **`snapshot_interval_seconds` is seconds, and used to be milliseconds.**
    The wire field was renamed *and* re-scaled in 3.0 ("same range,
    expressed in the unit a person uses"), so the same number now means
    something a thousand times different. It is held here in the unit it
    arrives in; whatever converts to milliseconds does so where it needs
    them, in sight of the constant that says so."""

    slug: str
    source: CameraSource
    width: int
    height: int
    fps: int
    bitrate_kbps: int
    snapshot_interval_seconds: int


@dataclass(frozen=True)
class Config:
    """The published configuration to apply. `version: 0` with nothing in it
    means nothing has been published for this robot yet.

    Every section is a **mapping keyed by slug**, not a list of entries
    carrying their own slug: a duplicate name is then a YAML syntax
    error rather than a rule somebody has to write. Each section defaults to
    empty — a document that configures no cameras omits `cameras` entirely
    rather than writing an empty one.

    `messages` holds the shared message templates a `message: ${name}` refers
    to, as opaque trees. They are validated structurally when they are
    resolved against a real ROS type, not here; this parser only checks that
    each is keyed by a slug and is not `null`.

    There is **no `credentials` member**. The wire-only map beside `doc` is
    retired: a camera's username and password live inside its own source
    (`RtspSource`/`MjpegSource`), so there is no second place for them to
    disagree with.

    `low_bandwidth` is the raw section, `{}` when absent — deliberately not
    parsed into a dataclass here. Every setting in it is optional and its
    defaults live in `LOW_BANDWIDTH_DEFAULTS`, so the resolution this parser
    would have to do is `link_mode.LowBandwidthSettings`'s job, once, where
    the ROS parameters are resolved against the same defaults. What this
    parser owes the caller is only that the section is a mapping.

    `live` is carried the same way and for the same reason: raw, `{}` when
    absent, resolved by `live_settings.LiveSettings` against the ROS
    parameter and `LIVE_DEFAULTS`."""

    version: int
    datapoints: Dict[str, DatapointConfig] = field(default_factory=dict)
    actions: Dict[str, ActionConfig] = field(default_factory=dict)
    services: Dict[str, ServiceConfig] = field(default_factory=dict)
    publishers: Dict[str, PublisherConfig] = field(default_factory=dict)
    cameras: Dict[str, CameraConfig] = field(default_factory=dict)
    messages: Dict[str, Any] = field(default_factory=dict)
    low_bandwidth: Dict[str, Any] = field(default_factory=dict)
    live: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class IntrospectRequest:
    """Asks for a fresh ROS graph snapshot."""

    request_id: str


@dataclass(frozen=True)
class TypeRequest:
    """Asks for the field trees of the given message type names."""

    request_id: str
    type_names: Tuple[str, ...]


@dataclass(frozen=True)
class CloudJobQuery:
    """Asks what this bridge currently knows about specific jobs, while
    connected — the cloud's alternative to guessing `bridge_timeout`.
    Answered with a `BridgeJobStatus` carrying the same `request_id`, on the
    same tier `job_update` uses (`_JobSource`) so it cannot be starved by
    telemetry. Every id not recognised at all — own, external, or never
    heard of — comes back in `unknown_job_ids` instead of `jobs`."""

    request_id: str
    job_ids: Tuple[str, ...]


@dataclass(frozen=True)
class CloudInvoke:
    """Run an action or a service call. The cloud minted
    `job_id` before sending this, so a job exists — and can eventually be
    reported `lost` — even if this frame itself never reaches us. `params` is
    flat, keyed by each declared parameter's **short name** (`{"speed":
    0.5}`); the values are substituted into the entry's `message` template at
    the `${name}` positions the developer wrote, on the way into ROS (see
    `templates.py` and `params.py`).

    `patience_ms` is how long this one call is worth waiting for,
    already resolved by the cloud — required here, unlike at REST, because
    by the time the frame is on this socket somebody has decided (contracts'
    own doc comment). Used for goal acceptance in place of the constant
    `GOAL_ACCEPT_TIMEOUT_S` (ros_runtime.py) used to be — see
    `RuntimeJobs._invoke_action`."""

    job_id: str
    slug: str
    params: Dict[str, Any]
    patience_ms: int


@dataclass(frozen=True)
class CloudCancel:
    """Cancel — a real ROS goal cancel, not a local forget.

    `job_id` says *which* job: `None` means today's behaviour, cancel
    whatever is running on `slug` (a real request — an operator hitting
    stop). A non-`None` id that does not match what is currently running on
    `slug` must cancel **nothing** and must not fall back to the slug — a
    caller who named an id has ruled out "whatever is running" as the
    answer (see `RuntimeJobs._cancel_job`).

    `request_id` (protocol 5, required) is echoed on the `cancel_result`
    that answers this frame, so the cloud can tell its caller what the
    action server said.

    `own_only` (fleetless#84): `True` limits the cancel to a job this
    bridge started itself and holds — the cloud sets it on the cancels it
    sends on its own (a republish's reset), never on a user's. Absent on
    the wire is `False`, today's meaning."""

    request_id: str
    slug: str
    job_id: Optional[str]
    own_only: bool = False


@dataclass(frozen=True)
class CloudPublish:
    """One publish to a configured publisher. `message` is flat and keyed by
    each declared parameter's short name, exactly like `CloudInvoke.params`
    — *not* the nested message body `PublisherConfig.message` carries. Its
    name is a wire name and predates the template format; what arrives here
    is a bag of parameter values, not a message."""

    slug: str
    message: Dict[str, Any]


@dataclass(frozen=True)
class CloudCameraStart:
    """Start publishing this camera live. The **cloud** mints
    `room`/`token`, for the same reason it mints a `job_id` before asking
    anything: the side that owns the refcount must own the identity
    of the stream, or the robot could end up publishing into a room nobody
    is watching.

    `request_id` names this attempt, and must be echoed on the
    `camera_state` that answers it — see `bridge_camera_state_message`."""

    slug: str
    url: str
    room: str
    token: str
    request_id: str


@dataclass(frozen=True)
class CloudCameraStop:
    """The last live viewer left; stop publishing (refcount).

    `request_id`, same meaning as `CloudCameraStart.request_id`."""

    slug: str
    request_id: str


@dataclass(frozen=True)
class CloudAssetRequest:
    """The explicit request that starts a sync. `bridgeAssetsAvailable` only
    ever reports what exists; nothing moves until this arrives.

    `upload_url`/`token` are minted per sync, not the robot's own hello
    credential — scoped to one robot's assets and one sync, so an expired
    or misused one fails a sync rather than the robot's whole connection
    (contracts' own reasoning).

    `meshes` names which `package://` URIs to send — not necessarily every
    one `bridgeAssetsAvailable` last reported (the cloud may already hold
    some, content-addressed). Empty means the URDF only."""

    sync_id: str
    upload_url: str
    token: str
    meshes: Tuple[str, ...]


@dataclass(frozen=True)
class Unknown:
    """Anything this version cannot act on, including malformed input."""

    raw: str
    reason: str


CloudMessage = Union[
    HelloOk,
    HelloError,
    Ping,
    Config,
    IntrospectRequest,
    TypeRequest,
    CloudJobQuery,
    CloudInvoke,
    CloudCancel,
    CloudPublish,
    CloudCameraStart,
    CloudCameraStop,
    Unknown,
]


def hello_message(
    token: str, bridge_version: str, active_jobs: Sequence[Tuple[str, str, str]] = ()
) -> str:
    """The opening frame: it identifies the robot and the protocol we speak.

        `active_jobs` is every own job this process still has in memory —
        external jobs stay out, see `JobManager.hello_jobs` — (the format,
    ), as `(job_id, slug, state)` triples (renamed from
        `active_job_ids`, which named only the id) — on a fresh process only
        the own action jobs its persisted goal mapping still names, which is
        exactly what tells the cloud any other job it believes running here was
        actually lost. A reconnect of the *same* process lists its live jobs
        instead, so nothing is lost that is not really gone, and `state` is
        this process's own current answer for each — including a terminal one
        it has not yet managed to deliver, so the cloud writes down `succeeded`
        instead of guessing `lost`. See `jobs.py` for where the list comes
        from (`JobManager.hello_jobs`)."""
    return json.dumps(
        {
            "type": "hello",
            "protocol_version": PROTOCOL_VERSION,
            "token": token,
            "bridge_version": bridge_version,
            "active_jobs": [
                {"job_id": job_id, "slug": slug, "state": state}
                for job_id, slug, state in active_jobs
            ],
        }
    )


def pong_message(ts_ms: int) -> str:
    """Echo a ping's timestamp untouched — the cloud derives latency from it."""
    return json.dumps({"type": "pong", "ts_ms": ts_ms})


def link_mode_message(low_bandwidth: bool, reason: str, at_ms: int) -> str:
    """Announce that low-bandwidth mode just turned on or off.

    Sent on every transition, and once more at the start of each session so a
    cloud that has just restarted knows what this robot is doing rather than
    waiting for a crossing that never comes on a healthy link. Nothing else:
    a heartbeat repeating an unchanged answer would be paying for the mode on
    the link the mode exists to spare.

    `reason` is a closed enum on the wire (`lag`, `dwell`, `forced`,
    `recovered`) — the strict outgoing copy of the schema is what enforces
    that, not this signature. `at_ms` is bridge capture time, like every other
    `_ms` the bridge sends."""
    return json.dumps(
        {
            "type": "link_mode",
            "low_bandwidth": low_bandwidth,
            "reason": reason,
            "at_ms": at_ms,
        }
    )


def failsafe_watchdog_message(
    state: str, reason: Optional[str], lateness_ms: Optional[float], at_ms: int
) -> str:
    """The failsafe watchdog's state: `ok`, or `failed` with the `reason`
    (`self_test`, `late_fire`, `not_alive`, `crashed`).

    Sent once after every `hello_ok` and on every change, like `link_mode`.
    `lateness_ms` is what decided the state: the self-test's lateness, or the
    late fire's; `null` where there is no lateness to report. While it reads
    `failed`, no publisher takes a publish."""
    return json.dumps(
        {
            "type": "failsafe_watchdog",
            "state": state,
            "reason": reason,
            "lateness_ms": None if lateness_ms is None else round(max(lateness_ms, 0.0), 3),
            "at_ms": at_ms,
        }
    )


def config_applied_message(version: int, ok: bool, errors: Sequence[ApplyError]) -> str:
    """Ack a `config` frame. `errors` is a sequence of `ApplyError` — `slug`,
    `kind`, `code`, `message` (contracts `applyError`). A non-empty `errors`
    implies `ok=False`, but the caller states `ok` explicitly rather than
    have this function infer it, since an empty apply (version 0) is also
    `ok=True` with no errors."""
    return json.dumps(
        {
            "type": "config_applied",
            "version": version,
            "ok": ok,
            "errors": [
                {"slug": e.slug, "kind": e.kind, "code": e.code, "message": e.message}
                for e in errors
            ],
        }
    )


def introspect_message(request_id: str, graph: dict) -> str:
    """Answer an `introspect_request`. `graph` already matches the `ros graph`
    shape (topics/services/actions/captured_at_ms) — see introspection.py."""
    return json.dumps({"type": "introspect", "request_id": request_id, "graph": graph})


#: The three lists of a `ros graph`, in the order a cut graph is filled.
GRAPH_LISTS = ("topics", "services", "actions")


def fit_introspect_message(
    request_id: str,
    graph: dict,
    referenced: Dict[str, Collection[str]],
    limit: int = BRIDGE_FRAME_MAX_BYTES,
) -> Tuple[str, Optional[Dict[str, int]]]:
    """`introspect_message`, made to fit `limit`, and the counts it left
    out (`None` when the graph went out whole).

    A graph that does not fit keeps first every entry whose name
    `referenced` lists for its list — the names the applied configuration
    uses, so validation against the published config stays exact — then
    adds the rest in name order, topics, then services, then actions, and
    stops at the first entry that would not fit. `graph.omitted` says how
    many each list lost. Each list goes out sorted by name.

    Sizes are summed, not re-serialised per entry: an entry costs its own
    JSON plus the `", "` that separates it, counted for every entry (six
    bytes too many at most), and the skeleton is measured once with the
    largest counts `omitted` can hold, so the frame built at the end is
    never larger than the sum. If the referenced entries alone do not fit,
    the frame is returned over the limit and the writer refuses it."""
    payload = introspect_message(request_id, graph)
    if frame_bytes(payload) <= limit:
        return payload, None

    skeleton = {key: value for key, value in graph.items() if key not in GRAPH_LISTS}
    skeleton.update({key: [] for key in GRAPH_LISTS})
    skeleton["omitted"] = {key: len(graph.get(key, [])) for key in GRAPH_LISTS}
    used = frame_bytes(introspect_message(request_id, skeleton))

    kept: Dict[str, List[dict]] = {key: [] for key in GRAPH_LISTS}
    rest: List[Tuple[str, dict]] = []
    for key in GRAPH_LISTS:
        names = referenced.get(key, ())
        for entry in sorted(graph.get(key, []), key=lambda e: e["name"]):
            if entry["name"] in names:
                kept[key].append(entry)
                used += frame_bytes(json.dumps(entry)) + 2
            else:
                rest.append((key, entry))
    for key, entry in rest:
        cost = frame_bytes(json.dumps(entry)) + 2
        if used + cost > limit:
            break
        kept[key].append(entry)
        used += cost

    cut = {key: value for key, value in graph.items() if key not in GRAPH_LISTS}
    for key in GRAPH_LISTS:
        cut[key] = sorted(kept[key], key=lambda e: e["name"])
    omitted = {key: len(graph.get(key, [])) - len(kept[key]) for key in GRAPH_LISTS}
    cut["omitted"] = omitted
    return introspect_message(request_id, cut), omitted


def type_definitions_message(
    request_id: str, definitions: Sequence[dict], unresolved: Sequence[str]
) -> str:
    """Answer a `type_request`. `definitions` already match the `type
    definition` shape (name/kind/fields) — see introspection.py. A type name
    that could not be resolved is listed in `unresolved` instead of raising."""
    return json.dumps(
        {
            "type": "type_definitions",
            "request_id": request_id,
            "definitions": list(definitions),
            "unresolved": list(unresolved),
        }
    )


def fit_type_definitions_message(
    request_id: str,
    definitions: Sequence[dict],
    unresolved: Sequence[str],
    max_bytes: int = BRIDGE_FRAME_MAX_BYTES,
) -> Tuple[str, List[str]]:
    """`type_definitions_message`, kept within `max_bytes` (fleetless/fleetless#1221).

    While the payload would exceed the budget, the last definition's name
    moves to `unresolved`: the cloud asks a name from a batch again on its
    own, so a definition moved here is fetched alone, and one that does not
    fit alone stays unresolved. Returns the payload and the moved names, in
    the order they were requested.

    Sized per definition, so the cut is one pass however many there are; the
    result is then measured as a whole (`frame_bytes`, the unit the cloud's
    socket limit counts)."""
    kept = list(definitions)
    names = list(unresolved)
    payload = type_definitions_message(request_id, kept, names)
    size = frame_bytes(payload)
    if size <= max_bytes:
        return payload, []
    # `json.dumps` joins list items with ", ": two bytes per gap.
    moved: List[str] = []
    while kept and size > max_bytes:
        last = kept.pop()
        name = str(last.get("name", ""))
        size -= frame_bytes(json.dumps(last)) + (2 if kept else 0)
        size += frame_bytes(json.dumps(name)) + (2 if names or moved else 0)
        moved.insert(0, name)
        payload = None
        if size <= max_bytes:
            payload = type_definitions_message(request_id, kept, names + moved)
            size = frame_bytes(payload)
    if payload is None:
        payload = type_definitions_message(request_id, kept, names + moved)
    return payload, moved


def datapoint_message(slug: str, value: Any, timestamp_ms: int, backfill: bool = False) -> str:
    """One sample. `timestamp_ms` is the bridge capture time.

    `backfill` says this sample was captured while the bridge was
    disconnected and is being replayed now, so the cloud can keep it out of
    the datapoint lag it measures — without it, a reconnect after an hour
    offline reads as an hour of lag and would put the link straight into
    low-bandwidth mode for a connection that is perfectly healthy.

    **The key is emitted only when it is `true`.** The contract reads an
    absent `backfill` as live, so a `false` on every live sample would put
    a key on the wire at the datapoint rate to say what its absence
    already says."""
    payload = {"type": "datapoint", "slug": slug, "value": value, "timestamp_ms": timestamp_ms}
    if backfill:
        payload["backfill"] = True
    return json.dumps(payload)


def datapoint_dropped_message(slug: str, bytes_: int, limit_bytes: int, timestamp_ms: int) -> str:
    """A datapoint value the bridge did not send, because its `datapoint`
    frame was `bytes_` long against `limit_bytes`. `timestamp_ms` is the
    capture time of the dropped sample."""
    return json.dumps(
        {
            "type": "datapoint_dropped",
            "slug": slug,
            "reason": "too_large",
            "bytes": bytes_,
            "limit_bytes": limit_bytes,
            "timestamp_ms": timestamp_ms,
        }
    )


class JobFrameShrink(NamedTuple):
    """What `fit_job_update` / `fit_job_status` left out of one job to make
    its frame fit. `result_omitted` is the wire object (`resultOmitted`), or
    `None` when the result went out whole."""

    feedback_dropped: bool = False
    result_omitted: Optional[Dict[str, Any]] = None

    @property
    def shrunk(self) -> bool:
        return self.feedback_dropped or self.result_omitted is not None


def _job_error_object(error: Optional[Tuple[str, str]], details: Any) -> Optional[Dict[str, Any]]:
    if error is None:
        return None
    error_obj = {"code": error[0], "message": error[1]}
    if details is not None:
        error_obj["details"] = details
    return error_obj


def _shrink_job_fields(fields: Dict[str, Any], step: int, limit: int) -> Optional[JobFrameShrink]:
    """One shrink step on a `job_update` dict or a `job_status` entry, in
    place: the first drops `feedback`, the second omits `result`. Returns what it
    did, or `None` when the step had nothing to drop. **The state is never
    touched**: a goal that succeeded stays `succeeded`, a failed one stays
    `failed` with its error."""
    if step == 1:
        if fields.get("feedback") is None:
            return None
        fields["feedback"] = None
        return JobFrameShrink(feedback_dropped=True)
    if fields.get("result") is None:
        return None
    omitted = {
        "reason": "too_large",
        "bytes": frame_bytes(json.dumps(fields["result"])),
        "limit_bytes": limit,
    }
    fields["result"] = None
    fields["result_omitted"] = omitted
    return JobFrameShrink(result_omitted=omitted)


def _merge_shrink(a: JobFrameShrink, b: Optional[JobFrameShrink]) -> JobFrameShrink:
    if b is None:
        return a
    return JobFrameShrink(
        feedback_dropped=a.feedback_dropped or b.feedback_dropped,
        result_omitted=b.result_omitted if b.result_omitted is not None else a.result_omitted,
    )


def fit_job_update(
    job_id: str,
    slug: str,
    state: str,
    *,
    timestamp_ms: int,
    origin: str = "fleetless",
    goal_id: Optional[str] = None,
    feedback: Any = None,
    progress: Optional[float] = None,
    result: Any = None,
    error: Optional[Tuple[str, str]] = None,
    details: Any = None,
    limit: int = BRIDGE_FRAME_MAX_BYTES,
    result_omitted: Optional[Dict[str, Any]] = None,
) -> Tuple[str, JobFrameShrink]:
    """`job_update_message`, made to fit `limit`, and what it left out.
    `result_omitted`: one the caller already knows (`not_kept`), sent as is.

    Over the limit, the frame sheds in this order and is rebuilt after each
    step: `feedback` (a running report; the next one may fit, and state,
    progress and result matter more), then `result`, which becomes `null`
    with `result_omitted` beside it. If it still does not fit — only an
    absurd `error.details` can do that — it is returned as it is, and the
    writer refuses it."""
    fields: Dict[str, Any] = {
        "type": "job_update",
        "job_id": job_id,
        "slug": slug,
        "state": state,
        "origin": origin,
        "goal_id": goal_id,
        "feedback": feedback,
        "progress": progress,
        "result": result,
        "error": _job_error_object(error, details),
        "timestamp_ms": timestamp_ms,
        **({"result_omitted": result_omitted} if result_omitted is not None else {}),
    }
    payload = json.dumps(fields)
    shrink = JobFrameShrink()
    for step in (1, 2):
        if frame_bytes(payload) <= limit:
            break
        done = _shrink_job_fields(fields, step, limit)
        if done is not None:
            shrink = _merge_shrink(shrink, done)
            payload = json.dumps(fields)
    return payload, shrink


def job_update_message(
    job_id: str,
    slug: str,
    state: str,
    *,
    timestamp_ms: int,
    origin: str = "fleetless",
    goal_id: Optional[str] = None,
    feedback: Any = None,
    progress: Optional[float] = None,
    result: Any = None,
    error: Optional[Tuple[str, str]] = None,
    details: Any = None,
) -> str:
    """One update about a job. `timestamp_ms` is the bridge
    capture time, exactly like a datapoint — so feedback delivered late after
    a reconnect is visibly late rather than looking current. `error` is
    `(code, message)` or `None`; every field the schema requires is always
    present, `null` where there is nothing to say.

    `origin` and `goal_id` are protocol 5's additions, both
    required on the wire: `origin` is `'fleetless'` for everything this
    bridge itself started, `'external'` for a goal the tracker found active
    without having sent it. `goal_id` is the ROS 2 goal id this update is
    about, or `None` for a service job (no goal exists) or an update
    emitted before any goal was ever sent (e.g. `goal_send_failed`).

    `details` is the structured payload for an error code that documents one
    (`job_queue_full`'s `{limit, queued}`), nested inside `error` as in
    `bridgeJobUpdate.error.details`. Omitted when `None` (`.optional()`, not
    `.nullable()`: `"details": null` would claim something was said), and
    ignored when `error` is `None`.

    Never longer than `BRIDGE_FRAME_MAX_BYTES` when feedback and result are
    what made it long: see `fit_job_update`, which this is the frame half
    of."""
    return fit_job_update(
        job_id,
        slug,
        state,
        timestamp_ms=timestamp_ms,
        origin=origin,
        goal_id=goal_id,
        feedback=feedback,
        progress=progress,
        result=result,
        error=error,
        details=details,
    )[0]


def job_lost_message(job_ids: Sequence[str]) -> str:
    """Jobs a *connected* bridge can no longer account for — a
    restarted process says the same thing via `hello.active_job_ids` instead;
    see jobs.py for when this one actually gets used."""
    return json.dumps({"type": "job_lost", "job_ids": list(job_ids)})


class JobStatusEntry(NamedTuple):
    """One answer inside a `job_status` reply — `bridgeJobStatusEntry`.
    `state` is never `'unknown'`: the bridge only ever states a definite
    fact about a job it recognises (contracts' own doc comment on the
    field); a job id this process does not recognise at all goes in
    `job_status_message`'s `unknown_job_ids` instead of becoming one of
    these."""

    job_id: str
    state: str
    feedback: Any = None
    progress: Optional[float] = None
    result: Any = None
    error: Optional[Tuple[str, str]] = None
    result_omitted: Optional[Dict[str, Any]] = None


def fit_job_status(
    request_id: str,
    jobs: Sequence[JobStatusEntry],
    unknown_job_ids: Sequence[str],
    limit: int = BRIDGE_FRAME_MAX_BYTES,
) -> Tuple[str, List[Tuple[str, JobFrameShrink]]]:
    """`job_status_message`, made to fit `limit`, and which jobs it shrank.

    `fit_job_update`'s two steps, applied per entry, largest entry first,
    until the frame fits: an answer with one huge result and three small
    ones sheds only the huge one. Each shrunk job appears once in the list,
    with everything that was left out of it."""
    entries: List[Dict[str, Any]] = [
        {
            "job_id": j.job_id,
            "state": j.state,
            "feedback": j.feedback,
            "progress": j.progress,
            "result": j.result,
            "error": _job_error_object(j.error, None),
            **({"result_omitted": j.result_omitted} if j.result_omitted is not None else {}),
        }
        for j in jobs
    ]

    def build() -> str:
        return json.dumps(
            {
                "type": "job_status",
                "request_id": request_id,
                "jobs": entries,
                "unknown_job_ids": list(unknown_job_ids),
            }
        )

    payload = build()
    shrinks: Dict[str, JobFrameShrink] = {}
    if frame_bytes(payload) > limit:
        by_size = sorted(entries, key=lambda e: frame_bytes(json.dumps(e)), reverse=True)
        for entry in by_size:
            for step in (1, 2):
                if frame_bytes(payload) <= limit:
                    break
                done = _shrink_job_fields(entry, step, limit)
                if done is not None:
                    shrinks[entry["job_id"]] = _merge_shrink(
                        shrinks.get(entry["job_id"], JobFrameShrink()), done
                    )
                    payload = build()
            if frame_bytes(payload) <= limit:
                break
    return payload, list(shrinks.items())


def job_status_message(
    request_id: str, jobs: Sequence[JobStatusEntry], unknown_job_ids: Sequence[str]
) -> str:
    """Answers a `job_query`: the cloud's alternative to guessing
    `bridge_timeout` for a job while the bridge is connected but silent.
    `unknown_job_ids` names every id this process does not recognise at
    all — never sent, not in the persisted mapping, and not an active
    external goal — disjoint from `jobs`, which carries the ids this
    process does recognise, each with its own error shaped exactly like
    `job_update_message`'s. Made to fit `BRIDGE_FRAME_MAX_BYTES` by
    `fit_job_status`."""
    return fit_job_status(request_id, jobs, unknown_job_ids)[0]


class CancelResultEntry(NamedTuple):
    """One goal a `cancel` reached — `bridgeCancelResultEntry`.
    `return_code` is the action server's `CancelGoal` answer
    (`CANCEL_RETURN_CODES`: 0 accepted, 1 rejected, 2 unknown goal id,
    3 already terminated), or `None` when it did not answer within
    `ros_runtime.CANCEL_RESULT_TIMEOUT_S`. Accepted is not ended: whether
    the goal ends is what its `job_update` says afterwards."""

    job_id: str
    goal_id: str
    return_code: Optional[int]


class CancelOutcome(NamedTuple):
    """What `RosRuntime.cancel_job` answers — the body of a
    `cancel_result`: every goal a cancel request went out for, with its
    return code, or an `(code, message)` error when none could be sent."""

    goals: List[CancelResultEntry]
    error: Optional[Tuple[str, str]] = None


def cancel_result_message(
    request_id: str,
    slug: str,
    goals: Sequence[CancelResultEntry],
    error: Optional[Tuple[str, str]] = None,
) -> str:
    """Answers a `cancel`: every goal the bridge sent a cancel request for,
    with the server's return code. `goals` is empty when nothing matched,
    which is an answer, not a failure; `error` is for a cancel the bridge
    could not send at all (an unknown slug, a service, a server gone), and
    then `goals` is empty too. The cloud refuses its caller on a `1`."""
    return json.dumps(
        {
            "type": "cancel_result",
            "request_id": request_id,
            "slug": slug,
            "goals": [
                {"job_id": g.job_id, "goal_id": g.goal_id, "return_code": g.return_code}
                for g in goals
            ],
            "error": {"code": error[0], "message": error[1]} if error is not None else None,
        }
    )


def snapshot_frame(
    *, slug: str, mime: str, width: int, height: int, timestamp_ms: int, image_bytes: bytes
) -> bytes:
    """The one **binary** frame the bridge sends:

        [4-byte big-endian header length][UTF-8 JSON header][image bytes]

    Binary rather than base64 in a text frame, because base64 would cost a
    third of the robot's upstream for nothing. Self-contained — the header
    carries everything a reader needs, rather than depending on a preceding
    or following text frame for slug/mime/dimensions — because
    established, at some cost, that frame ordering across this socket is
    not something to lean on (see client.py's frame-ordering fix). Matches
    contracts' `snapshotHeader` field-for-field; `timestamp_ms` is the
    bridge's *capture* time, carried through from
    `camera.LatestFrame` untouched, never re-stamped at encode time."""
    header = json.dumps(
        {
            "type": "snapshot",
            "slug": slug,
            "mime": mime,
            "width": width,
            "height": height,
            "timestamp_ms": timestamp_ms,
        }
    ).encode("utf-8")
    return struct.pack(">I", len(header)) + header + image_bytes


def bridge_camera_state_message(
    slug: str,
    publishing: bool,
    error: Optional[Tuple[str, str]] = None,
    *,
    cause: str,
    observed_at_ms: int,
    request_id: Optional[str],
) -> str:
    """What the bridge made of a `camera_start`/`camera_stop` (the format,
    ), or an unsolicited report of a background change. `publishing:
        false` with an `error` is how a camera that cannot start says so — the
        cloud must not leave a viewer watching a black rectangle while believing
        the stream is live. `error` is `(code, message)` or `None`, the same
        shape `job_update_message`'s uses.

        `cause` is required, not defaulted (contracts' own reasoning, see
        protocol.py's `CAMERA_STATE_CAUSE_*` constants): every caller of this
        function already knows why it is sending a frame, and a default would
        just be a guess standing in for that.

        `observed_at_ms`: when the **robot** observed
        this state — bridge capture time, never send time, same discipline
        `timestamp_ms` already holds for datapoint samples. Exists
        because the cloud used to stamp its own `Date.now()` on receipt, and a
        *restatement* (`RosRuntime.report_current_camera_health`) is by
        definition an old state re-sent into a store that just lost it — so a
        failure from yesterday, restated after a reconnect, dated itself to the
        moment of the restart. Every caller must pass the time the state was
        *first* true, not the time this particular frame happens to be sent.

        `request_id`: which `camera_start`/`camera_stop` this frame
        answers, or `None` when it answers none. Required-and-nullable, not
        defaulted, for the same reason `cause` is not: a `cause: 'command'`
        frame must carry the id of the command it answers, and every other
        `cause` answers no request by definition and must say so explicitly
        with `None` rather than an absent field standing in for it. **The
        pairing rule itself (non-`None` iff `cause == 'command'`) is enforced
        by the cloud, not by this function or the JSON Schema** — see this
        module's own note by `CAMERA_STATE_CAUSE_COMMAND` and contracts'
        `bridgeCameraState.request_id` doc comment."""
    return json.dumps(
        {
            "type": "camera_state",
            "slug": slug,
            "publishing": publishing,
            "error": None if error is None else {"code": error[0], "message": error[1]},
            "cause": cause,
            "observed_at_ms": observed_at_ms,
            "request_id": request_id,
        }
    )


def bridge_assets_available_message(urdf: bool, meshes: Sequence[str]) -> str:
    """What the bridge found on `DEFAULT_URDF_TOPIC` (ros_runtime.py's
    `AssetsAvailable`) — availability only, never bytes.
    `meshes` is every `package://` URI the URDF references, verbatim and
    unresolved, including ones this bridge cannot find in its own
    workspace: reporting only the resolvable ones would make an incomplete
    workspace look like a complete robot."""
    return json.dumps({"type": "assets_available", "urdf": urdf, "meshes": list(meshes)})


def bridge_asset_progress_message(
    sync_id: str,
    done: int,
    total: int,
    failed: Sequence[AssetFailureTuple],
    state: str,
) -> str:
    """How far a sync got, and — required, not optional — what it could not
    do. `failed` carries `(reference, kind, details, file_limit)` entries, not bare
    strings and not bare pairs: a sync that quietly drops three meshes and
    reports success moves the failure into somebody else's renderer, where it
    shows up as a robot with missing limbs and no cause — and *why* it wasn't
    delivered matters
    as much as *that* it wasn't, because only one of the three `kind`s
    (`ASSET_FAILURE_KIND_*` above) may ever be treated as "this reference is
    gone for good" by a reconciliation.

    `details`: `{"store_bytes":..., "used_bytes":..., "size_bytes":...}` on
    a `refused` entry the robot's asset store had no room for, `None`
    everywhere else — and always sent as the literal JSON key with value
    `null` in that case, never omitted. A JSON `undefined` has no wire
    representation, so leaving the key out is not the same claim as sending
    `null`, and only one of the two is guaranteed to read the same way on
    the receiving end.

    The three numbers are the cloud's, passed through exactly as they
    arrived. This bridge cannot derive any of them — it does not know what
    the robot's other assets already cost — so a refusal it could not read
    reports `refused` with no details rather than a number it made up.
    A readable `file_too_large` refusal is `refused` with `file_limit` set
    from the cloud's response. Other entries omit that key.

    `state` is `'running' | 'finished' | 'refused_busy'` — three values
    because a plain `finished: bool` had nowhere to put a refusal. A second
    `asset_request` arriving while one is already in flight needs an
    honest answer; the alternative (reporting every requested URI in
    `failed`) would make that field mean both "did not resolve" and "was
    never attempted" at once. The cloud owns single-flight and refuses a
    concurrent sync first (contracts) — this bridge-side guard
    (`RosRuntime.sync_assets`) is the backstop, for the same request that
    slips past it anyway."""
    return json.dumps(
        {
            "type": "asset_progress",
            "sync_id": sync_id,
            "done": done,
            "total": total,
            "failed": [
                {
                    "reference": reference,
                    "kind": kind,
                    "details": details,
                    **({"file_limit": file_limit} if file_limit is not None else {}),
                }
                for reference, kind, details, file_limit in failed
            ],
            "state": state,
        }
    )


_INVALID = object()

# One namespace, one grammar: every slug in the document — the five exposure
# kinds, a shared message, a parameter, an alert — is matched against this.
# 3.0 changed the separator from `-` to `_`, so a name that was legal in
# 2.x is not legal now; there is no migration.
_SLUG_RE = re.compile(r"^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$")
_SLUG_MIN_LENGTH = 2
_SLUG_MAX_LENGTH = 63


def _is_slug(value: object) -> bool:
    return (
        isinstance(value, str)
        and _SLUG_MIN_LENGTH <= len(value) <= _SLUG_MAX_LENGTH
        and _SLUG_RE.match(value) is not None
    )


def _is_number(value: object) -> bool:
    """A JSON number, which `True` is not — `isinstance(True, int)` is the
    trap every numeric check in this module has to step around."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _parse_link_measurement(payload: object) -> Optional[int]:
    """One of the ping's two cloud-measured millisecond gauges, or `None`.

    A fraction is rounded, not refused: `1200.5` ms tells the mode all it needs.
    A negative reading, NaN, an infinity, or one past a float's range: nothing measured."""
    if not (_is_number(payload) and 0 <= payload < finite_json.PAST_A_FLOAT):
        return None
    return int(round(payload))  # noqa: RUF046


def _parse_message_body(payload: dict, key: str) -> Any:
    """A `message:` position. Returns the template, `{}` when the key is
    absent, or the `_INVALID` sentinel — a template can be any JSON value at
    all, so there is no in-band value left to mean "malformed".

    An absent message is an **empty** Goal, Request or body — the right and
    common reading, not an error and not "send nothing": `std_srvs/srv/
    Trigger` has no request fields at all. Normalised to `{}` here so no
    caller downstream has to hold two spellings of one meaning.

    An explicit `null` is refused. Contracts refuses it at every depth of this
    position for exactly that reason — omission is the format's only spelling
    of "not set" — and a `message: null` reaching this parser is a cloud that
    has stopped agreeing with its own contract, not a document to salvage.
    (The refusal is a zod refinement and therefore invisible in the JSON
    Schema artifact, so validating a frame against the vendored copy does not
    catch it; this does.)"""
    if key not in payload:
        return {}
    body = payload[key]
    if body is None:
        return _INVALID
    return body


def _parse_numeric(payload: object) -> Optional[DatapointNumeric]:
    """Absent means an empty group, not a missing one — every member is
    optional, so `numeric: {}` and no `numeric` at all say the same thing.
    `decimals` is read by nobody here (display only) and so is not parsed."""
    if payload is None:
        return DatapointNumeric()
    if not isinstance(payload, dict):
        return None
    scale, offset = payload.get("scale"), payload.get("offset")
    for number in (scale, offset):
        if number is not None and not _is_number(number):
            return None
    unit = payload.get("unit")
    if unit is not None and not isinstance(unit, str):
        return None
    return DatapointNumeric(scale=scale, offset=offset, unit=unit)


def _parse_retention(payload: object) -> Optional[RetentionConfig]:
    """Missing or explicit `null` both mean *not retained and not buffered* —
    contracts says `enabled` absent means off and says why (stored points are
    billed), so a document that omits the group entirely gets the same answer
    as one that writes `enabled: false`."""
    if payload is None:
        return RetentionConfig(enabled=False)
    if not isinstance(payload, dict):
        return None
    enabled = payload.get("enabled")
    if enabled is None:
        enabled = False
    if not isinstance(enabled, bool):
        return None
    interval_seconds = payload.get("interval_seconds")
    if interval_seconds is not None and not (_is_int(interval_seconds) and interval_seconds > 0):
        return None
    max_buffer_values = payload.get("max_buffer_values")
    if max_buffer_values is not None and not (_is_int(max_buffer_values) and max_buffer_values > 0):
        return None
    return RetentionConfig(
        enabled=enabled,
        interval_seconds=interval_seconds,
        max_buffer_values=max_buffer_values,
    )


def _parse_rate_throttle_hz(payload: object) -> Union[Optional[float], object]:
    """The throttle ceiling, or `None` for no throttling. Returns `_INVALID`
    for anything that is not a non-negative number.

    **`0` is a legal value and means no throttling**, so it is turned into
    `None` right here. The old `rate: {mode, hz}` union could not express a
    zero at all and got this outcome by accident; the new field can, and
    `MaxHzPolicy` divides by whatever it is handed."""
    if payload is None:
        return None
    if not _is_number(payload) or payload < 0:
        return _INVALID
    if payload == 0:
        return None
    return float(payload)


def _parse_datapoint_config(slug: str, payload: object) -> Optional[DatapointConfig]:
    if not isinstance(payload, dict):
        return None
    topic, type_name, field_path = (
        payload.get("topic"),
        payload.get("type"),
        payload.get("field"),
    )
    if not (isinstance(topic, str) and topic):
        return None
    if not (isinstance(type_name, str) and type_name):
        return None
    if field_path is not None and not isinstance(field_path, str):
        return None

    rate_throttle_hz = _parse_rate_throttle_hz(payload.get("rate_throttle_hz"))
    if rate_throttle_hz is _INVALID:
        return None

    numeric = _parse_numeric(payload.get("numeric"))
    if numeric is None:
        return None

    retention = _parse_retention(payload.get("retention"))
    if retention is None:
        return None

    return DatapointConfig(
        slug=slug,
        topic=topic,
        type=type_name,
        field=field_path,
        rate_throttle_hz=rate_throttle_hz,
        numeric=numeric,
        retention=retention,
        # A one-value enum on the wire, so equality is the whole check and
        # anything else is simply not the exemption — including a `True` some
        # future YAML author writes by analogy with the other flags.
        low_bandwidth_keep=payload.get("low_bandwidth") == "keep",
    )


def _parse_parameter_spec(payload: object) -> Optional[ParameterSpec]:
    """The parameter's name is the key it was found under, not a field of
    this object, so it is not read here. Nothing in this function enforces a
    bound: `min_value`/`max_value`/`enum`/`regex` are the cloud's to enforce
    before a value ever reaches the robot (see `ParameterSpec`)."""
    if not isinstance(payload, dict):
        return None
    type_name = payload.get("type")
    if not (isinstance(type_name, str) and type_name):
        return None

    default = payload.get("default")
    if default is not None and not (isinstance(default, (str, bool)) or _is_number(default)):
        return None

    min_value, max_value = payload.get("min_value"), payload.get("max_value")
    for number in (min_value, max_value):
        if number is not None and not _is_number(number):
            return None

    enum = payload.get("enum")
    if enum is not None:
        if not (
            isinstance(enum, list)
            and enum
            and all(isinstance(item, str) or _is_number(item) for item in enum)
        ):
            return None
        enum = tuple(enum)

    regex = payload.get("regex")
    if regex is not None and not isinstance(regex, str):
        return None

    description = payload.get("description")
    if description is not None and not isinstance(description, str):
        return None

    return ParameterSpec(
        type=type_name,
        default=default,
        min_value=min_value,
        max_value=max_value,
        enum=enum,
        regex=regex,
        description=description,
    )


def _parse_parameters(payload: object) -> Optional[Dict[str, ParameterSpec]]:
    """`parameters` is a mapping keyed by the parameter's short name; absent
    means no parameters at all, which is not the same shape of statement as
    an empty mapping but is the same fact."""
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        return None
    parsed: Dict[str, ParameterSpec] = {}
    for name, entry in payload.items():
        if not _is_slug(name):
            return None
        spec = _parse_parameter_spec(entry)
        if spec is None:
            return None
        parsed[name] = spec
    return parsed


def _parse_callable_shape(
    payload: object, *, location_key: str
) -> Optional[Tuple[str, str, Any, Dict[str, ParameterSpec]]]:
    """The shape actions, services and publishers all share: a ROS-side
    location (`ros_name` for actions/services, `topic` for publishers),
    `type`, a `message` template and `parameters`. Returns
    `(location, type, message, parameters)` or `None`. The slug is not among
    them: it is the mapping key the entry was found under, and each caller
    already has it."""
    if not isinstance(payload, dict):
        return None
    location, type_name = payload.get(location_key), payload.get("type")
    if not (isinstance(location, str) and location):
        return None
    if not (isinstance(type_name, str) and type_name):
        return None
    message = _parse_message_body(payload, "message")
    if message is _INVALID:
        return None
    parameters = _parse_parameters(payload.get("parameters"))
    if parameters is None:
        return None
    return location, type_name, message, parameters


def _parse_action_config(slug: str, payload: object) -> Optional[ActionConfig]:
    shape = _parse_callable_shape(payload, location_key="ros_name")
    if shape is None:
        return None
    ros_name, type_name, message, parameters = shape
    return ActionConfig(
        slug=slug,
        ros_name=ros_name,
        type=type_name,
        message=message,
        parameters=parameters,
    )


def _parse_service_config(slug: str, payload: object) -> Optional[ServiceConfig]:
    shape = _parse_callable_shape(payload, location_key="ros_name")
    if shape is None:
        return None
    ros_name, type_name, message, parameters = shape
    return ServiceConfig(
        slug=slug,
        ros_name=ros_name,
        type=type_name,
        message=message,
        parameters=parameters,
    )


def _parse_failsafe(payload: object) -> Optional[FailsafeConfig]:
    """`{timeout_ms, message}` — both required. `timeout_ms` moved inside
    this group in 3.0; an old frame carrying it as a sibling of `failsafe`
    fails here, which is the intended outcome for a format change with no
    migration."""
    if not isinstance(payload, dict):
        return None
    timeout_ms = payload.get("timeout_ms")
    if not (_is_int(timeout_ms) and timeout_ms > 0):
        return None
    if "message" not in payload:
        return None
    message = _parse_message_body(payload, "message")
    if message is _INVALID:
        return None
    return FailsafeConfig(timeout_ms=timeout_ms, message=message)


def _parse_publisher_config(slug: str, payload: object) -> Optional[PublisherConfig]:
    shape = _parse_callable_shape(payload, location_key="topic")
    if shape is None:
        return None
    topic, type_name, message, parameters = shape
    assert isinstance(payload, dict)  # guaranteed by a successful _parse_callable_shape

    # Required on a publisher, unlike on an action or a service: a publisher
    # with nothing to send is not a publisher. `_parse_callable_shape` reads
    # an absent one as an empty body, so the presence check belongs here.
    if "message" not in payload:
        return None

    failsafe = _parse_failsafe(payload.get("failsafe"))
    if failsafe is None:
        return None

    quiet_timeout_ms = payload.get("quiet_timeout_ms")
    if not (_is_int(quiet_timeout_ms) and quiet_timeout_ms >= 0):
        return None

    return PublisherConfig(
        slug=slug,
        topic=topic,
        type=type_name,
        message=message,
        parameters=parameters,
        failsafe=failsafe,
        quiet_timeout_ms=quiet_timeout_ms,
    )


def _parse_positive_int(payload: object) -> Optional[int]:
    if _is_int(payload) and payload > 0:
        return payload
    return None


def _parse_camera_credentials(payload: object) -> Union[Optional[Tuple[str, str]], object]:
    """A camera's own username/password, inside its source.

    Both members are optional in the contract, so `{username: 'a'}` with no
    password is a legal thing to write; the missing half becomes `''` rather
    than a parse failure, because refusing it here would take the robot off
    the air over a credential the adapter is better placed to fail on. Absent
    or `null` means none was written, which still permits userinfo in the URL.

    Returns the pair, `None`, or `_INVALID` — `None` is a real answer here,
    so it cannot double as the failure signal."""
    if payload is None:
        return None
    if not isinstance(payload, dict):
        return _INVALID
    username, password = payload.get("username"), payload.get("password")
    for half in (username, password):
        if half is not None and not isinstance(half, str):
            return _INVALID
    if username is None and password is None:
        return None
    return (username or "", password or "")


def _parse_rtsp_transport(payload: object) -> Union[str, object]:
    """`transport` defaults to `'tcp'` in the contract (`.default('tcp')`)
    but published as `required` regardless, until `io: 'input'` was fixed
    across the board. A real cloud fills the default before sending anyway, so
    this only ever mattered for a hand-built or pre-fix frame; parsed leniently
    either way, same spirit
    as `_parse_retention`."""
    if payload is None:
        return "tcp"
    if payload in ("tcp", "udp"):
        return payload
    return _INVALID


def _parse_camera_source(payload: object) -> Optional[CameraSource]:
    """Structural only, like every other config parser here — the cloud
    enforces the actual bounds (URL length, device path length) before this
    ever reaches the bridge. The wire shape must make an impossible camera
    unrepresentable: each `kind` parses into its own
    dataclass, so nothing downstream can ever hold e.g. an RTSP source with
    a ROS topic."""
    if not isinstance(payload, dict):
        return None
    kind = payload.get("kind")

    if kind == "ros":
        topic, type_name = payload.get("topic"), payload.get("type")
        if not (isinstance(topic, str) and topic):
            return None
        if not (isinstance(type_name, str) and type_name):
            return None
        return RosSource(topic=topic, type=type_name)

    if kind == "rtsp":
        url = payload.get("url")
        if not (isinstance(url, str) and url):
            return None
        transport = _parse_rtsp_transport(payload.get("transport"))
        if transport is _INVALID:
            return None
        credentials = _parse_camera_credentials(payload.get("credentials"))
        if credentials is _INVALID:
            return None
        # A boolean or nothing. `1` and `"true"` are refused, not read as
        # yes: which path a camera takes is not decided by truthiness.
        passthrough = payload.get("passthrough", False)
        if not isinstance(passthrough, bool):
            return None
        return RtspSource(
            url=url, transport=transport, credentials=credentials, passthrough=passthrough
        )

    if kind == "mjpeg":
        url = payload.get("url")
        if not (isinstance(url, str) and url):
            return None
        credentials = _parse_camera_credentials(payload.get("credentials"))
        if credentials is _INVALID:
            return None
        return MjpegSource(url=url, credentials=credentials)

    if kind == "v4l2":
        device = payload.get("device")
        if not (isinstance(device, str) and device):
            return None
        return V4l2Source(device=device)

    return None


def _parse_camera_config(slug: str, payload: object) -> Optional[CameraConfig]:
    """Structural only, like every other config parser here — the cloud
    enforces the actual bounds (width/height/fps/bitrate ranges, a
    one-second snapshot-interval floor) before this ever reaches the bridge;
    a well-formed but out-of-range value is not this function's problem to
    catch."""
    if not isinstance(payload, dict):
        return None

    source = _parse_camera_source(payload.get("source"))
    if source is None:
        return None

    width = _parse_positive_int(payload.get("width"))
    height = _parse_positive_int(payload.get("height"))
    fps = _parse_positive_int(payload.get("fps"))
    bitrate_kbps = _parse_positive_int(payload.get("bitrate_kbps"))
    snapshot_interval_seconds = _parse_positive_int(payload.get("snapshot_interval_seconds"))
    if None in (width, height, fps, bitrate_kbps, snapshot_interval_seconds):
        return None

    return CameraConfig(
        slug=slug,
        source=source,
        width=width,
        height=height,
        fps=fps,
        bitrate_kbps=bitrate_kbps,
        snapshot_interval_seconds=snapshot_interval_seconds,
    )


def _parse_messages(payload: object) -> Optional[Dict[str, Any]]:
    """`doc.messages` — shared templates, keyed by name. The bodies are kept
    as opaque trees: what a template means can only be decided against a real
    ROS type, which is `templates.resolve_template`'s job at invoke time, not
    this parser's. Only the two things visible from here are checked — the
    key is a slug, and the body is not `null` (see `_parse_message_body`)."""
    if payload is None:
        return {}
    if not isinstance(payload, dict):
        return None
    parsed: Dict[str, Any] = {}
    for name, body in payload.items():
        if not _is_slug(name) or body is None:
            return None
        parsed[name] = body
    return parsed


def _parse_config_section(
    doc: dict, key: str, parser: Callable[[str, object], Optional[Any]]
) -> Optional[dict]:
    """`doc[key]` is a mapping from slug to entry, and defaults to `{}` when
    absent — a document that configures no cameras omits the section rather
    than writing an empty one (contracts: every section is `.optional()`).

    A key that is not a slug fails the whole frame, like any other malformed
    field. The key is not decoration here: it is the entry's name, the thing a
    role grant, an invoke and a datapoint frame all address it by, so a name
    the rest of the system cannot express is not a document to half-apply."""
    section = doc.get(key)
    if section is None:
        section = {}
    if not isinstance(section, dict):
        return None
    parsed = {}
    for slug, entry in section.items():
        if not _is_slug(slug):
            return None
        result = parser(slug, entry)
        if result is None:
            return None
        parsed[slug] = result
    return parsed


def _parse_hello_ok(raw: str, payload: dict) -> CloudMessage:
    robot_id = payload.get("robot_id")
    if not (isinstance(robot_id, str) and robot_id):
        return Unknown(raw, "hello_ok without a usable robot_id")
    # Each field is taken only if it is the type it should be: a window
    # the cloud garbled is worth less than no window, and never worth
    # losing the binding this frame carries.
    protocol = payload.get("protocol") if isinstance(payload.get("protocol"), dict) else {}
    bridge = payload.get("bridge") if isinstance(payload.get("bridge"), dict) else {}
    status = protocol.get("status")
    sunset = protocol.get("sunset_at")
    latest = bridge.get("latest_version")
    return HelloOk(
        robot_id=robot_id,
        protocol_status=status if isinstance(status, str) else None,
        sunset_at=sunset if isinstance(sunset, str) else None,
        latest_bridge_version=latest if isinstance(latest, str) else None,
    )


def _parse_hello_error(raw: str, payload: dict) -> CloudMessage:
    code = payload.get("code")
    message = payload.get("message")
    if isinstance(code, str) and code and isinstance(message, str):
        return HelloError(code=code, message=message)
    return Unknown(raw, "hello_error without a usable code and message")


def _parse_ping(raw: str, payload: dict) -> CloudMessage:
    ts_ms = payload.get("ts_ms")
    if isinstance(ts_ms, int) and not isinstance(ts_ms, bool) and ts_ms >= 0:
        # A measurement this parser cannot read is dropped, not promoted
        # to `Unknown`: the ping's job is the round trip, and a bridge
        # that stopped answering because a gauge arrived malformed would
        # take itself off the air over a diagnostic. `None` then means
        # what it means everywhere else here — nothing measured.
        return Ping(
            ts_ms=ts_ms,
            latency_ms=_parse_link_measurement(payload.get("latency_ms")),
            lag_ms=_parse_link_measurement(payload.get("lag_ms")),
        )
    return Unknown(raw, "ping without a usable ts_ms")


def _parse_config(raw: str, payload: dict) -> CloudMessage:
    version = payload.get("version")
    doc = payload.get("doc")
    if not (isinstance(version, int) and not isinstance(version, bool) and version >= 0):
        return Unknown(raw, "config without a usable version")
    if not isinstance(doc, dict):
        return Unknown(raw, "config without a usable doc")
    # `fleetless` is the format version — the one field the document
    # can't be read without, since every section below is now optional.
    # Unchecked, arbitrary JSON would parse as a valid empty config.
    if doc.get("fleetless") != FLEETLESS_FORMAT_VERSION:
        return Unknown(raw, "config whose doc is not a fleetless format document")

    messages = _parse_messages(doc.get("messages"))
    if messages is None:
        return Unknown(raw, "config with a malformed shared message")

    # Read whole, not field by field: the settings inside are resolved
    # against `LOW_BANDWIDTH_DEFAULTS` in `link_mode.py`, and a parser
    # that rejected an unknown key here would take the bridge off the air
    # over a setting a newer console happened to write. That it is a
    # mapping at all is the one thing the caller cannot check for itself.
    low_bandwidth = doc.get("low_bandwidth")
    if low_bandwidth is not None and not isinstance(low_bandwidth, dict):
        return Unknown(raw, "config with a malformed low_bandwidth section")

    # The same reading for `live`: whole, unknown keys included, so a
    # console that writes a newer key does not take this bridge off the
    # air. Only "is it a mapping" is checked here.
    live = doc.get("live")
    if live is not None and not isinstance(live, dict):
        return Unknown(raw, "config with a malformed live section")

    sections = {}
    for key, parser in (
        ("datapoints", _parse_datapoint_config),
        ("actions", _parse_action_config),
        ("services", _parse_service_config),
        ("publishers", _parse_publisher_config),
        ("cameras", _parse_camera_config),
    ):
        parsed = _parse_config_section(doc, key, parser)
        if parsed is None:
            # One malformed entry taints the whole frame: a cloud that
            # sends this has a bug, and there is no safe partial parse
            # at the wire level — that tolerance belongs to config.py,
            # once the frame is known to be well-formed.
            return Unknown(raw, "config with a malformed {} entry".format(key[:-1]))
        sections[key] = parsed

    return Config(
        version=version,
        messages=messages,
        low_bandwidth=low_bandwidth or {},
        live=live or {},
        **sections,
    )


def _parse_invoke(raw: str, payload: dict) -> CloudMessage:
    job_id = payload.get("job_id")
    slug = payload.get("slug")
    params = payload.get("params")
    patience_ms = payload.get("patience_ms")
    if not (isinstance(job_id, str) and job_id):
        return Unknown(raw, "invoke without a usable job_id")
    if not (isinstance(slug, str) and slug):
        return Unknown(raw, "invoke without a usable slug")
    if not isinstance(params, dict):
        return Unknown(raw, "invoke without usable params")
    # Required — structural check only (a positive int), same as
    # every other bounded numeric field this parser reads; the cloud
    # enforces the actual ceiling (MAX_PATIENCE_MS).
    if not (isinstance(patience_ms, int) and not isinstance(patience_ms, bool) and patience_ms > 0):
        return Unknown(raw, "invoke without a usable patience_ms")
    return CloudInvoke(job_id=job_id, slug=slug, params=params, patience_ms=patience_ms)


def _parse_cancel(raw: str, payload: dict) -> CloudMessage:
    request_id = payload.get("request_id")
    slug = payload.get("slug")
    # Required since protocol 5: the `cancel_result` answering this
    # frame echoes it, and an answer nobody can correlate is none.
    if not (isinstance(request_id, str) and request_id):
        return Unknown(raw, "cancel without a usable request_id")
    if not (isinstance(slug, str) and slug):
        return Unknown(raw, "cancel without a usable slug")
    # `job_id` is required-and-nullable: the key must be present —
    # `null` is a real, distinct meaning ("whatever is running"), not
    # the same as the key being absent from an old-shaped frame.
    if "job_id" not in payload:
        return Unknown(raw, "cancel without a usable job_id")
    job_id = payload["job_id"]
    if job_id is not None and not (isinstance(job_id, str) and job_id):
        return Unknown(raw, "cancel without a usable job_id")
    own_only = payload.get("own_only", False)
    if not isinstance(own_only, bool):
        return Unknown(raw, "cancel without a usable own_only")
    if own_only and job_id is None:
        return Unknown(raw, "cancel with own_only but no job_id")
    return CloudCancel(request_id=request_id, slug=slug, job_id=job_id, own_only=own_only)


def _parse_publish(raw: str, payload: dict) -> CloudMessage:
    slug = payload.get("slug")
    message = payload.get("message")
    if not (isinstance(slug, str) and slug):
        return Unknown(raw, "publish without a usable slug")
    if not isinstance(message, dict):
        return Unknown(raw, "publish without a usable message")
    return CloudPublish(slug=slug, message=message)


def _parse_camera_start(raw: str, payload: dict) -> CloudMessage:
    slug = payload.get("slug")
    url = payload.get("url")
    room = payload.get("room")
    token = payload.get("token")
    request_id = payload.get("request_id")
    if not (isinstance(slug, str) and slug):
        return Unknown(raw, "camera_start without a usable slug")
    if not (isinstance(url, str) and url):
        return Unknown(raw, "camera_start without a usable url")
    if not (isinstance(room, str) and room):
        return Unknown(raw, "camera_start without a usable room")
    if not (isinstance(token, str) and token):
        return Unknown(raw, "camera_start without a usable token")
    if not (isinstance(request_id, str) and request_id):
        return Unknown(raw, "camera_start without a usable request_id")
    return CloudCameraStart(slug=slug, url=url, room=room, token=token, request_id=request_id)


def _parse_camera_stop(raw: str, payload: dict) -> CloudMessage:
    slug = payload.get("slug")
    request_id = payload.get("request_id")
    if not (isinstance(slug, str) and slug):
        return Unknown(raw, "camera_stop without a usable slug")
    if not (isinstance(request_id, str) and request_id):
        return Unknown(raw, "camera_stop without a usable request_id")
    return CloudCameraStop(slug=slug, request_id=request_id)


def _parse_asset_request(raw: str, payload: dict) -> CloudMessage:
    sync_id = payload.get("sync_id")
    upload_url = payload.get("upload_url")
    token = payload.get("token")
    meshes = payload.get("meshes")
    if not (isinstance(sync_id, str) and sync_id):
        return Unknown(raw, "asset_request without a usable sync_id")
    if not (isinstance(upload_url, str) and upload_url):
        return Unknown(raw, "asset_request without a usable upload_url")
    if not (isinstance(token, str) and token):
        return Unknown(raw, "asset_request without a usable token")
    if not (isinstance(meshes, list) and all(isinstance(m, str) and m for m in meshes)):
        return Unknown(raw, "asset_request without a usable meshes list")
    return CloudAssetRequest(
        sync_id=sync_id, upload_url=upload_url, token=token, meshes=tuple(meshes)
    )


def _parse_introspect_request(raw: str, payload: dict) -> CloudMessage:
    request_id = payload.get("request_id")
    if isinstance(request_id, str) and request_id:
        return IntrospectRequest(request_id=request_id)
    return Unknown(raw, "introspect_request without a usable request_id")


def _parse_type_request(raw: str, payload: dict) -> CloudMessage:
    request_id = payload.get("request_id")
    type_names = payload.get("type_names")
    if not (isinstance(request_id, str) and request_id):
        return Unknown(raw, "type_request without a usable request_id")
    if not (
        isinstance(type_names, list)
        and type_names
        and all(isinstance(name, str) and name for name in type_names)
    ):
        return Unknown(raw, "type_request without usable type_names")
    return TypeRequest(request_id=request_id, type_names=tuple(type_names))


def _parse_job_query(raw: str, payload: dict) -> CloudMessage:
    request_id = payload.get("request_id")
    job_ids = payload.get("job_ids")
    if not (isinstance(request_id, str) and request_id):
        return Unknown(raw, "job_query without a usable request_id")
    if not (
        isinstance(job_ids, list) and job_ids and all(isinstance(j, str) and j for j in job_ids)
    ):
        return Unknown(raw, "job_query without usable job_ids")
    return CloudJobQuery(request_id=request_id, job_ids=tuple(job_ids))


_CLOUD_MESSAGE_PARSERS: Dict[str, Callable[[str, dict], CloudMessage]] = {
    "hello_ok": _parse_hello_ok,
    "hello_error": _parse_hello_error,
    "ping": _parse_ping,
    "config": _parse_config,
    "invoke": _parse_invoke,
    "cancel": _parse_cancel,
    "publish": _parse_publish,
    "camera_start": _parse_camera_start,
    "camera_stop": _parse_camera_stop,
    "asset_request": _parse_asset_request,
    "introspect_request": _parse_introspect_request,
    "type_request": _parse_type_request,
    "job_query": _parse_job_query,
}


def parse_cloud_message(raw: object) -> CloudMessage:
    """Turn a received frame into a message object; never raises."""
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return Unknown(repr(raw), "frame is not UTF-8")
    if not isinstance(raw, str):
        return Unknown(repr(raw), "frame is not text")

    try:
        try:
            payload, unholdable = finite_json.loads(raw)
        except ValueError:
            return Unknown(raw, "frame is not valid JSON")
        if not isinstance(payload, dict):
            return Unknown(raw, "frame is not a JSON object")
        kind = payload.get("type")
        # Looked up by a string only: a `type` that is a list or an object cannot
        # be hashed, and is refused like any other type this bridge does not speak.
        parse = _CLOUD_MESSAGE_PARSERS.get(kind) if isinstance(kind, str) else None
        if parse is None:
            return Unknown(raw, "unsupported message type {!r}".format(kind))
    except RecursionError:  # past the decoder's limit, or past `repr`'s below it
        return Unknown(raw, "frame is nested too deep to decode")
    if unholdable and kind not in {"ping", "hello_ok", "hello_error"}:  # no number read, or as None
        return Unknown(raw, unholdable)
    return parse(raw, payload)
