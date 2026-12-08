# SPDX-License-Identifier: Apache-2.0
"""A configured camera, the `kind: 'ros'` source adapter, and the camera state
the bridge reports.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, List, Optional, Sequence, Tuple

from rosidl_runtime_py.utilities import get_message
from sensor_msgs.msg import CompressedImage, Image

from fleetless_bridge import camera, camera_sources, passthrough, sampling
from fleetless_bridge.protocol import CameraSource

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


@dataclass(frozen=True)
class CameraStateUpdate:
    """One outgoing `bridgeCameraState` — see `protocol.
    bridge_camera_state_message` for the wire shape this becomes. `error`
    is `(code, message)` or `None`, the same shape `JobUpdate.error` uses.

    `cause` is required — every construction site below
    knows why it is sending this, and `{publishing: False, error: None}`
    alone used to mean three unrelated things (an answer to `camera_stop`, a
    config-change stop, a recovered source), tellable apart only by the
    cloud remembering what it last saw. No default here on purpose: a
    default would silently pick a reading for a call site nobody thought
    about, which is the exact bug this field exists to remove.

    `observed_at_ms`: when the state was *first*
    true, not when this frame happens to be sent — bridge capture time,
    same discipline `timestamp_ms` already holds for datapoint samples.
    Matters most for `report_current_camera_health`'s
    restatements: without it the cloud dated a failure from yesterday to
    the moment of a reconnect, because it used to stamp its own receive
    time instead. A construction site that is reporting something *fresh*
    (just classified, just observed) passes the current capture time; one
    that is *restating* a previously classified fact passes the time that
    fact was first true.

    `request_id`: the id of the `camera_start`/`camera_stop` this
    frame answers, or `None`. Every `cause=CAMERA_STATE_CAUSE_COMMAND` site
    below carries the command's own `request_id` through; every other
    cause passes `None` — an unsolicited report answers no request by
    definition, and that is the majority of frames on a healthy system."""

    slug: str
    publishing: bool
    error: Optional[Tuple[str, str]]
    cause: str
    observed_at_ms: int
    request_id: Optional[str]


#: The third camera type, known by name. Nothing here imports
#: `foxglove_msgs`, and neither `package.xml` nor the test image names it: a
#: robot that has the package can use the type, and one that has not reports
#: `unknown type` for the camera that asks for it.
COMPRESSED_VIDEO_TYPE = "foxglove_msgs/msg/CompressedVideo"


#: The fields the bridge reads that type by. `timestamp` is the publisher's
#: own clock and is not used as time: `timestamp_ms` is bridge capture time
#: for every camera. It is in this list because a class without it is not
#: the message this name promises.
COMPRESSED_VIDEO_FIELDS = ("data", "format", "timestamp")


def _missing_fields(message_class: Any, names: Sequence[str]) -> List[str]:
    """Which of `names` a ROS message class does not have."""
    getter = getattr(message_class, "get_fields_and_field_types", None)
    present = getter() if callable(getter) else {}
    return [name for name in names if name not in present]


class _RosSourceAdapter(camera_sources.CameraSourceAdapter):
    """`kind: 'ros'` — the one adapter camera_sources.py's rclpy-free module
    cannot host itself (it needs `self._node`; see that module's own
    docstring), so it lives here
    instead. Unlike the three threaded adapters, `start()`/`stop()` create
    and destroy an rclpy subscription directly rather than spinning up a
    background thread: a subscription callback already runs on the
    executor thread this whole class exists to stay on (see the module
    docstring's "all node interaction happens on the executor thread"
    rule), and creating one is fast and synchronous — there is no connect
    attempt to hand off.

    Type resolution happens in `__init__`, not `start()`: an unresolvable
    or non-image type must fail the config apply immediately (a per-slug
    `config_applied` error), the same promise the earlier code made, not
    surface later as a silent subscription to nothing.

    Decode-on-demand — decode only what someone will see — works here
    because ROS can retain a deserialized message (near-free — DDS
    deserialization itself still happens, rclpy gives no way to skip
    that) without ever converting it, which is what `raw` is for. The MJPEG
    adapter follows the same scheme with the bytes of a part; the RTSP and
    V4L2 adapters in camera_sources.py decode on their own background
    thread at source rate regardless of whether anyone is watching — they
    must, to know a frame arrived at all.

    A `CompressedImage` is also kept as the source encoded it: `encoded`
    gets a reference to its data on every message, watched or not, so a
    snapshot can be those bytes unchanged (`RuntimeSnapshots._passthrough_snapshot`).
    Nothing is read here, the `format` string least of all: what the bytes
    are is found out when a snapshot is due."""

    def __init__(
        self,
        *,
        node,
        topic: str,
        type_name: str,
        on_frame: camera_sources.OnFrame,
        on_error: camera_sources.OnError,
        raw: "camera.RawFrameHolder",
        conversion_wanted: Callable[[], bool],
        on_raw_frame: Callable[[int], None],
        encoded: Optional["camera.EncodedFrameHolder"] = None,
        on_video: Optional[Callable[[str, bytes, int], None]] = None,
        on_picture: Optional[Callable[[], None]] = None,
    ) -> None:
        try:
            message_class = get_message(type_name)
        except Exception as exc:
            raise RuntimeError("unknown type {!r}: {}".format(type_name, exc)) from exc
        # Structural, like every other config-apply check: a camera's
        # `type` is contractually one of three (contracts'
        # cameraSource.ros), not an arbitrary message. Two of them are
        # classes this package depends on. The third is known by its name
        # and its fields only, so that `foxglove_msgs` stays something a
        # robot may or may not have: without it, `get_message` above has
        # already failed, for this one camera.
        self._video_type = type_name == COMPRESSED_VIDEO_TYPE
        if self._video_type:
            missing = _missing_fields(message_class, COMPRESSED_VIDEO_FIELDS)
            if missing:
                raise RuntimeError(
                    "{} lacks {} on this robot; the bridge reads the type by those fields".format(
                        type_name, ", ".join(missing)
                    )
                )
        elif message_class not in (Image, CompressedImage):
            raise RuntimeError(
                "camera type must be sensor_msgs/msg/Image, "
                "sensor_msgs/msg/CompressedImage or {}, got {!r}".format(
                    COMPRESSED_VIDEO_TYPE, type_name
                )
            )
        self._node = node
        self._topic = topic
        self._message_class = message_class
        self._on_frame = on_frame
        self._on_error = on_error
        self._raw = raw
        self._conversion_wanted = conversion_wanted
        self._on_raw_frame = on_raw_frame
        # Only a `CompressedImage` arrives encoded; an `Image` has nothing
        # to keep here.
        self._encoded = encoded if message_class is CompressedImage else None
        self._on_video = on_video
        self._on_picture = on_picture
        self._handle: Optional[object] = None

    def _video_codec(self, msg) -> Optional[str]:
        """What encoded video `msg` carries, lower case, or `None` for a
        picture. `CompressedVideo` always carries video and names the codec
        in `format`. A `CompressedImage` is video when its `format` names
        H.264 -- `h264` anywhere in it, any case -- and a picture otherwise,
        which is what it has always been here. Judged per message: the
        format is a field of the message, not of the topic."""
        if self._video_type:
            return str(getattr(msg, "format", "")).strip().lower()
        if self._message_class is CompressedImage and "h264" in str(msg.format).lower():
            return "h264"
        return None

    def _route_video(self, msg) -> bool:
        """Hands a message that carries encoded video to the camera's
        passthrough path and says so. `False` for a picture, which the
        callback below treats as it always has.

        A method and not part of the closure, so that a test can hand it a
        message of a type the test image does not have."""
        if self._on_video is None:
            return False
        codec = self._video_codec(msg)
        if codec is None:
            if self._on_picture is not None and self._message_class is CompressedImage:
                self._on_picture()
            return False
        # Not converted and not held as a raw picture: the bytes go on as
        # they are, with the capture instant read first as for a picture.
        timestamp_ms = sampling.capture_timestamp_ms()
        self._on_video(codec, bytes(msg.data), timestamp_ms)
        return True

    def start(self) -> None:
        def callback(msg):
            if self._route_video(msg):
                return
            # The capture instant, read before any conversion work — the
            # same bridge-capture-time promise a datapoint sample makes.
            # Rides with the raw message untouched when
            # nothing converts it now, so a snapshot pulled later still
            # reports capture time, never the moment it happened to be
            # decoded.
            timestamp_ms = sampling.capture_timestamp_ms()
            if self._encoded is not None:
                self._encoded.set(msg.data, timestamp_ms)
            if self._conversion_wanted():
                try:
                    bgr = camera.to_bgr(msg)
                except camera.UnsupportedImageError:
                    # One malformed frame must not kill the subscription,
                    # same rule a datapoint sample that fails to convert
                    # follows.
                    log.exception("Could not convert a camera frame on topic %r", self._topic)
                    return
                self._on_frame(bgr, timestamp_ms)
            else:
                # Nobody is watching live right now: keep only a reference
                # to the newest deserialized message (near-free) instead of
                # paying the imgmsg->BGR conversion cost for a frame a
                # snapshot pull may never even ask for. `_on_raw_frame`
                # still runs the shared error-clear (`_clear_source_error`)
                # — a camera recovering from a bad frame must not stay
                # reported broken just because nothing is converting its
                # frames right now.
                self._raw.set(msg, timestamp_ms)
                self._on_raw_frame(timestamp_ms)

        self._handle = self._node.create_subscription(
            self._message_class, self._topic, callback, 10
        )

    def stop(self) -> None:
        if self._handle is not None:
            self._node.destroy_subscription(self._handle)
            self._handle = None


@dataclass
class _CameraEntry:
    """One configured camera. `latest` is where the
    shared `_on_source_frame` hand-off deposits every accepted frame —
    read by the snapshot watchdog and a live publish task, both
    independent of each other and of how fast frames actually arrive
    (camera.py). `adapter` is one of the four `CameraSourceAdapter`
    implementations — everything here is source-kind-agnostic, which
    is the point of the seam."""

    source: CameraSource
    credentials: Optional[camera_sources.Credentials]
    width: int
    height: int
    fps: int
    bitrate_kbps: int
    # Seconds, the unit the wire uses — see `_next_snapshot`'s dueness check
    # for why the bridge does not convert.
    snapshot_interval_seconds: int
    rate: sampling.RatePolicy
    latest: camera.LatestFrameHolder
    # The newest frame nobody has converted yet: a message of the `kind:
    # 'ros'` adapter, or the bytes of an MJPEG part. Always constructed,
    # even for the RTSP and V4L2 sources that never write to it (they decode
    # on their own thread regardless; see `_RosSourceAdapter`'s docstring),
    # so `_CameraEntry`'s shape stays uniform across all four source kinds
    # and `_next_snapshot`'s lazy conversion never needs an
    # `isinstance`/`hasattr` check to run its dueness walk.
    raw: camera.RawFrameHolder
    adapter: camera_sources.CameraSourceAdapter
    # The newest frame as the source encoded it, for a source that delivers
    # JPEG: a `CompressedImage` topic or an MJPEG stream. Written on every
    # frame, watched or not; read when a snapshot is due
    # (`_passthrough_snapshot`). Empty for every other source, and one of
    # its own for an entry that is built without naming it.
    encoded: camera.EncodedFrameHolder = field(default_factory=camera.EncodedFrameHolder)
    # Watchdog bookkeeping for the snapshot timer, same shape as
    # `_PublisherEntry.last_activity_at`: `None` means "never sent one yet",
    # which is what makes the first snapshot go out as soon as a frame is
    # available rather than waiting out a full interval from config-apply
    # time — nothing was promised before there was anything to send.
    last_snapshot_at: Optional[float] = None
    # The adapter's most recent classified error, `(code, message,
    # observed_at_ms)`, or `None`. `start_live` reads this to answer an
    # actual join attempt immediately rather than opening a publisher for a
    # stream with nothing to publish. Also reported unsolicited, on every
    # transition into or out of an error, as a `camera_state` frame with
    # `cause: 'source'` — closing what the first camera release left open
    # ("no unsolicited camera_state for a background source failure with no
    # live session"). Cleared on the next accepted frame (`_on_source_frame`).
    #
    # `observed_at_ms` is when this error was first
    # classified, not "now" — `start_live`'s pre-check *reuses* this value to
    # answer a join attempt without a fresh error having just occurred, and
    # reporting "now" there would be the identical dating-a-restatement-to-
    # the-wrong-moment bug `observed_at_ms` itself exists to close, just at a
    # different call site.
    last_source_error: Optional[Tuple[str, str, int]] = None
    # The H.264 stream of a camera whose source can deliver one: RTSP with
    # `passthrough: true`, a `CompressedVideo` topic, a `CompressedImage`
    # topic (which carries H.264 or JPEG, by its messages). `None` for every
    # other camera. It holds the queue to the sender and the newest keyframe.
    h264_stream: Optional["passthrough.PassthroughStream"] = None
    # Whether this camera is a passthrough camera right now. Fixed for RTSP
    # and `CompressedVideo`; for `CompressedImage` it follows the messages.
    passes_through: bool = False
    # Capture time of the keyframe last decoded for a snapshot, so that one
    # keyframe is decoded once however often a snapshot comes due.
    keyframe_decoded_ms: Optional[int] = None
    # The log lines for a stream that cannot be passed through
    # (`_log_refusal`): the `time.monotonic()` of each line of the last
    # minute, the sentence the last of them names, and whether that last
    # line instead says that the reason keeps changing -- sentences have
    # been withheld since, and the one in force is still owed.
    refusal_logged_at: Deque[float] = field(default_factory=deque)
    refusal_last_logged: Optional[str] = None
    refusal_lines_withheld: bool = False
