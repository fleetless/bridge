# SPDX-License-Identifier: Apache-2.0
"""What a camera source hands the runtime: frames, encoded video and
pictures for a passthrough, errors, and the refusal log they share."""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import time
from typing import Any, Optional, Tuple

from fleetless_bridge import camera, passthrough, sampling
from fleetless_bridge.protocol import CAMERA_STATE_CAUSE_LIVE_LOST, CAMERA_STATE_CAUSE_SOURCE
from fleetless_bridge.runtime_cameras import CameraStateUpdate, _CameraEntry
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


#: The code every passthrough refusal is reported with: a wrong picture size,
#: B-frames, no keyframe, a codec other than H.264. It is the code the
#: adapters already report for a source that answers and cannot be used, so
#: the cloud's mapping needs no new entry.
PASSTHROUGH_REFUSAL_CODE = "source_error"


#: The sentence that says why a camera cannot be passed through is written
#: to the robot's log whenever it is another one than the last written, and
#: an unchanged one again at most once in this many seconds.
PASSTHROUGH_REFUSAL_LOG_INTERVAL_S = 60.0


#: How many such lines a camera can write within one interval. One more
#: line then says that the reason keeps changing, and counts as well.
PASSTHROUGH_REFUSAL_LOG_LINES = 8


#: What a codec is called in a sentence a developer reads.
_VIDEO_CODEC_NAMES = {"h265": "H.265", "hevc": "H.265", "vp9": "VP9", "av1": "AV1"}


def _codec_display_name(codec: str) -> str:
    """`codec` as a message's `format` field spelled it, for a camera error.
    The field is free text from whoever publishes the topic, so anything
    that is not a short plain word is not repeated."""
    if codec in _VIDEO_CODEC_NAMES:
        return _VIDEO_CODEC_NAMES[codec]
    if (
        0 < len(codec) <= 16
        and codec.replace("-", "").replace("_", "").replace(".", "").isalnum()
        and codec.isascii()
    ):
        return codec
    return "another codec"


class RuntimeCameraFrames(RuntimePart):
    """The runtime's handling of what its camera sources deliver."""

    _camera_last_reported_error = Forwarded("_runtime._camera_part")
    _cameras = Forwarded("_runtime._camera_part")
    _live_publishers = Forwarded("_runtime._live_part")
    _loop = Forwarded("_runtime")
    camera_states = Forwarded("_runtime")
    stop_live = Forwarded("_runtime._live_part")

    # --- cameras: sampling, fed by every adapter alike ---

    def _on_source_frame(
        self,
        slug: str,
        expected_entry: _CameraEntry,
        bgr: Any,
        timestamp_ms: int,
        arrived_s: Optional[float] = None,
    ) -> None:
        """The one hand-off every camera source feeds — ROS's own
        `_RosSourceAdapter` and the three from camera_sources.py alike.
        Resize and the `max_hz` rate limit happen here, uniformly, rather
        than per-adapter: nothing downstream of this method can tell which
        kind produced the frame, which is the actual point of the seam.

        `expected_entry` (a real defect found against the demo
        robot) is the `_CameraEntry` `_create_camera` built this adapter
        for — checked against `self._cameras[slug]`'s *current* entry
        before anything else, and dropped silently if they differ. Without
        this, a stale adapter's own frame — one whose `stop()` was called
        but whose thread has not yet noticed `_stop_event` (`_close()` is a
        deliberate no-op now; see `_CvCaptureAdapter`) — would land in the
        *new* entry `self._cameras.get(slug)` now resolves to, since a
        lookup by slug alone cannot tell the two apart. On a stream that
        had been running for minutes before a rotation, that window was
        long enough for real frames to keep flowing on a password the
        rotation was supposed to have retired — silently refreshing the
        wrong camera's freshness indefinitely, not merely for a moment.

        This does mean every frame of an RTSP or V4L2 source is decoded
        before the rate limit ever sees it: those two must decode on their
        own thread just to know a frame arrived at all. Not so for ROS and
        MJPEG: their adapters only reach this hand-off (via `on_frame`)
        when something is actually going to use the result — decode only
        what someone will see — otherwise the frame is held undecoded and
        any source error is cleared through `_clear_source_error` directly,
        bypassing this method's resize/rate-limit/`latest.set` entirely,
        since those only make sense for a frame that was actually
        converted.

        `arrived_s` is the `time.monotonic()` at which the frame arrived,
        for the one caller that hands a frame over later than that: a raw
        message converted after it was held (`_convert_due_raw_frame`). The
        rate limit counts between arrivals. Counted from a late conversion
        instead, the camera's very next message -- a full interval after
        the held one, but only a fraction of one after its conversion --
        would be refused as too early, and a camera publishing at about its
        configured `fps` would lose a frame after every held one. `None`
        means now, which is when every other frame arrives."""
        entry = self._cameras.get(slug)
        if entry is not expected_entry:
            return  # torn down, retargeted, or a stale adapter calling back in late

        if not entry.rate.should_send(None, time.monotonic() if arrived_s is None else arrived_s):
            return

        try:
            frame = camera.resize_if_needed(bgr, width=entry.width, height=entry.height)
        except Exception:  # noqa: BLE001 - one bad frame must not kill the source
            log.exception("Could not resize a camera frame for slug %r", slug)
            return

        entry.latest.set(frame, timestamp_ms)
        self._clear_source_error(slug, entry, timestamp_ms)

    def _on_source_jpeg(
        self,
        slug: str,
        expected_entry: _CameraEntry,
        data: bytes,
        timestamp_ms: int,
        decoded_by_the_adapter: bool = False,
    ) -> None:
        """A part of an MJPEG stream, as bytes. On the executor thread, like
        every other hand-off.

        `encoded` always gets it: that is what a snapshot is passed through
        from. `raw` gets it only when the adapter is not decoding the part
        itself: `raw` is what the lazy path decodes when a converted frame
        is needed after all, for a due snapshot that cannot be passed
        through or for a live start, both through `_convert_due_raw_frame`.
        A part the adapter decodes arrives as a frame through
        `_on_source_frame` instead. Held in `raw` as well, it would be
        decoded a second time, on this thread, whenever the rate limit had
        dropped the adapter's frame: the same rule the ROS callback follows.

        A part arriving is a camera that works: it clears a source error as
        any accepted frame does, decoded or not. Same stale-adapter guard as
        `_on_source_frame`."""
        entry = self._cameras.get(slug)
        if entry is not expected_entry:
            return
        entry.encoded.set(data, timestamp_ms)
        if not decoded_by_the_adapter:
            entry.raw.set(data, timestamp_ms)
        self._clear_source_error(slug, entry, timestamp_ms)

    def _clear_source_error(
        self, slug: str, expected_entry: _CameraEntry, timestamp_ms: int
    ) -> None:
        """The recovery half of accepting a frame — factored out of
        `_on_source_frame` so the ROS adapter's raw-storage path shares it
        too: storing an unconverted message must not run
        resize/rate-limit/`entry.latest.set` (those only apply to a frame
        that was actually converted, see `_on_source_frame`), but a camera
        that resumes delivering frames while idle (no live publisher,
        nothing snapshot-due, so its frames stay raw) still needs its
        `last_source_error` cleared — or it reads broken forever despite
        frames genuinely arriving, exactly the "a healthy thing reads as
        wrong" bug this recovery report exists to prevent (see below).

        Same stale-adapter guard as `_on_source_frame`; `timestamp_ms` is
        the accepted frame's own capture time (raw or converted),
        reported as `observed_at_ms` on a recovery — recovery was
        confirmed exactly when that frame was captured, not whenever this
        method happens to run.

        Reports a recovery exactly once, at the transition — not on every
        accepted frame afterwards. `had_error` is read before clearing so
        this only fires when there was something to recover from. This is
        the mirror image of an earlier defect: that one was a camera in a
        bad state reported healthy, "a wrong state reads as healthy". A
        camera that stays reported broken forever after being fixed is "a
        healthy thing reads as wrong", and it is worse — the developer has
        already done the work and is told it did not help.

        Read from `self._camera_last_reported_error`, keyed by slug, NOT
        from `entry.last_source_error` (found end to end): a
        credential fix re-sends config, which for RTSP/MJPEG changes the
        *resolved* credential and rebuilds the entry (`_apply_cameras`'s
        `source_or_credentials_changed`) — a fresh `_CameraEntry` with no
        memory of the old error. Keying off the entry would make the first
        good frame on the fixed credential look like an ordinary first
        frame, not a recovery, and nothing would ever be sent — a fixed
        camera reading broken forever, the exact case this recovery report
        exists to prevent. See `_camera_last_reported_error`'s own
        docstring in `__init__`."""
        entry = self._cameras.get(slug)
        if entry is not expected_entry:
            return  # torn down, retargeted, or a stale adapter calling back in late

        had_error = self._camera_last_reported_error.get(slug) is not None
        entry.last_source_error = None  # a good frame clears any prior classified failure
        self._camera_last_reported_error.pop(slug, None)
        if had_error:
            self.camera_states.put_threadsafe(
                self._loop,
                CameraStateUpdate(
                    slug,
                    False,
                    None,
                    cause=CAMERA_STATE_CAUSE_SOURCE,
                    observed_at_ms=timestamp_ms,
                    request_id=None,
                ),
            )

    def _on_source_error(
        self, slug: str, expected_entry: _CameraEntry, code: str, message: str
    ) -> None:
        """A non-ROS source's adapter failed to connect/authenticate/keep
        reading (the error path). Recorded locally (`_CameraEntry.
        last_source_error`, read by `start_live`'s own docstring for why a
        *join* answers with this directly rather than opening a publisher
        for nothing) **and** reported unsolicited — a background
        failure with no viewer watching used to be invisible until someone
        pressed "Go live", sometimes days later. `camera_sources.py`'s own
        adapters already report a given `(code, ...)` at most once per
        transition into it (`_report_once`/`_last_reported_code`), so this
        inherits that de-duplication for free — a prolonged outage becomes
        one report, not a flood. Same stale-adapter guard as
        `_on_source_frame` — see its docstring — so a superseded adapter's
        error can never overwrite the *current* adapter's own state
        either."""
        entry = self._cameras.get(slug)
        if entry is not expected_entry:
            return
        now = sampling.capture_timestamp_ms()
        entry.last_source_error = (code, message, now)
        # Slug-keyed, survives an entry rebuild — see `_on_source_frame`'s
        # matching comment and `_camera_last_reported_error`'s own
        # docstring in `__init__` for why this cannot just be `entry.
        # last_source_error` a second time.
        self._camera_last_reported_error[slug] = (code, message, now)
        self.camera_states.put_threadsafe(
            self._loop,
            CameraStateUpdate(
                slug,
                False,
                (code, message),
                cause=CAMERA_STATE_CAUSE_SOURCE,
                observed_at_ms=now,
                request_id=None,
            ),
        )
        if entry.passes_through and code == PASSTHROUGH_REFUSAL_CODE:
            # The stream turned into one that cannot be passed through while
            # somebody watched. There is nothing left to forward, so the
            # stream ends, and says why. A source that stalls or drops
            # (other codes) leaves a running stream as it leaves any other.
            self._log_refusal(slug, entry, message)
            self._end_live_from_executor(slug, (code, message))

    def _log_refusal(
        self, slug: str, entry: _CameraEntry, message: str, standing: bool = False
    ) -> None:
        """A line in the robot's own log for why `slug` cannot be passed
        through. The sentence travels to the cloud in the camera's state,
        and the console shows a state's kind and not its text, so this line
        is where the reason can be read. The sentence is this package's own,
        built from sizes and codec names, or an adapter's ("the camera
        answered RTSP 404").

        **The last line names the reason in force.** A sentence is held
        back only when it is the one written last, less than a minute ago:
        the same reason said again. Any other sentence is written, also one
        that was already written within the minute -- the callers hand a
        sentence on only when it changes, so one held back would never be
        offered again, and the log would end on a reason the camera no
        longer has for as long as the other one stands.

        A topic whose messages disagree about their codec changes its
        sentence with every message. `PASSTHROUGH_REFUSAL_LOG_LINES` lines a
        minute is where that ends: one more line then says that the reason
        keeps changing and that the camera's state carries the newest. That
        line stays the last one until a minute has room for a sentence
        again, so the log never ends on a reason that is no longer the
        camera's.

        `standing` is for a sentence that is not new: the reason the camera
        already has, met again with the next unit. It is written only if the
        log still owes it -- lines were withheld, and the reason that then
        stayed was among them. Otherwise a reason that stands is one line,
        not one a minute."""
        if standing and not entry.refusal_lines_withheld:
            return
        now_s = time.monotonic()
        written = entry.refusal_logged_at
        while written and now_s - written[0] >= PASSTHROUGH_REFUSAL_LOG_INTERVAL_S:
            written.popleft()
        if not written:
            # No line within the minute: whatever the last one named may be
            # named again.
            entry.refusal_last_logged = None
        if message == entry.refusal_last_logged:
            return
        if len(written) < PASSTHROUGH_REFUSAL_LOG_LINES:
            written.append(now_s)
            entry.refusal_last_logged = message
            entry.refusal_lines_withheld = False
            log.warning("Camera slug %r cannot be passed through: %s", slug, message)
            return
        if entry.refusal_lines_withheld:
            return
        written.append(now_s)
        entry.refusal_last_logged = None
        entry.refusal_lines_withheld = True
        log.warning(
            "Camera slug %r: the reason it cannot be passed through keeps "
            "changing; no more than %d lines a minute name it, the camera's "
            "state carries the newest",
            slug,
            PASSTHROUGH_REFUSAL_LOG_LINES,
        )

    # --- cameras: H.264 that is passed through ------------------------------

    def _on_camera_video(
        self, slug: str, expected_entry: _CameraEntry, codec: str, data: bytes, timestamp_ms: int
    ) -> None:
        """One ROS message carrying encoded video, on the executor thread.

        H.264 goes into the camera's stream, which decides what becomes of
        it; any other codec is a camera error. Nothing is decoded here.
        Same stale-adapter guard as `_on_source_frame`."""
        entry = self._cameras.get(slug)
        if entry is not expected_entry or entry.h264_stream is None:
            return
        if codec != "h264":
            # Whatever the stream still holds is the H.264 the topic carried
            # before: of a camera that is refused, nothing is published.
            entry.h264_stream.reset()
            self._on_passthrough_refused(
                slug,
                entry,
                "the topic carries {} and not H.264; passthrough forwards H.264 only".format(
                    _codec_display_name(codec)
                ),
            )
            return
        if not entry.passes_through:
            self._set_passes_through(slug, entry, True)
        try:
            accepted = entry.h264_stream.push(data, timestamp_ms)
        except passthrough.PassthroughRefused as refused:
            self._on_passthrough_refused(slug, entry, str(refused))
            return
        if accepted:
            self._clear_source_error(slug, entry, timestamp_ms)

    def _on_camera_picture(self, slug: str, expected_entry: _CameraEntry) -> None:
        """A `CompressedImage` topic delivered a picture. If it carried
        H.264 until now, the camera is a picture source again."""
        entry = self._cameras.get(slug)
        if entry is expected_entry and entry.passes_through:
            self._set_passes_through(slug, entry, False)

    def _set_passes_through(self, slug: str, entry: _CameraEntry, passes_through: bool) -> None:
        """A `CompressedImage` topic changed what it carries. A stream that
        runs was built for the other kind and ends; the cloud's next
        `camera_start` gets the publisher that fits."""
        entry.passes_through = passes_through
        entry.keyframe_decoded_ms = None
        if not passes_through:
            entry.h264_stream.reset()
        self._end_live_from_executor(
            slug,
            (
                "live_unavailable",
                "the topic changed from {} to {}; the stream ended and can be started again".format(
                    "pictures" if passes_through else "H.264",
                    "H.264" if passes_through else "pictures",
                ),
            ),
        )

    def _on_passthrough_refused(self, slug: str, entry: _CameraEntry, message: str) -> None:
        """A refused stream raises for every unit until its cause is gone;
        the camera reports it once."""
        current = entry.last_source_error
        if current is not None and current[:2] == (PASSTHROUGH_REFUSAL_CODE, message):
            # Reported already. The log may still owe it: if the reason kept
            # changing and lines were withheld, the one that then stayed is
            # written here, once a minute has room for it.
            self._log_refusal(slug, entry, message, standing=True)
            return
        self._on_source_error(slug, entry, PASSTHROUGH_REFUSAL_CODE, message)

    def _end_live_from_executor(self, slug: str, error: Tuple[str, str]) -> None:
        """Ends `slug`'s running stream from the executor thread, with a
        reason. `stop_live` is the event loop's, so the work is handed there
        and not waited for. A slug that is not live is left alone.

        The membership test reads `_live_publishers` from the wrong thread,
        like `conversion_wanted` does and for the same price: a stream that
        commits in the instant after it is not seen here, which is why
        `start_live` looks at the camera's error once more after its join."""
        if slug not in self._live_publishers or self._loop is None:
            return

        def report(future: "concurrent.futures.Future") -> None:
            if not future.cancelled() and future.exception() is not None:
                log.error(
                    "Could not end the live stream for slug %r: %s",
                    slug,
                    type(future.exception()).__name__,
                )

        try:  # noqa: SIM105
            asyncio.run_coroutine_threadsafe(
                self.stop_live(slug, cause=CAMERA_STATE_CAUSE_LIVE_LOST, error=error),
                self._loop,
            ).add_done_callback(report)
        except RuntimeError:
            pass  # the loop is closed; every stream ended with it
