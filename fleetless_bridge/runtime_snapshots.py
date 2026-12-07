# SPDX-License-Identifier: Apache-2.0
"""A camera's snapshot: the newest frame, converted or passed through,
within the snapshot's byte limit."""

from __future__ import annotations

import concurrent.futures
import logging
import time
from typing import Optional

from fleetless_bridge import camera, passthrough
from fleetless_bridge.protocol import snapshot_frame
from fleetless_bridge.runtime_cameras import _CameraEntry
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


def _done_future() -> "concurrent.futures.Future":
    """A future that already holds `None`: for work that was asked for and
    turned out to be nothing to do, where the caller is promised a future."""
    future: "concurrent.futures.Future" = concurrent.futures.Future()
    future.set_result(None)
    return future


class RuntimeSnapshots(RuntimePart):
    """The runtime's camera snapshots."""

    _cameras = Forwarded("_runtime._camera_part")
    _enqueue = Forwarded("_runtime")
    _guard = Forwarded("_runtime")
    _on_source_frame = Forwarded("_runtime._frame_part")
    _snapshot_max_bytes = Forwarded("_runtime")
    _stopped = Forwarded("_runtime")
    _submit_async = Forwarded("_runtime")

    def convert_newest_raw_frame(self, slug: str) -> "concurrent.futures.Future":
        """Convert the newest message `slug`'s camera holds unconverted, now,
        instead of leaving it for the next snapshot -- for the moment a
        converted frame becomes wanted. There are two such moments: a live
        start, and a paused publisher resuming because somebody subscribed
        again.

        While nobody watches, a ROS camera keeps only its newest raw message
        (`_RosSourceAdapter`). Whoever starts watching would otherwise look at
        whatever `entry.latest` last held -- an old snapshot's frame, or
        nothing at all -- until the camera's next message arrived and was
        converted: up to one whole camera interval.

        Queues the work on the executor thread and returns at once with its
        future, from the loop thread or any other. Nothing has to wait for
        it: the frame lands in `entry.latest` through `_on_source_frame`,
        like every other, and whoever reads the holder finds it there.

        A no-op for a slug with no camera, for a camera holding nothing raw
        -- an RTSP or V4L2 source never does, it decodes continuously --
        and for a raw message older than what `latest` already has.

        Also a no-op while the runtime is not running, and the future it
        returns is then already done. Before `start` there is no guard
        condition to wake the executor with, and `_enqueue` would leave its
        item in the queue and fail on the wake-up; after `stop` the guard
        condition belongs to a destroyed node. Whoever asks does not know
        which of the two it is and has no use for the difference: there is no
        camera to convert a frame for either way. The same guard, for the
        same reason, as `_on_job_delivered`."""
        if self._guard is None or self._stopped:
            return _done_future()
        try:
            return self._enqueue(lambda: self._convert_newest_raw_frame(slug))
        except Exception:  # noqa: BLE001 - shutting down between the check and the wake-up
            log.debug(
                "Could not hand the conversion of the newest camera frame for slug %r to the executor",  # noqa: E501
                slug,
                exc_info=True,
            )
            return _done_future()

    def _convert_newest_raw_frame(self, slug: str) -> None:
        """Runs on the executor thread, where `self._cameras` lives. Never
        raises: nobody is waiting for this result, so an exception left in
        the future would be an exception nobody ever reads."""
        entry = self._cameras.get(slug)
        if entry is None:
            return
        try:
            self._convert_due_raw_frame(slug, entry)
        except Exception:  # noqa: BLE001 - logged here or lost
            log.exception("Could not convert the newest camera frame for slug %r", slug)

    def _decode_due_keyframe(self, slug: str, entry: _CameraEntry) -> None:
        """The snapshot of a passthrough camera: its newest keyframe, decoded
        now. Called for a camera `_next_snapshot` has just found due, beside
        `_convert_due_raw_frame` and for the same reason -- nothing is
        decoded for a picture nobody asked for, and a passthrough camera is
        decoded nowhere else at all.

        One keyframe is decoded once: a snapshot that comes due before the
        next keyframe sends the picture `entry.latest` already holds. `fps`
        bounds how often one is taken, and the header carries the keyframe's
        capture time.

        **A still is not a frame arriving.** The picture goes into
        `entry.latest` here, and not through `_on_source_frame`, whose last
        step clears the camera's source error: the keyframe may have been
        kept for a while, and a camera is reported healthy by a unit that
        arrived (`_on_camera_video`, the RTSP adapter's `on_healthy`), never
        by somebody looking at what it sent earlier. For the same reason
        nothing is decoded while an error stands: what the stream still
        holds then is from before the error."""
        stream = entry.h264_stream
        if stream is None or not entry.passes_through:
            return
        if entry.last_source_error is not None:
            return
        keyframe = stream.newest_keyframe()
        if keyframe is None or keyframe.timestamp_ms == entry.keyframe_decoded_ms:
            return
        if not entry.rate.should_send(None, time.monotonic()):
            return  # too soon by `fps`; this keyframe, or a newer one, at the next pull
        entry.keyframe_decoded_ms = keyframe.timestamp_ms
        try:
            bgr = passthrough.decode_keyframe(keyframe.data)
            frame = camera.resize_if_needed(bgr, width=entry.width, height=entry.height)
        except passthrough.KeyframeDecodeError as exc:
            log.error("Could not decode a keyframe for a snapshot of camera slug %r: %s", slug, exc)
            return
        except Exception:  # noqa: BLE001 - one bad picture must not end the snapshot walk
            log.exception("Could not resize a keyframe's picture for slug %r", slug)
            return
        entry.latest.set(frame, keyframe.timestamp_ms)

    async def next_snapshot(self, max_bytes: int) -> Optional[bytes]:
        """The wire-ready bytes of the next snapshot that is due, or `None`
        when nothing is due or nothing fits. Pulled by `client.py`'s
        `PrioritizedWriter`: snapshots are pulled and fitted, not queued and
        dropped — it asks only once every tier above 5 is
        idle, and it says how many bytes it can currently afford.

        Pulled rather than queued, which retires `SnapshotQueue` and with
        it 2.0.2's drop-and-probe machinery: a queue could only hold frames
        encoded against a guess made earlier, so a link that had slowed
        down left the pump holding frames it then had to *drop*, and a
        counter of consecutive drops had to exist to ever re-measure the
        link. Pulling asks at the moment of sending, with the rate the
        writer has just measured, so drop-oldest is implicit (there is
        never more than the newest frame) and there is nothing to probe.

        `max_bytes` is the writer's budget; the camera's own configured
        ceiling still applies, and the smaller of the two wins. Both are
        real: `self._snapshot_max_bytes` is what the *wire format* and the
        socket's `maxPayload` allow (a frame over it closes the
        connection and takes datapoints, jobs, commands and config with
        it), while `max_bytes` is what the *link* can carry inside the
        occupancy budget. Neither subsumes the other.

        Runs the walk on the executor thread via `_submit_async`, like
        every other `_cameras` reader: `entry.latest` and
        `entry.last_snapshot_at` are executor-thread state, and
        `camera.encode_snapshot_jpeg` is real CPU work that must not run on
        the event loop the writer is being served from."""
        return await self._submit_async(
            lambda: self._next_snapshot(min(max_bytes, self._snapshot_max_bytes))
        )

    def _convert_due_raw_frame(self, slug: str, entry: _CameraEntry) -> None:
        """Lazy half of the decode gate: when nobody has a live
        publisher running for `slug`, `_RosSourceAdapter`'s callback leaves
        each arriving message in `entry.raw` instead of converting it (the
        eager half — see `conversion_wanted` in `_create_camera`), and the
        parts of an MJPEG stream are held there the same way. Called
        for a camera `_next_snapshot`'s dueness walk has just decided is
        actually due, and for one whose live stream is starting
        (`convert_newest_raw_frame`) — so a camera nobody ever pulls a
        snapshot for, and nobody watches live, never pays the imgmsg->BGR
        conversion cost at all — the actual point of this whole task.

        Runs on the executor thread, the same thread `_RosSourceAdapter`'s
        callback runs on (this whole walk does, via `_submit_async`), so
        `entry.raw` needs no cross-thread handling beyond its own lock and
        `camera.to_bgr` is safe to call directly here.

        `entry.raw.take_frame()` unconditionally, even when the frame turns out
        to be the "already superseded" branch below: with the executor
        thread as the only reader and the only writer of both `raw` and
        `latest`, there is no concurrent second look to lose by consuming
        it eagerly, and a raw frame older than what `latest` already holds
        has no value either way — leaving it in the slot would only make a
        later call redo this same comparison against the same stale
        answer."""
        raw = entry.raw.take_frame()
        if raw is None:
            return
        msg, raw_timestamp_ms = raw.msg, raw.timestamp_ms
        latest = entry.latest.get()
        if latest is not None and latest.timestamp_ms >= raw_timestamp_ms:
            return  # `latest` is already at least as fresh as the raw frame was
        try:
            bgr = camera.to_bgr(msg)
        except camera.UnsupportedImageError:
            log.exception("Could not convert a camera frame for slug %r", slug)
            return
        # The same shared hand-off the eager (live) path uses — RatePolicy
        # and `entry.latest` stay the single source of truth for both,
        # never a second copy of either rule. `raw_timestamp_ms`
        # is the raw frame's own capture time (read in the ROS callback
        # before anything else), not this conversion's — the snapshot that
        # eventually goes out must report when the camera saw it, not when
        # somebody got around to decoding it. The rate limit is told when
        # the message arrived for the same reason: it has been waiting here,
        # and the wait is not part of the camera's cadence.
        self._on_source_frame(slug, entry, bgr, raw_timestamp_ms, arrived_s=raw.arrived_s)

    def _passthrough_snapshot(
        self, slug: str, entry: _CameraEntry, max_bytes: int
    ) -> Optional[bytes]:
        """The source's own JPEG as the snapshot: its bytes, unchanged, in a
        frame that reports its own size and capture time. `None` when the
        decode-resize-encode path has to run instead.

        It applies when the newest frame the source encoded is a JPEG every
        browser shows, in exactly the configured `width`×`height`, and no
        longer than `max_bytes` — the budget of this pull, which
        `next_snapshot` has already cut down to the wire's ceiling. Then
        nothing is decoded, resized or encoded: the camera has done that
        work once and the bridge does not do it again.

        What the bytes are is read from the bytes (`camera.jpeg_size`). A
        `CompressedImage` says in `format` what it holds, and nothing checks
        that it is true.

        Whether somebody is watching live makes no difference: the encoded
        frame is kept on every message either way. A frame too long for
        this pull is not held against the next one, which may have more
        room."""  # noqa: RUF002
        held = entry.encoded.get()
        if held is None:
            return None
        data = held.data
        try:
            if len(data) > max_bytes:  # type: ignore[arg-type]
                return None
            if camera.jpeg_size(data) != (entry.width, entry.height):
                return None
            image_bytes = bytes(data)  # type: ignore[arg-type]
        except Exception as exc:  # noqa: BLE001 - whatever a source holds its data in
            log.error(
                "Could not read the encoded frame of camera slug %r: %s",
                slug,
                type(exc).__name__,
            )
            return None
        return snapshot_frame(
            slug=slug,
            mime="image/jpeg",
            width=entry.width,
            height=entry.height,
            # Capture time of this very frame (the standing `timestamp_ms`
            # rule), not of whatever was converted last.
            timestamp_ms=held.timestamp_ms,
            image_bytes=image_bytes,
        )

    def _next_snapshot(self, max_bytes: int) -> Optional[bytes]:
        """The dueness walk, on the executor thread. Every configured
        camera, independent of live — a camera nobody is
        watching live still sends snapshots on schedule, and this loop has
        no notion of live at all to accidentally couple the two. A camera
        with nothing captured yet (`latest.get() is None`) is skipped
        without arming `last_snapshot_at`, so the first snapshot goes out
        the moment a frame *becomes* available rather than waiting out a
        full interval measured from config-apply time — nothing was
        promised before there was anything to send.

        Disconnected is no longer checked here, and does not need to
        be: the caller is the session's writer, which exists only while a
        session does. Nothing is encoded, queued or dated while
        disconnected, so the gap stays honest — a snapshot gap must never
        become a delayed burst of stale images presented as current — and
        the check is not duplicated into a second place that
        could later disagree with the first.

        At most one frame per call, first due camera wins. Arming
        `last_snapshot_at` on every camera it *tries* is what keeps that
        fair: a camera just served is not due again, so the next call
        starts at whichever camera is.

        Only *now*, for a camera that is actually due, does
        `_convert_due_raw_frame` decode anything a source left raw —
        a camera that never has a snapshot pulled for it, and no live
        publisher either, never pays the conversion cost at all.

        And not even then for a source that already delivers the snapshot:
        `_passthrough_snapshot` is asked first, and a JPEG in the configured
        size goes out as it came."""
        now = time.monotonic()
        for slug, entry in list(self._cameras.items()):
            if entry.last_snapshot_at is not None:  # noqa: SIM102
                # Seconds throughout, and deliberately so: the 3.0 format renamed the
                # wire field `snapshot_interval_ms` -> `snapshot_interval_
                # seconds` and re-scaled it, and `time.monotonic()` has
                # always been seconds. Holding the entry in seconds too
                # leaves this file with **no conversion at all** — the `*
                # 1000.0` that used to sit on this line is gone rather than
                # moved. That is the answer to "keep milliseconds
                # internally?": a wire whose number now means something
                # 1000x different is best defended against by having exactly
                # one unit in the bridge and no arithmetic to get wrong. It
                # costs nothing in precision — contracts bounds the interval
                # at 1..3600 whole seconds — and any code still reaching for
                # the old `_ms` name is a NameError, not a silent 1000x bug.
                if now - entry.last_snapshot_at < entry.snapshot_interval_seconds:
                    continue
            # Not for a camera that passes H.264 through: a JPEG it still
            # holds is from before its topic changed, and its snapshot is
            # its newest keyframe (`_decode_due_keyframe`, below).
            passed_through = (
                None if entry.passes_through else self._passthrough_snapshot(slug, entry, max_bytes)
            )
            if passed_through is not None:
                entry.last_snapshot_at = now
                return passed_through
            self._convert_due_raw_frame(slug, entry)
            self._decode_due_keyframe(slug, entry)
            frame = entry.latest.get()
            if frame is None:
                continue
            try:
                encoded = camera.encode_snapshot_jpeg(frame.bgr, max_bytes=max_bytes)
            except camera.UnsupportedImageError:
                log.exception("Could not encode a snapshot for camera slug %r", slug)
                continue
            # Counts as "tried this interval" whether or not anything was
            # actually sent — without this, a frame nothing can shrink
            # under the ceiling would be re-encoded, at every quality and
            # resolution this module tries, on every single pull.
            entry.last_snapshot_at = now
            if encoded is None:
                # Never send something that would close the socket (ws
                # enforces its own maxPayload before the frame reaches the
                # application, closing the connection with 1009 and taking
                # datapoints, jobs, commands and config down with it) — a
                # dropped snapshot is a gap, the same honest answer
                # already established for a disconnected bridge. Logged
                # loudly and every time, not just once: a camera that can
                # never fit is a configuration error a developer needs to
                # see, not a mystery buried in a single startup line.
                log.error(
                    "Camera slug %r: no JPEG encoding of this frame fits under "
                    "the %d-byte snapshot limit even at the most aggressive "
                    "quality/resolution backoff — dropping this snapshot "
                    "rather than closing the bridge socket. Check the "
                    "camera's configured resolution.",
                    slug,
                    max_bytes,
                )
                continue
            image_bytes, width, height = encoded
            return snapshot_frame(
                slug=slug,
                mime="image/jpeg",
                width=width,
                height=height,
                # Capture time, from the frame — never the moment this was
                # encoded or sent (the standing `timestamp_ms` rule).
                timestamp_ms=frame.timestamp_ms,
                image_bytes=image_bytes,
            )
        return None
