# SPDX-License-Identifier: Apache-2.0
"""The cameras the configuration asks for: their sources, credentials,
health, and the creation and teardown of each."""

from __future__ import annotations

import logging
import threading
from typing import Callable, Dict, List, Mapping, Optional, Tuple

from fleetless_bridge import camera, camera_sources, passthrough, sampling
from fleetless_bridge.protocol import (
    APPLY_ERROR_CODE_UNKNOWN,
    APPLY_ERROR_KIND_CAMERA,
    CAMERA_STATE_CAUSE_CONFIG_CHANGE,
    CAMERA_STATE_CAUSE_SOURCE,
    ApplyError,
    CameraConfig,
    CameraSource,
    MjpegSource,
    RosSource,
    RtspSource,
    V4l2Source,
)
from fleetless_bridge.runtime_cameras import (
    COMPRESSED_VIDEO_TYPE,
    CameraStateUpdate,
    _CameraEntry,
    _RosSourceAdapter,
)
from fleetless_bridge.runtime_part import Forwarded, RuntimePart
from fleetless_bridge.runtime_work import WORK_TIMEOUT_S

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


#: The type that carries a picture or H.264, by its messages' `format`.
COMPRESSED_IMAGE_TYPE = "sensor_msgs/msg/CompressedImage"


class RuntimeCameras(RuntimePart):
    """The runtime's cameras."""

    _clear_source_error = Forwarded("_runtime._frame_part")
    _enqueue = Forwarded("_runtime")
    _live_publishers = Forwarded("_runtime._live_part")
    _loop = Forwarded("_runtime")
    _node = Forwarded("_runtime")
    _on_camera_picture = Forwarded("_runtime._frame_part")
    _on_camera_video = Forwarded("_runtime._frame_part")
    _on_source_error = Forwarded("_runtime._frame_part")
    _on_source_frame = Forwarded("_runtime._frame_part")
    _on_source_jpeg = Forwarded("_runtime._frame_part")
    _submit_async = Forwarded("_runtime")
    camera_states = Forwarded("_runtime")
    stop_live = Forwarded("_runtime._live_part")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        self._cameras: Dict[str, _CameraEntry] = {}
        # The last background health error *reported to the wire* for a
        # slug, or absent — deliberately keyed by slug, not held on
        # `_CameraEntry` (bug found end-to-end: a credential fix
        # re-sends config, which for RTSP/MJPEG changes the *resolved*
        # credential and so counts as `source_or_credentials_changed` in
        # `_apply_cameras` — the entry is destroyed and rebuilt, a fresh
        # `_CameraEntry` with `last_source_error=None` by construction. A
        # recovery report keyed off the entry's own field then has nothing
        # to transition *from*: the new entry never recorded the old
        # error, so the first good frame on the fixed credential looks
        # like an ordinary first frame, not a recovery, and nothing is
        # ever sent. This is exactly the fixed-camera-still-reads-broken
        # case this re-report exists to prevent — and it only ever showed up end to
        # end, because nothing local looks wrong: the new adapter and the
        # new entry are both behaving correctly on their own terms.
        # Survives an entry rebuild for the *same* slug on purpose; popped
        # only when the slug leaves the config entirely (`_apply_cameras`'s
        # removal branch) — a slug that reappears later is (from the wire's
        # perspective) a new camera, not a continuation.
        #
        # `(code, message, observed_at_ms)` — the
        # third element is when the error was first classified, so a later
        # restatement (`report_current_camera_health`) can say when the
        # state actually became true rather than dating it to the moment of
        # the restatement, the exact bug that field exists to close.
        self._camera_last_reported_error: Dict[str, Tuple[str, str, int]] = {}

    def _destroy_all_cameras(self) -> None:
        """Only ever called from `RosRuntime.stop()`'s final teardown
        (never from `_apply_cameras`) — and, unlike a mid-session camera
        removal, this one **waits** for every camera's stop thread to
        actually finish before returning. `stop()` proceeds
        straight to `rclpy.shutdown()` after this returns; letting that
        race an adapter thread still running native code inside
        `cv2.VideoCapture` segfaulted, reproduced locally, independent of
        the mid-session credential-rotation bug the throwaway-thread
        design itself fixes. Each `adapter.stop()` already bounds its own
        wait internally (`_ThreadedSourceAdapter`'s own join timeout), so
        this join is a formality in the ordinary case, not a new source of
        slowness — and a slow-but-clean shutdown is the trade this file
        makes over a fast one that can crash."""
        stop_threads = [
            thread
            for thread in (self._destroy_camera(slug) for slug in list(self._cameras))
            if thread is not None
        ]
        for thread in stop_threads:
            thread.join(timeout=WORK_TIMEOUT_S)
            if thread.is_alive():
                log.error(
                    "A camera stop thread did not finish during shutdown within %.0fs",
                    WORK_TIMEOUT_S,
                )

    async def apply_cameras(self, cameras: Mapping[str, CameraConfig]) -> List[ApplyError]:
        """Diffs `cameras` against the live subscriptions, the same
        topic/type-retarget shape `apply_config` uses for datapoints — a
        camera is slug-addressed like a datapoint, not ros_name-addressed
        like an action/service/publisher. There is no second credentials
        argument any more: the 3.0 format retired the wire-only
        map beside `doc` and put each camera's username and password inside
        its own source, so there is no longer a second place for them to
        disagree with.

        Any changed field for a slug currently live — not only a
        source retarget — stops that stream rather than leaving it frozen
        on the pre-change frame. The diff itself runs on
        the executor thread (`_apply_cameras`, same rule as every other
        config-apply here); `stop_live` is an asyncio method that must run
        on the event loop thread, so it happens here, after the diff
        returns which slugs changed — see `_apply_cameras`'s docstring for
        why the resulting brief window (an already-abandoned holder read
        for a few more milliseconds by a publisher about to be torn down)
        is an acceptable trade rather than something worth a second
        cross-thread round trip to close."""
        errors, changed_live_slugs = await self._submit_async(lambda: self._apply_cameras(cameras))
        for slug in changed_live_slugs:
            # this is not an answer to a camera_stop command, so it
            # must not read as one — a no-op for a slug that was not live.
            await self.stop_live(slug, cause=CAMERA_STATE_CAUSE_CONFIG_CHANGE)
        return errors

    async def report_current_camera_health(self) -> None:
        """Reports every configured camera's current background-health
        state unsolicited, `cause: 'source'` — not only on the next
        transition. Meant to be called exactly once per connection, by
        client.py, right after the first config apply following a fresh
        `hello_ok` — this method does not need to know why it was called,
        only to tell the truth about everything it currently has an
        opinion on.

        Closes a defect found end to end: `RosRuntime` survives a
        WebSocket reconnect untouched — only client.py's per-session loop
        restarts, this object does not — but the *cloud's* health store
        does not survive a cloud restart, and a transition-only channel
        has nothing to say to a receiver that has forgotten everything a
        camera was ever thought to be. Verified against the running
        system: after a bridge restart the state reappears (everything is
        genuinely new), after a cloud restart it did not, because nothing
        local changed and nothing local was there to notice.

        Reports unconditionally rather than trying to detect whether the
        far end actually lost anything — the cloud's store already no-ops on
        an unchanged `(state, reason)` pair, and detecting staleness here
        would itself be exactly the kind of remembered state that caused
        the entry-rebuild bug this cluster already fixed once.

        Three-way rule per slug, deliberately not four: a known error is
        reported as itself; a confirmed frame with no known error is
        reported as recovered (`error: None`); neither yet — an adapter
        that has not resolved anything — is skipped outright. `unknown`
        is reserved for "attempted and could not classify the
        failure"; using it for "never attempted" would make one word
        carry two facts, the same mistake `cause` itself exists to
        prevent. The first real report follows within whatever the
        adapter's own connect/preflight timeout is — seconds, not
        longer, except V4L2's still-open unbounded-read gap (tracked
        separately, not new scope here)."""
        await self._submit_async(self._report_current_camera_health)

    def _report_current_camera_health(self) -> None:
        """Runs on the executor thread (via `_submit_async`) — the same
        rule every other reader of `self._cameras` follows."""
        for slug, entry in self._cameras.items():
            classified = self._camera_last_reported_error.get(slug)
            if classified is not None:
                code, message, observed_at_ms = classified
                self.camera_states.put_threadsafe(
                    self._loop,
                    CameraStateUpdate(
                        slug,
                        False,
                        (code, message),
                        cause=CAMERA_STATE_CAUSE_SOURCE,
                        observed_at_ms=observed_at_ms,
                        request_id=None,
                    ),
                )
                continue
            seen_ms = self._newest_frame_ms(entry)
            if seen_ms is not None:
                # Confirmed ok as of the latest frame's own capture time —
                # not "now": this is a restatement of a fact already true,
                # same reasoning as the error branch above.
                self.camera_states.put_threadsafe(
                    self._loop,
                    CameraStateUpdate(
                        slug,
                        False,
                        None,
                        cause=CAMERA_STATE_CAUSE_SOURCE,
                        observed_at_ms=seen_ms,
                        request_id=None,
                    ),
                )

            # else: nothing known yet about this slug — silence is the
            # honest answer, not `unknown`. The adapter's own first
            # success or failure reports for itself shortly, through the
            # ordinary unsolicited path (_on_source_frame/_on_source_error).

    @staticmethod
    def _newest_frame_ms(entry: _CameraEntry) -> Optional[int]:
        """The capture time of the newest frame this camera is known by, or
        `None` for a camera that has delivered none.

        **The one answer to "has this camera a frame".** A frame is known
        in three places: converted, in `latest`; as the source encoded it,
        in `encoded`; and, for a camera whose H.264 is passed through, as
        its stream's newest keyframe. A camera whose snapshots are all
        passed through never has the first and works all the same, so
        whoever asks only `latest` takes a working camera for one that never
        delivered: the health restatement would say nothing about it, and a
        live start would answer with an error from a stream drop it has long
        had frames since. Both ask here. A fourth place a frame can be held
        belongs in this method and nowhere else.

        All three carry their own lock, so this may be asked from the loop
        thread as well as from the executor."""
        seen_ms = [
            frame.timestamp_ms
            for frame in (entry.latest.get(), entry.encoded.get())
            if frame is not None
        ]
        # The third place: a passthrough camera's newest keyframe. Such a
        # camera has no picture anywhere until a snapshot was taken of it,
        # and its stream holds a keyframe only while the stream is one the
        # bridge forwards.
        if entry.passes_through and entry.h264_stream is not None:
            keyframe = entry.h264_stream.newest_keyframe()
            if keyframe is not None:
                seen_ms.append(keyframe.timestamp_ms)
        return max(seen_ms) if seen_ms else None

    # --- cameras: apply, runs on the executor thread -----

    def _resolve_camera_credentials(
        self, source: CameraSource
    ) -> Optional[camera_sources.Credentials]:
        """`None` for `ros`/`v4l2` (no credential concept); explicit-block-
        beats-URL-userinfo resolution for `rtsp`/`mjpeg`, via the same
        function camera_sources.py's own adapters would otherwise have had to
        duplicate.

        The 3.0 configuration format moved the pair inside the source itself, so there is no
        frame-level map to consult any more and nothing to thread through
        five call sites — the precedence is the same one the named ref had,
        for the same reason (a rotation must not appear to silently keep
        using the URL's old password)."""
        if isinstance(source, (RtspSource, MjpegSource)):
            return camera_sources.resolve_credentials(
                url=source.url, credentials=source.credentials
            )
        return None

    def _build_source_adapter(
        self,
        source: CameraSource,
        resolved_credentials: Optional[camera_sources.Credentials],
        on_frame: camera_sources.OnFrame,
        on_error: camera_sources.OnError,
        *,
        raw: camera.RawFrameHolder,
        conversion_wanted: Callable[[], bool],
        on_raw_frame: Callable[[int], None],
        encoded: Optional[camera.EncodedFrameHolder] = None,
        on_jpeg: Optional[camera_sources.OnJpeg] = None,
        h264_stream: Optional["passthrough.PassthroughStream"] = None,
        on_healthy: Optional[Callable[[int], None]] = None,
        on_video: Optional[Callable[[str, bytes, int], None]] = None,
        on_picture: Optional[Callable[[], None]] = None,
    ) -> camera_sources.CameraSourceAdapter:
        """The one place that turns a `CameraSource` into a running
        adapter. Everything below this — `_on_source_frame`, the snapshot
        watchdog, `start_live`'s backoff — takes only `(slug, bgr,
        timestamp_ms)` or a slug's `_CameraEntry`, never a source kind. If a
        future adapter needs a downstream special case, the seam moved to
        the wrong place.

        `raw`/`on_raw_frame`/`encoded` are `_RosSourceAdapter`-only and
        `on_jpeg` is the MJPEG adapter's; `conversion_wanted` goes to both,
        the two sources that can hold a frame without decoding it. All are
        accepted here unconditionally anyway, from `_create_camera`, which
        builds them regardless of source kind, so this stays a uniform call
        for all four rather than special-casing one of them at the call
        site too."""
        if isinstance(source, RosSource):
            return _RosSourceAdapter(
                node=self._node,
                topic=source.topic,
                type_name=source.type,
                on_frame=on_frame,
                on_error=on_error,
                raw=raw,
                conversion_wanted=conversion_wanted,
                on_raw_frame=on_raw_frame,
                encoded=encoded,
                on_video=on_video,
                on_picture=on_picture,
            )
        if isinstance(source, RtspSource) and source.passthrough:
            # Its own adapter, not a mode of the decoding one: it opens the
            # stream with another library and hands on units, not pictures.
            return camera_sources.RtspPassthroughSourceAdapter(
                url=source.url,
                transport=source.transport,
                credentials=resolved_credentials,
                stream=h264_stream,
                on_healthy=on_healthy,
                on_error=on_error,
            )
        if isinstance(source, RtspSource):
            return camera_sources.RtspSourceAdapter(
                url=source.url,
                transport=source.transport,
                credentials=resolved_credentials,
                on_frame=on_frame,
                on_error=on_error,
            )
        if isinstance(source, MjpegSource):
            return camera_sources.MjpegSourceAdapter(
                url=source.url,
                credentials=resolved_credentials,
                on_frame=on_frame,
                on_error=on_error,
                on_jpeg=on_jpeg,
                conversion_wanted=conversion_wanted,
            )
        if isinstance(source, V4l2Source):
            return camera_sources.V4l2SourceAdapter(
                device=source.device,
                on_frame=on_frame,
                on_error=on_error,
            )
        raise RuntimeError("unknown camera source kind: {!r}".format(source))  # pragma: no cover

    def _apply_cameras(
        self, cameras: Mapping[str, CameraConfig]
    ) -> Tuple[List[ApplyError], List[str]]:
        """Diffs `cameras` against the running adapters — the same
        slug-addressed shape `_apply_config` uses for datapoints. Returns
        `(errors, changed_live_slugs)`: the second list is the live-stream
        half of this method — every slug whose configuration changed in *any*
        field, source/credentials included, which `apply_cameras` (the
        async wrapper) then stops live for once this returns. A source or
        credentials change also needs a whole new adapter (below); a
        resolution/fps/bitrate/interval-only change updates the existing
        one in place but still needs live stopped, since those values are
        baked into the running publisher, not read from `_CameraEntry` on
        each frame.

        Recreating the adapter (when the source itself changed) happens
        here, before `apply_cameras` gets a chance to call `stop_live` —
        so for a source/credentials change specifically, a live publisher
        that is about to be stopped briefly keeps reading an already-
        abandoned `LatestFrameHolder` for the last few frames rather than
        the new one. That is a strictly smaller version of the exact bug
        this guard exists to close (frozen forever vs. frozen for a few
        milliseconds before a clean stop), and closing it fully would cost
        a second cross-thread round trip for every camera apply to save
        nothing any caller can observe."""
        wanted = cameras
        errors: List[ApplyError] = []
        changed_live_slugs: List[str] = []

        for slug in list(self._cameras):
            if slug not in wanted:
                self._destroy_camera(slug)
                changed_live_slugs.append(slug)
                # A slug leaving the config entirely, not merely being
                # retargeted — `_camera_last_reported_error` deliberately
                # survives a retarget (see `_on_source_frame`'s comment)
                # but must not survive the slug itself, or a later,
                # entirely unrelated camera reusing this slug would open
                # with a stale "recovered" report for a problem it never
                # had.
                self._camera_last_reported_error.pop(slug, None)
                continue
            existing = self._cameras[slug]
            new_cfg = wanted[slug]
            new_credentials = self._resolve_camera_credentials(new_cfg.source)
            source_or_credentials_changed = (
                existing.source != new_cfg.source or existing.credentials != new_credentials
            )
            if (
                source_or_credentials_changed
                or existing.width != new_cfg.width
                or existing.height != new_cfg.height
                or existing.fps != new_cfg.fps
                or existing.bitrate_kbps != new_cfg.bitrate_kbps
                or existing.snapshot_interval_seconds != new_cfg.snapshot_interval_seconds
            ):
                changed_live_slugs.append(slug)
            if source_or_credentials_changed:
                # `_camera_last_reported_error` surviving a rebuild is
                # correct for a same-kind credential fix (see
                # `_on_source_frame`'s own comment) but
                # wrong across a *kind* change — `source_auth_failed`
                # restated for a ROS topic asserts a cause that cannot
                # exist there, ROS has no credentials at all. It also
                # re-poisons the cloud's own fix: the cloud
                # clears a camera's health entry the instant its published
                # source changes, and a stale kind-mismatched restatement
                # arriving afterwards would put the wrong belief straight
                # back. Same treatment as a full removal — see the `slug
                # not in wanted` branch above.
                if type(existing.source) is not type(new_cfg.source):
                    self._camera_last_reported_error.pop(slug, None)
                self._destroy_camera(slug)

        for slug, cfg in wanted.items():
            try:
                if slug in self._cameras:
                    # Source and credentials are unchanged (else destroyed
                    # above) — only resolution/fps/bitrate/interval can
                    # have moved, and none of those need a new adapter.
                    self._update_camera(slug, cfg)
                else:
                    self._create_camera(slug, cfg)
            except Exception as exc:  # noqa: BLE001 - one bad slug, not the whole apply
                # No field-path classification here: a camera has no
                # `parameters`/`field` to resolve, and camera.py's own
                # config-apply-time type check already rules out the one
                # other candidate (an unsupported image encoding) before
                # this ever reaches a live frame — see camera.py:38. Every
                # exception this loop actually sees today is `unknown`.
                errors.append(
                    ApplyError(
                        slug=slug,
                        kind=APPLY_ERROR_KIND_CAMERA,
                        code=APPLY_ERROR_CODE_UNKNOWN,
                        message=str(exc),
                    )
                )
        return errors, changed_live_slugs

    def _update_camera(self, slug: str, cfg: CameraConfig) -> None:
        entry = self._cameras[slug]
        entry.width = cfg.width
        entry.height = cfg.height
        entry.fps = cfg.fps
        entry.bitrate_kbps = cfg.bitrate_kbps
        entry.snapshot_interval_seconds = cfg.snapshot_interval_seconds
        entry.rate = sampling.MaxHzPolicy(cfg.fps)
        if entry.h264_stream is not None:
            # The stream is judged against the configured size; a new size
            # is a new judgement, from the next keyframe.
            entry.h264_stream.set_size(cfg.width, cfg.height)
            entry.keyframe_decoded_ms = None

    def _create_camera(self, slug: str, cfg: CameraConfig) -> None:
        resolved_credentials = self._resolve_camera_credentials(cfg.source)

        # `on_frame`/`on_error` are called from whichever thread the
        # adapter itself runs on — its own dedicated background thread for
        # RTSP/MJPEG/V4L2 (camera_sources.py's `_ThreadedSourceAdapter`),
        # never the ROS executor thread. `_on_source_frame`/
        # `_on_source_error` touch `self._cameras` and its contents with no
        # lock of their own, on the assumption (true everywhere else in
        # this file) that only the executor thread ever does — the same
        # assumption a stale/orphaned adapter thread calling back in late
        # (see `_destroy_camera`) would otherwise violate outright. Route
        # both through `self._enqueue`, exactly like every other
        # cross-thread entry point into this class (`_submit`/
        # `_submit_async`), rather than calling straight in. Fire-and-
        # forget — nothing here needs the resulting Future — so this never
        # blocks the adapter thread either. `_RosSourceAdapter`'s own
        # callback already runs on the executor thread (a real rclpy
        # subscription callback), so this is one extra queue hop for ROS
        # specifically — accepted for a uniform, easy-to-verify rule
        # ("only the executor thread ever touches `self._cameras`") over an
        # unwritten exception for one of the four sources.
        #
        # `entry` (not just `slug`) is captured by both closures and
        # threaded through to `_on_source_frame`/`_on_source_error`, which
        # verify it is still `self._cameras[slug]`'s *current* entry before
        # touching anything (a real defect, found against the
        # actual demo robot, not merely reasoned about). `_close()` is a
        # no-op by design now (see `_CvCaptureAdapter`'s docstring), so an
        # old adapter's own thread is solely responsible for noticing
        # `_stop_event` and exiting — on an established, healthy stream
        # that had been running for minutes, it can take long enough that a
        # *second* rotation lands, a new adapter takes the slug, and the
        # old one is still delivering real frames. Routing by slug alone
        # (the original shape) could not tell that stale delivery apart
        # from the current adapter's — both would be honoring the exact
        # same `self._cameras.get(slug)` lookup. Comparing against the
        # `entry` this closure was built for closes that: a slug survives a
        # retarget (same object, same identity) so an unrelated update is
        # never mistaken for staleness, but a slug's *entry* never does.
        def on_frame(bgr, timestamp_ms):
            self._enqueue(lambda: self._on_source_frame(slug, entry, bgr, timestamp_ms))

        def on_error(code, message):
            self._enqueue(lambda: self._on_source_error(slug, entry, code, message))

        # The MJPEG adapter's third callback, from its own thread like the
        # two above and marshalled the same way.
        def on_jpeg(data, timestamp_ms, decoded_by_the_adapter):
            self._enqueue(
                lambda: self._on_source_jpeg(
                    slug, entry, data, timestamp_ms, decoded_by_the_adapter
                )
            )

        # See `_build_source_adapter` for why these are built
        # unconditionally regardless of source kind.
        raw = camera.RawFrameHolder()
        encoded = camera.EncodedFrameHolder()

        def conversion_wanted() -> bool:
            # `True` iff a live publisher for this slug exists **and is not
            # paused** — read directly, not via `_enqueue`: the ROS
            # subscription callback that calls this already runs on the
            # executor thread, the same thread `self._cameras` is always
            # touched from, so no marshaling is needed just to read a dict.
            #
            # Paused means nobody is subscribed: between a `camera_start` and
            # the first viewer, while a viewer's client has unsubscribed, and
            # for as long as the cloud keeps the robot in its room after the
            # last one (fleetless/fleetless#1118; off unless the cloud is
            # configured for it, up to half a minute per viewing when it
            # is). The publisher's encoder and its feed loop already idle
            # then; converting every message for a picture nobody pulls was
            # the last cost left. A paused publisher is to this camera what
            # no publisher is: the newest message stays raw, a snapshot that
            # falls due converts the one it sends, and the publisher's
            # `on_resume` (`start_live`) has the newest one converted the
            # moment somebody watches again, before the track goes back to
            # the sender.
            #
            # `_live_publishers` itself is mutated on the *loop* thread
            # (`start_live`/`stop_live`, both `_submit_async`-free asyncio
            # methods), not the executor thread this read happens on, so
            # this is a genuinely racy read across threads with no lock. It
            # is accepted deliberately: the two outcomes of losing the race
            # are a frame converted once despite live having just stopped
            # (wasted work, not wrong data) or a frame left raw and picked
            # up a tick later by `_next_snapshot`'s own lazy conversion
            # instead of eagerly here (a snapshot delayed by well under a
            # frame interval, not lost) — never a crash, never stale data
            # served as current. A lock on this hot path would cost every
            # single incoming frame to close a race whose worst case is
            # that cheap. The same holds for `paused`, a flag the loop thread
            # flips: a message read against the old value is converted once
            # too often, or stays raw until `on_resume` or the next message
            # picks it up.
            #
            # The MJPEG adapter asks the same question from its own thread,
            # once per part, and the same holds there, for the publisher and
            # for `paused` alike: a part decoded for a stream that has just
            # ended or paused, or one left as bytes for the lazy path. A
            # part left as bytes just before a resume reaches `raw` through
            # the executor's queue, as the resume's own conversion does.
            # Queued ahead of it, the resume converts that part. Queued
            # behind it, the part waits in `raw` until the next one, decoded
            # as it arrives, is the newer of the two; the older is then
            # dropped unconverted (`_convert_due_raw_frame`). Either way the
            # picture is one part behind for one camera interval at the
            # most, and an older picture never replaces a newer one.
            publisher = self._live_publishers.get(slug)
            return publisher is not None and not publisher.paused

        def on_raw_frame(timestamp_ms: int) -> None:
            # Runs synchronously on the executor thread (the ROS
            # subscription callback itself) — unlike on_frame/on_error,
            # which exist to marshal the *other* three source kinds'
            # background threads onto the executor, this needs no
            # `_enqueue` hop. Shares the error-clear with `_on_source_frame`
            # (`_clear_source_error`) so a camera that resumes delivering
            # frames while idle (nobody live, nothing due) is not left
            # marked broken forever just because its frames are staying
            # raw rather than being converted.
            self._clear_source_error(slug, entry, timestamp_ms)

        # Passthrough. A camera is one from the start when its source says so
        # (RTSP with `passthrough: true`, a `CompressedVideo` topic); a
        # `CompressedImage` topic gets the stream too and becomes one with
        # its first H.264 message.
        source = cfg.source
        fixed_passthrough = (isinstance(source, RtspSource) and source.passthrough) or (
            isinstance(source, RosSource) and source.type == COMPRESSED_VIDEO_TYPE
        )
        h264_stream = None
        if fixed_passthrough or (
            isinstance(source, RosSource) and source.type == COMPRESSED_IMAGE_TYPE
        ):
            h264_stream = passthrough.PassthroughStream(
                width=cfg.width, height=cfg.height, slug=slug
            )

        def on_healthy(timestamp_ms: int) -> None:
            # From the RTSP passthrough adapter's own thread, once per
            # connection: marshalled like on_frame and on_error.
            self._enqueue(lambda: self._clear_source_error(slug, entry, timestamp_ms))

        def on_video(codec: str, data: bytes, timestamp_ms: int) -> None:
            # From the ROS subscription callback, which is the executor
            # thread already.
            self._on_camera_video(slug, entry, codec, data, timestamp_ms)

        def on_picture() -> None:
            self._on_camera_picture(slug, entry)

        adapter = self._build_source_adapter(
            cfg.source,
            resolved_credentials,
            on_frame,
            on_error,
            raw=raw,
            conversion_wanted=conversion_wanted,
            on_raw_frame=on_raw_frame,
            encoded=encoded,
            on_jpeg=on_jpeg,
            h264_stream=h264_stream,
            on_healthy=on_healthy,
            on_video=on_video if h264_stream is not None else None,
            on_picture=on_picture if h264_stream is not None else None,
        )
        entry = _CameraEntry(
            source=cfg.source,
            credentials=resolved_credentials,
            width=cfg.width,
            height=cfg.height,
            fps=cfg.fps,
            bitrate_kbps=cfg.bitrate_kbps,
            snapshot_interval_seconds=cfg.snapshot_interval_seconds,
            rate=sampling.MaxHzPolicy(cfg.fps),
            latest=camera.LatestFrameHolder(),
            raw=raw,
            encoded=encoded,
            adapter=adapter,
            h264_stream=h264_stream,
            passes_through=fixed_passthrough,
        )
        adapter.start()
        self._cameras[slug] = entry

    def _destroy_camera(self, slug: str) -> Optional[threading.Thread]:
        """Returns the throwaway thread `adapter.stop()` was dispatched to,
        or `None` if there was no entry for `slug`. Almost every caller
        (`_apply_cameras`, mid-session) discards it deliberately — see
        below for why — but `_destroy_all_cameras` (final shutdown only)
        needs it back, to wait for it. Do not merge the two call shapes."""
        entry = self._cameras.pop(slug, None)
        if entry is None:
            return None
        # `adapter.stop()` (camera_sources.py) blocks the calling thread for
        # up to its own internal join timeout, and — its own documented
        # limitation — if the underlying blocking connect call genuinely
        # cannot be interrupted, the real wait can run far longer than that
        # in a thread `stop()` gives up on. This runs on the executor
        # thread here (`_destroy_camera` is only ever called from
        # `_apply_cameras`, itself only ever dispatched via `_submit_async`)
        # — the ONE thread that also serves every other camera, every
        # datapoint, every action/service/publisher, and the safety-
        # critical failsafe timer. Blocking it on one camera's
        # teardown was a real bug: a developer rotating a
        # camera credential to a wrong password could delay the failsafe
        # and everything else sharing this thread for the length of that
        # block, and if the connect call never returns at all, indefinitely
        # — for a whole robot, over one camera's password. `stop()` runs on
        # its own throwaway thread instead, so this method returns
        # immediately regardless of how long the adapter takes to actually
        # stop. A stale adapter's `on_frame`/`on_error` calling back in
        # later is already safe (see `_create_camera`'s docstring): they
        # marshal through `_enqueue` and `_on_source_frame`/
        # `_on_source_error` look the slug's *current* entry up fresh, so
        # an orphaned adapter's late callback is inert, not corrupting.
        #
        # That "discard and move on" is right for a live config apply, and
        # wrong for `RosRuntime.stop()`: the very same fire-and-forget
        # thread means `stop()` can now reach `rclpy.shutdown()` while a
        # camera's adapter thread is still genuinely inside a blocking
        # native call — an interpreter
        # tearing down a daemon thread that is mid-execution inside a C
        # extension is its own, independent way to crash the process, and
        # it reproduced locally (SIGSEGV) doing exactly that: stop a
        # runtime with an actively-streaming RTSP camera still attached.
        # `_destroy_all_cameras` below joins this thread before `stop()`
        # is allowed to proceed — a one-time, final teardown is an
        # acceptable place to wait; a mid-session credential rotation is
        # not, which is the whole reason this method does not wait itself.
        stop_thread = threading.Thread(
            target=entry.adapter.stop, name="camera-stop-{}".format(slug), daemon=True
        )
        stop_thread.start()
        return stop_thread
