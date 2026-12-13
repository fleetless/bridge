# SPDX-License-Identifier: Apache-2.0
"""Live video sessions: starting and stopping one per camera, the
publisher it feeds, and the low-bandwidth levers that shape it."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Dict, Optional, Tuple

from fleetless_bridge import live, live_encoder, live_passthrough, sampling
from fleetless_bridge.protocol import CAMERA_STATE_CAUSE_COMMAND, CAMERA_STATE_CAUSE_LIVE_LOST
from fleetless_bridge.runtime_cameras import CameraStateUpdate, _CameraEntry
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


async def _finish_stop(publisher) -> None:
    """`publisher.stop()`, run to its end even when the caller is cancelled
    meanwhile; the cancellation is raised once the stop is done.

    `start_live` and `stop_live` run as fire-and-forget tasks, and the loop
    cancels them when the bridge stops. A stop cut short there skips the
    teardown order `LivePublisher._teardown` keeps (track, connection,
    end of candidates, encoder, signalling) and leaves the room joined
    (fleetless/fleetless#1247). An error of the stop itself goes to the
    caller as before."""
    stop = asyncio.ensure_future(publisher.stop())
    cancelled = False
    while True:
        try:
            await asyncio.shield(stop)
            break
        except asyncio.CancelledError:
            if stop.cancelled():
                raise
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError()


def _default_live_publisher_factory(*, passthrough: Any = None, **kwargs: Any) -> Any:
    """The publisher of a camera: the one that forwards for a passthrough
    camera, which is handed its stream, and `live.LivePublisher` for every
    other."""
    if passthrough is not None:
        return live_passthrough.PassthroughPublisher(passthrough=passthrough, **kwargs)
    return live.LivePublisher(**kwargs)


class RuntimeLive(RuntimePart):
    """The runtime's live video sessions."""

    _cameras = Forwarded("_runtime._camera_part")
    _lb_active = Forwarded("_runtime")
    _lb_bitrate_kbps = Forwarded("_runtime")
    _lb_camera = Forwarded("_runtime")
    _live_encoder = Forwarded("_runtime")
    _newest_frame_ms = Forwarded("_runtime._camera_part")
    camera_states = Forwarded("_runtime")
    convert_newest_raw_frame = Forwarded("_runtime._snapshot_part")

    def __init__(self, runtime, live_publisher_factory) -> None:
        super().__init__(runtime)
        # Per camera, the setting and the size `start_live` last logged a
        # refusal of an odd size for: one warning for a pair, not one per
        # attempt. Read and written on the loop thread only.
        self._odd_size_warned: Dict[str, Tuple[str, int, int]] = {}
        # slug -> the LivePublisher currently publishing it live — only
        # ever touched on the event loop thread (start_live/stop_live are
        # plain asyncio methods, never routed through _submit_async: joining
        # LiveKit is not a ROS/rclpy concern, so there is no executor-thread
        # rule to follow here the way there is for everything else in this
        # class). Injectable for the same reason `connect` is in client.py —
        # the default builds a real live.LivePublisher; tests substitute one
        # that never touches a real LiveKit server.
        self._live_publishers: Dict[str, object] = {}
        self._live_publisher_factory = live_publisher_factory or _default_live_publisher_factory
        # One asyncio.Lock per slug — see _live_lock's docstring
        # for the start_live/stop_live race it closes.
        self._live_locks: Dict[str, asyncio.Lock] = {}
        # The `start_live` calls not finished yet, by slug: waiting for the
        # slug's lock or joining. `stop_all_live` waits for them as well as
        # for the committed publishers (fleetless/fleetless#1247).
        self._live_starting: Dict[str, int] = {}
        # The joins (`publisher.start()`) in flight, each with whether the
        # session that asked for it has ended and cancelled it. A join can
        # wait a minute for a TURN relay that stopped answering, and the end
        # of a session does not wait for it (fleetless/fleetless#1485).
        self._live_joins: Dict["asyncio.Future[None]", bool] = {}
        # Counts the cloud sessions that ended (`stop_all_live`). A start
        # whose session ended while it joined does not commit: it stops its
        # publisher instead, and answers nobody.
        self._live_session = 0

    async def _join(self, slug: str, publisher, url: str, room: str, token: str) -> bool:
        """`publisher.start()`, in a task of its own that `stop_all_live` can
        cancel. `False` when it did: the session ended, and the half-joined
        publisher is stopped. When the bridge's loop cancels the start
        instead, the publisher is stopped the same way, in its own order,
        and the cancellation goes on. A failure of the start is raised."""
        join = asyncio.ensure_future(publisher.start(url, room, token))
        self._live_joins[join] = False
        try:
            await join
        except asyncio.CancelledError:
            ended = self._live_joins.pop(join, False)
            await _finish_stop(publisher)
            if not ended:
                raise
            log.info("Live start for camera slug %r ended with its session", slug)
            return False
        finally:
            self._live_joins.pop(join, None)
        return True

    async def _apply_camera_lever(self) -> None:
        """`stop` ends every running stream and says why; `reduce` re-targets
        each one, and leaving the mode puts each camera's configured bitrate
        back. New streams are refused in `start_live` either way, so there is
        nothing here for a camera that is not live."""
        if self._lb_active and self._lb_camera == "stop":
            for slug in list(self._live_publishers):
                await self.stop_live(
                    slug,
                    cause=CAMERA_STATE_CAUSE_LIVE_LOST,
                    error=(
                        "low_bandwidth",
                        "Live video stopped: the bridge entered low-bandwidth mode.",
                    ),
                )
            return
        for slug, publisher in list(self._live_publishers.items()):
            if self._lb_active and getattr(publisher, "passthrough", None) is not None:
                # `reduce` re-targets an encoder. A passthrough stream has
                # none: the bridge forwards what the source sends and cannot
                # make it smaller, so the stream ends as under `stop`.
                await self.stop_live(
                    slug,
                    cause=CAMERA_STATE_CAUSE_LIVE_LOST,
                    error=(
                        "low_bandwidth",
                        "Live video stopped: the bridge entered low-bandwidth "
                        "mode, and a passthrough stream has no bitrate to reduce.",
                    ),
                )
                continue
            if self._lb_active:
                kbps = self._lb_bitrate_kbps
            else:
                entry = self._cameras.get(slug)
                if entry is None:
                    continue  # the camera left the config while the stream ran
                kbps = entry.bitrate_kbps
            try:
                publisher.set_bitrate_kbps(kbps)
            except Exception:  # noqa: BLE001 - a lever that failed must not end the session
                log.exception("Could not re-target the live bitrate for slug %r", slug)

    def _odd_size_refusal(self, slug: str, entry: _CameraEntry) -> Optional[str]:
        """Why `slug` may not start live with this `live.encoder`, or `None`.

        With any setting but `software` the bridge offers H.264 only, and
        H.264 as it sends it (4:2:0) takes no odd width or height. The cloud
        refuses such a document; this is the answer where the setting came
        from the ROS parameter, which the cloud never sees, or the document
        from a cloud that does not know the rule. The sentence is the
        cloud's, said of the whole size: one camera state carries one
        message.

        A camera that passes its H.264 through is left alone: nothing
        encodes it, so `live.encoder` does not reach it. Its size has to
        equal its stream's, and a stream that does not is the passthrough's
        own refusal.

        Logged once per camera for a setting and a size, not at every
        attempt: a viewer that keeps asking does not fill the log. A start
        this lets through forgets the camera, so the same pair is said again
        the next time it is refused. Loop thread only, under the slug's
        lock."""
        setting = self._live_encoder
        width, height = entry.width, entry.height
        if setting == "software" or entry.passes_through or (width % 2 == 0 and height % 2 == 0):
            self._odd_size_warned.pop(slug, None)
            return None
        message = (
            "With live.encoder: {} the bridge sends H.264, which takes no odd size: set an "
            "even width and height instead of {}x{}, or live.encoder: software."
        ).format(setting, width, height)
        if self._odd_size_warned.get(slug) != (setting, width, height):
            self._odd_size_warned[slug] = (setting, width, height)
            log.warning("Camera %r: %s", slug, message)
        return message

    def _live_lock(self, slug: str) -> asyncio.Lock:
        """One lock per slug, created on first use and kept for the life of
        the process (bounded by the number of configured cameras, same
        reasoning `JobManager._jobs` uses for keeping its own records
        around). `start_live` and `stop_live` for the *same* slug hold it
        for their whole body: `stop_live` used to pop the slug
        from `_live_publishers` before awaiting the disconnect, so a
        `camera_start` arriving in that window saw the slug as free and
        built a second publisher — under the same cloud-minted identity —
        while the first was still disconnecting. Serialized per slug, a
        `start_live` arriving mid-stop now waits for the stop to fully
        finish instead of racing it; different slugs never block each
        other, since each gets its own lock."""
        lock = self._live_locks.get(slug)
        if lock is None:
            lock = asyncio.Lock()
            self._live_locks[slug] = lock
        return lock

    def start_live(
        self, slug: str, url: str, room: str, token: str, request_id: str
    ) -> Awaitable[None]:
        """Starts live for `slug` on `cloudCameraStart`. Not
        routed through `_submit_async`/the executor thread — joining
        LiveKit is not a ROS/rclpy concern, only reading `entry.latest`
        (already thread-safe on its own, camera.py) is. The one piece of
        work it does queue there, and does not wait for, is the conversion
        of the camera's newest raw message
        (`convert_newest_raw_frame`). Idempotent for an
        already-live slug (a redelivered `camera_start` must not open a
        second connection), and a defensive `live_unavailable` for a slug
        this process has no camera configured for — the cloud enforces that
        a slug is a granted camera before ever minting a token;
        this is the fallback for a race it lost, the same shape busy-per-
        slug is for actions.

        Catches *any* exception from `publisher.start()`, not only
        `live.LiveStartError`: `live.py`'s own `start()` now
        wraps everything it can into `LiveStartError`, but a publisher that
        fails and is not cleaned up here too is a publisher `stop_live`/
        `stop_all_live` can never reach — the one shape of bug this whole
        fix exists to close. `publisher.stop()` is called unconditionally
        on any failure; it is always safe (idempotent even if `start()`
        already cleaned up internally) and is the only way to guarantee a
        half-connected publisher is never simply forgotten.

        `request_id` names this attempt; every `camera_state` frame
        this call emits echoes it (`cause=CAMERA_STATE_CAUSE_COMMAND`) so a
        late answer to an earlier, already-superseded attempt cannot be
        mistaken for one to this one.

        **The session is read when this is called, not when it first runs.**
        The client calls it as it reads the `camera_start` and spawns what it
        returns; the read that ends the session can come before the spawned
        start's first step, and `stop_all_live` with it. Read then, the start
        would take the next session for its own and commit with no session
        to stop it (fleetless/fleetless#1485)."""
        # Read before the lock: the publisher logs how long this start took,
        # and a stop still running for the same slug is part of that time.
        received_s = time.monotonic()
        # The session that asked. The start commits only if it is still the
        # current one (fleetless/fleetless#1247).
        session = self._live_session
        return self._counted_start(slug, url, room, token, request_id, received_s, session)

    async def _counted_start(
        self,
        slug: str,
        url: str,
        room: str,
        token: str,
        request_id: str,
        received_s: float,
        session: int,
    ) -> None:
        """`start_live`'s start, counted as one in flight: `stop_all_live`
        waits for it."""
        self._live_starting[slug] = self._live_starting.get(slug, 0) + 1
        try:
            await self._start_live(slug, url, room, token, request_id, received_s, session)
        finally:
            left = self._live_starting.pop(slug, 1) - 1
            if left > 0:
                self._live_starting[slug] = left

    async def _start_live(  # noqa: C901
        self,
        slug: str,
        url: str,
        room: str,
        token: str,
        request_id: str,
        received_s: float,
        session: int,
    ) -> None:
        """`start_live`'s body, counted in flight around it."""
        async with self._live_lock(slug):
            if session != self._live_session:
                # The session ended while this start waited for the lock:
                # nothing was started, and nobody is left to answer.
                return
            if slug in self._live_publishers:
                return
            entry = self._cameras.get(slug)
            if entry is None:
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        ("live_unavailable", "no camera configured for slug {!r}".format(slug)),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=sampling.capture_timestamp_ms(),
                        request_id=request_id,
                    )
                )
                return

            # A camera of odd size under an encoder that sends H.264 only
            # gets no picture: every chain fails for the size, and so does
            # the software H.264 it falls back to. Refused before the
            # low-bandwidth refusal, for the reason that one gives after the
            # slug's own lookup: this is the camera's own truth, and it does
            # not pass when the link recovers. Before any encoder, pipeline
            # or publisher exists, so nothing is remembered against a chain:
            # the chip is not at fault. Snapshots are not touched.
            refusal = self._odd_size_refusal(slug, entry)
            if refusal is not None:
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        ("live_unavailable", refusal),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=sampling.capture_timestamp_ms(),
                        request_id=request_id,
                    )
                )
                return

            if self._lb_active:
                # Refused for as long as the mode holds, under `reduce` as
                # much as under `stop`: a new stream is new uplink, and the
                # mode exists because there is none to spare. After the
                # slug's own lookup, so a slug nobody configured still hears
                # the truth about itself rather than being sent chasing the
                # link.
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        (
                            "low_bandwidth",
                            "The bridge is in low-bandwidth mode; live video "
                            "waits until the link recovers.",
                        ),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=sampling.capture_timestamp_ms(),
                        request_id=request_id,
                    )
                )
                return

            # a non-ROS source can be known-broken (auth failed,
            # unreachable) before anyone ever asked for live — it runs
            # continuously in the background to keep snapshots warm,
            # same as a ROS subscription. If it has never delivered a
            # frame at all, answer *this* join attempt with the
            # classified error right away instead of opening a LiveKit
            # publisher for a stream with nothing to publish
            # (protocol.py's own bridge_camera_state_message docstring:
            # the cloud must not leave a viewer watching a black
            # rectangle believing it is live). This is a real answer to
            # a real camera_start (`cause: 'command'`), not the
            # unsolicited background reporting `_on_source_error`/
            # `_on_source_frame` do (`cause: 'source'`) — it only
            # ever fires in response to this joiner's own request.
            if entry.passes_through and entry.last_source_error is not None:
                # A passthrough camera whose stream is refused, or whose
                # source is gone, has nothing to forward: unlike a picture
                # camera it holds no last frame to show meanwhile.
                code, message, observed_at_ms = entry.last_source_error
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        (code, message),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=observed_at_ms,
                        request_id=request_id,
                    )
                )
                return

            if self._newest_frame_ms(entry) is None and entry.last_source_error is not None:
                code, message, observed_at_ms = entry.last_source_error
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        (code, message),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=observed_at_ms,
                        request_id=request_id,
                    )
                )
                return

            # The first frame is the newest message the camera already
            # holds, not the next one it sends. Queued before the join and
            # not waited for: the join takes hundreds of milliseconds and
            # this a few, so the frame is in `entry.latest` when the
            # publisher's feed loop first looks. After the join it would
            # come too late for that first look, and cost a frame interval.
            self.convert_newest_raw_frame(slug)

            # `live.encoder` is for a publisher that encodes pictures, and
            # only for that one. The keyword is a dict of its own so that a
            # camera with any other kind of publisher is given none at all,
            # not even `None`: such a publisher brings its encoder with it.
            # A passthrough camera's is that other kind: nothing of its
            # stream is encoded, and no encoder is built for it.
            #
            # `None` for `software`: aiortc builds its own encoder and the
            # answer picks the codec, as before the setting existed. Anything
            # else is an encoder of this session's own, which the publisher
            # closes. Nothing is built or probed here; that happens with the
            # first frame, in aiortc's encoder thread.
            encoder_kwargs = (
                {}
                if entry.passes_through
                else {"encoder": live_encoder.build_encoder(self._live_encoder, fps=entry.fps)}
            )
            # A passthrough camera hands its publisher the stream to forward;
            # every other camera gets exactly the publisher it always got.
            passthrough_kwargs = {"passthrough": entry.h264_stream} if entry.passes_through else {}
            # While its publisher is paused a camera keeps its messages raw
            # (`conversion_wanted` in `_create_camera`). The one it holds when
            # a viewer comes back is converted at once, as at a start, rather
            # than left until the camera's next message. Not for a passthrough
            # camera: it holds no raw message, nothing of it is converted for
            # live, and its stream resumes at the source's next keyframe by
            # itself. Its publisher is handed no `on_resume` to wait for.
            resume_kwargs = (
                {}
                if entry.passes_through
                else {"on_resume": lambda slug=slug: self.convert_newest_raw_frame(slug)}
            )
            publisher = self._live_publisher_factory(
                holder=entry.latest,
                width=entry.width,
                height=entry.height,
                fps=entry.fps,
                bitrate_kbps=entry.bitrate_kbps,
                on_lost=lambda reason, slug=slug: self._on_live_lost(slug, reason),
                slug=slug,
                received_s=received_s,
                **resume_kwargs,
                **encoder_kwargs,
                **passthrough_kwargs,
            )
            try:
                if not await self._join(slug, publisher, url, room, token):
                    return
            except Exception as exc:  # noqa: BLE001 - see docstring: any failure, not only LiveStartError
                # Same class as the module-wide rule in
                # camera_sources.py: `token` is a LiveKit access token —
                # a credential — and `camera_states` becomes
                # `bridgeCameraState`, sent to the
                # cloud over the wire, not merely logged. A `LiveStartError`
                # is safe to surface as-is: live.py now builds its message
                # from type names only (same commit), never a raw SDK
                # exception, so str(exc) here is exactly what that file
                # already decided was safe to say, and dropping it would
                # only throw away detail a developer legitimately needs
                # ("no route to host" vs. a bare type name). But this
                # branch catches "any failure, not only LiveStartError" —
                # see the docstring above — and nothing guarantees an
                # *unexpected* exception from somewhere else in this call
                # chain is similarly pre-redacted, so anything else still
                # gets the type-name-only treatment.
                message = str(exc) if isinstance(exc, live.LiveStartError) else type(exc).__name__
                log.error("Could not start live for camera slug %r: %s", slug, message)
                try:
                    await _finish_stop(publisher)
                except Exception as cleanup_exc:  # noqa: BLE001 - already failed; nothing to report to
                    log.error(
                        "Error cleaning up a live publisher that failed to start for slug %r: %s",
                        slug,
                        type(cleanup_exc).__name__,
                    )
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        ("live_unavailable", message),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=sampling.capture_timestamp_ms(),
                        request_id=request_id,
                    )
                )
                return
            if session != self._live_session:
                # The session that asked ended while this join was in flight.
                # `stop_all_live` found nothing committed for it, so this
                # stream would publish into the room with no session to stop
                # it, and the next session's `camera_start` would find it
                # "already live" and answer nothing.
                await _finish_stop(publisher)
                log.info("Live start for camera slug %r ended with its session", slug)
                return
            if self._lb_active:
                # The mode entered while this join was in flight. The check
                # before the join passed, and the lever that ran meanwhile
                # iterated the committed publishers and found none — so this
                # one stream would commit at full rate with nothing left to
                # catch it, on the very link the mode has just called narrow.
                # A join takes seconds on such a link, which is exactly when
                # this window is widest.
                # A passthrough stream has no bitrate to reduce, so `reduce`
                # ends it as `stop` does.
                if self._lb_camera == "stop" or passthrough_kwargs:
                    await _finish_stop(publisher)
                    self.camera_states.put(
                        CameraStateUpdate(
                            slug,
                            False,
                            (
                                "low_bandwidth",
                                "The bridge is in low-bandwidth mode; live video "
                                "waits until the link recovers.",
                            ),
                            cause=CAMERA_STATE_CAUSE_COMMAND,
                            observed_at_ms=sampling.capture_timestamp_ms(),
                            request_id=request_id,
                        )
                    )
                    return
                try:
                    publisher.set_bitrate_kbps(self._lb_bitrate_kbps)
                except Exception:  # noqa: BLE001 - a lever that failed must not end the session
                    log.exception(
                        "Could not re-target a live stream that joined during "
                        "low-bandwidth mode, slug %r",
                        slug,
                    )
            if bool(passthrough_kwargs) != entry.passes_through:
                # A `CompressedImage` topic changed what it carries while
                # this join was in flight. The publisher was built for the
                # other kind, and the change found no running stream to end.
                await _finish_stop(publisher)
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        (
                            "live_unavailable",
                            "the topic changed between pictures and H.264 while "
                            "the stream started; start it again",
                        ),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=sampling.capture_timestamp_ms(),
                        request_id=request_id,
                    )
                )
                return
            if passthrough_kwargs and entry.last_source_error is not None:
                # The stream was refused while this join was in flight. The
                # refusal looked for a running stream to end and found none
                # yet, so this one would commit with nothing to forward.
                code, message, observed_at_ms = entry.last_source_error
                await _finish_stop(publisher)
                self.camera_states.put(
                    CameraStateUpdate(
                        slug,
                        False,
                        (code, message),
                        cause=CAMERA_STATE_CAUSE_COMMAND,
                        observed_at_ms=observed_at_ms,
                        request_id=request_id,
                    )
                )
                return
            self._live_publishers[slug] = publisher
            self.camera_states.put(
                CameraStateUpdate(
                    slug,
                    True,
                    None,
                    cause=CAMERA_STATE_CAUSE_COMMAND,
                    observed_at_ms=sampling.capture_timestamp_ms(),
                    request_id=request_id,
                )
            )

    def _on_live_lost(self, slug: str, reason: str) -> None:
        """Called by a `live.LivePublisher` (its `on_lost`) when it stops
        publishing on its own — a room disconnect neither `stop_live` nor
        `stop_all_live` asked for (nothing here observed this
        before, so the cloud's belief that a camera was still `publishing:
        true` could outlive the connection indefinitely). Runs
        synchronously, with no `await` in its body, so it cannot interleave
        with `start_live`/`stop_live`'s own dict access mid-operation —
        asyncio never preempts a coroutine (or a plain callback) between
        await points."""
        if self._live_publishers.pop(slug, None) is None:
            return  # already gone — e.g. stop_live's own pop won this race
        self.camera_states.put(
            CameraStateUpdate(
                slug,
                False,
                ("live_unavailable", reason),
                cause=CAMERA_STATE_CAUSE_LIVE_LOST,
                observed_at_ms=sampling.capture_timestamp_ms(),
                request_id=None,  # unsolicited — answers no camera_stop
            )
        )

    async def stop_live(
        self,
        slug: str,
        *,
        cause: str = CAMERA_STATE_CAUSE_COMMAND,
        request_id: Optional[str] = None,
        error: Optional[Tuple[str, str]] = None,
    ) -> None:
        """Stops live for `slug` on `cloudCameraStop`, or as
        the tail end of a config apply that invalidated a live stream —
        `cause` tells the two apart on the wire:
        the default answers an explicit `camera_stop` command, and
        `apply_cameras` below passes `CAMERA_STATE_CAUSE_CONFIG_CHANGE`
        instead, so the cloud never has to guess which one just happened
        from an identical `{publishing: false, error: None}` frame.

        `request_id` is the `camera_stop`'s id when `cause` is the
        default `CAMERA_STATE_CAUSE_COMMAND` — the caller (client.py) always
        passes it for a real command. `apply_cameras` never passes one: a
        config-change stop answers no request by definition, so `None` (the
        default) is the only correct value there.

        `error` is `None` for every caller today — a `camera_stop` answer
        and a config-change stop both have nothing to report, `{publishing:
        false, error: None}` being the whole point of `cause` existing at
        all (see above). It stays in the signature for the caller that
        stops a stream for a reason of its own: `cause` is the wire's
        closed enum, so a *reason* has nowhere to go but the free
        `error.code` channel.

        A slug not currently live is a silent no-op — the cloud already
        knows what is live and would not ask otherwise, the same reasoning
        `cancel_job` uses for a slug with nothing running. Holds the slug's
        publisher until `stop()` has fully finished before removing it from
        `_live_publishers` (see `_live_lock`'s docstring for the race this
        closes) — `stop()` itself is what actually disconnects; only once
        that is done is the slug genuinely free for a new `start_live`."""
        async with self._live_lock(slug):
            publisher = self._live_publishers.get(slug)
            if publisher is None:
                return
            try:
                await _finish_stop(publisher)
            except asyncio.CancelledError:
                # Stopped all the same (`_finish_stop`): the slug is free.
                self._live_publishers.pop(slug, None)
                raise
            self._live_publishers.pop(slug, None)
            self.camera_states.put(
                CameraStateUpdate(
                    slug,
                    False,
                    error,
                    cause=cause,
                    observed_at_ms=sampling.capture_timestamp_ms(),
                    request_id=request_id,
                )
            )

    async def stop_all_live(self) -> None:
        """Tears down every active live session — client.py calls this from
        `_converse`'s `finally`, alongside `set_connected(False)`, so a
        dropped connection never leaves the robot publishing into a room
        nobody can tell it to stop. No `camera_states` report: there is no
        socket left to carry it, and the next session starts with nothing
        live regardless, reported fresh only if the cloud asks again.
        Goes through the same per-slug lock `start_live`/`stop_live` do, so
        a session ending mid-`start_live` for some slug cannot race this:
        the session counts as ended first, so a start still joining stops
        its own publisher instead of committing it, and this waits for that
        start's lock too, not only for the committed slugs
        (fleetless/fleetless#1247).

        **Bounded once per session end, not once per camera**
        (fleetless/fleetless#1485). A join still in flight is cancelled
        rather than waited for: against a TURN relay that stopped answering
        an aioice before 0.10 gathers for a minute. Its start then stops the
        half-joined publisher and lets the slug's lock go. And the cameras
        are stopped together, each under its own lock, so k cameras on a
        silent relay hold the session end for one bounded close, not k. An
        error stopping one camera is logged for that camera and does not
        keep the others running."""
        self._live_session += 1
        for join in list(self._live_joins):
            self._live_joins[join] = True
            join.cancel()
        slugs = list(dict.fromkeys(list(self._live_publishers) + list(self._live_starting)))
        outcomes = await asyncio.gather(
            *(self._stop_with_the_session(slug) for slug in slugs), return_exceptions=True
        )
        for slug, outcome in zip(slugs, outcomes, strict=True):
            if isinstance(outcome, Exception):
                log.error(
                    "Error stopping live for camera slug %r at the end of its session: %s",
                    slug,
                    type(outcome).__name__,
                )

    async def _stop_with_the_session(self, slug: str) -> None:
        """`stop_all_live` for one slug, under the slug's lock."""
        async with self._live_lock(slug):
            publisher = self._live_publishers.pop(slug, None)
            if publisher is None:
                return  # never committed, or stopped or lost meanwhile
            await _finish_stop(publisher)
