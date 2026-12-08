# SPDX-License-Identifier: Apache-2.0
"""rclpy alongside the asyncio client.

One `Node`, spun by a `SingleThreadedExecutor` on a dedicated background
thread. Every rule below exists because of one fact about rclpy: entity
creation/destruction (`create_subscription`/`destroy_subscription`) mutates
plain lists the executor iterates while building its wait set, so touching
them from another thread is a real race, not merely bad style. That was
established against Humble's rclpy 3; whether the newer rclpy on Jazzy and
Lyrical still has it has NOT been measured, and the rule is kept on all
three rather than made conditional — it costs nothing where the race does
not exist, and a per-distribution threading rule would need its own
measurement for every distribution added. The
fix is one rule, applied uniformly: **all node interaction happens on the
executor thread.** A `GuardCondition` wakes the executor the instant work is
queued (no polling delay); the asyncio side submits a callable and blocks —
via `run_in_executor`, so the event loop itself is never blocked — on a
`concurrent.futures.Future` for the result. Graph reads (`get_topic_names_
and_types`) are technically fine off-thread, but go through the same queue
anyway: one rule is easier to keep correct than two.

Samples flow the other way. A subscription callback (already running on the
executor thread) reads the capture timestamp, converts and rate-limits the
sample, then hands it to the asyncio side via `loop.call_soon_threadsafe`
into a `SampleQueue` — bounded, dropping the oldest entry on overflow, a
safety net against a pump that has fallen behind while still connected.

Buffering across a disconnect is a second, deliberately
separate path: `set_connected(False)` (called by client.py when a session
ends) tells the callback to stop feeding `SampleQueue` — which is *live*
telemetry, by definition only meaningful while someone is actually connected
to receive it — and instead route each datapoint to `BacklogStore` if its
config says `buffer.enabled`, or drop it (an honest gap) if not. Both
`SampleQueue` and `BacklogStore` are still written from the executor thread
only, but now also *read* from the asyncio side outside of `_submit` (the
outgoing pump polls both to decide what to send next), so `BacklogStore`
takes the same `Lock` `JobManager` does — `SampleQueue` does not need one
because `asyncio.Queue` is already safe for exactly this producer/consumer
shape.

Actions follow the same executor-thread rule for
*starting* work — sending a goal, issuing a cancel — but their lifecycle
does not end when `_submit` returns. `ActionClient.send_goal_async` and a
goal handle's `get_result_async` return rclpy `Future`s whose callbacks the
executor itself invokes, later, as goal-response/feedback/result frames
arrive from the action server — so the "block on `_submit`" pattern only
covers kicking a goal off; everything after runs as ordinary executor-thread
callbacks, exactly like a subscription's. Those callbacks feed `self.jobs`
(jobs.py) via the same `loop.call_soon_threadsafe` handoff `SampleQueue`
uses, except `JobUpdateQueue` never drops — a job result has no successor
the way a sensor sample does.

The failsafe is the one piece of this bridge that must keep working with
no cloud, no asyncio loop and no client connected at all: it is the
platform's safety primitive, independent of everything else here by design.
It does not live in this file any more. It runs in a process of its own
(`failsafe.py`, `failsafe_process.py`; fleetless/fleetless#1124), because a
thread here needs this interpreter's GIL to publish, and under a busy
executor that made it up to hundreds of milliseconds late. That process owns
the only writer of every publisher: `RuntimePublishers._publish` builds the
client's message in this process, as before, and hands it over serialized,
so the failsafe always lands after every command that came before it. A
publish is refused while the watchdog is not `ok` (fail closed).

What stays in this process is the shared watchdog tick for goals, service
calls and terminal results (`RuntimeGoalWatch._check_watchdogs`), and it
exists only while one of them is due (`RuntimeGoalWatch._watchdog_needed`).
"""

from __future__ import annotations  # noqa: I001

import asyncio
import concurrent.futures
import logging
import pathlib
import threading
import time
from collections import deque
from typing import (
    Any,
    Callable,
    Deque,
    Dict,
    Mapping,
    Optional,
    Tuple,
)

import rclpy
from rcl_interfaces.msg import ParameterDescriptor, SetParametersResult
from rclpy.executors import SingleThreadedExecutor
from rosidl_runtime_py.utilities import get_message as get_message
from std_msgs.msg import String as StringMsg

from fleetless_bridge import (
    camera,
    live,
    live_encoder,
)
from fleetless_bridge.failsafe import FailsafeWatchdog
from fleetless_bridge.failsafe_process import PARTING_FAILSAFE_ACK_TIMEOUT_S  # noqa: F401 - re-exported
from fleetless_bridge.jobs import JobManager
from fleetless_bridge.goal_state import (
    load_mapping,
    load_terminal_observations,
    mapping_path,
)
from fleetless_bridge.link_mode import LowBandwidthSettings
from fleetless_bridge.live_settings import (
    ENCODERS,
    MAX_PACKET_BYTES_MAX,
    MAX_PACKET_BYTES_MIN,
    LiveSettings,
    check_encoder,
    check_max_packet_bytes,
)
from fleetless_bridge.protocol import (
    LIVE_DEFAULTS,
    LOW_BANDWIDTH_DEFAULTS,
)
from fleetless_bridge.runtime_assets import (
    _CONTRACTS_CONSTANTS as _CONTRACTS_CONSTANTS,
    AssetProgress,
    AssetsAvailable,
    UploadResult as UploadResult,
)
from fleetless_bridge.runtime_cameras import (
    COMPRESSED_VIDEO_FIELDS as COMPRESSED_VIDEO_FIELDS,
    COMPRESSED_VIDEO_TYPE as COMPRESSED_VIDEO_TYPE,
    CameraStateUpdate as CameraStateUpdate,
    _CameraEntry as _CameraEntry,
    _RosSourceAdapter as _RosSourceAdapter,
    _missing_fields as _missing_fields,
)
from fleetless_bridge.runtime_goals import (
    GoalTracker as GoalTracker,
    _ACTIVE_GOAL_STATUSES as _ACTIVE_GOAL_STATUSES,
    _RECENTLY_OWN_LIMIT as _RECENTLY_OWN_LIMIT,
    _ReconciledGoal as _ReconciledGoal,
    _TERMINAL_GOAL_STATUSES as _TERMINAL_GOAL_STATUSES,
    _cancel_return_code as _cancel_return_code,
)
from fleetless_bridge.runtime_part import Forwarded
from fleetless_bridge.runtime_queues import (
    BacklogStore,
    CameraStateQueue,
    DEFAULT_SAMPLE_QUEUE_SIZE,
    SampleQueue,
)
from fleetless_bridge.runtime_work import (
    _WorkJob,
    WORK_TIMEOUT_S as WORK_TIMEOUT_S,
)
from fleetless_bridge.runtime_subscriptions import (
    RuntimeSubscriptions,
    _backlog_depth as _backlog_depth,
)
from fleetless_bridge.runtime_introspection import (
    RuntimeIntrospection,
    DEFAULT_URDF_TOPIC as DEFAULT_URDF_TOPIC,
    URDF_AVAILABILITY_CHECK_INTERVAL_S as URDF_AVAILABILITY_CHECK_INTERVAL_S,
    _URDF_SUBSCRIPTION_QOS as _URDF_SUBSCRIPTION_QOS,
)
from fleetless_bridge.runtime_actions import (
    RuntimeActions,
)
from fleetless_bridge.runtime_jobs import (
    RuntimeJobs,
    GOAL_STATE_ERROR_LOG_INTERVAL_S as GOAL_STATE_ERROR_LOG_INTERVAL_S,
    _JOB_TERMINAL_STATES as _JOB_TERMINAL_STATES,
    GOAL_ACCEPT_TIMEOUT_S as GOAL_ACCEPT_TIMEOUT_S,
    CANCEL_RESULT_TIMEOUT_S as CANCEL_RESULT_TIMEOUT_S,
    EXTERNAL_JOB_NAMESPACE as EXTERNAL_JOB_NAMESPACE,
    external_job_id as external_job_id,
)
from fleetless_bridge.runtime_goal_events import (
    RuntimeGoalEvents,
    _action_failed_message as _action_failed_message,
    JOB_HEARTBEAT_INTERVAL_MS as JOB_HEARTBEAT_INTERVAL_MS,
)
from fleetless_bridge.runtime_goal_watch import (
    RuntimeGoalWatch,
    WATCHDOG_INTERVAL_S as WATCHDOG_INTERVAL_S,
    ACTION_SERVER_LIVENESS_DEBOUNCE_S as ACTION_SERVER_LIVENESS_DEBOUNCE_S,
    ACTION_SERVER_DISCOVERY_GRACE_S as ACTION_SERVER_DISCOVERY_GRACE_S,
    TERMINAL_RESULT_WAIT_S as TERMINAL_RESULT_WAIT_S,
    RESULT_REQUEST_RETRY_S as RESULT_REQUEST_RETRY_S,
)
from fleetless_bridge.runtime_services import (
    RuntimeServices,
)
from fleetless_bridge.runtime_publishers import (
    RuntimePublishers,
)
from fleetless_bridge.runtime_camera_set import (
    RuntimeCameras,
    COMPRESSED_IMAGE_TYPE as COMPRESSED_IMAGE_TYPE,
)
from fleetless_bridge.runtime_camera_frames import (
    RuntimeCameraFrames,
    PASSTHROUGH_REFUSAL_CODE as PASSTHROUGH_REFUSAL_CODE,
    PASSTHROUGH_REFUSAL_LOG_INTERVAL_S as PASSTHROUGH_REFUSAL_LOG_INTERVAL_S,
    PASSTHROUGH_REFUSAL_LOG_LINES as PASSTHROUGH_REFUSAL_LOG_LINES,
    _VIDEO_CODEC_NAMES as _VIDEO_CODEC_NAMES,
    _codec_display_name as _codec_display_name,
)
from fleetless_bridge.runtime_snapshots import (
    RuntimeSnapshots,
    _done_future as _done_future,
)
from fleetless_bridge.runtime_live import (
    RuntimeLive,
    _finish_stop as _finish_stop,
    _default_live_publisher_factory as _default_live_publisher_factory,
)
from fleetless_bridge.runtime_asset_sync import (
    RuntimeAssetSync,
    URDF_ASSET_NAME as URDF_ASSET_NAME,
    DAE_SCAN_MAX_BYTES as DAE_SCAN_MAX_BYTES,
    DAE_MAX_INTERNAL_REFERENCES_PER_FILE as DAE_MAX_INTERNAL_REFERENCES_PER_FILE,
    DAE_MAX_INTERNAL_REFERENCES_PER_SYNC as DAE_MAX_INTERNAL_REFERENCES_PER_SYNC,
    MESH_MAX_FAILED_PER_SYNC as MESH_MAX_FAILED_PER_SYNC,
    _upload_failure as _upload_failure,
)
from fleetless_bridge.runtime_asset_upload import (
    ASSET_UPLOAD_HEADERS as ASSET_UPLOAD_HEADERS,
    ROBOT_ASSET_STORE_BYTES as ROBOT_ASSET_STORE_BYTES,
    ASSET_REFUSAL_BODY_MAX_BYTES as ASSET_REFUSAL_BODY_MAX_BYTES,
    ASSET_REFUSAL_STATUSES as ASSET_REFUSAL_STATUSES,
    ASSET_UPLOAD_TIMEOUT_S as ASSET_UPLOAD_TIMEOUT_S,
    ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES as ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES,
    ASSET_UPLOAD_RATE_LIMIT_FALLBACK_WAIT_S as ASSET_UPLOAD_RATE_LIMIT_FALLBACK_WAIT_S,
)

# `field_path_invalid` now has exactly one producer, and it is the datapoint
# apply pass: `sampling.resolve_field` against a datapoint's `field`. The 3.0
# configuration format took the other one away — a parameter's name used to
# be a dotted path into the Goal/Request and was resolved the same way, and
# it is a free-standing identifier now, so `_apply_actions`,
# `_apply_services` and `_apply_publishers` carry no `except
# sampling.FieldPathError` any more. A guard against an
# error nothing in reach can raise looks like a defence and is not one; the
# template failures those passes really do see are reported `unknown`, the
# code every other per-slug apply failure already uses.

log = logging.getLogger(__name__)


# How often the work queue says, at INFO, what it did: the hour's triggers,
# drains and jobs, the longest a job waited to be taken, and how many waits
# timed out, by cause (`_classify_stall`). A stall explains itself in its own
# WARNING line; this is the background it is read against.
WORK_SUMMARY_INTERVAL_S = 3600.0

# What a waiter that gave up on a job raises, by the layer that reported it.
# Three classes on Python 3.10: `Future.result` raises
# `concurrent.futures.TimeoutError`, and awaiting it through
# `run_in_executor` turns that into `asyncio.TimeoutError`; neither is the
# builtin. From 3.11 on all three are one class. The same tuple as
# `client.py`'s `_PULL_TIMEOUT_ERRORS`, for the same reason.
_WAIT_TIMEOUT_ERRORS = (
    concurrent.futures.TimeoutError,
    asyncio.TimeoutError,
    TimeoutError,
)


# How many jobs `JobManager` may hold at once — every job not yet
# *delivered* (jobs.py's own `finish`/`tracked_count`), whether still
# running or a terminal outcome the bridge is still holding for report.
# Without a bound the bridge accepted unlimited work while
# `JobUpdateQueue` grew without bound behind it.
#
# `JobUpdateQueue` itself stays unbounded and drop-nothing — the wire
# protocol promises a job's full outcome, and dropping one to make room
# would be exactly the lie this package keeps closing elsewhere. So the lever is admission, not
# eviction: refuse a *new* invoke once this many jobs are already owed a
# delivered report, rather than accepting work whose eventual outcome the
# process may never get to send.
#
# Sized against what actually drives concurrency here, not against the
# per-record cost (a `_JobRecord` is a handful of small fields — tens of
# bytes, negligible on its own): busy-per-slug already limits one *running*
# job per configured action/service slug, so the number of jobs genuinely
# in flight at once is bounded by how many such slugs a robot exposes —
# tens, not hundreds, for every configuration this package has built. The
# rest of this bound's headroom exists for the undelivered-terminal tail: a
# robot can go on being *invoked* for as long as its socket is open even
# while disconnected-and-reconnecting cycles keep it from ever delivering
# a result, so 200 is not "how many jobs run at once" but "how large a
# backlog of owed reports is worth refusing new work over" — generous
# enough that no real workload should ever see `job_queue_full`, and small
# enough that a caller flooding invokes for slugs it does not even own
# hits a wall long before the queue behind it could threaten the process.
MAX_TRACKED_JOBS = 200


def _raised_by_the_job(job: _WorkJob) -> bool:
    """Whether a timeout a waiter saw is the job's own exception rather
    than the waiter giving up: a job may itself raise a `TimeoutError`
    (a socket's, a nested future's), and `Future.result` re-raises it as
    it is. Only a job that is done can have raised one."""
    future = job.future
    return (
        future.done()
        and not future.cancelled()
        and isinstance(future.exception(), _WAIT_TIMEOUT_ERRORS)
    )


#: The classes a job's name drops: the runtime and its collaborators are one
#: runtime to a reader of its log, and a method's name says the same when it
#: moves from one of them to another.
_RUNTIME_CLASSES = frozenset(
    {
        "RosRuntime",
        "RuntimeActions",
        "RuntimeAssetSync",
        "RuntimeCameraFrames",
        "RuntimeCameras",
        "RuntimeGoalEvents",
        "RuntimeGoalWatch",
        "RuntimeIntrospection",
        "RuntimeJobs",
        "RuntimeLive",
        "RuntimePublishers",
        "RuntimeServices",
        "RuntimeSnapshots",
        "RuntimeSubscriptions",
    }
)


def _work_kind(fn) -> str:
    """What a job is, for a log line: the name of the function, never its
    arguments. Most jobs are lambdas, whose `__name__` is `<lambda>`; the
    method they were written in names them instead.
    `RuntimeSnapshots.next_snapshot.<locals>.<lambda>` is `next_snapshot`,
    `RuntimeSubscriptions._rebuild_caps` is `_rebuild_caps`,
    `RosRuntime.stop.<locals>.teardown` is `stop.teardown`. Asked only when
    a line is written, never at enqueue."""
    qualname = getattr(fn, "__qualname__", None) or getattr(fn, "__name__", None)
    if not qualname:
        return type(fn).__name__
    parts = [part for part in qualname.split(".") if part != "<locals>"]
    if len(parts) > 1 and parts[-1] == "<lambda>":
        parts.pop()
    if len(parts) > 1 and parts[0] in _RUNTIME_CLASSES:
        parts.pop(0)
    return ".".join(parts)


#: The `live.*` ROS parameters and the check each proposed value has to pass.
#: A check raises `ValueError` with the sentence that names the key and the
#: rule, which is what `ros2 param set` then prints.
_LIVE_PARAMETERS: Dict[str, Callable[[Any], Any]] = {
    "live.max_packet_bytes": check_max_packet_bytes,
    "live.encoder": check_encoder,
}


class RosRuntime:
    """The bridge's ROS side: graph introspection, type resolution, and the
    live datapoint subscriptions, all reachable from asyncio.

    What it does is done by the collaborators it creates and keeps, one per
    part of the work, which share its node, executor and loop (`runtime_part`).
    It keeps the lifecycle, the executor's work queue, the failsafe and the
    parameters itself, and answers the rest of the bridge for all of them."""

    # The asyncio-facing methods its collaborators answer.
    apply_config = Forwarded("_subscription_part")
    check_urdf_availability_now = Forwarded("_introspection_part")
    graph_snapshot = Forwarded("_introspection_part")
    report_current_urdf_availability = Forwarded("_introspection_part")
    resolve_types = Forwarded("_introspection_part")
    apply_actions = Forwarded("_action_part")
    cancel_job = Forwarded("_job_part")
    invoke = Forwarded("_job_part")
    job_query = Forwarded("_goal_event_part")
    apply_services = Forwarded("_service_part")
    apply_publishers = Forwarded("_publisher_part")
    publish = Forwarded("_publisher_part")
    apply_cameras = Forwarded("_camera_part")
    report_current_camera_health = Forwarded("_camera_part")
    convert_newest_raw_frame = Forwarded("_snapshot_part")
    next_snapshot = Forwarded("_snapshot_part")
    start_live = Forwarded("_live_part")
    stop_all_live = Forwarded("_live_part")
    stop_live = Forwarded("_live_part")
    sync_assets = Forwarded("_asset_sync_part")
    # What its own methods read from its collaborators.
    _apply_camera_lever = Forwarded("_live_part")
    _check_urdf_availability = Forwarded("_introspection_part")
    _destroy_all_actions = Forwarded("_action_part")
    _destroy_all_cameras = Forwarded("_camera_part")
    _destroy_all_publishers = Forwarded("_publisher_part")
    _destroy_all_services = Forwarded("_service_part")
    _destroy_all_subscriptions = Forwarded("_subscription_part")
    _emit_job_heartbeats = Forwarded("_goal_event_part")
    _goal_mapping = Forwarded("_job_part")
    _goal_mapping_path = Forwarded("_job_part")
    _job_goal_ids = Forwarded("_job_part")
    _last_subscription_at = Forwarded("_subscription_part")
    _on_job_delivered = Forwarded("_job_part")
    _on_robot_description = Forwarded("_introspection_part")
    _rebuild_caps = Forwarded("_subscription_part")
    _terminal_observations = Forwarded("_job_part")
    _unreconciled_goals = Forwarded("_goal_watch_part")

    def __init__(
        self,
        *,
        node_name: str = "fleetless_bridge",
        failsafe_options: Optional[Dict[str, Any]] = None,
        sample_queue_maxsize: int = DEFAULT_SAMPLE_QUEUE_SIZE,
        live_publisher_factory: Optional[Callable[..., object]] = None,
        snapshot_max_bytes: int = camera.SNAPSHOT_MAX_BYTES,
        max_tracked_jobs: int = MAX_TRACKED_JOBS,
        goal_state_dir: Optional[pathlib.Path] = None,
    ) -> None:
        # First: each holds its own part of the state, and the runtime's own
        # lines below already read some of it through them.
        self._subscription_part = RuntimeSubscriptions(self)
        self._introspection_part = RuntimeIntrospection(self)
        self._action_part = RuntimeActions(self)
        self._job_part = RuntimeJobs(self)
        self._goal_event_part = RuntimeGoalEvents(self)
        self._goal_watch_part = RuntimeGoalWatch(self)
        self._service_part = RuntimeServices(self)
        self._publisher_part = RuntimePublishers(self)
        self._camera_part = RuntimeCameras(self)
        self._frame_part = RuntimeCameraFrames(self)
        self._snapshot_part = RuntimeSnapshots(self)
        self._live_part = RuntimeLive(self, live_publisher_factory)
        self._asset_sync_part = RuntimeAssetSync(self)
        self._node_name = node_name
        self._max_tracked_jobs = max_tracked_jobs
        # Overridable the same way `live_publisher_factory` is — the
        # default is `goal_state.state_dir()`, resolved lazily in `start()`
        # rather than here, so `FLEETLESS_STATE_DIR` is read at the same
        # point in the lifecycle a real launch would set it, and a test can
        # inject a `tmp_path` without touching the environment.
        self._goal_state_dir_override = goal_state_dir
        self._node = None
        self._executor: Optional[SingleThreadedExecutor] = None
        self._guard = None
        self._failsafe: Optional[FailsafeWatchdog] = None
        self._failsafe_options = failsafe_options
        self._failsafe_state_callback: Optional[
            Callable[[str, Optional[str], Optional[float]], None]
        ] = None
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._work_lock = threading.Lock()
        self._work_queue: "Deque[_WorkJob]" = deque()
        # The work queue's own account of itself (`_classify_stall`):
        # every counter below is read and written under `_work_lock`, inside
        # the lock regions `_enqueue` and `_drain_work` take anyway.
        # `_work_running` is the job a drain is running right now;
        # `_work_looks` counts every time a drain examined the queue, for
        # the life of the runtime. The rest is the current period's, reset
        # by `_log_work_summary`.
        self._work_running: Optional[_WorkJob] = None
        self._work_looks = 0
        self._work_period_started_at = time.monotonic()
        self._work_triggers = 0
        self._work_drains = 0
        self._work_drains_empty = 0
        self._work_jobs_taken = 0
        self._work_net_drains = 0
        self._work_longest_wait = 0.0
        self._work_stalls = {"H1": 0, "H2": 0, "H3": 0, "H4": 0}
        self._work_record_failures = 0
        self._work_record_error_logged = False
        self._work_summary_timer = None
        # Set once, from `hello_ok` (`set_robot_id`, called by client.py) —
        # `None` until the first successful handshake, which is also the
        # first moment either side of the wire can name this robot at all.
        # The external-goal discovery tick (`_discover_external_goals`)
        # simply does nothing while this is `None`: a goal discovered before
        # the first handshake is discovered again on the very next tick,
        # a heartbeat interval later, at no cost to anything.
        self._robot_id: Optional[str] = None
        self._snapshot_max_bytes = snapshot_max_bytes
        self._stopped = False
        # Plain bool, not a Lock: a single flag read by the subscription
        # callback and written by client.py's set_connected — an assignment
        # is already atomic under the GIL, and the only failure mode of a
        # stale read (one sample landing on the wrong side of a transition)
        # is one sample in the wrong queue, not a corrupted one.
        self._connected = False
        # Low-bandwidth mode, as the levers see it. `_lb_active` is read by the
        # subscription callback on the executor thread and written by
        # `set_low_bandwidth` on the event loop — the same single-flag
        # reasoning `_connected` above states, and the same cost when a read
        # is stale: one sample on the wrong side of a transition.
        self._lb_active = False
        self._lb_max_hz = float(LOW_BANDWIDTH_DEFAULTS["datapoint_max_hz"])
        self._lb_camera = LOW_BANDWIDTH_DEFAULTS["camera"]
        self._lb_bitrate_kbps = int(LOW_BANDWIDTH_DEFAULTS["camera_bitrate_kbps"])
        # What client.py wants told after a successful `ros2 param set`.
        self._lb_params_callback: Optional[Callable[[Dict[str, Any]], None]] = None
        # The published `low_bandwidth` section, as client.py last resolved it
        # — held here only so a `ros2 param set` is validated against the same
        # two layers that will be in force if it is accepted. Without it the
        # callback validates the parameters alone and answers a question
        # nobody asked: it refuses a set the section makes valid, and accepts
        # one the section makes impossible.
        self._lb_yaml: Dict[str, Any] = {}
        # What client.py wants told after a successful `ros2 param set` of a
        # `live.*` parameter.
        self._live_params_callback: Optional[Callable[[Dict[str, Any]], None]] = None
        # The resolved `live.encoder`, as `set_live_settings` last heard it.
        # Read once per live start: a running stream keeps its encoder.
        self._live_encoder: str = LIVE_DEFAULTS["encoder"]
        self.samples = SampleQueue(maxsize=sample_queue_maxsize)
        self.backlog = BacklogStore()
        self.jobs = JobManager()
        # A job's persisted mapping entry goes when it is terminal *and
        # reported* — delivery is the asyncio thread's event
        # (`mark_delivered`), the mapping is the executor thread's state.
        self.jobs.on_finished = self._on_job_delivered
        # What start_live/stop_live made of a camera_start/camera_stop —
        # drained by client.py's tier-2 writer source into bridgeCameraState
        # frames. Not a cross-thread queue like SampleQueue: everything that
        # writes to it already runs on the event loop thread. Bounded
        # latest-per-slug; see CameraStateQueue.
        self.camera_states = CameraStateQueue()
        # Drained by client.py's own pump into bridgeAssetsAvailable frames
        # — unlike camera_states, written directly from the
        # executor thread (the URDF subscription callback), so `_push`ed
        # via `loop.call_soon_threadsafe`, the same cross-thread discipline
        # `self.jobs`/`self.samples` already use.
        self.assets: "asyncio.Queue[AssetsAvailable]" = asyncio.Queue()
        # Drained by client.py's own pump into bridgeAssetProgress frames
        # — written only from `sync_assets`, which runs entirely
        # on the asyncio side (no rclpy object involved), so a plain
        # `put_nowait` is correct here the same way it is in
        # `report_current_urdf_availability`.
        self.asset_progress: "asyncio.Queue[AssetProgress]" = asyncio.Queue()

    # --- lifecycle --------------------------------------------------------

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop
        # Read once, before anything else — B3's persisted job -> goal
        # mapping. Plain file I/O, safe here (the executor thread has not
        # started spinning yet). Every entry is registered as a `running`
        # job right away: the cloud reconciles on `hello` and may send
        # `job_query` before the first `config` frame, and a job missing
        # from both answers is one the cloud settles `lost` for good.
        # Re-attaching to the goal (tracker registration, `get_result`)
        # happens later, per slug, in `_create_action` — actions do not
        # exist until the cloud's first `config` frame applies them; an
        # entry whose slug that config no longer has is settled by
        # `_settle_unreconciled_goals`.
        self._job_part._goal_mapping_path = mapping_path(self._goal_state_dir_override)
        self._job_part._goal_mapping = load_mapping(self._goal_mapping_path)
        self._job_part._terminal_observations = load_terminal_observations(self._goal_mapping_path)
        for job_id, (slug, goal_id) in self._goal_mapping.items():
            self.jobs.start(job_id, slug, "action")
            self._job_goal_ids[job_id] = goal_id
            self._unreconciled_goals[job_id] = (slug, goal_id)
        # No signal handlers of rclpy's own. Its handler shuts the context
        # down on a SIGINT or a SIGTERM, and a start that is still creating
        # its node then fails on the next line with "context is invalid", a
        # stack trace where a stop was asked for. `main.py` hears both
        # signals itself, from before this line on, and ends ROS in `stop()`.
        rclpy.init(args=[], signal_handler_options=rclpy.signals.SignalHandlerOptions.NO)
        self._node = rclpy.create_node(self._node_name)
        self._executor = SingleThreadedExecutor()
        self._executor.add_node(self._node)
        self._guard = self._node.create_guard_condition(self._drain_work)
        # Low-bandwidth parameters. Declared with the vendored defaults so
        # `ros2 param list` shows every knob and `ros2 param set
        # /fleetless_bridge low_bandwidth.mode on` works on a running robot
        # with no cloud involved. The YAML section overrides these in
        # client.py; a bad value is refused here with the sentence
        # `LowBandwidthSettings` uses everywhere else.
        for key, default in LOW_BANDWIDTH_DEFAULTS.items():
            # `datapoint_max_hz` is a number on the wire and `1` in the
            # vendored constants. Declared as it stands, ROS would type the
            # parameter as an integer and refuse `1.5` for the rest of the run.
            if key == "datapoint_max_hz":
                default = float(default)
            self._node.declare_parameter("low_bandwidth." + key, default)
        # The live settings, declared the same way: `ros2 param set
        # /fleetless_bridge live.max_packet_bytes 1000` tries a packet size
        # on a running robot, and the `live` section of the published
        # `fleetless.yaml` overrides it. Dynamically typed on purpose: with
        # the type fixed at declaration ROS itself refuses `1200.5` in its
        # own words before the callback below is asked, and the callback's
        # sentence is the one that names the rule.
        self._node.declare_parameter(
            "live.max_packet_bytes",
            LIVE_DEFAULTS["max_packet_bytes"],
            ParameterDescriptor(
                description=(
                    "The largest RTP packet the bridge sends, in bytes, before SRTP: "
                    "header, header extensions and payload, retransmissions included. "
                    "An integer in [{}, {}].".format(MAX_PACKET_BYTES_MIN, MAX_PACKET_BYTES_MAX)
                ),
                dynamic_typing=True,
            ),
        )
        # `ros2 param set /fleetless_bridge live.encoder nvenc` tries the
        # robot's encoder chip; the next live start uses it.
        self._node.declare_parameter(
            "live.encoder",
            LIVE_DEFAULTS["encoder"],
            ParameterDescriptor(
                description=(
                    "What encodes live video: software, or a hardware encoder reached "
                    "through GStreamer, which falls back to software H.264 when it "
                    "does not start. One of {}. Read at the next live start.".format(
                        ", ".join(ENCODERS)
                    )
                ),
                dynamic_typing=True,
            ),
        )
        self._node.add_on_set_parameters_callback(self._on_set_parameters)
        # The failsafe process (fleetless/fleetless#1124), started beside
        # the runtime and self-tested by its supervisor: no publish is taken
        # before the watchdog proved it meets its bound. Not waited for, so
        # a stop during the start stays as quick as it was. The goal and
        # service tick is no longer created here: it exists only while
        # something is due (`_arm_watchdog`).
        self._failsafe = FailsafeWatchdog(
            self._node_name,
            on_state=self._on_failsafe_state,
            options=self._failsafe_options,
        )
        self._failsafe.start()
        # The 1 Hz job heartbeat (protocol 4) — its own timer, not folded
        # into `_check_watchdogs`: `JOB_HEARTBEAT_INTERVAL_MS` is a wire
        # cadence the cloud actually measures against, a hundred times
        # coarser than the failsafe watchdog's 10ms, and giving it its own
        # timer keeps that number legible at its own call site instead of
        # buried behind a tick counter inside a 10ms-cadence method. Same
        # "permanent for the life of the node" reasoning as the failsafe
        # timer: a heartbeat with nothing running simply emits nothing
        # (`_emit_job_heartbeats` walks `_active_goals`, which is empty),
        # so there is no configuration gate to wire it through. The same
        # tick is the work queue's safety net (`_drain_by_net`).
        self._job_heartbeat_timer = self._node.create_timer(
            JOB_HEARTBEAT_INTERVAL_MS / 1000.0, self._emit_job_heartbeats
        )
        # The work queue's hourly summary: a timer of its own, not a line in
        # `_emit_job_heartbeats`, whose timer is the heartbeat's.
        self._work_summary_timer = self._node.create_timer(
            WORK_SUMMARY_INTERVAL_S, self._log_work_summary
        )
        # URDF availability detection — permanent for the
        # life of the node, independent of `_apply_*`/exposed configuration
        # entirely: unlike a datapoint, this isn't a configured slug, it's
        # autonomous bridge behaviour, same category as the failsafe timer
        # just above. Created here, before the executor thread starts
        # spinning, for the same reason the timer is (this file's own rule:
        # node entity creation is only safe off-thread before the executor
        # is running or on-thread once it is).
        self._urdf_subscription = self._node.create_subscription(
            StringMsg, DEFAULT_URDF_TOPIC, self._on_robot_description, _URDF_SUBSCRIPTION_QOS
        )
        # The *active* half of URDF availability — its own,
        # coarser timer, not folded into `_check_watchdogs`: `count_
        # publishers` is a real graph query, and there is nothing safety-
        # critical here that needs a 10ms cadence. Independent of any
        # session, same as the subscription above and the failsafe timer —
        # this is what makes "asked and none" reachable at all, since the
        # subscription callback above can only ever notice a publisher
        # *sending* something, never one going away.
        self._urdf_availability_timer = self._node.create_timer(
            URDF_AVAILABILITY_CHECK_INTERVAL_S, self._check_urdf_availability
        )
        self._thread = threading.Thread(
            target=self._executor.spin, name="fleetless-ros-executor", daemon=False
        )
        self._thread.start()

    def stopping(self) -> None:
        """The bridge's stop was asked for, and `stop()` follows. Passed to
        the failsafe watchdog, so that its process ending now with the same
        signal (a SIGTERM to the whole process group) is no crash. Only a
        flag: safe from a signal handler."""
        failsafe = self._failsafe
        if failsafe is not None:
            failsafe.stopping()

    def stop(self) -> None:
        """Tear everything down. Safe to call even if `start` never ran, and
        safe to call more than once."""
        if self._node is None or self._stopped:
            return
        self._stopped = True
        # Direct _submit(), not run_in_executor — see _submit's docstring for
        # exactly why that is fine here and nowhere else. Publishers first,
        # and each step on its own: their parting failsafes are the one part
        # of shutdown a robot depends on, and a subscription that fails to go
        # must not take them down unsent.
        for teardown in (
            self._destroy_all_publishers,
            self._destroy_all_subscriptions,
            self._destroy_all_actions,
            self._destroy_all_services,
            self._destroy_all_cameras,
        ):
            try:
                self._submit(teardown, timeout=WORK_TIMEOUT_S)
            except Exception:  # noqa: BLE001 - shutting down anyway; the next step still runs
                log.exception("Error during %s on shutdown", teardown.__name__)
        if self._failsafe is not None:
            # After the publishers' teardown above: each was disarmed, and the
            # process sent each parting failsafe owed and waits for its
            # acknowledgement before it exits.
            self._failsafe.stop()
        self._executor.shutdown()
        self._node.destroy_node()
        rclpy.shutdown()
        if self._thread is not None:
            self._thread.join(timeout=WORK_TIMEOUT_S)
            if self._thread.is_alive():
                log.error("The ROS executor thread did not stop within %.0fs", WORK_TIMEOUT_S)

    # --- the work queue: everything below runs ON the executor thread -----

    def _drain_work(self, by_net: bool = False) -> None:
        """Runs queued jobs until the queue is empty: the guard condition's
        callback, and the safety net's (`by_net`, `_drain_by_net`). A net
        drain counts as no drain, so drains still answer to triggers; each
        job it takes counts in `net_drains` instead."""
        first = True
        while True:
            with self._work_lock:
                self._work_looks += 1
                if first and not by_net:
                    self._work_drains += 1
                    if not self._work_queue:
                        self._work_drains_empty += 1
                first = False
                if not self._work_queue:
                    return
                job = self._work_queue.popleft()
                job.taken_at = time.monotonic()
                self._work_jobs_taken += 1
                if by_net:
                    job.by_net = True
                    self._work_net_drains += 1
                wait = job.taken_at - job.enqueued_at
                if wait > self._work_longest_wait:
                    self._work_longest_wait = wait
                self._work_running = job
            future = job.future
            try:
                if not future.set_running_or_notify_cancel():
                    continue
                try:
                    result = job.fn()
                except Exception as exc:  # noqa: BLE001 - reported to the caller, not raised here
                    future.set_exception(exc)
                else:
                    future.set_result(result)
            finally:
                job.done_at = time.monotonic()
                self._work_running = None

    def _enqueue(self, fn) -> "concurrent.futures.Future":
        """Queue `fn` to run on the executor thread; returns immediately with
        a `concurrent.futures.Future` for its result, without waiting.

        Deliberately synchronous — no thread hop of its own. Every
        asyncio-facing method below calls this directly, on whichever thread
        called *it*, before its own first `await` (see `_submit_async`).
        That is not an implementation detail: two commands dispatched from
        `client.py`'s receive loop (`asyncio.ensure_future(self._ros.invoke(
        ...))`, then `...cancel_job(...)`) each run synchronously up to their
        first await before the loop moves on to receive the next frame, so
        calling `_enqueue` there — rather than inside something offloaded via
        `run_in_executor` — is what makes `_work_queue` land in the same
        order the frames arrived in. The bug this fixes: the old `_submit`
        did the enqueue *and* the blocking wait
        inside one `run_in_executor` call, so the enqueue itself happened on
        a default-pool worker thread, and two such workers had no obligation
        to acquire `_work_lock` in the order their frames were dispatched —
        reproducible in a zero-gap invoke/cancel burst, invisible at any
        real gap because the first worker's append (a lock + append, not
        meaningfully slow) had already finished long before the second
        dispatch even happened."""
        return self._enqueue_job(fn).future

    def _enqueue_job(self, fn) -> _WorkJob:
        """`_enqueue`, returning the job rather than its future: for the two
        waiters, which have to say what became of the job when they give up
        on it (`_report_stall`)."""
        job = _WorkJob(fn, concurrent.futures.Future(), time.monotonic())
        with self._work_lock:
            job.looks_at_enqueue = self._work_looks
            self._work_queue.append(job)
            self._work_triggers += 1
        self._trigger_guard()
        return job

    def _trigger_guard(self) -> None:
        """Wakes the executor for the queue: the guard condition whose
        callback is `_drain_work`. A method of its own so that a test can
        lose one wake-up on purpose."""
        self._guard.trigger()

    def _drain_by_net(self) -> None:
        """The safety net for a lost wake-up (fleetless/fleetless#1238): the
        1 Hz heartbeat tick drains whatever is still queued. On a robot, a
        trigger of the guard condition was now and then never served while
        the executor served everything else, and the job waited for the
        next trigger or its own 10 s timeout. With the net it waits at most
        one tick, plus whatever runs ahead of it.

        Executor thread only, like every drain. The length is read without
        the lock because `_drain_work` checks again under it. A method of
        its own so that a test can take the net away and see the loss."""
        if self._work_queue:
            self._drain_work(by_net=True)

    def _submit(self, fn, timeout: float = WORK_TIMEOUT_S):
        """Enqueue `fn` and block the calling thread for its result.

        Safe only where nothing else needs `_work_queue` order to reflect
        this call's position relative to some *other* concurrently-running
        caller — `stop()` is the one user, and it is the last thing that
        happens on the loop thread (`_run_client`'s `finally`, after
        `_serve` has already returned, nothing else left to dispatch), so
        there is no other caller for it to race. Everything else goes
        through `_submit_async` instead, specifically to keep the enqueue on
        the *dispatching* thread and offload only the wait."""
        job = self._enqueue_job(fn)
        try:
            return job.future.result(timeout=timeout)
        except _WAIT_TIMEOUT_ERRORS:
            if not _raised_by_the_job(job):
                self._report_stall(job, timeout)
            raise

    async def _submit_async(self, fn, timeout: float = WORK_TIMEOUT_S):
        """Enqueue `fn` synchronously (preserving the caller's dispatch
        order into `_work_queue`; see `_enqueue`) and await its result
        without blocking the event loop — the async counterpart to
        `_submit`, and what every asyncio-facing method below uses.

        A wait that times out says why before it raises (`_report_stall`);
        what the caller sees is unchanged. On Python 3.10 the
        timeout arrives here as `asyncio.TimeoutError`, converted from
        `Future.result`'s own class (`_WAIT_TIMEOUT_ERRORS`)."""
        job = self._enqueue_job(fn)
        loop = asyncio.get_event_loop()
        try:
            return await loop.run_in_executor(None, job.future.result, timeout)
        except _WAIT_TIMEOUT_ERRORS:
            if not _raised_by_the_job(job):
                self._report_stall(job, timeout)
            raise

    # --- the work queue's account of itself (fleetless/fleetless#1238) ------

    def _classify_stall(self, job: _WorkJob, timeout: float) -> Tuple[str, str]:
        """Why a waiter gave up on `job`: one of four causes, each with the
        evidence for it in one line.

        - **H4**: the job finished within the timeout, and the waiter did
          not see it.
        - **H3**: a drain took it, and it was still running at the
          timeout (or finished after it): the job is slow.
        - **H2**: still queued behind a job a drain was running, or a drain
          looked at the queue after its enqueue: head-of-line.
        - **H1**: still queued, nothing running, and no drain looked at the
          queue after its enqueue: the wake-up was lost.

        A job the safety net took says so after its reason. Every reason
        ends the same way: the jobs queued, the drain looks
        since its enqueue, and the age of the newest subscription callback,
        which says whether the executor was serving other callbacks all the
        while.

        Read under `_work_lock`, so a drain cannot move between the
        reads."""
        with self._work_lock:
            now = time.monotonic()
            taken_at = job.taken_at
            done_at = job.done_at
            running = self._work_running
            running_taken_at = running.taken_at if running is not None else None
            looks_since = self._work_looks - job.looks_at_enqueue
            queued = len(self._work_queue)
            by_net = job.by_net
            last_subscription_at = self._last_subscription_at
        enqueued_at = job.enqueued_at
        if done_at is not None and done_at - enqueued_at <= timeout:
            cause, reason = (
                "H4",
                "done after {:.3f} s; the waiter did not see it".format(done_at - enqueued_at),
            )
        elif taken_at is not None and done_at is None:
            cause, reason = (
                "H3",
                "taken after {:.3f} s, running for {:.1f} s".format(
                    taken_at - enqueued_at, now - taken_at
                ),
            )
        elif taken_at is not None:
            cause, reason = (
                "H3",
                "taken after {:.3f} s, done after {:.1f} s".format(
                    taken_at - enqueued_at, done_at - enqueued_at
                ),
            )
        elif running is not None and running is not job:
            cause, reason = (
                "H2",
                "behind {} running for {:.1f} s".format(
                    _work_kind(running.fn),
                    now - running_taken_at if running_taken_at is not None else 0.0,
                ),
            )
        elif looks_since > 0:
            cause, reason = "H2", "a drain looked at the queue since its enqueue"
        else:
            cause, reason = "H1", "no drain since its enqueue"
        if by_net:
            reason += ", taken by the safety net"
        if last_subscription_at is None:
            callback = "no subscription callback yet"
        else:
            callback = "newest subscription callback {:.1f} s ago".format(
                now - last_subscription_at
            )
        return cause, "{}, {} jobs queued, {} drain looks since its enqueue, {}".format(
            reason, queued, looks_since, callback
        )

    def _report_stall(self, job: _WorkJob, timeout: float) -> None:
        """The WARNING line for one job whose waiter timed out, and its
        count for the summary. Never raises: the caller is on its way to
        raising the timeout, which is what it has to say."""
        try:
            kind = _work_kind(job.fn)
            waited = time.monotonic() - job.enqueued_at
            cause, reason = self._classify_stall(job, timeout)
            with self._work_lock:
                self._work_stalls[cause] += 1
            log.warning("work queue: job %s waited %.1f s: %s (%s)", kind, waited, cause, reason)
        except Exception:  # noqa: BLE001 - the measurement must never raise into a job
            self._work_record_failed()

    def _work_record_failed(self) -> None:
        """A failure of the work queue's own bookkeeping: counted for the
        summary, at ERROR once per process with the trace, then only
        counted."""
        with self._work_lock:
            self._work_record_failures += 1
            first = not self._work_record_error_logged
            self._work_record_error_logged = True
        if first:
            log.error(
                "work queue: a stall could not be recorded; it is counted in the hourly "
                "summary from now on, not logged again",
                exc_info=True,
            )

    def _log_work_summary(self) -> None:
        """The hourly INFO line (`WORK_SUMMARY_INTERVAL_S`): the period's
        triggers, drains (and how many found the queue empty), jobs taken
        (and how many the safety net took), the longest wait from enqueue
        to taken, and the stalls by cause. The safety net's count is an
        upper bound on lost wake-ups: rclpy serves a due timer before a
        ready guard condition, so a tick can take a job whose wake-up was
        late rather than lost, and that wake-up's drain then finds the
        queue empty.
        Runs on the executor thread, from its own timer; the period starts
        again after it."""
        try:
            with self._work_lock:
                now = time.monotonic()
                minutes = (now - self._work_period_started_at) / 60.0
                line = (
                    "work queue, last {:.0f} min: {} triggers, {} drains ({} empty), "
                    "{} jobs taken ({} by the safety net), longest wait to be taken {:.3f} s, "
                    "stalls H1 {}, H2 {}, H3 {}, H4 {}"
                ).format(
                    minutes,
                    self._work_triggers,
                    self._work_drains,
                    self._work_drains_empty,
                    self._work_jobs_taken,
                    self._work_net_drains,
                    self._work_longest_wait,
                    self._work_stalls["H1"],
                    self._work_stalls["H2"],
                    self._work_stalls["H3"],
                    self._work_stalls["H4"],
                )
                if self._work_record_failures:
                    line += ", {} recording failures".format(self._work_record_failures)
                self._work_period_started_at = now
                self._work_triggers = 0
                self._work_drains = 0
                self._work_drains_empty = 0
                self._work_jobs_taken = 0
                self._work_net_drains = 0
                self._work_longest_wait = 0.0
                self._work_stalls = {"H1": 0, "H2": 0, "H3": 0, "H4": 0}
                self._work_record_failures = 0
            log.info("%s", line)
        except Exception:  # noqa: BLE001 - a summary that fails must not take the timer down
            self._work_record_failed()

    # --- asyncio-facing API -------------------------------------------------

    def low_bandwidth_params(self) -> Dict[str, Any]:
        """The eight `low_bandwidth.*` parameters, shaped for
        `LowBandwidthSettings.resolve`.

        `{}` before `start()`: the parameters live on the node, and the node
        does not exist until then. That is a real state — `main.py` builds the
        client before it starts the runtime — and an empty layer resolves to
        the defaults, which is the right answer for it."""
        if self._node is None:
            return {}
        values: Dict[str, Any] = {}
        for key in LOW_BANDWIDTH_DEFAULTS:
            values[key] = self._node.get_parameter("low_bandwidth." + key).value
        return values

    def on_failsafe_state(
        self, callback: Callable[[str, Optional[str], Optional[float]], None]
    ) -> None:
        """`callback(state, reason, lateness_ms)` on the asyncio loop on every
        change of the failsafe watchdog's state; `client.py` turns it into
        the `failsafe_watchdog` frame."""
        self._failsafe_state_callback = callback

    def failsafe_state(self) -> Tuple[str, Optional[str], Optional[float]]:
        """The watchdog's current `(state, reason, lateness_ms)`, restated
        after every `hello_ok`."""
        if self._failsafe is None:
            return ("starting", None, None)
        return self._failsafe.snapshot()

    def _on_failsafe_state(
        self, state: str, reason: Optional[str], lateness_ms: Optional[float]
    ) -> None:
        # Called from the watchdog's own threads (or `start()`'s).
        callback = self._failsafe_state_callback
        loop = self._loop
        if callback is not None and loop is not None and not loop.is_closed():
            try:  # noqa: SIM105
                loop.call_soon_threadsafe(callback, state, reason, lateness_ms)
            except RuntimeError:
                pass  # the loop closed between the check and the call; nothing left to tell

    def on_low_bandwidth_params(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Ask to be told when a `ros2 param set` changes the section.

        The callback runs on the asyncio loop (the set arrives on whichever
        thread the ROS service handled it on) and is handed the whole section,
        not only the keys that moved: the client resolves all eight against
        the YAML layer on top of them."""
        self._lb_params_callback = callback

    def set_low_bandwidth_section(self, section: Mapping[str, Any]) -> None:
        """The published `low_bandwidth` section, whenever client.py accepts
        one. Loop-side and plain: it is read by the parameter callback on
        whichever thread the parameter service runs on, and a stale read
        costs one `ros2 param set` the wrong answer, which the operator sees
        and can repeat."""
        self._lb_yaml = dict(section)

    def live_params(self) -> Dict[str, Any]:
        """The `live.*` parameters, shaped for `LiveSettings.resolve`.

        `{}` before `start()`, for `low_bandwidth_params`' reason: the node
        does not exist yet, and an empty layer resolves to the default."""
        if self._node is None:
            return {}
        return {
            "max_packet_bytes": self._node.get_parameter("live.max_packet_bytes").value,
            "encoder": self._node.get_parameter("live.encoder").value,
        }

    def on_live_params(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Ask to be told when a `ros2 param set` changes a `live.*`
        parameter. The callback runs on the asyncio loop and is handed the
        whole layer."""
        self._live_params_callback = callback

    def set_live_settings(self, settings: LiveSettings) -> int:
        """Apply the resolved `live` settings; returns the packet cap in
        force. client.py calls this whenever the resolved value changes.

        Plain and loop-side: the cap is a module constant of aiortc's that
        its packetizers read at call time, so it holds from the next frame of
        every stream, running ones included, and there is no node to wait
        for.

        The encoder is only noted: `start_live` reads it, so a change applies
        at the next live start and a running stream keeps the encoder it has.
        A change also forgets what was learned about the encoder chains. A
        chain is remembered as failed so that a missing chip is not probed at
        every start; somebody who has just changed the setting has usually
        just changed the machine too, and wants it tried."""
        if settings.encoder != self._live_encoder:
            self._live_encoder = settings.encoder
            live_encoder.forget_chains()
        return live.set_max_packet_bytes(settings.max_packet_bytes)

    def _on_set_parameters(self, params) -> SetParametersResult:
        """rclpy's pre-set hook: refuse a value the settings would reject,
        before it is stored.

        Validated by building the settings the set would actually produce —
        the proposed parameters *under the published section* — so the answer
        is about the pair that would be in force. Validating the parameters
        alone refuses a set the section makes valid and accepts one it makes
        impossible, and the accepted-then-impossible half is the expensive
        one: the client cannot use it either, so every later config apply
        re-resolves against a number the bridge is not running and refuses a
        document the console accepted.

        Refused with exactly the sentence a bad YAML section is refused with.
        Nothing here mutates on a bad value — the parameter keeps what it
        had, and no callback fires.

        The `live.*` parameters are judged on their own, without the
        published section: none has a rule that spans two keys, and a
        parameter the section currently overrides is in force again the day
        the key leaves the YAML, so it has to be a usable value by itself. An
        unset value is refused as well, since unsetting would delete the
        parameter.

        One call can carry both groups (`set_parameters_atomically`), and
        ROS stores all of it or none: every check runs before either
        callback is told."""
        touched = [p for p in params if p.name.startswith("low_bandwidth.")]
        live_touched = [p for p in params if p.name in _LIVE_PARAMETERS]
        if not touched and not live_touched:
            # `use_sim_time` and anything else on this node: none of this
            # mode's business, and re-applying the levers for it would be a
            # lever pull nobody asked for.
            return SetParametersResult(successful=True)
        proposed = self.low_bandwidth_params()
        for param in touched:
            proposed[param.name[len("low_bandwidth.") :]] = param.value
        live_proposed = self.live_params()
        for param in live_touched:
            live_proposed[param.name[len("live.") :]] = param.value
        try:
            for param in live_touched:
                # `None` is an unset parameter, and the resolver would let it
                # fall through to the default; here it is the value proposed.
                _LIVE_PARAMETERS[param.name](param.value)
            if touched:
                LowBandwidthSettings.resolve(proposed, self._lb_yaml)
        except ValueError as exc:
            return SetParametersResult(successful=False, reason=str(exc))
        if self._loop is not None:
            if touched and self._lb_params_callback is not None:
                self._loop.call_soon_threadsafe(self._lb_params_callback, proposed)
            if live_touched and self._live_params_callback is not None:
                self._loop.call_soon_threadsafe(self._live_params_callback, live_proposed)
        return SetParametersResult(successful=True)

    async def set_low_bandwidth(self, active: bool, settings: LowBandwidthSettings) -> None:
        """Pull the mode's levers, or release them. Idempotent.

        client.py calls this on every transition *and* after every settings
        change that did not cause one, because the numbers can move while the
        state does not — a `datapoint_max_hz` of 5 while the mode is already
        on has to reach the subscriptions somehow.

        The cap is rebuilt on the executor thread, where every other touch of
        a `_Subscription` happens; the camera lever runs here on the event
        loop, where `stop_live` and the publishers already live. `async` and
        not a plain setter, because stopping a stream is a coroutine and a
        fire-and-forget job would let a session end with the robot still
        publishing into a room nobody can reach."""
        self._lb_active = active
        self._lb_max_hz = float(settings.datapoint_max_hz)
        self._lb_camera = settings.camera
        self._lb_bitrate_kbps = int(settings.camera_bitrate_kbps)
        # `stop()` leaves `_node` set and flips `_stopped`, so a parameter
        # change landing after teardown would otherwise trigger a destroyed
        # guard condition or wait out `WORK_TIMEOUT_S` for a queue nobody
        # drains.
        if self._node is not None and not self._stopped:
            await self._submit_async(self._rebuild_caps)
        await self._apply_camera_lever()

    def set_robot_id(self, robot_id: str) -> None:
        """Called by client.py the moment `hello_ok` names this robot.
        Plain and synchronous, same reasoning as `set_connected` just
        below: a single-reference assignment the executor thread's
        discovery tick reads, safe without a lock under the GIL the same
        way `_connected`/`_lb_active` already are."""
        self._robot_id = robot_id

    def set_connected(self, connected: bool) -> None:
        """Called by client.py when a session starts (`True`, right after
        `hello_ok`) and ends (`False`, in `_converse`'s `finally`). Plain and
        synchronous — no `_submit` round trip — because it only flips a flag
        the subscription callback reads: while connected, a
        sample is live unless low-bandwidth mode's ceiling holds it back, in
        which case it joins the backlog too; while not connected, it goes to
        `self.backlog` if its datapoint is buffered, or is simply dropped (an
        honest gap) if not."""
        self._connected = connected
