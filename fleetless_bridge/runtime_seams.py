# SPDX-License-Identifier: Apache-2.0
"""Where the tests find a piece of the ROS runtime they reach into.

The rest of the bridge talks to `RosRuntime` through its public methods. The
tests look inside it as well: they call a callback the way the executor
would, read a table the runtime keeps, or shorten a deadline by patching a
constant. Those pieces move when the runtime is split into the collaborators
it owns. A test that asks here instead of naming the place keeps working when
a piece moves, because this file is the only one that says where each piece
lives.

* `inside(runtime)` stands for the runtime and its collaborators at once:
  `inside(runtime)._cameras` reads the attribute on whichever of them holds
  it, and setting or deleting one there does the same on its holder.
* `home(name)` is the class or module whose `name` the runtime's code reads:
  a static helper, a method looked up on its class, a constant, or a function
  the code imports. For what a test reads or calls there rather than on an
  instance.
* `where(name)` is the dotted path of that `name`, for `mock.patch` and
  `monkeypatch.setattr` to patch it where the runtime's code reads it.

A name that is not listed is refused, so a test cannot reach a piece this
file does not account for.

It exists only for the tests. No module of the bridge may import it: what
the bridge does must never depend on where a test looks, and
`test/test_runtime_seams.py` fails if one does. It ships in the package only
because the tests import it from there."""

import importlib
from typing import Any, Dict, Tuple

#: Each holder, as the path of attributes from the runtime to it ("" is the
#: runtime itself), with the attribute names it holds.
_OWNED: Dict[str, Tuple[str, ...]] = {
    "": (
        "_actions",
        "_active_goals",
        "_arm_watchdog",
        "_cameras",
        "_check_action_server_liveness",
        "_check_reconciled_goals",
        "_check_terminal_result_timeouts",
        "_check_watchdogs",
        "_clear_source_error",
        "_create",
        "_destroy_camera",
        "_drain_by_net",
        "_emit_job",
        "_emit_job_heartbeats",
        "_enqueue",
        "_enqueue_job",
        "_failsafe",
        "_goal_deadlines",
        "_goal_mapping_path",
        "_guard",
        "_job_goal_ids",
        "_job_heartbeat_timer",
        "_last_subscription_at",
        "_latest_urdf_meshes",
        "_latest_urdf_text",
        "_lb_active",
        "_live_encoder",
        "_live_publisher_factory",
        "_live_publishers",
        "_live_starting",
        "_log_work_summary",
        "_node",
        "_on_action_result",
        "_on_camera_picture",
        "_on_camera_video",
        "_on_reconciled_goal_result",
        "_on_source_error",
        "_on_source_frame",
        "_publishers",
        "_reconciling",
        "_service_deadlines",
        "_services",
        "_settle_action_server_lost",
        "_settle_external_goal",
        "_settle_terminal_result_unavailable",
        "_submit",
        "_submit_async",
        "_subscriptions",
        "_thread",
        "_trigger_guard",
        "_update_sampler",
        "_urdf_lock",
        "_watchdog_timer",
        "_work_queue",
        "_work_running",
        "_work_summary_timer",
    ),
}

#: Each home, as `module` or `module:Class`, with the names read there.
_HOMES: Dict[str, Tuple[str, ...]] = {
    "fleetless_bridge.ros_runtime:RosRuntime": (
        "_check_urdf_availability",
        "_create_camera",
        "_destroy_all_actions",
        "_destroy_all_cameras",
        "_destroy_all_publishers",
        "_destroy_all_services",
        "_destroy_all_subscriptions",
        "_extract_dae_texture_references",
        "_file_size_or_none",
        "_on_job_delivered",
        "_rebuild_caps",
        "_refused",
        "_report_current_camera_health",
        "_resolve_package_uri",
        "_store_refusal_details",
        "_upload_asset_bytes",
        "_upload_mesh_file",
        "apply_actions",
        "apply_cameras",
        "apply_config",
        "apply_publishers",
        "apply_services",
        "cancel_job",
        "convert_newest_raw_frame",
        "graph_snapshot",
        "invoke",
        "job_query",
        "next_snapshot",
        "publish",
        "resolve_types",
    ),
    "fleetless_bridge.ros_runtime": (
        "ACTION_SERVER_DISCOVERY_GRACE_S",
        "ACTION_SERVER_LIVENESS_DEBOUNCE_S",
        "CANCEL_RESULT_TIMEOUT_S",
        "DAE_MAX_INTERNAL_REFERENCES_PER_FILE",
        "DAE_MAX_INTERNAL_REFERENCES_PER_SYNC",
        "MESH_MAX_FAILED_PER_SYNC",
        "TERMINAL_RESULT_WAIT_S",
        "_work_kind",
        "get_package_share_directory",
        "open",
    ),
}


def _index(table: Dict[str, Tuple[str, ...]]) -> Dict[str, str]:
    index: Dict[str, str] = {}
    for place, names in table.items():
        for name in names:
            if name in index:
                raise ValueError("{} is listed twice".format(name))
            index[name] = place
    return index


_OWNER_OF = _index(_OWNED)
_HOME_OF = _index(_HOMES)


def _owner(runtime: Any, name: str) -> Any:
    try:
        path = _OWNER_OF[name]
    except KeyError:
        raise AttributeError("{} is not a seam of the runtime".format(name)) from None
    holder = runtime
    for attribute in filter(None, path.split(".")):
        holder = getattr(holder, attribute)
    return holder


class _Inside:
    """The runtime and its collaborators, as one object for a test."""

    __slots__ = ("_seam_runtime",)

    def __init__(self, runtime: Any) -> None:
        object.__setattr__(self, "_seam_runtime", runtime)

    def __getattr__(self, name: str) -> Any:
        return getattr(_owner(self._seam_runtime, name), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(_owner(self._seam_runtime, name), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(_owner(self._seam_runtime, name), name)


def inside(runtime: Any) -> Any:
    """`runtime` and its collaborators, as one object: see the module's docstring."""
    return _Inside(runtime)


def _home_of(name: str) -> str:
    try:
        return _HOME_OF[name]
    except KeyError:
        raise KeyError("{} is not a seam of the runtime".format(name)) from None


def home(name: str) -> Any:
    """The class or module whose `name` the runtime's code reads."""
    module_name, _, class_name = _home_of(name).partition(":")
    module = importlib.import_module(module_name)
    return getattr(module, class_name) if class_name else module


def where(name: str) -> str:
    """The dotted path of `name` where the runtime's code reads it."""
    return "{}.{}".format(_home_of(name).replace(":", "."), name)
