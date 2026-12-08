# SPDX-License-Identifier: Apache-2.0
"""The graph and the type trees, asked of a real, spinning `RosRuntime`.

`test_introspection.py` checks `introspection.py` itself on a node of its
own; `test_client_datapoints.py` drives the client against a fake runtime.
Here the two public calls go the way a robot's `introspect_request` goes:
through the runtime to its introspection part, which borrows the runtime's
node and its executor (`_submit_async`) to do the work.

**What makes this fail**: point the part's borrowed `_node` or
`_submit_async` at a collaborator that has none, for instance `_node =
Forwarded("_runtime._live_part")` in `RuntimeIntrospection`. The call then
raises `AttributeError`, and the console's graph and type reads go with it.
"""

import asyncio  # noqa: I001

import rclpy
from sensor_msgs.msg import BatteryState

from test_ros_runtime import run


async def _eventually(read, check, timeout=10.0):
    """Awaits `read()` until `check` holds for its result, or fails with the
    last result read. Graph discovery takes its time."""
    deadline = asyncio.get_event_loop().time() + timeout
    while True:
        result = await read()
        if check(result):
            return result
        if asyncio.get_event_loop().time() > deadline:
            raise AssertionError("never held within {}s: {!r}".format(timeout, result))
        await asyncio.sleep(0.1)


def test_graph_snapshot_through_the_runtime_sees_another_nodes_topic():
    topic = "/introspected_battery_{}".format(id(object()))

    async def body(rt):
        node = rclpy.create_node("test_introspected_publisher")
        node.create_publisher(BatteryState, topic, 10)
        try:
            graph = await _eventually(
                rt.graph_snapshot,
                lambda g: any(t["name"] == topic for t in g["topics"]),
            )
        finally:
            node.destroy_node()
        topics = {t["name"]: t["types"] for t in graph["topics"]}
        assert topics[topic] == ["sensor_msgs/msg/BatteryState"]
        assert {"topics", "services", "actions", "captured_at_ms"} <= set(graph)

    run(body)


def test_resolve_types_through_the_runtime_resolves_one_and_reports_the_other():
    async def body(rt):
        definitions, unresolved = await rt.resolve_types(
            ["sensor_msgs/msg/BatteryState", "nonexistent_pkg/msg/Ghost"]
        )
        assert [d["name"] for d in definitions] == ["sensor_msgs/msg/BatteryState"]
        percentage = next(f for f in definitions[0]["fields"] if f["name"] == "percentage")
        assert percentage == {"name": "percentage", "type": "float", "array": False, "fields": None}
        assert unresolved == ["nonexistent_pkg/msg/Ghost"]

    run(body)
