# SPDX-License-Identifier: Apache-2.0
"""What the runtime reports about the ROS graph and the robot's URDF:
the graph snapshot, message type resolution, and the robot description it
watches for the asset sync to read."""

from __future__ import annotations

import hashlib
import logging
import threading
from typing import Dict, FrozenSet, List, Optional, Sequence, Set, Tuple

import defusedxml.ElementTree as ElementTree
from defusedxml import DefusedXmlException
from rclpy.qos import DurabilityPolicy, QoSProfile, ReliabilityPolicy
from std_msgs.msg import String as StringMsg

from fleetless_bridge import introspection
from fleetless_bridge.runtime_assets import AssetsAvailable
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# The topic the connected bridge detects a URDF on. Hardcoded: calling it a
# *default* implies a configurable alternative source, but no config surface
# for one exists in `config.py` or in the contracts' robot-config document.
# A known cut, not an oversight.
DEFAULT_URDF_TOPIC = "/robot_description"


# How often the active "does a publisher still exist" check runs — its own
# timer, separate from `WATCHDOG_INTERVAL_S`'s 10ms
# cadence. `count_publishers` is a real graph query, not a dict lookup, and
# unlike a failsafe there is nothing safety-critical about noticing a lost
# URDF within milliseconds — a few seconds of latency is the honest cost of
# not running a graph query 100 times a second for the life of the node.
URDF_AVAILABILITY_CHECK_INTERVAL_S = 2.0


# `robot_state_publisher` publishes the URDF once, latched, so a late
# subscriber (the bridge almost always starts after the robot's own stack)
# still receives it — the whole point of TRANSIENT_LOCAL. A VOLATILE
# subscription here would silently see nothing from the common case (a
# robot that started before the bridge did) and read as "this robot has no
# URDF" rather than as a bug.
_URDF_SUBSCRIPTION_QOS = QoSProfile(
    depth=1,
    durability=DurabilityPolicy.TRANSIENT_LOCAL,
    reliability=ReliabilityPolicy.RELIABLE,
)


class RuntimeIntrospection(RuntimePart):
    """The runtime's graph and URDF introspection."""

    _loop = Forwarded("_runtime")
    _node = Forwarded("_runtime")
    _submit_async = Forwarded("_runtime")
    assets = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        # The content hash of the last `/robot_description` this reported —
        # executor-thread-only, so no lock: dedupes a TRANSIENT_LOCAL
        # redelivery (there is none in practice) and a genuine republish
        # with identical content from ever queueing a second, redundant
        # `assets_available`.
        self._last_urdf_hash: Optional[str] = None
        # Whether `_check_urdf_availability` has ever run at
        # all — executor-thread-only, same reasoning as `_last_urdf_hash`
        # just above. Distinguishes "never actively checked" (nothing sent;
        # the cloud's own `null` covers it) from "checked and found no
        # publisher" (`urdf: false` sent, exactly once, until something
        # changes) — both read as "no cached text" from `_latest_urdf_text`
        # alone, which is why this exists as a separate flag rather than
        # being inferred from it.
        self._urdf_never_checked = True
        # The raw URDF text and its parsed `package://` references, as of
        # the last change — written only from the executor thread
        # (`_on_robot_description`), read from elsewhere later (mesh
        # resolution runs off an `asset_request`, which arrives on the
        # asyncio side). `None` until the first URDF is ever seen.
        self._urdf_lock = threading.Lock()
        self._latest_urdf_text: Optional[str] = None
        # Every `<mesh>` *and* `<texture>` `package://` reference — this is
        # what travels on the wire's `meshes` field
        # (unrenamed; see `bridgeAssetsAvailable`'s own contract comment).
        self._latest_urdf_meshes: Tuple[str, ...] = ()
        # The subset of the above that came from a `<texture>` element,
        # not a `<mesh>` one — kept separately only so `_run_asset_sync`
        # can classify a requested URI's `kind` at upload time.
        # Not on the wire: `cloud_asset_request.meshes` is unkinded, same
        # as `assets_available.meshes` that produced it.
        self._latest_urdf_texture_uris: FrozenSet[str] = frozenset()

    async def graph_snapshot(self) -> dict:
        return await self._submit_async(lambda: introspection.graph_snapshot(self._node))

    async def resolve_types(self, type_names: Sequence[str]) -> Tuple[List[dict], List[str]]:
        return await self._submit_async(lambda: introspection.resolve_types(type_names))

    # --- assets: URDF availability detection -----------

    async def report_current_urdf_availability(self) -> None:
        """Re-reports the currently known URDF availability, unconditionally,
        once per connection — client.py calls this right after the first
        config apply of a session, same call site and same reasoning as
        `report_current_camera_health`: `_on_robot_description`'s own
        dedup-by-hash only ever queues a report when the *content* changes,
        correct for a live connection but silent on a plain reconnect where
        nothing ROS-side changed. Without this, a cloud that does not
        durably remember `assets_available` across its own restart (or
        simply never told this particular new session) would have nothing
        to show, indistinguishably from a robot with no URDF at all.

        A no-op when nothing has ever been seen on `DEFAULT_URDF_TOPIC` —
        there is nothing honest to restate. Runs entirely on the asyncio
        side (unlike the camera-health equivalent): the cache it reads is
        already lock-protected for exactly this cross-thread read, so there
        is no ROS object to reach via `_submit_async` and `self.assets.
        put_nowait` is safe to call directly from this thread."""
        with self._urdf_lock:
            text = self._latest_urdf_text
            meshes = self._latest_urdf_meshes
        if text is None:
            return
        self.assets.put_nowait(AssetsAvailable(urdf=True, meshes=meshes))

    async def check_urdf_availability_now(self) -> None:
        """Runs one active check immediately, rather than waiting out
        `URDF_AVAILABILITY_CHECK_INTERVAL_S`'s own periodic timer. Called
        by client.py at the same call site as `report_current_urdf_
        availability`, right after a fresh connection's first config
        apply, so a robot with no `/robot_description` publisher at all is
        told to the newly-connected cloud promptly — "asked and none"
        reachable within the round trip of connecting, not within
        whichever fraction of the periodic interval happened to remain.

        `count_publishers` is a real graph query, so — same rule this
        whole file holds everywhere else — it runs on the executor thread,
        via `_submit_async`, not here directly."""
        await self._submit_async(self._check_urdf_availability)

    def _check_urdf_availability(self) -> None:
        """The active half of that check — runs on the executor thread,
        either via the periodic `_urdf_availability_timer` or via
        `check_urdf_availability_now`'s `_submit_async`. The subscription
        callback below (`_on_robot_description`) can only ever notice a
        publisher *sending* something — `urdf: true` — and has no way to
        notice one going away, or one that was never there in the first
        place. This is what makes `false` reachable at all.

        Three cases, matching the three states this can report:

        - A publisher exists: nothing to do here. Presence is still
          asserted by `_on_robot_description` alone, on actually receiving
          content — this method finding a publisher does not by itself
          mean anything has been received yet (a TRANSIENT_LOCAL message
          in flight, say), so it must not invent its own way to say
          `true`. Only records that a check has now happened at all.
        - No publisher, and this bridge currently believes `true` (cached
          text present): a genuine true → false transition. Clears the
          cache — including `_last_urdf_hash`, so a later republish of
          *identical* content after the gap is not silently deduped away
          as "unchanged" — and reports `false`.
        - No publisher, and this is the very first check ever (nothing
          cached, nothing reported before): reports `false` once — "asked
          and none" — and remembers that it has now said so, so the next
          tick with the same answer stays silent rather than repeating
          it. Before this method has run even once, nothing is reported
          at all — that gap is the cloud's own `null` ("nobody connected/
          nobody has asked yet"), not this bridge's to fill in."""
        publisher_present = self._node.count_publishers(DEFAULT_URDF_TOPIC) > 0
        if publisher_present:
            self._urdf_never_checked = False
            return
        with self._urdf_lock:
            had_cached_text = self._latest_urdf_text is not None
            if not had_cached_text and not self._urdf_never_checked:
                return  # already reported false; nothing has changed
            self._latest_urdf_text = None
            self._latest_urdf_meshes = ()
            self._latest_urdf_texture_uris = frozenset()
        self._last_urdf_hash = None
        self._urdf_never_checked = False
        self._loop.call_soon_threadsafe(
            self.assets.put_nowait, AssetsAvailable(urdf=False, meshes=())
        )

    def _on_robot_description(self, msg: StringMsg) -> None:
        """The subscription callback for `DEFAULT_URDF_TOPIC` — runs on the
        executor thread, for the life of the node, independent of any
        session being connected (same as the failsafe watchdog). Availability
        only: this queues a report, never bytes.

        Dedupes by content hash: this is the *change* channel, queueing a
        fresh report only when what's latched on the topic actually differs
        from the last one reported. The *per-connection* channel is
        `report_current_urdf_availability`, called separately by client.py
        so a reconnect with no ROS-side change still tells a cloud that may
        not remember.

        A blank latched value (no publisher has actually published yet, or
        published an empty string) is not worth reporting — `urdf: false`
        would be a stronger claim than "nothing seen" warrants, since
        `create_subscription` with TRANSIENT_LOCAL only ever delivers a
        message a publisher actually sent."""
        content = msg.data
        if not content or not content.strip():
            return
        content_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
        if content_hash == self._last_urdf_hash:
            return  # unchanged since the last report — nothing new to say
        self._last_urdf_hash = content_hash
        meshes, texture_uris = self._extract_mesh_uris(content)
        with self._urdf_lock:
            self._latest_urdf_text = content
            self._latest_urdf_meshes = tuple(meshes)
            self._latest_urdf_texture_uris = texture_uris
        # call_soon_threadsafe, not a direct put_nowait: this callback runs
        # on the executor thread, and `self.assets` is read by client.py on
        # the asyncio loop — the same cross-thread discipline `self.jobs`/
        # `self.samples` already use for exactly this handoff shape.
        self._loop.call_soon_threadsafe(
            self.assets.put_nowait, AssetsAvailable(urdf=True, meshes=tuple(meshes))
        )

    @staticmethod
    def _extract_mesh_uris(urdf_text: str) -> Tuple[List[str], FrozenSet[str]]:
        """Every `package://` URI a URDF's `<mesh filename="...">` *and*
        `<texture filename="...">` elements reference (textures were
        added later — a `<texture>` inside a `<material>` was never
        offered before, while the cloud's own extractor always saw it and
        listed it in `urdfCompleteness.missing`: correctly named, permanently
        unfixable), deduplicated (first-seen order kept — a URDF commonly
        reuses the same mesh for visual and collision geometry, or the same
        texture across several materials, and a duplicate here would only
        inflate the "how many meshes" count the console shows) but not
        *resolved* — resolving against the workspace happens once the
        cloud asks for a sync, not on every URDF change.

        Returns `(all_uris, texture_uris)` — the first is what travels on
        the wire's `meshes` field (unrenamed; both kinds ride together,
        same as the cloud's own extractor does not distinguish them at this
        stage either), the second is the subset `_run_asset_sync` uses to
        classify a requested URI's upload `kind` later. Both `<mesh>` and
        `<texture>` are searched at any nesting depth (`root.iter`, not a
        fixed parent path) — matching the cloud's own
        `REWRITABLE_ELEMENTS` walk, so this bridge does not offer a
        narrower set of texture references than the cloud already expects
        to rewrite.

        Malformed XML is reported as "no meshes found", not a crash: the
        bridge still has *something* on `DEFAULT_URDF_TOPIC` worth naming
        available even if it cannot be parsed as well-formed URDF — the
        parse failure itself is the developer's problem to fix, not a
        reason to stay silent about there being content at all.

        Parsed with `defusedxml`, not stdlib `xml.etree`:
        `/robot_description` is graph input, not necessarily first-party —
        anything with publish access to this domain can put a message on
        it, and stdlib's parser resolves external entities and expands
        nested ones by default, an XXE/billion-laughs surface for zero
        benefit (a URDF has no legitimate use for either). `DefusedXml
        Exception` is `ValueError`, not `ElementTree.ParseError` — caught
        alongside it here so a *detected attack* fails exactly the same
        honest way a malformed document does, not as an uncaught exception
        that would take down this subscription callback (and, with it,
        every future URDF change) on the executor thread."""
        try:
            root = ElementTree.fromstring(urdf_text)
        except (ElementTree.ParseError, DefusedXmlException):
            log.warning(
                "Could not parse %r as XML; reporting it available with no resolvable meshes",
                DEFAULT_URDF_TOPIC,
                exc_info=True,
            )
            return [], frozenset()
        seen: Dict[str, None] = {}
        texture_uris: Set[str] = set()
        # A single walk (not one `root.iter(tag)` pass per tag) so
        # "first-seen order" means document order across *both* kinds, not
        # every mesh followed by every texture regardless of where each
        # actually appears.
        for element in root.iter():
            if element.tag not in ("mesh", "texture"):
                continue
            filename = element.get("filename")
            if filename and filename.startswith("package://"):
                seen.setdefault(filename, None)
                if element.tag == "texture":
                    texture_uris.add(filename)
        return list(seen), frozenset(texture_uris)
