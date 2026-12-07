# SPDX-License-Identifier: Apache-2.0
"""The asset sync: the URDF, the meshes it names and the textures those
name, uploaded to the cloud, with the progress reported as it goes."""

from __future__ import annotations

import asyncio
import logging
import mimetypes
from typing import Dict, List, Optional, Sequence, Set, Tuple

from fleetless_bridge.protocol import (
    ASSET_FAILURE_KIND_REFUSED,
    ASSET_FAILURE_KIND_UNRESOLVABLE,
    ASSET_FAILURE_KIND_UPLOAD_FAILED,
    AssetFailureTuple,
    FileLimit,
)
from fleetless_bridge.runtime_asset_files import AssetFiles
from fleetless_bridge.runtime_asset_upload import AssetUploads
from fleetless_bridge.runtime_assets import _CONTRACTS_CONSTANTS, AssetProgress, UploadResult
from fleetless_bridge.runtime_part import Forwarded, RuntimePart

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# The `x-fleetless-asset-name` the URDF itself uploads under —
# pinned in the wire contracts as `URDF_ASSET_NAME`, not
# left as a conversational agreement between this package and the cloud's:
# that constant's own doc comment names the exact scar ("an agreement in
# conversation is exactly the thing that drifts") this package has been
# bitten by twice already. Matches `DEFAULT_URDF_TOPIC`'s basename.
URDF_ASSET_NAME = _CONTRACTS_CONSTANTS["URDF_ASSET_NAME"]


# How large a `.dae` may be before this bridge stops scanning it for
# internal texture references. A **local policy, not a wire constant**:
# nothing on the other side knows or cares about it, which is why it is a
# literal here rather than something vendored.
#
# The per-file upload ceiling is gone — the cloud's store decides what fits
# now — but `_extract_dae_texture_references` reads the whole file and
# builds an ElementTree over it, which is a multiple of the file size in
# memory and has nothing to do with what the cloud will accept. A real
# robot's 193 MB `base.dae` is the case this exists for. Above the cap the
# scan is skipped and the mesh still uploads, streamed: a `.dae` whose
# textures were never discovered renders untextured, which is worse than
# textured and much better than a bridge that died reading it.
DAE_SCAN_MAX_BYTES = 64 * 1024 * 1024


# bounds on how many `.dae`-internal references one
# file, and one sync, will individually report — the reference count is
# nothing this bridge controls (it comes straight out of a `.dae`'s own
# text, graph-adjacent input the same way `/robot_description` itself is),
# while the terminal `asset_progress` frame's size is bounded by
# `MAX_WS_PAYLOAD_BYTES` on the *cloud's* socket. A 2,120,745-byte `.dae`
# with 17,331 unresolvable `<init_from>` refs produced a terminal frame 32
# bytes over the limit — not a dropped frame, the robot's own socket closed
# mid-sync by a file in
# its own workspace. The fix (report an unresolved reference instead of
# dropping it) turned a bounded-by-the-workspace list into one bounded only
# by a `.dae`'s own text; these two ceilings are what re-bound it.
#
# Per-file generous relative to any real model (a whole robot geometry has a
# handful of textures total) while keeping any one `.dae`'s contribution a
# small fraction of the per-sync ceiling, itself half of the contract's own
# `assetSyncStatus.failed` cap (1000 entries) — headroom for the URDF entry
# and ordinary mesh failures alongside whatever `.dae`s contribute.
DAE_MAX_INTERNAL_REFERENCES_PER_FILE = 100


DAE_MAX_INTERNAL_REFERENCES_PER_SYNC = 500


# The per-file cap above bounds the `.dae`-internal half
# of `failed` and left the mesh-level half — a `<mesh>`/`<texture>` URI
# straight off the URDF, uncapped in both `assets_available` and
# `cloud_asset_request` — uncapped too. A URDF declaring more than 1000
# unresolvable `package://` references (not exotic for a generated one)
# produced a terminal frame the contract's own `failed.max(1000)` then
# refused. The consequence measured worse than a wedge: `parseBridgeFrame`
# logged the rejected frame and returned `null`, the sync sat untouched,
# and the idle timer ended it 120s later reporting "no response from the
# robot" — a false cause, in the exact field added so that causes
# would stop being false. The robot answered; the cloud's own schema
# refused the answer.
#
# The arithmetic the two ceilings have to share, stated rather than
# assumed: contracts caps `failed` at 1000 entries. Worst case per sync:
# 1 (the URDF's own entry) + this ceiling + 1 (this ceiling's own
# overflow sentinel, added at most once) + `DAE_MAX_INTERNAL_REFERENCES_
# PER_SYNC` (500) + 1 (*its* own overflow sentinel, added at most once —
# see the follow-up comment above `sync_overflow_sentinel`: the
# per-file branch used to grow `sync_reference_count` without that
# ceiling ever being re-checked, so this "+1" did not hold until that was
# fixed) must stay comfortably under 1000. 1 + 400 + 1 + 500 + 1 = 903 —
# a bound that could be exceeded by adding the other bound to it is not a
# bound.
MESH_MAX_FAILED_PER_SYNC = 400


def _upload_failure(
    result: UploadResult,
) -> Tuple[str, Optional[Dict[str, int]], Optional[FileLimit]]:
    """The `(kind, details, file_limit)` an unsuccessful upload reports.

    One place, because both upload sites — a top-level mesh and a
    `.dae`-internal texture — have to classify the same outcome the same
    way, and they used to do it with a bool each and no classification at
    all."""
    if result.refused:
        return ASSET_FAILURE_KIND_REFUSED, result.details, result.file_limit
    # The bytes exist and resolved; the transfer itself is what did not
    # succeed — transient, and the asset is still wanted.
    return ASSET_FAILURE_KIND_UPLOAD_FAILED, None, None


class RuntimeAssetSync(RuntimePart, AssetFiles, AssetUploads):
    """The runtime's asset sync. The static helpers it inherits are what it
    calls on itself; tests and the helpers call them on their own classes."""

    _latest_urdf_text = Forwarded("_runtime._introspection_part")
    _latest_urdf_texture_uris = Forwarded("_runtime._introspection_part")
    _urdf_lock = Forwarded("_runtime._introspection_part")
    asset_progress = Forwarded("_runtime")

    def __init__(self, runtime) -> None:
        super().__init__(runtime)
        # The `sync_id` of the asset sync currently running, or `None` —
        # the bridge-side single-flight backstop (contracts: the cloud owns
        # this primarily). Checked and set synchronously, before any
        # `await`, in `sync_assets`, so two `asset_request`s dispatched
        # back to back cannot both pass the check.
        self._active_sync_id: Optional[str] = None

    async def sync_assets(
        self, sync_id: str, upload_url: str, token: str, requested_meshes: Sequence[str]
    ) -> None:
        """Dispatched from client.py on a `cloud_asset_request` — resolves
        every requested `package://` URI against the
        workspace and uploads it, plus the URDF text itself, over HTTP with
        the per-sync credential the request carried. Never the socket:
        the cloud caps a frame at 2 MiB and a mesh exceeds that routinely
        — the WebSocket only ever carried the *conversation*
        (`assets_available`, this request, `asset_progress` below).

        Runs entirely on the asyncio side, same as
        `report_current_urdf_availability`: resolving a `package://` URI and
        making an HTTP request touch no rclpy object, only this process's
        filesystem and network, so nothing here needs the executor thread —
        the blocking calls (`ament_index_python`, file reads, `urllib`) go
        through `run_in_executor` instead, so the event loop itself is
        never blocked by them.

        Single-flight, bridge-side **backstop** (contracts: the cloud owns
        this primarily and refuses a concurrent sync before minting a
        second `asset_request` at all) — `self._active_sync_id` is checked
        and set before any `await`, so two requests dispatched back to back
        by client.py's receive loop (itself single-threaded) cannot both
        pass the check.

        The `finally` below already guaranteed `_active_sync_id` clears on
        any exit from `_run_asset_sync`, including an exception — a *later*
        sync was never blocked by one that failed. What was missing was
        *this* sync ever telling anyone it failed; that guarantee
        now lives in `_run_asset_sync` itself, not here."""
        if self._active_sync_id is not None:
            self.asset_progress.put_nowait(
                AssetProgress(
                    sync_id=sync_id,
                    done=0,
                    total=1 + len(requested_meshes),
                    failed=(),
                    state="refused_busy",
                )
            )
            return
        self._active_sync_id = sync_id
        try:
            await self._run_asset_sync(sync_id, upload_url, token, requested_meshes)
        finally:
            self._active_sync_id = None

    async def _run_asset_sync(  # noqa: C901
        self, sync_id: str, upload_url: str, token: str, requested_meshes: Sequence[str]
    ) -> None:
        """Every exit path from this method reaches a **terminal** `asset_progress` frame.
        Before this, an exception anywhere in the body below propagated out
        of `sync_assets` as an unretrieved-task-exception log line and
        nothing else — `_active_sync_id` still cleared (the `finally` in
        `sync_assets` already guaranteed that), so a *later* sync was always
        accepted, but *this* one left the cloud's own sync-progress state
        waiting on a frame that would never arrive, bounded only by the
        cloud's own idle timeout rather than reported honestly and promptly.

        The `try` below is a defensive backstop, not the normal path: every
        known failure mode (an unresolvable URI, a non-2xx upload, a missing
        URDF) already degrades to an ordinary `failed` entry without raising
        — `_resolve_package_uri` and `_upload_asset_bytes`/`_upload_mesh_file`
        are all documented as "never raises". This catches the genuinely
        unexpected: a bug, a race, anything neither of those contracts
        anticipated."""
        with self._urdf_lock:
            urdf_text = self._latest_urdf_text
            texture_uris = self._latest_urdf_texture_uris
        # `meshes` (contracts): "Which URIs to send. Empty means the URDF
        # only" — an explicit empty request, not "nothing was specified, so
        # fall back to everything last reported". `requested_meshes` is
        # already the caller's own choice either way; there is no case
        # here that substitutes the last reported meshes
        # (`_latest_urdf_meshes`) for it.
        meshes = tuple(requested_meshes)
        loop = asyncio.get_event_loop()
        done = 0
        # `(reference, kind)` pairs: six producers used to
        # write three different facts into a flat list of bare strings
        # indistinguishably (a reference that resolves to nothing; a file
        # whose transfer failed; one that was never attempted).
        # `kind` is one of `ASSET_FAILURE_KIND_*` (protocol.py); only
        # `ASSET_FAILURE_KIND_UNRESOLVABLE` may ever be treated as "this
        # reference is gone for good" by a reconciliation.
        failed: List[AssetFailureTuple] = []
        # Provisional until the pre-scan below finalises them — correct
        # even if the exception guard fires mid-pre-scan, since nothing
        # from the pre-scan has been promised to the cloud in a `report()`
        # call yet at that point.
        total = 1 + len(meshes)
        remaining: List[str] = [URDF_ASSET_NAME, *meshes]
        # `uri -> [(texture_name, resolved_path), ...]` for every `.dae`
        # among `meshes` that references an internal image —
        # populated by the pre-scan, read by the upload loop below.
        dae_textures: Dict[str, List[Tuple[str, Optional[str]]]] = {}
        # Ceiling sentinel names, tracked separately from an ordinary unresolved
        # reference: both carry `resolved_path=None` in `dae_textures` and
        # would otherwise be indistinguishable in the loop below, but they
        # are different `kind`s on the wire — a sentinel was never
        # attempted (`refused`), an ordinary one was attempted and failed
        # to resolve (`unresolvable`).
        refused_sentinels: Set[str] = set()
        resolved: Dict[str, Optional[str]] = {}
        # A `.dae`'s own size, stated once here — in the
        # same pre-scan pass that already resolves every `uri`, before
        # anything reads its bytes — and read again by the upload loop
        # below instead of stated a second time. Closing this gap is the
        # whole reason it exists: `_extract_dae_texture_references` reads
        # the whole file and parses it to search for `<init_from>` tags, so
        # something has to know how large it is before anything opens it.
        # `DAE_SCAN_MAX_BYTES` is what reads this number now; a per-file
        # upload ceiling used to, and the same 194 MB came back the moment
        # that went — confirmed with a same-bytes `.stl` control run that
        # stayed at baseline while the `.dae` run added ~305 MB of peak RSS.
        sizes: Dict[str, Optional[int]] = {}
        # the mesh-level half of the same bound already given to the
        # `.dae`-internal half. One shared counter, not one per code path —
        # both the ordinary per-mesh loop below *and* the exception guard's
        # own catch-all can each independently push `failed` past the
        # contract's cap (an early exception with thousands of `remaining`
        # items is the identical shape of overflow, just reached a
        # different way), so both route through `record_failure` and draw
        # on the same budget rather than each getting their own.
        mesh_failed_count = 0
        mesh_failure_overflow_reported = False

        def report() -> None:
            # `state` is what tells a receiver "this is the last progress
            # update" apart from "the sync is genuinely over" — done==total
            # after the URDF alone (no meshes requested) means this single
            # call already *is* the terminal frame, not a "running" frame
            # followed by a redundant, identical "finished" one.
            state = "finished" if done >= total else "running"
            self.asset_progress.put_nowait(
                AssetProgress(
                    sync_id=sync_id, done=done, total=total, failed=tuple(failed), state=state
                )
            )

        def record_failure(
            reference: str,
            kind: str,
            details: Optional[Dict[str, int]] = None,
            file_limit: Optional[FileLimit] = None,
        ) -> None:
            # appends to `failed`, respecting `MESH_MAX_FAILED_PER_
            # SYNC`. Once the ceiling is hit, every further failure
            # collapses into one already-added sentinel instead of
            # growing the array — `refused`, not `unresolvable` or
            # `upload_failed`: the items behind the ceiling could be
            # either (some may genuinely not exist, some may just be a
            # transient upload failure), and collapsing them under
            # `unresolvable` would wrongly tell a reconciliation it is
            # safe to drop something that might still be wanted. `refused`
            # claims neither — only that the wire stopped naming them
            # individually, the same honest shape the `.dae`-internal
            # ceiling sentinels already use. A store refusal collapses
            # into this sentinel like any other failure once the ceiling is
            # hit — the sentinel carries no `details`, so those three
            # numbers are lost the same way an unresolvable reference's
            # identity is: the per-sync cap is a size bound on the wire
            # frame, not a promise every individual fact survives it.
            nonlocal mesh_failed_count, mesh_failure_overflow_reported
            if mesh_failed_count < MESH_MAX_FAILED_PER_SYNC:
                failed.append((reference, kind, details, file_limit))
                mesh_failed_count += 1
            elif not mesh_failure_overflow_reported:
                failed.append(
                    (
                        "more than {} mesh-level references failed to resolve "
                        "or upload in this sync — additional failures are not "
                        "listed individually".format(MESH_MAX_FAILED_PER_SYNC),
                        ASSET_FAILURE_KIND_REFUSED,
                        None,
                        None,
                    )
                )
                mesh_failure_overflow_reported = True

        try:
            # --- Pre-scan every requested mesh for `.dae`-
            # internal textures *before* any upload begins, so the first
            # `asset_progress` frame this sync ever sends already carries
            # the true `total` rather than one that grows mid-stream.
            # Every mesh is resolved exactly once here and the result
            # reused below — not re-resolved in the upload loop. Its size
            # is stated exactly once here too — reused
            # by the upload loop below, and read *by this same pass* before
            # a `.dae` is ever opened to search it for internal references.
            #
            # two ceilings, both enforced here,
            # before a single reference is added to `dae_textures` — a
            # `.dae`'s own reference count is hostile input, the same way
            # its internal paths already are — the same reasoning, one hop
            # further in. A file over its own per-file ceiling contributes
            # exactly one sentinel naming *it*, not its references; once
            # the sync-wide ceiling is hit, no further `.dae` in this sync
            # is even parsed for internal references — its own mesh still
            # resolves and uploads normally, only the internal-texture
            # scan stops. Both sentinels carry `resolved_path=None`, so the
            # existing unresolved-reference handling below (a reference
            # lands in `failed`, nothing is uploaded) covers them without
            # any change to the upload loop itself.
            #
            # A re-derivation of the arithmetic: the per-file
            # branch used to increment `sync_reference_count` without ever
            # checking it against `DAE_MAX_INTERNAL_REFERENCES_PER_SYNC`,
            # and never set `sync_budget_exhausted` either — so a sync
            # budget spent entirely on over-large `.dae` files (rather than
            # on many references inside one) was never noticed, and each
            # further such file kept adding its own sentinel unbounded.
            # Reproduced: 5 `.dae` files each over a per-file limit of 3,
            # a sync-wide cap of 2, produced 5 sentinel entries — the exact
            # shape `record_failure` was just built to close one layer out,
            # left open one layer in. `sync_overflow_sentinel` below is now
            # the one place that checks and consumes the sync-wide budget,
            # called both before a new `.dae` is even examined and mid-file
            # when a `.dae` under its own per-file limit still runs the
            # count over — one budget, one chokepoint, not two.
            seen_texture_names: Set[str] = set()
            sync_reference_count = 0
            sync_budget_exhausted = False

            def sync_overflow_sentinel(uri: str) -> Optional[Tuple[str, None]]:
                nonlocal sync_budget_exhausted, sync_reference_count
                sync_budget_exhausted = True
                sentinel = (
                    "this sync's .dae-internal image references "
                    "exceeded the {}-entry sync limit at {} — the "
                    "rest were not enumerated"
                ).format(DAE_MAX_INTERNAL_REFERENCES_PER_SYNC, uri)
                if sentinel in seen_texture_names:
                    return None
                seen_texture_names.add(sentinel)
                refused_sentinels.add(sentinel)
                sync_reference_count += 1
                return sentinel, None

            for uri in meshes:
                path = await loop.run_in_executor(None, self._resolve_package_uri, uri)
                resolved[uri] = path
                if path is not None:
                    sizes[uri] = await loop.run_in_executor(None, self._file_size_or_none, path)
                if path is None or not path.lower().endswith(".dae"):
                    continue
                # `_extract_dae_texture_references` below reads this file
                # whole and parses it; `DAE_SCAN_MAX_BYTES` is what keeps
                # that bounded now that the upload ceiling is gone. One
                # line per oversized file and no more, because this loop
                # visits each `.dae` exactly once per sync. No entry is
                # added to `dae_textures`: "its textures were not looked
                # for" is not a failure of any reference — inventing one
                # would put a name on the wire this sync never determined
                # anything about.
                dae_size = sizes.get(uri)
                if dae_size is not None and dae_size > DAE_SCAN_MAX_BYTES:
                    log.warning(
                        "Not scanning %r for internal textures: %d bytes is over "
                        "the %d-byte scan cap. Textures inside it are not "
                        "discovered; the mesh still uploads",
                        uri,
                        dae_size,
                        DAE_SCAN_MAX_BYTES,
                    )
                    continue
                if sync_budget_exhausted:
                    continue
                if sync_reference_count >= DAE_MAX_INTERNAL_REFERENCES_PER_SYNC:
                    # The budget was exhausted by prior files (whether via
                    # this same check, the per-file branch below, or the
                    # per-reference loop below that) and this `.dae` was
                    # never even examined for its own reference count.
                    entry = sync_overflow_sentinel(uri)
                    if entry is not None:
                        dae_textures[uri] = [entry]
                    continue
                pairs = await loop.run_in_executor(
                    None, self._extract_dae_texture_references, uri, path
                )
                if len(pairs) > DAE_MAX_INTERNAL_REFERENCES_PER_FILE:
                    sentinel = (
                        "{} references too many internal images (>{}) — refused, not enumerated"
                    ).format(uri, DAE_MAX_INTERNAL_REFERENCES_PER_FILE)
                    if sentinel not in seen_texture_names:
                        seen_texture_names.add(sentinel)
                        refused_sentinels.add(sentinel)
                        dae_textures[uri] = [(sentinel, None)]
                        sync_reference_count += 1
                    continue
                # Global dedup across this whole sync, not just within one
                # `.dae`: two sibling mesh files in the same directory
                # commonly share a texture atlas, and their internal
                # references would otherwise normalise to the identical
                # name — one upload and one `total` slot, not two.
                unique_pairs = []
                for name, texture_path in pairs:
                    if name in seen_texture_names:
                        continue
                    if sync_reference_count >= DAE_MAX_INTERNAL_REFERENCES_PER_SYNC:
                        entry = sync_overflow_sentinel(uri)
                        if entry is not None:
                            unique_pairs.append(entry)
                        break
                    seen_texture_names.add(name)
                    unique_pairs.append((name, texture_path))
                    sync_reference_count += 1
                if unique_pairs:
                    dae_textures[uri] = unique_pairs
            total += sum(len(v) for v in dae_textures.values())
            remaining = [URDF_ASSET_NAME]
            for uri in meshes:
                remaining.append(uri)
                remaining.extend(name for name, _ in dae_textures.get(uri, ()))

            if urdf_text is not None:
                urdf_result = await loop.run_in_executor(
                    None,
                    self._upload_asset_bytes,
                    upload_url,
                    token,
                    sync_id,
                    "urdf",
                    URDF_ASSET_NAME,
                    "application/xml",
                    urdf_text.encode("utf-8"),
                )
                if not urdf_result.ok:
                    # Never `unresolvable`: the text exists — it is cached
                    # right here — so whichever way this went, a later sync
                    # stands a real chance of delivering it. `_upload_
                    # failure` tells a store refusal from a transfer that
                    # did not succeed.
                    kind, details, file_limit = _upload_failure(urdf_result)
                    failed.append((URDF_ASSET_NAME, kind, details, file_limit))
            else:
                # An asset_request should not normally arrive with no URDF
                # ever detected (availability reporting tells the cloud one exists at
                # all), but a race — the URDF source was reconfigured away
                # between assets_available and this request landing — is
                # not this method's business to rule out, only to report
                # honestly. Also `upload_failed`: nothing was
                # affirmatively determined absent — a URDF may simply not
                # have arrived yet, which is not the same claim
                # `unresolvable` makes about a workspace file.
                log.warning(
                    "asset_request for sync %r arrived with no URDF cached to send", sync_id
                )
                failed.append((URDF_ASSET_NAME, ASSET_FAILURE_KIND_UPLOAD_FAILED, None, None))
            remaining.pop(0)
            done += 1
            report()

            for uri in meshes:
                path = resolved[uri]
                if path is None:
                    # `_resolve_package_uri` returning `None` means the
                    # reference names nothing this bridge can find, or
                    # escapes its package — permanent, and the only kind a
                    # reconciliation may treat as gone. Routed through
                    # `record_failure`, not appended directly — this is the
                    # mesh-level half of the same array-size bound
                    # already gave `.dae`-internal references.
                    record_failure(uri, ASSET_FAILURE_KIND_UNRESOLVABLE)
                else:
                    # `asset_kind`: whichever XML element this URI
                    # came from — `assets_available.meshes`/`cloud_asset_
                    # request.meshes` carry no kind of their own, so this is
                    # the only place that knows the difference. A URI the
                    # cloud requests that this bridge no longer recognises
                    # as either (the URDF changed between assets_available
                    # and this request landing) defaults to `mesh` — the
                    # prior, only-ever-meshes behaviour, not a new failure
                    # mode. (Named `asset_kind`, not `kind`, so it cannot be
                    # confused with an `ASSET_FAILURE_KIND_*` value below —
                    # two different "kind"s of two different things.)
                    asset_kind = "texture" if uri in texture_uris else "mesh"
                    media_type = mimetypes.guess_type(uri)[0] or "application/octet-stream"
                    # `size` comes from `sizes`, filled by the pre-scan
                    # above, rather than a fresh `stat` here — one `stat`
                    # per mesh, not two. It is the `Content-Length` and
                    # nothing else now: this used to be checked against a
                    # per-file ceiling before `_upload_mesh_file` was even
                    # dispatched, and the store replaced that ceiling with
                    # a number only the cloud can evaluate.
                    size = sizes.get(uri)
                    result = await loop.run_in_executor(
                        None,
                        self._upload_mesh_file,
                        upload_url,
                        token,
                        sync_id,
                        uri,
                        asset_kind,
                        media_type,
                        path,
                        size,
                    )
                    if not result.ok:
                        record_failure(uri, *_upload_failure(result))
                remaining.pop(0)
                done += 1
                report()

                # this mesh's own internal texture references,
                # if it resolved to a `.dae` with any — uploaded right
                # after the mesh itself, before the next requested item,
                # matching the order `remaining` was built in above.
                #
                # `texture_path is None`: the reference was discovered
                # but could not be resolved — contained-but-missing or an
                # escape, and the two are *deliberately* indistinguishable
                # here, same as `_resolve_package_uri` failing anywhere
                # else in this method. Reported the same way any other
                # unresolvable reference is: the name goes in `failed`,
                # nothing is uploaded, nothing about *why* is on the wire.
                # Before this, `_extract_dae_texture_references` silently
                # dropped these instead of returning them — a `.dae` with
                # a typo'd or legitimately-missing internal reference
                # produced a *successful* sync with the surface simply
                # absent, and nothing anywhere named which reference or
                # said why. Structurally identical to the `missing`
                # problem this already existed to fix one
                # layer further in — this reference can never appear in
                # `urdfCompleteness.missing` either, because nothing in
                # the URDF itself ever names it.
                #
                # `texture_path is None` covers two different `kind`s
                # that happen to share a representation in `dae_textures` —
                # an ordinary reference that was attempted and could not be
                # resolved (`unresolvable`), and a ceiling sentinel that was
                # never attempted at all because a ceiling was hit
                # (`refused`). `refused_sentinels` is what tells them apart;
                # nothing else in this tuple's shape does.
                for texture_name, texture_path in dae_textures.get(uri, ()):
                    if texture_path is None:
                        failure_kind = (
                            ASSET_FAILURE_KIND_REFUSED
                            if texture_name in refused_sentinels
                            else ASSET_FAILURE_KIND_UNRESOLVABLE
                        )
                        failed.append((texture_name, failure_kind, None, None))
                    else:
                        # A `.dae`-internal texture is read and uploaded
                        # the same way as a top-level mesh, through the
                        # same `_upload_mesh_file`, and is charged against
                        # the same store — so it is attempted the same way
                        # too, with no local size check in front of it.
                        texture_size = await loop.run_in_executor(
                            None, self._file_size_or_none, texture_path
                        )
                        texture_media_type = (
                            mimetypes.guess_type(texture_name)[0] or "application/octet-stream"
                        )
                        texture_result = await loop.run_in_executor(
                            None,
                            self._upload_mesh_file,
                            upload_url,
                            token,
                            sync_id,
                            texture_name,
                            "texture",
                            texture_media_type,
                            texture_path,
                            texture_size,
                        )
                        if not texture_result.ok:
                            kind, details, file_limit = _upload_failure(texture_result)
                            failed.append((texture_name, kind, details, file_limit))
                    remaining.pop(0)
                    done += 1
                    report()
        except Exception:  # noqa: BLE001 - deliberately broad, see docstring
            log.exception(
                "asset sync %r ended on an unhandled exception — reporting a "
                "terminal frame for everything still unaccounted for (%d of "
                "%d) rather than leaving the cloud's sync waiting on a frame "
                "that will never arrive",
                sync_id,
                len(remaining),
                total,
            )
            # `refused`, chosen deliberately, not the least-considered
            # option. `remaining` at this point is bare names with no record
            # of which stage each was at — not confirmed absent from the
            # workspace (`unresolvable` would tell reconciliation it is safe
            # to drop something that might genuinely still exist), and not
            # confirmed to have had bytes attempted (`upload_failed` would
            # claim an attempt that may never have happened). `refused`'s
            # own meaning — "never attempted, nothing is known to be
            # missing, only unexamined" — is exactly true of an item an
            # aborted sync never reached, the same as it is of a
            # ceiling sentinel.
            #
            # routed through `record_failure`, not a direct `extend` —
            # an exception firing early in a sync with thousands of
            # `remaining` items (a URDF with more meshes than this bridge
            # has ever finished attempting) is the identical overflow risk
            # the mesh loop above already guards against, reached a
            # different way. Sharing `record_failure`'s counter with the
            # ordinary path means the two draw on one combined budget, not
            # two separate ones that could together still exceed the
            # contract's cap.
            for name in remaining:
                record_failure(name, ASSET_FAILURE_KIND_REFUSED)
            done = total
            report()
