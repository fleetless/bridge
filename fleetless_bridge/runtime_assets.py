# SPDX-License-Identifier: Apache-2.0
"""What an asset upload came to, and the asset frames that report a sync.

``ros_runtime`` re-imports every name here, so code that imports them from there
keeps working."""

from __future__ import annotations

import json
import pathlib
from dataclasses import dataclass
from typing import Dict, NamedTuple, Optional, Tuple

from fleetless_bridge.protocol import AssetFailureTuple, FileLimit

# Vendored from the wire contracts' own `constants.json` — not
# hand-copied as Python literals under a comment naming the TypeScript
# constant, which is the drift those constants exist to prevent, surviving
# in the one repo that could not import them (`URDF_ASSET_NAME` and
# `ASSET_UPLOAD_HEADERS` used to be exactly that). `test_contracts_sync.py`
# compares this file byte-for-byte against the wire contracts' own copy
# whenever `$FLEETLESS_CONTRACTS_DIR` names one, the same guard already used
# for the vendored wire schemas. Nothing is inferred from a directory that
# happens to sit next to this checkout: with the variable unset the
# comparison skips, and `run-tests.sh` says out loud that it did.
with (pathlib.Path(__file__).parent / "contracts_constants.json").open() as _f:
    _CONTRACTS_CONSTANTS = json.load(_f)


class UploadResult(NamedTuple):
    """What one asset upload came to — a bool would not carry it any more.

    `ok` is the only thing most callers read. The other two exist because
    the per-robot store made *why* an upload did not happen a fact the
    bridge has to relay rather than derive: `refused` marks a `409`, which
    means the bytes were never stored, and `details` carries the cloud's
    own `{store_bytes, used_bytes, size_bytes}` when it said so in terms
    this bridge could read.

    `refused=True` with `details=None` is a real and expected combination:
    a `409` whose body is not that shape — an older cloud, a proxy's error
    page — still means "never stored", and reporting it as a transfer
    failure would tell a reconciliation to retry something that will be
    refused again. Filling in numbers to avoid the empty case would be
    inventing them; the contract allows a bare `refused` for exactly this.
    A readable `413 file_too_large` uses `file_limit` for the cloud's
    per-file numbers; `details` still carries only store numbers.
    """

    ok: bool
    refused: bool = False
    details: Optional[Dict[str, int]] = None
    file_limit: Optional[FileLimit] = None


@dataclass(frozen=True)
class AssetsAvailable:
    """One outgoing `bridgeAssetsAvailable` — see
    `protocol.bridge_assets_available_message` for the wire shape this
    becomes. **Availability only, nothing transferred** — the cloud's own
    explicit `asset_request` is what moves bytes.

    Queued from two places, deliberately not merged into one: `RosRuntime.
    _on_robot_description` queues one on a *change* in `DEFAULT_URDF_TOPIC`'s
    content (deduped by hash, not once per message the topic happens to
    redeliver), and `RosRuntime.report_current_urdf_availability` queues a
    restatement of whatever is currently cached once per *connection* —
    same split `report_current_camera_health` uses for camera state, and
    for the same reason: a change the ROS graph produces and a fact the
    cloud needs re-told on reconnect are different events, even when they
    carry the same payload.

    `meshes` carries **every** `package://` URI the URDF references,
    verbatim and unresolved — including ones this bridge cannot find in its
    workspace (contracts' own reasoning: reporting only the resolvable ones
    would make an incomplete workspace look like a complete robot)."""

    urdf: bool
    meshes: Tuple[str, ...]


@dataclass(frozen=True)
class AssetProgress:
    """One outgoing `bridgeAssetProgress` — see
    `protocol.bridge_asset_progress_message` for the wire shape. `failed`
    is cumulative as of *this* frame, not just this frame's own newly-failed
    URI — each frame is a self-consistent snapshot of the whole sync so
    far, not a delta a receiver has to fold together correctly itself.

    `failed` entries are `(reference, kind, details, file_limit)` entries, not bare
    strings — `kind` is one of the `ASSET_FAILURE_KIND_*` constants in
    `protocol.py`, and `details` is non-`None` on exactly one case: an
    `ASSET_FAILURE_KIND_REFUSED` entry the robot's asset store had no room
    for, carrying the cloud's own `{"store_bytes", "used_bytes",
    "size_bytes"}`. `file_limit` carries only a readable Cloud 413 limit.
    Six producers used to write three different facts into
    a flat list of strings indistinguishably; see `_run_asset_sync`'s own
    call sites for which producer emits which kind and why.

    `state='refused_busy'` is the bridge's own single-flight backstop: the
    cloud owns refusing a concurrent sync primarily, but a request that
    slips past it anyway needs an honest
    answer, not silence or a `failed` list that overloads "did not resolve"
    with "was never attempted"."""

    sync_id: str
    done: int
    total: int
    failed: Tuple[AssetFailureTuple, ...]
    state: str
