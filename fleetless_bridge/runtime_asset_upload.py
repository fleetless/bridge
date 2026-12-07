# SPDX-License-Identifier: Apache-2.0
"""Uploading one asset: the request, its headers, the cloud's refusal and
what it says about the robot's store, and the retry a rate limit asks for."""

from __future__ import annotations

import json
import logging
import time
import urllib.request
from typing import Any, Dict, Optional, Tuple

from fleetless_bridge.runtime_asset_files import AssetFiles
from fleetless_bridge.runtime_assets import _CONTRACTS_CONSTANTS, UploadResult

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


# The header *names* a `POST` to the cloud's per-sync upload URL carries,
# from contracts' `ASSET_UPLOAD_HEADERS` — used in `_upload_asset_bytes`
# below.
ASSET_UPLOAD_HEADERS = _CONTRACTS_CONSTANTS["ASSET_UPLOAD_HEADERS"]


# The robot's whole asset store, read only to be reported. There is no
# per-file ceiling any more: `ASSET_UPLOAD_MAX_BYTES` is gone from the
# contracts, and what a file costs is now charged against this store, which
# only the cloud can evaluate — it knows what the robot's other assets
# already occupy and this process does not. So nothing here compares a size
# against anything; the bridge attempts every file and passes back whatever
# the cloud answers. Vendored rather than typed for the usual reason: a
# limit one side cannot read is two limits again.
ROBOT_ASSET_STORE_BYTES = _CONTRACTS_CONSTANTS["ROBOT_ASSET_STORE_BYTES"]


# How much of a refusal's body is read looking for the store's three
# numbers or the per-file limit. An error body is not a payload — the cloud's is a few hundred
# bytes — and an unbounded `read()` on whatever a proxy decides to return
# is the same shape as the buffering the per-file ceiling existed to
# prevent, one layer over.
ASSET_REFUSAL_BODY_MAX_BYTES = 64 * 1024


# The two statuses that mean "the cloud will not keep these bytes", as
# opposed to "the transfer did not succeed". `409` is the store's own
# refusal, which names its three numbers. `413` is one file over the
# cloud's per-file limit: `file_too_large`, which names that limit and the
# file's size. An older cloud's `413` names nothing. Either way retrying
# it is futile, so it is a refusal, not a transfer failure.
ASSET_REFUSAL_STATUSES = frozenset({409, 413})


# Generous relative to a mesh file's realistic size (tens of MB is not
# unusual for a detailed collision mesh) — this only has to rule out a
# genuinely hung upload, not compete with normal transfer time on a slow
# link.
ASSET_UPLOAD_TIMEOUT_S = 60.0


# A single item's own retry ceiling for `429 rate_limited` — not
# a network-timeout retry, only this one status. Bounded because a sync
# that never ends is exactly what this ceiling exists to rule out; generous
# relative to what the production rate limiter ever actually demands.
# `retry_after_ms` is bounded by the bucket's own refill interval
# (`TokenBucketRateLimiter.check`'s own formula in the cloud:
# `Math.max(0, this.refillMs - (now - bucket.lastRefillAt))`), and this
# bridge uploads sequentially — one item drains, the next either finds a
# token waiting or refills within one more interval. 200 meshes measured
# draining in 85s wall time against the real bucket (capacity 30, refill
# 500ms); this ceiling is not expected to be reached in practice.
ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES = 10


# What this bridge waits if a `429` body cannot be read as
# `{"details": {"retry_after_ms": ...}}` at all — malformed JSON, a missing
# field, anything that would otherwise make this raise. A short, fixed
# fallback rather than giving up immediately: the refusal itself is real
# even when its details are not, and the cloud's own bucket will have
# moved on well before this elapses either way.
ASSET_UPLOAD_RATE_LIMIT_FALLBACK_WAIT_S = 0.5


class AssetUploads:
    """Static helpers that upload one asset and read the cloud's answer."""

    @staticmethod
    def _upload_mesh_file(
        upload_url: str,
        token: str,
        sync_id: str,
        uri: str,
        kind: str,
        media_type: str,
        path: str,
        size: Optional[int] = None,
    ) -> UploadResult:
        """Uploads `path` **streamed**, not read into memory first — always
        run via `run_in_executor`, never on the asyncio
        thread, same as before. `size` is normally already known: the
        caller (`_run_asset_sync`) stated the file for the `Content-Length`
        immediately before this call, and passing that number through
        avoids a second `stat`. `None` re-derives it here (a standalone
        caller, or the narrow race where the caller's own stat failed and fell
        through to attempt the upload anyway) — see `_upload_asset_stream`
        for what happens if *that* stat also fails.

        A plain `open()`ed file handed to `urllib.request.Request` as
        `data` does **not** get its `Content-Length` auto-computed the way
        `bytes` does — sent with no explicit header, the client streamed the
        body anyway while the
        server, seeing `Content-Length: 0`, read nothing and moved on,
        producing a `BrokenPipeError` on a real loopback round-trip. A
        60 MB file read into memory first measured 76.8 MB of peak RSS;
        streamed with an explicit `Content-Length`, 19.5 MB — accounted for
        by the rest of the process, not by this upload.

        A file that vanished or became unreadable between
        `_resolve_package_uri` confirming it and this call (a real, if
        narrow, race — nothing holds a lock on the workspace between the
        two) fails the same honest way an upload failure does: this URI in
        `failed`, not an unhandled exception on a background thread.

        `kind`: `'mesh'` or `'texture'`, the caller's own
        classification — this function resolves and uploads bytes, it does
        not know or care which XML element `uri` came from."""
        if size is None:
            size = AssetFiles._file_size_or_none(path)
            if size is None:
                log.exception("Could not stat resolved mesh file %r for %r", path, uri)
                return UploadResult(False)
        return AssetUploads._upload_asset_stream(
            upload_url, token, sync_id, kind, uri, media_type, path, size
        )

    @staticmethod
    def _refused(name: str, exc: "urllib.error.HTTPError") -> UploadResult:
        """A refusal from the cloud (`ASSET_REFUSAL_STATUSES`), logged and
        classified.

        Its own branch rather than a line in each caller because both
        uploaders have to say the same thing about it, and because neither
        status is a transfer failure: the cloud declined to keep these
        bytes, and telling a reconciliation to retry would mean retrying
        forever for a file that can never fit.

        `file_too_large` (`413`) is one file over the cloud's per-file limit.
        It is logged with that limit and carries the cloud's numbers in
        `file_limit`. `details` remains reserved for store refusals."""
        body = AssetUploads._refusal_body(exc)
        if exc.code == 413:
            limit = AssetUploads._file_limit(body)
            if limit is not None:
                max_bytes, size_bytes = limit
                if size_bytes is None:
                    log.warning(
                        "Asset upload for %r refused: it is over the cloud's %d-byte "
                        "limit for one file. Nothing about retrying changes that",
                        name,
                        max_bytes,
                    )
                else:
                    log.warning(
                        "Asset upload for %r refused: %d bytes is over the cloud's "
                        "%d-byte limit for one file. Nothing about retrying changes that",
                        name,
                        size_bytes,
                        max_bytes,
                    )
                return UploadResult(
                    False,
                    refused=True,
                    file_limit={
                        "max_bytes": max_bytes,
                        "size_bytes": size_bytes,
                    },
                )
            log.warning(
                "Asset upload for %r refused: the cloud would not accept a "
                "body that large. Nothing about retrying changes that",
                name,
            )
            return UploadResult(False, refused=True)
        details = AssetUploads._store_numbers(body)
        if details is None:
            log.warning(
                "Asset upload for %r refused (HTTP %d): the refusal did not "
                "say how much of the robot's asset store is left",
                name,
                exc.code,
            )
        else:
            log.warning(
                "Asset upload for %r refused: %d bytes does not fit the "
                "robot's %d-byte asset store, %d of which is in use",
                name,
                details["size_bytes"],
                details["store_bytes"],
                details["used_bytes"],
            )
        return UploadResult(False, refused=True, details=details)

    @staticmethod
    def _refusal_body(exc: "urllib.error.HTTPError") -> Optional[Dict[str, Any]]:
        """A refusal's JSON object body, or `None` when it is not one.

        Read once, bounded (`ASSET_REFUSAL_BODY_MAX_BYTES`), because an
        error body is not a payload and an unbounded `read()` on one is the
        same mistake the per-file ceiling existed to prevent. Read once in
        total because the body can be read only once, and two readers each
        want a different part of it."""
        try:
            raw = exc.read(ASSET_REFUSAL_BODY_MAX_BYTES + 1)
            if len(raw) > ASSET_REFUSAL_BODY_MAX_BYTES:
                return None
            body = json.loads(raw.decode("utf-8"))
        except Exception:  # noqa: BLE001 - any unreadable body means "it did not say"
            return None
        return body if isinstance(body, dict) else None

    @staticmethod
    def _store_refusal_details(exc: "urllib.error.HTTPError") -> Optional[Dict[str, int]]:
        """The cloud's `{store_bytes, used_bytes, size_bytes}` out of a
        `409`'s body, or `None` when it does not say. See `_store_numbers`."""
        return AssetUploads._store_numbers(AssetUploads._refusal_body(exc))

    @staticmethod
    def _store_numbers(body: Optional[Dict[str, Any]]) -> Optional[Dict[str, int]]:
        """The cloud's `{store_bytes, used_bytes, size_bytes}` out of a
        parsed refusal body, or `None` when it does not say.

        Read, not derived: this process cannot know what the robot's other
        assets already occupy, which is the whole reason the cap moved to
        the cloud. So every shape this cannot read — an older cloud, a
        proxy's error page, a body too large to be one of these — comes
        back `None`, and `UploadResult` still reports `refused`.

        All three keys or none: a partial `details` would satisfy neither
        the contract nor a reader, and two thirds of an answer is worse
        than admitting there is none."""
        details = body.get("details") if body is not None else None
        if not isinstance(details, dict):
            return None
        numbers = {}
        for key in ("store_bytes", "used_bytes", "size_bytes"):
            value = details.get(key)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                return None
            numbers[key] = value
        return numbers

    @staticmethod
    def _file_limit(body: Optional[Dict[str, Any]]) -> Optional[Tuple[int, Optional[int]]]:
        """`(max_bytes, size_bytes)` out of a `file_too_large` body, or `None`.

        Read from the body, not from a vendored constant: the cloud is what
        enforces the limit, and its answer names it. A `max_bytes` that is
        outside the contract's positive safe-integer range makes the whole
        answer unreadable, so the caller falls back to the bare-413 sentence.
        A `size_bytes` outside that range reads as unknown, which is what
        the cloud sends as `null` when the body limit stopped an upload
        with no size announced."""
        if body is None or body.get("code") != "file_too_large":
            return None
        details = body.get("details")
        if not isinstance(details, dict):
            return None
        max_bytes = details.get("max_bytes")
        if (
            not isinstance(max_bytes, int)
            or isinstance(max_bytes, bool)
            or not 0 < max_bytes <= (1 << 53) - 1
        ):
            return None
        size_bytes = details.get("size_bytes")
        if (
            not isinstance(size_bytes, int)
            or isinstance(size_bytes, bool)
            or not 0 < size_bytes <= (1 << 53) - 1
        ):
            size_bytes = None
        return max_bytes, size_bytes

    @staticmethod
    def _asset_upload_headers(
        token: str, sync_id: str, kind: str, name: str, media_type: str, size: int
    ) -> Dict[str, str]:
        """Builds the header dict shared by `_upload_asset_bytes` and
        `_upload_asset_stream` — everything both need except `data` itself
        and (for the stream variant) `Content-Length`, which each caller
        adds on top since only one of the two needs it stated explicitly.

        **`size` is announced, not only sent.** It is the same number as
        `Content-Length`, and it is here as well because the two are read
        at different moments: the cloud weighs this header against its
        per-file limit *before* it accepts a body, and refuses a file over
        it with `413 file_too_large`, naming the limit and the size. The
        store is weighed only after the body arrived, and a file that does
        not fit it is refused with a `409` naming the store's three numbers.
        Without the header the per-file limit is not weighed early, and the
        server's body limit is what stops such a file; its answer can then
        name the limit but not the size. Both callers already know the
        number, so neither pays a `stat` for it.

        Header names from `ASSET_UPLOAD_HEADERS` (vendored from the wire
        contracts' own `constants.json`), not hand-typed and not from
        a message — that constant's own docstring exists because "the
        bridge and the cloud agreed on one in conversation" is exactly
        the thing that drifts, and this package has been bitten by that
        shape before (the `x-fleetless-*` CORS gap, the three-repos-
        agreeing-about-a-payload-none-of-them-exchanged). `urllib.request.
        Request` sends `Key.capitalize()` regardless of the case used
        here — HTTP headers are case-insensitive on the wire either way.

        **Fixed rather than deferred**, and redesigned once already — the
        second header is the point, not an implementation detail.** The first
        version overloaded `name`
        itself: percent-encode on the way out, `decodeURIComponent` on the
        way in. The flaw is in the *contract*, not
        the code: `decodeURIComponent` is the identity for any string with
        no `%` in it, so an older bridge (sending a raw name) and a newer
        store (always decoding) would have agreed **by luck** — right up
        until a name genuinely contained `%2f`, which the store would then
        silently turn into a `/`. A wire change whose breakage is
        invisible in the common case and silent in the rare one is worse
        than either failure alone.

        So `name` keeps meaning exactly what it always meant, and a
        **second** header — `ASSET_UPLOAD_HEADERS['nameEncoded']` — carries
        the percent-encoded UTF-8 form, always sent alongside it. No value
        is ever ambiguous about which encoding it is in; a store that has
        not been taught about `nameEncoded` keeps working off `name`
        exactly as before. `urllib.parse.quote(name, safe='')` matches
        `encodeURIComponent` byte for byte (verified: identical output for
        a CJK name).

        `http.client.HTTPConnection.putheader` encodes every header value
        as Latin-1, so `name` itself must stay Latin-1-safe even when the
        real name is not — this is the one place the two headers are
        allowed to disagree, so it is worth saying plainly what `name`
        carries when they do: `name.encode('latin-1', errors='replace')`,
        a lossy best-effort (`?` for anything outside Latin-1) rather than
        an empty or truncated string, so an older consumer reading `name`
        alone still gets something legible and matchable to a workspace
        file, just not an exact one. `nameEncoded` is always the truth.

        Raises `UnicodeError` only for whatever this function has not been
        asked to encode (`media_type` is not, on the reasoning that a
        non-ASCII MIME type is not a real case worth widening the wire
        for) — both callers keep the guard around their own call to
        this, as a backstop for exactly that."""
        try:
            name.encode("latin-1")
            safe_name = name
        except UnicodeEncodeError:
            safe_name = name.encode("latin-1", errors="replace").decode("latin-1")
        return {
            "authorization": "Bearer {}".format(token),
            "content-type": media_type,
            ASSET_UPLOAD_HEADERS["kind"]: kind,
            ASSET_UPLOAD_HEADERS["name"]: safe_name,
            # Percent-encoded — `encodeURIComponent`'s exact
            # counterpart, not a hand-rolled scheme; see the docstring.
            ASSET_UPLOAD_HEADERS["nameEncoded"]: urllib.parse.quote(name, safe=""),
            ASSET_UPLOAD_HEADERS["syncId"]: sync_id,
            ASSET_UPLOAD_HEADERS["size"]: str(size),
        }

    @staticmethod
    def _upload_asset_bytes(
        upload_url: str,
        token: str,
        sync_id: str,
        kind: str,
        name: str,
        media_type: str,
        data: bytes,
    ) -> UploadResult:
        """One `POST` to the cloud's per-sync `upload_url`, the robot's
        credential for this sync in `Authorization: Bearer` (never a signed
        URL, never a query-string token — the one authorization model).
        Always called via `run_in_executor`, never
        directly on the asyncio thread: `urllib.request` is blocking, same
        reasoning as `camera_sources.py`'s MJPEG adapter, which is also
        where this package's `urllib` precedent lives (no new HTTP
        dependency for a bridge that already has one working, blocking
        client).

        `data` is bytes, whole and in memory — the right shape for the
        URDF text (already cached in memory regardless does not check
        it — see `_run_asset_sync`'s own reasoning) but not for a mesh or
        texture file; see `_upload_asset_stream` for that path, added
        alongside this one rather than in place of it.

        Returns `True` on any 2xx, `False` on anything else — a non-2xx
        status (other than a retried-and-exhausted `429`, see below), a
        timeout, a connection failure, or `name`/`media_type` containing
        a character `http.client` cannot put in a header (see
        `_asset_upload_headers`). Every failure reason collapses to the
        same `failed` entry on the wire; this function's job is only to
        try and report whether it worked, not to explain why it did not
        (the log line is for a human looking at this process, not for the
        cloud).

        A `429 rate_limited` is retried, not treated as an
        ordinary failure. The cloud's refusal carries `retry_after_ms`
        (`rateLimitDetails`, contracts) — this waits exactly that long and
        retries the identical request, up to
        `ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES` times. A URDF with more
        meshes than the bucket's burst capacity must still sync completely
        completely, not report resolvable meshes as missing because the
        bucket happened to be empty when this bridge got to them.
        Deliberately **not** applied to a timeout or connection failure —
        only a `429` — so a genuinely unreachable cloud still fails within
        `ASSET_UPLOAD_TIMEOUT_S`, unchanged: a retry-on-timeout would
        compound a 60s wait with a further retry sleep on top of it,
        widening the gap between `asset_progress` frames for no benefit
        (an unreachable cloud does not become reachable by waiting a
        fraction of a second, the way an emptied token bucket does)."""
        headers = AssetUploads._asset_upload_headers(
            token, sync_id, kind, name, media_type, len(data)
        )
        request = urllib.request.Request(upload_url, data=data, method="POST", headers=headers)
        # `request` (bytes `data`, not a stream) is safe to hand to
        # `urlopen` more than once — nothing here consumes it. Contrast
        # `_upload_asset_stream`, which cannot reuse one `Request` this way.
        for attempt in range(ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES + 1):
            try:
                with urllib.request.urlopen(request, timeout=ASSET_UPLOAD_TIMEOUT_S) as response:
                    return UploadResult(200 <= response.status < 300)
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt < ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES:
                    wait_s = AssetUploads._rate_limit_retry_wait_s(exc)
                    log.info(
                        "Asset upload for %r rate-limited (attempt %d/%d) — "
                        "waiting %.3fs before retrying",
                        name,
                        attempt + 1,
                        ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES,
                        wait_s,
                    )
                    time.sleep(wait_s)
                    continue
                if exc.code == 429:
                    log.warning(
                        "Asset upload for %r still rate-limited after %d retries — giving up",
                        name,
                        ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES,
                    )
                    return UploadResult(False)
                if exc.code in ASSET_REFUSAL_STATUSES:
                    return AssetUploads._refused(name, exc)
                log.warning("Asset upload for %r failed: HTTP %d", name, exc.code)
                return UploadResult(False)
            except urllib.error.URLError as exc:
                log.warning("Asset upload for %r failed: %s", name, exc.reason)
                return UploadResult(False)
            except UnicodeError as exc:
                # `http.client` can't put this name (or
                # media_type) in a header at all — not a network failure
                # and not worth retrying, since the same name will fail
                # the same way every time. `%r` in the log line is safe
                # regardless: `repr()` on a str never touches Latin-1.
                log.warning(
                    "Asset upload for %r failed: name is not representable in a header (%s)",
                    name,
                    exc,
                )
                return UploadResult(False)
        return UploadResult(False)  # unreachable — the loop above always returns

    @staticmethod
    def _upload_asset_stream(
        upload_url: str,
        token: str,
        sync_id: str,
        kind: str,
        name: str,
        media_type: str,
        path: str,
        size: int,
    ) -> UploadResult:
        """`_upload_asset_bytes`'s counterpart for a file already on disk
        — a mesh or `.dae`-internal texture, streamed rather than
               read into memory first. Same status-code contract, same retry
               policy, same headers (`_asset_upload_headers`); this differs
               from `_upload_asset_bytes` in exactly two ways, both forced by
               measurement rather than assumption:

               1. **`Content-Length` must be set explicitly.** `bytes` gets its
                  length computed automatically by `urllib.request`; a plain file
                  object does not — measured (2026-08-19): with no explicit
                  header, the client streamed the body anyway while the server
                  (seeing `Content-Length: 0`) read nothing and closed, producing
                  a `BrokenPipeError` on an ordinary loopback round-trip. `size`
                  is a parameter rather than re-derived here because the caller
                  (`_upload_mesh_file`) already holds it for the same
                  `Content-Length` — one `stat`, not two. It is also the announced
                  size (`_asset_upload_headers`), so the header the cloud weighs
                  and the body it then reads cannot disagree.

               2. **The file is reopened for every retry attempt, never reused.**
                  `_upload_asset_bytes`'s own comment about handing one `Request`
                  to `urlopen` more than once does not hold for a stream: HTTP
                  sends the whole body before any response — including a `429` —
                  is read, so by the time a retry decision is made the file's
                  cursor is already at EOF. Retrying the same
                  already-drained file object sent zero bytes against a
                  `Content-Length` that still claimed the original size, and the
                  server hung reading a body that would never arrive, until the
                  client's own timeout fired — the exact "sync that never ends"
                  shape `_run_asset_sync` exists to rule out, reintroduced one
                  layer in. Reopening fresh each attempt (rather than seeking one
                  handle back to 0) needs no state carried between iterations and
                  cannot forget the rewind."""
        headers = dict(
            AssetUploads._asset_upload_headers(token, sync_id, kind, name, media_type, size)
        )
        headers["Content-Length"] = str(size)
        for attempt in range(ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES + 1):
            try:
                with open(path, "rb") as handle:
                    request = urllib.request.Request(
                        upload_url, data=handle, method="POST", headers=headers
                    )
                    with urllib.request.urlopen(
                        request, timeout=ASSET_UPLOAD_TIMEOUT_S
                    ) as response:
                        return UploadResult(200 <= response.status < 300)
            except urllib.error.HTTPError as exc:
                if exc.code == 429 and attempt < ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES:
                    wait_s = AssetUploads._rate_limit_retry_wait_s(exc)
                    log.info(
                        "Asset upload for %r rate-limited (attempt %d/%d) — "
                        "waiting %.3fs before retrying",
                        name,
                        attempt + 1,
                        ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES,
                        wait_s,
                    )
                    time.sleep(wait_s)
                    continue
                if exc.code == 429:
                    log.warning(
                        "Asset upload for %r still rate-limited after %d retries — giving up",
                        name,
                        ASSET_UPLOAD_RATE_LIMIT_MAX_RETRIES,
                    )
                    return UploadResult(False)
                if exc.code in ASSET_REFUSAL_STATUSES:
                    return AssetUploads._refused(name, exc)
                log.warning("Asset upload for %r failed: HTTP %d", name, exc.code)
                return UploadResult(False)
            except urllib.error.URLError as exc:
                log.warning("Asset upload for %r failed: %s", name, exc.reason)
                return UploadResult(False)
            except UnicodeError as exc:
                # same guard as `_upload_asset_bytes` —
                # see `_asset_upload_headers`.
                log.warning(
                    "Asset upload for %r failed: name is not representable in a header (%s)",
                    name,
                    exc,
                )
                return UploadResult(False)
            except OSError:
                # `open()` itself failing — the file vanished or became
                # unreadable since `_resolve_package_uri` confirmed it, the
                # same narrow race `_upload_mesh_file` already documents,
                # just possibly hit again on a later retry attempt rather
                # than only the first. Caught last and deliberately: both
                # `urllib.error.URLError` and its `HTTPError` subclass are
                # themselves `OSError` subclasses, so this clause only ever
                # sees what the two more specific ones above did not.
                log.exception("Could not open resolved asset file %r for %r", path, name)
                return UploadResult(False)
        return UploadResult(False)  # unreachable — the loop above always returns

    @staticmethod
    def _rate_limit_retry_wait_s(exc: "urllib.error.HTTPError") -> float:
        """Reads `retry_after_ms` off a `429`'s JSON body
        (`rateLimitDetails`, contracts: `{"code": "rate_limited", ...,
        "details": {"retry_after_ms": N}}`) — falls back to
        `ASSET_UPLOAD_RATE_LIMIT_FALLBACK_WAIT_S` for anything that is not
        exactly that shape (malformed JSON, a missing field, a body that
        is not JSON at all), so a cloud response this bridge cannot parse
        still produces a bounded wait rather than raising. The refusal
        itself is real even when its details are not."""
        try:
            body = json.loads(exc.read().decode("utf-8"))
            return max(0.0, float(body["details"]["retry_after_ms"]) / 1000.0)
        except Exception:  # noqa: BLE001 - deliberately tolerant, see docstring
            return ASSET_UPLOAD_RATE_LIMIT_FALLBACK_WAIT_S
