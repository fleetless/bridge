# SPDX-License-Identifier: Apache-2.0
"""Package files for the asset sync: resolving a `package://` URI to a
file inside its package, and the textures a `.dae` mesh names."""

from __future__ import annotations

import logging
import os
import posixpath
from typing import Dict, List, Optional, Tuple

import defusedxml.ElementTree as ElementTree
from ament_index_python.packages import PackageNotFoundError, get_package_share_directory
from defusedxml import DefusedXmlException

# The runtime's logger, not one named after this module: these lines have
# always been written as `fleetless_bridge.ros_runtime`, the name the robot's
# log shows and its filters match.
log = logging.getLogger("fleetless_bridge.ros_runtime")


class AssetFiles:
    """Static helpers that find package files and the textures a mesh names."""

    @staticmethod
    def _resolve_package_uri(uri: str) -> Optional[str]:
        """Resolves a `package://pkg/relative/path` URI to an absolute
        filesystem path in this workspace, or `None` if it cannot be — the package does not
        exist, the file inside it does not, the URI itself is malformed, or
        (below) the path climbs out of the package's own share directory.
        Never raises: every caller of this is building a `failed` list, not
        a traceback, and an unresolvable URI is an expected, not
        exceptional, outcome of an incomplete workspace — a hostile one
        included, on purpose (see the containment check below).

        **Security (reproduced): `/robot_description` is ROS
        graph input, same reasoning `_extract_mesh_uris`' `defusedxml` choice
        already states — anything with publish access to this domain can
        put a message on it, so a `package://` URI is not first-party data
        either.** `relative_path` used to be joined onto the share directory
        and read with no check that the result stayed inside it:
        `package://ament_index_python/../../../../../etc/passwd` resolves
        `ament_index_python`'s real share directory, then climbs out of it
        with `../../../../../etc/passwd`, and the bridge dutifully read and
        uploaded `/etc/passwd` into the org's asset store — arbitrary file
        read on the robot, reachable by anything that can publish one topic,
        landing in a store anyone with the `assets` capability can read.
        Reproduced directly in the dev container: resolved path escaped, first line of
        `/etc/passwd` uploaded.

        The fix: resolve both the share directory and the candidate path
        through `os.path.realpath` (collapsing `..` and any symlink) and
        require the result to stay inside the share directory. A URI that
        escapes is rejected the same way as any other unresolvable one —
        `None`, landing in `failed` exactly like a typo'd package name —
        deliberately indistinguishable on the wire: a resolver that fails
        differently for hostile input tells an attacker they found
        something."""
        package_name, relative_path = AssetFiles._split_package_uri(uri)
        if package_name is None:
            return None
        return AssetFiles._resolve_within_package(package_name, relative_path)

    @staticmethod
    def _split_package_uri(uri: str) -> Tuple[Optional[str], Optional[str]]:
        """`package://pkg/relative/path` -> `("pkg", "relative/path")`, or
        `(None, None)` if `uri` is not a well-formed `package://` URI at
        all. Factored out of `_resolve_package_uri` so the naming logic
        (which needs a `.dae` URI's own `package_name` and relative path,
        not a resolved filesystem path) can parse the identical shape
        without re-deriving the rules for what counts as malformed."""
        if not uri.startswith("package://"):
            return None, None
        rest = uri[len("package://") :]
        if "/" not in rest:
            return None, None
        package_name, relative_path = rest.split("/", 1)
        if not package_name or not relative_path:
            return None, None
        return package_name, relative_path

    @staticmethod
    def _resolve_within_package(package_name: str, relative_path: str) -> Optional[str]:
        """The containment check itself, factored out so
        there is exactly one copy of it rather than a security-critical
        check reimplemented per caller. `_resolve_package_uri` above calls
        this with a `package://` URI's own `relative_path`; the `.dae`
        texture walk calls it a second way — an `<init_from>` reference, already
        joined against the `.dae`'s own directory *within the package*
        (never against the filesystem directly), so the same "must stay
        inside this package's share directory" rule applies to both
        without the second caller re-deriving it.

        `None` if the package does not exist, the file inside it does not,
        or the resolved path climbs out of the package's own share
        directory — see `_resolve_package_uri`'s own docstring for the
        traversal this closes and why an escape must fail identically to
        an ordinary unresolvable path rather than distinguishably."""
        try:
            share_dir = get_package_share_directory(package_name)
        except PackageNotFoundError:
            return None
        # **Lexical containment, deliberately NOT `realpath`, and the
        # difference is the whole of this comment.**
        #
        # The check this replaces resolved the candidate with
        # `os.path.realpath` and required the *physical* result to stay
        # inside the share directory. That closes the `..` traversal — and
        # it also rejects every mesh on any workspace built
        # with `colcon build --symlink-install`, which is the standard ROS
        # development workflow: colcon installs each file as a **symlink
        # back into the source tree**, so `realpath` of a perfectly ordinary
        # mesh lands in `<ws>/src/<pkg>/...` and fails containment against
        # `<ws>/install/<pkg>/share/<pkg>`.
        #
        # Seen on a real robot, and the failure is the worst shape
        # available: `os.path.isfile` is True, the bytes are readable, and
        # the reference is reported as `unresolvable` — which the console
        # renders as *"not found in the robot's workspace. Add these to the
        # robot's workspace, then sync again."* Ten meshes that were in the
        # workspace, named individually, with a remedy that cannot work
        # because the premise is false. **A false cause in exactly the field
        # built to end false causes.**
        # `normpath` collapses `..` without following symlinks, so every
        # traversal test still fails closed: a URI climbing out with
        # `../` lands outside `base` lexically and is rejected, and an
        # absolute `relative_path` is rejected because `join` discards
        # `base` and the result cannot start with it.
        #
        # **The residual, stated rather than implied away:** a symlink
        # *inside* an installed package that points outside it is now
        # followed. That is a different trust level from the one this check
        # exists for — the untrusted input here is the URI string arriving
        # on `/robot_description`, which anything with publish access can
        # set; the contents of an installed package are put there by whoever
        # provisions the robot. Closing that too would mean rejecting
        # `--symlink-install`, i.e. rejecting the normal case to defend
        # against an attacker who already has write access to the
        # workspace.
        base = os.path.normpath(share_dir)
        candidate = os.path.normpath(os.path.join(base, relative_path))
        if candidate != base and not candidate.startswith(base + os.sep):
            return None
        if not os.path.isfile(candidate):
            return None
        return candidate

    @staticmethod
    def _local_tag(tag: str) -> str:
        """Strips a `{namespace}` prefix off an ElementTree tag name.
        COLLADA (`.dae`) files carry a default `xmlns`, so every element's
        `.tag` arrives as `{http://www.collada.org/2005/11/COLLADASchema}
        init_from` rather than the bare `init_from` a namespace-free URDF
        gives `_extract_mesh_uris`. Matching on the local name only is
        deliberate: pinning the exact schema URI would break on the
        handful of COLLADA schema versions actually in the wild for no
        benefit — nothing else in this element's meaning depends on it."""
        return tag.rsplit("}", 1)[-1] if "}" in tag else tag

    @staticmethod
    def _extract_dae_texture_references(
        dae_uri: str, dae_path: str
    ) -> List[Tuple[str, Optional[str]]]:
        """Every image a `.dae` references internally via `<init_from>` — at any nesting
        depth (`root.iter()`, matching `local_tag == 'init_from'`, the
        same any-depth reasoning the `<mesh>`/`<texture>` walk already
        uses), not only directly under `<library_images>/<image>`.

        Returns `(name, resolved_path)` pairs, already named per the
        contracts rule (`asset.name`'s own doc comment):

            name = the .dae's package:// URI, directory part,
                   joined with the internal reference, normalized

        so `package://my_robot_description/meshes/arm.dae` referencing
        `textures/skin.png` names the result
        `package://my_robot_description/meshes/textures/skin.png`. Computed as
        a plain relative-path join+normalize (`posixpath`, not
        `os.path` — a `package://` URI's path is always `/`-separated
        regardless of this process's own OS) *before* the containment
        check runs, so the two agree by construction: the same
        `texture_relative_path` both names the asset and is what gets
        resolved against the package's share directory.

        **`resolved_path` is `None` for a reference this bridge could not
        deliver — contained-but-missing (a typo, a file genuinely absent
        from the workspace) or an escape, and the two are deliberately
        indistinguishable here, exactly as `_resolve_within_package`
        already makes them for a `package://` URI anywhere else in this
        class.** The name is still returned: naming is a string
        computation with no filesystem information in it, so returning it
        leaks nothing a hostile `/robot_description` did not already put
        there itself, and the caller (`_run_asset_sync`) reports it in
        `failed` the same way any other unresolvable reference already
        is. This used to drop these entirely — a `.dae` with a typo'd
        internal reference produced a **successful** sync with the
        surface silently absent, and nothing anywhere named which
        reference or said why, because such a reference can never appear
        in `urdfCompleteness.missing` either — nothing in the URDF itself
        ever names it (the attack on this same parser; the fix keeps the containment check exactly as it
        was — refused, not renamed — and stops it being silent about
        *that* on top of silent about *why*).

        Deduplicated within this one `.dae` (first-seen order, same
        reasoning `_extract_mesh_uris` already applies at the URDF
        level — a texture atlas, or a typo, is commonly repeated across
        several materials in one file). Never raises: a malformed
        `.dae`, one with no `<init_from>` at all, or a reference carrying
        its own URI scheme (`file://`, `http://`, `data:`, ...) — not a
        package-relative path, and skipped entirely rather than reported
        as unresolved (a `data:` URI in particular is already fully
        self-contained; there is nothing to sync and nothing missing) —
        all report zero or fewer textures, never abort the sync; the mesh
        itself still uploads regardless of whether its internal
        references parse."""  # noqa: E501
        package_name, dae_relative_path = AssetFiles._split_package_uri(dae_uri)
        if package_name is None:
            return []  # unreachable in practice: dae_uri already resolved to dae_path
        try:
            with open(dae_path, "rb") as handle:
                dae_bytes = handle.read()
        except OSError:
            log.exception("Could not read resolved .dae file %r for %r", dae_path, dae_uri)
            return []
        try:
            root = ElementTree.fromstring(dae_bytes)
        except (ElementTree.ParseError, DefusedXmlException):
            log.warning(
                "Could not parse %r as XML; reporting it with no internal textures",
                dae_uri,
                exc_info=True,
            )
            return []
        dae_dir = posixpath.dirname(dae_relative_path)
        seen: Dict[
            str, Optional[str]
        ] = {}  # name -> resolved_path (None if unresolved), first-seen order
        for element in root.iter():
            if AssetFiles._local_tag(element.tag) != "init_from":
                continue
            internal_ref = (element.text or "").strip()
            if not internal_ref or "://" in internal_ref or internal_ref.startswith("data:"):
                continue  # not a package-relative reference — nothing here to resolve or report
            texture_relative_path = posixpath.normpath(posixpath.join(dae_dir, internal_ref))
            resolved_path = AssetFiles._resolve_within_package(package_name, texture_relative_path)
            name = "package://{}/{}".format(package_name, texture_relative_path)
            seen.setdefault(name, resolved_path)
        return list(seen.items())

    @staticmethod
    def _file_size_or_none(path: str) -> Optional[int]:
        """`os.stat`, not `open()` — a file's size without putting a byte
        of it in memory. It is the upload's `Content-Length` now and
        nothing else; it used to be checked against a per-file ceiling
        first, which the per-robot store replaced.

        `None` on a race — the file vanished or became unreadable between
        `_resolve_package_uri` confirming it and this stat — is
        deliberately *not* treated as a failure of its own here: the caller
        falls through to the ordinary upload attempt, which already has its
        own honest handling of that exact race (see `_upload_mesh_file`'s
        own docstring). Inventing a new failure meaning for "could not even
        stat it" would be a second, narrower race-handling path next to one
        that already exists."""
        try:
            return os.path.getsize(path)
        except OSError:
            return None
