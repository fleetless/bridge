#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Lints the bridge on the host: ruff's rules, ruff's format check, and the
# size ceiling (ceiling.py). It exits non-zero on any finding.
#   ./lint.sh
#   ./lint.sh --prune [ruff arguments]
#
# **--prune lists the `# noqa` directives that excuse nothing any more**
# (ruff's RUF100, which ruff.toml leaves out of the ordinary run, so a fix
# never turns the lint red). The baseline is pruned once per step, in a pull
# request of its own; `./lint.sh --prune --fix` removes them. Nothing else
# runs, and CI never passes this.
#
# **ruff is a pinned release binary, fetched here, not a pip package.** The
# test image has no pip by design, and a ruff from whatever pip resolves
# today would move the rules under the baseline without a commit saying so.
# The archive is checked against its SHA-256 before it is unpacked, and the
# binary against its own before every run, so a cached copy that changed is
# refused too. A new ruff is a commit to the pins below, and its new findings
# are baselined in that same commit.
#
# Needs bash, curl, tar, sha256sum and python3 (3.10 or newer, standard
# library only). The binary is kept under $XDG_CACHE_HOME (default
# ~/.cache), so only the first run downloads.
set -euo pipefail

prune=0
if [ "${1:-}" = --prune ]; then
    prune=1
    shift
elif [ "$#" -gt 0 ]; then
    echo "usage: ./lint.sh [--prune [ruff arguments]]" >&2
    exit 2
fi

RUFF_VERSION=0.17.6

case "$(uname -s)-$(uname -m)" in
    Linux-x86_64)
        TARGET=x86_64-unknown-linux-gnu
        ARCHIVE_SHA256=94b33791f48cd54ab35ad673a443a5c001d3e6d87effeaba9899070b700d45f3
        BINARY_SHA256=8fb6a01bcc4c3e610aeb445642d4dbd928889bb0aee66aad50bbf9606414757d
        ;;
    Linux-aarch64)
        TARGET=aarch64-unknown-linux-gnu
        ARCHIVE_SHA256=d4eea36ee6228f6c6bbcf0aea4ebf66fe0e595eedc6cffe628d7b8ba3623390f
        BINARY_SHA256=53ffd8b8e87c400f945bf0a628f9c15c04dfe853d4d66b323e7f6457f7f8da9b
        ;;
    *)
        echo "lint.sh: no pinned ruff for $(uname -s) $(uname -m); it runs on Linux x86_64 and aarch64" >&2
        exit 1
        ;;
esac

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/fleetless-bridge/ruff-$RUFF_VERSION-$TARGET"
RUFF="$CACHE/ruff"

binary_is_pinned() {
    [ -x "$RUFF" ] && echo "$BINARY_SHA256  $RUFF" | sha256sum --check --status
}

if ! binary_is_pinned; then
    download="$(mktemp -d)"
    trap 'rm -rf "$download"' EXIT
    archive="$download/ruff.tar.gz"
    curl --fail --silent --show-error --location --retry 3 --output "$archive" \
        "https://github.com/astral-sh/ruff/releases/download/$RUFF_VERSION/ruff-$TARGET.tar.gz"
    if ! echo "$ARCHIVE_SHA256  $archive" | sha256sum --check --status; then
        echo "lint.sh: ruff-$TARGET.tar.gz $RUFF_VERSION does not match its pinned SHA-256" >&2
        exit 1
    fi
    tar -xzf "$archive" -C "$download"
    mkdir -p "$CACHE"
    install -m 0755 "$download/ruff-$TARGET/ruff" "$RUFF"
    if ! binary_is_pinned; then
        echo "lint.sh: the ruff binary in the archive does not match its pinned SHA-256" >&2
        exit 1
    fi
fi

cd "$ROOT"
if [ "$prune" = 1 ]; then
    # --extend-select, not --select: RUF100 has to know which rules are
    # selected to tell a stale directive from one for a rule left out.
    exec "$RUFF" check --extend-select RUF100 "$@" .
fi
# All three run even when one fails, so one run shows every finding.
status=0
"$RUFF" check . || status=1
"$RUFF" format --check . || status=1
python3 ceiling.py --ruff "$RUFF" || status=1
exit "$status"
