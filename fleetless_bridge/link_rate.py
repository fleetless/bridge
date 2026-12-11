# SPDX-License-Identifier: Apache-2.0
"""The websocket's TCP socket: how much it may hold unsent, and what rate the
link delivers.

`PrioritizedWriter` (`client.py`) orders frames by tier before they reach the
socket, pong first and snapshots last. The tiers end at `send()`: whatever the
kernel has accepted and not yet sent is ahead of the next pong, whatever its
tier. With an autotuned send buffer that was hundreds of kilobytes of
snapshots on a slow uplink, and the pong waited a second behind them
(fleetless/fleetless#1479, measured on RX1). Everything here reads or sets
that socket; nothing here is fatal, and a socket that is not TCP (a test fake,
`None`) is left alone without a word.
"""

import logging
import socket

log = logging.getLogger(__name__)

# The most the kernel may hold that it has not sent yet.
#
# With `TCP_NOTSENT_LOWAT` set, the kernel reports the socket writable only
# while fewer than this many bytes are unsent, so asyncio's transport keeps the
# rest of a frame in user space and aiohttp's drain waits for the link. A pong
# written after a snapshot then has ahead of it at most this mark, one segment
# of up to 64 KiB the kernel accepted with the last write, and the rest of that
# snapshot. It caps unsent bytes, not bytes in flight, so it does not limit
# throughput (`SO_SNDBUF` caps both: a 50 Mbit/s link fell from 39 to
# 9.6 Mbit/s with it). Measured on a 3 Mbit/s link: 64 KiB left 81 kB unsent
# and 763 ms of pong, 16 KiB left 36 kB and 527 ms, the rest being the frame
# in flight.
NOTSENT_LOWAT_BYTES = 16384

# Warn once per process, not once per reconnect: a system without the option
# lacks it on every session. Module attributes, so a test can reset them.
_warned_lowat = False


def bound_send_buffer(sock) -> None:
    """Sets `TCP_NOTSENT_LOWAT` to `NOTSENT_LOWAT_BYTES` on `sock`.

    `sock` is what `get_extra_info("socket")` returned for the websocket's
    transport: the TCP socket under `ws://` and `wss://` alike, `None` for a
    transport that is not TCP. `None` is left alone. A system without the
    option, or a `setsockopt` that fails, gets one warning per process and
    today's unbounded buffer; the session goes on. Never raises."""
    global _warned_lowat
    if sock is None:
        return
    option = getattr(socket, "TCP_NOTSENT_LOWAT", None)
    if option is None:
        reason = "no TCP_NOTSENT_LOWAT in this Python"
    else:
        try:
            sock.setsockopt(socket.IPPROTO_TCP, option, NOTSENT_LOWAT_BYTES)
            return
        except OSError as exc:
            reason = str(exc) or type(exc).__name__
    if _warned_lowat:
        return
    _warned_lowat = True
    log.warning(
        "The kernel's send buffer is not bounded on this system (%s); a pong "
        "can wait behind queued snapshots.",
        reason,
    )
