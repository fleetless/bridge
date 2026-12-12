# SPDX-License-Identifier: Apache-2.0
"""The websocket's TCP socket: how much it may hold unsent, and what rate the
link delivers.

`PrioritizedWriter` (`client.py`) orders frames by tier before they reach the
socket, pong first and snapshots last. The tiers end at `send()`: whatever the
kernel has accepted and not yet sent is ahead of the next pong, whatever its
tier. With an autotuned send buffer that is hundreds of kilobytes of
snapshots on a slow uplink, and a pong waits a second behind them
(fleetless/fleetless#1479). Everything here reads or sets
that socket, and nothing here is fatal. Only `None` (a test fake, a transport
without a socket) is left alone without a word; a socket that refuses an
option, one that is not TCP among them, gets a warning once per process.
"""

import asyncio
import logging
import socket
import struct
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Deque, Optional, Tuple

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
# 9.6 Mbit/s with it). On a 3 Mbit/s link a 64 KiB mark leaves 81 kB unsent
# and 763 ms of pong, 16 KiB leaves 36 kB and 527 ms, the rest being the frame
# in flight.
NOTSENT_LOWAT_BYTES = 16384

# Warn once per process, not once per reconnect: a system without the option
# lacks it on every session. Module attributes, so a test can reset them.
_warned_lowat = False


def bound_send_buffer(sock) -> None:
    """Sets `TCP_NOTSENT_LOWAT` to `NOTSENT_LOWAT_BYTES` on `sock`.

    `sock` is what `get_extra_info("socket")` returned for the websocket's
    transport: the TCP socket under `ws://` and `wss://` alike, `None` for a
    transport without one. `None` is left alone. A system without the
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


# `struct tcp_info` (Linux UAPI, `include/uapi/linux/tcp.h`), the fields read
# here. Little-endian, which every ROS target is (amd64, arm64): the bitfield
# byte below is laid out from bit 0 up in that order.
TCP_INFO_ASK_BYTES = 232
#: `tcpi_delivery_rate_app_limited:1`, the first bit of the byte after
#: `tcpi_options`, `tcpi_snd_wscale:4, tcpi_rcv_wscale:4`.
TCPI_APP_LIMITED_BYTE = 7
TCPI_APP_LIMITED_BIT = 0x01
#: `__u64 tcpi_bytes_acked` (since Linux 4.1).
TCPI_BYTES_ACKED_OFFSET = 120
#: `__u32 tcpi_notsent_bytes` (since Linux 4.6).
TCPI_NOTSENT_BYTES_OFFSET = 144
#: `__u64 tcpi_delivery_rate` in bytes a second (since Linux 4.9); the struct
#: up to its end is this long, and a shorter answer is a kernel without it.
TCPI_DELIVERY_RATE_OFFSET = 160
TCP_INFO_MIN_BYTES = 168

_warned_tcp_info = False


@dataclass(frozen=True)
class TcpInfo:
    """What `LinkRate` reads of one `tcp_info`."""

    delivery_rate: int
    """Bytes a second over the last acked flight, as the kernel stores it."""
    app_limited: bool
    """Whether that rate was measured while the sender, not the link, was the limit."""
    bytes_acked: int
    """Bytes the peer has acknowledged on this connection so far."""
    notsent: int
    """Bytes the kernel holds that it has not sent yet."""


def read_tcp_info(sock, warn: bool = True) -> Optional[TcpInfo]:
    """`sock`'s `tcp_info`, or `None` when it cannot be read: no
    `socket.TCP_INFO`, a `getsockopt` that fails, or a kernel before 4.9 that
    answers with fewer than `TCP_INFO_MIN_BYTES`. With `warn`, the first such
    `None` in the process logs one warning. Never raises."""
    global _warned_tcp_info
    option = getattr(socket, "TCP_INFO", None)
    if option is None:
        reason = "no TCP_INFO in this Python"
    else:
        try:
            raw = sock.getsockopt(socket.IPPROTO_TCP, option, TCP_INFO_ASK_BYTES)
        except OSError as exc:
            raw, reason = None, str(exc) or type(exc).__name__
        if raw is not None and len(raw) >= TCP_INFO_MIN_BYTES:
            return TcpInfo(
                delivery_rate=struct.unpack_from("<Q", raw, TCPI_DELIVERY_RATE_OFFSET)[0],
                app_limited=bool(raw[TCPI_APP_LIMITED_BYTE] & TCPI_APP_LIMITED_BIT),
                bytes_acked=struct.unpack_from("<Q", raw, TCPI_BYTES_ACKED_OFFSET)[0],
                notsent=struct.unpack_from("<I", raw, TCPI_NOTSENT_BYTES_OFFSET)[0],
            )
        if raw is not None:
            reason = "tcp_info is {} bytes, the delivery rate needs {}".format(
                len(raw), TCP_INFO_MIN_BYTES
            )
    if warn and not _warned_tcp_info:
        _warned_tcp_info = True
        log.warning(
            "The kernel's link rate is not readable on this system (%s); "
            "snapshots are not fitted to the link.",
            reason,
        )
    return None


class LinkRate:
    """The rate the link delivers, read from the kernel every
    `SAMPLE_INTERVAL_S` while the session's writer runs.

    Not from `send()`'s timing: with `NOTSENT_LOWAT_BYTES` set, a 100 kB
    snapshot fits into the mark, one segment and asyncio's write buffer and
    `send()` returns at once, so its timing reads hundreds of MB/s on a
    375 kB/s link. And not
    from the send path at all: during one long snapshot no send boundary
    arrives, and those are exactly the intervals that measure the link.

    `estimate()`, in bytes a second, is one of two readings:

    1. When the socket had unsent bytes for at least `BUSY_SHARE_MIN` of the
       last `WINDOW_S`, the link was the limit: bytes acked over the most
       recent `BUSY_WINDOW_S` of intervals that began with unsent bytes,
       divided by their duration. This follows a link whose rate moves
       within a second, which a held maximum does not: snapshots sized in a
       fast second then go out in a slow one.
    2. Otherwise the largest `tcpi_delivery_rate` of the last `WINDOW_S`
       that was not app-limited. On a link with headroom a snapshot is over
       in a few round trips while TCP's window still grows, so its goodput
       is a ramp and not the link; the delivery rate is.

    `None` when neither has a reading: the session's first snapshot, a
    kernel without `tcp_info`, a socket that is not TCP.

    App-limited delivery rates are ignored: the kernel stores one only when
    it is higher than the stored rate, so a few pongs can't pull the reading
    down but a burst limited by the bridge can raise it.
    """

    SAMPLE_INTERVAL_S = 0.05
    WINDOW_S = 5.0
    BUSY_WINDOW_S = 2.0
    #: At 0.4 the goodput takes over too late after a drop: on a link whose
    #: rate flips fourfold every 2 s the pong's p95 is a second, not 0.3-0.5 s.
    BUSY_SHARE_MIN = 0.2
    BUSY_TIME_MIN_S = 0.2
    #: A hard bound on the intervals kept, whatever the clock does: twice
    #: what `WINDOW_S` holds at `SAMPLE_INTERVAL_S`.
    MAX_INTERVALS = 2 * int(WINDOW_S / SAMPLE_INTERVAL_S)

    def __init__(
        self,
        sock,
        clock: Callable[[], float] = time.monotonic,
        read: Callable[..., Optional[TcpInfo]] = read_tcp_info,
    ) -> None:
        self._sock = sock
        self._clock = clock
        self._read = read
        self._had_reading = False
        # The previous sample: (time, bytes acked, unsent bytes).
        self._prev: Optional[Tuple[float, int, int]] = None
        # One entry per interval between samples: (end, seconds, busy, bytes acked).
        self._intervals: Deque[Tuple[float, float, bool, int]] = deque()
        self._seconds = 0.0
        self._busy_seconds = 0.0
        # (time, rate), rates strictly falling: the window's maximum is the first.
        self._rates: Deque[Tuple[float, int]] = deque()
        self._estimate: Optional[float] = None

    def estimate(self) -> Optional[float]:
        """Bytes a second, as of the last sample; see the class docstring."""
        return self._estimate

    def sample(self) -> None:
        """Reads `tcp_info` once and recomputes `estimate()`. A read that
        fails is skipped; only one before the first reading warns."""
        info = self._read(self._sock, warn=not self._had_reading)
        if info is None:
            return
        self._had_reading = True
        now = self._clock()
        if self._prev is not None:
            then, acked, notsent = self._prev
            self._add_interval(now, now - then, notsent > 0, max(0, info.bytes_acked - acked))
        self._prev = (now, info.bytes_acked, info.notsent)
        if info.delivery_rate > 0 and not info.app_limited:
            while self._rates and self._rates[-1][1] <= info.delivery_rate:
                self._rates.pop()
            self._rates.append((now, info.delivery_rate))
        self._trim(now)
        self._estimate = self._compute()

    async def run(self) -> None:
        """`sample()` every `SAMPLE_INTERVAL_S` until cancelled. Returns at
        once when there is no socket to read."""
        if self._sock is None:
            return
        while True:
            self.sample()
            await asyncio.sleep(self.SAMPLE_INTERVAL_S)

    def _add_interval(self, end: float, seconds: float, busy: bool, acked: int) -> None:
        if seconds <= 0:
            return
        self._intervals.append((end, seconds, busy, acked))
        self._seconds += seconds
        if busy:
            self._busy_seconds += seconds

    def _trim(self, now: float) -> None:
        horizon = now - self.WINDOW_S
        while self._intervals and (
            self._intervals[0][0] < horizon or len(self._intervals) > self.MAX_INTERVALS
        ):
            _end, seconds, busy, _acked = self._intervals.popleft()
            self._seconds -= seconds
            if busy:
                self._busy_seconds -= seconds
        if not self._intervals:
            # Running sums of floats drift; an empty window resets them.
            self._seconds = self._busy_seconds = 0.0
        while self._rates and self._rates[0][0] < horizon:
            self._rates.popleft()

    def _compute(self) -> Optional[float]:
        if self._seconds > 0 and self._busy_seconds >= self.BUSY_SHARE_MIN * self._seconds:
            goodput = self._busy_goodput()
            if goodput:
                return goodput
        if self._rates:
            return float(self._rates[0][1])
        return None

    def _busy_goodput(self) -> Optional[float]:
        seconds = 0.0
        acked = 0
        for _end, interval_s, busy, interval_acked in reversed(self._intervals):
            if not busy:
                continue
            seconds += interval_s
            acked += interval_acked
            if seconds >= self.BUSY_WINDOW_S:
                break
        if seconds < self.BUSY_TIME_MIN_S:
            return None
        return acked / seconds
