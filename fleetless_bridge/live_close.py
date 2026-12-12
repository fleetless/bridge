# SPDX-License-Identifier: Apache-2.0
"""A live session's peer connection, closed within a bound
(fleetless/fleetless#1485).

`pc.close()` deletes the TURN allocation, and a relay that stopped answering
without a FIN or an RST (a Wi-Fi roam, a lost NAT mapping) never answers:
aioice retries the delete for 63.5 s and then waits for its TURN socket to
close. Over TLS that close waits for the relay's own close_notify: 30 s more on
Python 3.11 and later, and on 3.10 until the kernel gives up on the socket,
about 15 minutes. The cloud session's end waits for every live session's stop,
and so does a SIGTERM: for that long a robot stayed offline, and did not stop.

So `LivePublisher._teardown` waits for the close at most
`PEER_CONNECTION_CLOSE_TIMEOUT_S`. A close that takes longer finishes on its
own. It closes only what the connection owns. The encoder and the signalling
socket, which the teardown closes next, do not depend on it, and the camera's
next start makes a connection of its own. The kernel ends the relay's socket at
the latest, and with it the close.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Set

log = logging.getLogger(__name__)

#: How long a teardown waits for the peer connection's `close()`. A relay that
#: answers deletes the allocation in one round trip; 5 s leaves room for
#: aioice's own retransmissions, at 0.5, 1.5 and 3.5 s, on a lossy link.
PEER_CONNECTION_CLOSE_TIMEOUT_S = 5.0

#: Closes that outlived the bound, held until they end: the loop keeps only
#: weak references to its tasks.
_LEFT_TO_CLOSE: Set["asyncio.Future[None]"] = set()


async def close_connection(pc) -> None:
    """`pc.close()`, waited for at most `PEER_CONNECTION_CLOSE_TIMEOUT_S`.

    A close that takes longer goes on by itself, and so does one whose caller
    is cancelled meanwhile. An error raised within the bound is the caller's.
    One raised later is logged at DEBUG, by its type name only:
    the session was opened with a LiveKit token, and no message on this path is
    logged (`LivePublisher._teardown`)."""
    close = asyncio.ensure_future(pc.close())
    try:
        done, _ = await asyncio.wait({close}, timeout=PEER_CONNECTION_CLOSE_TIMEOUT_S)
    except asyncio.CancelledError:
        _leave(close)
        raise
    if done:
        close.result()
        return
    log.warning(
        "A live peer connection did not close within %.0f s; it is left to close on its own",
        PEER_CONNECTION_CLOSE_TIMEOUT_S,
    )
    _leave(close)


def _leave(close: "asyncio.Future[None]") -> None:
    _LEFT_TO_CLOSE.add(close)
    close.add_done_callback(_ended)


def _ended(close: "asyncio.Future[None]") -> None:
    _LEFT_TO_CLOSE.discard(close)
    if close.cancelled():
        return
    error = close.exception()
    if error is not None:
        log.debug("A live peer connection left to close ended with %s", type(error).__name__)
