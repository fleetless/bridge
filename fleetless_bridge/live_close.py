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

A connection whose ICE gathering was cut short (the session ended while a start
still joined, and its join was cancelled) can hold one more socket: the one
aioice opened to the relay for an allocation it was still asking for.
`create_turn_endpoint` closes that socket when the allocation fails, but not
when it is cancelled, and it is not yet among the connection's own, so
`pc.close()` never sees it. Left open, it lasted until the relay closed it or
the process exited, and on Python 3.10 over TLS the exit logged a traceback for
it. `close_connection` aborts such sockets first (`_abort_unallocated_relays`).
"""

from __future__ import annotations

import asyncio
import gc
import logging
from typing import Any, List, Set

from aioice import turn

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
    try:
        _abort_unallocated_relays(pc)
    except Exception as exc:  # noqa: BLE001 - a cleanup of aioice's leftovers; the close goes on
        log.debug("Could not look for relay connections left open: %s", type(exc).__name__)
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


def _abort_unallocated_relays(pc) -> None:
    """Aborts the relay sockets aioice opened for `pc`'s ICE gathering and
    left open when that gathering was cancelled: no allocation yet, transport
    still open. Nothing else holds them, so they are looked for among the
    live objects, and only when the gathering did not complete. Which of
    them belong to `pc` is `_made_for`'s question.

    The type is read with `type()`, not `isinstance`, and every attribute
    with a default: `isinstance` asks the object for its `__class__`, which a
    dead `weakref.proxy` answers with `ReferenceError`. One such object
    anywhere in the process would end the scan, and leave every socket open.

    Aborted, not closed: over TLS a close would wait for the silent relay's
    close_notify."""
    if getattr(pc, "iceGatheringState", "complete") in ("new", "complete"):
        return
    connections = _ice_connections(pc)
    if not connections:
        return
    aborted = 0
    for candidate in gc.get_objects():
        if not issubclass(type(candidate), turn.TurnClientMixin):
            continue
        transport = getattr(candidate, "transport", None)
        if getattr(candidate, "relayed_address", None) is not None:
            continue
        if transport is None or transport.is_closing():
            continue
        if not any(_made_for(candidate, connection) for connection in connections):
            continue
        transport.abort()
        aborted += 1
    if aborted:
        log.info("Closed %d TURN relay connection(s) a cancelled live start left open", aborted)


def _ice_connections(pc) -> List[Any]:
    """The aioice connections of `pc`'s ICE transports."""
    connections: List[Any] = []
    for transceiver in pc.getTransceivers():
        ice = getattr(getattr(transceiver.sender, "transport", None), "transport", None)
        connection = getattr(getattr(ice, "iceGatherer", None), "_connection", None)
        if connection is not None and all(connection is not seen for seen in connections):
            connections.append(connection)
    return connections


def _made_for(client, connection) -> bool:
    """Whether the relay client `client` was made for `connection`'s gathering.

    aioice before 0.10 gives the client its receiver before the allocation:
    the client is `connection`'s when that receiver's own is `connection`.

    0.10 gives it one only after the allocation, so a client still waiting for
    one is matched by the relay, user name and password it was made for. Two
    reasons keep that from reaching another connection's client:

    - Fleetless's LiveKit hands out the TURN of its own, which derives the
      user name and password from the participant: every join has its own.
    - On 0.10 a connection is closed while it still gathers only when its join
      is cancelled, and joins are cancelled at a session end or at shutdown,
      every one at once: 0.10 ends a relay that fails inside its own
      gathering, so no single start fails out of it. A client matched by
      shared credentials would belong to a join that is ending too."""
    receiver = getattr(client, "receiver", None)
    if receiver is not None:
        return getattr(receiver, "receiver", None) is connection
    return (
        getattr(client, "server", None),
        getattr(client, "username", None),
        getattr(client, "password", None),
    ) == (
        connection.turn_server,
        connection.turn_username,
        connection.turn_password,
    )
