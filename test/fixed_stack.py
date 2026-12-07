# SPDX-License-Identifier: Apache-2.0
"""Runs a test's body on a stack of a fixed size.

On Python 3.14 the JSON decoder's recursion limit is set by the stack it
runs on. On the main thread that stack follows `ulimit -s`: about 58,000
levels with 8 MB, hundreds of thousands with 64 MB, and none a frame could
reach when it is unlimited. A thread's stack is the size it is given, so a
test that looks for the limit there finds the same one on every host.
Humble's and Jazzy's limits are counts, and the same on either stack.
"""

import concurrent.futures
import threading

STACK_BYTES = 8 << 20


def on_a_fixed_stack(function):
    """`function()`, called on a thread whose stack is `STACK_BYTES`."""
    previous = threading.stack_size(STACK_BYTES)
    try:
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        future = pool.submit(function)  # starts the thread
    finally:
        threading.stack_size(previous)
    try:
        return future.result()
    finally:
        pool.shutdown()
