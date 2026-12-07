# SPDX-License-Identifier: Apache-2.0
"""What the collaborators of `RosRuntime` have in common: the runtime they
belong to, and the names they read from it or from each other.

A collaborator owns a part of the runtime's state and the methods that work
on it. Everything else it needs it borrows, by name, from the runtime or from
another collaborator: the node, the executor's work queue, the asyncio loop,
the queues `client.py` drains, the other collaborators' tables and methods.
None of them has a node, an executor, a thread or a lock that the runtime did
not have before; the runtime's own are the ones they reach.

A borrowed name is declared on the class with `Forwarded`, so each class says
in one place what it takes from elsewhere, and its methods read
`self._node` or `self._emit_job` the way they did when they were the
runtime's own. The lookup happens on every read, never once at construction:
the node only exists after `RosRuntime.start`, and a test that replaces a
method on its owner is seen by every collaborator that borrows it."""

from typing import Any


class Forwarded:
    """A name a class reads from another object, found by a path of
    attributes from the instance: `Forwarded("_runtime")` reads the same name
    on the runtime, `Forwarded("_runtime._job_part")` on the runtime's jobs.

    Read-only on purpose. State has one owner, which is the only one that
    assigns it; an assignment through a borrowed name would otherwise create
    a second copy on the borrower that nothing else reads."""

    def __init__(self, path: str) -> None:
        self._path = path.split(".")
        self._name = ""

    def __set_name__(self, owner: type, name: str) -> None:
        self._name = name

    def __get__(self, instance: Any, owner: type) -> Any:
        if instance is None:
            return self
        holder = instance
        for attribute in self._path:
            holder = getattr(holder, attribute)
        return getattr(holder, self._name)

    def __set__(self, instance: Any, value: Any) -> None:
        raise AttributeError(
            "{} is borrowed from {}; assign it there".format(self._name, ".".join(self._path))
        )


class RuntimePart:
    """A collaborator of `RosRuntime`, created by it and kept for its life."""

    def __init__(self, runtime: Any) -> None:
        self._runtime = runtime
