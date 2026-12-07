# SPDX-License-Identifier: Apache-2.0
"""No module of the bridge imports `runtime_seams`.

The seam is how the tests find the runtime's private pieces wherever they
live. If the bridge itself imported it, what the robot does could depend on
where a test looks, and a change made for the tests could change the robot.

**What makes this fail**: add `from fleetless_bridge.runtime_seams import
inside` (or `from . import runtime_seams`, or `import
fleetless_bridge.runtime_seams`) to any module under `fleetless_bridge/`.
The detector is checked against each of those shapes below, and the scan
against a floor of modules it must have read, so an empty or wrong directory
cannot pass it."""

import ast
import pathlib

import pytest

PACKAGE = pathlib.Path(__file__).resolve().parents[1] / "fleetless_bridge"
SEAM = "runtime_seams"


def _imports_the_seam(source: str) -> bool:
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            if any(alias.name.split(".")[-1] == SEAM for alias in node.names):
                return True
        elif isinstance(node, ast.ImportFrom):
            module = (node.module or "").split(".")
            if module[-1] == SEAM:
                return True
            if module in (["fleetless_bridge"], [""]) and any(
                alias.name == SEAM for alias in node.names
            ):
                return True
    return False


@pytest.mark.parametrize(
    "source",
    [
        "from fleetless_bridge.runtime_seams import inside\n",
        "from fleetless_bridge import runtime_seams\n",
        "import fleetless_bridge.runtime_seams\n",
        "import fleetless_bridge.runtime_seams as seams\n",
        "from . import runtime_seams\n",
        "from .runtime_seams import where\n",
        "def f():\n    from fleetless_bridge.runtime_seams import home\n",
    ],
)
def test_the_detector_sees_every_way_of_importing_it(source):
    assert _imports_the_seam(source)


@pytest.mark.parametrize(
    "source",
    [
        "from fleetless_bridge import runtime_work\n",
        "import fleetless_bridge.ros_runtime\n",
        "# from fleetless_bridge.runtime_seams import inside\n",
        "'''from fleetless_bridge.runtime_seams import inside'''\n",
    ],
)
def test_the_detector_ignores_what_is_not_an_import_of_it(source):
    assert not _imports_the_seam(source)


def test_no_module_of_the_bridge_imports_the_seam():
    modules = sorted(PACKAGE.rglob("*.py"))
    names = {path.name for path in modules}
    # The floor: the package was really read.
    assert {"ros_runtime.py", "client.py", SEAM + ".py"} <= names, names
    assert len(modules) >= 30, len(modules)
    offenders = [
        str(path.relative_to(PACKAGE.parent))
        for path in modules
        if path.name != SEAM + ".py" and _imports_the_seam(path.read_text(encoding="utf-8"))
    ]
    assert not offenders, "the bridge must not import the test seam: {}".format(offenders)
