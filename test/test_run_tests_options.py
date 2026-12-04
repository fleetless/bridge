# SPDX-License-Identifier: Apache-2.0
"""run-tests.sh's own options: what they make of the `docker` calls.

Each case runs the real script from a private copy of the files it reads,
with a stand-in `docker` first on PATH that writes down its arguments and runs
nothing. What is asserted is what would have reached `docker`: which image,
and which arguments pytest would have been given.

Every run also gets a TMPDIR of its own, removed afterwards. The script locks
a ROS domain in a directory under TMPDIR, and the real one belongs to the real
runs going on beside this one -- this suite's own included, which holds its
domain for its whole run.
"""
import os
import pathlib
import shutil
import subprocess
import tempfile

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]

#: One record per call: a marker line, then one argument per line.
STAND_IN = """#!/bin/sh
{ echo '>>> docker'; for a in "$@"; do printf '%s\\n' "$a"; done; } >> "$STAND_IN_LOG"
exit 0
"""

#: Read by the script itself when set; unset here so the host's or the test
#: container's values cannot change what the script does.
SCRIPT_ENV = ("ROS_DOMAIN_ID", "FLEETLESS_CONTRACTS_DIR", "FLEETLESS_EARLY_STOP_MOMENTS")


def _tree(base, test_files=("test/test_a.py",)):
    """The script, the two files it sources, and empty test files."""
    tree = base / "tree"
    for rel in ("run-tests.sh", "tools/distros.sh", "tools/test-image-report.sh"):
        (tree / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(str(ROOT / rel), str(tree / rel))
    for rel in test_files:
        (tree / rel).parent.mkdir(parents=True, exist_ok=True)
        (tree / rel).write_text("")
    return tree


def _run(tree, *args):
    """Runs the script; returns the process and the `docker` calls, each a
    list of arguments."""
    with tempfile.TemporaryDirectory() as tmp:
        bin_dir = os.path.join(tmp, "bin")
        tmpdir = os.path.join(tmp, "tmp")
        os.mkdir(bin_dir)
        os.mkdir(tmpdir)
        docker = os.path.join(bin_dir, "docker")
        with open(docker, "w") as fh:
            fh.write(STAND_IN)
        os.chmod(docker, 0o755)
        log = os.path.join(tmp, "docker.log")
        env = {k: v for k, v in os.environ.items() if k not in SCRIPT_ENV}
        env.update(PATH=bin_dir + os.pathsep + env.get("PATH", ""), TMPDIR=tmpdir, STAND_IN_LOG=log)
        r = subprocess.run(
            ["bash", str(tree / "run-tests.sh")] + list(args),
            cwd=str(tree), env=env, capture_output=True, text=True, timeout=60,
        )
        calls = []
        if os.path.exists(log):
            with open(log) as fh:
                for line in fh.read().splitlines():
                    if line == ">>> docker":
                        calls.append([])
                    else:
                        calls[-1].append(line)
    return r, calls


def _pytest_run(calls):
    """The image and the pytest arguments of the one `docker run` that runs
    pytest (the image report runs `dpkg-query` in another)."""
    runs = [c for c in calls if c[:1] == ["run"] and "python3" in c]
    assert len(runs) == 1, calls
    run = runs[0]
    at = run.index("python3")
    assert run[at:at + 3] == ["python3", "-m", "pytest"], run
    return run[at - 1], run[at + 3:]


BASE_ARGS = ["-q", "-p", "no:cacheprovider"]


def test_no_option_runs_the_whole_suite_on_humble(tmp_path):
    r, calls = _run(_tree(tmp_path))
    assert r.returncode == 0, r.stderr
    assert ["build", "-q", "-t", "fleetless-bridge-dev-humble", "--build-arg", "ROS_DISTRO_TAG=humble",
            "-f", "Dockerfile.dev", "."] in calls
    assert _pytest_run(calls) == ("fleetless-bridge-dev-humble", ["test/"] + BASE_ARGS)


@pytest.mark.parametrize("args", [["--distro", "jazzy"], ["--distro=jazzy"]], ids=["spaced", "joined"])
def test_distro_picks_the_image_and_the_build(tmp_path, args):
    r, calls = _run(_tree(tmp_path), *args)
    assert r.returncode == 0, r.stderr
    assert ["build", "-q", "-t", "fleetless-bridge-dev-jazzy", "--build-arg", "ROS_DISTRO_TAG=jazzy",
            "-f", "Dockerfile.dev", "."] in calls
    assert _pytest_run(calls) == ("fleetless-bridge-dev-jazzy", ["test/"] + BASE_ARGS)


def test_pytest_arguments_are_appended_to_test_dir_not_put_in_its_place(tmp_path):
    # The header's warning: a file named here runs on top of the whole suite.
    r, calls = _run(_tree(tmp_path), "--distro", "lyrical", "-k", "urdf", "test/test_a.py")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-lyrical", ["test/"] + BASE_ARGS + ["-k", "urdf", "test/test_a.py"])


def test_an_option_after_the_first_pytest_argument_is_pytest_s(tmp_path):
    r, calls = _run(_tree(tmp_path), "-k", "urdf", "--distro", "jazzy")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-humble", ["test/"] + BASE_ARGS + ["-k", "urdf", "--distro", "jazzy"])


def test_a_second_distro_is_pytest_s(tmp_path):
    r, calls = _run(_tree(tmp_path), "--distro", "jazzy", "--distro", "lyrical")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-jazzy", ["test/"] + BASE_ARGS + ["--distro", "lyrical"])


def test_distro_without_a_name_is_refused_before_docker(tmp_path):
    r, calls = _run(_tree(tmp_path), "--distro")
    assert r.returncode == 2
    assert "run-tests.sh: --distro needs a distribution name." in r.stderr
    assert "run-tests.sh: supported: humble jazzy lyrical" in r.stderr
    assert calls == []


@pytest.mark.parametrize("args", [["--distro", "jazy"], ["--distro=jazy"], ["--distro="]],
                         ids=["spaced", "joined", "empty"])
def test_an_unknown_distro_is_refused_before_docker(tmp_path, args):
    r, calls = _run(_tree(tmp_path), *args)
    assert r.returncode != 0
    assert "is not a ROS distribution this package supports" in r.stderr
    assert calls == []

