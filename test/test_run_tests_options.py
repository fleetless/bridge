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

#: One record per call: a marker line, then one argument per line. Asked to
#: collect, it answers like pytest's `-q --collect-only` for every `.py` it is
#: given -- STAND_IN_TESTS ids (default 5), deliberately out of sorted order --
#: and runs nothing either way.
STAND_IN = """#!/bin/sh
{ echo '>>> docker'; for a in "$@"; do printf '%s\\n' "$a"; done; } >> "$STAND_IN_LOG"
case " $* " in
    *" --collect-only "*)
        for a in "$@"; do
            case "$a" in
                *.py) for t in 5 1 4 2 3; do
                          [ "$t" -le "${STAND_IN_TESTS:-5}" ] && printf '%s::test_%s\\n' "$a" "$t"
                      done ;;
            esac
        done
        printf '\\nsome tests collected\\n' ;;
esac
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


def _run(tree, *args, **env_extra):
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
        env.update(env_extra)
        r = subprocess.run(
            ["bash", str(tree / "run-tests.sh")] + list(args),  # noqa: RUF005
            cwd=str(tree),
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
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
    the tests: the image report runs `dpkg-query` in another, and a shard
    collects a split file's ids in others (no case here passes
    `--collect-only` itself)."""
    runs = [c for c in calls if c[:1] == ["run"] and "python3" in c and "--collect-only" not in c]
    assert len(runs) == 1, calls
    run = runs[0]
    at = run.index("python3")
    assert run[at : at + 3] == ["python3", "-m", "pytest"], run
    return run[at - 1], run[at + 3 :]


BASE_ARGS = ["-q", "-p", "no:cacheprovider"]


def test_no_option_runs_the_whole_suite_on_humble(tmp_path):
    r, calls = _run(_tree(tmp_path))
    assert r.returncode == 0, r.stderr
    assert [
        "build",
        "-q",
        "-t",
        "fleetless-bridge-dev-humble",
        "--build-arg",
        "ROS_DISTRO_TAG=humble",
        "-f",
        "Dockerfile.dev",
        ".",
    ] in calls
    assert _pytest_run(calls) == ("fleetless-bridge-dev-humble", ["test/"] + BASE_ARGS)  # noqa: RUF005


@pytest.mark.parametrize(
    "args", [["--distro", "jazzy"], ["--distro=jazzy"]], ids=["spaced", "joined"]
)
def test_distro_picks_the_image_and_the_build(tmp_path, args):
    r, calls = _run(_tree(tmp_path), *args)
    assert r.returncode == 0, r.stderr
    assert [
        "build",
        "-q",
        "-t",
        "fleetless-bridge-dev-jazzy",
        "--build-arg",
        "ROS_DISTRO_TAG=jazzy",
        "-f",
        "Dockerfile.dev",
        ".",
    ] in calls
    assert _pytest_run(calls) == ("fleetless-bridge-dev-jazzy", ["test/"] + BASE_ARGS)  # noqa: RUF005


def test_pytest_arguments_are_appended_to_test_dir_not_put_in_its_place(tmp_path):
    # The header's warning: a file named here runs on top of the whole suite.
    r, calls = _run(_tree(tmp_path), "--distro", "lyrical", "-k", "urdf", "test/test_a.py")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-lyrical",
        ["test/"] + BASE_ARGS + ["-k", "urdf", "test/test_a.py"],  # noqa: RUF005
    )


def test_an_option_after_the_first_pytest_argument_is_pytest_s(tmp_path):
    r, calls = _run(_tree(tmp_path), "-k", "urdf", "--distro", "jazzy")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-humble",
        ["test/"] + BASE_ARGS + ["-k", "urdf", "--distro", "jazzy"],  # noqa: RUF005
    )


def test_a_second_distro_is_pytest_s(tmp_path):
    r, calls = _run(_tree(tmp_path), "--distro", "jazzy", "--distro", "lyrical")
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-jazzy",
        ["test/"] + BASE_ARGS + ["--distro", "lyrical"],  # noqa: RUF005
    )


def test_distro_without_a_name_is_refused_before_docker(tmp_path):
    r, calls = _run(_tree(tmp_path), "--distro")
    assert r.returncode == 2
    assert "run-tests.sh: --distro needs a distribution name." in r.stderr
    assert "run-tests.sh: supported: humble jazzy lyrical" in r.stderr
    assert calls == []


@pytest.mark.parametrize(
    "args",
    [["--distro", "jazy"], ["--distro=jazy"], ["--distro="]],
    ids=["spaced", "joined", "empty"],
)
def test_an_unknown_distro_is_refused_before_docker(tmp_path, args):
    r, calls = _run(_tree(tmp_path), *args)
    assert r.returncode != 0
    assert "is not a ROS distribution this package supports" in r.stderr
    assert calls == []


# ---------------------------------------------------------------------------
# --shard
# ---------------------------------------------------------------------------

#: What `find` must take and what it must leave: pytest's two default file
#: patterns, a test file one directory down, and two files that are not tests.
SHARD_TREE = [
    "test/test_a.py",
    "test/test_b.py",
    "test/test_c.py",
    "test/test_d.py",
    "test/test_e.py",
    "test/test_new.py",
    "test/sub/test_deep.py",
    "test/x_test.py",
    "test/helpers.py",
    "test/conftest.py",
]
SHARD_TESTS = sorted(f for f in SHARD_TREE if not f.endswith(("helpers.py", "conftest.py")))

#: test_new.py is missing on purpose: a file the weights do not name.
WEIGHTS = (
    "\n".join(
        [
            "# seconds path",
            "100 test/test_a.py",
            "30 test/test_b.py",
            "20 test/test_c.py",
            "10 test/test_d.py",
            "5 test/test_e.py",
            "3 test/sub/test_deep.py",
            "2 test/x_test.py",
            "99 test/test_gone.py",
        ]
    )
    + "\n"
)


def _shard_tree(tmp_path, weights=WEIGHTS):
    tree = _tree(tmp_path, SHARD_TREE)
    if weights is not None:
        (tree / "ci").mkdir()
        (tree / "ci" / "test-weights.txt").write_text(weights)
    return tree


def _part(tree, spec, *extra):
    r, calls = _run(tree, "--shard", spec, *extra)
    assert r.returncode == 0, r.stderr
    image, args = _pytest_run(calls)  # noqa: RUF059
    at = args.index("-q")
    assert args[at : at + 3] == BASE_ARGS, args
    return args[:at], args[at + 3 :]


IDS = ["test_{}".format(n) for n in (1, 2, 3, 4, 5)]


@pytest.mark.parametrize("weights", [WEIGHTS, None], ids=["weighted", "no-weight-file"])
@pytest.mark.parametrize("count", [1, 2, 3, 5, 8])
def test_every_test_lands_in_exactly_one_part(tmp_path, weights, count):
    # Whole files, or a split file's ids: each test file appears either as
    # itself once or as every one of its ids once, never both.
    tree = _shard_tree(tmp_path, weights)
    parts = [_part(tree, "{}/{}".format(i, count))[0] for i in range(1, count + 1)]
    for paths in parts:
        assert paths, parts
    args = [a for paths in parts for a in paths]
    assert len(args) == len(set(args)), args
    whole = [a for a in args if "::" not in a]
    split = sorted({a.split("::")[0] for a in args if "::" in a})
    assert not set(whole) & set(split), args
    assert sorted(whole + split) == SHARD_TESTS
    for f in split:
        assert sorted(a for a in args if a.startswith(f + "::")) == [
            "{}::{}".format(f, i) for i in IDS
        ]


def test_the_weights_balance_the_parts_and_cut_only_the_heavy_file(tmp_path):
    # All 195 s over three parts is a share of 65 s. test_a.py's 100 s is over
    # it, so it is cut in two pieces of 50; nothing else is cut. test_new.py,
    # not named, counts as the mean of the named files that exist (170 / 7,
    # rounded up: 25); test_gone.py's 99 is left out of that mean. Then
    # heaviest first onto the lightest part.
    tree = _shard_tree(tmp_path)
    # Piece 1 of 2 is the 1st, 3rd and 5th of the sorted ids, run in the
    # order the file gave them (the stand-in gives 5 1 4 2 3).
    assert _part(tree, "1/3")[0] == [
        "test/test_a.py::test_5",
        "test/test_a.py::test_1",
        "test/test_a.py::test_3",
        "test/test_c.py",
    ]
    assert _part(tree, "2/3")[0] == [
        "test/sub/test_deep.py",
        "test/test_a.py::test_4",
        "test/test_a.py::test_2",
        "test/test_d.py",
    ]
    assert _part(tree, "3/3")[0] == [
        "test/test_b.py",
        "test/test_e.py",
        "test/test_new.py",
        "test/x_test.py",
    ]


def test_a_split_file_is_collected_in_the_container_the_run_uses(tmp_path):
    r, calls = _run(_shard_tree(tmp_path), "--distro", "jazzy", "--shard", "1/3")
    assert r.returncode == 0, r.stderr
    collects = [c for c in calls if "--collect-only" in c]
    assert len(collects) == 1, calls
    run = [c for c in calls if c[:1] == ["run"] and "python3" in c and "--collect-only" not in c][0]  # noqa: RUF015
    # Same container up to the command: flags, mounts, environment, image.
    assert collects[0][: collects[0].index("python3")] == run[: run.index("python3")]
    assert collects[0][collects[0].index("python3") :] == [
        "python3",
        "-m",
        "pytest",
        "test/test_a.py",
        "-q",
        "-p",
        "no:cacheprovider",
        "--collect-only",
    ]
    assert "run-tests.sh: test/test_a.py piece 1 of 2: 3 tests" in r.stderr


def test_the_part_is_printed(tmp_path):
    r, _ = _run(_shard_tree(tmp_path), "--shard", "1/3")
    assert "run-tests.sh: shard 1/3 of 8 test files, about 70s by ci/test-weights.txt:" in r.stderr
    assert "run-tests.sh:   test/test_a.py (piece 1 of 2)" in r.stderr
    assert "run-tests.sh:   test/test_c.py" in r.stderr


@pytest.mark.parametrize(
    "args",
    [
        ["--shard", "2/3", "--distro", "jazzy"],
        ["--distro", "jazzy", "--shard", "2/3"],
        ["--distro=jazzy", "--shard=2/3"],
    ],
    ids=["shard-first", "distro-first", "joined"],
)
def test_shard_and_distro_in_either_order(tmp_path, args):
    r, calls = _run(_shard_tree(tmp_path), *(args + ["-k", "urdf"]))  # noqa: RUF005
    assert r.returncode == 0, r.stderr
    assert _pytest_run(calls) == (
        "fleetless-bridge-dev-jazzy",
        [  # noqa: RUF005
            "test/sub/test_deep.py",
            "test/test_a.py::test_4",
            "test/test_a.py::test_2",
            "test/test_d.py",
        ]
        + BASE_ARGS
        + ["-k", "urdf"],
    )


def test_a_second_shard_is_pytest_s(tmp_path):
    paths, extra = _part(_shard_tree(tmp_path), "3/3", "--shard", "2/3")
    assert paths == ["test/test_b.py", "test/test_e.py", "test/test_new.py", "test/x_test.py"]
    assert extra == ["--shard", "2/3"]


@pytest.mark.parametrize(
    "spec", ["0/8", "9/8", "x/8", "1/", "/8", "1", "08/9", "1/2/3", "1000/1000", "", "-1/2"]
)
def test_a_malformed_shard_is_refused_before_docker(tmp_path, spec):
    r, calls = _run(_shard_tree(tmp_path), "--shard", spec)
    assert r.returncode == 2
    assert "run-tests.sh: --shard wants <i>/<N>" in r.stderr
    assert calls == []


def test_shard_without_a_value_is_refused_before_docker(tmp_path):
    r, calls = _run(_shard_tree(tmp_path), "--shard")
    assert r.returncode == 2
    assert "run-tests.sh: --shard needs <i>/<N>" in r.stderr
    assert calls == []


def test_a_tree_without_test_files_is_refused_before_docker(tmp_path):
    r, calls = _run(_tree(tmp_path, ["test/helpers.py"]), "--shard", "1/2")
    assert r.returncode == 2
    assert "run-tests.sh: shard 1/2 has no test files" in r.stderr
    assert calls == []


def test_a_part_left_with_no_tests_is_refused_before_pytest_runs(tmp_path):
    # One unweighted file over two parts is cut in two; with one test in it,
    # the second piece is empty. pytest given no path would collect the
    # working directory instead of nothing.
    r, calls = _run(_tree(tmp_path, ["test/test_a.py"]), "--shard", "2/2", STAND_IN_TESTS="1")
    assert r.returncode == 1
    assert "run-tests.sh: shard 2/2 has no tests left to run." in r.stderr
    assert [
        c for c in calls if c[:1] == ["run"] and "python3" in c and "--collect-only" not in c
    ] == []
