# SPDX-License-Identifier: Apache-2.0
"""goal_state.py in isolation — plain file I/O, no ROS dependency."""

import json

from fleetless_bridge.goal_state import (
    load_mapping,
    load_terminal_observations,
    load_terminal_statuses,
    save_mapping,
)


def test_round_trips_a_mapping(tmp_path):
    path = tmp_path / "goal_state.json"
    mapping = {"job-1": ("drive_to", "goal-a"), "job-2": ("dock", "goal-b")}
    save_mapping(path, mapping)
    assert load_mapping(path) == mapping


def test_terminal_observation_round_trips_alongside_legacy_mapping_entries(tmp_path):
    path = tmp_path / "goal_state.json"
    mapping = {"job-1": ("drive_to", "goal-a"), "job-2": ("dock", "goal-b")}
    save_mapping(path, mapping, {"job-1": 1793574000.25})
    assert load_mapping(path) == mapping
    assert load_terminal_observations(path) == {"job-1": 1793574000.25}
    assert json.loads(path.read_text(encoding="utf-8"))["job-2"] == ["dock", "goal-b"]


def test_invalid_observation_does_not_discard_a_valid_goal_mapping(tmp_path):
    path = tmp_path / "goal_state.json"
    path.write_text(json.dumps({"job-1": ["drive_to", "goal-a", "bad"]}), encoding="utf-8")
    assert load_mapping(path) == {"job-1": ("drive_to", "goal-a")}
    assert load_terminal_observations(path) == {}


def test_a_terminal_status_round_trips_as_the_fourth_element(tmp_path):
    """How the goal ended, beside when (fleetless#1487); the status alone,
    never the result."""
    path = tmp_path / "goal_state.json"
    mapping = {"job-1": ("drive_to", "goal-a"), "job-2": ("dock", "goal-b"), "job-3": ("x", "g")}
    save_mapping(
        path,
        mapping,
        {"job-1": 1793574000.25, "job-2": 1793574001.0},
        {"job-1": "aborted", "job-3": "succeeded"},
    )
    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["job-1"] == ["drive_to", "goal-a", 1793574000.25, "aborted"]
    assert raw["job-2"] == ["dock", "goal-b", 1793574001.0]
    # A status needs its observation: without one it is not written.
    assert raw["job-3"] == ["x", "g"]
    assert load_mapping(path) == mapping
    assert load_terminal_observations(path) == {"job-1": 1793574000.25, "job-2": 1793574001.0}
    assert load_terminal_statuses(path) == {"job-1": "aborted"}


def test_two_and_three_element_entries_still_read(tmp_path):
    path = tmp_path / "goal_state.json"
    path.write_text(
        json.dumps({"job-1": ["drive_to", "goal-a"], "job-2": ["dock", "goal-b", 1793574000.5]}),
        encoding="utf-8",
    )
    assert load_mapping(path) == {"job-1": ("drive_to", "goal-a"), "job-2": ("dock", "goal-b")}
    assert load_terminal_observations(path) == {"job-2": 1793574000.5}
    assert load_terminal_statuses(path) == {}


def test_each_stored_status_reads_and_an_unknown_one_is_ignored(tmp_path):
    path = tmp_path / "goal_state.json"
    entries = {
        "job-s": ["a", "g1", 1.5, "succeeded"],
        "job-a": ["a", "g2", 1.5, "aborted"],
        "job-c": ["a", "g3", 1.5, "cancelled"],
        "job-x": ["a", "g4", 1.5, "exploded"],
    }
    path.write_text(json.dumps(entries), encoding="utf-8")
    assert load_terminal_statuses(path) == {
        "job-s": "succeeded",
        "job-a": "aborted",
        "job-c": "cancelled",
    }
    # An unknown status costs only the status: the mapping and the time stay.
    assert load_mapping(path)["job-x"] == ("a", "g4")
    assert load_terminal_observations(path)["job-x"] == 1.5


def test_a_missing_file_loads_as_empty(tmp_path):
    assert load_mapping(tmp_path / "does-not-exist.json") == {}


def test_a_corrupt_file_loads_as_empty_rather_than_raising(tmp_path):
    path = tmp_path / "goal_state.json"
    path.write_text("{not valid json", encoding="utf-8")
    assert load_mapping(path) == {}


def test_a_truncated_entry_is_dropped_not_fatal(tmp_path):
    path = tmp_path / "goal_state.json"
    path.write_text(
        json.dumps({"job-1": ["drive_to"], "job-2": ["dock", "goal-b"]}), encoding="utf-8"
    )
    assert load_mapping(path) == {"job-2": ("dock", "goal-b")}


def test_save_is_atomic_no_temp_file_left_behind(tmp_path):
    path = tmp_path / "goal_state.json"
    save_mapping(path, {"job-1": ("drive_to", "goal-a")})
    assert sorted(p.name for p in tmp_path.iterdir()) == ["goal_state.json"]


def test_save_creates_the_parent_directory(tmp_path):
    path = tmp_path / "nested" / "goal_state.json"
    save_mapping(path, {})
    assert path.exists()


def test_an_empty_mapping_round_trips(tmp_path):
    path = tmp_path / "goal_state.json"
    save_mapping(path, {})
    assert load_mapping(path) == {}


def test_save_fsyncs_the_file_and_its_directory(tmp_path, monkeypatch):
    """`os.replace` alone is atomic against a crash of this process, not
    against a power loss: without an fsync of the data before the rename
    and of the directory after it, the rename can reach the disk before
    the bytes it points at, and the next boot reads an empty or truncated
    mapping — every own job's restart survival gone at once."""
    import os

    from fleetless_bridge import goal_state

    synced = []
    real_fsync = os.fsync

    def recording_fsync(fd):
        synced.append(os.path.realpath("/proc/self/fd/{}".format(fd)))
        real_fsync(fd)

    monkeypatch.setattr(goal_state.os, "fsync", recording_fsync)
    path = tmp_path / "goal_state.json"
    save_mapping(path, {"job-1": ("drive_to", "goal-a")})
    assert synced == [str(path) + ".tmp", str(tmp_path)]
