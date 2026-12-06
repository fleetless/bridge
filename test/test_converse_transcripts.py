# SPDX-License-Identifier: Apache-2.0
"""Recorded sessions between the bridge and the fake cloud, frozen.

`BridgeClient._converse` is the session: the hello, the handshake's three
answers, pings, configs, every command frame, and how each way a session can
end is reported. These tests drive it through scripted sessions against
`fake_cloud.py` and compare what happened with
`fixtures/cloud_frames/converse.golden.json`:

* every frame on the wire, in the order the cloud saw it: `in` is a frame the
  cloud sent the bridge, `out` one the cloud read from it;
* what the client logged, level and sentence, in order;
* every call the duck-typed runtime (`FakeRos`) received;
* what `run()` returned.

**Lockstep, so the order is the bridge's.** Each script reads the bridge's
answer before it sends the next frame, and the recording stops when the
script says it is done, before the test stops the client: what is recorded
does not depend on how fast either side is. The values that move between
runs are written as placeholders: the bridge's version in `hello`, wall-clock
times in milliseconds, the fake cloud's port, and the wait before the next
attempt, which is jittered by design.

`FLEETLESS_WRITE_CLOUD_FRAME_GOLDENS=1` rewrites the golden from the client in
the tree, like the parser's in test_cloud_frame_goldens.py; the change that
reshapes `_converse` must leave it as it is.
"""

import asyncio
import contextlib
import json
import os
import pathlib
import re

import pytest
from aiohttp import WSCloseCode
from fake_cloud import FakeCloud, sequence
from helpers import make_client, run_until
from test_client_datapoints import FakeRos
from test_client_slow_config import CAMERA, BlockingRos
from test_cloud_frame_goldens import CORPUS, decode

import fleetless_bridge.client as client_module
from fleetless_bridge.protocol import (
    CLOSE_CODE_ROBOT_DELETED,
    CLOSE_CODE_SUPERSEDED,
    CLOSE_CODE_TOKEN_ROTATED,
    ApplyError,
    CancelOutcome,
    Unknown,
    parse_cloud_message,
)

GOLDEN = pathlib.Path(__file__).parent / "fixtures" / "cloud_frames" / "converse.golden.json"
WRITE = os.environ.get("FLEETLESS_WRITE_CLOUD_FRAME_GOLDENS") == "1"

JOB_ID = "3f1e9a2c-6d4b-4f0a-9c8e-1b2a3c4d5e6f"
SYNC_ID = "7d0c5e1a-2b3c-4d5e-8f60-718293a4b5c6"
CAMERA_START = {
    "slug": "front",
    "url": "wss://livekit.example",
    "room": "room-1",
    "token": "lk-token",
    "request_id": "req-start",
}
# A garbled frame and one from a future protocol: both are read and dropped.
GARBAGE = ["not json at all", '{"type":"something_from_2027","x":1}', '{"type":"ping"}']


class _RecordingLog:
    """The client's logger, as a list of `(level, sentence)`."""

    def __init__(self) -> None:
        self.lines = []

    def __getattr__(self, level):
        def record(fmt, *args, **kwargs):
            self.lines.append([level, fmt % args if args else str(fmt)])

        return record


class _Recorder:
    """Wraps the cloud's end of every connection and writes the transcript."""

    def __init__(self) -> None:
        self.frames = []
        self.done = False

    def session(self, session):
        recorder, socket = self, session._ws
        index = sum(1 for f in self.frames if f[0] == "connect")
        self.frames.append(["connect", index])

        class _Socket:
            async def recv(self):
                frame = await socket.recv()
                if not recorder.done:
                    recorder.frames.append(["out", _normalise(frame)])
                return frame

            async def send(self, payload):
                if not recorder.done:
                    recorder.frames.append(["in", payload])
                await socket.send(payload)

            async def close(self, code=1000, reason=""):
                if not recorder.done:
                    recorder.frames.append(["close", code, reason])
                await socket.close(code, reason)

            def abort(self):
                socket.abort()

        session._ws = _Socket()
        return session

    def recorded(self, behaviour):
        async def run(session):
            await behaviour(self.session(session))

        return run

    async def finish(self, session):
        """The end of a script: stop recording, then hold the line open."""
        self.done = True
        await session.drain()


# Any integer this large is a wall-clock time in milliseconds (2001 onwards).
_EPOCH_MS = 10**12


def _without_clock(value):
    if isinstance(value, dict):
        return {key: _without_clock(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_without_clock(item) for item in value]
    if isinstance(value, int) and not isinstance(value, bool) and value >= _EPOCH_MS:
        return "<epoch ms>"
    return value


def _normalise(frame):
    if not isinstance(frame, str):
        return {"binary_bytes": len(frame)}
    payload = _without_clock(json.loads(frame))
    if payload.get("type") == "hello":
        payload["bridge_version"] = "<bridge_version>"
    return payload


_DELAY = re.compile(r"\bin \d+(\.\d+)? ?s\b")
_PORT = re.compile(r"ws://127\.0\.0\.1:\d+")
# `%s` of an IntEnum is `WSCloseCode.ABNORMAL_CLOSURE` on Humble's Python 3.10
# and `1006` from 3.11 on: one golden for every distribution takes the number.
_CLOSE_CODE = re.compile(r"WSCloseCode\.(\w+)")


def _log_line(line):
    level, text = line
    text = _CLOSE_CODE.sub(lambda m: str(int(WSCloseCode[m.group(1)])), text)
    return [level, _DELAY.sub("in <delay>", _PORT.sub("<cloud url>", text))]


def _ros_calls(ros):
    if ros is None:
        return None
    return {
        name: repr(value)
        for name, value in sorted(vars(ros).items())
        if name.endswith("_calls") or name == "cancel_own_only"
    }


def _run(monkeypatch, behaviours, ros=None, **overrides):
    """Drive one scripted client run and return its transcript."""
    log = _RecordingLog()
    monkeypatch.setattr(client_module, "log", log)
    recorder = _Recorder()
    scripts = [recorder.recorded(b(recorder)) for b in behaviours]

    async def scenario():
        async with FakeCloud(sequence(*scripts)) as cloud:
            client = make_client(cloud, ros=ros, **overrides)
            reason = await run_until(client, lambda: recorder.done, timeout=20.0)
            return reason

    reason = asyncio.run(scenario())
    return {
        "frames": recorder.frames,
        "log": [_log_line(line) for line in log.lines],
        "ros": _ros_calls(ros),
        "returned": repr(reason),
    }


# --- the scripts ----------------------------------------------------------------


def _handshake(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept(
            protocol={"status": "deprecated", "sunset_at": "2027-06-01"},
            bridge={"latest_version": "9.9.9"},
        )
        await s.ping(7, latency_ms=12, lag_ms=3)
        await s.recv_pong()
        await s.send_config(1, {})
        await s.recv_config_applied()
        for text in GARBAGE:
            await s.send_raw(text)
        await s.ping(8)
        await s.recv_pong()
        await rec.finish(s)

    return script


def _ping_before_config(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.ping(1)
        await s.recv_pong()
        await s.ping(2)
        await s.recv_pong()
        await s.send_config(1, {})
        await s.recv_config_applied()
        await rec.finish(s)

    return script


def _refuse(code, then_close=None):
    def make(rec):
        async def script(s):
            await s.recv_hello()
            await s.reject(code, "refused by the recorded cloud")
            if then_close is not None:
                await s.close(then_close, code)
            await s.drain()

        return script

    return make


def _close_after_greeting(code):
    def make(rec):
        async def script(s):
            await s.recv_hello()
            await s.accept()
            await s.ping(1)
            await s.recv_pong()
            await s.close(code, "recorded close")

        return script

    return make


def _abort_after_greeting(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.ping(1)
        await s.recv_pong()
        rec.frames.append(["abort"])
        s.abort()

    return script


def _accept_and_finish(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.ping(99)
        await s.recv_pong()
        await rec.finish(s)

    return script


def _config_then_close(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.send_config(1, {})
        await s.recv_config_applied()
        await s.ping(1)
        await s.recv_pong()
        await s.close(1011, "recorded close")

    return script


def _say_nothing(rec):
    async def script(s):
        await s.recv_hello()
        await asyncio.sleep(1.0)

    return script


def _greet_then_say_nothing(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.ping(1)
        await s.recv_pong()
        await asyncio.sleep(1.0)

    return script


def _slow_config(ros):
    def make(rec):
        async def script(s):
            await s.recv_hello()
            await s.accept()
            await s.send_config(1, {}, cameras={"front": CAMERA})
            await ros.entered.wait()
            await s.ping(7)
            await s.recv_pong()
            await s.send_config(2, {})
            await s.ping(8)
            await s.recv_pong()
            ros.release.set()
            await s.recv_config_applied()
            await s.recv_config_applied()
            await rec.finish(s)

        return script

    return make


def _jobs(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.send_config(
            1,
            {},
            actions={"drive_to": {"ros_name": "/drive_to", "type": "nav2_msgs/action/Drive"}},
        )
        await s.recv_config_applied()
        await s.send_invoke(JOB_ID, "drive_to", {"speed": 0.5}, patience_ms=5000)
        await s.ping(1)
        await s.recv_pong()
        await s.send_cancel("drive_to", request_id="cancel-1")
        await s.recv_cancel_result()
        await s.send_cancel("drive_to", job_id=JOB_ID, request_id="cancel-2", own_only=True)
        await s.recv_cancel_result()
        await s.send_publish("cmd_vel", {"linear": {"x": 0.1}})
        await s.send_job_query("query-1", [JOB_ID, "4a2b1c3d-0000-4000-8000-000000000001"])
        await s.recv_job_status()
        await s.send_camera_start(**CAMERA_START)
        await s.send_camera_stop("front", request_id="req-stop")
        await s.send_asset_request(SYNC_ID, "https://cloud.example/up", "tok", ["a.dae"])
        await s.send_introspect_request("intro-1")
        await s.recv_introspect()
        await s.send_type_request("types-1", ["std_msgs/msg/String"])
        await s.recv_type_definitions()
        await s.ping(2)
        await s.recv_pong()
        await rec.finish(s)

    return script


def _jobs_without_ros(rec):
    async def script(s):
        await s.recv_hello()
        await s.accept()
        await s.send_invoke(JOB_ID, "drive_to", {}, patience_ms=5000)
        await s.send_cancel("drive_to", request_id="cancel-1")
        await s.recv_cancel_result()
        await s.send_publish("cmd_vel", {})
        await s.send_job_query("query-1", [JOB_ID])
        await s.recv_job_status()
        await s.send_camera_start(**CAMERA_START)
        await s.send_camera_stop("front")
        await s.send_asset_request(SYNC_ID, "https://cloud.example/up", "tok")
        await s.ping(3)
        await s.recv_pong()
        await rec.finish(s)

    return script


def _scenarios():
    """`name -> (behaviours, ros factory, client overrides)`."""
    quick = {"handshake_timeout": 0.3, "idle_timeout": 0.3}
    return {
        "handshake": ([_handshake], lambda: None, {}),
        "handshake with a runtime": ([_handshake], FakeRos, {}),
        "a ping before any config": ([_ping_before_config], FakeRos, {}),
        "a rejected token": ([_refuse("invalid_token")], lambda: None, {}),
        "a refused protocol version": ([_refuse("protocol_mismatch")], lambda: None, {}),
        "a refusal for now, then a greeting": (
            [_refuse("server_busy"), _accept_and_finish],
            lambda: None,
            {},
        ),
        "a refusal and a close, then a greeting": (
            [_refuse("server_busy", then_close=1013), _accept_and_finish],
            lambda: None,
            {},
        ),
        "reconnect after a dropped session": (
            [_close_after_greeting(1011), _accept_and_finish],
            FakeRos,
            {},
        ),
        "the cloud's process dies": (
            [_abort_after_greeting, _accept_and_finish],
            FakeRos,
            {},
        ),
        "superseded": ([_close_after_greeting(CLOSE_CODE_SUPERSEDED)], FakeRos, {}),
        "robot deleted": ([_close_after_greeting(CLOSE_CODE_ROBOT_DELETED)], lambda: None, {}),
        "token rotated": ([_close_after_greeting(CLOSE_CODE_TOKEN_ROTATED)], lambda: None, {}),
        "no answer to the hello": ([_say_nothing, _accept_and_finish], lambda: None, quick),
        "a session that goes quiet": (
            [_greet_then_say_nothing, _accept_and_finish],
            lambda: None,
            quick,
        ),
        # The two flags a session keeps start over on each connection: the
        # second session's ping before its config is still the first.
        "a config, then a reconnect with a ping before any config": (
            [_config_then_close, _ping_before_config],
            FakeRos,
            {},
        ),
        # A session greeted before the reconnect still waits for its own
        # greeting by the handshake's clock, not the idle one.
        "a greeting, then a reconnect the cloud does not answer": (
            [_close_after_greeting(1011), _say_nothing, _accept_and_finish],
            lambda: None,
            {"handshake_timeout": 0.3, "idle_timeout": 5.0},
        ),
        "slow config": (None, BlockingRos, {}),
        "job frames": ([_jobs], lambda: FakeRos(cancel_outcome=CancelOutcome(goals=[])), {}),
        "job frames without a runtime": ([_jobs_without_ros], lambda: None, {}),
        "a config the runtime refuses part of": (
            [_jobs],
            lambda: FakeRos(
                apply_action_errors=[
                    ApplyError(slug="drive_to", kind="action", code="unknown_type", message="no")
                ]
            ),
            {},
        ),
    }


SCENARIOS = _scenarios()


def _transcript(monkeypatch, name):
    behaviours, make_ros, overrides = SCENARIOS[name]
    ros = make_ros()
    if behaviours is None:
        behaviours = [_slow_config(ros)]
    return _run(monkeypatch, behaviours, ros=ros, **overrides)


def _load():
    return json.loads(GOLDEN.read_text()) if GOLDEN.exists() else {}


@pytest.mark.skipif(not WRITE, reason="writes the golden only when asked to")
def test_write_the_golden(monkeypatch):
    golden = {name: _transcript(monkeypatch, name) for name in SCENARIOS}
    GOLDEN.write_text(json.dumps(golden, indent=1, ensure_ascii=False) + "\n")


@pytest.mark.parametrize("name", sorted(SCENARIOS))
def test_the_session_goes_as_recorded(monkeypatch, name):
    expected = _load().get(name)
    assert expected is not None, "no golden for {!r}".format(name)
    assert _transcript(monkeypatch, name) == expected


def test_every_scenario_has_a_golden_and_every_golden_a_scenario():
    assert sorted(_load()) == sorted(SCENARIOS)


def test_every_frame_class_the_parser_returns_has_a_handler_of_its_own():
    """The session finds a frame's handler by its exact class, so a frame
    class without an entry, a subclass of one included, is ignored as if it
    were `Unknown`. Every class the corpus parses to has its entry."""
    returned = set()
    for case in json.loads(CORPUS.read_text())["cases"]:
        with contextlib.suppress(Exception):
            returned.add(type(parse_cloud_message(decode(case))))
    assert len(returned) == 14
    assert returned - set(client_module._FRAME_HANDLERS) == {Unknown}
