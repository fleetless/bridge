# SPDX-License-Identifier: Apache-2.0
"""`HardwareH264Encoder`: the encoder a live session gets when `live.encoder`
is not `software`.

Three things are its own and are tested here: which chain it picks and what
it remembers about the ones that failed, the fallback to aiortc's libx264
inside the same object, and the bitrate rule. The pipeline it drives is
`test_live_encoder_pipeline.py`'s subject, the seam it is installed through
is `test_live_encoder_seam.py`'s.

Where the question is what comes out, the real pipeline runs over the
software stand-in, and at the end of the file the real sender of this
distribution's aiortc sends it to a second peer connection. Where the
question is which chain gets built, a pipeline factory records the answer.
"""

import asyncio  # noqa: I001
import json
import logging
import pathlib
import subprocess
import sys
import threading
import time

import av
import numpy as np
import pytest
from aiortc.codecs import h264
from aiortc.codecs.h264 import H264Encoder

from aiortc.rtp import is_rtcp

from fleetless_bridge import live, live_encoder
from fleetless_bridge.live import ENCODER_CLAMP_BPS, SENDER_ENCODER_ATTR, LiveStartError
from fleetless_bridge.protocol import LIVE_DEFAULTS
from fleetless_bridge.live_encoder import (
    CHAINS,
    MAX_BITRATE_BPS,
    MIN_BITRATE_BPS,
    STAND_IN,
    ChainFailed,
    ChainMemory,
    HardwareH264Encoder,
    Pipeline,
    build_encoder,
    chains_for,
    forget_chains,
)
from test_live import _FakeSignal, _FakeTrack, _publisher, _turn_failure, _turn_join
from test_live_encoder_pipeline import (
    FPS,
    Patient,
    HEIGHT,
    NAL_IDR,
    NAL_PPS,
    NAL_SLICE,
    NAL_SPS,
    WIDTH,
    _variant,
    moving_frame,
    moving_picture,
)
from test_live_encoder_seam import (
    NAL_FU_A,
    _loopback,
    _SeamConnection,
    _until,
)

JETSON = CHAINS["nvenc"][0]


@pytest.fixture(autouse=True)
def _a_process_that_has_learned_nothing():
    """The memory of the chains is the process's. No test starts with what
    another one learned, and none leaves anything behind."""
    forget_chains()
    yield
    forget_chains()


class _Logged(logging.Handler):
    """What `fleetless_bridge.live_encoder` logs, on a handler of the
    test's own (pytest disables propagation for the loggers here)."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append((record.levelno, record.getMessage()))

    def at(self, level):
        return [message for levelno, message in self.records if levelno == level]


@pytest.fixture
def logged():
    handler = _Logged()
    watched = logging.getLogger("fleetless_bridge.live_encoder")
    previous = watched.level
    watched.addHandler(handler)
    watched.setLevel(logging.DEBUG)
    try:
        yield handler
    finally:
        watched.removeHandler(handler)
        watched.setLevel(previous)


class _Recording(HardwareH264Encoder):
    """The encoder, with a record of what each frame became: whether a
    keyframe was asked for, and the NAL unit types that came out."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.calls = []
        self.units = []

    def _units(self, frame, force_keyframe):
        units = super()._units(frame, force_keyframe)
        self.calls.append((force_keyframe, [unit[0] & 0x1F for unit in units]))
        self.units.append(units)
        return units


def _stand_in(cls=_Recording, chains=(STAND_IN,), backend="nvenc", **kwargs):
    kwargs.setdefault("fps", FPS)
    kwargs.setdefault("memory", ChainMemory())
    return cls(backend, chains, **kwargs)


def _soon(condition, seconds=10.0):
    """A pipeline that is given up is closed in a thread of its own. Waits
    for what that thread does, and says whether it happened."""
    deadline = time.monotonic() + seconds
    while not condition() and time.monotonic() < deadline:
        time.sleep(0.005)
    return condition()


def _decodes(units_per_frame):
    """How many pictures aiortc's own decoder library makes of each frame's
    NAL units, as one stream."""
    decoder = av.CodecContext.create("h264", "r")
    return [
        len(decoder.decode(av.Packet(b"".join(b"\x00\x00\x00\x01" + unit for unit in units))))
        for units in units_per_frame
    ]


# --- a pipeline factory that only records ---------------------------------------

_CANNED_UNIT = (
    b"\x00\x00\x00\x01\x67sps" + b"\x00\x00\x00\x01\x68pps" + b"\x00\x00\x00\x01\x65picture"
)


class _FakePipeline:
    def __init__(self, chain, *, width, height, bitrate_bps, fail_encode=None, fail_after=None):
        self.chain = chain
        self.size = (width, height)
        self.bitrate_bps = bitrate_bps
        self.bitrates = []
        self.frames = 0
        self.close_calls = 0
        self._fail_encode = fail_encode
        self._fail_after = fail_after

    def encode(self, frame, force_keyframe):
        self.frames += 1
        if self._fail_encode is not None:
            raise ChainFailed(self._fail_encode)
        if self._fail_after is not None and self.frames > self._fail_after:
            raise ChainFailed("the chip gave up")
        return _CANNED_UNIT

    def set_bitrate(self, bitrate_bps):
        self.bitrate_bps = bitrate_bps
        self.bitrates.append(bitrate_bps)

    def close(self):
        self.close_calls += 1


class _Factory:
    """Builds `_FakePipeline`s and says which chains it was asked for.
    `outcomes` maps a chain's name to what happens: `works`, a reason it
    cannot be built for, `silent`, or `works-then-fails`. Anything not named
    cannot be built."""

    def __init__(self, outcomes=None):
        self.outcomes = dict(outcomes or {})
        self.asked = []
        self.built = []

    def __call__(self, chain, *, width, height, fps, bitrate_bps, frame_timeout_s):
        self.asked.append(chain.name)
        outcome = self.outcomes.get(
            chain.name, "GStreamer has no element {!r}".format(chain.encoder)
        )
        kwargs = {}
        if outcome == "silent":
            kwargs["fail_encode"] = "no access unit within 1 s of a frame"
        elif outcome == "works-then-fails":
            kwargs["fail_after"] = 3
        elif outcome != "works":
            raise ChainFailed(outcome)
        pipeline = _FakePipeline(
            chain, width=width, height=height, bitrate_bps=bitrate_bps, **kwargs
        )
        self.built.append(pipeline)
        return pipeline


# --- selection ---------------------------------------------------------------------


def test_software_builds_no_encoder_at_all():
    """`software` is aiortc's own encoder, VP8 or H.264 as negotiated: the
    publisher is handed nothing, so it sets nothing and restricts nothing."""
    assert build_encoder("software", fps=15) is None


@pytest.mark.parametrize("setting", ["auto", "nvenc", "vaapi", "v4l2"])
def test_every_other_setting_builds_the_encoder_over_its_chains_and_nothing_else_yet(setting):
    encoder = build_encoder(setting, fps=2)
    try:
        assert type(encoder) is HardwareH264Encoder and isinstance(encoder, H264Encoder)
        assert encoder._chains == chains_for(setting) and encoder._chains
        assert encoder._fps == 2
        # No pipeline, no probe and no `gi` before the first frame.
        assert encoder.chain is None and not encoder.software
    finally:
        encoder.close()


def test_vaapi_tries_va_then_its_low_power_encoder_then_gstreamer_vaapi(logged):
    # An Intel chip that encodes H.264 only on its low-power entrypoint has
    # `vah264lpenc` and no `vah264enc`: the second chain is the one for it.
    factory = _Factory()
    encoder = _stand_in(chains=chains_for("vaapi"), backend="vaapi", pipeline_factory=factory)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert factory.asked == ["vaapi/va", "vaapi/va-lp", "vaapi/vaapi"]
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    said = [
        "vaapi/va cannot be built: GStreamer has no element 'vah264enc'",
        "vaapi/va-lp cannot be built: GStreamer has no element 'vah264lpenc'",
        "vaapi/vaapi cannot be built: GStreamer has no element 'vaapih264enc'",
    ]
    positions = [warnings[0].index(sentence) for sentence in said]
    assert positions == sorted(positions)
    assert warnings[0].startswith("live.encoder=vaapi: no hardware encoder could be used (")


def test_the_low_power_chain_is_the_va_chain_with_the_other_element():
    va, low_power = CHAINS["vaapi"][0], CHAINS["vaapi"][1]
    assert (va.name, low_power.name) == ("vaapi/va", "vaapi/va-lp")
    assert low_power.encoder == "vah264lpenc"
    assert low_power.elements == ("videoconvert", "vah264lpenc")
    for field in ("backend", "convert", "settings", "bitrate", "caps", "keyframe"):
        assert getattr(low_power, field) == getattr(va, field), field


def test_auto_tries_nvenc_then_vaapi_then_v4l2_and_then_software(logged):
    factory = _Factory()
    encoder = _stand_in(chains=chains_for("auto"), backend="auto", pipeline_factory=factory)
    payloads, _ = encoder.encode(moving_frame(0), False)
    encoder.close()
    assert factory.asked == [
        "nvenc/jetson",
        "nvenc/desktop",
        "vaapi/va",
        "vaapi/va-lp",
        "vaapi/vaapi",
        "v4l2",
    ]
    assert encoder.software and payloads
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert warnings[0].startswith("live.encoder=auto: no hardware encoder could be used (")
    for name, element in [
        ("nvenc/jetson", "nvv4l2h264enc"),
        ("nvenc/desktop", "nvh264enc"),
        ("vaapi/va", "vah264enc"),
        ("vaapi/va-lp", "vah264lpenc"),
        ("vaapi/vaapi", "vaapih264enc"),
        ("v4l2", "v4l2h264enc"),
    ]:
        assert (
            "{} cannot be built: GStreamer has no element '{}'".format(name, element) in warnings[0]
        )
    assert "software H.264" in warnings[0]


def test_the_first_chain_that_encodes_the_first_frame_carries_the_session(logged):
    factory = _Factory({"nvenc/desktop": "works", "vaapi/va": "works"})
    encoder = _stand_in(chains=chains_for("auto"), backend="auto", pipeline_factory=factory)
    for index in range(4):
        encoder.encode(moving_frame(index), False)
    assert factory.asked == ["nvenc/jetson", "nvenc/desktop"]  # built once, and nothing after it
    assert encoder.chain.name == "nvenc/desktop" and not encoder.software
    assert factory.built[0].frames == 4
    assert logged.at(logging.WARNING) == []
    assert logged.at(logging.INFO) == ["live.encoder=auto: encoding with nvenc/desktop"]
    encoder.close()
    assert factory.built[0].close_calls == 1 and encoder.chain is None


def test_a_chain_that_builds_and_returns_nothing_is_a_failed_probe_and_the_next_is_tried():
    factory = _Factory({"nvenc/jetson": "silent", "nvenc/desktop": "works"})
    encoder = _stand_in(chains=CHAINS["nvenc"], pipeline_factory=factory)
    encoder.encode(moving_frame(0), False)
    assert factory.asked == ["nvenc/jetson", "nvenc/desktop"]
    assert _soon(
        lambda: factory.built[0].close_calls == 1
    )  # the one that failed is not left running
    assert encoder.chain.name == "nvenc/desktop"
    encoder.close()


# --- what the process remembers -------------------------------------------------


def test_a_chain_that_failed_is_not_built_again_in_the_same_process(logged):
    memory = ChainMemory()
    first = _Factory({"nvenc/desktop": "works"})
    encoder = _stand_in(chains=CHAINS["nvenc"], memory=memory, pipeline_factory=first)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert first.asked == ["nvenc/jetson", "nvenc/desktop"]

    second = _Factory({"nvenc/desktop": "works"})
    encoder = _stand_in(chains=CHAINS["nvenc"], memory=memory, pipeline_factory=second)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert second.asked == ["nvenc/desktop"]
    assert memory.working == "nvenc/desktop"
    assert logged.at(logging.WARNING) == []


def test_with_every_chain_known_bad_nothing_is_probed_and_the_session_still_says_why(logged):
    memory = ChainMemory()
    _stand_in(chains=CHAINS["nvenc"], memory=memory, pipeline_factory=_Factory()).encode(
        moving_frame(0), False
    )
    assert len(logged.at(logging.WARNING)) == 1

    again = _Factory()
    encoder = _stand_in(chains=CHAINS["nvenc"], memory=memory, pipeline_factory=again)
    payloads, _ = encoder.encode(moving_frame(0), False)
    encoder.close()
    assert again.asked == []  # a missing chip is not looked for at every start
    assert payloads and encoder.software
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 2
    assert (
        "nvenc/jetson cannot be built: GStreamer has no element 'nvv4l2h264enc' "
        "(known from an earlier start)"
    ) in warnings[1]
    assert warnings[1].endswith(
        "Until live.encoder changes or the bridge restarts, a chain that cannot be built is "
        "not tried again, and one that did not encode a picture is not tried again for "
        "pictures of that size."
    )


def test_forgetting_the_chains_makes_the_next_start_probe_again():
    """What the runtime does when `live.encoder` changes. The default memory
    is the process's, so this one test uses it."""
    factory = _Factory()
    encoder = HardwareH264Encoder("nvenc", CHAINS["nvenc"], fps=FPS, pipeline_factory=factory)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert encoder._memory is live_encoder.MEMORY
    assert live_encoder.MEMORY.candidates(CHAINS["nvenc"], (WIDTH, HEIGHT))[0] == []

    forget_chains()
    to_try, known_bad = live_encoder.MEMORY.candidates(CHAINS["nvenc"], (WIDTH, HEIGHT))
    assert [chain.name for chain in to_try] == ["nvenc/jetson", "nvenc/desktop"] and known_bad == {}
    factory = _Factory()
    encoder = HardwareH264Encoder("nvenc", CHAINS["nvenc"], fps=FPS, pipeline_factory=factory)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert factory.asked == ["nvenc/jetson", "nvenc/desktop"]


def test_the_chain_that_worked_is_tried_first():
    memory = ChainMemory()
    memory.worked(CHAINS["v4l2"][0])
    to_try, known_bad = memory.candidates(chains_for("auto"), (WIDTH, HEIGHT))
    assert [chain.name for chain in to_try] == [
        "v4l2",
        "nvenc/jetson",
        "nvenc/desktop",
        "vaapi/va",
        "vaapi/va-lp",
        "vaapi/vaapi",
    ]
    assert known_bad == {}
    # A picture of one size it did not take leaves it the one that works.
    memory.did_not_encode(CHAINS["v4l2"][0], (7680, 4320), "too large")
    assert memory.working == "v4l2"
    assert memory.candidates(chains_for("auto"), (WIDTH, HEIGHT))[0][0].name == "v4l2"
    memory.cannot_be_built(CHAINS["v4l2"][0], "gone")
    assert memory.working is None
    to_try, known_bad = memory.candidates(chains_for("auto"), (WIDTH, HEIGHT))
    assert to_try[0].name == "nvenc/jetson" and known_bad == {"v4l2": "v4l2 cannot be built: gone"}


def test_a_chain_that_stops_after_its_probe_is_probed_again_at_the_next_start(logged):
    memory = ChainMemory()
    factory = _Factory({"nvenc/jetson": "works-then-fails"})
    encoder = _stand_in(chains=CHAINS["nvenc"], memory=memory, pipeline_factory=factory)
    for index in range(6):
        payloads, _ = encoder.encode(moving_frame(index), False)
        assert payloads
    encoder.close()
    assert encoder.software and _soon(lambda: factory.built[0].close_calls == 1)
    warnings = logged.at(logging.WARNING)
    assert warnings == [
        "live.encoder=nvenc: nvenc/jetson stopped working (the chip gave up). "
        "The rest of this session is encoded in software H.264."
    ]
    # Forgotten as working, not marked bad: minutes of video are not a
    # missing chip.
    assert memory.working is None
    assert [chain.name for chain in memory.candidates(CHAINS["nvenc"], (WIDTH, HEIGHT))[0]] == [
        "nvenc/jetson",
        "nvenc/desktop",
    ]
    # And the mid-session failure did not go looking for another chain.
    assert factory.asked == ["nvenc/jetson"]


def test_a_chain_that_cannot_be_built_is_known_bad_for_a_picture_of_any_size():
    memory = ChainMemory()
    first = _Factory()
    encoder = _stand_in(chains=(JETSON,), memory=memory, pipeline_factory=first)
    encoder.encode(moving_frame(0), False)
    encoder.close()
    assert first.asked == ["nvenc/jetson"]

    second = _Factory()
    encoder = _stand_in(chains=(JETSON,), memory=memory, pipeline_factory=second)
    encoder.encode(moving_frame(0, width=160, height=120), False)
    encoder.close()
    assert second.asked == [] and encoder.software


# A chain that takes pictures 320 wide and no others: a caps filter refuses
# the rest when the first buffer arrives, the way an encoder refuses a size it
# was not made for. It builds and starts for any size.
_ONLY_320_WIDE = None


def _only_320_wide():
    global _ONLY_320_WIDE
    if _ONLY_320_WIDE is None:
        _ONLY_320_WIDE = _variant(
            name="stand-in/only-320", convert="videoconvert ! video/x-raw,width=320"
        )
    return _ONLY_320_WIDE


def test_a_picture_a_chain_does_not_take_is_that_picture_size_s_problem_and_no_other_s(logged):
    """One camera with a picture the chip refuses must not switch the chip
    off for the cameras beside it."""
    chain = _only_320_wide()
    memory = ChainMemory()
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    def session(width, height):
        encoder = _stand_in(
            chains=(chain,), memory=memory, pipeline_factory=factory, frame_timeout_s=0.5
        )
        try:
            payloads = [
                encoder.encode(moving_frame(index, width=width, height=height), False)[0]
                for index in range(3)
            ]
            return all(payloads), encoder.chain, encoder.software
        finally:
            encoder.close()

    # The odd camera: software, and the warning says what was refused.
    assert session(160, 120) == (True, None, True)
    assert [pipeline.size for pipeline in built] == [(160, 120)]
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert "stand-in/only-320 did not encode a 160x120 picture: " in warnings[0]
    assert "cannot be built" not in warnings[0].split("). ")[0]

    # The camera beside it: probed, and on the chain.
    assert session(WIDTH, HEIGHT) == (True, chain, False)
    assert [pipeline.size for pipeline in built] == [(160, 120), (WIDTH, HEIGHT)]
    assert len(logged.at(logging.WARNING)) == 1
    assert memory.working == chain.name

    # The odd camera again: not probed a second time, and told why.
    assert session(160, 120) == (True, None, True)
    assert len(built) == 2
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 2
    assert "stand-in/only-320 did not encode a 160x120 picture: " in warnings[1]
    assert "(known from an earlier start)" in warnings[1]
    # And the one that works still does, and is still tried first.
    assert session(WIDTH, HEIGHT) == (True, chain, False)
    assert _soon(lambda: [pipeline.final_state for pipeline in built] == ["null"] * 3)


def test_a_size_refused_while_the_pipeline_starts_is_that_size_s_problem_too(logged):
    """The same refusal, seen a moment earlier: by the constructor and not
    by the first frame. It used to be recorded as a chain that cannot be
    built, which is for every camera."""
    memory = ChainMemory()
    refused = _stand_in(memory=memory, pipeline_factory=Patient)
    try:
        payloads, _ = refused.encode(moving_frame(0, width=641, height=480), False)  # noqa: RUF059
    finally:
        refused.close()
    assert refused.software
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert "stand-in/x264 did not encode a 641x480 picture: enc: " in warnings[0]
    assert "cannot be built" not in warnings[0].split("). ")[0]
    # Known for that size, and for no other.
    assert memory.candidates((STAND_IN,), (641, 480))[0] == []
    assert memory.candidates((STAND_IN,), (WIDTH, HEIGHT)) == ([STAND_IN], {})
    beside = _stand_in(memory=memory)
    try:
        assert beside.encode(moving_frame(0), False)[0]
        assert beside.chain is STAND_IN and not beside.software
    finally:
        beside.close()
    assert len(logged.at(logging.WARNING)) == 1


def test_the_first_camera_of_a_process_cannot_switch_the_chain_off_for_the_others():
    """A fresh interpreter, because the first pipeline of a process is the
    one whose streaming thread wins the race against its constructor: the
    libraries are cold. A camera of a size the chain refuses starts first,
    and the camera beside it, at 1024x768, still gets the chain."""
    script = (
        "import fractions\n"
        "import av, numpy\n"
        "from fleetless_bridge.live_encoder import STAND_IN, ChainMemory, HardwareH264Encoder\n"
        "def frame(width, height):\n"
        "    made = av.VideoFrame.from_ndarray(numpy.full((height, width, 3), 90, numpy.uint8), format='rgb24')\n"  # noqa: E501
        "    made.pts, made.time_base = 0, fractions.Fraction(1, 90000)\n"
        "    return made\n"
        "memory = ChainMemory()\n"
        "odd = HardwareH264Encoder('nvenc', (STAND_IN,), fps=15, memory=memory, frame_timeout_s=0.5)\n"  # noqa: E501
        "odd.encode(frame(641, 480), False)\n"
        "odd.close()\n"
        "print('ODD', sorted(memory.candidates((STAND_IN,), (641, 480))[1].values()))\n"
        "even = HardwareH264Encoder('nvenc', (STAND_IN,), fps=15, memory=memory)\n"
        "payloads, _ = even.encode(frame(1024, 768), False)\n"
        "print('EVEN', bool(payloads), even.chain.name if even.chain else None, even.software)\n"
        "even.close()\n"
    )
    done = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=str(pathlib.Path(__file__).resolve().parents[1]),
    )
    assert done.returncode == 0, done.stderr[-2000:]
    odd, even = [line for line in done.stdout.splitlines() if line.startswith(("ODD", "EVEN"))]
    assert "did not encode a 641x480 picture" in odd and "cannot be built" not in odd, odd
    assert even == "EVEN True stand-in/x264 False"


@pytest.mark.parametrize("first, second", [((900, 600), (1024, 768)), ((854, 480), (642, 480))])
def test_cameras_of_widths_that_are_not_a_multiple_of_eight_all_encode_on_the_chain(
    logged, first, second
):
    """What a robot with one camera at 854x480 and three at 1024x768 gets:
    every one of them on the chain, and nothing learned about a failure."""
    memory = ChainMemory()
    for width, height in (first, second):
        encoder = _stand_in(memory=memory)
        try:
            for index in range(4):
                payloads, _ = encoder.encode(moving_frame(index, width=width, height=height), False)
                assert payloads
            assert encoder.chain is STAND_IN and not encoder.software, (width, height)
            assert _decodes(encoder.units) == [1] * 4
        finally:
            encoder.close()
    assert logged.at(logging.WARNING) == []
    assert memory.candidates((STAND_IN,), first) == ([STAND_IN], {})


# --- the fallback, with real pipelines and real libx264 -------------------------


def _erroring(after):
    return _variant(
        name="stand-in/errors",
        convert="videoconvert ! identity name=breaks error-after={}".format(after),
        elements=("videoconvert", "identity", "x264enc"),
    )


_SILENT = _variant(
    name="stand-in/silent",
    convert="videoconvert ! identity drop-probability=1.0",
    elements=("videoconvert", "identity", "x264enc"),
)


@pytest.mark.parametrize(
    "chain, reason",
    [
        (JETSON, "nvenc/jetson cannot be built: GStreamer has no element 'nvvidconv'"),
        (_erroring(1), "stand-in/errors did not encode a 320x240 picture: breaks: "),
        (
            _SILENT,
            "stand-in/silent did not encode a 320x240 picture: "
            "no access unit within 0.2 s of a frame",
        ),
    ],
    ids=["cannot-be-built", "errors-on-the-bus", "delivers-nothing"],
)
def test_a_chain_that_fails_its_probe_leaves_software_h264_from_that_very_frame(
    logged, chain, reason
):
    memory = ChainMemory()
    encoder = _stand_in(chains=(chain,), memory=memory, frame_timeout_s=0.2)
    try:
        payloads = [encoder.encode(moving_frame(index), index == 6)[0] for index in range(10)]
    finally:
        encoder.close()
    # Nothing is lost: the frame the probe failed on is already software.
    assert all(payloads)
    assert encoder.software
    assert _decodes(encoder.units) == [1] * 10
    # The first software frame is a keyframe with its parameter sets, and
    # so is one a viewer asks for later, on every aiortc: 1.3.0 would not
    # have made the second by itself.
    assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[0][1])
    assert NAL_IDR in encoder.calls[6][1]
    assert [index for index, (_, types) in enumerate(encoder.calls) if NAL_IDR in types] == [0, 6]
    # One warning for the session: the backend, the chain, the reason.
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert warnings[0].startswith("live.encoder=nvenc: no hardware encoder could be used (")
    assert reason in warnings[0]
    assert memory.candidates((chain,), (WIDTH, HEIGHT))[0] == []


def test_a_chain_that_fails_mid_session_is_followed_by_a_software_keyframe(logged):
    chain = _erroring(4)
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(chains=(chain,), frame_timeout_s=0.3, pipeline_factory=factory)
    try:
        for index in range(8):
            payloads, _ = encoder.encode(moving_frame(index), False)
            assert payloads, index
            if index == 0:
                assert encoder.chain is chain and not encoder.software
    finally:
        encoder.close()
    assert encoder.software
    # Hardware until the element gave up, software from the frame it gave
    # up on, which nobody forced and which is a keyframe all the same.
    failed_at = next(
        index for index, (_, types) in enumerate(encoder.calls) if index and NAL_IDR in types
    )
    assert 2 <= failed_at <= 4
    assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[failed_at][1])
    assert all(NAL_SLICE in types for _, types in encoder.calls[failed_at + 1 :])
    # Two streams, each decodable from its own first keyframe.
    assert _decodes(encoder.units[:failed_at]) == [1] * failed_at
    assert _decodes(encoder.units[failed_at:]) == [1] * (8 - failed_at)
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert warnings[0].startswith("live.encoder=nvenc: stand-in/errors stopped working (breaks: ")
    # The pipeline that was given up is not left holding the device.
    assert _soon(lambda: [pipeline.final_state for pipeline in built] == ["null"])


def test_an_error_on_the_bus_mid_session_ends_the_chain_with_the_frame_it_came_with(logged):
    """The same for a session: the frame whose pipeline reported the error
    is already software, and a keyframe."""
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=factory, memory=memory)
    try:
        for index in range(3):
            assert encoder.encode(moving_frame(index), False)[0]
        pipeline = built[0]
        Gst = pipeline._Gst
        pipeline._bus.post(
            Gst.Message.new_error(
                pipeline._enc,
                pipeline._GLib.Error.new_literal(
                    Gst.StreamError.quark(), "the device went away", Gst.StreamError.FAILED
                ),
                "posted by the test",
            )
        )
        for index in range(3, 6):
            assert encoder.encode(moving_frame(index), False)[0]
    finally:
        encoder.close()
    assert encoder.software
    assert _soon(lambda: [pipeline.final_state for pipeline in built] == ["null"])
    assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[3][1])
    assert _decodes(encoder.units[3:]) == [1, 1, 1]
    assert logged.at(logging.WARNING) == [
        "live.encoder=nvenc: stand-in/x264 stopped working (enc: the device went away). "
        "The rest of this session is encoded in software H.264."
    ]
    # A chain that had worked: probed again at the next start.
    assert memory.candidates((STAND_IN,), (WIDTH, HEIGHT)) == ([STAND_IN], {})


def _no_gi(monkeypatch):
    # `None` in `sys.modules` makes `import gi` raise ImportError.
    monkeypatch.setitem(sys.modules, "gi", None)


def _no_typelib(monkeypatch):
    import gi

    def refuse(namespace, version):
        raise ValueError("Namespace {} not available".format(namespace))

    monkeypatch.setattr(gi, "require_version", refuse)


@pytest.mark.parametrize(
    "take_away, said",
    [
        (_no_gi, "the Python module gi is not installed"),
        (_no_typelib, "a GStreamer typelib is not installed"),
    ],
    ids=["no-gi", "no-typelib"],
)
def test_without_gstreamer_the_session_is_software_and_the_warning_names_the_packages(
    monkeypatch, logged, take_away, said
):
    """GStreamer is not a dependency of the package. A robot without it has
    asked for something it has not installed, and is told what."""
    monkeypatch.setattr(live_encoder, "_gst", None)
    take_away(monkeypatch)
    memory = ChainMemory()
    encoder = _stand_in(chains=chains_for("auto"), backend="auto", memory=memory)
    try:
        payloads = [encoder.encode(moving_frame(index), False)[0] for index in range(3)]
    finally:
        encoder.close()
    assert all(payloads) and encoder.software
    assert _decodes(encoder.units) == [1, 1, 1]
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert "GStreamer cannot be loaded: {}.".format(said) in warnings[0]
    for package in (
        "python3-gi",
        "gir1.2-gstreamer-1.0",
        "gir1.2-gst-plugins-base-1.0",
        "gstreamer1.0-plugins-base",
        "gstreamer1.0-plugins-bad",
    ):
        assert package in warnings[0]
    # Said once, not once per chain; and none of the five is tried again.
    assert warnings[0].count("cannot be loaded") == 1
    # None of them for a picture of any size: this is about the machine.
    assert memory.candidates(chains_for("auto"), (WIDTH, HEIGHT))[0] == []
    assert memory.candidates(chains_for("auto"), (1024, 768))[0] == []


# --- nothing is raised out of the encoder ----------------------------------------
#
# aiortc ends its sending loop for good on an exception from `encode()`, tells
# nobody, and logs the traceback with its message. So whatever goes wrong
# inside, `encode()` returns, and the log gets a type and never a message.

_SECRET = "rtsp://user:hunter2@camera.local/stream"


class _Exploding(_FakePipeline):
    """A pipeline that raises something nobody foresaw, with a message that
    must not be repeated."""

    def encode(self, frame, force_keyframe):
        self.frames += 1
        if self.frames > self.explode_after:
            raise RuntimeError("pipeline failed for " + _SECRET)
        return _CANNED_UNIT


def _exploding_factory(explode_after, built):
    def factory(chain, *, width, height, fps, bitrate_bps, frame_timeout_s):
        pipeline = _Exploding(chain, width=width, height=height, bitrate_bps=bitrate_bps)
        pipeline.explode_after = explode_after
        built.append(pipeline)
        return pipeline

    return factory


@pytest.mark.parametrize("explode_after", [0, 3], ids=["in-the-probe", "mid-session"])
def test_an_exception_nobody_foresaw_is_a_chain_that_failed_and_its_message_is_not_logged(
    logged, explode_after
):
    built = []
    memory = ChainMemory()
    encoder = _stand_in(
        chains=(JETSON,), memory=memory, pipeline_factory=_exploding_factory(explode_after, built)
    )
    try:
        payloads = [encoder.encode(moving_frame(index), False)[0] for index in range(6)]
    finally:
        encoder.close()
    # Every call returned, and with a frame: software took over at once.
    assert all(payloads) and encoder.software
    assert _soon(lambda: built[0].close_calls == 1)
    assert NAL_IDR in encoder.calls[explode_after][1]
    warnings = logged.at(logging.WARNING)
    assert len(warnings) == 1
    assert "failed unexpectedly (RuntimeError)" in warnings[0]
    assert not any(
        "hunter2" in message or "camera.local" in message for _, message in logged.records
    )
    # In the probe it is a failed chain like any other and is remembered; a
    # chain that had worked is probed again next time.
    assert (memory.candidates((JETSON,), (WIDTH, HEIGHT))[0] == []) == (explode_after == 0)


# --- an element that does not return ------------------------------------------------
#
# A driver call that hangs. The frame's time limit catches it; what must not
# happen afterwards is that the thread which encodes hangs with it, in the
# close: that thread is one of the event loop's few shared workers.


class _Wedge:
    """A pipeline factory whose pipelines stop returning: from the buffer
    after `good` on, the streaming thread is held inside the encoder
    element's sink pad until `release` is set. Stopping such a pipeline
    does not return either. It can be let go, so the suite's own process is
    left as it was found."""

    def __init__(self, good):
        self.good = good
        self.seen = 0
        self.release = threading.Event()
        self.built = []

    def __call__(self, chain, **kwargs):
        pipeline = Pipeline(chain, **kwargs)
        self._go_on = pipeline._Gst.PadProbeReturn.OK
        pipeline._enc.get_static_pad("sink").add_probe(
            pipeline._Gst.PadProbeType.BUFFER, self._hold
        )
        self.built.append(pipeline)
        return pipeline

    def _hold(self, pad, info):
        self.seen += 1
        if self.seen > self.good:
            self.release.wait(300)
        return self._go_on


@pytest.fixture
def short_bounds(monkeypatch):
    monkeypatch.setattr(live_encoder, "START_TIMEOUT_S", 0.4)
    monkeypatch.setattr(live_encoder, "STOP_TIMEOUT_S", 0.4)


def test_an_element_that_stops_returning_mid_session_costs_one_late_frame(short_bounds, logged):
    wedge = _Wedge(good=4)
    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=wedge, memory=memory, frame_timeout_s=0.3)
    try:
        for index in range(4):
            assert encoder.encode(moving_frame(index), False)[0]
        began = time.monotonic()
        payloads, _ = encoder.encode(moving_frame(4), False)
        took = time.monotonic() - began
        # The frame is back, in software, after the frame's time limit and
        # not after the element: nobody waited for the pipeline to stop.
        assert payloads and encoder.software
        assert 0.3 <= took < 2.0
        assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[4][1])
        assert wedge.built[0].final_state is None  # still stopping, somewhere else
        # And the stream goes on.
        for index in range(5, 8):
            assert encoder.encode(moving_frame(index), False)[0]
        assert _decodes(encoder.units[4:]) == [1] * 4

        # A pipeline that does not stop: its chain is not built again, though
        # it had passed its probe.
        said = "stand-in/x264 did not shut down within 0.4 s"
        assert _soon(
            lambda: memory.candidates((STAND_IN,), (WIDTH, HEIGHT)) == ([], {STAND_IN.name: said})
        )
        assert memory.candidates((STAND_IN,), (1024, 768))[0] == []
        warnings = logged.at(logging.WARNING)
        assert warnings == [
            "live.encoder=nvenc: stand-in/x264 stopped working (no access unit within 0.3 s "
            "of a frame). The rest of this session is encoded in software H.264.",
            "live.encoder=nvenc: " + said + ". A thread of its pipeline is left behind, and "
            "the chain is not built again until live.encoder changes or the bridge restarts.",
        ]

        again = _Factory({STAND_IN.name: "works"})
        second = _stand_in(pipeline_factory=again, memory=memory)
        assert second.encode(moving_frame(0), False)[0] and second.software
        second.close()
        assert again.asked == []
        assert said + " (known from an earlier start)" in logged.at(logging.WARNING)[-1]
    finally:
        wedge.release.set()
        encoder.close()
    # Let go, the pipeline stops after all.
    assert _soon(lambda: wedge.built[0].final_state == "null")


def test_an_element_that_never_returns_the_first_frame_is_a_failed_probe_and_no_more(
    short_bounds, logged
):
    wedge = _Wedge(good=0)
    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=wedge, memory=memory, frame_timeout_s=0.3)
    try:
        began = time.monotonic()
        payloads, _ = encoder.encode(moving_frame(0), False)
        assert payloads and encoder.software and time.monotonic() - began < 2.0
        # Known at once, before anybody tried to stop the pipeline: the next
        # start of this camera does not build the chain.
        assert memory.candidates((STAND_IN,), (WIDTH, HEIGHT)) == (
            [],
            {
                STAND_IN.name: "stand-in/x264 did not encode a 320x240 picture: "
                "no access unit within 0.3 s of a frame"
            },
        )
        # And once it has not stopped, no camera's start does.
        assert _soon(lambda: memory.candidates((STAND_IN,), (1024, 768))[0] == [])
    finally:
        wedge.release.set()
        encoder.close()
    assert _soon(lambda: wedge.built[0].final_state == "null")


def test_a_pipeline_that_does_not_start_is_given_up_after_its_bound(short_bounds, logged):
    """A device that does not open. The build is waited for, for so long."""
    release = threading.Event()
    built = []

    def factory(chain, **kwargs):
        release.wait(300)
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=factory, memory=memory)
    try:
        began = time.monotonic()
        payloads, _ = encoder.encode(moving_frame(0), False)
        took = time.monotonic() - began
        assert payloads and encoder.software
        assert 0.4 <= took < 2.0
        said = "stand-in/x264 cannot be built: the pipeline did not start within 0.4 s"
        assert said in logged.at(logging.WARNING)[0]
        assert memory.candidates((STAND_IN,), (1024, 768)) == ([], {STAND_IN.name: said})
    finally:
        release.set()
        encoder.close()
    # A pipeline that starts after nobody waits for it is put away by the
    # thread that built it, not left running.
    assert _soon(lambda: [pipeline.final_state for pipeline in built] == ["null"])


def test_a_close_of_a_pipeline_that_does_not_stop_returns_after_its_bound(short_bounds, logged):
    """The publisher's close, at the end of a session whose encoder element
    hangs in its teardown."""
    wedge = _Wedge(good=2)
    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=wedge, memory=memory, frame_timeout_s=5.0)
    try:
        assert encoder.encode(moving_frame(0), False)[0]
        assert encoder.encode(moving_frame(1), False)[0]
        # The third buffer is held inside the element, and nobody waits for it.
        wedge.built[0]._src.emit(
            "push-buffer", wedge.built[0]._Gst.Buffer.new_wrapped(b"\0" * 115200)
        )
        assert _soon(lambda: wedge.seen == 3)
        began = time.monotonic()
        encoder.close()
        assert 0.4 <= time.monotonic() - began < 2.0
        assert encoder.encode(moving_frame(2), False)[0] == []
        assert _soon(lambda: memory.candidates((STAND_IN,), (WIDTH, HEIGHT))[0] == [])
    finally:
        wedge.release.set()
    assert _soon(lambda: wedge.built[0].final_state == "null")


def _left_behind(logged):
    """The warnings about a pipeline that did not shut down, and only those:
    a later session's fallback warning quotes the same words as its reason."""
    return [text for text in logged.at(logging.WARNING) if "is left behind" in text]


def test_a_picture_of_another_size_does_not_rebuild_a_chain_whose_pipeline_did_not_stop(
    short_bounds, logged
):
    """A change of picture size closes the old pipeline, waits for it, and
    probes. If the old one does not stop, the chain is known bad before that
    probe reads the memory: not a moment after, when the thread that watches
    the close gets round to saying so."""
    for round_ in range(5):  # a race, so more than once
        wedge = _Wedge(good=2)
        memory = ChainMemory()
        encoder = _stand_in(pipeline_factory=wedge, memory=memory, frame_timeout_s=5.0)
        try:
            assert encoder.encode(moving_frame(0), False)[0]
            assert encoder.encode(moving_frame(1), False)[0]
            # A third buffer is held inside the element, and nobody waits for it.
            first = wedge.built[0]
            first._src.emit("push-buffer", first._Gst.Buffer.new_wrapped(b"\0" * 115200))
            assert _soon(lambda: wedge.seen == 3)  # noqa: B023

            began = time.monotonic()
            payloads, _ = encoder.encode(moving_frame(2, width=160, height=120), False)
            took = time.monotonic() - began
            assert payloads and encoder.software
            assert 0.4 <= took < 2.0
            # The chain was not built a second time, for the new size or any.
            assert len(wedge.built) == 1
            assert memory.candidates((STAND_IN,), (160, 120)) == (
                [],
                {STAND_IN.name: "stand-in/x264 did not shut down within 0.4 s"},
            )
            assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[2][1])
            # Recorded and said in one step, by whoever waited in vain first:
            # the line is in the log when the memory has it, and once.
            assert len(_left_behind(logged)) == round_ + 1
            # And the session's own warning names it as the reason for software.
            assert (
                "stand-in/x264 did not shut down within 0.4 s (known from an earlier start)"
                in (logged.at(logging.WARNING)[-1])
            )
        finally:
            wedge.release.set()
            encoder.close()
        assert _soon(lambda: wedge.built[0].final_state == "null")  # noqa: B023
    time.sleep(0.6)  # past the watchers' own wait: none of them says it again
    assert len(_left_behind(logged)) == 5


def test_wedged_encoders_do_not_use_up_the_executor_or_hold_the_process_at_exit():
    """What the bridge does with it: aiortc encodes on the event loop's
    default executor, which name resolution and the ROS calls share. Twenty
    sessions whose element never returns, each on a memory of its own so
    that each one builds the chain; then the executor still answers,
    `asyncio.run()` returns, and the process ends. A fresh interpreter: the
    threads left behind are the subject, and they stay."""
    script = (
        "import asyncio, fractions, sys, time\n"
        "import av, numpy\n"
        "from fleetless_bridge.live_encoder import STAND_IN, Chain, ChainMemory, HardwareH264Encoder\n"  # noqa: E501
        "fields = {name: getattr(STAND_IN, name) for name in STAND_IN.__dataclass_fields__}\n"
        "fields.update(name='stand-in/wedged', elements=('videoconvert', 'identity', 'x264enc'),\n"
        "              convert='videoconvert ! identity sleep-time=3000000000')\n"
        "wedged = Chain(**fields)\n"
        "def frame(index):\n"
        "    made = av.VideoFrame.from_ndarray(numpy.zeros((48, 64, 3), numpy.uint8), format='rgb24')\n"  # noqa: E501
        "    made.pts, made.time_base = index * 6000, fractions.Fraction(1, 90000)\n"
        "    return made\n"
        "async def main():\n"
        "    loop = asyncio.get_running_loop()\n"
        "    workers = loop.run_in_executor(None, lambda: None)\n"
        "    await workers\n"
        "    for start in range(20):\n"
        "        encoder = HardwareH264Encoder('nvenc', (wedged,), fps=15, memory=ChainMemory(),\n"
        "                                      frame_timeout_s=0.1)\n"
        "        payloads, _ = await loop.run_in_executor(None, encoder.encode, frame(0), False)\n"
        "        assert payloads and encoder.software, start\n"
        "        payloads, _ = await loop.run_in_executor(None, encoder.encode, frame(1), False)\n"
        "        assert payloads, start\n"
        "        await loop.run_in_executor(None, encoder.close)\n"
        "    await asyncio.wait_for(loop.getaddrinfo('localhost', 80), 5.0)\n"
        "    await asyncio.wait_for(loop.run_in_executor(None, time.sleep, 0.01), 5.0)\n"
        "    print('ANSWERED', flush=True)\n"
        "began = time.monotonic()\n"
        "asyncio.run(main())\n"
        "print('RETURNED', round(time.monotonic() - began), flush=True)\n"
    )
    began = time.monotonic()
    done = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=str(pathlib.Path(__file__).resolve().parents[1]),
    )
    took = time.monotonic() - began
    assert done.returncode == 0, done.stderr[-2000:]
    assert done.stdout.split()[:2] == ["ANSWERED", "RETURNED"], done.stdout
    # Twenty probes of a tenth of a second each, and no waiting for threads
    # that will not come back.
    assert took < 60.0


# --- the plugins of a chain, loaded before its start --------------------------------
#
# Creating an element loads its plugin's shared object the first time in a
# process, and the plugin's own `plugin_init` runs then: on a slow disk, or in
# a plugin that probes devices, that can take longer than a device takes to
# open. It is a step of its own, bounded by itself, so the start's bound
# measures the device and nothing else.
#
# The suite's stand-in loads in no time, so the lookup of an element's factory
# stands in for the load here: it is the first thing the bridge asks of an
# element, before and inside the start alike.


@pytest.fixture
def no_plugins_loaded_yet(monkeypatch):
    """A process that has loaded no chain's plugins: what the encoder
    remembers about loads is put aside for the test and given back after."""
    monkeypatch.setattr(live_encoder, "_loaded_chains", set(), raising=False)
    monkeypatch.setattr(live_encoder, "_loading", {}, raising=False)


def _slow_lookup(monkeypatch, element, hold):
    """Wrap `Gst.ElementFactory.find` so the first lookup of `element` calls
    `hold()` before it answers. Returns the names of the threads it was
    held on."""
    Gst, _ = live_encoder._load_gst()
    real = Gst.ElementFactory.find
    held_on = []

    def find(name):
        if name == element and not held_on:
            held_on.append(threading.current_thread().name)
            hold()
        return real(name)

    monkeypatch.setattr(Gst.ElementFactory, "find", staticmethod(find))
    return held_on


def test_a_plugin_that_loads_slowly_costs_its_own_bound_and_not_the_start_s(
    short_bounds, no_plugins_loaded_yet, monkeypatch, logged
):
    monkeypatch.setattr(live_encoder, "LOAD_TIMEOUT_S", 2.0, raising=False)
    # Longer than the start may take (0.4 s), well inside the load's own bound.
    held_on = _slow_lookup(monkeypatch, STAND_IN.encoder, lambda: time.sleep(0.6))
    encoder = _stand_in(pipeline_factory=Pipeline)
    try:
        payloads, _ = encoder.encode(moving_frame(0), False)
        assert payloads
        assert encoder.chain is STAND_IN and not encoder.software, logged.at(logging.WARNING)
        assert held_on == ["live-plugin-load"]
        assert logged.at(logging.WARNING) == []
    finally:
        encoder.close()


def test_a_plugin_that_never_loads_is_a_chain_that_cannot_be_built_after_its_bound_once(
    short_bounds, no_plugins_loaded_yet, monkeypatch, logged
):
    monkeypatch.setattr(live_encoder, "LOAD_TIMEOUT_S", 0.3, raising=False)
    stuck = _variant(
        name="stand-in/stuck",
        elements=("videoconvert", "identity", "x264enc"),
        convert="videoconvert ! identity",
    )
    release = threading.Event()
    _slow_lookup(monkeypatch, "identity", lambda: release.wait(300))
    said = "stand-in/stuck cannot be built: the plugins of stand-in/stuck did not load within 0.3 s"
    memory = ChainMemory()
    encoder = _stand_in(chains=(stuck, STAND_IN), pipeline_factory=Pipeline, memory=memory)
    again = _stand_in(chains=(stuck,), pipeline_factory=Pipeline, memory=ChainMemory())
    try:
        began = time.monotonic()
        payloads, _ = encoder.encode(moving_frame(0), False)
        took = time.monotonic() - began
        # The next chain carries the session.
        assert payloads and encoder.chain is STAND_IN and not encoder.software
        assert 0.3 <= took < 2.0
        assert memory.candidates((stuck,), (1024, 768)) == ([], {stuck.name: said})

        # A camera that learned nothing yet, or a start after live.encoder
        # changed: the load that never came back is not waited for again.
        began = time.monotonic()
        with pytest.raises(ChainFailed) as failed:
            live_encoder.load_factories(stuck)
        assert time.monotonic() - began < 0.1
        assert failed.value.reason == "the plugins of stand-in/stuck did not load within 0.3 s"
        payloads, _ = again.encode(moving_frame(0), False)
        assert payloads and again.software
        assert said in logged.at(logging.WARNING)[-1]
    finally:
        release.set()
        encoder.close()
        again.close()


def test_a_load_given_up_on_that_fails_later_is_answered_from_what_it_found(
    no_plugins_loaded_yet, monkeypatch
):
    """Not waited for again either: after it comes back, every call says why
    at once, and none starts another load."""
    monkeypatch.setattr(live_encoder, "LOAD_TIMEOUT_S", 0.2, raising=False)
    late = _variant(
        name="stand-in/late",
        elements=("videoconvert", "identity", "nosuchelement1147"),
        convert="videoconvert ! identity",
    )
    release = threading.Event()
    _slow_lookup(monkeypatch, "identity", lambda: release.wait(300))
    started = []
    real = live_encoder._load_plugins
    monkeypatch.setattr(
        live_encoder, "_load_plugins", lambda *args: (started.append(1), real(*args))
    )
    try:
        with pytest.raises(ChainFailed, match="did not load within 0.2 s"):  # noqa: RUF043
            live_encoder.load_factories(late)
    finally:
        release.set()
    assert _soon(lambda: live_encoder._loading[late].done.is_set())
    for _ in range(2):
        began = time.monotonic()
        with pytest.raises(ChainFailed) as failed:
            live_encoder.load_factories(late)
        assert time.monotonic() - began < 0.1
        assert failed.value.reason == "GStreamer has no element 'nosuchelement1147'"
    assert started == [1]


# --- a keyframe request or a bitrate change that does not return -----------------
#
# Both are calls into the encoder element while it runs, on the thread that
# encodes. One that hangs in a driver is the encoder that stopped answering:
# one late frame, and the rest of the session in software.


class _HeldCall:
    """A pipeline factory over the real `Pipeline` whose pipelines, once
    `armed` is set, hold one kind of call inside GStreamer until `release`
    is set: `keyframe`, the force-key-unit event on its way up to the
    encoder, or `bitrate`, the encoder's bitrate property being set."""

    def __init__(self, call):
        self.call = call
        self.armed = threading.Event()
        self.release = threading.Event()
        self.held = threading.Event()
        self.built = []

    def __call__(self, chain, **kwargs):
        pipeline = Pipeline(chain, **kwargs)
        Gst = pipeline._Gst
        if self.call == "keyframe":

            def hold_the_event(pad, info):
                event = info.get_event()
                if (
                    self.armed.is_set()
                    and event is not None
                    and event.type == Gst.EventType.CUSTOM_UPSTREAM
                ):
                    self._hold()
                return Gst.PadProbeReturn.OK

            pipeline._enc.get_static_pad("src").add_probe(
                Gst.PadProbeType.EVENT_UPSTREAM, hold_the_event
            )
        else:
            pipeline._enc.connect(
                "notify::bitrate", lambda *_: self.armed.is_set() and self._hold()
            )
        self.built.append(pipeline)
        return pipeline

    def _hold(self):
        self.held.set()
        self.release.wait(300)


def _on_a_thread_of_its_own(call, seconds):
    """`call()` on a thread of the test's, waited `seconds`: `(returned,
    what it returned)`. A call that does not return in time is left
    running."""
    outcome = []
    thread = threading.Thread(target=lambda: outcome.append(call()), daemon=True)
    thread.start()
    thread.join(seconds)
    return (not thread.is_alive()), (outcome[0] if outcome else None)


@pytest.mark.parametrize(
    "call, what",
    [("keyframe", "a keyframe request"), ("bitrate", "a bitrate change")],
)
def test_a_control_call_that_does_not_return_costs_one_late_frame(call, what, logged):
    held = _HeldCall(call)
    memory = ChainMemory()
    encoder = _stand_in(pipeline_factory=held, memory=memory, frame_timeout_s=0.3)
    try:
        for index in range(3):
            assert encoder.encode(moving_frame(index), False)[0]
        held.armed.set()
        if call == "bitrate":
            encoder.target_bitrate = 2 * held.built[0].bitrate_bps
        began = time.monotonic()
        returned, result = _on_a_thread_of_its_own(
            lambda: encoder.encode(moving_frame(3), call == "keyframe"), 0.3 + 1.5
        )
        took = time.monotonic() - began
        assert held.held.is_set()
        assert returned, "the frame is still inside the " + call + " call"
        payloads, _ = result
        assert payloads and encoder.software
        assert 0.3 <= took < 1.8
        assert {NAL_SPS, NAL_PPS, NAL_IDR} <= set(encoder.calls[3][1])
        assert logged.at(logging.WARNING) == [
            "live.encoder=nvenc: stand-in/x264 stopped working (the encoder did not take "
            + what
            + " within 0.3 s). The rest of this session is encoded in software H.264."
        ]
        # And the stream goes on, in software.
        assert encoder.encode(moving_frame(4), False)[0]
        assert _decodes(encoder.units[3:]) == [1, 1]
    finally:
        held.release.set()
        encoder.close()
    assert _soon(lambda: held.built[0].final_state == "null")


# --- the stop's watcher and the side that waited ---------------------------------


class _SlowToWrite(ChainMemory):
    """A memory whose record of a pipeline that did not shut down takes a
    while to be written: up to half a second, or until the next probe has
    read the memory, whichever comes first. What each probe read is kept."""

    def __init__(self):
        super().__init__()
        self.writing = threading.Event()
        self.read = threading.Event()
        self.what_the_probes_read = []

    def did_not_shut_down(self, chain, seconds):
        self.writing.set()
        self.read.wait(0.5)
        super().did_not_shut_down(chain, seconds)

    def candidates(self, chains, size):
        found = super().candidates(chains, size)
        self.what_the_probes_read.append((size, found))
        self.read.set()
        return found


class _LosesToTheWatcher(_Recording):
    """The encoder, with the side that waits for a stop always second: it
    gives up on the pipeline only once the watcher is inside the write."""

    def _shut_down(self, pipeline):
        closed, overdue = super()._shut_down(pipeline)

        def after_the_watcher():
            assert self._memory.writing.wait(5)
            overdue()

        return closed, after_the_watcher


def test_the_side_that_lost_the_race_to_the_watcher_probes_with_what_the_watcher_recorded(
    short_bounds, logged
):
    wedge = _Wedge(good=2)
    memory = _SlowToWrite()
    encoder = _stand_in(
        cls=_LosesToTheWatcher, pipeline_factory=wedge, memory=memory, frame_timeout_s=1.0
    )
    try:
        assert encoder.encode(moving_frame(0), False)[0]
        assert encoder.encode(moving_frame(1), False)[0]
        # A third buffer is held inside the element, and nobody waits for it.
        first = wedge.built[0]
        first._src.emit("push-buffer", first._Gst.Buffer.new_wrapped(b"\0" * 115200))
        assert _soon(lambda: wedge.seen == 3)
        memory.read.clear()

        payloads, _ = encoder.encode(moving_frame(2, width=160, height=120), False)
        assert payloads and encoder.software
        said = "stand-in/x264 did not shut down within 0.4 s"
        assert memory.what_the_probes_read[-1] == ((160, 120), ([], {STAND_IN.name: said}))
        assert len(wedge.built) == 1
        assert len(_left_behind(logged)) == 1
    finally:
        wedge.release.set()
        encoder.close()
    assert _soon(lambda: wedge.built[0].final_state == "null")


def test_when_software_cannot_encode_either_the_frame_is_dropped_and_the_next_one_is_a_keyframe(
    monkeypatch, logged
):
    """The last line of defence. libx264 failing is not something a robot
    recovers from by itself, but it must not take the sender with it, and
    its message stays out of the log."""
    encoder = _stand_in(chains=(JETSON,))  # no such chain here: software from the first frame
    real = H264Encoder._encode_frame
    failing = {"on": False, "calls": 0}

    def sometimes_failing(self, frame, force_keyframe):
        if failing["on"]:
            failing["calls"] += 1
            raise RuntimeError("could not open " + _SECRET)
        return real(self, frame, force_keyframe)

    monkeypatch.setattr(H264Encoder, "_encode_frame", sometimes_failing)
    try:
        good = [encoder.encode(moving_frame(index), False) for index in range(3)]
        failing["on"] = True
        # A viewer asks for a keyframe on a frame that cannot be made.
        dropped = [encoder.encode(moving_frame(3), True)] + [
            encoder.encode(moving_frame(index), False) for index in range(4, 7)
        ]
        failing["on"] = False
        after = [encoder.encode(moving_frame(index), False) for index in range(7, 10)]
    finally:
        encoder.close()
    assert all(payloads for payloads, _ in good)
    # Four frames that could not be encoded: four returns, no payloads, and
    # the timestamps aiortc expects all the same.
    assert [payloads for payloads, _ in dropped] == [[], [], [], []]
    assert [timestamp for _, timestamp in dropped] == [index * 6000 for index in range(3, 7)]
    assert failing["calls"] == 4
    assert all(payloads for payloads, _ in after)
    # The keyframe that was asked for and could not be made was owed, and
    # is the first frame that could be: nobody asked again. (`calls` has no
    # entry for a frame that could not be encoded: three, then the three after.)
    assert len(encoder.calls) == 6
    assert encoder.calls[3][0] is True and NAL_IDR in encoder.calls[3][1]
    assert all(forced is False and NAL_IDR not in types for forced, types in encoder.calls[4:])
    # Said once for the run of them, by type.
    errors = logged.at(logging.ERROR)
    assert errors == [
        "live.encoder=nvenc: software H.264 could not encode a frame (RuntimeError). "
        "Frames are dropped until one can be encoded."
    ]
    assert not any("hunter2" in message for _, message in logged.records)


def test_a_keyframe_asked_for_on_a_frame_that_produced_nothing_is_owed_once():
    class _Skipping(_FakePipeline):
        """An encoder that returns no unit for one frame."""

        def encode(self, frame, force_keyframe):
            self.frames += 1
            self.forced = getattr(self, "forced", []) + [force_keyframe]  # noqa: RUF005
            return b"" if self.frames == 3 else _CANNED_UNIT

    built = []

    def factory(chain, *, width, height, fps, bitrate_bps, frame_timeout_s):
        built.append(_Skipping(chain, width=width, height=height, bitrate_bps=bitrate_bps))
        return built[-1]

    encoder = _stand_in(chains=(JETSON,), pipeline_factory=factory)
    try:
        for index in range(6):
            encoder.encode(moving_frame(index), index == 2)
    finally:
        encoder.close()
    # Frame 0 is the probe (always a keyframe); the request came with the
    # frame that produced nothing, so the next one carries it, and only that one.
    assert built[0].forced == [True, False, True, True, False, False]


def test_importing_the_package_does_not_import_gi():
    """`gi` is imported on the first frame of a session that needs it. A
    fresh interpreter, so the answer is about the import and not about what
    another test loaded."""
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys\n"
            "import fleetless_bridge.live, fleetless_bridge.live_encoder\n"
            "from fleetless_bridge.live_encoder import build_encoder\n"
            "encoder = build_encoder('auto', fps=2)\n"
            "print('gi' in sys.modules, 'gi.repository' in sys.modules)",
        ],
        check=True,
        capture_output=True,
        text=True,
        cwd=str(pathlib.Path(__file__).resolve().parents[1]),
    ).stdout.split()
    assert out == ["False", "False"]


# --- the stand-in, through the encoder class -------------------------------------


def test_the_real_pipeline_carries_a_session_and_follows_a_keyframe_request(logged):
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(pipeline_factory=factory)
    try:
        results = [encoder.encode(moving_frame(index), index == 5) for index in range(10)]
        assert encoder.chain is STAND_IN and not encoder.software
    finally:
        encoder.close()
    assert len(built) == 1 and built[0].final_state == "null"
    assert _decodes(encoder.units) == [1] * 10
    assert [index for index, (_, types) in enumerate(encoder.calls) if NAL_IDR in types] == [0, 5]
    # aiortc's `encode()` did the rest: payloads under its packet size, and
    # the RTP timestamp from the frame's own.
    assert all(len(payload) <= h264.PACKET_MAX for payloads, _ in results for payload in payloads)
    assert [timestamp for _, timestamp in results] == [index * 6000 for index in range(10)]
    assert logged.at(logging.WARNING) == []


def test_a_frame_of_another_size_gets_a_pipeline_of_its_own():
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(pipeline_factory=factory)
    try:
        for index in range(3):
            encoder.encode(moving_frame(index), False)
        for index in range(3, 6):
            encoder.encode(moving_frame(index, width=160, height=120), False)
    finally:
        encoder.close()
    assert [pipeline.size for pipeline in built] == [(WIDTH, HEIGHT), (160, 120)]
    assert [pipeline.final_state for pipeline in built] == ["null", "null"]
    # The new stream starts with a keyframe, as a new stream must.
    assert NAL_IDR in encoder.calls[3][1]
    assert _decodes(encoder.units[3:]) == [1, 1, 1]


def test_after_close_a_frame_becomes_nothing():
    encoder = _stand_in()
    assert encoder.encode(moving_frame(0), False)[0]
    encoder.close()
    encoder.close()
    assert encoder.encode(moving_frame(1), False)[0] == []
    assert encoder.chain is None


def test_close_waits_for_the_frame_in_flight_and_nothing_breaks():
    """The publisher closes in one thread while aiortc may still be inside
    `encode()` in another."""
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(pipeline_factory=factory)
    failures = []
    encoded = []

    def keep_encoding():
        try:
            for index in range(400):
                payloads, _ = encoder.encode(moving_frame(index), False)
                if not payloads:
                    return
                encoded.append(index)
        except Exception as exc:  # noqa: BLE001 - whatever it is, it is the finding
            failures.append(exc)

    worker = threading.Thread(target=keep_encoding)
    worker.start()
    deadline = time.monotonic() + 10.0
    while len(encoded) < 20 and time.monotonic() < deadline:
        time.sleep(0.005)
    encoder.close()
    worker.join(timeout=10.0)
    assert not worker.is_alive()
    assert failures == []
    assert 20 <= len(encoded) < 400
    assert built[0].final_state == "null"


# --- the bitrate -----------------------------------------------------------------


def test_the_target_takes_what_the_configuration_allows_not_what_libx264_is_clamped_to():
    encoder = _stand_in()
    try:
        for asked, kept in [
            (300_000, 300_000),
            (8_000_000, 8_000_000),
            (MIN_BITRATE_BPS, MIN_BITRATE_BPS),
            (MAX_BITRATE_BPS, MAX_BITRATE_BPS),
            (1, MIN_BITRATE_BPS),
            (0, MIN_BITRATE_BPS),
            (90_000_000, MAX_BITRATE_BPS),
        ]:
            encoder.target_bitrate = asked
            assert encoder.target_bitrate == kept
        # aiortc's own encoder, for comparison: the clamp this class leaves behind.
        plain = H264Encoder()
        plain.target_bitrate = 8_000_000
        assert plain.target_bitrate == 3_000_000
    finally:
        encoder.close()
    assert (MIN_BITRATE_BPS, MAX_BITRATE_BPS) == (1_000, 50_000_000)


def test_the_bounds_are_those_of_bitrate_kbps_in_the_configuration_document():
    """Contracts exports no constant for them, so the numbers are stated in
    `live_encoder.py` and held here against the vendored schema."""
    schema = json.loads(
        (
            pathlib.Path(__file__).parent / "contracts" / "schema" / "cloud-config.schema.json"
        ).read_text()
    )
    camera = schema["properties"]["doc"]["properties"]["cameras"]["additionalProperties"]
    bitrate_kbps = camera["properties"]["bitrate_kbps"]
    assert bitrate_kbps["type"] == "integer" and bitrate_kbps["exclusiveMinimum"] == 0
    assert MIN_BITRATE_BPS == 1 * 1000  # the smallest positive integer, in kbps
    assert MAX_BITRATE_BPS == bitrate_kbps["maximum"] * 1000  # noqa: SIM300


def test_the_log_line_about_a_clamped_budget_knows_this_encoder():
    """`_hold_bitrate_budget` says once when a configured budget is outside
    what the encoder takes. With the wide bounds nothing a camera can be
    configured with is outside, so the line stays true by staying silent."""
    assert ENCODER_CLAMP_BPS["HardwareH264Encoder"] == (MIN_BITRATE_BPS, MAX_BITRATE_BPS)
    assert ENCODER_CLAMP_BPS["H264Encoder"] == (500_000, 3_000_000)


def test_a_session_that_fell_back_keeps_the_whole_range_in_software():
    """The README says so. aiortc's own H.264 encoder clamps to 500 kbps to
    3 Mbps in its setter; this class replaced the setter, and libx264 then
    takes what it is given: 8 Mbps for a camera configured so, and the
    150 kbps of low-bandwidth mode's `reduce`."""
    encoder = _stand_in(chains=(JETSON,))  # no such chain here: software from the first frame
    try:
        encoder.target_bitrate = 8_000_000
        assert encoder.encode(moving_frame(0), False)[0] and encoder.software
        assert encoder.codec.bit_rate == 8_000_000
        encoder.target_bitrate = 150_000
        assert encoder.encode(moving_frame(1), False)[0]
        assert encoder.codec.bit_rate == 150_000
    finally:
        encoder.close()


def test_a_change_of_a_tenth_or_less_is_not_passed_to_the_pipeline_and_a_larger_one_is():
    factory = _Factory({"nvenc/jetson": "works"})
    encoder = _stand_in(chains=CHAINS["nvenc"], pipeline_factory=factory)
    encoder.target_bitrate = 1_000_000
    encoder.encode(moving_frame(0), False)
    pipeline = factory.built[0]
    assert pipeline.bitrate_bps == 1_000_000  # built at the target, nothing to change

    for index, target in enumerate([1_050_000, 950_000, 1_100_000, 900_000], start=1):
        encoder.target_bitrate = target
        encoder.encode(moving_frame(index), False)
    assert pipeline.bitrates == []

    # Low-bandwidth mode's `reduce`, and the way back.
    encoder.target_bitrate = 300_000
    encoder.encode(moving_frame(5), False)
    encoder.target_bitrate = 1_000_000
    encoder.encode(moving_frame(6), False)
    encoder.close()
    assert pipeline.bitrates == [300_000, 1_000_000]


def test_a_lower_target_makes_the_real_stream_smaller():
    encoder = _stand_in()
    try:
        encoder.target_bitrate = 2_000_000
        high = [
            sum(len(p) for p in encoder.encode(moving_frame(index), False)[0])
            for index in range(45)
        ]
        encoder.target_bitrate = 100_000
        low = [
            sum(len(p) for p in encoder.encode(moving_frame(index), False)[0])
            for index in range(45, 90)
        ]
    finally:
        encoder.close()
    assert sum(low[-15:]) * 4 < sum(high[-15:])


# --- teardown through the publisher -----------------------------------------------


def _probed(built):
    """An encoder that already holds a running pipeline, as it does once a
    session has sent a frame."""

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(pipeline_factory=factory)
    encoder.encode(moving_frame(0), False)
    assert built and not built[0].closed
    return encoder


def test_a_failed_start_leaves_the_pipeline_in_null():
    built = []

    async def scenario():
        encoder = _probed(built)
        pub = _publisher(
            _FakeSignal(fail_offer=RuntimeError("no answer")),
            _SeamConnection(),
            _FakeTrack(),
            encoder=encoder,
        )
        with pytest.raises(LiveStartError):
            await pub.start("wss://media.example", "room-1", "test-token")
        return [pipeline.final_state for pipeline in built]

    assert asyncio.run(scenario()) == ["null"]


def test_the_turn_fallback_keeps_the_pipeline_and_the_stop_after_it_leaves_it_in_null():
    built = []

    async def scenario():
        encoder = _probed(built)
        first = _SeamConnection(fail_local=_turn_failure())
        second = _SeamConnection()
        pub = _publisher(
            _FakeSignal(join=_turn_join()), [first, second], _FakeTrack(), encoder=encoder
        )
        await pub.start("wss://media.example", "room-1", "test-token")
        running = (first.close_calls, built[0].closed, getattr(second.sender, SENDER_ENCODER_ATTR))
        await pub.stop()
        return encoder, running, [pipeline.final_state for pipeline in built]

    encoder, running, states = asyncio.run(scenario())
    # The first connection is gone and the pipeline is not: the session goes on.
    assert running == (1, False, encoder)
    assert states == ["null"]


# --- through the real sender of this distribution's aiortc -----------------------


def test_the_real_sender_sends_the_stand_in_s_stream_and_aiortc_decodes_it(monkeypatch):
    """Spec test 4 with the bridge's own encoder class: aiortc's sender
    calls it, aiortc's depacketizer and decoder on the other side show the
    moving pattern, a keyframe request is honoured, and the pipeline is in
    NULL once the publisher has stopped."""
    cap = 500
    monkeypatch.setattr(h264, "PACKET_MAX", cap)
    built = []

    def factory(chain, **kwargs):
        built.append(Pipeline(chain, **kwargs))
        return built[-1]

    encoder = _stand_in(pipeline_factory=factory)
    result = {}

    async def body(*, sender, track, source, signal, recorder):
        index = 0

        async def paint():
            nonlocal index
            while True:
                # BGR for the holder, as a camera delivers it.
                source.picture = moving_picture(index)[:, :, ::-1].copy()
                index += 1
                await asyncio.sleep(1 / FPS)

        painting = asyncio.ensure_future(paint())
        try:
            shown = []
            while len(shown) < 20:
                frame = await asyncio.wait_for(track.recv(), 20.0)
                shown.append(frame.to_ndarray(format="rgb24"))
            await _until(lambda: len(encoder.calls) >= 10, 10.0, "a few frames")
            before = len(encoder.calls)
            sender._send_keyframe()
            await _until(
                lambda: any(forced for forced, _ in encoder.calls[before:]),
                10.0,
                "the forced frame",
            )
            await _until(lambda: len(recorder.packets) > 60, 20.0, "packets")
            result.update(
                shown=shown,
                before=before,
                offer=signal.offer_sdp,
                on_sender=getattr(sender, SENDER_ENCODER_ATTR),
                packets=list(recorder.packets),
                running=(encoder.chain, encoder.software),
            )
        finally:
            painting.cancel()

    asyncio.run(_loopback(body, encoder=encoder))

    assert result["on_sender"] is encoder
    assert result["running"] == (STAND_IN, False)
    assert "H264/90000" in result["offer"] and "VP8" not in result["offer"]
    # The moving pattern arrived and moved: the bar is somewhere else in
    # the last picture than in the first, and each is one of the frames sent.
    first, last = result["shown"][0].astype(np.int16), result["shown"][-1].astype(np.int16)
    assert first.shape == (HEIGHT, WIDTH, 3)
    assert np.abs(first - last).mean() > 10
    assert min(np.abs(last - moving_picture(index)).mean() for index in range(200)) < 14
    # The keyframe request made an IDR picture with its parameter sets.
    forced = [types for was_forced, types in encoder.calls[result["before"] :] if was_forced]
    assert forced and all({NAL_SPS, NAL_PPS, NAL_IDR} <= set(types) for types in forced)
    # aiortc's packetizer cut the stand-in's stream to its packet size.
    media = result["packets"][0][0]
    payloads = [payload for payload_type, _, payload in result["packets"] if payload_type == media]
    assert max(len(payload) for payload in payloads) <= cap
    assert any(payload[0] & 0x1F == NAL_FU_A for payload in payloads)
    # And the publisher's stop put the pipeline away.
    assert [pipeline.final_state for pipeline in built] == ["null"]


@pytest.fixture
def the_default_packet_size_afterwards():
    """The cap is a module constant of aiortc's, for the whole process."""
    yield
    live.set_max_packet_bytes(LIVE_DEFAULTS["max_packet_bytes"])


@pytest.mark.parametrize("setting", [1200, 576, 1350])
def test_no_packet_of_the_bridge_s_own_encoder_exceeds_live_max_packet_bytes(
    setting, the_default_packet_size_afterwards
):
    """Whole RTP packets, as the sender hands them to the transport before
    SRTP: header, header extensions and payload. The encoder inherits
    aiortc's packetizer, so the cap that holds for aiortc's own encoders
    holds for this one, at the default and at both ends of its range."""
    live.set_max_packet_bytes(setting)
    encoder = _stand_in()
    result = {}

    async def body(*, sender, track, source, signal, recorder):
        sizes = []
        send = sender.transport._send_rtp

        async def measured(data):
            if not is_rtcp(data):
                sizes.append(len(data))
            await send(data)

        sender.transport._send_rtp = measured
        source.noise = True  # many packets a frame
        await _until(lambda: len(sizes) > 100, 20.0, "packets of noise")
        sender._send_keyframe()
        await _until(lambda: len(sizes) > 400, 30.0, "enough packets")
        result["sizes"] = list(sizes)
        result["running"] = (encoder.chain, encoder.software)

    asyncio.run(_loopback(body, encoder=encoder))

    assert result["running"] == (STAND_IN, False)
    sizes = result["sizes"]
    assert len(sizes) > 400
    assert max(sizes) <= setting
    # The cap is used, not merely respected: H.264 cuts a NAL unit into
    # equal fragments, so the largest packet is over half the cap.
    assert max(sizes) > setting // 2
