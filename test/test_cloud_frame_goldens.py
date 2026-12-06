# SPDX-License-Identifier: Apache-2.0
"""What `parse_cloud_message` makes of every frame in a fixed corpus, frozen.

A frame the cloud sends can move a robot, so a parser rewritten for shape
must answer every input the old one answered, with the same message or the
same reason for refusing it. The corpus is in
`fixtures/cloud_frames/corpus.json` and has three parts:

* every distinct frame the suite fed the parser, or the fake cloud sent, on
  one full run, captured once and kept as text;
* config frames built from the `examples` in the vendored `cloud-config`
  schema, one per example value and one per camera source variant;
* frames that are wrong in every way the parser checks for: each field of a
  valid frame dropped or replaced by a value of another type, each config
  section's first entry likewise, and frames that are not text, not JSON or
  not an object at all.

`fixtures/cloud_frames/parsed.golden.json` holds the old parser's answer to
each, as `repr` of the message, which spells out every field of every nested
dataclass. An `Unknown` whose `raw` is the input itself writes `<input>` in
its place, so a refused 20 KB config is not stored twice.

**The goldens are written once, from the parser they characterise, and never
by the change they guard.** `FLEETLESS_WRITE_CLOUD_FRAME_GOLDENS=1` rewrites
both files from the parser in the tree; a pull request whose diff touches
them has changed what the bridge does with a frame, and says so.
"""

import base64
import contextlib
import copy
import json
import os
import pathlib

import pytest

from fleetless_bridge.protocol import Unknown, parse_cloud_message

FIXTURES = pathlib.Path(__file__).parent / "fixtures" / "cloud_frames"
CORPUS = FIXTURES / "corpus.json"
GOLDEN = FIXTURES / "parsed.golden.json"
CONFIG_SCHEMA = pathlib.Path(__file__).parent / "contracts" / "schema" / "cloud-config.schema.json"
WRITE = os.environ.get("FLEETLESS_WRITE_CLOUD_FRAME_GOLDENS") == "1"

# A value of every JSON type and each edge the parser tests for: empty,
# negative, zero, fractional, a list with and without an empty string.
ODD_VALUES = [None, True, False, 0, -1, 1.5, "", "x", [], ["x"], [""], [1], {}, {"x": 1}]


def decode(case):
    """A corpus entry as the value the parser is handed."""
    if "text" in case:
        return case["text"]
    if "bytes_b64" in case:
        return base64.b64decode(case["bytes_b64"])
    return case["object"]


def describe(raw, message):
    """The golden form of one answer: the message's repr, with an `Unknown`'s
    copy of the input written as `<input>`."""
    if isinstance(message, Unknown):
        as_input = raw if isinstance(raw, str) else repr(raw)
        if message.raw == as_input:
            return repr(Unknown("<input>", message.reason))
    return repr(message)


def answer(raw):
    # Broad on purpose: an exception is an answer to freeze too.
    try:
        return {"message": describe(raw, parse_cloud_message(raw))}
    except Exception as exc:
        return {"raises": "{}: {}".format(type(exc).__name__, exc)}


def _example_value(schema, root):
    """A value for `schema` built from its first example, default or type."""
    if "$ref" in schema:
        target = root
        for part in schema["$ref"].lstrip("#/").split("/"):
            target = target[part]
        return _example_value(target, root)
    for key in ("examples", "enum"):
        if schema.get(key):
            return copy.deepcopy(schema[key][0])
    if "const" in schema:
        return schema["const"]
    if "default" in schema:
        return copy.deepcopy(schema["default"])
    for key in ("oneOf", "anyOf"):
        if key in schema:
            return _example_value(schema[key][0], root)
    kind = schema.get("type")
    if isinstance(kind, list):
        kind = next(k for k in kind if k != "null")
    if kind == "object":
        properties = schema.get("properties", {})
        return {name: _example_value(sub, root) for name, sub in properties.items()}
    if kind == "array":
        return [_example_value(schema.get("items", {}), root)]
    return {"string": "x", "integer": 1, "number": 1, "boolean": False}.get(kind)


def _walk_examples(schema, path, out):
    """`(path, values)` for every property in `schema` carrying `examples`,
    and `(path, variants)` for every `oneOf`."""
    if not isinstance(schema, dict):
        return
    if "examples" in schema:
        out.append((path, "examples", schema["examples"]))
    if "oneOf" in schema:
        out.append((path, "oneOf", schema["oneOf"]))
        for variant in schema["oneOf"]:
            _walk_examples(variant, path, out)
    for name, sub in schema.get("properties", {}).items():
        _walk_examples(sub, (*path, name), out)
    if isinstance(schema.get("additionalProperties"), dict):
        _walk_examples(schema["additionalProperties"], (*path, "*"), out)


def _put(target, path, value):
    for part in path[:-1]:
        target = target[part]
    target[path[-1]] = value


def schema_example_frames():
    """Config frames from the vendored schema's examples: a base frame with
    one entry per section, each property at its first example, and then one
    frame per further example value and per camera source variant."""
    schema = json.loads(CONFIG_SCHEMA.read_text())
    doc_schema = schema["properties"]["doc"]

    def entry_path(path):
        # `*` is an entry of a slug-keyed section: name it, so the frame has one.
        return tuple("example" if part == "*" else part for part in path)

    base_doc = {"fleetless": 1}
    for section, sub in doc_schema["properties"].items():
        if section == "fleetless":
            continue
        if isinstance(sub.get("additionalProperties"), dict):
            base_doc[section] = {"example": _example_value(sub["additionalProperties"], schema)}
        else:
            base_doc[section] = _example_value(sub, schema)
    base = {"type": "config", "version": 1, "doc": base_doc}
    frames = [base]
    found = []
    _walk_examples(doc_schema, (), found)
    for path, kind, values in found:
        for value in values[1:] if kind == "examples" else values:
            frame = copy.deepcopy(base)
            if kind == "oneOf":
                value = _example_value(value, schema)
            try:
                _put(frame["doc"], entry_path(path), copy.deepcopy(value))
            except (KeyError, TypeError):
                continue  # a nested optional object the base left out
            frames.append(frame)
    return frames


def _mutations(frame):
    """Each field of `frame` dropped, then replaced by every odd value."""
    for key in [k for k in frame if k != "type"]:
        dropped = dict(frame)
        del dropped[key]
        yield dropped
        for value in ODD_VALUES:
            yield {**frame, key: value}


def malformed_frames(seeds):
    """Wrong frames built from the valid ones: per message type, the shortest
    and the longest seed have each field dropped and retyped; a config also
    has each `doc` key, and each field of each section's first entry."""
    by_type = {}
    for frame in seeds:
        if isinstance(frame, dict) and isinstance(frame.get("type"), str):
            by_type.setdefault(frame["type"], []).append(frame)
    out = []
    for kind in sorted(by_type):
        ordered = sorted(by_type[kind], key=lambda f: (len(json.dumps(f)), json.dumps(f)))
        for seed in {json.dumps(s): s for s in (ordered[0], ordered[-1])}.values():
            out.extend(_mutations(seed))
            if kind != "config" or not isinstance(seed.get("doc"), dict):
                continue
            doc = seed["doc"]
            out.extend({**seed, "doc": mutated} for mutated in _mutations(doc))
            for section, entries in doc.items():
                if not (isinstance(entries, dict) and entries):
                    continue
                slug, entry = next(iter(entries.items()))
                for bad in ("", "Not A Slug", "x" * 200):
                    out.append({**seed, "doc": {**doc, section: {bad: entry}}})
                if isinstance(entry, dict):
                    for mutated in _mutations(entry):
                        out.append({**seed, "doc": {**doc, section: {slug: mutated}}})
    for value in ODD_VALUES:
        out.append({"type": value})
    out.append({})
    return out


def odd_inputs():
    """Inputs that are not a JSON object in text: wrong JSON, wrong bytes,
    wrong Python types."""
    texts = ["", " ", "null", "1", '"ping"', "[]", "[{}]", "{", "{'type': 'ping'}", "NaN"]
    cases = [{"text": t} for t in texts]
    cases += [{"text": '{"type":"ping","ts_ms":7}\u0000'}]
    for raw in (b"", b"\xff\xfe", b'{"type":"ping","ts_ms":7}', '{"type":"pong"}'.encode()):
        cases.append({"bytes_b64": base64.b64encode(raw).decode("ascii")})
    for value in (None, 7, 1.5, True, [], {"type": "ping", "ts_ms": 7}):
        cases.append({"object": value})
    return cases


def build_corpus(captured):
    """The whole corpus, from the captured frames (text) and the schema."""
    seeds = []
    for case in captured:
        with contextlib.suppress(ValueError, TypeError):
            seeds.append(json.loads(decode(case)))
    generated = schema_example_frames()
    cases = list(captured)
    cases += [{"text": json.dumps(f)} for f in generated]
    cases += [{"text": json.dumps(f)} for f in malformed_frames(seeds + generated)]
    cases += odd_inputs()
    unique = {}
    for case in cases:
        unique.setdefault(json.dumps(case, sort_keys=True), case)
    return list(unique.values())


def _load(path):
    return json.loads(path.read_text())


def _lines(items):
    """A list as JSON with one item per line, so a diff names the case."""
    return "[\n" + ",\n".join(json.dumps(item, ensure_ascii=False) for item in items) + "\n]"


def _write(path, value):
    if isinstance(value, dict):
        body = ",\n".join("{}: {}".format(json.dumps(k), _lines(v)) for k, v in value.items())
        path.write_text("{\n" + body + "\n}\n")
    else:
        path.write_text(_lines(value) + "\n")


@pytest.mark.skipif(not WRITE, reason="writes the goldens only when asked to")
def test_write_the_goldens():
    captured = _load(CORPUS)["captured"] if CORPUS.exists() else []
    cases = build_corpus(captured)
    _write(CORPUS, {"captured": captured, "cases": cases})
    _write(GOLDEN, [answer(decode(case)) for case in cases])


def test_every_frame_in_the_corpus_parses_as_it_did():
    corpus = _load(CORPUS)
    golden = _load(GOLDEN)
    assert len(corpus["cases"]) == len(golden)
    changed = []
    for index, (case, expected) in enumerate(zip(corpus["cases"], golden, strict=True)):
        got = answer(decode(case))
        if got != expected:
            changed.append((index, case, expected, got))
    assert not changed, "{} of {} frames parse differently; the first: {}".format(
        len(changed), len(golden), changed[0]
    )


def test_the_corpus_reaches_every_message_type_and_every_refusal():
    """A corpus that lost its frames would agree with any parser. Every
    message class the parser can return is in the goldens, and so is each
    reason it gives for refusing a frame, counted as distinct sentences."""
    golden = [g.get("message", "") for g in _load(GOLDEN)]
    for name in (
        "HelloOk(",
        "HelloError(",
        "Ping(",
        "Config(",
        "IntrospectRequest(",
        "TypeRequest(",
        "CloudJobQuery(",
        "CloudInvoke(",
        "CloudCancel(",
        "CloudPublish(",
        "CloudCameraStart(",
        "CloudCameraStop(",
        "CloudAssetRequest(",
    ):
        assert any(g.startswith(name) for g in golden), name
    reasons = {g.split("reason=", 1)[1] for g in golden if g.startswith("Unknown(")}
    assert len(reasons) >= 60, sorted(reasons)


def test_the_captured_part_is_the_suites_own_frames():
    """The captured frames are kept as the suite sent them: text, bytes or
    an object, none generated here."""
    corpus = _load(CORPUS)
    assert len(corpus["captured"]) >= 200
    for case in corpus["captured"]:
        assert set(case) <= {"text", "bytes_b64", "object"}, case
