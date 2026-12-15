# Vendored contract schemas

`schema/` holds copies of the JSON Schema artifacts for the thirty wire
messages the bridge speaks: the handshake (hello, hello_ok, hello_error,
ping, pong), configuration and introspection (config, config_applied,
introspect_request, introspect, type_request, type_definitions), telemetry
(datapoint, datapoint_dropped), link state (link_mode, failsafe_watchdog), jobs (invoke, cancel, cancel_result,
publish, job_update, job_lost, job_query, job_status), cameras (snapshot
[binary frame header], camera_start, camera_stop, camera_state) and assets
(assets_available, asset_request, asset_progress).

`pressure` was one of these until protocol 3 retired the uplink budget it
reported on; `link_mode` took its place in the count, which is a
coincidence of arithmetic and not a replacement — the two say different
things. `job_query`/`job_status` (protocol 5) are the pair added so the
cloud can ask about a specific job while connected instead of guessing;
`cancel_result` is the bridge's answer to a `cancel` with each goal's
`CancelGoal` return code, correlated by the `request_id` `cancel` now
carries. `datapoint_dropped` is the newest: the report of a datapoint value
the bridge did not send because its frame was over `BRIDGE_FRAME_MAX_BYTES`.
`failsafe_watchdog` is the state of the watchdog that sends a publisher's
failsafe, once after `hello_ok` and on every change.

The count and the list are both here on purpose, and they have to agree: the
list said twenty-four and named twenty-four while twenty-five files sat in the
directory, which is exactly the state somebody re-vendoring reads as "one of
these is stray".

**`../../fleetless_bridge/contracts_constants.json` is a second,
differently-shaped vendored artifact, not a schema** — a copy of the contracts
package's own `constants.json`, loaded at import time by `ros_runtime.py`
and `protocol.py` rather than only checked against by the test suite. It lives inside the Python
package, not here, because it has to ship with an installed robot (`setup.py`'s
`package_data`), while `schema/` only ever needs to exist for this package's
own suite. `test_the_vendored_constants_still_match_the_contracts` is its
staleness guard, same shape as the schema one. Before this, the values it
carries (`URDF_ASSET_NAME`, `ASSET_UPLOAD_HEADERS`) were Python literals
hand-typed under a comment naming the TypeScript constant they came from — the
exact drift these constants exist to prevent, surviving in the one place that
could not import them.

`ASSET_UPLOAD_MAX_BYTES` is gone from it: there is no per-file cap any
more, so the bridge no longer pre-checks a size and the cloud refuses on a
per-robot store instead. `ROBOT_ASSET_STORE_BYTES` is that store, exported
for the same reason the header names are — a limit one side cannot read is
two limits again — and the bridge reads it only to report it, never to
decide.

Since protocol 3 it also carries `LOW_BANDWIDTH_DEFAULTS`, the defaults the
low-bandwidth ROS parameters fall back to, read by `protocol.py` the same way
and for the same reason: a default typed twice is a default that disagrees
with itself eventually.

Since contracts 15.2.0 it carries `LIVE_DEFAULTS` and `LIVE_BOUNDS` too: the
default and the bounds of `live.max_packet_bytes`, the largest RTP packet the
bridge sends. `protocol.py` reads both. The ROS parameter is declared with the
default and refused outside the bounds, which are the two numbers the cloud
refuses a published document by.

Since 18.2.0 it carries `BRIDGE_FRAME_MAX_BYTES`, the largest text frame the
bridge sends (1.5 MiB against the cloud's 2 MiB socket limit). `protocol.py`
reads it; every frame that can grow past it is shaped to fit, and the writer
refuses the rest.

Since 19.1.0 it carries `ROBOT_DATAPOINT_FIELDS`, the datapoint fields
the bridge acts on, which the cloud pushes a publish for. Nothing in the
running bridge reads it: `test_ros_runtime.py` checks it against the fields a
config apply actually reads, so a field the bridge starts to act on cannot
stay cloud-only.

Since 1.3.0 it also carries the **protocol version window**:
`PROTOCOL_VERSION`, `PROTOCOL_VERSIONS` (which bridge version first spoke
each protocol version, and when that version was deprecated),
`PROTOCOL_SUNSET_DAYS` and `LATEST_BRIDGE_VERSION`. `protocol.py` reads the
first three at import time instead of typing them — until 2026-09 the `2` was
a literal on both sides of the wire, and one test stood between them and
drift. `LATEST_BRIDGE_VERSION` names a bridge release, so it is one release
behind by construction: the constant cannot name a package that does not
exist yet, and the follow-up contracts patch after a bridge release is what
catches it up.

**The three asset frames describe a conversation, not a payload.** The bytes never
travel on this socket — a frame is capped at 2 MiB and a mesh exceeds that
routinely — so these say what exists, transfer this, and here is how far I got,
while the bytes go over HTTP with the robot's own credential. A schema here is
not evidence that the transfer works; that needs an end-to-end check. They are
vendored so that this package builds and tests with nothing but this
repository and a `ros:humble` image — no npm, no network, no build step. Every one of these schemas is
self-contained (no cross-file `$ref`), which is why the REST-only shapes
(`robot-config-doc`, `action-config`, `service-config`, `publisher-config`,
`parameter-spec`, `datapoint-config`, `ros-graph`, `type-definition`,
`camera-list-response`, `live-session-response`, `snapshot-meta-response`,
... — used by the cloud's HTTP API, not the bridge protocol) are not
vendored here even though they describe the same data: `cloud-config`
embeds the whole `robot-config-doc` tree (and everything nested under it,
`cameras` included) inline, the same way `bridge-introspect` and
`bridge-type-definitions` embed the graph/field-tree shapes.

**`schema-outgoing/` is a second copy of exactly
seventeen of the thirty — the ones `protocol.py` sends, never
receives — in zod's *output* mode instead of `schema/`'s input mode.**
Input mode is the right description of the wire contract (a `.default()`ed
field reads optional, matching the real cloud's own lenient `zod.parse()`),
but every message in `protocol.py` is a hand-typed dict literal with no
static protection against a key typo — unlike an attribute access on a
dataclass, which would raise. Output mode reads `.default()`ed fields as
required and keeps `additionalProperties: false`, so `schemas.py`'s
`validate_frame` checks an outgoing frame (`OUTGOING_FRAME_NAMES`) against
this stricter copy by default, catching a missing or misspelled field here
instead of letting it reach the cloud's own parser, which would just
silently drop it. `schema/`'s copies of the same seventeen stay in service
too, for the rarer test that deliberately proves what the *contract*
tolerates rather than what this bridge's own serializer produces
(`strict=False`).

## Which version these came from

    Source: @fleetless/contracts@22.4.0
            artifacts/schema/, artifacts/schema-outgoing/, artifacts/constants.json

The release that carries the contracts change of fleetless/fleetless#1487
(`result_omitted.reason: 'not_kept'`), vendored with the bridge that sends it.
Every vendored file is byte-identical to its prerelease, 22.4.0-next.8.
Diffed file by file against the copies the previous pin (19.3.0) carried.
Changed:

- `bridge-job-update` and `bridge-job-status`, in both directories:
  `result_omitted` is a union on `reason` (`oneOf`). `too_large` keeps `bytes`
  and `limit_bytes`; `not_kept` carries neither (fleetless/fleetless#1487).
- `bridge-failsafe-watchdog`, in both directories: the descriptions of
  `state`, `reason` and `lateness_ms` name the publishers the failsafe
  process gets ready, within 20 s. No shape changed.
- `schema/cloud-config`: zod 4.6 writes a union of plain types as one `type`
  array where it wrote an `anyOf`, and some descriptions moved. The values
  it accepts are the same.
- `constants.json`: `LATEST_BRIDGE_VERSION` moves from 6.6.0 to 6.6.4.
  `protocol.py` only reads the version into a constant; the bridge acts on
  the one `hello_ok` names.

Every other vendored file is byte-identical. `bridge-state` is new in the
package and not vendored: it is the robot's state as the cloud reports it to
clients, not a frame on the robot's socket.

`test/test_contracts_sync.py` compares these copies against a real
`@fleetless/contracts` package when `FLEETLESS_CONTRACTS_DIR` names one — a
checkout, or the `package/` directory an
`npm pack @fleetless/contracts@<version>` unpacks to — and skips when the
variable is unset, saying so. It also checks that the package it was pointed at
carries the version this section names, so a comparison against some other
release cannot be reported as agreement with this line. The comparison is the
guard; this line is the record.

## Refreshing

1. Get the artifacts for the version you want:

       npm pack @fleetless/contracts@<version>
       tar xf fleetless-contracts-<version>.tgz

   `package/artifacts/` is what you need, and `package/` is what
   `FLEETLESS_CONTRACTS_DIR` should point at when you run the suite below.
   (From a contracts checkout, `pnpm artifacts` in it produces the same tree;
   a test there fails if the committed artifacts are stale.)

2. Copy `artifacts/schema/`, `artifacts/schema-outgoing/` and
   `artifacts/constants.json` over the copies here — **all of them, not the
   ones you think changed.** Hand-picking files is how a "we re-vendored" claim
   quietly stops being true.

3. Update the version above.

4. `FLEETLESS_CONTRACTS_DIR=<that directory> ./run-tests.sh`. Without the
   variable the four comparisons skip; `run-tests.sh` prints that it is
   skipping them, and it is those four that are the whole point of this step.

**"We re-vendored" and "nothing else changed" are different claims**, and only
the second one needs evidence: diff every vendored file against the new
version's artifacts rather than assuming a version bump moved nothing. An
overwrite that changes nothing and a copy that never happened look identical in
a directory listing, which is why the copy above is unconditional and the test
run after it is not optional.

Do not edit the files here — the contracts package is the source.

**The per-version history this file used to carry is gone.** It recorded, for
every re-vendor, which artifacts moved and which did not, by internal revision.
Those revisions name a repository this one no longer travels with, so the
entries could not be read by anybody using this file. What they were for — an
answer to "did this bump change a frame the bridge sends?" — is answered
instead by diffing the copies against the new version's artifacts, at the
moment somebody actually needs it.
