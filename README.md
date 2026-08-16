# rtps_stuff

A small exploratory C++ project that hand-rolls a slice of the RTPS (Real-Time
Publish-Subscribe) wire protocol — the protocol DDS uses for discovery —
directly on top of POSIX UDP sockets. The goal is to understand the protocol by
implementing it rather than using an existing DDS stack.

Totally vibecoded using GLM-5.2, no production intent. The project is a single-threaded, single-process chat demo that implements the discovery and pub/sub layers of RTPS, with a
Python ctypes wrapper for easy experimentation.

Currently implements an end-to-end pub/sub chat demo driving four layers of
the DDSI-RTPS protocol:

- **SPDP** (Simple Participant Discovery Protocol) — multicast announcement of
  participant GUIDs + a unicast locator.
- **SEDP** (Simple Endpoint Discovery Protocol) — unicast announcement of user
  data writers/readers per topic, with topic/type/QoS metadata.
- **User DATA** — best-effort send of short text messages over unicast to
  matched readers.
- **HEARTBEAT** — periodic best-effort liveness signalling (no ACKNACK /
  retransmit — reliability left out by design).

See `PROTOCOL.md` for the layer-by-layer implementation walkthrough and the
phase log.

There are two flavours of demo:

- `main` / `main2` — minimal standalone SPDP broadcaster / receiver pair
  (single stage only, used by the legacy `spdp_smoke` test).
- `node` — the full pub/sub participant that does SPDP + SEDP + user DATA +
  HEARTBEAT in one process. Run two instances to chat.

## Requirements

- C++20 compiler (clang++ used in development)
- CMake 3.0+
- Ninja (recommended generator)
- POSIX sockets (macOS / Linux; Windows is not supported)

## Build

```bash
cmake -S . -B build -G Ninja
cmake --build build
```

This produces three executables in `build/`, plus a ctypes-loadable Python
module `build/rtps_python.so`:

- `main` — SPDP broadcaster (`src/broadcast.cpp`). Sends participant
  announcements to `239.255.0.1:7400` every 5 seconds. Pass `--once` to send a
  single packet and exit, and `--if <ip>` to select the multicast interface
  (default `127.0.0.1`).
- `main2` — SPDP receiver + stub sender (`src/receiver.cpp`). Spawns a thread
  that listens on the multicast group and prints recognized SPDP parameters.
  The main thread is a stub for a future SEDP loop.
- `node` — the full pub/sub participant (`src/node.cpp`). See *Chat demo*
  below.
- `rtps_python.so` — a thin `extern "C"` wrapper around the
  `rtps::Node` class in `include/rtps/node.hpp`, loadable via Python's
  `ctypes`. See *Python bindings* below.

## SPDP-only demo

```bash
# Terminal 1: listen for announcements
./build/main2

# Terminal 2: broadcast a single packet
./build/main --once
```

By default both binaries use loopback (`127.0.0.1`) for the multicast
interface, so this runs locally without a real network. Override it with
`--if <ip>` on **both** sides (they must match, or the receiver won't get the
packets):

```bash
./build/main2 --if 192.168.1.10 &
./build/main --if 192.168.1.10 --once
```

## Chat demo (node)

`node` supports three roles:

- `pub <topic>` — publishes stdin lines to matched subscribers (does not print incoming).
- `sub <topic>` — prints received lines (does not publish).
- `pubsub <topic>` — does both: publishes its own stdin lines **and** prints lines received from other publishers on the same topic. Two or more `pubsub` nodes on the same topic form a small group chat.

```bash
# Terminal 1
./build/node pubsub /chat

# Terminal 2 (and 3, 4, ...)
./build/node pubsub /chat
```

Each `node` instance performs SPDP discovery on multicast `239.255.0.1:7400`,
exchanges SEDP endpoint info unicast to discovered peers, and sends user
DATA + HEARTBEATs over unicast. `pub`/`pubsub` read stdin lines and send each
to all matched readers; `sub`/`pubsub` print received lines.

When more than one publisher is known for a topic, received messages are
prefixed with a short sender id so you can tell them apart:

```
[/chat @f9:4f] hi from B
[/chat @c3:cd] hello from A
```

The `@hh:ll` suffix is the trailing two bytes of the sending participant's
`GuidPrefix` (the bytes the project derives from its data port). With a
single publisher only `[/chat] <text>` is shown.

Heartbeats appear on `sub`/`pubsub` (with `--verbose`) as
`[liveness] heartbeat for /chat sn=[lo..hi] count=N`.

CLI flags:

| Flag | Description | Default |
|---|---|---|
| `--if <ip>` | multicast + unicast interface IP | `127.0.0.1` |
| `--port <p>` | unicast data port (bind `0` = OS picks a free port) | auto (`0`) |
| `--verbose` (`-v`) | log discovery/SEDP/liveness chatter | off |
| `pub \| sub \| pubsub` | role | required |
| `/<topicname>` | topic | required |

Without `--port` the node binds its unicast socket to port 0 and lets the OS
assign a free port, advertised to peers via SPDP. This lets multiple
subscribers (or publishers) for the same topic coexist on one host without
clashing. Pass `--port <p>` if you need a fixed port (e.g. for
firewalling/observability).

By default (`--verbose` omitted) only published messages
(`[pub] N reader(s) <- "line"`) and received messages (`[/topic] line`) are
printed; the discovery, SEDP, peer, and heartbeat log lines are suppressed
until you pass `--verbose`.

For a non-loopback LAN, pass `--if <your-LAN-IP>` to both instances. Multiple
subscribers (or publishers) for the same topic work on one host without any
extra flags since each picks its own free unicast port.

## Python bindings

The `build/rtps_python.so` module is loaded by `python/rtps.py` (a plain
ctypes wrapper, no compilation step on the Python side). Each `Node` drives
the full C++ participant from inside the Python process:

```python
from rtps import Node

with Node(iface="127.0.0.1", port=0, role="sub", topic="/chat", verbose=True) as n:
    n.set_on_message(lambda line: print("got:", line))
    n.set_on_event  (lambda line: print("event:", line))
    n.start()
    import time; time.sleep(10)   # callbacks fire from worker threads
# __exit__ stops the node and frees the handle
```

API summary (mirrors the C++ `rtps::Node`):

| Python | C ABI | Notes |
|---|---|---|
| `Node(iface, port, role, topic, verbose=False)` | `rtps_node_create` | `port=0` = OS picks a free port |
| `n.start()` | `rtps_node_start` | spawns SPDP/SEDP/unicast/heartbeat workers |
| `n.publish(line)` -> `bool` | `rtps_node_publish` | `True` if delivered to ≥1 reader |
| `n.set_on_message(cb)` | `rtps_node_set_on_message` | `cb(str)` — formatted `[/topic] text` |
| `n.set_on_event(cb)` | `rtps_node_set_on_event` | `cb(str)` — `[peer] / [sedp] / [liveness] / [pub]` lines |
| `n.stop()` | `rtps_node_stop` | idempotent; joins worker threads |
| `__exit__` / `__del__` | `rtps_node_destroy` | calls `stop()` then frees the handle |

**Callback rules:**
- Set callbacks BEFORE `start()` so worker threads see them.
- `on_message` is for received chat lines: `[/chat] hello` (or
  `[/chat @hh:ll] hello` when multiple publishers write to the topic).
- `on_event` covers verbose discovery/SEDP/liveness chatter AND the
  publisher's own send confirmation (`[pub] 1 reader(s) <- "hello"`). It
  fires whenever registered, regardless of the `verbose` flag; `verbose`
  only controls whether those lines are also printed to C++ stdout when no
  callback is registered (the CLI default).
- Callbacks fire from worker threads; ctypes reacquires the GIL
  automatically before invoking them. Swallow exceptions inside the callback
  (the wrapper prints them to stderr and continues — letting one escape
  would tear down the process).

The library path is resolved as `$RTPS_LIB` if set, else
`build/rtps_python.so` relative to the project root.

## Test

```bash
# C++ unit + smoke tests
ctest --test-dir build --output-on-failure

# Python tests
PYTHONPATH=python python3 -m pytest tests/python/test_pubsub.py -v
```

Four test targets are registered with CTest:

| Test | Type | Covers |
|---|---|---|
| `parser_unit` | unit | `parseSpdpPacket` |
| `sedp_unit` | unit | `buildDataPacket` / `parseDataSubmessage`, `buildHeartbeatPacket` / `parseHeartbeatSubmessage`, `parseParameterList`, text payload round-trip |
| `spdp_smoke` | smoke | `main2` + `main --once` end-to-end SPDP on loopback |
| `pubsub_smoke` | smoke | two `node` instances exchanging a chat line over SPDP+SEDP+user DATA |

The pytest suite (`tests/python/test_pubsub.py`) supplements the C++ smoke
tests, exercising the public API via the ctypes binding in a single Python
process: `test_pubsub_single_message` (start a `sub` + `pubsub`, publish one
line, assert `on_message` fired with `[/chat] hello`) and
`test_on_event_fires_on_subscriber` (assert at least one `[peer]` and one
`[sedp]` event arrived on the sub's `on_event`).