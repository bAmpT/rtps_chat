# `rtps_stuff` — protocol & feature reference

This document is the authoritative, byte-level description of what
`rtps_stuff` implements of the DDSI-RTPS wire protocol (the protocol
underpinning OMG DDS), how each binary behaves, and exactly which messages
every node sends. It is intended as a reference; for build/run/test commands
see `README.md`, and for the original project-level notes see `CLAUDE.md`.

## Contents

1. [Scope](#1-scope)
2. [What is implemented](#2-what-is-implemented)
3. [Wire format reference](#3-wire-format-reference)
4. [Entity IDs and GUID construction](#4-entity-ids-and-guid-construction)
5. [The three node roles](#5-the-three-node-roles)
6. [Node internals](#6-node-internals)
7. [Message catalog](#7-message-catalog)
8. [Per-role send summary](#8-per-role-send-summary)
9. [Reception and dispatch](#9-reception-and-dispatch)
10. [Discovery and matching lifecycle](#10-discovery-and-matching-lifecycle)
11. [Legacy binaries](#11-legacy-binaries)
12. [Configuration reference](#12-configuration-reference)
13. [Tests](#13-tests)
14. [Known deviations from the DDSI-RTPS specification](#14-known-deviations-from-the-ddsi-rtps-specification)
15. [Phase log (history)](#15-phase-log-history)

---

## 1. Scope

`rtps_stuff` is a learning/teaching artifact, not a DDS implementation. It
hand-rolls the minimum slice of DDSI-RTPS needed to do one thing: **automatic
discovery of participants and endpoints on a host (or LAN), followed by a
best-effort text chat on a named topic.** Reliability, partitioning, content
filtering, keyed data, transient durability, security, transport-class
negotiation, leased participant expiry, and almost everything else in the
RTPS spec are deliberately omitted.

The implementation is on top of POSIX UDP sockets (`SOCK_DGRAM`); the wire
format is encoded directly with `#pragma pack(push,1)` structs and `memcpy`.
Little-endian host byte order is assumed throughout (consistent with PL_CDR_LE
encapsulation).

## 2. What is implemented

Two sets of binaries share the same wire library
(`include/rtps/rtps.hpp`):

### Legacy pair — single-stage SPDP demo

| Binary | Role |
|---|---|
| `main` (`src/broadcast.cpp`) | SPDP-only broadcaster. Periodically emits a participant announcement on the well-known multicast group. No SEDP, no user data. |
| `main2` (`src/receiver.cpp`) | SPDP-only receiver. Joins the multicast group and prints recognized SPDP parameters. The main thread is a stub that sleeps; it never sends SPDP. |

### Full participant — `node` (`src/node.cpp`)

`node` implements four DDSI-RTPS stages end-to-end:

1. **SPDP** (Simple Participant Discovery Protocol) — multicast announcement
   of this participant's GUID plus a unicast locator.
2. **SEDP** (Simple Endpoint Discovery Protocol) — unicast announcement of
   user data writers/readers per topic, carrying topic name, type name,
   and reliability/durability/ownership QoS.
3. **User DATA** — best-effort send of short text payloads over unicast to
   every matched reader on the same topic.
4. **HEARTBEAT** — periodic best-effort liveness signalling from writers to
   matched readers (no ACKNACK, no retransmit, no sequence-number tracking).

`node` supports three roles selectable on the command line:

- `pub` — owns a user **writer**; reads stdin and publishes each line.
- `sub` — owns a user **reader**; prints received lines (does not publish).
- `pubsub` — owns both a writer and a reader on the same topic, so the
  process can send stdin lines *and* print lines from other publishers.

## 3. Wire format reference

All wire structs live in `include/rtps/rtps.hpp` under
`#pragma pack(push, 1)`, giving exact 1-byte alignment. Offsets below are
from the start of each struct; all multi-byte fields are little-endian on
the wire because every packet sets flags bit 0 = "little-endian".

### 3.1 `RtpsHeader` — 20 bytes

The RTPS message header, prepended to every packet.

| Offset | Type | Field | Default value |
|---|---|---|---|
| 0  | `char[4]`    | `magic`      | `"RTPS"` (= `52 54 50 53`) |
| 4  | `ProtocolVersion` (2) | `version` | `{major=2, minor=4}` → `02 04` |
| 6  | `VendorId` (2)        | `vendorId` | `{0x7F, 0x01}` |
| 8  | `GuidPrefix` (12)     | `guidPrefix` | per-participant (see §4) |

Total: **20 bytes**. The `guidPrefix` identifies the sending participant; a
`GuidPrefix` + an `EntityId` together form a 16-byte GUID that names a
specific reader/writer endpoint.

### 3.2 `SubmessageHeader` — 4 bytes

One RTPS message can carry several submessages back-to-back; in this project
every packet contains exactly one.

| Offset | Type | Field | Meaning |
|---|---|---|---|
| 0 | `uint8_t` | `submessageId` | `0x15` = DATA, `0x07` = HEARTBEAT |
| 1 | `uint8_t` | `flags` | bit 0 = little-endian, bit 2 = serialized payload present (DATA only) |
| 2 | `uint16_t` | `submessageLength` | bytes after this header, excluding padding |

### 3.3 `DataSubmessageHeader` — 20 bytes

Follows `SubmessageHeader` when `submessageId == 0x15`.

| Offset | Type | Field | Default | Meaning |
|---|---|---|---|---|
| 0  | `uint16_t` | `extraFlags` | `0` | unused |
| 2  | `uint16_t` | `octetsToInlineQos` | `16` | offset to inline QoS (we emit none) |
| 4  | `EntityId` (4) | `readerId` | `{0,0,0},0x00` (unknown) | destination reader |
| 8  | `EntityId` (4) | `writerId` | `{0,0,0x01},0xc2` (SPDP builtin) | source writer |
| 12 | `SequenceNumber` (8) | `writerSN` | `high=0, low=1` | monotonic sequence number |

The serialized payload (if any, given flags bit 2 = 1) begins immediately
after byte 19, i.e. at offset 20 from the start of the `DataSubmessageHeader`.

### 3.4 `HeartbeatSubmessageHeader` — 28 bytes

Follows `SubmessageHeader` when `submessageId == 0x07`.

| Offset | Type | Field | Meaning |
|---|---|---|---|
| 0  | `EntityId` (4)  | `readerId` | destination reader |
| 4  | `EntityId` (4)  | `writerId` | source writer |
| 8  | `SequenceNumber` (8) | `firstSN` | lowest SN the writer still has available |
| 16 | `SequenceNumber` (8) | `lastSN`  | highest SN the writer has published |
| 24 | `uint32_t`      | `count` | monotonically increasing heartbeat counter |

### 3.5 `Locator` — 24 bytes

Used inside `PID_DEFAULT_UNICAST_LOCATOR` to tell peers where to send
unicast traffic.

| Offset | Type | Field | Meaning |
|---|---|---|---|
| 0  | `int32_t`  | `kind` | `1` = `LOCATOR_KIND_UDPv4` |
| 4  | `uint32_t` | `port` | unicast UDP port (host byte order at the API) |
| 8  | `uint8_t[16]` | `address` | UDPv4: bytes 12..15 hold the IPv4 in network order; bytes 0..11 are zero |

### 3.6 QoS policy structs — 4 bytes each

Encoded inline in SEDP parameter lists. Each is a single `uint32_t kind`
matching the DDS-RTPS QoS policy-kind enumerators.

| Struct | Default `kind` | Numerics |
|---|---|---|
| `ReliabilityQosPolicy` | `1` (BEST_EFFORT) | `2` would be RELIABLE |
| `DurabilityQosPolicy`  | `0` (VOLATILE) | `1` would be TRANSIENT_LOCAL, etc. |
| `OwnershipQosPolicy`   | `0` (SHARED) | `1` would be EXCLUSIVE |

`node` always advertises the default values; it does not negotiate QoS.

### 3.7 `ParameterHeader` — 4 bytes

Every entry inside a PL_CDR parameter list begins with one.

| Offset | Type | Field | Meaning |
|---|---|---|---|
| 0 | `uint16_t` | `parameterId` | one of the `PID_*` values (§3.8) |
| 2 | `uint16_t` | `length` | byte length of the parameter value, padded to a multiple of 4 |

A parameter list is terminated by a `PID_SENTINEL` parameter whose `length`
is `0` and whose value is empty.

### 3.8 `ParameterId` values in use

| Name | Value | Used by | Value payload |
|---|---|---|---|
| `PID_PAD`                          | `0x0000` | — | (reserved) |
| `PID_SENTINEL`                     | `0x0001` | SPDP, SEDP | terminates the list |
| `PID_PARTICIPANT_LEASE_DURATION`   | `0x0002` | (defined, not emitted) | duration |
| `PID_TOPIC_NAME`                   | `0x0005` | SEDP | CDR string (§3.9) |
| `PID_TYPE_NAME`                    | `0x0007` | SEDP | CDR string (§3.9) |
| `PID_PROTOCOL_VERSION`             | `0x0015` | SPDP | 2 bytes + 2 pad |
| `PID_VENDORID`                     | `0x0016` | SPDP | 2 bytes + 2 pad |
| `PID_RELIABILITY`                  | `0x001A` | SEDP | `ReliabilityQosPolicy` (4) |
| `PID_DURABILITY`                   | `0x001D` | SEDP | `DurabilityQosPolicy` (4)  |
| `PID_OWNERSHIP`                    | `0x001F` | SEDP | `OwnershipQosPolicy` (4)   |
| `PID_DEFAULT_UNICAST_LOCATOR`      | `0x002F` | SPDP | `Locator` (24) |
| `PID_PARTICIPANT_GUID`             | `0x0050` | SPDP | 16-byte GUID |
| `PID_ENDPOINT_GUID`               | `0x005A` | SEDP | 16-byte GUID |

### 3.9 CDR encapsulation headers & strings

Every DATA submessage payload begins with a 4-byte encapsulation header
identifying the data representation:

- `00 03 00 00` — **PL_CDR_LE** (Parameter List CDR, little-endian). Used by
  SPDP and SEDP payloads, whose content is a parameter list.
- `00 01 00 00` — **CDR_LE** (plain CDR, little-endian). Used by user DATA
  payloads (§7.3).

`PID_TOPIC_NAME` / `PID_TYPE_NAME` carry a **CDR string**: a 4-byte
little-endian length (counting the trailing NUL but not the length field
itself), the characters, a NUL terminator, and zero padding to a 4-byte
boundary. Example for `"/chat"`: `06 00 00 00 2f 63 68 61 74 00 00 00` (length
6 = 5 chars + NUL; padded to 8 with 2 zero bytes).

Plain binary parameters (`PID_PROTOCOL_VERSION`, `PID_VENDORID`,
`PID_PARTICIPANT_GUID`, `PID_DEFAULT_UNICAST_LOCATOR`, the QoS policies,
`PID_ENDPOINT_GUID`) are emitted with `appendParameter`, which pads the value
to the next 4-byte boundary with zero bytes. For values that are already a
multiple of 4 bytes (GUIDs, locator, QoS) this means no extra padding.

## 4. Entity IDs and GUID construction

A GUID = `GuidPrefix` (12 bytes, identifies the participant) +
`EntityId` (4 bytes, identifies an endpoint on that participant).

### 4.1 GuidPrefix

Each `node` constructs its `GuidPrefix` from its unicast data port so that two
instances on one host get distinct prefixes without any configuration:

```
11 22 33 44 55 66 77 88 00 00 <port-hi> <port-lo>
```

Bytes 10..11 = `dataPort` in big-endian order (high byte, low byte). Because
`dataPort` defaults to "OS-picked free port" (§12), distinct participants get
distinct prefixes automatically. The two trailing bytes are also what appears
in the short sender id (`@hh:ll`) on received messages when multiple
publishers share a topic.

The legacy `main`/`main2` binaries use the default `GuidPrefix`
`{1..12}` (i.e. bytes `01 02 03 04 05 06 07 08 09 0a 0b 0c`).

### 4.2 Built-in entity IDs

| Symbol | entityKey | entityKind | Wire ID | Owner |
|---|---|---|---|---|
| SPDP builtin participant writer | `{0,0,0x01}` | `0xc2` | `0x000001c2` | `node`, `main` |
| SEDP publications writer | `{0,0,0x02}` | `0xc2` | `0x000002c2` | `node` (pub & pubsub) |
| SEDP subscriptions writer | `{0,0,0x03}` | `0xc2` | `0x000003c2` | `node` (sub & pubsub) |
| Participant entity (in `PID_PARTICIPANT_GUID`) | `{0,0,0x00}` | `0x01` | `0x00000001` | all |
| Unknown reader | `{0,0,0x00}` | `0x00` | `0x00000000` | used as default `readerId` |

`0xc2` = "built-in writer with key, unreliable, best-effort" per RTPS §8.1.

### 4.3 User-defined entity IDs

For each user endpoint, `node` mints a 3-byte entity key from the **topic
name** with an FNV-1a 32-bit hash, taking the low 24 bits:

```cpp
uint32_t h = 2166136261u;
for (char c : topic) { h ^= (uint8_t)c; h *= 16777619u; }
entityKey = { (h>>16)&0xFF, (h>>8)&0xFF, h&0xFF };
entityKind = writer ? 0x02 : 0x07;   // 0x02 = user writer w/ key, 0x07 = user reader w/ key
```

This is **deterministic**: every participant computes the same entity ID for
the same topic+role, so when a publisher addresses a matched reader by
`(peerLocator, readerEntityId)` the reader's endpoint is precisely the one
the publisher hashed. Collisions across distinct topics are astronomically
unlikely for a demo (3-byte FNV-1a).

## 5. The three node roles

| Role | Owns | Sends | Receives / prints |
|---|---|---|---|
| `pub`     | 1 user writer  | user DATA, HEARTBEAT                       | nothing (logs only) |
| `sub`     | 1 user reader  | nothing                                     | user DATA           |
| `pubsub`  | 1 user writer + 1 user reader | user DATA, HEARTBEAT          | user DATA           |

`pubsub` announces **both** a publications-writer endpoint (via SEDP
publications writer `0x000002c2`) and a subscriptions-reader endpoint (via
SEDP subscriptions writer `0x000003c2`). It also self-filters incoming SEDP
by `GuidPrefix` so it doesn't register its own writer/reader as remote peers
(which would otherwise cause it to send DATA to its own reader).

## 6. Node internals

### 6.1 Sockets

A `node` opens two UDP sockets on startup:

| Socket | Bind | Options | Purpose |
|---|---|---|---|
| `mcastFd` | `INADDR_ANY:7400` | `SO_REUSEADDR`, `SO_REUSEPORT`, `IP_ADD_MEMBERSHIP` (group `239.255.0.1`, iface `--if`), `IP_MULTICAST_IF` = `--if`, `IP_MULTICAST_LOOP=1`, `SO_RCVTIMEO=1s` | SPDP send + receive on the well-known discovery multicast group |
| `uniFd`   | `INADDR_ANY:<dataPort>` (`0` → OS-assigned) | `SO_REUSEADDR`, `SO_RCVTIMEO=1s` | SEDP, user DATA, HEARTBEAT send + receive on this participant's unicast port |

`SO_REUSEPORT` on `mcastFd` is what lets multiple participants on one host
all bind port 7400 and each receive a copy of incoming SPDP multicasts.

`IP_MULTICAST_LOOP=1` is required because in loopback test mode both
participants share one host — peer-to-peer multicast is delivered through the
loopback path. Own announcements are filtered out by `GuidPrefix` instead.

If `--port` is not supplied, `uniFd` binds port 0; `openSockets()` then calls
`getsockname()` to learn the OS-assigned port and updates `dataPort_` and
`myPrefix_` accordingly. The advertised locator (whose port is published via
SPDP) therefore always matches the bound port.

### 6.2 Threads

| Thread | Role | Loop |
|---|---|---|
| `spdpTxTask`   | SPDP tx                | send one immediately; then every 5 s |
| `spdpRxTask`   | SPDP rx                | blocking `recvfrom`, 1 s timeout; on a *new* peer, eagerly call `sendSedpTo(peerLoc)` |
| `sedpTxTask`   | SEDP tx (periodic)     | every 5 s call `announceSedpToAllPeers()` |
| `unicastRxTask`| SEDP / user DATA / HB rx| blocking `recvfrom`, 1 s timeout; dispatch by `submessageId` and writer id |
| `heartbeatTxTask` | HEARTBEAT tx         | only if `hasWriter()`; every 2 s, to all matched readers |
| main thread    | stdin publisher or idle| `pub`/`pubsub`: `publisherTask()` (blocks on `std::getline`); `sub`: 200 ms sleep loop |

All threads observe the `std::atomic<bool> g_running` flag. SIGINT or stdin
EOF sets it to false; the main thread then joins all worker threads and
closes both sockets.

### 6.3 Peer table

```
std::map<PeerKey /*12 bytes*/, Peer>
Peer {
    GuidPrefix                                   prefix;
    Locator                                      locator;     // unicast data endpoint
    std::chrono::steady_clock::time_point        lastSeen;
    std::vector<EndpointInfo>                    endpoints;   // learned via SEDP
    bool                                         sedpAnnouncedTo;
}
EndpointInfo {
    EntityId endpoint; bool isWriter; std::string topic, typeName;
    ReliabilityQosPolicy reliability; DurabilityQosPolicy durability;
    OwnershipQosPolicy ownership;
}
```

The map is mutex-guarded (`peersMtx_`). SPDP rx inserts/upserts peers and
their locators; SEDP rx inserts/upserts remote endpoints under the owning
peer. The `sedpAnnouncedTo` field is currently unused; the eager-reactive
SEDP send on new-peer discovery has replaced the need for it.

Two self-filtering rules keep the peer table free of self-references:
- SPDP rx drops packets whose `writerGuidPrefix == myPrefix_`.
- SEDP handler drops packets whose `writerGuidPrefix == myPrefix_`.

A "stub peer" path in `upsertEndpoint` saves an endpoint even if SPDP hasn't
arrived yet: when SEDP arrives first, a stub peer is created using the packet
source `sockaddr_in` as a temporary locator, and a later SPDP upgrades the
locator from `PID_DEFAULT_UNICAST_LOCATOR`. This closes a startup race where
the sub's first SPDP was missed by a pub that started later.

### 6.4 Matching

- `matchedReaders()` walks the peer table and returns every `(sockaddr_in,
  EntityId)` pair where `!endpoint.isWriter && endpoint.topic == topic_`,
  i.e. every remote reader that subscribed to our topic.
- `topicForWriter(prefix, entityId)` reverse-maps a writer's `EntityId` to
  its topic by scanning the cached SEDP writer endpoints of the owning peer.
- `countWritersForTopic(topic)` = remote writers for the topic via SEDP +
  1 if we own a writer ourselves (used to decide whether received messages
  need a sender-id prefix for disambiguation).

## 7. Message catalog

This is the heart of the document. For every kind of message `node` puts on
the wire, this section lists who sends it, on which socket, to what
destination, at what cadence, and the exact byte-level content.

Throughout this section, "header" = `RtpsHeader` (20) + `SubmessageHeader`
(4) and, for DATA, `DataSubmessageHeader` (20). All multi-byte fields are
little-endian.

### 7.1 SPDP DATA — participant announcement

**Sent by:** `node` (any role) and `main`.

**Socket / destination:** `mcastFd` → `239.255.0.1:7400` (UDP multicast,
the RTPS Domain 0 discovery endpoint).

**Cadence:** one packet immediately on startup, then one every **5 seconds**
(`main` honors `--once` to send only one and exit).

**Writer id:** `0x000001c2` (SPDP builtin participant writer).
**Reader id:** `0x00000000` (unknown).
**Sequence number:** `spdpSeq_` (per-node monotonic, starts at 1).

#### Payload: PL_CDR_LE parameter list

| Parameter | PID | Length | Content |
|---|---|---|---|
| Encapsulation header | — | 4 | `00 03 00 00` (PL_CDR_LE) |
| `PID_PROTOCOL_VERSION` | `0x0015` | 2 (+2 pad) | `02 04 00 00` |
| `PID_VENDORID`        | `0x0016` | 2 (+2 pad) | `7f 01 00 00` |
| `PID_PARTICIPANT_GUID`| `0x0050` | 16         | `<myPrefix:12> 00 00 00 01` (participant entity) |
| `PID_DEFAULT_UNICAST_LOCATOR` | `0x002F` | 24 | `kind=1 (4)  port=<dataPort_>(4)  <12 zeros> <iface IP:4>` |
| `PID_SENTINEL`        | `0x0001` | 0 | (terminator; 4 bytes of header only) |

`node` always includes the locator (so peers know where to send SEDP and
user DATA). `main` does *not* — it only carries protocol version, vendor,
participant GUID, and sentinel.

#### Total packet size

- `node`: 20 + 4 + 20 + (4 + 8 + 8 + 20 + 28 + 4) = **116 bytes**.
- `main`: 20 + 4 + 20 + (4 + 8 + 8 + 20 + 4) = **88 bytes**.

### 7.2 SEDP DATA — endpoint announcement

**Sent by:** `node`. For each user endpoint it owns, it sends one SEDP DATA
per peer.

**Socket / destination:** `uniFd`, unicast to each discovered peer's
advertised `PID_DEFAULT_UNICAST_LOCATOR` (IP + port).

**Cadence — three triggers:**
1. *Reactive*: in `spdpRxTask`, immediately when a **new** peer is
   discovered, via `sendSedpTo(peerLocator)`. This avoids waiting for the
   5 s timer so matching completes quickly.
2. *Periodic*: every **5 s** from `sedpTxTask` via
   `announceSedpToAllPeers()`, as a safety retransmit in case a peer missed
   the first send.
3. *Pre-publish*: once at the start of `publisherTask()` (pub / pubsub) via
   `announceSedpToAllPeers()`, to ensure peers definitely know our writer
   before we publish anything from a piped stdin.

**Writer id:** depends on the endpoint being announced:
- user writer  → announced by SEDP **publications writer** `0x000002c2`.
- user reader  → announced by SEDP **subscriptions writer** `0x000003c2`.

So a `pubsub` node emits **two** SEDP DATA packets per peer (one per
endpoint), each on a different `writerId`.

**Reader id:** `0x00000000` (unknown — broadcast to all SEDP readers).
**Sequence number:** `sedpSeq_` (shared, per-node monotonic across all SEDP
sends, starts at 1).

#### Payload: PL_CDR_LE parameter list

| Parameter | PID | Length | Content |
|---|---|---|---|
| Encapsulation header | — | 4 | `00 03 00 00` |
| `PID_ENDPOINT_GUID`   | `0x005A` | 16 | `<myPrefix:12> <userEndpoint:4>` |
| `PID_TOPIC_NAME`      | `0x0005` | CDR string | e.g. `/chat` → `06 00 00 00 2f 63 68 61 74 00 00 00` |
| `PID_TYPE_NAME`       | `0x0007` | CDR string | always `"text"` |
| `PID_RELIABILITY`     | `0x001A` | 4 | `01 00 00 00` (BEST_EFFORT) |
| `PID_DURABILITY`      | `0x001D` | 4 | `00 00 00 00` (VOLATILE)    |
| `PID_OWNERSHIP`       | `0x001F` | 4 | `00 00 00 00` (SHARED)      |
| `PID_SENTINEL`        | `0x0001` | 0 | terminator |

#### Total packet size

For topic `/chat`, type `text`:
20 + 4 + 20 + (4 + 20 + 16 + 16 + 8 + 8 + 8 + 4) = **128 bytes** per SEDP
DATA. A `pubsub` emits two of these per peer (one as `0x000002c2`, one as
`0x000003c2`).

### 7.3 User DATA — published text message

**Sent by:** `node` only when the main thread is `publisherTask()` — i.e.
roles `pub` and `pubsub`, once per non-empty stdin line.

**Socket / destination:** `uniFd`, unicast to each entry returned by
`matchedReaders()` — i.e. one packet **per matched remote reader**, sent
to that peer's advertised locator, with that reader's `EntityId` in the
`readerId` field. So if two peers each subscribe to `/chat`, one stdin line
becomes two unicast packets.

**Writer id:** this node's user writer entity (`FNV-1a(topic)` → kind
`0x02`), i.e. the writer endpoint announced via SEDP publications.
**Sequence number:** `userDataSeq_` (starts at 1, incremented per published
line). `lastSentSN_` is updated to this value so HEARTBEATs (§7.4) advertise
the correct high-water mark.

#### Payload: CDR_LE + raw UTF-8

The payload uses *plain* CDR_LE encapsulation (not PL_CDR_LE):
```
00 01 00 00     encapsulation header
<utf-8 bytes>   raw message bytes (no length prefix, no NUL, no padding)
```
Example: `"hello"` → `00 01 00 00 68 65 6c 6c 6f` (9 bytes).

> **This is an intentional ad-hoc framing, not valid CDR.** See §14 for the
> spec deviation. Both ends of this project share `rtps.hpp`, so they agree
> on the framing.

#### Total packet size

For a 5-character message: 20 + 4 + 20 + 4 + 5 = **53 bytes**.

### 7.4 HEARTBEAT — liveness signal

**Sent by:** `node` roles `pub` and `pubsub` only (the
`heartbeatTxTask` returns immediately if `!hasWriter()`).

**Socket / destination:** `uniFd`, unicast to each matched reader's locator
(one packet per matched reader, addressed to that reader's `EntityId`).

**Cadence:** every **2 seconds**, only while at least one matched reader
exists. No packets are sent when `matchedReaders()` is empty (e.g. before
discovery completes).

**Submessage id / flags:** `0x07` / `0x01` (little-endian, no Final bit, no
payload — HEARTBEAT carries no serialized data).

#### Body: `HeartbeatSubmessageHeader`

| Field | Value |
|---|---|
| `readerId`     | matched reader's `EntityId` (per destination) |
| `writerId`     | this node's user writer `EntityId` |
| `firstSN`      | `high=0`, `low=1`        — always advertised from SN 1 |
| `lastSN`       | `high=0`, `low=lastSentSN_` — highest user DATA SN published so far |
| `count`        | `++hbCount_` — monotonically increasing heartbeat counter |

`firstSN` is fixed at 1 because the project doesn't track a sliding reliable
window; we simply advertise "everything from sequence 1 up to the latest".

> No `ACKNACK` is sent by readers and no retransmit is performed by writers
> (reliability is explicitly out of scope, §14).

#### Total packet size

20 + 4 + 28 = **48 bytes**.

## 8. Per-role send summary

| Message | `pub` | `sub` | `pubsub` | `main` | `main2` |
|---|---|---|---|---|---|
| SPDP DATA (mcast 7400, every 5 s)         | ✓ (with locator) | ✓ | ✓ | ✓ (**no** locator) | ✗ (does not send SPDP) |
| SEDP publications DATA (`0x000002c2`)    | ✓ per peer | ✗ | ✓ per peer | ✗ | ✗ |
| SEDP subscriptions DATA (`0x000003c2`)    | ✗ | ✓ per peer | ✓ per peer | ✗ | ✗ |
| User DATA (per stdin line, to matched readers) | ✓ | — | ✓ | ✗ | ✗ |
| HEARTBEAT (every 2 s, to matched readers)      | ✓ | ✗ | ✓ | ✗ | ✗ |
| SEDP reacted on *new peer* discovered          | ✓ | ✓ | ✓ | n/a | n/a |
| SEDP pre-publish flush in `publisherTask`       | ✓ | n/a | ✓ | n/a | n/a |

Conversely, what each role *receives and prints*:

| Role | Prints to stdout (default mode, no `--verbose`) |
|---|---|
| `pub`     | `[pub] N reader(s) <- "line"` for every stdin line that gets published |
| `sub`     | `[/topic] line` (or `[/topic @hh:ll] line` when >1 publisher is known) |
| `pubsub`  | both: its own `[pub] ...` lines *and* received `[/topic] ...` lines |
| `main`    | "Sent SPDP Announcement Packet (N bytes). Sequence: K" |
| `main2`   | "[Receiver] SPDP-Paket erkannt von IP: ...", per received SPDP |

With `--verbose`/`-v`, `node` additionally prints the `[node]`, `[peer]`,
`[sedp]`, `[liveness]`, and other diagnostic lines described throughout
this document.

## 9. Reception and dispatch

`unicastRxTask` reads from `uniFd` and dispatches by submessage ID and
writer ID:

| `submessageId` | `writerId` is | Action |
|---|---|---|
| `0x15` (DATA)  | SPDP builtin `0x000001c2`             | impossible unicast (SPDP comes via mcastFd) — ignored |
| `0x15`         | SEDP publications `0x000002c2`        | `handleSedpData(... remoteIsWriter=true)`  — store as remote writer endpoint |
| `0x15`         | SEDP subscriptions `0x000003c2`       | `handleSedpData(... remoteIsWriter=false)` — store as remote reader endpoint |
| `0x15`         | anything else                         | user DATA: resolve topic via `topicForWriter`, extract text, print as `[/topic] ...` if `hasReader()` |
| `0x07`         | —                                     | HEARTBEAT: log `[liveness] heartbeat for <topic> sn=[lo..hi] count=N from guid=...` (verbose only) |
| other          | —                                     | log `[unicast] N bytes (submsg id 0x..: ignored)` (verbose only) |

`spdpRxTask` reads from `mcastFd`. On a valid SPDP DATA (writer id
`0x000001c2`), not from ourselves, it inserts/upserts the peer's
`PID_DEFAULT_UNICAST_LOCATOR` and, if the peer is new, immediately sends
our SEDP endpoints to it via `sendSedpTo(peerLoc)`.

`handleSedpData` parses the parameter list, looking for
`PID_ENDPOINT_GUID` (required), `PID_TOPIC_NAME` (required),
`PID_TYPE_NAME`, and the three QoS PIDs. Incomplete announcements are
ignored (verbose log). Otherwise the endpoint is upserted under the owning
peer (auto-creating a stub peer from the source `sockaddr_in` if SPDP
hasn't arrived yet).

The sub/p SIDE never sends SPDP/SEDP/userDATA/HB but still runs the same
rx tasks, so it accepts incoming SEDP and user DATA exactly the same way.

## 10. Discovery and matching lifecycle

Walk-through for the canonical demo (one `node sub /chat` started before
one `node pub /chat`):

```
T=0      sub starts: opens mcastFd (7400) + uniFd (OS picks port P1, say 51234).
         myPrefix = 11 22 ... 00 00 C8 22 (P1 hi/lo).
         spdpTxTask sends SPDP DATA to 239.255.0.1:7400 with locator 127.0.0.1:51234.
         spdpRxTask, sedpTxTask, unicastRxTask, heartbeatTxTask are running.
         heartbeatTxTask returns immediately (no writer).
         main thread enters the 200ms sleep loop.

T=1s     pub starts: opens mcastFd (7400) + uniFd (OS picks port P2, say 51235).
         myPrefix = 11 22 ... 00 00 C8 23.
         spdpTxTask sends SPDP DATA to 239.255.0.1:7400 with locator 127.0.0.1:51235.
         pub's spdpRxTask receives the *next* sub SPDP (the one sub sent at
         around T=5s, or it sees the sub's T=0 SPDP because it was already
         on the group — depends on the loop).
         On receiving sub's SPDP, pub stores peer (sub) with locator
         127.0.0.1:51234, isNew=true → eagerly sendSedpTo(sub's locator):
         one SEDP DATA to 127.0.0.1:51234 with writerId=0x000002c2, payload
         advertising pub's user writer for /chat.
         sub's unicastRxTask receives it, calls handleSedpData(remoteIsWriter=true),
         upserts pub's writer endpoint under peer (pub).

         Meanwhile sub's spdpRxTask receives pub's SPDP, stores peer (pub)
         with locator 127.0.0.1:51235, isNew=true → eagerly sendSedpTo(pub):
         one SEDP DATA with writerId=0x000003c2, payload advertising sub's
         user reader for /chat.
         pub's unicastRxTask receives it, upserts sub's reader endpoint.

         Matching is now bidirectional. pub has matched readers for /chat;
         sub has matched writers for /chat.

T=1.x    publisherTask: matchedReaders() is non-empty; calls
         announceSedpToAllPeers() (one more SEDP push for safety), then
         enters the getline loop.

T=stdin  user types a line "hi" on pub's stdin. publisherTask builds a
         user DATA packet, writer = pub's user writer entity, reader =
         sub's reader entity, seqLow=1, payload = 00 01 00 00 68 69.
         sendto(uniFd, ..., 127.0.0.1:51234).
         sub's unicastRxTask parses it, topicForWriter returns "/chat",
         extractTextFromPayload returns "hi". countWritersForTopic returns
         1 (only the one remote writer) so the message prints as
         "[/chat] hi".

T=2s+    pub's heartbeatTxTask wakes, finds matched readers, builds one
         HEARTBEAT per reader with firstSN=1, lastSN=lastSentSN, count=1.
         sub logs "[liveness] heartbeat for /chat sn=[1..1] count=1 ...".
         Repeats every 2 s for the lifetime of the pub, with lastSN growing
         as more lines are typed and count incrementing.
```

Multiple subscribers: each `sub` advertises its own locator (different
auto-picked port). The `pub`'s `matchedReaders()` collects all of them, so
one stdin line fans out to N readers.

Multiple publishers / `pubsub`: each publisher has its own `GuidPrefix`
(distinct trailing bytes). `countWritersForTopic` includes ourselves if we
own a writer, so a `pubsub` printing a received line sees N>1 writers and
emits `[/chat @hh:ll] text` to disambiguate the sender. With a single writer
the sender suffix is omitted for readability.

## 11. Legacy binaries

### 11.1 `main` (`src/broadcast.cpp`)

Single-purpose SPDP-only broadcaster. CLI: `main [--once] [--if <ip>]`.

- Creates a single UDP socket, sets `IP_MULTICAST_IF` to the chosen iface
  (default `127.0.0.1`).
- Sends one SPDP DATA per loop iteration to `239.255.0.1:7400`.
- `--once` sends one and exits; otherwise loops with a 5 s sleep.
- The SPDP payload is the same as `node`'s **except** it does *not* include
  `PID_DEFAULT_UNICAST_LOCATOR` (no unicast endpoint to advertise), giving
  a packet total of **88 bytes**.
- Used by the `spdp_smoke` smoke test against `main2`.

### 11.2 `main2` (`src/receiver.cpp`)

SPDP-only multicast receiver with a stub main. CLI: `main2 [--if <ip>]`.

- Spawns a `receiverTask` thread that `SO_REUSEADDR`-binds `INADDR_ANY:7400`,
  joins `239.255.0.1` via `IP_ADD_MEMBERSHIP` on `--if`, and parses incoming
  SPDP DATA with `parseSpdpPacket`, printing the German-language line
  `"[Receiver] SPDP-Paket erkannt von IP: ..."` and noting when a
  `PID_PARTICIPANT_GUID` parameter is observed.
- The main thread does **not** send SPDP at all — it sleeps for the
  process lifetime. The `sendFd` it opens is unused.
- `SedpBuiltinEndpoints` (§4.2) is defined in this file but never used.

## 12. Configuration reference

`node` recognizes the following CLI flags (any order) plus a positional
role and topic:

| Flag | Default | Effect |
|---|---|---|
| `--if <ip>`   | `127.0.0.1`  | Multicast interface (`IP_MULTICAST_IF` / `IP_ADD_MEMBERSHIP` iface) and the IPv4 placed in `PID_DEFAULT_UNICAST_LOCATOR.address`. Validated with `inet_pton` up front. |
| `--port <p>`  | `0` (auto)  | Pins the unicast data port. `0` means "let the OS pick a free port"; `getsockname()` then learns the assigned port and `myPrefix_` is recomputed from it. A non-zero `--port` will fail with `EADDRINUSE` if that port is already bound. |
| `--verbose`, `-v` | off | Enables the `[node]`/`[peer]`/`[sedp]`/`[liveness]`/`[sub]`/`[unicast]` diagnostic lines. Off by default, only `[pub] ...` and `[/topic] ...` are printed. |
| `pub` \| `sub` \| `pubsub` (required) | — | Role (§5). |
| `/<topicname>` (required, must start with `/`) | — | Topic to subscribe to / publish on. Also the seed for the FNV-1a entity-key hash (§4.3). |

`main` accepts `--once` and `--if`; `main2` accepts `--if`.

## 13. Tests

`ctest --test-dir build --output-on-failure` runs four targets:

| Test | Type | Covers |
|---|---|---|
| `parser_unit` | unit | `parseSpdpPacket` happy-path, too-short, wrong-magic, non-SPDP writer |
| `sedp_unit`   | unit | `buildDataPacket` / `parseDataSubmessage` round-trip for SEDP and user text; `buildHeartbeatPacket` / `parseHeartbeatSubmessage` round-trip; `parseParameterList` asserts 4 params pulled from a SEDP payload; text payload round-trip via `buildTextPayload` / `extractTextFromPayload`; too-short rejection for DATA and HEARTBEAT |
| `spdp_smoke`  | smoke | Spawns `main2`, then `main --once`, asserts `main2` logs `[Receiver] SPDP-Paket erkannt` on loopback multicast. |
| `pubsub_smoke`| smoke | Spawns `node sub /chat`, then `node pub /chat` fed `"hello from rtps_stuff\n"` via a stdin pipe; asserts the subscriber's stdout contains `[/chat] hello`. Uses a `poll()`-based drain that waits for the marker rather than a fixed sleep. |

There is no test exercising the `pubsub` role or multi-publisher sender
disambiguation end-to-end yet — both are covered by manual verification
only (see §15).

## 14. Known deviations from the DDSI-RTPS specification

`rtps_stuff` is **not interoperable** with third-party DDS implementations.
The deviations are intentional and localized:

1. **User DATA payload is not a real CDR string.** It's a 4-byte CDR_LE
   encapsulation header followed by raw UTF-8 bytes (no length prefix, no
   NUL, no 4-byte alignment). A spec-accurate peer would fail to parse it.
   This is the single biggest interop blocker; upgrading `buildTextPayload`
   to emit a CDR `string` (4-byte length + chars + NUL + 4-align) and
   `extractTextFromPayload` to read one would fix it.

2. **No reliability.** No writer-side sequence-number tracking, no
   `HEARTBEAT`-driven `ACKNACK`, no retransmit, no `GAP`. The
   `HEARTBEAT` submessages we send are purely liveness signalling and have
   no effect on the reader's state.

3. **No lease expiry.** `PID_PARTICIPANT_LEASE_DURATION` is defined in the
   enum but never emitted or enforced; peers never expire from the table.

4. **QoS is advertised but not negotiated.** We always publish
   `BEST_EFFORT` / `VOLATILE` / `SHARED` and ignore the values seen from
   peers. A reader advertising `RELIABLE` would still be matched.

5. **No inline QoS, no keyed data, no content filters, no partitions.**
   `octetsToInlineQos` is hard-coded to 16 and no inline QoS is emitted;
   data is unkeyed; topics are matched purely by string equality.

6. **Built-in writers are not paired with readers.** Real RTPS uses built-in
   *readers* on each participant to acknowledge built-in *writers* on peers
   (reliable discovery). We treat SEDP/SPDP as best-effort fire-and-forget
   and rely on periodic re-sends (5 s) in lieu of retransmit.

7. **Only UDPv4 unicast/multicast, only IPv4.** No UDPv6, no TCPv4/TCPv6
   locators, no shared-memory transport.

8. **`submessageLength` for the last submessage.** Some real RTPS readers
   accept `submessageLength == 0` to mean "extends to the end of the
   message"; we always emit the actual length, which is also spec-compliant.

9. **`HeartbeatSubmessageHeader` flags.** We set flags to `0x01` (LE only).
   The spec's "Final" bit (flag bit 1) and "Liveliness" bit (flag bit 3) are
   not set, so technically a strict reader would expect an `ACKNACK` reply;
   ours don't, and we don't act on the absence of one.

10. **Vendor ID and protocol version are hard-coded** to `{0x7F,0x01}` and
    `{2,4}`; we don't negotiate or downgrade.

11. **CLAUDE.md mentions the SPDP writer as `0x000100C2`.** That doc line is
    stale — the actual code uses the correct `{0,0,0x01}+0xc2` =
    `0x000001c2`. Per the project's surgical-changes rule this was flagged
    but not edited as part of the protocol work.

## 15. Phase log (history)

This section is kept as the building-log of how the implementation grew.
The authoritative reference for the current state is §1–14 above.

- **Phase 1 (done):** Added Locator/QoS/Heartbeat structs, new PIDs,
  `buildDataPacket`, `parseDataSubmessage`, `buildHeartbeatPacket`,
  `parseHeartbeatSubmessage`, text payload helpers. New `sedp_unit` test
  passes; existing `parser_unit`/`spdp_smoke` unaffected.
- **Phase 2 (done):** `node` binary skeleton. Each instance binds the SPDP
  multicast socket (`239.255.0.1:7400`, `SO_REUSEADDR` + `SO_REUSEPORT` so
  multiple participants on one host can share the port) and a unicast data
  socket on a role-default port. Threads: SPDP tx (every 5 s, immediate
  first send), SPDP rx (parses peers, extracts
  `PID_DEFAULT_UNICAST_LOCATOR`, maintains a `GuidPrefix`-keyed peer
  table), unicast rx (logs only for now). `GuidPrefix` is derived from the
  data port so the two local participants get distinct prefixes.
  `_MULTICAST_LOOP` is intentionally enabled: in loopback test mode both
  participants share one host and peer-to-peer multicast is delivered
  through the loopback path; own announcements are filtered out by
  `GuidPrefix`. Verified: pub ↔ sub discover each other; re-announcements
  update rather than re-add; `parser_unit`, `sedp_unit`, `spdp_smoke`
  still green.
- **Phase 3 (done):** SEDP endpoint discovery over unicast. Added a
  reusable `parseParameterList` helper in `rtps.hpp` and `EndpointInfo`
  storage on each `Peer`. Each node mints a deterministic user-writer
  (`pub`, kind `0x02`) or user-reader (`sub`, kind `0x07`) `EntityId` from
  the topic name (FNV-1a hash → 3-byte entityKey) and announces it via
  SEDP DATA sent on its unicast socket to each discovered peer's locator.
  The SEDP payload carries `PID_ENDPOINT_GUID`,
  `PID_TOPIC_NAME`, `PID_TYPE_NAME` ("text"), and `PID_RELIABILITY` /
  `PID_DURABILITY` / `PID_OWNERSHIP` QoS. The receiver dispatches by the
  built-in SEDP writer id (`0x000002c2` publications → remote is a
  writer; `0x000003c2` subscriptions → remote is a reader), parses the
  parameter list, and upserts the endpoint under the owning peer. Bug
  found and fixed during this phase: the constructor was `std::move`-ing
  `role` into `role_` *before* using the moved-from parameter to compute
  `mySedpWriter_`, which made the pub announce through the subscriptions
  writer and peers misclassified it as a reader; fixed by reading the
  already-initialised members. Verified: pub learns the sub's reader for
  `/chat`; sub learns the pub's writer for `/chat`; `sedp_unit` extended
  to also assert the parsed parameter list; all tests green.
- **Phase 4 (done):** user DATA publish/subscribe over unicast. The pub
  main thread runs `publisherTask()` that reads stdin lines and sends each
  as a best-effort user DATA submessage (`buildTextPayload` → 4-byte
  CDR-LE encap header + raw UTF-8 bytes) addressed to the matched readers'
  unicast locators and reader EntityIds, using the deterministic
  topic-hashed user writer EntityId. The sub's unicast rx path looks up
  the writer's topic via `topicForWriter()` (matching the EntityId against
  the cached SEDP writer endpoints) and prints `[<topic>] <text>`;
  otherwise it logs the unknown writer. Bugs fixed during this phase:
  `run()` never set `g_running = false` before thread joins on EOF, causing
  the pub's helper threads to hang the process on stdin close (fixed);
  SEDP-before-SPDP race — when the sub started earlier than the pub, the
  sub's first SPDP was missed by the pub; the sub's SEDP then reached the
  pub before any SPDP peer was registered, so `upsertEndpoint` silently
  dropped it. Fixed by making `handleSedpData` create a stub peer (locator
  inferred from the UDP source sockaddr) when the SPDP hasn't arrived yet;
  a later SPDP upgrades it. Peer discovery needed to reactively push SEDP
  to new peers and `publisherTask` calls `announceSedpToAllPeers()` once
  before stdin. Added `tests/smoke_pubsub.cpp` (target `pubsub_smoke`);
  verified; all 4 tests pass stably.
- **Phase 5 (done):** best-effort HEARTBEAT for liveness. Added a
  writer-only `heartbeatTxTask()` that emits a HEARTBEAT submessage
  (`submessageId 0x07`) every 2 s to every matched reader, advertising the
  `[firstSN=1, lastSN=lastSentSN]` range and a monotonically increasing
  `count`; `lastSentSN_` is updated by `publisherTask` as user DATA is sent.
  The unicast rx path parses the HEARTBEAT and prints
  `[liveness] heartbeat for <topic> sn=[lo..hi] count=N from guid=...`,
  where the topic is resolved via the SEDP-cached writer→topic map. No
  `ACKNACK` is sent and no retransmit is performed. Verified: a
  long-running pub emits HBs at 2 s cadence with `count` incrementing; `sn`
  range reflects the last published sample. All 4 tests still pass.
- **Verbose mode (done):** `node` accepts `--verbose` (or `-v`). With it
  off (the default) only published (`[pub] N reader(s) <- "line"`) and
  received (`[/topic] line`) messages are printed; the `[node]`
  startup/ready/shutdown banner, `[peer]` discovery, `[sedp]` endpoint
  announcements, `[liveness]` heartbeats, `[sub] DATA from unknown
  writer`, "no matched reader" drops, and stray `[unicast]` submessage
  warnings are all suppressed. Implementation uses a `g_verbose` atomic
  flag plus a `vlog(...)` macro that no-ops when the flag is unset.
- **Auto-alloc unicast port (done):** the default unicast data port changed
  from role-fixed (`pub=7401`, `sub=7402`) to "OS-picked free port" — when
  `--port` isn't supplied, `main()` passes `0` to `Node`, the unicast
  socket binds to port 0, and `openSockets()` calls `getsockname()` to
  learn the assigned port, updating `dataPort_` and recomputing
  `myPrefix_` from it. SPDP/SEDP then advertise the real port via
  `PID_DEFAULT_UNICAST_LOCATOR`, so multiple subscribers (or publishers)
  for the same topic now coexist on one host without `EADDRINUSE`.
  Explicit `--port <p>` still pins a port (and will, by design, fail if
  that port is already bound). Verified: two `sub /chat` instances + one
  `pub /chat` → pub reports `2 reader(s) <-` and both subs print
  `[/chat] <text>`; all 4 tests still pass.
- **Pubsub role (done):** added a third role `pubsub` that owns both a
  user writer **and** a user reader on the same topic, so an instance can
  publish stdin lines and print received lines simultaneously. Refactored
  the single `mySedpWriter_`/`myEndpoint_` pair into a
  `std::vector<OwnedEndpoint>` so `pub`/`sub`/`pubsub` share one SEDP
  code path (`sendSedpTo` / `announceSedpToAllPeers` / `sedpTxTask` now
  iterate over endpoints; `pubsub` announces via both built-in SEDP
  writers). Added a self-filter in `handleSedpData` so a `pubsub` doesn't
  register its own writer/reader as remote peers (which would otherwise
  cause it to send DATA to its own reader). `main()` accepts `pubsub`;
  `run()` threads run `publisherTask` for `pub`/`pubsub` and the unicast
  rx path prints received DATA whenever `hasReader()` (sub or pubsub).
  Heartbeat tx now guards on `hasWriter()`. **Sender disambiguation:**
  when more than one publisher is known for a topic (remote writers via
  SEDP + ourselves if we own a writer), received messages are prefixed
  with a short sender id derived from the last two bytes of the writer's
  `GuidPrefix`: `[/chat @f9:4f] hi from B`. With a single publisher the
  prefix is omitted. A `guidPrefixToShort` helper and
  `countWritersForTopic` (counting remote writers + self) were added.
  Verified: two `pubsub /chat` instances exchange both directions and show
  the `@xx:yy` prefix; one `sub` + two `pub` shows the prefix once the
  second writer is learned; all 4 tests still pass.
- **Discovery race fix (done):** when a new sub joined a running `pubsub`,
  the first stdin line after the join was dropped with
  `[pub] no matched reader for /topic`. Root cause: on receiving the new
  peer's SPDP, the `pubsub` eagerly pushed its own SEDP to the sub, but
  the *sub* had no idea who we were yet (our next scheduled SPDP was
  up to 5 s away), so it couldn't react and send its reader SEDP back
  in time — any line typed during that window had no matched reader and
  was dropped. Two complementary fixes:
  (a) **Re-announce SPDP immediately on new-peer discovery** — the SPDP rx
  task calls the freshly-extracted `sendSpdpOnce()` (alongside the
  existing eager `sendSedpTo()`) so the new peer learns about us within
  ~RTT and sends its SEDP back within milliseconds.
  (b) **Per-line grace wait in `publisherTask`** — when a stdin line
  arrives and matched readers are empty *but peers exist* (a peer was
  discovered and its SEDP is in flight), wait up to 3 s polling every
  100 ms for a matched reader to appear before dropping. Without any
  peers (`peersExist()` false) the drop stays immediate so a pub with no
  subscribers doesn't stall one budget per line.
  Verified: a Python repro that starts a `pubsub`, lets it settle past
  its first SPDP cycle, starts a `sub`, and feeds a line 300 ms later —
  previously both lines were dropped; now both go through. Reproduced the
  original bug, confirmed the fix across three runs; all 4 tests still
  pass.

- **Library + Python bindings (done):** the participant definition was
  extracted from `src/node.cpp` into a header-only library,
  `include/rtps/node.hpp`, under `namespace rtps`. The C-sideCTOR `rtps::Node`
  (one role, one topic) is unchanged in semantics. The CLI driver at
  `src/node.cpp` is now a thin `int main()` that parses argv, constructs a
  `rtps::Node`, and calls `run()`. The wire protocol is byte-for-byte
  unchanged; all C++ tests still pass.

  Public API for embedders:
  - `Node::start()` spawns the SPDP/SEDP/unicast/heartbeat worker threads
    and returns immediately (previously `run()` did all of start+stdin
    loop+stop in one blocking call)
  - `Node::stop()` flips an instance-level `running_` flag, joins threads,
    closes sockets. Idempotent.
  - `Node::publish(line)` does the post-getline work that was once inside
    `publisherTask`: build payload, fetch matched readers (with the
    per-line grace-wait when peers are known but no reader matched yet),
    send DATA, then emit the `[pub] N reader(s) <- "..."` confirmation.
  - `Node::set_on_message(std::function<void(const std::string&)>)`
    overrides the default `std::cout` output for received chat lines. The
    formatted string is the same as the CLI prints: `[/topic] text` or,
    with multiple known publishers on the topic, `[/topic @hh:ll] text`.
  - `Node::set_on_event(...)` overrides (or augments, see below) the
    verbose discovery/SEDP/liveness chatter.
  - `verbose` (ctor param) governs only the *fallback* stdout path for
    `on_message` and `on_event` when no callback is registered. If a
    callback IS registered, it fires regardless of `verbose` — so a
    Python UI can observe discovery chatter without forcing C++ stdout
    spam. The CLI keeps its old behavior bit-for-bit (no callback set
    → `std::cout` default → `--verbose` controls noise).
  - `should_run_()` private helper combines an instance `running_` with
    the process-wide `g_running`; SIGINT still flips the latter via the
    free `handleSigint` so the CLI's SIGINT path works as before. Each
    `Node::stop()` shuts down just that instance.

  A small `extern "C"` wrapper `src/rtps_capi.cpp` exposes seven functions
  (`rtps_node_create / start / publish / set_on_message / set_on_event /
  stop / destroy`) over `void*` handles. The wrapper takes plain C types,
  never lets C++ exceptions cross the ABI (`try/catch` -> `errno`-style
  integer return), and bridges each `rtps_cb(const char*, void*)` into a
  `std::function<void(const std::string&)>` by capturing the C function
  pointer and user-data in the closure. The closure has no dependency on
  the `Node`'s lifetime beyond the call sequence: capturing by value means
  `rtps_node_set_on_message` then `rtps_node_destroy` is well-defined
  (destroy stops threads before the closure is dropped).

  Build: CMake now also produces a `MODULE` library `rtps_python.so`
  (forced `.so` suffix so `ctypes.CDLL` is uniform across macOS and Linux).
  No static library is needed — `rtps::Node` is header-only and the
  module directly `#include`s `rtps/node.hpp`.

  Python loader `python/rtps.py` declares the function signatures with
  `ctypes.CFUNCTYPE`, keeps strong references to the callback closures
  (the classic ctypes GC footgun: without `self._cb_refs`, Python would
  free them and the C side would dereference a dead function pointer),
  and exposes a `Node` Python class that owns the opaque handle and
  calls `stop()`/`destroy()` from `__exit__`/`__del__`.

  Tests: `tests/python/test_pubsub.py` reproduces the C++
  `smoke_pubsub` shape but in one Python process — a `sub` node and a
  `pubsub` node are started, `publish("hello")` is called, the sub's
  `on_message` callback must fire with `[/chat] hello` (5 s budget).
  A second test asserts that `on_event` captures at least one `[peer]`
  and at least one `[sedp]` line within 3 s of both nodes being up.

  Verified: pytest passes both Python tests; ctest still passes all
  four C++ tests, twice in a row across restart cycles. The late-join
  repro (new `sub` started 0.3 s before the first `publish`) still
  passes, confirming the prior phase's fix survived the lib-ification.
  The CLI output is byte-identical to the pre-refactor version
  (`[pub]`/`[/topic]` formatting preserved).

### What did NOT change

- Wire protocol: every struct in `include/rtps/rtps.hpp`, every
  serialization helper, every magic constant (SPDP_PORT, SPDP_GROUP,
  EntityId codes, PID values, encapsulation header) is untouched.
- Socket setup, multicast join, self-filtering by GuidPrefix, SEDP
  reactive push on new-peer discovery, heartbeat cadence, FNV-1a topic
  hashing, GuidPrefix derivation from the unicast data port — all
  untouched.
- The CLI's `--if` / `--port` / `--verbose` flags and behavior are
  unchanged.
- The pre-existing `main` (broadcast) and `main2` (receiver) executables
  are untouched (and not wired into the new library in any way).
- Cross-platform posture: still POSIX-only, no Winsock abstraction.