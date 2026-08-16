"""rtps_native — pure-Python implementation of the RTPS demo client.

Wire-compatible with the C++ library (`include/rtps/rtps.hpp` +
`include/rtps/node.hpp`); a Python `Node` and a C++ `node` binary can chat
on the same multicast group. Implements the same SPDP/SEDP/HEARTBEAT/lease
protocol with the same byte layouts, cadences, and EntityId minting, so
both references agree on the wire.

Public API mirrors `python/rtps.py` (the ctypes binding) — `Node(iface, port,
role, topic, verbose)`, `.start()`, `.stop()`, `.publish(msg)`,
`.set_on_message(cb)`, `.set_on_event(cb)`, `__enter__`/`__exit__`. Default
silent (no stdout); register callbacks to opt in. Drop-in:

    from rtps_native import Node    # use this instead of `from rtps import Node`

Why a separate lib and not an extension of `python/rtps.py`? `rtps.py` is a
thin ctypes wrapper around `librtps_python.so`; `rtps_native.py` is the same
public API but with the whole protocol reimplemented in Python's stdlib
(socket + struct + threading). No C++ build artifact needed to run it.

Threading model follows the C++ design: 6 worker threads (SPDP tx, SPDP rx,
SEDP tx, unicast rx, heartbeat tx, lease sweeper) each looping on a
threading.Event gate, with short recv timeouts on the sockets so they poll
the gate between every packet. Peer table guarded by a Lock.

POSIX multicast only — `socket.IP_ADD_MEMBERSHIP` and `SO_REUSEPORT` are
the UNIX/Linux/macOS APIs; Windows would need separate work (same as the
C++ side).
"""

from __future__ import annotations

import socket
import struct
import sys
import threading
import time
from typing import Callable, Optional

# SPDX: this module is self-contained — no third-party deps.


# === Wire constants (mirror rtps.hpp / node.hpp) ============================

SPDP_PORT = 7400
SPDP_GROUP = "239.255.0.1"
SPDP_LEASE_SECONDS = 15            # advertised via PID_PARTICIPANT_LEASE_DURATION

# Submessage IDs
SUBMSG_ID_DATA = 0x15
SUBMSG_ID_HEARTBEAT = 0x07

# Parameter IDs (DDSI-RTPS v2.3 §9.6.1)
PID_PAD = 0x0000
PID_SENTINEL = 0x0001
PID_PARTICIPANT_LEASE_DURATION = 0x0002
PID_TOPIC_NAME = 0x0005
PID_TYPE_NAME = 0x0007
PID_PROTOCOL_VERSION = 0x0015
PID_VENDORID = 0x0016
PID_RELIABILITY = 0x001A
PID_DURABILITY = 0x001D
PID_OWNERSHIP = 0x001F
PID_DEFAULT_UNICAST_LOCATOR = 0x002F
PID_PARTICIPANT_GUID = 0x0050
PID_ENDPOINT_GUID = 0x005A

# Encapsulation headers
PL_CDR_LE = b"\x00\x03\x00\x00"
CDR_LE = b"\x00\x01\x00\x00"

# Standard built-in EntityIds (entityKey[3] + entityKind[1] = 4 bytes)
SPDP_PARTICIPANT_WRITER = bytes([0, 0, 0x01, 0xc2])     # 0x000100c2
PARTICIPANT_ENTITY = bytes([0, 0, 0x00, 0x01])           # 0x00000001
UNKNOWN_READER = bytes([0, 0, 0x00, 0x00])               # 0x00000000
SEDP_PUBLICATIONS_WRITER = bytes([0, 0, 0x02, 0xc2])     # 0x000002c2
SEDP_SUBSCRIPTIONS_WRITER = bytes([0, 0, 0x03, 0xc2])    # 0x000003c2

ENTITYKIND_USER_WRITER = 0x02   # RTPS §8.1: writer-with-key
ENTITYKIND_USER_READER = 0x07   # reader-with-key

# DATA flags: bit0 = LE, bit2 = serialized payload present
DATA_FLAGS = 0x05
# HEARTBEAT flags: bit0 = LE only
HEARTBEAT_FLAGS = 0x01

# Sizes
RTPS_HEADER_LEN = 20     # magic(4) + version(2) + vendor(2) + guidPrefix(12)
SUBMSG_HEADER_LEN = 4    # id(1) + flags(1) + length(2)
DATA_SUBMSG_HEADER_LEN = 20   # extraFlags(2) + octetsToInline(2) + reader(4) + writer(4) + SN(8)
HB_SUBMSG_BODY_LEN = 28      # reader(4) + writer(4) + firstSN(8) + lastSN(8) + count(4)
HOST_TYPE_NAME = "text"


# === Wire helpers (mirror rtps.hpp builders/parsers) =========================

def _make_guid_prefix(port: int) -> bytes:
    """12-byte GuidPrefix; bytes 10-11 carry the unicast port (mirrors
    `makeGuidPrefix` in node.hpp). Lets peers distinguish participants on a
    single host."""
    return bytes([0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
                  0x00, 0x00,
                  (port >> 8) & 0xFF, port & 0xFF])


def _guid_to_str(p: bytes) -> str:
    return ":".join(f"{b:02x}" for b in p)


def _guid_to_short(p: bytes) -> str:
    """Last two GuidPrefix bytes (= our derived port)."""
    return f"{p[10]:02x}:{p[11]:02x}"


def _fnv1a_32(s: str) -> int:
    """Deterministic 32-bit FNV-1a hash → 3-byte entity key (mirrors
    `userEntityForTopic` in node.hpp). Same topic → same key on both sides."""
    h = 2166136261
    for c in s.encode("utf-8"):
        h ^= c
        h = (h * 16777619) & 0xFFFFFFFF
    return h


def _user_entity_for_topic(topic: str, writer: bool) -> bytes:
    h = _fnv1a_32(topic)
    key = bytes([(h >> 16) & 0xFF, (h >> 8) & 0xFF, h & 0xFF])
    kind = ENTITYKIND_USER_WRITER if writer else ENTITYKIND_USER_READER
    return key + bytes([kind])


def _append_param(buf: bytearray, pid: int, data: bytes) -> None:
    """Append a ParameterList parameter with 4-byte CDR alignment padding."""
    padded_len = (len(data) + 3) & ~3
    buf += struct.pack("<HH", pid, padded_len)
    buf += data
    buf += b"\x00" * (padded_len - len(data))


def _append_string_param(buf: bytearray, pid: int, s: str) -> None:
    """CDR string parameter: uint32 length (incl. NUL) + chars + NUL + pad."""
    encoded = s.encode("utf-8")
    str_len = len(encoded) + 1                        # chars + NUL
    padded = (str_len + 3) & ~3                      # 4-align the value portion
    param_len = 4 + padded                            # uint32 prefix + padded chars
    buf += struct.pack("<HH", pid, param_len)
    buf += struct.pack("<I", str_len)
    buf += encoded + b"\x00"
    buf += b"\x00" * (padded - str_len)


def _parse_parameter_list(payload: bytes):
    """Walk a PL_CDR_LE parameter list. `payload` includes the 4-byte
    encap header. Returns list of (pid, value_bytes) or None on parse error."""
    if len(payload) < 4:
        return None
    params = []
    offset = 4
    while offset + 4 <= len(payload):
        pid, plen = struct.unpack("<HH", payload[offset:offset + 4])
        if pid == PID_SENTINEL:
            break
        if offset + 4 + plen > len(payload):
            break
        params.append((pid, payload[offset + 4:offset + 4 + plen]))
        offset += 4 + plen
    return params


def _extract_string_param(value: bytes) -> Optional[str]:
    """Parse a CDR string (uint32 length + chars + NUL). Drop the NUL."""
    if len(value) < 4:
        return None
    str_len = struct.unpack("<I", value[0:4])[0]
    if str_len == 0:
        return ""
    if len(value) < 4 + str_len:
        return None
    return value[4:4 + str_len - 1].decode("utf-8", errors="replace")


def _parse_spdp_packet(buf: bytes):
    """Parse an RTPS DATA packet; return {is_spdp, writer_guid_prefix, ...,
    parameters} or None on parse failure (mirrors parseSpdpPacket in rtps.hpp)."""
    if len(buf) < RTPS_HEADER_LEN + SUBMSG_HEADER_LEN:
        return None
    if buf[0:4] != b"RTPS":
        return None
    guid_prefix = buf[8:20]                            # bytes 8-19 of RTPS header
    submsg_id = buf[20]
    submsg_len = struct.unpack("<H", buf[22:24])[0]
    if submsg_id != SUBMSG_ID_DATA:
        return None
    if len(buf) < RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + DATA_SUBMSG_HEADER_LEN:
        return None
    writer_id = buf[32:36]
    out = {
        "is_spdp": False,
        "writer_guid_prefix": guid_prefix,
        "writer_entity_id": writer_id,
        "parameters": [],
    }
    # SPDP if writer == SPDP_PARTICIPANT_WRITER
    if writer_id[2] == 0x01 and writer_id[3] == 0xc2:
        out["is_spdp"] = True
        payload_start = RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + DATA_SUBMSG_HEADER_LEN
        if submsg_len > 0:
            payload_end = RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + submsg_len
        else:
            payload_end = len(buf)
        params = _parse_parameter_list(buf[payload_start:payload_end])
        out["parameters"] = params or []
    return out


def _parse_data_submessage(buf: bytes):
    """Generic DATA parse (used for SEDP and user DATA). Returns dict or None."""
    if len(buf) < RTPS_HEADER_LEN + SUBMSG_HEADER_LEN:
        return None
    if buf[0:4] != b"RTPS":
        return None
    submsg_id = buf[20]
    if submsg_id != SUBMSG_ID_DATA:
        return None
    if len(buf) < RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + DATA_SUBMSG_HEADER_LEN:
        return None
    guid_prefix = buf[8:20]
    reader_id = buf[28:32]
    writer_id = buf[32:36]
    sn_low = struct.unpack("<I", buf[40:44])[0]
    submsg_len = struct.unpack("<H", buf[22:24])[0]
    payload_start = RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + DATA_SUBMSG_HEADER_LEN
    if submsg_len > 0:
        payload_end = RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + submsg_len
    else:
        payload_end = len(buf)
    return {
        "writer_guid_prefix": guid_prefix,
        "writer_entity_id": writer_id,
        "reader_entity_id": reader_id,
        "sequence_number_low": sn_low,
        "payload": buf[payload_start:payload_end],
    }


def _parse_heartbeat_submessage(buf: bytes):
    """Parse a HEARTBEAT submessage. Returns dict or None."""
    need = RTPS_HEADER_LEN + SUBMSG_HEADER_LEN + HB_SUBMSG_BODY_LEN
    if len(buf) < need:
        return None
    if buf[0:4] != b"RTPS":
        return None
    if buf[20] != SUBMSG_ID_HEARTBEAT:
        return None
    reader_id = buf[24:28]
    writer_id = buf[28:32]
    first_sn_low = struct.unpack("<I", buf[36:40])[0]
    last_sn_low = struct.unpack("<I", buf[44:48])[0]
    count = struct.unpack("<I", buf[48:52])[0]
    return {
        "writer_entity_id": writer_id,
        "reader_entity_id": reader_id,
        "first_sn_low": first_sn_low,
        "last_sn_low": last_sn_low,
        "count": count,
    }


def _build_data_packet(guid_prefix: bytes, writer_id: bytes, reader_id: bytes,
                       seq_low: int, payload: bytes) -> bytes:
    """Full RTPS DATA packet (header + submsg header + data submsg + payload)."""
    submsg_len = DATA_SUBMSG_HEADER_LEN + len(payload)
    header = b"RTPS" + bytes([2, 4, 0x7F, 0x01]) + guid_prefix   # 20 bytes
    submsg = struct.pack("<BBH", SUBMSG_ID_DATA, DATA_FLAGS, submsg_len)
    data_hdr = struct.pack("<HH4s4siI",
                           0, 16, reader_id, writer_id, 0, seq_low)
    return header + submsg + data_hdr + payload


def _build_heartbeat_packet(guid_prefix: bytes, writer_id: bytes, reader_id: bytes,
                            first_sn_low: int, last_sn_low: int, count: int) -> bytes:
    """Full RTPS HEARTBEAT packet."""
    submsg_len = HB_SUBMSG_BODY_LEN
    header = b"RTPS" + bytes([2, 4, 0x7F, 0x01]) + guid_prefix   # 20 bytes
    submsg = struct.pack("<BBH", SUBMSG_ID_HEARTBEAT, HEARTBEAT_FLAGS, submsg_len)
    hb_body = struct.pack("<4s4siIiII",
                          reader_id, writer_id,
                          0, first_sn_low,        # firstSN: high=0, low
                          0, last_sn_low,         # lastSN:  high=0, low
                          count)
    return header + submsg + hb_body


def _build_text_payload(text: str) -> bytes:
    return CDR_LE + text.encode("utf-8")


def _extract_text_from_payload(payload: bytes) -> Optional[str]:
    if len(payload) < 4:
        return None
    return payload[4:].decode("utf-8", errors="replace")


# === Node class (mirrors rtps::Node) =========================================

class Node:
    """A single RTPS participant (pub / sub / pubsub) on one topic.

    Mirrors `rtps::Node` (include/rtps/node.hpp): runs the six worker
    threads (SPDP tx/rx, SEDP tx, unicast rx, heartbeat tx, lease sweeper)
    on `start()`, joins them on `stop()`. Default-silent — register
    callbacks to receive messages/events.
    """

    def __init__(self, iface: str = "127.0.0.1", port: int = 0,
                 role: str = "sub", topic: str = "/chat",
                 verbose: bool = False) -> None:
        self._iface = iface
        self._data_port = port
        self._role = role
        self._topic = topic
        self._verbose = verbose
        self._guid_prefix = _make_guid_prefix(port)
        self._mcast_sock: Optional[socket.socket] = None
        self._uni_sock: Optional[socket.socket] = None
        self._peers: dict[bytes, dict] = {}      # guid_prefix -> peer dict
        self._peers_lock = threading.Lock()
        self._spdp_seq = 1
        self._sedp_seq = 1
        self._user_data_seq = 1
        self._last_sent_sn = 0
        self._hb_count = 0
        self._my_endpoints: list[tuple] = []     # (sedp_writer_id, user_endpoint_id, is_writer)
        self._running = threading.Event()
        self._threads: list[threading.Thread] = []
        self._on_message: Optional[Callable[[str], None]] = None
        self._on_event: Optional[Callable[[str], None]] = None

        if role in ("pub", "pubsub"):
            self._my_endpoints.append(
                (SEDP_PUBLICATIONS_WRITER,
                 _user_entity_for_topic(topic, writer=True),
                 True))
        if role in ("sub", "pubsub"):
            self._my_endpoints.append(
                (SEDP_SUBSCRIPTIONS_WRITER,
                 _user_entity_for_topic(topic, writer=False),
                 False))

    # --- public API (matches python/rtps.py) -------------------------------

    def set_on_message(self, cb: Optional[Callable[[str], None]]) -> None:
        self._on_message = cb

    def set_on_event(self, cb: Optional[Callable[[str], None]]) -> None:
        self._on_event = cb

    def start(self) -> bool:
        if not self._open_sockets():
            return False
        self._running.set()
        self._threads = [
            threading.Thread(target=self._spdp_tx_task,     daemon=True),
            threading.Thread(target=self._spdp_rx_task,     daemon=True),
            threading.Thread(target=self._sedp_tx_task,     daemon=True),
            threading.Thread(target=self._unicast_rx_task,  daemon=True),
            threading.Thread(target=self._heartbeat_tx_task, daemon=True),
            threading.Thread(target=self._lease_sweeper_task, daemon=True),
        ]
        for t in self._threads:
            t.start()
        self._emit_event(
            f"[node] role={self._role} topic={self._topic} "
            f"if={self._iface} unicast={self._data_port} "
            f"guid={_guid_to_str(self._guid_prefix)}")
        ready_msg = (
            "[node] ready. "
            + ("Type lines to publish to " if self._has_writer() else "Listening on ")
            + self._topic
            + (" (Ctrl+D to stop)" if self._has_writer() else "")
        )
        if self._verbose:
            self._emit_event(ready_msg)
        return True

    def stop(self) -> None:
        self._running.clear()
        for t in self._threads:
            t.join(timeout=3)
        self._close_sockets()

    def publish(self, msg: str) -> bool:
        """Send one chat line to matched remote readers. Falls through the
        same per-line grace-wait as the C++ `publish()`."""
        payload = _build_text_payload(msg)
        sn = self._user_data_seq
        self._user_data_seq += 1
        self._last_sent_sn = sn
        targets = self._matched_readers()
        if not targets and self._peers_exist():
            # Grace-wait: peers known but their SEDP reader endpoint is in
            # flight; poll up to 3 s. If no peers at all, drop immediately.
            for _ in range(30):
                if not self._running.is_set():
                    break
                time.sleep(0.1)
                targets = self._matched_readers()
                if targets:
                    break
        if not targets:
            if self._verbose or self._on_event:
                self._emit_event(
                    f"[pub] no matched reader for {self._topic}; message dropped")
            return False
        my_writer = self._user_writer_entity()
        for (host, port), reader_id in targets:
            pkt = _build_data_packet(self._guid_prefix, my_writer, reader_id,
                                     sn, payload)
            try:
                self._uni_sock.sendto(pkt, (host, port))
            except OSError as e:
                sys.stderr.write(f"[pub] sendto failed: {e}\n")
        self._emit_event(f'[pub] {len(targets)} reader(s) <- "{msg}"',
                         always=True)
        return True

    def __enter__(self) -> "Node":
        return self

    def __exit__(self, *_args) -> None:
        self._destroy()

    def _destroy(self) -> None:
        self.stop()

    def __del__(self) -> None:
        try:
            self._destroy()
        except Exception:
            pass

    # --- internal event/message dispatch ------------------------------------

    def _emit_event(self, line: str, always: bool = False) -> None:
        """Route a verbose/discovery line. If on_event is set, it gets the
        line; otherwise print to stdout only when verbose (or `always` for
        the publisher's own send confirmation — mirrors C++ behavior)."""
        if self._on_event is not None:
            self._on_event(line)
        elif always or self._verbose:
            print(line)

    def _emit_message(self, line: str) -> None:
        if self._on_message is not None:
            self._on_message(line)
        else:
            print(line)

    # --- socket setup -------------------------------------------------------

    def _open_sockets(self) -> bool:
        # Multicast socket: bind 7400, join group, set outbound iface.
        self._mcast_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM,
                                         socket.IPPROTO_UDP)
        self._mcast_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            self._mcast_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        try:
            self._mcast_sock.bind(("", SPDP_PORT))
        except OSError as e:
            sys.stderr.write(f"[node] multicast bind :{SPDP_PORT} failed: {e}\n")
            return False
        mreq = struct.pack("4s4s", socket.inet_aton(SPDP_GROUP),
                           socket.inet_aton(self._iface))
        try:
            self._mcast_sock.setsockopt(socket.IPPROTO_IP,
                                        socket.IP_ADD_MEMBERSHIP, mreq)
        except OSError as e:
            sys.stderr.write(f"[node] IP_ADD_MEMBERSHIP failed: {e}\n")
            return False
        self._mcast_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF,
                                    socket.inet_aton(self._iface))
        self._mcast_sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)
        self._mcast_sock.settimeout(1.0)

        # Unicast data socket: port 0 = OS picks a free port (lets multiple
        # nodes coexist; we then advertise the bound port to peers via SPDP).
        self._uni_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM,
                                       socket.IPPROTO_UDP)
        self._uni_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            self._uni_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        try:
            self._uni_sock.bind(("", self._data_port))
        except OSError as e:
            sys.stderr.write(f"[node] unicast bind :{self._data_port} failed: {e}\n")
            return False
        if self._data_port == 0:
            self._data_port = self._uni_sock.getsockname()[1]
            self._guid_prefix = _make_guid_prefix(self._data_port)
        self._uni_sock.settimeout(1.0)
        return True

    def _close_sockets(self) -> None:
        for s in (self._mcast_sock, self._uni_sock):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass
        self._mcast_sock = None
        self._uni_sock = None

    # --- payload builders ---------------------------------------------------

    def _build_spdp_payload(self) -> bytes:
        buf = bytearray(PL_CDR_LE)
        _append_param(buf, PID_PROTOCOL_VERSION, bytes([2, 4]))
        _append_param(buf, PID_VENDORID, bytes([0x7F, 0x01]))
        _append_param(buf, PID_PARTICIPANT_GUID,
                      self._guid_prefix + PARTICIPANT_ENTITY)
        _append_param(buf, PID_PARTICIPANT_LEASE_DURATION,
                      struct.pack("<iI", SPDP_LEASE_SECONDS, 0))
        locator = (struct.pack("<iI", 1, self._data_port)
                   + bytes(12) + socket.inet_aton(self._iface))
        _append_param(buf, PID_DEFAULT_UNICAST_LOCATOR, locator)
        buf += struct.pack("<HH", PID_SENTINEL, 0)
        return bytes(buf)

    def _build_sedp_payload(self, ep_id: bytes) -> bytes:
        buf = bytearray(PL_CDR_LE)
        _append_param(buf, PID_ENDPOINT_GUID, self._guid_prefix + ep_id)
        _append_string_param(buf, PID_TOPIC_NAME, self._topic)
        _append_string_param(buf, PID_TYPE_NAME, HOST_TYPE_NAME)
        _append_param(buf, PID_RELIABILITY, struct.pack("<I", 1))   # BEST_EFFORT
        _append_param(buf, PID_DURABILITY, struct.pack("<I", 0))    # VOLATILE
        _append_param(buf, PID_OWNERSHIP, struct.pack("<I", 0))     # SHARED
        buf += struct.pack("<HH", PID_SENTINEL, 0)
        return bytes(buf)

    # --- tx helpers ---------------------------------------------------------

    def _send_spdp_once(self) -> None:
        payload = self._build_spdp_payload()
        pkt = _build_data_packet(self._guid_prefix, SPDP_PARTICIPANT_WRITER,
                                 UNKNOWN_READER, self._spdp_seq, payload)
        self._spdp_seq += 1
        try:
            self._mcast_sock.sendto(pkt, (SPDP_GROUP, SPDP_PORT))
        except OSError:
            pass

    def _send_sedp_to(self, host: str, port: int) -> None:
        for sedp_writer, user_ep, _is_writer in self._my_endpoints:
            payload = self._build_sedp_payload(user_ep)
            pkt = _build_data_packet(self._guid_prefix, sedp_writer,
                                     UNKNOWN_READER, self._sedp_seq, payload)
            self._sedp_seq += 1
            try:
                self._uni_sock.sendto(pkt, (host, port))
            except OSError:
                pass

    def _announce_sedp_to_all_peers(self) -> None:
        dsts = []
        with self._peers_lock:
            for peer in self._peers.values():
                if peer["port"] != 0:
                    dsts.append((peer["host"], peer["port"]))
        if not dsts:
            return
        for sedp_writer, user_ep, _is_writer in self._my_endpoints:
            payload = self._build_sedp_payload(user_ep)
            pkt = _build_data_packet(self._guid_prefix, sedp_writer,
                                     UNKNOWN_READER, self._sedp_seq, payload)
            self._sedp_seq += 1
            for host, port in dsts:
                try:
                    self._uni_sock.sendto(pkt, (host, port))
                except OSError:
                    pass

    # --- peer table helpers -------------------------------------------------

    def _has_writer(self) -> bool:
        return any(is_w for _, _, is_w in self._my_endpoints)

    def _has_reader(self) -> bool:
        return any(not is_w for _, _, is_w in self._my_endpoints)

    def _user_writer_entity(self) -> bytes:
        for _, ep, is_w in self._my_endpoints:
            if is_w:
                return ep
        return b"\x00\x00\x00\x00"

    def _matched_readers(self):
        """Return [(host, port), reader_id] for remote readers on our topic."""
        out = []
        with self._peers_lock:
            for peer in self._peers.values():
                if peer["port"] == 0:
                    continue
                for ep in peer["endpoints"]:
                    if not ep["is_writer"] and ep["topic"] == self._topic:
                        out.append(((peer["host"], peer["port"]), ep["endpoint"]))
        return out

    def _peers_exist(self) -> bool:
        with self._peers_lock:
            return bool(self._peers)

    def _count_writers_for_topic(self, topic: str) -> int:
        n = 0
        with self._peers_lock:
            for peer in self._peers.values():
                for ep in peer["endpoints"]:
                    if ep["is_writer"] and ep["topic"] == topic:
                        n += 1
        if self._has_writer():
            n += 1                                    # count our own writer too
        return n

    def _topic_for_writer(self, guid_prefix: bytes, writer_entity: bytes):
        with self._peers_lock:
            peer = self._peers.get(guid_prefix)
            if not peer:
                return ""
            for ep in peer["endpoints"]:
                if ep["is_writer"] and ep["endpoint"] == writer_entity:
                    return ep["topic"]
        return ""

    def _upsert_endpoint(self, guid_prefix: bytes, host: str, port: int,
                         info: dict) -> None:
        with self._peers_lock:
            peer = self._peers.get(guid_prefix)
            if peer is None:
                # SPDP hasn't arrived yet; register a stub so the endpoint
                # isn't lost; SPDP refresh will fill in the locator later.
                self._peers[guid_prefix] = {
                    "prefix": guid_prefix,
                    "host": host,
                    "port": port,
                    "last_seen": time.monotonic(),
                    "lease_seconds": SPDP_LEASE_SECONDS,
                    "endpoints": [info],
                }
                return
            peer["last_seen"] = time.monotonic()
            if peer["port"] == 0:
                peer["host"] = host
                peer["port"] = port
            for e in peer["endpoints"]:
                if e["endpoint"] == info["endpoint"]:
                    e.update(info)                # replace on re-announce
                    return
            peer["endpoints"].append(info)

    # --- worker threads -----------------------------------------------------

    def _spdp_tx_task(self) -> None:
        self._send_spdp_once()
        while self._running.is_set():
            time.sleep(5)
            if not self._running.is_set():
                break
            self._send_spdp_once()

    def _spdp_rx_task(self) -> None:
        while self._running.is_set():
            try:
                data, _ = self._mcast_sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                break
            parsed = _parse_spdp_packet(data)
            if not parsed or not parsed["is_spdp"]:
                continue
            guid = parsed["writer_guid_prefix"]
            if guid == self._guid_prefix:                  # drop our own
                continue
            now = time.monotonic()
            peer_base = {
                "prefix": guid,
                "host": None,
                "port": 0,
                "last_seen": now,
                "lease_seconds": SPDP_LEASE_SECONDS,
                "endpoints": [],
            }
            for pid, value in parsed["parameters"]:
                if pid == PID_DEFAULT_UNICAST_LOCATOR and len(value) >= 24:
                    peer_base["host"] = socket.inet_ntoa(value[20:24])
                    peer_base["port"] = struct.unpack("<I", value[4:8])[0]
                elif pid == PID_PARTICIPANT_LEASE_DURATION and len(value) >= 8:
                    sec, _ = struct.unpack("<iI", value[0:8])
                    if sec > 0:
                        peer_base["lease_seconds"] = sec
            is_new = False
            peer_loc = (None, 0)
            with self._peers_lock:
                if guid not in self._peers:
                    is_new = True
                    self._peers[guid] = peer_base
                    peer_loc = (peer_base["host"], peer_base["port"])
                else:
                    p = self._peers[guid]
                    p["last_seen"] = now
                    p["host"] = peer_base["host"]
                    p["port"] = peer_base["port"]
                    if peer_base["lease_seconds"] != SPDP_LEASE_SECONDS:
                        p["lease_seconds"] = peer_base["lease_seconds"]
            host_str = peer_base["host"] or "?"
            self._emit_event(
                f"[peer] guid={_guid_to_str(guid)} unicast={host_str}:"
                f"{peer_base['port']}" + (" (NEW)" if is_new else ""))
            if is_new and peer_loc[1] != 0:
                self._send_spdp_once()        # aggressive re-discovery of us
                self._send_sedp_to(peer_loc[0], peer_loc[1])

    def _sedp_tx_task(self) -> None:
        while self._running.is_set():
            time.sleep(5)
            if not self._running.is_set():
                break
            self._announce_sedp_to_all_peers()

    def _heartbeat_tx_task(self) -> None:
        if not self._has_writer():
            return
        while self._running.is_set():
            time.sleep(2)
            if not self._running.is_set():
                break
            targets = self._matched_readers()
            if not targets:
                continue
            self._hb_count += 1
            my_writer = self._user_writer_entity()
            for (host, port), reader_id in targets:
                pkt = _build_heartbeat_packet(self._guid_prefix, my_writer,
                                              reader_id, 1, self._last_sent_sn,
                                              self._hb_count)
                try:
                    self._uni_sock.sendto(pkt, (host, port))
                except OSError:
                    pass

    def _lease_sweeper_task(self) -> None:
        while self._running.is_set():
            time.sleep(5)
            if not self._running.is_set():
                break
            now = time.monotonic()
            expired = []
            with self._peers_lock:
                for guid, peer in list(self._peers.items()):
                    if (now - peer["last_seen"]) > peer["lease_seconds"]:
                        del self._peers[guid]
                        expired.append(guid)
            for guid in expired:
                self._emit_event(f"- peer left {_guid_to_str(guid)}")

    def _unicast_rx_task(self) -> None:
        while self._running.is_set():
            try:
                data, addr = self._uni_sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                break
            if len(data) < RTPS_HEADER_LEN + SUBMSG_HEADER_LEN:
                continue
            if data[0:4] != b"RTPS":
                continue
            submsg_id = data[20]
            if submsg_id == SUBMSG_ID_DATA:
                writer_id = data[32:36]
                if writer_id == SEDP_PUBLICATIONS_WRITER:
                    self._handle_sedp_data(data, addr, remote_is_writer=True)
                elif writer_id == SEDP_SUBSCRIPTIONS_WRITER:
                    self._handle_sedp_data(data, addr, remote_is_writer=False)
                else:
                    self._handle_user_data(data, addr)
            elif submsg_id == SUBMSG_ID_HEARTBEAT:
                self._handle_heartbeat(data)
            else:
                self._emit_event(
                    f"[unicast] {len(data)} bytes (submsg id "
                    f"0x{submsg_id:02x}: ignored)")

    # --- submessage handlers ------------------------------------------------

    def _handle_sedp_data(self, buf: bytes, addr, remote_is_writer: bool) -> None:
        parsed = _parse_data_submessage(buf)
        if not parsed:
            return
        params = _parse_parameter_list(parsed["payload"])
        if not params:
            return
        owner_prefix = parsed["writer_guid_prefix"]
        if owner_prefix == self._guid_prefix:               # drop our own
            return
        info = {"endpoint": b"\x00\x00\x00\x00", "is_writer": remote_is_writer,
                "topic": "", "type_name": ""}
        have_endpoint = False
        have_topic = False
        for pid, value in params:
            if pid == PID_ENDPOINT_GUID and len(value) >= 16:
                info["endpoint"] = value[12:16]
                have_endpoint = True
            elif pid == PID_TOPIC_NAME:
                t = _extract_string_param(value)
                if t is not None:
                    info["topic"] = t
                    have_topic = True
            elif pid == PID_TYPE_NAME:
                t = _extract_string_param(value)
                if t is not None:
                    info["type_name"] = t
        if not have_endpoint or not have_topic:
            self._emit_event("[sedp] incomplete endpoint announcement ignored")
            return
        self._upsert_endpoint(owner_prefix, addr[0], addr[1], info)
        if self._verbose or self._on_event:
            kind = "writer" if info["is_writer"] else "reader"
            self._emit_event(
                f"[sedp] {kind} endpoint {info['topic']} type='"
                f"{info['type_name']}' from peer guid="
                f"{_guid_to_str(owner_prefix)}")

    def _handle_user_data(self, buf: bytes, addr) -> None:
        parsed = _parse_data_submessage(buf)
        if not parsed:
            return
        w_entity = parsed["writer_entity_id"]
        topic = self._topic_for_writer(parsed["writer_guid_prefix"], w_entity)
        text = _extract_text_from_payload(parsed["payload"])
        if self._has_reader():
            if not topic:
                self._emit_event("[sub] DATA received from unknown writer")
            elif text is not None:
                if self._count_writers_for_topic(topic) > 1:
                    line = f"[{topic} @{_guid_to_short(parsed['writer_guid_prefix'])}] {text}"
                else:
                    line = f"[{topic}] {text}"
                self._emit_message(line)
            else:
                self._emit_event(
                    f"[{topic}] <unparseable payload {len(parsed['payload'])} bytes>")
        else:
            # Pure publisher gets a quick log line, not a chat echo.
            self._emit_event(
                f"[pub] received DATA sn={parsed['sequence_number_low']} "
                f"({len(parsed['payload'])} bytes)")

    def _handle_heartbeat(self, buf: bytes) -> None:
        parsed = _parse_heartbeat_submessage(buf)
        if not parsed:
            return
        w_entity = parsed["writer_entity_id"]
        guid_prefix = buf[8:20]
        topic = self._topic_for_writer(guid_prefix, w_entity)
        if self._verbose or self._on_event:
            self._emit_event(
                f"[liveness] heartbeat for {topic or '<unknown>'} "
                f"sn=[{parsed['first_sn_low']}..{parsed['last_sn_low']}] "
                f"count={parsed['count']} from guid={_guid_to_str(guid_prefix)}")