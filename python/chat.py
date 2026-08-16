"""rtps chat — minimal terminal chat client over the rtps Python binding.

Usage:
    python chat.py --role pubsub --topic /chat
    python chat.py --role sub     --topic /chat

Design notes (Option A — ANSI redraw, no third-party deps):

  The chat shows a single scrolling timeline of messages. Each line is either
  an incoming message from a remote publisher (colorized `[@hh:ll] text`,
  magenta sender id in brackets when multiple publishers write to the topic;
  or `[/topic] text` when only one publisher exists) or the local user's own
  sent line (green `[me] text`).

  Input prompt: a cyan `>` is shown at the start of every input line via
  `input(PROMPT)`, so it appears immediately when the chat starts — no
  "settling" delay before the prompt is visible. When the user submits a
  non-empty line, the just-completed prompt line is replaced in place with
  `[me] <text>` and the message is published. Empty/whitespace-only input is
  silently rejected: the prompt line is cleared and a fresh prompt appears.

  Join / leave announcements: when a new peer's SEDP arrives we print a green
  `+ writer|reader joined /topic (N connected)` notification. Two leave
  mechanisms run in parallel:
    (a) Python-side stale sweep: we track `last_seen` per guid from `[peer]`
        SPDP refresh events (every 5 s per alive peer). On every event we
        remove guids we haven't heard from in >12 s — this is faster than
        the C++ lease sweeper and fixes the reconnect race where a node
        comes back with a new guid before the old one's lease has expired.
    (b) C++ lease sweeper backstop: emits `- peer left <guid>` ~15 s after
        the last SPDP; we handle it (drop guid, print red leave) but it
        usually fires after Python's own sweep already cleaned up the guid.
  The count is topic-scoped (peers on other topics don't inflate it) and
  stays accurate as peers come and go.

  While the user is mid-typing, an arriving remote message (or join
  notification) would clobber the in-progress input. To avoid that,
  on_message / on_event:
    1. Reads `readline.get_line_buffer()` to capture whatever the user has
       typed so far on the current prompt line.
    2. Emits `\\r\\033[K` to clear the current line (prompt + in-progress text).
    3. Prints the incoming line on a fresh line.
    4. Rewrites the prompt followed by the saved buffer, so the user's
       in-progress input reappears at the bottom of the screen.

  This relies on the C `readline` library shipped with the Python stdlib
  `readline` module; on macOS the system Python links against libedit, which
  also supports `get_line_buffer()` and `redisplay()`. No pip dependencies.

  Known limitations:
    - Cursor snaps to end of redrawn buffer; mid-line position not restored.
    - ANSI colors emitted unconditionally (no isatty() gate yet).
"""

from __future__ import annotations

import argparse
import re
import readline  # noqa: F401  side-effect: makes input() line-editable
import sys
import time

from rtps import Node


# --- ANSI colors -------------------------------------------------------------

_C_CYAN    = "\033[36m"
_C_GREEN   = "\033[32m"
_C_MAGENTA = "\033[35m"
_C_YELLOW  = "\033[33m"
_C_RED     = "\033[31m"
_C_RESET   = "\033[0m"


# --- Message formatting ------------------------------------------------------

def format_remote(line: str) -> str:
    """Colorize a received chat line.

    Input formats (from rtps::Node::message_):
      "[/topic] text"                       — single publisher
      "[/topic @hh:ll] text"                 — multiple publishers
    Output:
      Multi-publisher : "<magenta>[@hh:ll]</reset> text"     — topic dropped
      Single-publisher: "<cyan>[/topic]</reset> text"
    """
    try:
        bracket_end = line.index("]")
    except ValueError:
        return line
    inside = line[:bracket_end]            # e.g. "[/topic" or "[/topic @hh:ll"
    rest = line[bracket_end + 1:].lstrip()  # text
    at_pos = inside.find(" @")
    if at_pos != -1:
        sender = inside[at_pos + 1:]         # "@hh:ll"
        return f"{_C_MAGENTA}[{sender}]{_C_RESET} {rest}"
    return f"{_C_CYAN}{inside}]{_C_RESET} {rest}"


def format_me(text: str) -> str:
    """Format our own just-published message."""
    return f"{_C_GREEN}[me]{_C_RESET} {text}"


# --- Participant tracking ---------------------------------------------------
#
# We count remote participants that have announced a SEDP endpoint (writer or
# reader) on OUR topic. SPDP-only peers (visible but no endpoint on this
# topic) don't count — keeps the number meaningful for "who's in this chat".
#
# Liveness: the C++ side sends SPDP every 5 s, and we receive a `[peer] ...`
# event for every receipt (including refreshes). We track `last_seen` per guid
# from those [peer] events. On every event we sweep `_peer_last_seen` and
# preemptively remove guids we haven't heard from in >12 s (2.5 SPDP cycles) —
# this is faster than waiting for the C++ lease sweeper (15 s) and fixes the
# transient count-of-2 race where a node reconnects (new port → new guid)
# before the old guid's lease has expired on the C++ side.
#
# State is module-global and mutated only from on_event (worker thread). The
# GIL makes individual set/dict ops atomic; the sweep runs inline in on_event
# so there's no separate timer thread.

_topic: str = ""                 # our topic (set in main before start())
_topic_peers: set[str] = set()   # remote guids with an endpoint on _topic
_peer_last_seen: dict[str, float] = {}  # guid -> time.monotonic() of last [peer]
_verbose: bool = False          # mirrors --verbose for on_event chatter gating

# Sweep threshold: if we haven't seen a [peer] event for a guid in this many
# seconds, assume the peer is gone and remove it from _topic_peers. 12 s =
# 2.5 × the 5 s SPDP cadence, enough to outlast a single missed cycle.
_PEER_STALE_SECONDS = 12.0

# Matches: [sedp] reader endpoint /chat type='text' from peer guid=11:22:...:ab
_SEDP_RE = re.compile(
    r"^\[sedp\] (writer|reader) endpoint (/.+?) type='(\w*)' "
    r"from peer guid=([0-9a-fA-F:]+)$"
)
# Matches: - peer left 11:22:33:44:55:66:77:88:00:00:cb:ab
_PEER_LEFT_RE = re.compile(
    r"^- peer left ([0-9a-fA-F:]+)$"
)
# Matches: [peer] guid=11:22:33:44:55:66:77:88:00:00:cb:ab unicast=127.0.0.1:5001 (NEW)
_PEER_SEEN_RE = re.compile(
    r"^\[peer\] guid=([0-9a-fA-F:]+) unicast=\S+"
)


def _connected_count() -> int:
    return len(_topic_peers)


def _sweep_stale_peers() -> None:
    """Remove guids from _topic_peers whose last [peer] event is stale.

    Called inline from on_event on every event arrival. Also cleans up
    _peer_last_seen entries for removed guids so the dicts don't grow
    forever. Idempotent: if nothing is stale, it's a no-op.
    """
    if not _peer_last_seen:
        return
    now = time.monotonic()
    stale = [g for g, t in _peer_last_seen.items()
             if (now - t) > _PEER_STALE_SECONDS]
    for guid in stale:
        _peer_last_seen.pop(guid, None)
        if guid in _topic_peers:
            _topic_peers.discard(guid)
            _print_line(
                f"{_C_RED}-{_C_RESET} left "
                f"({_connected_count()} connected)"
            )


def current_prompt() -> str:
    """Build the visible input prompt."""
    return f"{_C_CYAN}>{_C_RESET} "


# --- Input redraw -----------------------------------------------------------

# Set by main() once we know whether this Node has an input loop. When False
# (pure subscriber) on_message must NOT try to restore in-progress input —
# there is no input position to preserve.
_redraw_on_message = False


def restore_input(saved_buffer: str) -> None:
    """Re-emit the prompt plus whatever the user was typing."""
    sys.stdout.write(current_prompt() + saved_buffer)
    sys.stdout.flush()
    # Ask readline to refresh its notion of the prompt line so subsequent
    # keystrokes don't double up. Safe on libedit (macOS) and readline (Linux);
    # a no-op if not inside input().
    try:
        readline.redisplay()
    except Exception:
        pass


def _print_line(text: str) -> None:
    """Print a line above the input, preserving any in-progress typing.

    Used by both on_message (received chat) and on_event (join notification /
    verbose chatter). When the input loop is active, clears the current input
    line, prints `text` on a fresh line, then redraws the prompt + saved
    buffer at the bottom so the user's in-progress typing isn't lost.
    """
    if _redraw_on_message:
        try:
            saved = readline.get_line_buffer()
        except Exception:
            saved = ""
        sys.stdout.write("\r\033[K")
        sys.stdout.write(text + "\n")
        restore_input(saved)
    else:
        sys.stdout.write(text + "\n")
        sys.stdout.flush()


def on_message(line: str) -> None:
    """Callback for received chat messages — runs on a worker thread."""
    _print_line(format_remote(line))


def on_event(line: str) -> None:
    """Callback for verbose discovery/SEDP/liveness chatter.

    Three event types drive participant tracking:
      [peer]     — refreshes last_seen for a guid (every SPDP receipt)
      [sedp]     — joins the guid to _topic_peers if it announced an endpoint
                   on our topic; also triggers a stale sweep so a reconnecting
                   node's old guid (still tracked) is cleaned up before the
                   count shows 2
      - peer left — C++ lease sweeper's backstop removal; we drop the guid
                   (Python's own sweep usually beats this by several seconds)
    All other lines (liveness, node ready) are printed only when --verbose.
    """
    # Always sweep on every event — cheap and keeps the count self-correcting.
    _sweep_stale_peers()

    m = _PEER_SEEN_RE.match(line)
    if m:
        guid = m.group(1)
        _peer_last_seen[guid] = time.monotonic()
        return

    m = _SEDP_RE.match(line)
    if m:
        kind, topic, _typename, guid = m.groups()
        # Refresh last_seen for this guid too — SEDP implies SPDP was seen.
        _peer_last_seen[guid] = time.monotonic()
        if topic == _topic and guid not in _topic_peers:
            _topic_peers.add(guid)
            _print_line(
                f"{_C_GREEN}+{_C_RESET} {kind} joined {topic} "
                f"({_connected_count()} connected)"
            )
        return

    m = _PEER_LEFT_RE.match(line)
    if m:
        guid = m.group(1)
        _peer_last_seen.pop(guid, None)
        if guid in _topic_peers:
            _topic_peers.discard(guid)
            _print_line(
                f"{_C_RED}-{_C_RESET} left "
                f"({_connected_count()} connected)"
            )
        return

    if _verbose:
        _print_line(line)


# --- Main loop ---------------------------------------------------------------

def main() -> int:
    global _redraw_on_message, _topic, _verbose

    parser = argparse.ArgumentParser(description="rtps chat client")
    parser.add_argument("--topic", "-t", type=str, required=True,
                        help="topic name, e.g. /chat")
    parser.add_argument("--role", "-r", type=str, default="pubsub",
                        choices=["pub", "sub", "pubsub"],
                        help="participant role (default: pubsub)")
    parser.add_argument("--iface", type=str, default="127.0.0.1",
                        help="multicast/unicast interface IP (default 127.0.0.1)")
    parser.add_argument("--verbose", "-v", action="store_true",
                        help="also print discovery/SEDP/liveness chatter "
                             "(peer/liveness/node lines)")
    args = parser.parse_args()

    _topic = args.topic
    _verbose = args.verbose
    is_publisher = args.role in ("pub", "pubsub")

    node = Node(iface=args.iface, port=0, role=args.role, topic=args.topic)
    node.set_on_message(on_message)
    node.set_on_event(on_event)   # always registered — drives the join counter
    node.start()

    if not is_publisher:
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass
        node.stop()
        return 0

    # Show the prompt right away — no settling delay. SPDP/SEDP round-trip
    # takes ~1-2 s; a human usually types slower than that, and `publish()`
    # already does its own per-line grace-wait when peers are known but no
    # matched reader has arrived yet. If the user really does outpace
    # discovery, they'll see the yellow "no matched reader" warning and can
    # retype. The prompt is dynamic (shows the live participant count), so
    # rebuild it on each input() call.
    _redraw_on_message = True

    try:
        while True:
            line = input(current_prompt())
            stripped = line.strip()
            if not stripped:
                # Silently reject empty input: clear the prompt line that
                # input() just left (cursor moved to the next line after the
                # newline). The next input() reprints a fresh prompt.
                sys.stdout.write("\033[A\033[K\r")
                continue
            if not node.publish(stripped):
                # Warn above the cleared line; next input() reprints the
                # prompt on a fresh line.
                sys.stdout.write("\033[A\033[K\r")
                sys.stdout.write(_C_YELLOW + "no matched reader; "
                                 "message dropped" + _C_RESET + "\n")
                continue
            # Replace the prompt line with `[me] <text>`; the next input()
            # call prints a fresh prompt (with the current count) below.
            sys.stdout.write("\033[A\033[K\r")
            sys.stdout.write(format_me(stripped) + "\n")
    except EOFError:
        pass  # Ctrl+D
    except KeyboardInterrupt:
        pass  # Ctrl+C
    finally:
        node.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())