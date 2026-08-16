"""Pytest harness mirroring the C++ smoke_pubsub test: start a sub and a
pubsub in one Python process, publish a single chat line, assert the sub's
on_message callback fires with the expected formatted line.

Run:
    PYTHONPATH=python pytest tests/python/test_pubsub.py -v
"""

import os
import queue
import sys
import time
import threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "python"))
from rtps import Node  # noqa: E402


def _wait_until(predicate, timeout=3.0, interval=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def test_pubsub_single_message():
    """Start a sub, start a pubsub, publish 'hello', expect sub to receive."""
    received: "queue.Queue[str]" = queue.Queue()
    events: list = []

    sub = Node(iface="127.0.0.1", port=0, role="sub", topic="/chat", verbose=True)
    sub.set_on_message(lambda line: received.put(line))
    sub.set_on_event(lambda line: events.append(line))
    sub.start()

    pub = Node(iface="127.0.0.1", port=0, role="pubsub", topic="/chat")
    pub.start()

    try:
        # Give SPDP/SEDP a moment to match before publish.
        if not _wait_until(lambda: not received.empty() is False, timeout=1.5):
            pass  # not asserting on absence; just a brief settle
        # Allow a bit more time for SEDP to round-trip before publish.
        time.sleep(1.0)

        assert pub.publish("hello"), "publish returned False (no matched reader)"

        # Drain the queue with a deadline; the sub should receive within a
        # few seconds under normal load.
        try:
            line = received.get(timeout=5.0)
        except queue.Empty:
            pytest.fail("sub on_message did not fire within 5s "
                        f"(events seen: {events!r})")

        assert line == "[/chat] hello", f"unexpected formatted line: {line!r}"
    finally:
        pub.stop()
        sub.stop()
        pub._destroy()
        sub._destroy()


def test_on_event_fires_on_subscriber():
    """on_event should emit [peer] / [sedp] lines for discovery chatter."""
    events: list = []

    sub = Node(iface="127.0.0.1", port=0, role="sub", topic="/chat")
    sub.set_on_event(lambda line: events.append(line))
    sub.start()

    pub = Node(iface="127.0.0.1", port=0, role="pubsub", topic="/chat")
    pub.start()

    try:
        time.sleep(3.0)  # SPDP/SEDP round-trips
        joined = "\n".join(events)
        # Expect at least one [peer] and at least one [sedp] line for the
        # pubsub node's announcement of its writer or reader endpoint.
        assert "[peer] guid=" in joined, f"no [peer] line seen; got: {events!r}"
        assert "[sedp]" in joined, f"no [sedp] line seen; got: {events!r}"
    finally:
        pub.stop()
        sub.stop()
        pub._destroy()
        sub._destroy()