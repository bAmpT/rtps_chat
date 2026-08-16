"""ctypes wrapper around rtps_python.so.

Minimal Python binding for the rtps C++ RTPS demo. One Node = one role
(pub/sub/pubsub) on one topic, matching the C++ `Node` class in
include/rtps/node.hpp.

Example:
    from rtps import Node

    with Node(iface="127.0.0.1", port=0, role="sub", topic="/chat") as n:
        n.set_on_message(lambda line: print("got:", line))
        n.start()
        time.sleep(10)

By default a Node is silent: the C++ stdout fallback path (used by the CLI
binary to print `[pub]` confirmations and received `[/topic]` lines) is
shut off from Python because `__init__` installs no-op callbacks on both
channels. Call `set_on_message` / `set_on_event` with real callables to opt
in. Passing None to either setter restores the no-op (silent) state.

Lifecycle: `Node.__init__` allocates the underlying Node; `start()` spawns
worker threads; `stop()` joins them; `__exit__` calls stop() and frees the
handle. Callbacks fire from worker threads (ctypes reacquires the GIL
automatically before invoking the Python callable).

The library path is resolved as $RTPS_LIB if set, else the file shipped
alongside this package at build/rtps_python.so relative to the project root.
"""

from __future__ import annotations

import ctypes
import os
import sys
from pathlib import Path
from typing import Callable, Optional


# --- locate the shared object ------------------------------------------------

def _default_lib_path() -> Path:
    env = os.environ.get("RTPS_LIB")
    if env:
        return Path(env)
    # python/rtps.py -> project_root/build/rtps_python.so
    here = Path(__file__).resolve().parent
    return here.parent / "build" / "rtps_python.so"


_LIB_PATH = _default_lib_path()
if not _LIB_PATH.exists():
    raise RuntimeError(
        f"rtps shared object not found at {_LIB_PATH}. "
        "Build the project first (cmake --build build) or set RTPS_LIB to the "
        "absolute path of rtps_python.so."
    )

_lib = ctypes.CDLL(str(_LIB_PATH))


# --- C function signatures ---------------------------------------------------

# typedef void (*rtps_cb)(const char* line, void* user_data);
_CB_TYPE = ctypes.CFUNCTYPE(None, ctypes.c_char_p, ctypes.c_void_p)

_lib.rtps_node_create.argtypes = [
    ctypes.c_char_p, ctypes.c_uint16, ctypes.c_char_p, ctypes.c_char_p, ctypes.c_int,
]
_lib.rtps_node_create.restype = ctypes.c_void_p

_lib.rtps_node_start.argtypes = [ctypes.c_void_p]
_lib.rtps_node_start.restype = ctypes.c_int

_lib.rtps_node_publish.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
_lib.rtps_node_publish.restype = ctypes.c_int

_lib.rtps_node_set_on_message.argtypes = [
    ctypes.c_void_p, _CB_TYPE, ctypes.c_void_p,
]
_lib.rtps_node_set_on_message.restype = None

_lib.rtps_node_set_on_event.argtypes = [
    ctypes.c_void_p, _CB_TYPE, ctypes.c_void_p,
]
_lib.rtps_node_set_on_event.restype = None

_lib.rtps_node_stop.argtypes = [ctypes.c_void_p]
_lib.rtps_node_stop.restype = None

_lib.rtps_node_destroy.argtypes = [ctypes.c_void_p]
_lib.rtps_node_destroy.restype = None


# --- Python-facing class -----------------------------------------------------

class Node:
    """A single RTPS participant.

    Parameters mirror `rtps::Node`:
      iface:   multicast/unicast interface IP          (default "127.0.0.1")
      port:    unicast data port; 0 = OS auto-assigns   (default 0)
      role:    "pub" | "sub" | "pubsub"
      topic:   "/topicname" (must start with '/')
      verbose: if True, the C++ side also prints verbose lines to stdout
               when no on_event callback is registered.

    Callbacks:
      on_message: Called for each received chat message with the formatted
                  line (e.g. "[/chat] hello" or "[/chat @f9:4f] hello").
      on_event:   Called for verbose discovery/SEDP/liveness chatter and the
                  publisher's own send confirmations. Fires whenever
                  registered regardless of `verbose`.

    Default-silent: __init__ installs no-op callbacks on both channels so the
    C++ stdout fallback (used by the CLI to print `[pub] N reader(s) <- "..."`
    and received `[/topic]` lines) is suppressed from Python. Pass a real
    callable to `set_on_message`/`set_on_event` to opt in; pass None to
    restore the no-op (silent) state.

    Callbacks must be set BEFORE start() so worker threads see them.
    """

    def __init__(self, iface: str = "127.0.0.1", port: int = 0,
                 role: str = "sub", topic: str = "/chat",
                 verbose: bool = False) -> None:
        self._handle = _lib.rtps_node_create(
            iface.encode("utf-8"), ctypes.c_uint16(port),
            role.encode("utf-8"), topic.encode("utf-8"), 1 if verbose else 0,
        )
        if not self._handle:
            raise RuntimeError("rtps_node_create returned NULL")

        # Keep strong references to the ctypes closures inside `self._cb_refs`
        # so the C side can invoke them. Without this, Python would garbage
        # collect them; the C function pointer would dangle.
        self._cb_refs: list = []
        self.on_message: Optional[Callable[[str], None]] = None
        self.on_event: Optional[Callable[[str], None]] = None
        self._started = False
        self._stopped = False

        # Default-silent: install no-op callbacks on both channels so the C++
        # side never falls through to its stdout fallback (which would print
        # `[pub] N reader(s) <- "..."` confirmations and received `[/topic]`
        # lines as if we were the CLI). An embedder opts in by calling
        # set_on_message / set_on_event with a real callable.
        self.set_on_message(None)
        self.set_on_event(None)

    def _make_callback(self, fn: Optional[Callable[[str], None]]):
        def _cb(line_ptr: ctypes.c_char_p, _user: ctypes.c_void_p) -> None:
            try:
                if fn is None:
                    return
                line = line_ptr.decode("utf-8") if line_ptr else ""
                fn(line)
            except Exception as e:
                # Swallow: an exception escaping a ctypes callback tears down
                # the process. Print on stderr and continue.
                sys.stderr.write(f"rtps callback raised: {e!r}\n")
        return _CB_TYPE(_cb)

    def set_on_message(self, cb: Optional[Callable[[str], None]]) -> None:
        # Bind cb through a fresh closure so the latest cb is what fires.
        self.on_message = cb
        closure = self._make_callback(cb)
        self._cb_refs.append(closure)
        _lib.rtps_node_set_on_message(self._handle, closure, None)

    def set_on_event(self, cb: Optional[Callable[[str], None]]) -> None:
        self.on_event = cb
        closure = self._make_callback(cb)
        self._cb_refs.append(closure)
        _lib.rtps_node_set_on_event(self._handle, closure, None)

    def start(self) -> None:
        if self._started:
            return
        rc = _lib.rtps_node_start(self._handle)
        if rc != 0:
            raise RuntimeError(f"rtps_node_start failed (rc={rc})")
        self._started = True

    def publish(self, msg: str) -> bool:
        """Send one chat line; True if delivered to >=1 reader."""
        rc = _lib.rtps_node_publish(self._handle, msg.encode("utf-8"))
        return rc == 0

    def stop(self) -> None:
        if self._stopped:
            return
        _lib.rtps_node_stop(self._handle)
        self._stopped = True

    def __enter__(self) -> "Node":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self._destroy()

    def _destroy(self) -> None:
        self.stop()
        if self._handle:
            _lib.rtps_node_destroy(self._handle)
            self._handle = None

    def __del__(self) -> None:
        # Best-effort cleanup if `with` was not used.
        try:
            self._destroy()
        except Exception:
            pass