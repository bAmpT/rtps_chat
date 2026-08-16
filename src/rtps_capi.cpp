// rtps_capi.cpp — thin extern "C" wrapper around rtps::Node so Python (or any
// other ctypes/dlopen host) can drive the RTPS participant without dragging in
// C++ ABI.
//
// Ownership model:
//   rtps_node_create()    -> rtps_handle  (heap-allocated Node*)
//   rtps_node_set_*()     must be called BEFORE rtps_node_start(), so the
//                          callback slot is populated before worker threads
//                          begin invoking it.
//   rtps_node_stop()       may be called once after start(); idempotent.
//   rtps_node_destroy()    calls stop() if needed, then deletes the Node.
//
// Callback contract:
//   Each `rtps_cb` receives (line, user_data). `line` is a NUL-terminated
//   const char* that is ONLY valid for the duration of the call — the host
//   must copy the string if it wants to retain it beyond the callback.

#include "rtps/node.hpp"

#include <string>
#include <cstdint>

extern "C" {

using rtps_handle = void*;
using rtps_cb     = void (*)(const char* line, void* user_data);

static rtps::Node* node_from_handle(rtps_handle h) {
    return static_cast<rtps::Node*>(h);
}

rtps_handle rtps_node_create(const char* iface, uint16_t port,
                             const char* role, const char* topic, int verbose) {
    try {
        auto* n = new rtps::Node(iface ? iface : "127.0.0.1", port,
                                 role ? role : "", topic ? topic : "",
                                 verbose != 0);
        return static_cast<rtps_handle>(n);
    } catch (...) {
        return nullptr;
    }
}

int rtps_node_start(rtps_handle h) {
    if (!h) return -1;
    try {
        return node_from_handle(h)->start() ? 0 : -1;
    } catch (...) {
        return -1;
    }
}

int rtps_node_publish(rtps_handle h, const char* msg) {
    if (!h || !msg) return -1;
    try {
        return node_from_handle(h)->publish(std::string(msg)) ? 0 : -1;
    } catch (...) {
        return -1;
    }
}

void rtps_node_set_on_message(rtps_handle h, rtps_cb cb, void* user_data) {
    if (!h) return;
    // Capture the C function pointer + user_data by value. The closure has
    // no dependency on the Node's lifetime (only the C fn and user_data are
    // captured); once Node is destroyed the std::function is destroyed with
    // it and won't be called again.
    node_from_handle(h)->set_on_message(
        [cb, user_data](const std::string& line) {
            if (cb) cb(line.c_str(), user_data);
        });
}

void rtps_node_set_on_event(rtps_handle h, rtps_cb cb, void* user_data) {
    if (!h) return;
    node_from_handle(h)->set_on_event(
        [cb, user_data](const std::string& line) {
            if (cb) cb(line.c_str(), user_data);
        });
}

void rtps_node_stop(rtps_handle h) {
    if (!h) return;
    try {
        node_from_handle(h)->stop();
    } catch (...) {}
}

void rtps_node_destroy(rtps_handle h) {
    if (!h) return;
    auto* n = node_from_handle(h);
    try { n->stop(); } catch (...) {}
    delete n;
}

} // extern "C"