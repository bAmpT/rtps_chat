// node.cpp — CLI driver.
//
// Usage: node [--if <ip>] [--port <p>] [--verbose] pub|sub|pubsub /topicname
//   --if       multicast/unicast interface IP   (default 127.0.0.1)
//   --port     unicast data port                (default: OS auto-assigns)
//   --verbose  log discovery/SEDP/liveness chatter; by default only published
//              (`[pub] ...`) and received (`[/topic] ...`) messages are shown.
//
// This file contains only argument parsing and signal handling — the protocol
// logic lives in include/rtps/node.hpp.

#include "rtps/node.hpp"

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

namespace {

void usage(const char* prog) {
    std::cerr << "usage: " << prog
              << " [--if <ip>] [--port <p>] [--verbose] pub|sub|pubsub /topicname\n"
              << "  --if       multicast/unicast interface IP (default 127.0.0.1)\n"
              << "  --port     unicast data port (default: OS auto-assigns)\n"
              << "  --verbose  log discovery/SEDP/liveness chatter"
              << std::endl;
}

} // namespace

int main(int argc, char* argv[]) {
    using namespace rtps;

    std::string ifaceIp = "127.0.0.1";
    int  portArg = -1;
    bool verbose = false;
    std::string role, topic;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--if" && i + 1 < argc) {
            ifaceIp = argv[++i];
        } else if (a == "--port" && i + 1 < argc) {
            portArg = std::atoi(argv[++i]);
        } else if (a == "--verbose" || a == "-v") {
            verbose = true;
        } else if (role.empty() && (a == "pub" || a == "sub" || a == "pubsub")) {
            role = a;
        } else if (topic.empty() && !a.empty() && a[0] == '/') {
            topic = a;
        } else {
            usage(argv[0]);
            return 2;
        }
    }

    if (role.empty() || topic.empty()) {
        usage(argv[0]);
        return 2;
    }

    // Unicast data port. 0 means "let the OS pick a free port" so multiple
    // nodes of the same role can run on one host without clashing; the node
    // advertises the bound port to peers via PID_DEFAULT_UNICAST_LOCATOR.
    uint16_t dataPort = (portArg > 0)
        ? static_cast<uint16_t>(portArg)
        : static_cast<uint16_t>(0);

    // Validate the interface IP up front.
    struct in_addr tmp;
    if (inet_pton(AF_INET, ifaceIp.c_str(), &tmp) != 1) {
        std::cerr << "invalid interface IP: " << ifaceIp << std::endl;
        return 2;
    }

    std::signal(SIGINT, handleSigint);
    Node node(ifaceIp, dataPort, role, topic, verbose);
    return node.run();
}