// node.hpp — header-only RTPS participant library.
//
// One Node = one role (pub / sub / pubsub) on a single topic. Implements:
//   - SPDP discovery (multicast send+recv, peer table, advertised unicast
//     locator via PID_DEFAULT_UNICAST_LOCATOR).
//   - SPDP lease expiry: each announcement carries
//     PID_PARTICIPANT_LEASE_DURATION (15 s, demo-friendly = 3 missed 5 s
//     SPDP cycles). A sweeper thread removes peers we haven't heard from in
//     that window; for each removed peer a `- peer left <guid>` event line
//     is emitted so a Python UI can print a leave notification and decrement
//     any participant count.
//   - SEDP endpoint discovery over unicast: announces our user writer/reader
//     endpoints to peers and parses peers' SEDP DATA submessages.
//   - Best-effort user DATA over unicast (the demo "chat" payload).
//   - Best-effort HEARTBEAT for liveness every 2 s (writer-side sequence
//     range signal; not used for participant liveness — see lease expiry).
//
// CLI drivers (src/node.cpp) call Node::run() which feeds stdin to
// publish(). Future embedding callers (rtps_capi) call start() / publish() /
// stop() and register message/event callbacks — Phase 2 of the lib-ification.

#pragma once

#include "rtps/rtps.hpp"

#include <iostream>
#include <string>
#include <vector>
#include <array>
#include <map>
#include <mutex>
#include <thread>
#include <chrono>
#include <atomic>
#include <cstring>
#include <cstdint>
#include <cstdio>
#include <iomanip>
#include <sstream>

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

namespace rtps {

#include <functional>

// ----- process-wide runtime state (inline so all TUs share one instance) -----
// g_running is process-wide so a SIGINT handler in the CLI driver can stop
// every Node in the process. Each Node also has its own running_ flag so that
// calls to Node::stop() shut down only that instance.
inline std::atomic<bool> g_running{true};

inline void handleSigint(int) { g_running = false; }

// Verbose/discovery log macro. Expands inside Node member functions; routes
// the formatted line through Node::event_(str), which dispatches to on_event_
// if set, else prints to stdout iff verbose_ is on. The macro relies on
// `event_` resolving to a Node member call at the expansion site.
#define vlog(args) do { \
    std::ostringstream _rtps_vlog_os; \
    _rtps_vlog_os << args; \
    event_(_rtps_vlog_os.str()); \
} while (0)

inline constexpr uint16_t SPDP_PORT = 7400;
inline const char*        SPDP_GROUP = "239.255.0.1";

// SPDP lease we advertise in PID_PARTICIPANT_LEASE_DURATION. 15 s spans three
// of our 5 s announcements, giving peers a comfortable margin before they
// declare us gone on a moderately lossy link. Sweep cadence is also 5 s; a
// sweeper tick samples "now - lastSeen > leaseSeconds" so a peer is removed
// within ~5..20 s of actually disappearing. (RTPS uses an `infinite` lease to
// signal "never expire"; we always advertise a finite lease so demo UIs can
// show peers coming and going.)
inline constexpr int32_t SPDP_LEASE_SECONDS = 15;

inline constexpr uint16_t DEFAULT_PUB_PORT = 7401; // only used when --port is given explicitly
inline constexpr uint16_t DEFAULT_SUB_PORT = 7402;

inline EntityId spdpParticipantWriter()  { return EntityId{{0, 0, 0x01}, 0xc2}; }
inline EntityId participantEntity()      { return EntityId{{0, 0, 0x00}, 0x01}; }
inline EntityId unknownReader()          { return EntityId{{0, 0, 0x00}, 0x00}; }

// User-defined entity kinds (RTPS §8.1): 0x02 = writer-with-key, 0x07 = reader-with-key.
inline constexpr uint8_t ENTITYKIND_USER_WRITER = 0x02;
inline constexpr uint8_t ENTITYKIND_USER_READER = 0x07;

// Mint a 3-byte entity key from the topic name with a simple deterministic hash.
// Deterministic so peers that learn via SEDP can address reader/writer endpoints
// by the same key; collisions across distinct topics are astronomically unlikely.
inline EntityId userEntityForTopic(const std::string& topic, bool writer) {
    uint32_t h = 2166136261u; // FNV-1a 32
    for (char c : topic) {
        h ^= static_cast<uint8_t>(c);
        h *= 16777619u;
    }
    EntityId e;
    e.entityKey[0] = static_cast<uint8_t>((h >> 16) & 0xFF);
    e.entityKey[1] = static_cast<uint8_t>((h >> 8)  & 0xFF);
    e.entityKey[2] = static_cast<uint8_t>(h         & 0xFF);
    e.entityKind   = writer ? ENTITYKIND_USER_WRITER : ENTITYKIND_USER_READER;
    return e;
}

// Append a CDR string (uint32 length LE incl. NUL + chars + NUL + 4-align pad)
// as a ParameterList parameter. Spec-accurate for PID_TOPIC_NAME / PID_TYPE_NAME.
inline void appendStringParameter(std::vector<uint8_t>& buf, uint16_t id, const std::string& s) {
    uint32_t strLen = static_cast<uint32_t>(s.size()) + 1;     // chars + NUL
    uint32_t padded = (strLen + 3u) & ~3u;                    // 4-align the value
    uint16_t paramLen = static_cast<uint16_t>(sizeof(uint32_t) + padded);
    ParameterHeader ph{id, paramLen};
    const uint8_t* hp = reinterpret_cast<const uint8_t*>(&ph);
    buf.insert(buf.end(), hp, hp + sizeof(ParameterHeader));
    const uint8_t* lp = reinterpret_cast<const uint8_t*>(&strLen);
    buf.insert(buf.end(), lp, lp + sizeof(uint32_t));
    buf.insert(buf.end(), reinterpret_cast<const uint8_t*>(s.data()),
               reinterpret_cast<const uint8_t*>(s.data()) + s.size());
    buf.push_back(0); // NUL
    for (uint32_t i = s.size() + 1; i < padded; ++i) buf.push_back(0);
}

// Parse a CDR string written by appendStringParameter into `out`. Returns false
// if the value is too short for the length prefix.
inline bool extractStringParam(const std::vector<uint8_t>& value, std::string& out) {
    if (value.size() < sizeof(uint32_t)) return false;
    uint32_t strLen;
    std::memcpy(&strLen, value.data(), sizeof(uint32_t));
    if (value.size() < sizeof(uint32_t) + strLen) return false;
    if (strLen == 0) { out.clear(); return true; }
    // Drop the trailing NUL.
    out.assign(reinterpret_cast<const char*>(value.data() + sizeof(uint32_t)),
               strLen - 1);
    return true;
}

inline GuidPrefix makeGuidPrefix(uint16_t port) {
    GuidPrefix g;
    g.prefix[0] = 0x11; g.prefix[1] = 0x22; g.prefix[2] = 0x33; g.prefix[3] = 0x44;
    g.prefix[4] = 0x55; g.prefix[5] = 0x66; g.prefix[6] = 0x77; g.prefix[7] = 0x88;
    g.prefix[8]  = 0x00;
    g.prefix[9]  = 0x00;
    g.prefix[10] = static_cast<uint8_t>((port >> 8) & 0xFF);
    g.prefix[11] = static_cast<uint8_t>(port & 0xFF);
    return g;
}

// Build a UDPv4 Locator for (ipv4Str, dataPort). IPv4 occupies address bytes
// 12..15 in network order; kind/port are host-order here (this project runs on
// little-endian hosts, matching the PL_CDR_LE encapsulation on the wire).
inline Locator makeUdpV4Locator(const std::string& ipv4Str, uint16_t dataPort) {
    Locator loc;
    loc.kind = LOCATOR_KIND_UDPv4;
    loc.port = dataPort;
    struct in_addr a;
    if (inet_pton(AF_INET, ipv4Str.c_str(), &a) == 1) {
        std::memcpy(loc.address + 12, &a.s_addr, 4);
    }
    return loc;
}

inline void ipv4FromLocator(const Locator& loc, char out[INET_ADDRSTRLEN]) {
    struct in_addr a;
    std::memcpy(&a.s_addr, loc.address + 12, 4);
    inet_ntop(AF_INET, &a, out, INET_ADDRSTRLEN);
}

// Build a sockaddr_in to send unicast to a peer's advertised locator.
inline sockaddr_in sockaddrFromLocator(const Locator& loc) {
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port  = htons(static_cast<uint16_t>(loc.port));
    std::memcpy(&sa.sin_addr.s_addr, loc.address + 12, 4);
    return sa;
}

struct PeerKey {
    std::array<uint8_t, 12> bytes{};
    bool operator<(const PeerKey& o) const { return bytes < o.bytes; }
};

// Description of a remote user endpoint learned via SEDP.
struct EndpointInfo {
    EntityId  endpoint{};            // full EntityId (entityKey + entityKind)
    bool      isWriter = false;
    std::string topic;
    std::string typeName;
    ReliabilityQosPolicy reliability{};
    DurabilityQosPolicy  durability{};
    OwnershipQosPolicy   ownership{};
};

struct Peer {
    GuidPrefix prefix{};
    Locator    locator{};
    std::chrono::steady_clock::time_point lastSeen{};
    int32_t   leaseSeconds = SPDP_LEASE_SECONDS;  // advertised by peer (15 s default)
    std::vector<EndpointInfo> endpoints;
    bool sedpAnnouncedTo = false;  // have we sent our SEDP to this peer yet?
};

inline std::string guidPrefixToString(const uint8_t* p) {
    std::stringstream out;
    for (int i = 0; i < 12; ++i) {
        out << std::setfill('0') << std::setw(2) << std::hex << static_cast<int>(p[i]);
        if (i + 1 < 12)
            out << ":";
    }
    return out.str();
}

// Short id for a participant: the trailing two GuidPrefix bytes (the ones
// the project derives from the participant's data port), which distinguish
// participants on the demo host.
inline std::string guidPrefixToShort(const uint8_t* p) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%02x:%02x", p[10], p[11]);
    return std::string(buf);
}

class Node {
public:
    Node(std::string ifaceIp, uint16_t dataPort, std::string role, std::string topic,
         bool verbose = false)
        : ifaceIp_(std::move(ifaceIp))
        , dataPort_(dataPort)
        , role_(std::move(role))
        , topic_(std::move(topic))
        , myPrefix_(makeGuidPrefix(dataPort))
        , verbose_(verbose)
        // Endpoint set depends on role:
        //   pub    -> one user writer   (announced via publications SEDP writer)
        //   sub    -> one user reader   (announced via subscriptions SEDP writer)
        //   pubsub -> both, so it can send AND receive on the same topic.
        // EntityIds are deterministic per topic, so peers address us by the
        // same key we advertise.
    {
        if (role_ == "pub" || role_ == "pubsub") {
            myEndpoints_.push_back({sedpPublicationsWriterId(),
                                     userEntityForTopic(topic_, /*writer*/true),
                                     /*isWriter*/true});
        }
        if (role_ == "sub" || role_ == "pubsub") {
            myEndpoints_.push_back({sedpSubscriptionsWriterId(),
                                     userEntityForTopic(topic_, /*writer*/false),
                                     /*isWriter*/false});
        }
    }

    // Open sockets and spawn all worker threads. Returns false (and leaves
    // the node in a stopped state) if socket setup fails.
    bool start() {
        if (!openSockets()) return false;
        rxTx_  = std::thread([this]{ spdpTxTask(); });
        rxRx_  = std::thread([this]{ spdpRxTask(); });
        sedTx_ = std::thread([this]{ sedpTxTask(); });
        uxRx_  = std::thread([this]{ unicastRxTask(); });
        hbTx_  = std::thread([this]{ heartbeatTxTask(); });
        leaseTx_ = std::thread([this]{ leaseSweeperTask(); });

        {
            std::ostringstream os;
            os << "[node] role=" << role_ << " topic=" << topic_
               << " if=" << ifaceIp_ << " unicast=" << dataPort_ << " guid="
               << guidPrefixToString(myPrefix_.prefix);
            event_(os.str());
        }
        vlog("[node] ready. "
             << (role_ == "pub" || role_ == "pubsub" ? "Type lines to publish to "
                                 : "Listening on ")
             << topic_ << (role_ == "pub" || role_ == "pubsub" ? " (Ctrl+D to stop)" : ""));
        return true;
    }

    // Signal worker threads to stop and join them. Safe to call once after
    // start(); idempotent (calling stop() twice is a no-op the second time).
    void stop() {
        running_ = false;
        if (rxTx_.joinable())    rxTx_.join();
        if (rxRx_.joinable())    rxRx_.join();
        if (sedTx_.joinable())   sedTx_.join();
        if (uxRx_.joinable())    uxRx_.join();
        if (hbTx_.joinable())    hbTx_.join();
        if (leaseTx_.joinable()) leaseTx_.join();
        closeAll();
    }

    // CLI convenience: start, then if this node owns a writer read stdin lines
    // and publish each; otherwise sleep until g_running flips (SIGINT). Blocks
    // until EOF or stop(). Returns 0 on clean exit, 1 on socket setup failure.
    int run() {
        if (!start()) return 1;

        if (role_ == "pub" || role_ == "pubsub") {
            // Wait briefly for at least one matched reader so the first stdin
            // line isn't dropped when stdin is piped (e.g. in the smoke test).
            // In an interactive session the human types slowly enough that
            // SEDP has already matched by the time the first line arrives.
            if (matchedReaders().empty()) {
                for (int i = 0; i < 50 && should_run_() && matchedReaders().empty(); ++i) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(100));
                }
            }
            // Push our SEDP writer endpoint once before stdin so peers we
            // recently discovered learn about us and can match.
            announceSedpToAllPeers();

            std::string line;
            while (should_run_() && std::getline(std::cin, line)) {
                if (line.empty()) continue;
                publish(line);
            }
        } else {
            while (should_run_()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
            }
        }
        vlog("\n[node] shutting down...");
        stop();
        return 0;
    }

    // Publish one chat line to every matched remote reader on our topic.
    // Returns true if sent to at least one reader; false if dropped (no
    // matched reader and either no peers discovered or the grace budget
    // elapsed without SEDP arriving).
    bool publish(const std::string& line) {
        std::vector<uint8_t> payload = buildTextPayload(line);
        uint32_t sn = userDataSeq_++;
        lastSentSN_ = sn;
        auto targets = matchedReaders();
        // Per-line grace period: a new peer may have been discovered via SPDP
        // mere milliseconds ago; its SEDP reader endpoint is in flight. If we
        // have peers but no matched reader yet, wait a short budget for SEDP
        // to land rather than dropping the message. If there are no peers at
        // all (no sub will ever appear) we drop immediately so a pub with no
        // subscribers doesn't stall one budget per line.
        if (targets.empty() && peersExist()) {
            for (int i = 0; i < 30 && should_run_() && targets.empty(); ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                targets = matchedReaders();
            }
        }
        if (targets.empty()) {
            vlog("[pub] no matched reader for " << topic_ << "; message dropped");
            return false;
        }
        const EntityId myWriter = userWriterEntity();
        for (const auto& t : targets) {
            auto pkt = buildDataPacket(myPrefix_, myWriter, t.second,
                                        sn, payload);
            if (sendto(uniFd_, pkt.data(), pkt.size(), 0,
                        reinterpret_cast<const sockaddr*>(&t.first),
                        sizeof(t.first)) < 0) {
                std::cerr << "[pub] sendto failed: " << std::strerror(errno)
                          << std::endl;
            }
        }
        {
            std::ostringstream os;
            os << "[pub] " << targets.size() << " reader(s) <- \"" << line << "\"";
            // Publisher's own send confirmation is always emitted (not
            // verbose-gated) so the CLI shows it by default and any registered
            // event callback sees it too.
            event_(os.str(), /*always=*/true);
        }
        return true;
    }

    // Register a callback invoked for each received chat message. The line is
    // already formatted as "[/topic] text" (or "[/topic @hh:ll] text" when
    // multiple publishers are writing to the topic). If no callback is set,
    // received chat is printed to stdout.
    void set_on_message(std::function<void(const std::string&)> cb) {
        on_message_ = std::move(cb);
    }

    // Register a callback invoked for verbose discovery/SEDP/liveness chatter
    // and publisher send confirmations. The callback fires whenever registered
    // regardless of `verbose` — set `verbose=true` at construction to also get
    // the lines printed to stdout when no callback is registered (the CLI
    // default behavior).
    void set_on_event(std::function<void(const std::string&)> cb) {
        on_event_ = std::move(cb);
    }

private:
    // One user endpoint we own. `sedpWriter` is the built-in SEDP writer this
    // endpoint is announced through (publications or subscriptions). `isWriter`
    // distinguishes a publishing writer from a subscribing reader.
    struct OwnedEndpoint {
        EntityId sedpWriter;
        EntityId userEndpoint;
        bool     isWriter;
    };

    std::string ifaceIp_;
    uint16_t    dataPort_;
    std::string role_;
    std::string topic_;
    GuidPrefix  myPrefix_;
    bool        verbose_;
    int         mcastFd_ = -1;
    int         uniFd_   = -1;
    std::atomic<bool> running_{true};
    std::thread rxTx_, rxRx_, sedTx_, uxRx_, hbTx_, leaseTx_;
    std::function<void(const std::string&)> on_message_;
    std::function<void(const std::string&)> on_event_;
    std::mutex  peersMtx_;
    std::map<PeerKey, Peer> peers_;
    uint32_t    spdpSeq_ = 1;
    std::vector<OwnedEndpoint> myEndpoints_;  // declared by role: pub -> {writer}; sub -> {reader}; pubsub -> both
    uint32_t    sedpSeq_ = 1;
    uint32_t    userDataSeq_ = 1;
    uint32_t    lastSentSN_ = 0;     // highest user DATA seq number we've sent
    uint32_t    hbCount_ = 0;       // monotonically increasing HB count
    static constexpr const char* kTypeName = "text";

    // Polled by every worker loop: stop() flips our private running_; SIGINT
    // flips the process-wide g_running. Either trips the loop.
    bool should_run_() const {
        return running_.load(std::memory_order_relaxed)
            && g_running.load(std::memory_order_relaxed);
    }

    // Emit a verbose/discovery log line. If on_event_ is registered, it always
    // receives the line (regardless of verbose_). Otherwise the line goes to
    // stdout iff verbose_ is on (or `always` is true, used for the publisher's
    // own send confirmation which the CLI prints unconditionally).
    void event_(const std::string& line, bool always = false) {
        if (on_event_) on_event_(line);
        else if (always || verbose_) std::cout << line << std::endl;
    }

    // Emit a received chat line. If on_message_ is registered, it gets the
    // formatted line; otherwise the line goes to stdout unconditionally (the
    // CLI's default for received messages, verbose-independent).
    void message_(const std::string& line) {
        if (on_message_) on_message_(line);
        else std::cout << line << std::endl;
    }

    bool hasWriter() const {
        for (const auto& e : myEndpoints_) if (e.isWriter) return true;
        return false;
    }
    bool hasReader() const {
        for (const auto& e : myEndpoints_) if (!e.isWriter) return true;
        return false;
    }
    EntityId userWriterEntity() const {
        for (const auto& e : myEndpoints_) if (e.isWriter) return e.userEndpoint;
        return EntityId{};
    }

    bool openSockets() {
        mcastFd_ = socket(AF_INET, SOCK_DGRAM, 0);
        uniFd_   = socket(AF_INET, SOCK_DGRAM, 0);
        if (mcastFd_ < 0 || uniFd_ < 0) {
            std::cerr << "[node] socket() failed" << std::endl;
            return false;
        }

        int reuse = 1;
        setsockopt(mcastFd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        setsockopt(mcastFd_, SOL_SOCKET, SO_REUSEPORT, &reuse, sizeof(reuse));
        setsockopt(uniFd_,   SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

        // Multicast socket: bind 7400, join group on iface, set outbound iface,
        // disable loopback (we self-filter by GuidPrefix anyway, but this cuts noise).
        sockaddr_in mbind{};
        mbind.sin_family = AF_INET;
        mbind.sin_port   = htons(SPDP_PORT);
        mbind.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(mcastFd_, reinterpret_cast<sockaddr*>(&mbind), sizeof(mbind)) < 0) {
            std::cerr << "[node] multicast bind :" << SPDP_PORT << " failed: "
                      << std::strerror(errno) << std::endl;
            return false;
        }

        ip_mreq mreq{};
        mreq.imr_multiaddr.s_addr = inet_addr(SPDP_GROUP);
        mreq.imr_interface.s_addr = inet_addr(ifaceIp_.c_str());
        if (setsockopt(mcastFd_, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) < 0) {
            std::cerr << "[node] IP_ADD_MEMBERSHIP failed: " << std::strerror(errno) << std::endl;
            return false;
        }

        uint32_t ifaceN = inet_addr(ifaceIp_.c_str());
        setsockopt(mcastFd_, IPPROTO_IP, IP_MULTICAST_IF, &ifaceN, sizeof(ifaceN));
        // IP_MULTICAST_LOOP must stay enabled: in loopback test mode both
        // participants share the host, so peer-to-peer multicast is delivered
        // through the loopback path. We self-filter our own announcements by
        // GuidPrefix instead.
        char loop = 1;
        setsockopt(mcastFd_, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));

        timeval tv{1, 0};
        setsockopt(mcastFd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        // Unicast data socket. If dataPort_ is 0 the OS assigns a free port, which
        // lets multiple nodes of the same role coexist on a host; we read
        // back the assigned port and propagate it into dataPort_ + myPrefix_
        // so SPDP/SEDP advertise the real endpoint.
        sockaddr_in ubind{};
        ubind.sin_family = AF_INET;
        ubind.sin_port  = htons(dataPort_);
        ubind.sin_addr.s_addr = htonl(INADDR_ANY);
        if (bind(uniFd_, reinterpret_cast<sockaddr*>(&ubind), sizeof(ubind)) < 0) {
            std::cerr << "[node] unicast bind :" << dataPort_ << " failed: "
                      << std::strerror(errno) << std::endl;
            return false;
        }
        if (dataPort_ == 0) {
            sockaddr_in actual{};
            socklen_t al = sizeof(actual);
            if (getsockname(uniFd_, reinterpret_cast<sockaddr*>(&actual), &al) < 0) {
                std::cerr << "[node] getsockname failed: " << std::strerror(errno)
                          << std::endl;
                return false;
            }
            dataPort_  = ntohs(actual.sin_port);
            myPrefix_ = makeGuidPrefix(dataPort_);
        }
        setsockopt(uniFd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        return true;
    }

    void closeAll() {
        if (mcastFd_ >= 0) close(mcastFd_);
        if (uniFd_   >= 0) close(uniFd_);
    }

    // Build the parameter-list payload for an SPDP DATA submessage.
    std::vector<uint8_t> buildSpdpPayload() {
        std::vector<uint8_t> buf;
        uint8_t encap[4] = {0x00, 0x03, 0x00, 0x00}; // PL_CDR_LE
        buf.insert(buf.end(), encap, encap + 4);

        ProtocolVersion version;
        appendParameter(buf, PID_PROTOCOL_VERSION, &version, sizeof(version));

        VendorId vendor;
        appendParameter(buf, PID_VENDORID, &vendor, sizeof(vendor));

        uint8_t fullGuid[16];
        std::memcpy(fullGuid, myPrefix_.prefix, 12);
        EntityId pe = participantEntity();
        std::memcpy(fullGuid + 12, &pe, 4);
        appendParameter(buf, PID_PARTICIPANT_GUID, fullGuid, 16);

        // Lease duration: tell peers "consider me gone if you don't hear
        // from me within this window". Defaults to SPDP_LEASE_SECONDS.
        Duration_t lease{SPDP_LEASE_SECONDS, 0};
        appendParameter(buf, PID_PARTICIPANT_LEASE_DURATION, &lease, sizeof(lease));

        Locator loc = makeUdpV4Locator(ifaceIp_, dataPort_);
        appendParameter(buf, PID_DEFAULT_UNICAST_LOCATOR, &loc, sizeof(loc));

        ParameterHeader sentinel{PID_SENTINEL, 0};
        const uint8_t* s = reinterpret_cast<const uint8_t*>(&sentinel);
        buf.insert(buf.end(), s, s + sizeof(ParameterHeader));
        return buf;
    }

    // Build the parameter-list payload for an SEDP DATA submessage announcing
// one of our own user endpoints.
std::vector<uint8_t> buildSedpPayload(const OwnedEndpoint& ep) {
    std::vector<uint8_t> buf;
    uint8_t encap[4] = {0x00, 0x03, 0x00, 0x00}; // PL_CDR_LE
    buf.insert(buf.end(), encap, encap + 4);

    uint8_t fullGuid[16];
    std::memcpy(fullGuid, myPrefix_.prefix, 12);
    std::memcpy(fullGuid + 12, &ep.userEndpoint, 4);
    appendParameter(buf, PID_ENDPOINT_GUID, fullGuid, 16);

    appendStringParameter(buf, PID_TOPIC_NAME, topic_);
    appendStringParameter(buf, PID_TYPE_NAME,  kTypeName);

    ReliabilityQosPolicy rel;
    appendParameter(buf, PID_RELIABILITY, &rel, sizeof(rel));
    DurabilityQosPolicy dur;
    appendParameter(buf, PID_DURABILITY, &dur, sizeof(dur));
    OwnershipQosPolicy own;
    appendParameter(buf, PID_OWNERSHIP, &own, sizeof(own));

    ParameterHeader sentinel{PID_SENTINEL, 0};
    const uint8_t* s = reinterpret_cast<const uint8_t*>(&sentinel);
    buf.insert(buf.end(), s, s + sizeof(ParameterHeader));
    return buf;
}

// Send all our endpoint announcements to a single peer locator.
void sendSedpTo(const Locator& dst) {
    sockaddr_in sa = sockaddrFromLocator(dst);
    for (const auto& ep : myEndpoints_) {
        std::vector<uint8_t> payload = buildSedpPayload(ep);
        auto pkt = buildDataPacket(myPrefix_, ep.sedpWriter,
                                   unknownReader(), sedpSeq_++, payload);
        sendto(uniFd_, pkt.data(), pkt.size(), 0,
               reinterpret_cast<const sockaddr*>(&sa), sizeof(sa));
    }
}

// Send every endpoint announcement to every peer with a known locator (used
// as a "send our endpoints now" hook, independent of the 5 s periodic retransmit).
void announceSedpToAllPeers() {
    std::vector<sockaddr_in> dsts;
    {
        std::lock_guard<std::mutex> lk(peersMtx_);
        dsts.reserve(peers_.size());
        for (auto& kv : peers_) {
            if (kv.second.locator.port != 0) {
                dsts.push_back(sockaddrFromLocator(kv.second.locator));
            }
        }
    }
    if (dsts.empty()) return;
    for (const auto& ep : myEndpoints_) {
        std::vector<uint8_t> payload = buildSedpPayload(ep);
        auto pkt = buildDataPacket(myPrefix_, ep.sedpWriter,
                                   unknownReader(), sedpSeq_++, payload);
        for (const auto& dst : dsts) {
            sendto(uniFd_, pkt.data(), pkt.size(), 0,
                   reinterpret_cast<const sockaddr*>(&dst), sizeof(dst));
        }
    }
}

void sedpTxTask() {
    while (should_run_()) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        if (!should_run_()) break;
        announceSedpToAllPeers();
    }
}

// Send one SPDP participant announcement to the multicast group. Used by the
// periodic tx task and, crucially, also by the SPDP rx task when a freshly
// discovered peer appears — so the new peer learns about us within ~ms rather
// than having to wait up to 5 s for our next scheduled multicast announcement.
// This closes the discovery race where a new sub joins and the existing pubsub
// drops the first stdin line because the sub hasn't sent its SEDP reader
// endpoint back yet (it couldn't react to us until it received our SPDP).
void sendSpdpOnce() {
    sockaddr_in dst{};
    dst.sin_family = AF_INET;
    dst.sin_port   = htons(SPDP_PORT);
    dst.sin_addr.s_addr = inet_addr(SPDP_GROUP);
    std::vector<uint8_t> payload = buildSpdpPayload();
    auto pkt = buildDataPacket(myPrefix_, spdpParticipantWriter(),
                               unknownReader(), spdpSeq_++, payload);
    sendto(mcastFd_, pkt.data(), pkt.size(), 0,
           reinterpret_cast<sockaddr*>(&dst), sizeof(dst));
}

void spdpTxTask() {
    sendSpdpOnce();
    while (should_run_()) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        if (!should_run_()) break;
        sendSpdpOnce();
    }
}

// Periodic lease sweeper: walks the peer table and removes entries whose
// `lastSeen + leaseSeconds` has elapsed. For each removed peer emits a
// `- peer left <guid>` event line so a Python UI can print a leave
// notification and decrement its participant count.
//
// Cadence: every 5 s. A peer is removed within ~5..(lease+5)s of going
// silent — bounded by the next sweep after the lease elapses.
void leaseSweeperTask() {
    while (should_run_()) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        if (!should_run_()) break;
        auto now = std::chrono::steady_clock::now();
        std::vector<PeerKey> expired;
        {
            std::lock_guard<std::mutex> lk(peersMtx_);
            for (auto it = peers_.begin(); it != peers_.end(); ) {
                auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                    now - it->second.lastSeen).count();
                if (elapsed > it->second.leaseSeconds) {
                    expired.push_back(it->first);
                    it = peers_.erase(it);
                } else {
                    ++it;
                }
            }
        }
        for (const auto& k : expired) {
            std::ostringstream os;
            os << "- peer left " << guidPrefixToString(k.bytes.data());
            event_(os.str());
        }
        // No re-announcement to peers after a removal: removed peers are by
        // definition gone, so there's no one to push our SEDP to. New peers
        // arriving later re-trigger sendSpdpOnce() + sendSedpTo() via
        // spdpRxTask's new-peer path.
    }
}

    void spdpRxTask() {
        std::vector<uint8_t> buf(2048);
        while (should_run_()) {
            sockaddr_in from{};
            socklen_t fl = sizeof(from);
            ssize_t n = recvfrom(mcastFd_, buf.data(), buf.size(), 0,
                                 reinterpret_cast<sockaddr*>(&from), &fl);
            if (n <= 0) continue;

            ParsedSpdp parsed;
            if (!parseSpdpPacket(buf.data(), static_cast<size_t>(n), parsed)) continue;
            if (!parsed.isSpdp) continue;

            // Drop our own announcements (shouldn't arrive with loop=0, but be safe).
            if (std::memcmp(parsed.writerGuidPrefix, myPrefix_.prefix, 12) == 0) continue;

            PeerKey key;
            std::memcpy(key.bytes.data(), parsed.writerGuidPrefix, 12);

            Peer peer{};
            std::memcpy(peer.prefix.prefix, parsed.writerGuidPrefix, 12);
            peer.lastSeen = std::chrono::steady_clock::now();

            // Extract advertised unicast locator + lease duration, if present.
            for (const auto& p : parsed.parameters) {
                if (p.id == PID_DEFAULT_UNICAST_LOCATOR && p.value.size() >= sizeof(Locator)) {
                    std::memcpy(&peer.locator, p.value.data(), sizeof(Locator));
                } else if (p.id == PID_PARTICIPANT_LEASE_DURATION
                           && p.value.size() >= sizeof(Duration_t)) {
                    Duration_t d;
                    std::memcpy(&d, p.value.data(), sizeof(Duration_t));
                    if (d.seconds > 0) peer.leaseSeconds = d.seconds;
                    // negative = RTPS "infinite"; keep our default (no expiry
                    // for that peer) — but the demo never emits infinite.
                }
            }

            bool isNew = false;
            Locator peerLoc{};
            {
                std::lock_guard<std::mutex> lk(peersMtx_);
                auto it = peers_.find(key);
                if (it == peers_.end()) {
                    isNew = true;
                    peers_.emplace(key, peer);
                    peerLoc = peer.locator;
                } else {
                    it->second.lastSeen = peer.lastSeen;
                    it->second.locator  = peer.locator;
                    if (peer.leaseSeconds != SPDP_LEASE_SECONDS)
                        it->second.leaseSeconds = peer.leaseSeconds;
                }
            }

            char ip[INET_ADDRSTRLEN] = "?";
            ipv4FromLocator(peer.locator, ip);
            {
                std::ostringstream os;
                os << "[peer] guid=" << guidPrefixToString(key.bytes.data())
                   << " unicast=" << ip << ":" << peer.locator.port
                   << (isNew ? " (NEW)" : "");
                event_(os.str());
            }

            // On new peer: aggressively accelerate discovery of *us* by the
            // peer. Two immediate actions:
            //   (a) re-announce SPDP right now — otherwise the peer has to wait
            //       up to 5 s for our next scheduled multicast, which is the
            //       window during which a published line would be dropped for
            //       "no matched reader".
            //   (b) eagerly push our SEDP endpoint(s) to the peer's locator so
            //       matching on the peer's side starts immediately too.
            if (isNew && peerLoc.port != 0) {
                sendSpdpOnce();
                sendSedpTo(peerLoc);
            }
        }
    }

    // Store (or replace) an endpoint learned via SEDP under the owning peer.
void upsertEndpoint(const GuidPrefix& ownerPrefix, const Locator& srcLocator,
                     const EndpointInfo& info) {
    PeerKey key;
    std::memcpy(key.bytes.data(), ownerPrefix.prefix, 12);
    std::lock_guard<std::mutex> lk(peersMtx_);
    auto it = peers_.find(key);
    if (it == peers_.end()) {
        // SPDP hasn't arrived yet (timing gap). Register a stub peer so the
        // endpoint isn't lost; when SPDP eventually arrives it updates the
        // locator from PID_DEFAULT_UNICAST_LOCATOR and the lastSeen timestamp.
        Peer stub{};
        std::memcpy(stub.prefix.prefix, ownerPrefix.prefix, 12);
        stub.locator = srcLocator;
        stub.lastSeen = std::chrono::steady_clock::now();
        stub.endpoints.push_back(info);
        peers_.emplace(key, stub);
        return;
    }
    it->second.lastSeen = std::chrono::steady_clock::now();
    if (it->second.locator.port == 0) it->second.locator = srcLocator;
    auto& eps = it->second.endpoints;
    for (auto& e : eps) {
        if (std::memcmp(&e.endpoint, &info.endpoint, 4) == 0) {
            e = info; // replace in case the peer re-announced with changed metadata
            return;
        }
    }
    eps.push_back(info);
}

// Build a UDPv4 Locator from a unicast sockaddr_in source.
Locator locatorFromSockaddr(const sockaddr_in& sa) {
    Locator loc;
    loc.kind = LOCATOR_KIND_UDPv4;
    loc.port = ntohs(sa.sin_port);
    std::memcpy(loc.address + 12, &sa.sin_addr.s_addr, 4);
    return loc;
}

void handleSedpData(const uint8_t* buf, size_t len,
                    const sockaddr_in& from,
                    bool remoteIsWriter) {
    ParsedDataSubmessage d;
    if (!parseDataSubmessage(buf, len, d)) return;

    std::vector<ParsedParameter> params;
    if (!parseParameterList(d.payload, d.payloadLen, params)) return;

    GuidPrefix owner;
    std::memcpy(owner.prefix, d.writerGuidPrefix, 12);

    // Drop our own SEDP announcements so we don't register and later send
    // user DATA to our own reader (relevant for pubsub, which has both a
    // writer and a reader on the same topic).
    if (std::memcmp(owner.prefix, myPrefix_.prefix, 12) == 0) return;

    EndpointInfo info{};
    info.isWriter = remoteIsWriter;
    bool haveEndpoint = false, haveTopic = false;
    for (const auto& p : params) {
        switch (p.id) {
            case PID_ENDPOINT_GUID:
                if (p.value.size() >= 16) {
                    // The participant prefix inside must match the packet's; we
                    // trust the writerGuidPrefix from the RTPS header for ownership
                    // and take only the trailing EntityId as the endpoint id.
                    std::memcpy(&info.endpoint, p.value.data() + 12, 4);
                    haveEndpoint = true;
                }
                break;
            case PID_TOPIC_NAME:
                if (extractStringParam(p.value, info.topic)) haveTopic = true;
                break;
            case PID_TYPE_NAME:
                extractStringParam(p.value, info.typeName);
                break;
            case PID_RELIABILITY:
                if (p.value.size() >= sizeof(ReliabilityQosPolicy))
                    std::memcpy(&info.reliability, p.value.data(), sizeof(ReliabilityQosPolicy));
                break;
            case PID_DURABILITY:
                if (p.value.size() >= sizeof(DurabilityQosPolicy))
                    std::memcpy(&info.durability, p.value.data(), sizeof(DurabilityQosPolicy));
                break;
            case PID_OWNERSHIP:
                if (p.value.size() >= sizeof(OwnershipQosPolicy))
                    std::memcpy(&info.ownership, p.value.data(), sizeof(OwnershipQosPolicy));
                break;
            default: break;
        }
    }

    if (!haveEndpoint || !haveTopic) {
        vlog("[sedp] incomplete endpoint announcement ignored");
        return;
    }

    upsertEndpoint(owner, locatorFromSockaddr(from), info);

    if (verbose_ || on_event_) {
        std::ostringstream os;
        os << "[sedp] " << (info.isWriter ? "writer" : "reader")
           << " endpoint " << info.topic << " type='" << info.typeName
           << "' from peer guid=" << guidPrefixToString(owner.prefix);
        event_(os.str());
    }
}

// Find all remote readers we registered for our topic. Returns (locator, readerId) pairs.
std::vector<std::pair<sockaddr_in, EntityId>> matchedReaders() {
    std::vector<std::pair<sockaddr_in, EntityId>> out;
    std::lock_guard<std::mutex> lk(peersMtx_);
    for (auto& kv : peers_) {
        if (kv.second.locator.port == 0) continue;
        for (const auto& e : kv.second.endpoints) {
            if (!e.isWriter && e.topic == topic_) {
                out.emplace_back(sockaddrFromLocator(kv.second.locator), e.endpoint);
            }
        }
    }
    return out;
}

// True if we know about at least one remote peer (regardless of endpoints).
// Used by publish() to distinguish "no sub in the system at all"
// (drop immediately) from "peer just discovered, its endpoint SEDP hasn't
// come back yet" (wait briefly — see publish()).
bool peersExist() {
    std::lock_guard<std::mutex> lk(peersMtx_);
    return !peers_.empty();
}

// Periodic best-effort HEARTBEAT for our user writer (pub and pubsub) to all
// matched readers, advertising the [firstSN, lastSN] range published so far.
// No ACKNACK is expected; this is just liveness keep-alive signalling (and a
// small demonstration of the HEARTBEAT submessage).
void heartbeatTxTask() {
    if (!hasWriter()) return;       // pure subscribers have nothing to signal
    while (should_run_()) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        if (!should_run_()) break;
        auto targets = matchedReaders();
        if (targets.empty()) continue;
        SequenceNumber firstSN; firstSN.low = 1;
        SequenceNumber lastSN;  lastSN.low  = lastSentSN_;
        uint32_t count = ++hbCount_;
        const EntityId myWriter = userWriterEntity();
        for (const auto& t : targets) {
            auto pkt = buildHeartbeatPacket(myPrefix_, myWriter, t.second,
                                             firstSN, lastSN, count);
            sendto(uniFd_, pkt.data(), pkt.size(), 0,
                   reinterpret_cast<const sockaddr*>(&t.first), sizeof(t.first));
        }
    }
}

// Look up the topic for a remote user writer by matching its EntityId against
// the endpoints we learned via SEDP. Returns the topic string, or empty if
// the writer is unknown.
std::string topicForWriter(const uint8_t writerGuidPrefix[12],
                           const EntityId& writerEntity) {
    std::lock_guard<std::mutex> lk(peersMtx_);
    for (auto& kv : peers_) {
        if (std::memcmp(kv.first.bytes.data(), writerGuidPrefix, 12) != 0) continue;
        for (const auto& e : kv.second.endpoints) {
            if (e.isWriter && std::memcmp(&e.endpoint, &writerEntity, 4) == 0) {
                return e.topic;
            }
        }
    }
    return {};
}

// How many publishers are writing to `topic` in the system: remote writers
// we learned via SEDP plus ourselves if we own a writer on this topic. Used
// to decide whether received messages need a sender id prefix.
size_t countWritersForTopic(const std::string& topic) {
    size_t n = 0;
    {
        std::lock_guard<std::mutex> lk(peersMtx_);
        for (auto& kv : peers_) {
            for (const auto& e : kv.second.endpoints) {
                if (e.isWriter && e.topic == topic) ++n;
            }
        }
    }
    if (hasWriter()) ++n;   // count our own user writer too
    return n;
}

void unicastRxTask() {
    std::vector<uint8_t> buf(2048);
    while (should_run_()) {
        sockaddr_in from{};
        socklen_t fl = sizeof(from);
        ssize_t n = recvfrom(uniFd_, buf.data(), buf.size(), 0,
                             reinterpret_cast<sockaddr*>(&from), &fl);
        if (n <= 0) continue;

        // Dispatch by submessage id; SEDP/HB arrive as DATA / HEARTBEAT.
        if (n < static_cast<ssize_t>(sizeof(RtpsHeader) + sizeof(SubmessageHeader))) continue;
        //const RtpsHeader* rtpsH = reinterpret_cast<const RtpsHeader*>(buf.data());
        const SubmessageHeader* sh = reinterpret_cast<const SubmessageHeader*>(
            buf.data() + sizeof(RtpsHeader));

        if (sh->submessageId == 0x15) { // DATA
            const DataSubmessageHeader* dh = reinterpret_cast<const DataSubmessageHeader*>(
                buf.data() + sizeof(RtpsHeader) + sizeof(SubmessageHeader));
            const EntityId pubW = sedpPublicationsWriterId();
            const EntityId subW = sedpSubscriptionsWriterId();
            if (std::memcmp(&dh->writerId, &pubW, 4) == 0) {
                handleSedpData(buf.data(), static_cast<size_t>(n), from, /*remoteIsWriter*/true);
            } else if (std::memcmp(&dh->writerId, &subW, 4) == 0) {
                handleSedpData(buf.data(), static_cast<size_t>(n), from, /*remoteIsWriter*/false);
            } else {
                // User DATA: look up the writer's topic from our SEDP cache,
                // extract the text, and print it (sub role) or just log it.
                ParsedDataSubmessage d;
                if (!parseDataSubmessage(buf.data(), static_cast<size_t>(n), d)) continue;
                EntityId wEntity;
                std::memcpy(&wEntity, d.writerEntityId, 4);
                std::string topic = topicForWriter(d.writerGuidPrefix, wEntity);
                std::string text;
                bool ok = extractTextFromPayload(d.payload, d.payloadLen, text);
                if (hasReader()) {
                    if (topic.empty()) {
                        vlog("[sub] DATA received from unknown writer");
                    } else if (ok) {
                        // When more than one publisher is writing to this
                        // topic, prefix the message with a short sender id so
                        // the user can tell them apart.
                        std::ostringstream os;
                        if (countWritersForTopic(topic) > 1) {
                            os << "[" << topic << " @"
                               << guidPrefixToShort(d.writerGuidPrefix)
                               << "] " << text;
                        } else {
                            os << "[" << topic << "] " << text;
                        }
                        message_(os.str());
                    } else {
                        vlog("[" << topic << "] <unparseable payload "
                             << d.payloadLen << " bytes>");
                    }
                } else {
                    // Pure publisher receives a DATA: log briefly.
                    vlog("[pub] received DATA sn=" << d.sequenceNumberLow
                              << " (" << d.payloadLen << " bytes)");
                }
            }
        } else if (sh->submessageId == SUBMSG_ID_HEARTBEAT) {
            ParsedHeartbeat hb;
            if (!parseHeartbeatSubmessage(buf.data(), static_cast<size_t>(n), hb)) continue;
            EntityId wEntity;
            std::memcpy(&wEntity, hb.writerEntityId, 4);
            const RtpsHeader* rtpsH = reinterpret_cast<const RtpsHeader*>(buf.data());
            std::string topic = topicForWriter(rtpsH->guidPrefix.prefix, wEntity);
            if (verbose_ || on_event_) {
                std::ostringstream os;
                os << "[liveness] heartbeat for "
                   << (topic.empty() ? "<unknown>" : topic)
                   << " sn=[" << hb.firstSN.low << ".." << hb.lastSN.low
                   << "] count=" << hb.count << " from guid="
                   << guidPrefixToString(rtpsH->guidPrefix.prefix);
                event_(os.str());
            }
        } else {
            vlog("[unicast] " << n << " bytes (submsg id 0x"
                  << std::hex << static_cast<int>(sh->submessageId)
                  << std::dec << ": ignored)");
        }
    }
}
};

} // namespace rtps