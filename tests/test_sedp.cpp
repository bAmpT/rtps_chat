// Unit tests for the post-SPDP wire helpers in rtps.hpp:
//   buildDataPacket / parseDataSubmessage
//   buildHeartbeatPacket / parseHeartbeatSubmessage
//   buildTextPayload / extractTextFromPayload
// No sockets, no subprocesses.

#include "rtps/rtps.hpp"

#include <iostream>
#include <vector>
#include <cstring>

namespace {

int failures = 0;

#define EXPECT(cond, msg) do {                                                  \
    if (!(cond)) {                                                              \
        std::cerr << "FAIL: " << msg << " (line " << __LINE__ << ")" << std::endl; \
        ++failures;                                                             \
    }                                                                           \
} while (0)

GuidPrefix testPrefix() {
    GuidPrefix g;
    for (int i = 0; i < 12; ++i) g.prefix[i] = static_cast<uint8_t>(0xA0 + i);
    return g;
}

std::vector<uint8_t> buildSedpPayload() {
    std::vector<uint8_t> buf;
    uint8_t encap[4] = {0x00, 0x03, 0x00, 0x00}; // PL_CDR_LE
    buf.insert(buf.end(), encap, encap + 4);

    uint8_t endpoint[16];
    GuidPrefix gp = testPrefix();
    EntityId writer = sedpPublicationsWriterId();
    std::memcpy(endpoint, gp.prefix, 12);
    std::memcpy(endpoint + 12, &writer, 4);
    appendParameter(buf, PID_ENDPOINT_GUID, endpoint, 16);

    ReliabilityQosPolicy rel;
    appendParameter(buf, PID_RELIABILITY, &rel, sizeof(rel));

    DurabilityQosPolicy dur;
    appendParameter(buf, PID_DURABILITY, &dur, sizeof(dur));

    OwnershipQosPolicy own;
    appendParameter(buf, PID_OWNERSHIP, &own, sizeof(own));

    ParameterHeader sentinel = {PID_SENTINEL, 0};
    const uint8_t* s = reinterpret_cast<const uint8_t*>(&sentinel);
    buf.insert(buf.end(), s, s + sizeof(ParameterHeader));
    return buf;
}

void test_data_roundtrip_sedp() {
    GuidPrefix gp = testPrefix();
    EntityId writer = sedpPublicationsWriterId();
    EntityId reader = {{0, 0, 0}, 0x00};
    std::vector<uint8_t> payload = buildSedpPayload();
    std::vector<uint8_t> pkt = buildDataPacket(gp, writer, reader, 7, payload);

    ParsedDataSubmessage p;
    bool ok = parseDataSubmessage(pkt.data(), pkt.size(), p);
    EXPECT(ok, "sedp: parseDataSubmessage returned false");
    if (!ok) return;

    EXPECT(std::memcmp(p.writerGuidPrefix, gp.prefix, 12) == 0,
           "sedp: writerGuidPrefix mismatch");
    EXPECT(std::memcmp(p.writerEntityId, &writer, 4) == 0,
           "sedp: writerEntityId mismatch");
    EXPECT(p.sequenceNumberLow == 7, "sedp: sequenceNumberLow should be 7");
    EXPECT(p.payloadLen == payload.size(), "sedp: payloadLen mismatch");
    EXPECT(std::memcmp(p.payload, payload.data(), payload.size()) == 0,
           "sedp: payload bytes mismatch");

    // Walk the parameter list inside the parsed payload: we appended
    // ENDPOINT_GUID, RELIABILITY, DURABILITY, OWNERSHIP (4 params), then SENTINEL.
    std::vector<ParsedParameter> params;
    bool parsed = parseParameterList(p.payload, p.payloadLen, params);
    EXPECT(parsed, "sedp: parseParameterList returned false");
    if (parsed) {
        EXPECT(params.size() == 4, "sedp: expected 4 parameters (ENDPOINT_GUID+3 QoS)");
        if (params.size() == 4) {
            EXPECT(params[0].id == PID_ENDPOINT_GUID, "sedp: param[0] should be ENDPOINT_GUID");
            EXPECT(params[0].value.size() == 16, "sedp: ENDPOINT_GUID value is 16 bytes");
            EXPECT(params[1].id == PID_RELIABILITY, "sedp: param[1] should be RELIABILITY");
            EXPECT(params[2].id == PID_DURABILITY, "sedp: param[2] should be DURABILITY");
            EXPECT(params[3].id == PID_OWNERSHIP, "sedp: param[3] should be OWNERSHIP");
        }
    }
}

void test_data_roundtrip_user_text() {
    GuidPrefix gp = testPrefix();
    EntityId writer = {{0xCC, 0xDD, 0xEE}, 0x02}; // ad-hoc user writer id
    EntityId reader = {{0x11, 0x22, 0x33}, 0x07};
    std::string msg = "hello /chat from publisher!";
    std::vector<uint8_t> body = buildTextPayload(msg);
    std::vector<uint8_t> pkt = buildDataPacket(gp, writer, reader, 1, body);

    ParsedDataSubmessage p;
    bool ok = parseDataSubmessage(pkt.data(), pkt.size(), p);
    EXPECT(ok, "user: parseDataSubmessage returned false");
    if (!ok) return;

    EXPECT(p.sequenceNumberLow == 1, "user: sequenceNumberLow should be 1");
    EXPECT(std::memcmp(p.writerEntityId, &writer, 4) == 0,
           "user: writerEntityId mismatch");
    EXPECT(p.payloadLen == body.size(), "user: payloadLen mismatch");

    std::string text;
    bool extracted = extractTextFromPayload(p.payload, p.payloadLen, text);
    EXPECT(extracted, "user: extractTextFromPayload returned false");
    if (extracted) {
        EXPECT(text == msg, "user: extracted text mismatch");
    }
}

void test_heartbeat_roundtrip() {
    GuidPrefix gp = testPrefix();
    EntityId writer = {{0xCC, 0xDD, 0xEE}, 0x02};
    EntityId reader = {{0x11, 0x22, 0x33}, 0x07};
    SequenceNumber firstSN; firstSN.low = 1;
    SequenceNumber lastSN;  lastSN.low  = 5;

    std::vector<uint8_t> pkt = buildHeartbeatPacket(gp, writer, reader, firstSN, lastSN, 42);

    ParsedHeartbeat hb;
    bool ok = parseHeartbeatSubmessage(pkt.data(), pkt.size(), hb);
    EXPECT(ok, "hb: parseHeartbeatSubmessage returned false");
    if (!ok) return;

    EXPECT(std::memcmp(hb.writerEntityId, &writer, 4) == 0, "hb: writerEntityId mismatch");
    EXPECT(std::memcmp(hb.readerEntityId, &reader, 4) == 0, "hb: readerEntityId mismatch");
    EXPECT(hb.firstSN.low == 1 && hb.lastSN.low == 5, "hb: SN mismatch");
    EXPECT(hb.count == 42, "hb: count mismatch");

    // Verify the SubmessageHeader id is actually HEARTBEAT.
    const SubmessageHeader* sh = reinterpret_cast<const SubmessageHeader*>(
        pkt.data() + sizeof(RtpsHeader));
    EXPECT(sh->submessageId == SUBMSG_ID_HEARTBEAT, "hb: submessageId should be 0x07");
}

void test_data_too_short() {
    std::vector<uint8_t> buf(8, 0);
    ParsedDataSubmessage p;
    bool ok = parseDataSubmessage(buf.data(), buf.size(), p);
    EXPECT(!ok, "too-short: parseDataSubmessage should return false");
}

void test_heartbeat_too_short() {
    std::vector<uint8_t> buf(8, 0);
    ParsedHeartbeat hb;
    bool ok = parseHeartbeatSubmessage(buf.data(), buf.size(), hb);
    EXPECT(!ok, "too-short: parseHeartbeatSubmessage should return false");
}

} // namespace

int main() {
    test_data_roundtrip_sedp();
    test_data_roundtrip_user_text();
    test_heartbeat_roundtrip();
    test_data_too_short();
    test_heartbeat_too_short();

    if (failures == 0) {
        std::cout << "All SEDP/heartbeat tests passed." << std::endl;
        return 0;
    }
    std::cerr << failures << " SEDP/heartbeat test(s) failed." << std::endl;
    return 1;
}