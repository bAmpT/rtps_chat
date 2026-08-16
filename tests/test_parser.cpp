// Unit tests for parseSpdpPacket. No sockets, no subprocesses.
// Builds a known-good SPDP byte buffer using the same wire structs the
// broadcaster uses, then asserts the parser extracts the right fields.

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

// Build a valid SPDP byte buffer. If overrideWriterId is non-null, the
// writerId is set to that value instead of the SPDP builtin (used by the
// "non-SPDP writer" test case).
std::vector<uint8_t> buildSpdpPacket(const EntityId* overrideWriterId) {
    std::vector<uint8_t> parameterListBuffer;
    uint8_t encapsulationHeader[4] = {0x00, 0x03, 0x00, 0x00};
    parameterListBuffer.insert(parameterListBuffer.end(),
                              encapsulationHeader, encapsulationHeader + 4);

    ProtocolVersion version;
    appendParameter(parameterListBuffer, PID_PROTOCOL_VERSION, &version, sizeof(version));

    VendorId vendor;
    appendParameter(parameterListBuffer, PID_VENDORID, &vendor, sizeof(vendor));

    uint8_t fullGuid[16];
    GuidPrefix defaultPrefix;
    EntityId participantEntity = {{0, 0, 0}, 0x01};
    std::memcpy(fullGuid, &defaultPrefix, 12);
    std::memcpy(fullGuid + 12, &participantEntity, 4);
    appendParameter(parameterListBuffer, PID_PARTICIPANT_GUID, fullGuid, 16);

    ParameterHeader sentinel = {PID_SENTINEL, 0};
    const uint8_t* sPtr = reinterpret_cast<const uint8_t*>(&sentinel);
    parameterListBuffer.insert(parameterListBuffer.end(), sPtr, sPtr + sizeof(ParameterHeader));

    RtpsHeader rtpsHeader;
    SubmessageHeader subHeader;
    subHeader.submessageId = 0x15;
    subHeader.flags = 0x05;
    subHeader.submessageLength = sizeof(DataSubmessageHeader) + parameterListBuffer.size();

    DataSubmessageHeader dataHeader;
    if (overrideWriterId) {
        dataHeader.writerId = *overrideWriterId;
    }

    std::vector<uint8_t> packetBuffer;
    packetBuffer.resize(sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(DataSubmessageHeader));
    uint8_t* ptr = packetBuffer.data();
    std::memcpy(ptr, &rtpsHeader, sizeof(RtpsHeader)); ptr += sizeof(RtpsHeader);
    std::memcpy(ptr, &subHeader, sizeof(SubmessageHeader)); ptr += sizeof(SubmessageHeader);
    std::memcpy(ptr, &dataHeader, sizeof(DataSubmessageHeader));
    packetBuffer.insert(packetBuffer.end(), parameterListBuffer.begin(), parameterListBuffer.end());

    return packetBuffer;
}

void test_happy_path() {
    std::vector<uint8_t> buf = buildSpdpPacket(nullptr);
    ParsedSpdp parsed;
    bool ok = parseSpdpPacket(buf.data(), buf.size(), parsed);
    EXPECT(ok, "happy path: parseSpdpPacket returned false");
    EXPECT(parsed.isSpdp, "happy path: isSpdp should be true");
    EXPECT(parsed.parameters.size() == 3, "happy path: expected 3 parameters (no sentinel)");

    if (parsed.parameters.size() == 3) {
        EXPECT(parsed.parameters[0].id == PID_PROTOCOL_VERSION, "happy path: param[0] should be PROTOCOL_VERSION");
        EXPECT(parsed.parameters[1].id == PID_VENDORID,          "happy path: param[1] should be VENDORID");
        EXPECT(parsed.parameters[2].id == PID_PARTICIPANT_GUID,  "happy path: param[2] should be PARTICIPANT_GUID");
    }

    EXPECT(parsed.writerGuidPrefix[0] == 1 && parsed.writerGuidPrefix[11] == 12,
           "happy path: writerGuidPrefix should match the default {1..12} bytes");
    EXPECT(parsed.writerEntityId[2] == 0x01 && parsed.writerEntityId[3] == 0xc2,
           "happy path: writerEntityId should be SPDP builtin (key[2]=0x01, kind=0xc2)");

    if (parsed.parameters.size() == 3) {
        // PARTICIPANT_GUID is 16 bytes, already 4-byte aligned, so its on-wire
        // length is also 16. PROTOCOL_VERSION and VENDORID are 2 bytes, padded
        // to 4 on the wire.
        EXPECT(parsed.parameters[0].value.size() == 4, "happy path: PROTOCOL_VERSION on-wire size is 4 (padded from 2)");
        EXPECT(parsed.parameters[1].value.size() == 4, "happy path: VENDORID on-wire size is 4 (padded from 2)");
        EXPECT(parsed.parameters[2].value.size() == 16, "happy path: PARTICIPANT_GUID size is 16");
    }
}

void test_too_short() {
    std::vector<uint8_t> buf(4, 0xFF);
    ParsedSpdp parsed;
    bool ok = parseSpdpPacket(buf.data(), buf.size(), parsed);
    EXPECT(!ok, "too short: parseSpdpPacket should return false");
}

void test_wrong_magic() {
    std::vector<uint8_t> buf = buildSpdpPacket(nullptr);
    // Corrupt the magic.
    std::memcpy(buf.data(), "XXXX", 4);
    ParsedSpdp parsed;
    bool ok = parseSpdpPacket(buf.data(), buf.size(), parsed);
    EXPECT(!ok, "wrong magic: parseSpdpPacket should return false");
}

void test_non_spdp_writer() {
    EntityId userWriter = {{0, 0, 0x05}, 0x07}; // arbitrary non-SPDP writer
    std::vector<uint8_t> buf = buildSpdpPacket(&userWriter);
    ParsedSpdp parsed;
    bool ok = parseSpdpPacket(buf.data(), buf.size(), parsed);
    EXPECT(ok, "non-SPDP writer: parseSpdpPacket should return true (valid RTPS+DATA)");
    EXPECT(!parsed.isSpdp, "non-SPDP writer: isSpdp should be false");
    EXPECT(parsed.writerEntityId[3] == 0x07, "non-SPDP writer: writerEntityId should be preserved");
}

} // namespace

int main() {
    test_happy_path();
    test_too_short();
    test_wrong_magic();
    test_non_spdp_writer();

    if (failures == 0) {
        std::cout << "All parser tests passed." << std::endl;
        return 0;
    }
    std::cerr << failures << " parser test(s) failed." << std::endl;
    return 1;
}
