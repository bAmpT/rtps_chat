#pragma once

#include <cstdint>
#include <cstddef>
#include <vector>
#include <cstring>

#pragma pack(push, 1)

struct ProtocolVersion {
    uint8_t major = 2;
    uint8_t minor = 4;
};

struct VendorId {
    uint8_t vendor[2] = {0x7F, 0x01};
};

struct GuidPrefix {
    uint8_t prefix[12] = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
};

struct RtpsHeader {
    char magic[4] = {'R', 'T', 'P', 'S'};
    ProtocolVersion version;
    VendorId vendorId;
    GuidPrefix guidPrefix;
};

struct SubmessageHeader {
    uint8_t submessageId;
    uint8_t flags;             // Bit0=1 (Little Endian), Bit2=1 (Data)
    uint16_t submessageLength;
};

struct EntityId {
    uint8_t entityKey[3];
    uint8_t entityKind;
};

struct SequenceNumber {
    int32_t high = 0;
    uint32_t low = 1;
};

// DDSI-RTPS Duration_t (§9.3.2): infinite = sec=-1, fraction=0xFFFFFFFF.
// Used as the value of PID_PARTICIPANT_LEASE_DURATION. The lease is the
// sender's promise: "if you don't hear from me within this window,
// consider me gone."
struct Duration_t {
    int32_t  seconds  = 0;
    uint32_t fraction = 0;
};

struct DataSubmessageHeader {
    uint16_t extraFlags = 0;
    uint16_t octetsToInlineQos = 16;
    EntityId readerId = {{0, 0, 0}, 0x00};      // 0x00 = ENTITYID_UNKNOWN
    EntityId writerId = {{0, 0, 0x01}, 0xc2};   // 0x000100c2 = ENTITYID_SPDP_BUILTIN_PARTICIPANT_WRITER
    SequenceNumber writerSN;
};

enum ParameterId : uint16_t {
    PID_PAD = 0x0000,
    PID_SENTINEL = 0x0001,
    PID_PROTOCOL_VERSION = 0x0015,
    PID_VENDORID = 0x0016,
    PID_PARTICIPANT_GUID = 0x0050,
    // PID values from DDSI-RTPS v2.3 §9.6.1 ("ParameterId"). These are the
    // standard wire values; both ends of this project share this header, so
    // the loopback demo is self-consistent regardless.
    PID_ENDPOINT_GUID = 0x005A,                 // SEDP endpoint identifier
    PID_PARTICIPANT_LEASE_DURATION = 0x0002,
    PID_TOPIC_NAME = 0x0005,
    PID_TYPE_NAME = 0x0007,
    PID_RELIABILITY = 0x001A,                   // ReliabilityQosPolicyKind
    PID_DURABILITY = 0x001D,                    // DurabilityQosPolicyKind
    PID_OWNERSHIP = 0x001F,                     // OwnershipQosPolicyKind
    PID_DEFAULT_UNICAST_LOCATOR = 0x002F        // where unicast DATA/SEDP/HB go
};

struct ParameterHeader {
    uint16_t parameterId;
    uint16_t length; // Length must be a multiple of 4 bytes
};

#pragma pack(pop)

inline void appendParameter(std::vector<uint8_t>& buffer, uint16_t id, const void* data, uint16_t length) {
    ParameterHeader header;
    header.parameterId = id;

    // CDR alignment padding to ensure 4-byte boundaries
    uint16_t paddedLength = (length + 3) & ~3;
    header.length = paddedLength;

    // Append Header
    const uint8_t* hPtr = reinterpret_cast<const uint8_t*>(&header);
    buffer.insert(buffer.end(), hPtr, hPtr + sizeof(ParameterHeader));

    // Append Data
    const uint8_t* dPtr = reinterpret_cast<const uint8_t*>(data);
    buffer.insert(buffer.end(), dPtr, dPtr + length);

    // Append zero padding bytes if needed
    if (paddedLength > length) {
        buffer.insert(buffer.end(), paddedLength - length, 0x00);
    }
}

struct ParsedParameter {
    ParameterId id;
    std::vector<uint8_t> value;
};

struct ParsedSpdp {
    bool isSpdp = false;
    uint8_t writerGuidPrefix[12] = {};
    uint8_t writerEntityId[4] = {};
    std::vector<ParsedParameter> parameters;
};

// Walk a PL_CDR(_LE) parameter list given a pointer to the start of the DATA
// submessage payload (the bytes that follow the DataSubmessageHeader) and its
// length. Skips the 4-byte encapsulation header and stores each non-sentinel
// parameter's unpadded payload bytes in `out`. Returns true on success.
inline bool parseParameterList(const uint8_t* payload, size_t len,
                                std::vector<ParsedParameter>& out) {
    if (len < 4) return false; // need the encapsulation header
    const uint8_t* paramPtr = payload + 4;
    const uint8_t* endPtr   = payload + len;
    while (paramPtr + sizeof(ParameterHeader) <= endPtr) {
        const ParameterHeader* pH = reinterpret_cast<const ParameterHeader*>(paramPtr);
        if (pH->parameterId == PID_SENTINEL) break;
        const uint8_t* dataPtr = paramPtr + sizeof(ParameterHeader);
        if (dataPtr + pH->length > endPtr) break;
        ParsedParameter p;
        p.id = static_cast<ParameterId>(pH->parameterId);
        p.value.assign(dataPtr, dataPtr + pH->length);
        out.push_back(std::move(p));
        paramPtr = dataPtr + pH->length;
    }
    return true;
}

// Parse a buffer as an RTPS packet containing a single DATA submessage.
// Returns true if the buffer was large enough and had a valid RTPS magic + DATA
// submessage. Sets out.isSpdp to true only if the writer is the SPDP built-in
// participant writer (entityKey[2]=0x01, entityKind=0xc2). Walks the CDR
// parameter list up to the PID_SENTINEL, storing each parameter's unpadded
// payload bytes in out.parameters.
inline bool parseSpdpPacket(const uint8_t* buf, size_t len, ParsedSpdp& out) {
    if (len < sizeof(RtpsHeader) + sizeof(SubmessageHeader)) return false;

    const RtpsHeader* header = reinterpret_cast<const RtpsHeader*>(buf);
    if (std::memcmp(header->magic, "RTPS", 4) != 0) return false;

    const uint8_t* submsgPtr = buf + sizeof(RtpsHeader);
    const SubmessageHeader* subHeader = reinterpret_cast<const SubmessageHeader*>(submsgPtr);
    if (subHeader->submessageId != 0x15) return false;

    if (len < sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(DataSubmessageHeader)) {
        return false;
    }

    const uint8_t* dataHeaderPtr = submsgPtr + sizeof(SubmessageHeader);
    const DataSubmessageHeader* dataHeader = reinterpret_cast<const DataSubmessageHeader*>(dataHeaderPtr);

    std::memcpy(out.writerGuidPrefix, header->guidPrefix.prefix, 12);
    std::memcpy(out.writerEntityId, &dataHeader->writerId, 4);

    const bool spdpWriter = (dataHeader->writerId.entityKey[2] == 0x01
                          && dataHeader->writerId.entityKind == 0xc2);

    if (!spdpWriter) {
        out.isSpdp = false;
        return true;
    }

    // Walk the CDR parameter list, skipping the 4-byte encapsulation header.
    const uint8_t* paramPtr = dataHeaderPtr + sizeof(DataSubmessageHeader) + 4;
    const uint8_t* endPtr = submsgPtr + sizeof(SubmessageHeader) + subHeader->submessageLength;

    while (paramPtr + sizeof(ParameterHeader) <= endPtr) {
        const ParameterHeader* pHeader = reinterpret_cast<const ParameterHeader*>(paramPtr);

        if (pHeader->parameterId == PID_SENTINEL) break;

        const uint8_t* payloadPtr = paramPtr + sizeof(ParameterHeader);
        if (payloadPtr + pHeader->length > endPtr) break;

        ParsedParameter p;
        p.id = static_cast<ParameterId>(pHeader->parameterId);
        p.value.assign(payloadPtr, payloadPtr + pHeader->length);
        out.parameters.push_back(std::move(p));

        paramPtr = payloadPtr + pHeader->length;
    }

    out.isSpdp = true;
    return true;
}

// ---------------------------------------------------------------------------
// --- Post-SPDP wire structs & helpers (SEDP, user DATA, HEARTBEAT) ----------
// ---------------------------------------------------------------------------

// RTPS Locator. The standard 24-byte form: 4-byte kind, 4-byte port, 16-byte
// address. For UDPv4 (kind=1) only the last 4 bytes of `address` carry the
// IPv4 address; the first 12 are zero.
constexpr int32_t LOCATOR_KIND_UDPv4 = 1;

#pragma pack(push, 1)
struct Locator {
    int32_t  kind = LOCATOR_KIND_UDPv4;
    uint32_t port = 0;                 // host byte order at the API; byteswapped on the wire
    uint8_t  address[16] = {};         // UDPv4: bytes 12..15 = IPv4 in network order
};

// QoS policy structs as encoded inline in SEDP parameter lists. Each is a
// single uint32_t "kind" enum from the DDS spec.
struct ReliabilityQosPolicy { uint32_t kind = 1; }; // 1=BEST_EFFORT, 2=RELIABLE
struct DurabilityQosPolicy   { uint32_t kind = 0; }; // 0=VOLATILE, 1=TRANSIENT_LOCAL
struct OwnershipQosPolicy    { uint32_t kind = 0; }; // 0=SHARED, 1=EXCLUSIVE

// HEARTBEAT submessage body (follows a SubmessageHeader with id=0x07).
struct HeartbeatSubmessageHeader {
    EntityId       readerId;
    EntityId       writerId;
    SequenceNumber firstSN;
    SequenceNumber lastSN;
    uint32_t       count = 0;
};
#pragma pack(pop)

// Standard built-in SEDP writer entity IDs (entityKey[2] distinguishes them).
inline EntityId sedpPublicationsWriterId() {
    return EntityId{{0, 0, 0x02}, 0xc2}; // 0x000002c2
}
inline EntityId sedpSubscriptionsWriterId() {
    return EntityId{{0, 0, 0x03}, 0xc2}; // 0x000003c2
}
constexpr uint8_t SUBMSG_ID_HEARTBEAT = 0x07;

// Result of a generic DATA-submessage parse. `payload` / `payloadLen` point
// into the supplied buffer (no copy); for a serialized payload the first 4
// bytes are the CDR encapsulation header.
struct ParsedDataSubmessage {
    uint8_t writerGuidPrefix[12] = {};
    uint8_t writerEntityId[4] = {};
    uint8_t readerEntityId[4] = {};
    uint32_t sequenceNumberLow = 0;
    const uint8_t* payload = nullptr;
    size_t payloadLen = 0;
};

// Parse a DATA submessage (submessageId 0x15). Returns true if the buffer is a
// valid RTPS packet with a DATA submessage large enough to cover the header.
// `out.payload` points past the DataSubmessageHeader on success.
inline bool parseDataSubmessage(const uint8_t* buf, size_t len, ParsedDataSubmessage& out) {
    if (len < sizeof(RtpsHeader) + sizeof(SubmessageHeader)) return false;

    const RtpsHeader* header = reinterpret_cast<const RtpsHeader*>(buf);
    if (std::memcmp(header->magic, "RTPS", 4) != 0) return false;

    const uint8_t* submsgPtr = buf + sizeof(RtpsHeader);
    const SubmessageHeader* subHeader = reinterpret_cast<const SubmessageHeader*>(submsgPtr);
    if (subHeader->submessageId != 0x15) return false;
    if (len < sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(DataSubmessageHeader)) {
        return false;
    }

    const uint8_t* dataHeaderPtr = submsgPtr + sizeof(SubmessageHeader);
    const DataSubmessageHeader* dataHeader = reinterpret_cast<const DataSubmessageHeader*>(dataHeaderPtr);

    std::memcpy(out.writerGuidPrefix, header->guidPrefix.prefix, 12);
    std::memcpy(out.writerEntityId, &dataHeader->writerId, 4);
    std::memcpy(out.readerEntityId, &dataHeader->readerId, 4);
    out.sequenceNumberLow = dataHeader->writerSN.low;

    // Serialized payload begins immediately after the DataSubmessageHeader.
    const uint8_t* payloadPtr = dataHeaderPtr + sizeof(DataSubmessageHeader);
    size_t headerLen = sizeof(RtpsHeader) + sizeof(SubmessageHeader)
                       + sizeof(DataSubmessageHeader);
    if (len <= headerLen) {
        out.payload = nullptr;
        out.payloadLen = 0;
    } else {
        out.payload = payloadPtr;
        // Bound by submessageLength when it's set, else by the buffer end.
        if (subHeader->submessageLength != 0) {
            const uint8_t* endPtr = submsgPtr + sizeof(SubmessageHeader) + subHeader->submessageLength;
            size_t avail = (endPtr >= payloadPtr) ? static_cast<size_t>(endPtr - payloadPtr) : 0;
            out.payloadLen = (payloadPtr + avail <= buf + len) ? avail : (len - headerLen);
        } else {
            out.payloadLen = len - headerLen;
        }
    }
    return true;
}

// Result of a HEARTBEAT submessage parse.
struct ParsedHeartbeat {
    uint8_t writerEntityId[4] = {};
    uint8_t readerEntityId[4] = {};
    SequenceNumber firstSN;
    SequenceNumber lastSN;
    uint32_t count = 0;
};

// Parse a HEARTBEAT submessage (submessageId 0x07).
inline bool parseHeartbeatSubmessage(const uint8_t* buf, size_t len, ParsedHeartbeat& out) {
    size_t need = sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(HeartbeatSubmessageHeader);
    if (len < need) return false;

    const RtpsHeader* header = reinterpret_cast<const RtpsHeader*>(buf);
    if (std::memcmp(header->magic, "RTPS", 4) != 0) return false;

    const uint8_t* submsgPtr = buf + sizeof(RtpsHeader);
    const SubmessageHeader* subHeader = reinterpret_cast<const SubmessageHeader*>(submsgPtr);
    if (subHeader->submessageId != SUBMSG_ID_HEARTBEAT) return false;

    const HeartbeatSubmessageHeader* hb =
        reinterpret_cast<const HeartbeatSubmessageHeader*>(submsgPtr + sizeof(SubmessageHeader));
    std::memcpy(out.writerEntityId, &hb->writerId, 4);
    std::memcpy(out.readerEntityId, &hb->readerId, 4);
    out.firstSN = hb->firstSN;
    out.lastSN  = hb->lastSN;
    out.count   = hb->count;
    return true;
}

// Build a full RTPS DATA packet. `guidPrefix` is placed in the RTPS header;
// `writerId`/`readerId` and `seqLow` go into the DataSubmessageHeader; the
// supplied payload is appended verbatim (it must already include any CDR
// encapsulation header). flags bit0=LE, bit2=serialized payload present.
inline std::vector<uint8_t> buildDataPacket(const GuidPrefix& guidPrefix,
                                             const EntityId& writerId,
                                             const EntityId& readerId,
                                             uint32_t seqLow,
                                             const uint8_t* payload,
                                             size_t payloadLen) {
    RtpsHeader rtpsHeader;
    rtpsHeader.guidPrefix = guidPrefix;

    SubmessageHeader subHeader;
    subHeader.submessageId = 0x15;   // DATA
    subHeader.flags = 0x05;          // little-endian + serialized payload present
    subHeader.submessageLength = static_cast<uint16_t>(sizeof(DataSubmessageHeader) + payloadLen);

    DataSubmessageHeader dataHeader;
    dataHeader.readerId = readerId;
    dataHeader.writerId = writerId;
    dataHeader.writerSN.low = seqLow;

    std::vector<uint8_t> out;
    out.resize(sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(DataSubmessageHeader));
    uint8_t* p = out.data();
    std::memcpy(p, &rtpsHeader, sizeof(RtpsHeader));   p += sizeof(RtpsHeader);
    std::memcpy(p, &subHeader, sizeof(SubmessageHeader)); p += sizeof(SubmessageHeader);
    std::memcpy(p, &dataHeader, sizeof(DataSubmessageHeader));
    if (payloadLen > 0) {
        out.insert(out.end(), payload, payload + payloadLen);
    }
    return out;
}

inline std::vector<uint8_t> buildDataPacket(const GuidPrefix& guidPrefix,
                                             const EntityId& writerId,
                                             const EntityId& readerId,
                                             uint32_t seqLow,
                                             const std::vector<uint8_t>& payload) {
    return buildDataPacket(guidPrefix, writerId, readerId, seqLow,
                           payload.empty() ? nullptr : payload.data(), payload.size());
}

// Build a full RTPS HEARTBEAT packet (flags = little-endian, no Final bit).
inline std::vector<uint8_t> buildHeartbeatPacket(const GuidPrefix& guidPrefix,
                                                  const EntityId& writerId,
                                                  const EntityId& readerId,
                                                  const SequenceNumber& firstSN,
                                                  const SequenceNumber& lastSN,
                                                  uint32_t count) {
    RtpsHeader rtpsHeader;
    rtpsHeader.guidPrefix = guidPrefix;

    SubmessageHeader subHeader;
    subHeader.submessageId = SUBMSG_ID_HEARTBEAT;
    subHeader.flags = 0x01; // little-endian
    subHeader.submessageLength = static_cast<uint16_t>(sizeof(HeartbeatSubmessageHeader));

    HeartbeatSubmessageHeader hb;
    hb.readerId = readerId;
    hb.writerId = writerId;
    hb.firstSN = firstSN;
    hb.lastSN = lastSN;
    hb.count = count;

    std::vector<uint8_t> out;
    out.resize(sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(HeartbeatSubmessageHeader));
    uint8_t* p = out.data();
    std::memcpy(p, &rtpsHeader, sizeof(RtpsHeader));   p += sizeof(RtpsHeader);
    std::memcpy(p, &subHeader, sizeof(SubmessageHeader)); p += sizeof(SubmessageHeader);
    std::memcpy(p, &hb, sizeof(HeartbeatSubmessageHeader));
    return out;
}

// Convenience: build a user-data payload with a CDR_LE encapsulation header
// (0x00 0x01 0x00 0x00) followed by raw bytes (no length-prefixed CDR string;
// both ends of this project understand this ad-hoc framing).
inline std::vector<uint8_t> buildTextPayload(const std::string& text) {
    std::vector<uint8_t> out;
    uint8_t cdrHeader[4] = {0x00, 0x01, 0x00, 0x00};
    out.insert(out.end(), cdrHeader, cdrHeader + 4);
    out.insert(out.end(), reinterpret_cast<const uint8_t*>(text.data()),
               reinterpret_cast<const uint8_t*>(text.data()) + text.size());
    return out;
}

// Strip the 4-byte CDR encapsulation header and return the text payload.
// Returns false if the payload is too short for the encapsulation header.
inline bool extractTextFromPayload(const uint8_t* payload, size_t payloadLen,
                                   std::string& out) {
    if (payloadLen < 4) return false;
    out.assign(reinterpret_cast<const char*>(payload + 4), payloadLen - 4);
    return true;
}
