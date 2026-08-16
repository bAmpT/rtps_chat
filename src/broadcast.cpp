#include <iostream>
#include <vector>
#include <cstring>
#include <cstdint>
#include <thread>
#include <chrono>

// Native Linux/POSIX Socket API Headers
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "rtps/rtps.hpp"

// --- MAIN SPDP BROADCASTER ---
int main(int argc, char* argv[]) {
    bool once = false;
    std::string ifaceIp = "127.0.0.1"; // Target loopback for local testing
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--once") {
            once = true;
        } else if (arg == "--if" && i + 1 < argc) {
            ifaceIp = argv[++i];
        } else {
            std::cerr << "Usage: " << argv[0] << " [--once] [--if <multicast-if-ip>]" << std::endl;
            return -1;
        }
    }

    // Set up standard UDP Multicast Socket
    int sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) {
        std::cerr << "Failed to allocate OS socket structure." << std::endl;
        return -1;
    }

    // Configure outbound interface for multicast traffic
    uint32_t interfaceAddr = inet_addr(ifaceIp.c_str());
    if (interfaceAddr == INADDR_NONE) {
        std::cerr << "Invalid interface IP: " << ifaceIp << std::endl;
        close(sockfd);
        return -1;
    }
    if (setsockopt(sockfd, IPPROTO_IP, IP_MULTICAST_IF, (char*)&interfaceAddr, sizeof(interfaceAddr)) < 0) {
        std::cerr << "Failed setting multicast network interface." << std::endl;
        close(sockfd);
        return -1;
    }

    // Target the standardized RTPS Discovery Endpoint
    sockaddr_in discoveryAddr{};
    discoveryAddr.sin_family = AF_INET;
    discoveryAddr.sin_port = htons(7400); // Standard RTPS Port for Domain 0 Multicast
    discoveryAddr.sin_addr.s_addr = inet_addr("239.255.0.1"); // Official SPDP Multicast Group

    uint32_t sequenceCounter = 1;
    if (once) {
        std::cout << "Sending one SPDP announcement packet (--once)..." << std::endl;
    } else {
        std::cout << "Starting SPDP discovery broadcast loop (Press Ctrl+C to stop)..." << std::endl;
    }

    do {
        // Step A: Dynamically construct the CDR Parameter Payload
        std::vector<uint8_t> parameterListBuffer;

        // Every Parameter List payload must start with a 4-byte encapsulation header (Encapsulation ID + Options)
        // 0x0003 means PL_CDR_LE (Parameter List Common Data Representation Little Endian)
        uint8_t encapsulationHeader[4] = {0x00, 0x03, 0x00, 0x00};
        parameterListBuffer.insert(parameterListBuffer.end(), encapsulationHeader, encapsulationHeader + 4);

        // Populate essential discovery identity tokens
        ProtocolVersion version;
        appendParameter(parameterListBuffer, PID_PROTOCOL_VERSION, &version, sizeof(version));

        VendorId vendor;
        appendParameter(parameterListBuffer, PID_VENDORID, &vendor, sizeof(vendor));

        // Aggregate GuidPrefix + EntityId into a full 16-byte Participant GUID
        uint8_t fullGuid[16];
        GuidPrefix defaultPrefix;
        EntityId participantEntity = {{0, 0, 0}, 0x01}; // 0x00000001 = ENTITYID_PARTICIPANT
        std::memcpy(fullGuid, &defaultPrefix, 12);
        std::memcpy(fullGuid + 12, &participantEntity, 4);
        appendParameter(parameterListBuffer, PID_PARTICIPANT_GUID, fullGuid, 16);

        // Append Sentinel to signal the end of this parameter profile
        ParameterHeader sentinel = {PID_SENTINEL, 0};
        const uint8_t* sPtr = reinterpret_cast<const uint8_t*>(&sentinel);
        parameterListBuffer.insert(parameterListBuffer.end(), sPtr, sPtr + sizeof(ParameterHeader));

        // Step B: Calculate Packet Header Bounds
        RtpsHeader rtpsHeader;

        SubmessageHeader subHeader;
        subHeader.submessageId = 0x15; // DATA submessage
        subHeader.flags = 0x05;        // Little Endian [Bit0=1], Serialized Data Present [Bit2=1]
        subHeader.submessageLength = sizeof(DataSubmessageHeader) + parameterListBuffer.size();

        DataSubmessageHeader dataHeader;
        dataHeader.writerSN.low = sequenceCounter++;

        // Step C: Flatten Layout structures onto a raw Byte Stream
        std::vector<uint8_t> packetBuffer;
        packetBuffer.resize(sizeof(RtpsHeader) + sizeof(SubmessageHeader) + sizeof(DataSubmessageHeader));

        uint8_t* ptr = packetBuffer.data();
        std::memcpy(ptr, &rtpsHeader, sizeof(RtpsHeader)); ptr += sizeof(RtpsHeader);
        std::memcpy(ptr, &subHeader, sizeof(SubmessageHeader)); ptr += sizeof(SubmessageHeader);
        std::memcpy(ptr, &dataHeader, sizeof(DataSubmessageHeader));

        // Append the parameter payload stream directly to the end of the packet
        packetBuffer.insert(packetBuffer.end(), parameterListBuffer.begin(), parameterListBuffer.end());

        // Step D: Broadcast packet to the network stack
        ssize_t bytesSent = sendto(sockfd, packetBuffer.data(), packetBuffer.size(), 0,
                                   (struct sockaddr*)&discoveryAddr, sizeof(discoveryAddr));

        if (bytesSent < 0) {
            std::cerr << "Network broadcast failed." << std::endl;
        } else {
            std::cout << "Sent SPDP Announcement Packet (" << bytesSent << " bytes). Sequence: "
                      << dataHeader.writerSN.low << std::endl;
        }

        if (once) break;

        // SPDP typically broadcasts every 30 seconds, but we speed it up here for active testing/validation
        std::this_thread::sleep_for(std::chrono::seconds(5));
    } while (true);

    close(sockfd);
    return 0;
}
