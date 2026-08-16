#include <iostream>
#include <vector>
#include <cstring>
#include <thread>
#include <chrono>
#include <atomic>

// Native Linux/POSIX Socket API Headers
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

#include "rtps/rtps.hpp"

std::atomic<bool> running(true);

// --- RECEIVER LOOP: PARSEN DER EINGEHENDEN RTPS-PAKETE ---
void receiverTask(const std::string& ifaceIp) {
    int recvFd = socket(AF_INET, SOCK_DGRAM, 0);
    if (recvFd < 0) return;

    // Erlaube die Wiederverwendung des Ports (wichtig, da mehrere Instanzen lauschen)
    int reuse = 1;
    setsockopt(recvFd, SOL_SOCKET, SO_REUSEADDR, (char*)&reuse, sizeof(reuse));

    sockaddr_in localAddr{};
    localAddr.sin_family = AF_INET;
    localAddr.sin_port = htons(7400); // SPDP Standard-Port
    localAddr.sin_addr.s_addr = INADDR_ANY;

    if (bind(recvFd, (struct sockaddr*)&localAddr, sizeof(localAddr)) < 0) {
        std::cerr << "[Receiver] Bind fehlgeschlagen." << std::endl;
        close(recvFd);
        return;
    }

    uint32_t interfaceAddr = inet_addr(ifaceIp.c_str());
    if (interfaceAddr == INADDR_NONE) {
        std::cerr << "[Receiver] Ungültige Interface-IP: " << ifaceIp << std::endl;
        close(recvFd);
        return;
    }

    // Dem Multicast-Verbund beitreten — muss dem IP_MULTICAST_IF des Senders
    // entsprechen, sonst werden	loopback-Pakete nicht zugestellt.
    ip_mreq mreq{};
    mreq.imr_multiaddr.s_addr = inet_addr("239.255.0.1");
    mreq.imr_interface.s_addr = interfaceAddr;
    if (setsockopt(recvFd, IPPROTO_IP, IP_ADD_MEMBERSHIP, (char*)&mreq, sizeof(mreq)) < 0) {
        std::cerr << "[Receiver] Multicast-Beitritt fehlgeschlagen." << std::endl;
        close(recvFd);
        return;
    }

    std::vector<uint8_t> recvBuffer(2048);
    std::cout << "[Receiver] Thread gestartet. Höre auf Multicast 239.255.0.1:7400..." << std::endl;

    while (running) {
        sockaddr_in from{};
        socklen_t fromLen = sizeof(from);

        // Timeout setzen, um atomare Schleifenvariable 'running' prüfen zu können
        struct timeval tv;
        tv.tv_sec = 1;
        tv.tv_usec = 0;
        setsockopt(recvFd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

        ssize_t bytesRead = recvfrom(recvFd, recvBuffer.data(), recvBuffer.size(), 0,
                                     (struct sockaddr*)&from, &fromLen);
        if (bytesRead <= 0) continue; // Timeout oder Fehler

        ParsedSpdp parsed;
        if (!parseSpdpPacket(recvBuffer.data(), static_cast<size_t>(bytesRead), parsed)) {
            continue; // Kein gültiges RTPS-Paket
        }

        if (parsed.isSpdp) {
            std::cout << "\n[Receiver] SPDP-Paket erkannt von IP: " << inet_ntoa(from.sin_addr) << std::endl;

            for (const auto& p : parsed.parameters) {
                if (p.id == PID_PARTICIPANT_GUID) {
                    std::cout << "  -> Parameter: Participant GUID gefunden ("
                              << p.value.size() << " Bytes)." << std::endl;
                    // Hier würde Ihr System den Teilnehmer in die interne Routing-Tabelle eintragen
                }
            }
        } else {
            std::cout << "[Receiver] DATA-Submessage von anderem Writer empfangen (nicht SPDP)." << std::endl;
        }
    }
    close(recvFd);
}

// --- MAIN SENDER LOOP ---
int main(int argc, char* argv[]) {
    std::string ifaceIp = "127.0.0.1"; // Target loopback for local testing
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--if" && i + 1 < argc) {
            ifaceIp = argv[++i];
        } else {
            std::cerr << "Usage: " << argv[0] << " [--if <multicast-if-ip>]" << std::endl;
            return -1;
        }
    }

    // Starte den Receiver-Thread
    std::thread rxThread(receiverTask, ifaceIp);

    int sendFd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sendFd < 0) return -1;

    uint32_t interfaceAddr = inet_addr("127.0.0.1");
    setsockopt(sendFd, IPPROTO_IP, IP_MULTICAST_IF, (char*)&interfaceAddr, sizeof(interfaceAddr));

    sockaddr_in discoveryAddr{};
    discoveryAddr.sin_family = AF_INET;
    discoveryAddr.sin_port = htons(7400); 
    discoveryAddr.sin_addr.s_addr = inet_addr("239.255.0.1");

    uint32_t sequenceCounter = 1;

    while (running) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
    // Beenden der Threads herbeiführen
    std::cout << "\nBeende Applikation..." << std::endl;
    running = false;
    rxThread.join();
    close(sendFd);
    return 0;
}

// --- ARCHITEKTUR FÜR SEDP (ENDPOINT DISCOVERY) ---
// Sobald SPDP abgeschlossen ist, senden sich Teilnehmer über diese IDs ihre Topics zu
#pragma pack(push, 1)
struct SedpBuiltinEndpoints {
    // Standard-IDs laut DDS-Spezifikation für die Registrierung von User-Pub/Subs
    EntityId sedp_writer_pub   = {{0, 0, 0x02}, 0xc2}; // 0x000002c2
    EntityId sedp_reader_pub   = {{0, 0, 0x02}, 0xc7}; // 0x000002c7
    EntityId sedp_writer_sub   = {{0, 0, 0x03}, 0xc2}; // 0x000003c2
    EntityId sedp_reader_sub   = {{0, 0, 0x03}, 0xc7}; // 0x000003c7
};
#pragma pack(pop)
