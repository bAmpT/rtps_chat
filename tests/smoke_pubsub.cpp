// End-to-end pub/sub smoke test: spawn a subscriber, give it time to
// start, then spawn a publisher with one stdin line and assert the
// subscriber prints the chat line within a budget.
//
// Usage: smoke_pubsub <node-path>

#include <iostream>
#include <string>
#include <vector>
#include <cstring>
#include <chrono>

#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <fcntl.h>
#include <errno.h>
#include <poll.h>

namespace {

constexpr const char* kMarker = "[/chat] hello";

// Read from fd until either `kMarker` is found, EOF is reached, or the
// `deadlineMs` budget (from this call's start) is exhausted.
std::string drainPipe(int fd, int deadlineMs) {
    std::string out;
    char buf[4096];
    auto start = std::chrono::steady_clock::now();
    while (true) {
        if (out.find(kMarker) != std::string::npos) break; // got it
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start).count();
        int remaining = deadlineMs - static_cast<int>(elapsed);
        if (remaining <= 0) break;

        pollfd pfd{fd, POLLIN, 0};
        int prc = ::poll(&pfd, 1, remaining);
        if (prc < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (prc == 0) break; // timed out
        if (pfd.revents & (POLLERR | POLLHUP)) {
            if (!(pfd.revents & POLLIN)) break;
        }
        ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, buf + n);
        } else if (n == 0) {
            break;
        } else if (errno == EINTR) {
            continue;
        } else {
            break;
        }
    }
    return out;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "usage: smoke_pubsub <node-path>" << std::endl;
        return 2;
    }
    const char* nodePath = argv[1];

    int pipefd[2];
    if (::pipe(pipefd) != 0) {
        std::cerr << "pipe() failed: " << std::strerror(errno) << std::endl;
        return 1;
    }

    // 1. Start the subscriber with its stdout piped.
    char subArg[]     = "sub";
    char topicArg[]   = "/chat";
    char ifFlag[]     = "--if";
    char ifVal[]      = "127.0.0.1";
    char* subArgv[] = { const_cast<char*>(nodePath),
                          ifFlag, ifVal,
                          subArg, topicArg, nullptr };
    pid_t subPid = ::fork();
    if (subPid < 0) {
        std::cerr << "fork() failed" << std::endl;
        return 1;
    }
    if (subPid == 0) {
        ::dup2(pipefd[1], STDOUT_FILENO);
        ::close(pipefd[1]);
        ::close(pipefd[0]);
        ::execv(nodePath, subArgv);
        std::cerr << "execv failed: " << std::strerror(errno) << std::endl;
        ::_exit(127);
    }
    ::close(pipefd[1]);

    // 2. Give the subscriber a moment to bind sockets + start SPDP tx.
    ::sleep(1);

    // 3. Start the publisher, feeding a single chat line on stdin. Write the
    //    line through a small pipe so the publisher's stdin EOF triggers it
    //    to exit cleanly after publishing.
    int pubStdin[2];
    if (::pipe(pubStdin) != 0) {
        std::cerr << "stdin pipe() failed" << std::endl;
        ::kill(subPid, SIGTERM);
        ::close(pipefd[0]);
        return 1;
    }

    char pubArg[]     = "pub";
    char* pubArgv[] = { const_cast<char*>(nodePath),
                          ifFlag, ifVal,
                          pubArg, topicArg, nullptr };
    pid_t pubPid = ::fork();
    if (pubPid < 0) {
        std::cerr << "fork() failed" << std::endl;
        ::kill(subPid, SIGTERM);
        ::close(pipefd[0]);
        return 1;
    }
    if (pubPid == 0) {
        ::dup2(pubStdin[0], STDIN_FILENO);
        // Publisher stdout inherits our stdout so ctest --output-on-failure can see it.
        ::close(pubStdin[0]);
        ::close(pubStdin[1]);
        ::close(pipefd[0]);
        ::execv(nodePath, pubArgv);
        std::cerr << "execv failed: " << std::strerror(errno) << std::endl;
        ::_exit(127);
    }
    ::close(pubStdin[0]);

    // Feed one chat line then close stdin to trigger EOF on the publisher side.
    const char* line = "hello from rtps_stuff\n";
    ssize_t lw = ::write(pubStdin[1], line, std::strlen(line));
    (void)lw;
    ::close(pubStdin[1]);

    // 4. Wait for the publisher to exit (it should exit on stdin EOF).
    int status = 0;
    ::waitpid(pubPid, &status, 0);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        std::cerr << "smoke_pubsub: publisher exited abnormally" << std::endl;
    }

    // 5. Give the subscriber a moment to receive + print the user DATA.
    ::sleep(2);

    // 6. Stop the subscriber.
    ::kill(subPid, SIGTERM);
    int status2 = 0;
    ::waitpid(subPid, &status2, 0);

    // 7. Drain the subscriber stdout and look for the marker.
    std::string captured = drainPipe(pipefd[0], 1500);
    ::close(pipefd[0]);

    int rc = 0;
    if (captured.find(kMarker) == std::string::npos) {
        std::cerr << "smoke_pubsub FAIL: did not see '" << kMarker
                  << "' in subscriber output." << std::endl;
        std::cerr << "----- subscriber stdout -----" << std::endl;
        std::cerr << captured << std::endl;
        std::cerr << "----- end -----" << std::endl;
        rc = 1;
    } else {
        std::cout << "smoke_pubsub PASS: subscriber received chat message."
                  << std::endl;
    }
    return rc;
}