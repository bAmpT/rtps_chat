// End-to-end smoke test: spawn the receiver, give it time to join the
// multicast group, then spawn the broadcaster with --once. Wait briefly for
// the receiver to print its SPDP-detection line, then SIGTERM the receiver
// and grep its captured stdout for the expected marker.
//
// Usage: smoke_spdp <receiver-path> <broadcaster-path>

#include <iostream>
#include <string>
#include <vector>
#include <cstring>

#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <signal.h>
#include <fcntl.h>
#include <errno.h>

namespace {

constexpr const char* kMarker = "[Receiver] SPDP-Paket erkannt";

// Read everything from fd into a string, blocking until EOF or error.
std::string drainPipe(int fd) {
    std::string out;
    char buf[4096];
    while (true) {
        ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, buf + n);
        } else if (n == 0) {
            break; // EOF
        } else if (errno == EINTR) {
            continue;
        } else {
            break; // error
        }
    }
    return out;
}

bool spawnChild(const char* path, char* const argv[], int stdoutFd, pid_t& outPid) {
    pid_t pid = ::fork();
    if (pid < 0) {
        std::cerr << "fork() failed: " << std::strerror(errno) << std::endl;
        return false;
    }
    if (pid == 0) {
        // Child: redirect stdout to the pipe, then exec.
        ::dup2(stdoutFd, STDOUT_FILENO);
        ::close(stdoutFd);
        ::execv(path, argv);
        // execv only returns on failure.
        std::cerr << "execv(" << path << ") failed: " << std::strerror(errno) << std::endl;
        ::_exit(127);
    }
    outPid = pid;
    return true;
}

} // namespace

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "usage: smoke_spdp <receiver-path> <broadcaster-path>" << std::endl;
        return 2;
    }
    const char* receiverPath = argv[1];
    const char* broadcasterPath = argv[2];

    int pipefd[2];
    if (::pipe(pipefd) != 0) {
        std::cerr << "pipe() failed: " << std::strerror(errno) << std::endl;
        return 1;
    }

    // 1. Start the receiver with its stdout piped.
    char* receiverArgv[] = { const_cast<char*>(receiverPath), nullptr };
    pid_t receiverPid = -1;
    if (!spawnChild(receiverPath, receiverArgv, pipefd[1], receiverPid)) {
        ::close(pipefd[0]);
        ::close(pipefd[1]);
        return 1;
    }
    // Parent does not write to the pipe.
    ::close(pipefd[1]);

    // 2. Give the receiver time to bind + join the multicast group.
    ::sleep(1);

    // 3. Start the broadcaster with --once. Its stdout goes to our stdout
    //    (so ctest's --output-on-failure can see it).
    char onceArg[] = "--once";
    char* broadcasterArgv[] = { const_cast<char*>(broadcasterPath), onceArg, nullptr };
    pid_t broadcasterPid = ::fork();
    if (broadcasterPid < 0) {
        std::cerr << "fork() failed: " << std::strerror(errno) << std::endl;
        ::kill(receiverPid, SIGTERM);
        ::close(pipefd[0]);
        return 1;
    }
    if (broadcasterPid == 0) {
        ::execv(broadcasterPath, broadcasterArgv);
        std::cerr << "execv(" << broadcasterPath << ") failed: " << std::strerror(errno) << std::endl;
        ::_exit(127);
    }

    // 4. Wait for the broadcaster to exit (it sends one packet and returns).
    int status = 0;
    ::waitpid(broadcasterPid, &status, 0);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        std::cerr << "broadcaster did not exit cleanly" << std::endl;
    }

    // 5. Give the kernel and the receiver time to deliver and print.
    ::sleep(2);

    // 6. Stop the receiver. It has no signal handler, so SIGTERM kills it,
    //    which closes its stdout and unblocks the read end of the pipe.
    ::kill(receiverPid, SIGTERM);

    // 7. Wait for the receiver to exit and reap it.
    int status2 = 0;
    ::waitpid(receiverPid, &status2, 0);

    // 8. Drain the read end. We already closed the write end above, and the
    //    receiver just closed its end via exit, so read() should return EOF.
    std::string captured = drainPipe(pipefd[0]);
    ::close(pipefd[0]);

    // 9. Grep for the marker in the captured log.
    int rc = 0;
    if (captured.find(kMarker) == std::string::npos) {
        std::cerr << "smoke_spdp FAIL: marker not found in receiver output." << std::endl;
        std::cerr << "----- receiver stdout -----" << std::endl;
        std::cerr << captured << std::endl;
        std::cerr << "----- end -----" << std::endl;
        rc = 1;
    } else {
        std::cout << "smoke_spdp PASS: received and parsed SPDP packet." << std::endl;
    }

    return rc;
}
