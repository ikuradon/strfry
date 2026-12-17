#include <arpa/inet.h>
#ifdef __FreeBSD__
#include <sys/socket.h>
#include <netinet/in.h>
#endif

#include <string>
#include <string_view>


// Address bytes (4 or 16, as from parseIP() or the socket) to text. Anything
// else, such as the empty string when the peer address could not be read,
// renders as "unknown": this is called while logging a connection, and must
// not throw out of a websocket callback.
std::string renderIP(std::string_view ipBytes) {
    char buf[128];
    const char *res = nullptr;

    if (ipBytes.size() == 4) {
        res = inet_ntop(AF_INET, ipBytes.data(), buf, sizeof(buf));
    } else if (ipBytes.size() == 16) {
        res = inet_ntop(AF_INET6, ipBytes.data(), buf, sizeof(buf));
    }

    if (!res) return "unknown";

    return std::string(buf);
}

std::string parseIP(const std::string &ip) {
    int af = ip.find(':') != std::string::npos ? AF_INET6 : AF_INET;
    unsigned char buf[16];

    int ret = inet_pton(af, ip.c_str(), &buf[0]);
    if (ret == 0) return "";

    return std::string((const char*)&buf[0], af == AF_INET6 ? 16 : 4);
}
