#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

std::string renderIP(std::string_view ipBytes);
std::string parseIP(const std::string &ip);

namespace {

int failures = 0;

void expectEq(std::string_view name, const std::string &got, std::string_view want) {
    if (got != want) {
        std::cerr << name << ": got \"" << got << "\", want \"" << want << "\"\n";
        failures++;
    }
}

void expectRender(std::string_view name, std::string_view bytes, std::string_view want) {
    try {
        expectEq(name, renderIP(bytes), want);
    } catch (...) {
        std::cerr << name << ": renderIP threw\n";
        failures++;
    }
}

} // namespace

int main() {
    expectRender("ipv4", parseIP("192.0.2.1"), "192.0.2.1");
    expectRender("ipv6", parseIP("2001:db8::1"), "2001:db8::1");
    expectRender("empty (peer address not available)", "", "unknown");
    expectRender("unparseable header", parseIP("not an address"), "unknown");
    expectRender("1 byte", std::string(1, '\x01'), "unknown");
    expectRender("5 bytes", std::string(5, '\x01'), "unknown");
    expectRender("15 bytes", std::string(15, '\x01'), "unknown");
    expectRender("17 bytes", std::string(17, '\x01'), "unknown");

    expectEq("parseIP size v4", std::to_string(parseIP("198.51.100.7").size()), "4");
    expectEq("parseIP size v6", std::to_string(parseIP("::1").size()), "16");

    if (failures) {
        std::cerr << failures << " renderIP test(s) failed\n";
        return EXIT_FAILURE;
    }

    std::cout << "renderIP tests passed\n";
    return EXIT_SUCCESS;
}
