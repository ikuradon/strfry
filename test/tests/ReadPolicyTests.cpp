#include "ReadPolicy.h"

#include <cstdlib>
#include <iostream>
#include <string>

namespace {

int failures = 0;

void check(bool cond, const std::string &name) {
    if (!cond) {
        std::cerr << "FAIL: " << name << "\n";
        failures++;
    }
}

std::string ip(const char *s) {
    unsigned char buf[16];
    bool v6 = std::string(s).find(':') != std::string::npos;
    if (inet_pton(v6 ? AF_INET6 : AF_INET, s, buf) != 1) throw std::runtime_error("bad test ip");
    return std::string((char*)buf, v6 ? 16 : 4);
}

bool parses(std::string_view item, Cidr *out = nullptr) {
    Cidr c;
    std::string err;
    bool ok = Cidr::parse(item, c, err);
    if (ok && out) *out = c;
    return ok;
}

const std::string readerHex = "7e7e9c42a91bfef19fa929e5fda1b72e0ebc1a4c1141673e2794234d86addf4e";
const std::string otherHex  = "1e7e9c42a91bfef19fa929e5fda1b72e0ebc1a4c1141673e2794234d86addf4e";
const Bytes32 reader(from_hex(readerHex));

std::shared_ptr<const ReadPolicy> policy(uint64_t ver, std::string readers, std::string sources) {
    return ReadPolicy::make(ver, { 4, 1059 }, true, readers, sources);
}

void testCidrParsing() {
    Cidr c;
    check(parses("192.0.2.0/24", &c) && c.net.size() == 4 && c.bits == 24, "ipv4 prefix");
    check(parses("192.0.2.10", &c) && c.bits == 32, "bare ipv4 is one host");
    check(parses("2001:db8::/32", &c) && c.net.size() == 16 && c.bits == 32, "ipv6 prefix");
    check(parses("2001:db8::1", &c) && c.bits == 128, "bare ipv6 is one host");
    check(parses("::/0", &c) && c.bits == 0, "ipv6 /0");

    // IPv4-mapped IPv6: the prefix is parsed as IPv6, then mapped
    check(parses("::ffff:192.0.2.0/120", &c) && c.net.size() == 4 && c.bits == 24, "mapped /120 is ipv4 /24");
    check(parses("::ffff:192.0.2.10", &c) && c.net.size() == 4 && c.bits == 32, "bare mapped is ipv4 host");
    check(parses("::ffff:0:0/96", &c) && c.net.size() == 4 && c.bits == 0, "mapped /96 is ipv4 /0");
    check(!parses("::ffff:192.0.2.10/32"), "mapped prefix < /96 rejected (not an ipv4 /32)");
    check(!parses("::ffff:192.0.2.10/95"), "mapped /95 rejected");

    check(!parses("192.0.2.0/33"), "ipv4 prefix too long");
    check(!parses("2001:db8::/129"), "ipv6 prefix too long");
    check(!parses("192.0.2.0/"), "empty prefix");
    check(!parses("192.0.2.0/+8"), "signed prefix");
    check(!parses("192.0.2.0/ 8"), "space in prefix");
    check(!parses("192.0.2.0/0008"), "over-long prefix digits");
    check(!parses("192.0.2.0/8/8"), "two slashes");
    check(!parses(std::string("192.0.2.1\0/8", 12)), "embedded NUL");
    check(!parses(std::string("192.0.2.1\0junk", 14)), "embedded NUL and trailing bytes");
    check(!parses("192.0.2"), "short ipv4");
    check(!parses("bogus"), "not an address");
    check(!parses(""), "empty");
    check(!parses("010.0.0.1"), "leading zeros (inet_pton strict)");
}

void testCidrMatching() {
    Cidr c;
    parses("192.0.2.0/24", &c);
    check(c.contains(ip("192.0.2.200")), "ipv4 in /24");
    check(!c.contains(ip("198.51.100.1")), "ipv4 outside /24");
    check(c.contains(ip("::ffff:192.0.2.7")), "mapped peer matches ipv4 rule");
    check(!c.contains(ip("2001:db8::1")), "ipv6 peer vs ipv4 rule");
    check(!c.contains(""), "empty peer");

    parses("172.16.0.0/12", &c);
    check(c.contains(ip("172.31.255.255")) && !c.contains(ip("172.32.0.0")), "/12 boundary");

    parses("::ffff:192.0.2.0/120", &c);
    check(c.contains(ip("192.0.2.9")), "mapped rule matches plain ipv4 peer");
}

void testPrivilegedReader() {
    auto p = policy(1, readerHex, "0.0.0.0/0, ::/0");
    check(p->isPrivilegedReader(reader, PeerAddr(ip("198.51.100.7"))), "listed key, allowed peer");
    check(!p->isPrivilegedReader(reader, PeerAddr()), "unknown peer is never privileged");
    check(!p->isPrivilegedReader(reader, PeerAddr(std::string_view("abc"))), "malformed peer is never privileged");
    check(!p->isPrivilegedReader(Bytes32(), PeerAddr(ip("192.0.2.1"))), "no AUTH");
    check(!p->isPrivilegedReader(Bytes32(from_hex(otherHex)), PeerAddr(ip("192.0.2.1"))), "other key");

    check(!policy(1, readerHex, "")->isPrivilegedReader(reader, PeerAddr(ip("192.0.2.1"))), "no sources: off");
    check(!policy(1, "", "0.0.0.0/0")->isPrivilegedReader(reader, PeerAddr(ip("192.0.2.1"))), "no readers: off");

    std::vector<std::string> warnings;
    auto w = ReadPolicy::make(1, { 4 }, true, "zz " + readerHex.substr(2) + " " + readerHex, "bogus ::ffff:1.2.3.4/32 192.0.2.1", &warnings);
    check(w->privilegedReaders.size() == 1 && w->privilegedReaderSources.size() == 1 && warnings.size() == 4, "invalid entries skipped with warnings");
}

void testAllows() {
    auto p = policy(1, readerHex, "192.0.2.0/24");
    ReaderAuth privileged{ reader, PeerAddr(ip("192.0.2.1")) };
    ReaderAuth outside{ reader, PeerAddr(ip("198.51.100.1")) };
    bool via = false;

    check(p->allows(1, -1, ReaderAuth{}, false), "unrestricted kind");
    check(!p->allows(4, -1, ReaderAuth{}, false), "restricted, not AUTHed");
    check(p->allows(4, 1, outside, false), "involved");
    check(!p->allows(4, -1, privileged, true), "unknown involvement fails closed");
    check(!p->allows(4, 0, privileged, false), "grant needs a grant subscription");
    check(p->allows(4, 0, privileged, true, &via) && via, "grant");
    check(!p->allows(4, 0, outside, true), "grant needs an allowed peer");
}

void testTracker() {
    ReaderAuth r{ reader, PeerAddr(ip("192.0.2.1")) };
    auto getReader = [&](uint64_t) -> const ReaderAuth & { return r; };
    auto granted = [](uint64_t v){ return policy(v, readerHex, "192.0.2.0/24"); };
    auto removed = [](uint64_t v){ return policy(v, "", "192.0.2.0/24"); };
    SubId sid("s");

    {
        // decided under v1, removal v2 and restoration v3 both processed before the handoff
        ReadGrantTracker t;
        t.onReload(removed(2), getReader);
        t.onReload(granted(3), getReader);
        check(!t.admit(1, sid, 7, 1, r, *granted(3)), "handoff after revoke+restore is closed");
    }
    {
        // handoff first (current policy already restored), then the queued removal
        ReadGrantTracker t;
        check(t.admit(1, sid, 7, 1, r, *granted(3)), "handoff admitted");
        auto rev = t.onReload(removed(2), getReader);
        check(rev.size() == 1 && std::get<2>(rev[0]) == 7, "queued removal closes the generation");
        check(t.onReload(granted(3), getReader).empty() && !t.find(1, sid), "restore doesn't reopen");
    }
    {
        // decided under the restored policy v3: the older removal v2 doesn't apply
        ReadGrantTracker t;
        t.add(1, sid, 8, 3);
        check(t.onReload(removed(2), getReader).empty(), "older removal ignored for newer decision");
        check(t.onReload(removed(4), getReader).size() == 1, "newer removal applies");
    }
    {
        // replacement: an older generation is removed, the new one kept
        ReadGrantTracker t;
        t.add(1, sid, 5, 1);
        t.remove(1, sid, 6);
        check(!t.find(1, sid), "old generation retired");
        t.add(1, sid, 6, 1);
        t.remove(1, sid, 6);
        check(t.uses(1, sid, 6) && !t.uses(1, sid, 5), "new generation kept");
    }
    {
        // more reloads than retained: unknown history fails closed
        ReadGrantTracker t;
        for (uint64_t v = 2; v < 2 + ReadGrantTracker::maxChecks + 1; v++) t.onReload(granted(v), getReader);
        check(!t.admit(1, sid, 1, 1, r, *granted(100)), "pruned history fails closed");
        check(t.admit(1, sid, 1, 90, r, *granted(100)), "recent decision admitted");
    }
}

} // namespace

int main() {
    testCidrParsing();
    testCidrMatching();
    testPrivilegedReader();
    testAllows();
    testTracker();

    if (failures) {
        std::cerr << failures << " ReadPolicy test(s) failed\n";
        return EXIT_FAILURE;
    }
    std::cout << "ReadPolicy tests passed\n";
    return EXIT_SUCCESS;
}
