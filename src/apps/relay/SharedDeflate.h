#pragma once

#include <zlib.h>

#include <string>
#include <string_view>


// permessage-deflate (RFC 7692) payloads for connections without context takeover
// on the server side (relay.compression.slidingWindow = false, or a client that asked
// for server_no_context_takeover). Such a payload may only refer to its own bytes, so
// one compressed copy of an event can be shared by every recipient: the per-recipient
// prefix (["EVENT","<subId>",) goes in front as a stored (uncompressed) block, and the
// event JSON is deflated once.
//
// A connection with a sliding window may get such a payload too (it refers to nothing
// before it, which any inflater accepts), but the client then has bytes in its window
// that the connection's own compressor in uWS never saw: that compressor must be reset
// before it compresses again (relay.compression.floodSharedDeflate does this).
class SharedDeflate {
    z_stream strm{};
    bool ready = false;

  public:
    SharedDeflate() {
        // the same parameters as uWS (Hub::allocateDefaultCompressor)
        ready = deflateInit2(&strm, 1, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY) == Z_OK;
    }

    ~SharedDeflate() {
        if (ready) deflateEnd(&strm);
    }

    SharedDeflate(const SharedDeflate &) = delete;
    SharedDeflate &operator=(const SharedDeflate &) = delete;

    // Deflates `in` on its own, ending with a sync flush whose 00 00 ff ff tail is
    // removed (RFC 7692 7.2.1). Returns false if zlib failed (send uncompressed then).
    bool compress(std::string_view in, std::string &out) {
        out.clear();
        if (!ready || deflateReset(&strm) != Z_OK) return false;

        strm.next_in = (Bytef *) in.data();
        strm.avail_in = (uInt) in.size();

        size_t used = 0;
        out.resize(deflateBound(&strm, in.size()) + 16);

        while (true) {
            strm.next_out = (Bytef *) out.data() + used;
            strm.avail_out = (uInt) (out.size() - used);

            int err = deflate(&strm, Z_SYNC_FLUSH);
            used = out.size() - strm.avail_out;

            if (err != Z_OK && err != Z_BUF_ERROR) return false;
            if (strm.avail_in == 0 && strm.avail_out != 0) break; // all input consumed and flushed
            out.resize(out.size() * 2);
        }

        out.resize(used);
        if (out.size() < 4 || out.compare(out.size() - 4, 4, std::string_view("\x00\x00\xff\xff", 4)) != 0) return false;
        out.resize(out.size() - 4);
        return true;
    }

    // Appends a non-final stored deflate block that holds `data` (at most 65535 bytes).
    // It starts and ends on a byte boundary, so compress() output may follow it.
    static void appendStoredBlock(std::string &out, std::string_view data) {
        uint16_t len = (uint16_t) data.size();
        uint16_t nlen = (uint16_t) ~len;
        out += '\x00'; // BFINAL = 0, BTYPE = 00 (stored), padding to the byte boundary
        out += (char) (len & 0xFF);
        out += (char) (len >> 8);
        out += (char) (nlen & 0xFF);
        out += (char) (nlen >> 8);
        out += data;
    }
};
