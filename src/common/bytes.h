#pragma once

#include <bit>
#include <concepts>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>

#include "common/error.h"

namespace mk {

// Files and network frames are little-endian. Every platform we support is
// too, so numbers can be copied byte for byte.
static_assert(std::endian::native == std::endian::little, "big-endian platforms are not supported");

template <std::integral T>
T load_le(const char* from) {
    T value;
    std::memcpy(&value, from, sizeof(T));
    return value;
}

template <std::integral T>
void store_le(char* to, T value) {
    std::memcpy(to, &value, sizeof(T));
}

// Builds a binary message piece by piece.
class ByteWriter {
public:
    ByteWriter() = default;
    explicit ByteWriter(std::string initial) : out_(std::move(initial)) {}

    template <std::integral T>
    void num(T value) {
        const size_t at = out_.size();
        out_.resize(at + sizeof(T));
        store_le(out_.data() + at, value);
    }

    // Short text: 2-byte length, then the bytes.
    void str(std::string_view s) {
        if (s.size() > std::numeric_limits<uint16_t>::max()) {
            throw Error(ErrorCode::kInvalidArgument, "text field is longer than 65535 bytes");
        }
        num(static_cast<uint16_t>(s.size()));
        out_.append(s);
    }

    // Any data: 4-byte length, then the bytes.
    void bytes(std::string_view s) {
        if (s.size() > std::numeric_limits<uint32_t>::max()) {
            throw Error(ErrorCode::kInvalidArgument, "data field is longer than 4 GiB");
        }
        num(static_cast<uint32_t>(s.size()));
        out_.append(s);
    }

    void raw(std::string_view s) { out_.append(s); }

    template <std::integral T>
    void patch(size_t at, T value) {
        store_le(out_.data() + at, value);
    }

    size_t size() const { return out_.size(); }
    const std::string& view() const { return out_; }
    std::string take() { return std::move(out_); }

private:
    std::string out_;
};

// Reads a binary message back. Never reads past the end: bad input throws
// kMalformedRequest instead.
class ByteReader {
public:
    explicit ByteReader(std::string_view in) : in_(in) {}

    template <std::integral T>
    T num() {
        return load_le<T>(take(sizeof(T)).data());
    }

    std::string_view str() { return take(num<uint16_t>()); }
    std::string_view bytes() { return take(num<uint32_t>()); }
    std::string_view raw(size_t size) { return take(size); }

    size_t remaining() const { return in_.size(); }

    void expect_end() const {
        if (!in_.empty()) throw Error(ErrorCode::kMalformedRequest, "unexpected bytes after the message");
    }

private:
    std::string_view take(size_t size) {
        if (size > in_.size()) throw Error(ErrorCode::kMalformedRequest, "message ends too early");
        std::string_view out = in_.substr(0, size);
        in_.remove_prefix(size);
        return out;
    }

    std::string_view in_;
};

}  // namespace mk
