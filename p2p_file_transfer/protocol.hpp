#pragma once
#include "storage.hpp"

namespace transfer {
enum class Message : uint8_t { offer = 1, resume, chunk, committed, done, reject, cancel };
inline constexpr uint32_t max_frame = max_chunk + 64;
inline void put(Bytes& out, uint64_t value, size_t width) {
    for (size_t i = width; i; --i) out.push_back(static_cast<uint8_t>(value >> ((i - 1) * 8)));
}
class Input {
public:
    explicit Input(std::span<const uint8_t> bytes) : bytes_(bytes) {}
    std::span<const uint8_t> take(size_t count) {
        require(count <= bytes_.size(), "Truncated message");
        const auto result = bytes_.first(count);
        bytes_ = bytes_.subspan(count);
        return result;
    }
    uint64_t number(size_t width) {
        uint64_t value = 0;
        for (auto c : take(width)) value = (value << 8) | c;
        return value;
    }
    Digest digest() {
        Digest digest{};
        const auto bytes = take(digest.size());
        std::copy(bytes.begin(), bytes.end(), digest.begin());
        return digest;
    }
    auto rest() const { return bytes_; }
private:
    std::span<const uint8_t> bytes_;
};
inline Bytes frame(Message type, std::span<const uint8_t> data = {}) {
    require(data.size() < max_frame, "Frame too big");
    Bytes result;
    result.reserve(data.size() + 5);
    put(result, data.size() + 1, 4);
    result.push_back(static_cast<uint8_t>(type));
    result.insert(result.end(), data.begin(), data.end());
    return result;
}
inline Bytes offer(const Manifest& m) {
    Bytes data;
    put(data, 1, 1);
    put(data, m.size, 8);
    put(data, m.chunk, 4);
    data.insert(data.end(), m.digest.begin(), m.digest.end());
    data.insert(data.end(), m.name.begin(), m.name.end());
    return frame(Message::offer, data);
}
inline Manifest read_offer(Input& input) {
    require(input.number(1) == 1, "Unsupported file protocol version");
    Manifest m;
    m.size = input.number(8);
    m.chunk = static_cast<uint32_t>(input.number(4));
    m.digest = input.digest();
    const auto name = input.rest();
    m.name.assign(name.begin(), name.end());
    m.validate();
    return m;
}

struct FrameReader {
    std::array<uint8_t, 4> header{};
    size_t header_size = 0;
    uint32_t expected = 0;
    Bytes bytes;
    bool complete() const { return expected && bytes.size() == expected; }
    size_t ingest(std::span<const uint8_t> input) {
        size_t consumed = 0;
        while (header_size < header.size() && consumed < input.size())
            header[header_size++] = input[consumed++];
        if (header_size < header.size()) return consumed;
        if (!expected) {
            Input prefix(header);
            expected = static_cast<uint32_t>(prefix.number(4));
            require(expected > 0 && expected <= max_frame, "Invalid frame length");
        }
        const size_t count = std::min<size_t>(expected - bytes.size(), input.size() - consumed);
        bytes.insert(bytes.end(), input.begin() + consumed, input.begin() + consumed + count);
        return consumed + count;
    }
    Bytes pop() {
        header_size = 0;
        expected = 0;
        return std::exchange(bytes, {});
    }
};
}
