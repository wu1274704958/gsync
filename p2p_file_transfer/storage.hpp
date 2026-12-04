#pragma once
#include <openssl/sha.h>
#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace transfer {
namespace fs = std::filesystem;
using Bytes = std::vector<uint8_t>;
using Digest = std::array<uint8_t, SHA256_DIGEST_LENGTH>;
inline constexpr uint32_t max_chunk = 8 * 1024 * 1024;
inline constexpr uint32_t max_chunks = 65536;

inline void require(bool ok, const char* message) {
    if (!ok) throw std::runtime_error(message);
}
inline Digest hash(std::span<const uint8_t> data) {
    Digest result{};
    SHA256(data.data(), data.size(), result.data());
    return result;
}
inline Digest hash_file(const fs::path& path) {
    std::ifstream input(path, std::ios::binary);
    require(bool(input), "Cannot open file");
    SHA256_CTX ctx;
    SHA256_Init(&ctx);
    Bytes buffer(256 * 1024);
    while (input.read(reinterpret_cast<char*>(buffer.data()), buffer.size()) || input.gcount())
        SHA256_Update(&ctx, buffer.data(), input.gcount());
    require(input.eof() && !input.bad(), "File read failed");
    Digest result{};
    SHA256_Final(result.data(), &ctx);
    return result;
}
inline std::string hex(const Digest& digest) {
    constexpr char digits[] = "0123456789abcdef";
    std::string result;
    for (auto byte : digest) {
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 15]);
    }
    return result;
}
struct Manifest {
    std::string name;
    uint64_t size = 0;
    uint32_t chunk = 0;
    Digest digest{};
    uint64_t count() const { return size / chunk + (size % chunk != 0); }
    size_t length(uint32_t index) const {
        require(index < count(), "Invalid chunk index");
        return static_cast<size_t>(std::min<uint64_t>(chunk, size - uint64_t(index) * chunk));
    }
    void validate() const {
        require(chunk > 0 && chunk <= max_chunk && count() <= max_chunks, "Unsupported file size or chunk layout");
        require(!name.empty() && name.size() <= 240 && name != "." && name != ".." &&
            name.back() != '.' && name.back() != ' ' &&
            std::none_of(name.begin(), name.end(), [](unsigned char c) {
                return c < 32 || c == 127 || std::string_view("/\\:*?\"<>|").find(c) != std::string_view::npos;
            }), "Unsafe file name");
        auto stem = name.substr(0, name.find('.'));
        std::transform(stem.begin(), stem.end(), stem.begin(), [](unsigned char ch) {
            return static_cast<char>(ch >= 'a' && ch <= 'z' ? ch - ('a' - 'A') : ch);
        });
        const bool device = stem == "CON" || stem == "PRN" || stem == "AUX" || stem == "NUL" ||
            (stem.size() == 4 && (stem.starts_with("COM") || stem.starts_with("LPT")) &&
             stem.back() >= '0' && stem.back() <= '9');
        require(!device, "Reserved file name");
    }
};
inline Bytes read_chunk(const fs::path& path, const Manifest& m, uint32_t index) {
    Bytes bytes(m.length(index));
    std::ifstream input(path, std::ios::binary);
    input.seekg(uint64_t(index) * m.chunk);
    require(bool(input.read(reinterpret_cast<char*>(bytes.data()), bytes.size())), "Source changed or file read failed");
    return bytes;
}
inline fs::path parts_path(const fs::path& directory, const Manifest& m) {
    return directory / (".gsync-" + hex(m.digest) + "-" + std::to_string(m.size) + "-" + std::to_string(m.chunk));
}
inline fs::path part_path(const fs::path& parts, uint32_t index) {
    return parts / (std::to_string(index) + ".chunk");
}
inline Bytes read_part(const fs::path& path, size_t length) {
    require(!fs::is_symlink(path), "Invalid chunk path");
    std::ifstream input(path, std::ios::binary);
    Digest expected{};
    Bytes bytes(length);
    require(bool(input.read(reinterpret_cast<char*>(expected.data()), expected.size())) &&
        bool(input.read(reinterpret_cast<char*>(bytes.data()), bytes.size())) &&
        input.peek() == EOF && hash(bytes) == expected, "Chunk verification failed");
    return bytes;
}
inline void write_part(const fs::path& path, std::span<const uint8_t> bytes, const Digest& expected) {
    require(hash(bytes) == expected, "Chunk SHA-256 mismatch");
    auto temporary = path;
    temporary += ".tmp";
    require(!fs::is_symlink(temporary), "Invalid temporary chunk path");
    std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(expected.data()), expected.size());
    output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    output.close();
    require(bool(output), "Chunk write failed");
    if (fs::exists(path)) fs::remove(path);
    fs::rename(temporary, path);
}
inline Bytes read_resume(const fs::path& parts, const Manifest& m) {
    require(!fs::is_symlink(parts), "Invalid resume directory");
    fs::create_directories(parts);
    Bytes present(m.count());
    for (uint32_t i = 0; i < present.size(); ++i) {
        try { read_part(part_path(parts, i), m.length(i)); present[i] = 1; }
        catch (const std::exception&) { present[i] = 0; }
    }
    return present;
}
inline fs::path complete_file(const fs::path& directory, const fs::path& parts, const Manifest& m) {
    const auto temporary = parts / "assembled.tmp";
    require(!fs::is_symlink(temporary), "Invalid assembly path");
    std::ofstream output(temporary, std::ios::binary | std::ios::trunc);
    for (uint32_t i = 0; i < m.count(); ++i) {
        const auto bytes = read_part(part_path(parts, i), m.length(i));
        output.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    output.close();
    require(bool(output), "File assembly failed");
    if (hash_file(temporary) != m.digest) {
        std::error_code ec;
        fs::remove(temporary, ec);
        for (uint32_t i = 0; i < m.count(); ++i) fs::remove(part_path(parts, i), ec);
        throw std::runtime_error("Final SHA-256 mismatch. Start the transfer again.");
    }
    for (uint32_t suffix = 0; suffix < 10000; ++suffix) {
        auto name = m.name;
        if (suffix) name += "." + std::to_string(suffix);
        const auto result = directory / fs::u8path(name);
        std::error_code ec;
        fs::create_hard_link(temporary, result, ec);
        if (!ec) {
            fs::remove(temporary, ec);
            for (uint32_t i = 0; i < m.count(); ++i) fs::remove(part_path(parts, i), ec);
            fs::remove(parts, ec);
            return result;
        }
        if (!fs::exists(fs::symlink_status(result))) throw fs::filesystem_error("Cannot publish file", result, ec);
    }
    throw std::runtime_error("Too many files with the same name");
}
}
