#include "protocol.hpp"
#include <chrono>
#include <iostream>

using namespace transfer;

int main() {
    const auto directory = fs::temp_directory_path() / ("gsync-transfer-" +
        std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    try {
        fs::create_directory(directory);
        const Bytes whole{'a', 'b', 'c', 'd', 'e'};
        const Manifest m{"example.bin", whole.size(), 3, hash(whole)};
        auto encoded = offer(m);
        FrameReader reader;
        for (auto byte : encoded) require(reader.ingest({&byte, 1}) == 1, "Framing failed");
        require(reader.complete(), "Missing offer frame");
        const auto message = reader.pop();
        Input input(message);
        require(input.number(1) == static_cast<int>(Message::offer), "Unexpected message");
        require(read_offer(input).digest == m.digest, "Manifest mismatch");
        const auto parts = parts_path(directory, m);
        require(read_resume(parts, m) == Bytes{0, 0}, "New resume state");
        const auto first = std::span(whole).first(3);
        write_part(part_path(parts, 0), first, hash(first));
        require(read_resume(parts, m) == Bytes{1, 0}, "Resume lost verified chunk");
        std::ofstream(part_path(parts, 0), std::ios::app) << 'x';
        require(read_resume(parts, m) == Bytes{0, 0}, "Corrupt chunk was accepted");
        write_part(part_path(parts, 0), first, hash(first));
        const auto last = std::span(whole).subspan(3);
        write_part(part_path(parts, 1), last, hash(last));
        std::ofstream(directory / m.name) << "existing";
        const auto output = complete_file(directory, parts, m);
        require(output != directory / m.name && hash_file(output) == m.digest, "Incorrect final file");
        require(fs::file_size(directory / m.name) == 8, "Existing file changed");
        const Manifest empty{"empty", 0, 3, hash({})};
        require(read_resume(parts_path(directory, empty), empty).empty(), "Empty resume state");
        require(fs::file_size(complete_file(directory, parts_path(directory, empty), empty)) == 0, "Empty file failed");
        fs::remove_all(directory);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        fs::remove_all(directory);
        return 1;
    }
}
