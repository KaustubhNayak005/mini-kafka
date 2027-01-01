// Damages the files of a log in arbitrary ways and opens it. The input is a list
// of changes: overwrite a byte, cut a file off, add bytes, or make the checksum
// of a record right again, so that damage gets past it.
//
// The log may refuse to open or to read, but it must never crash, never return
// a changed message, and still work afterwards.

#include <unistd.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <string_view>
#include <vector>

#include "common/bytes.h"
#include "common/crc32c.h"
#include "common/error.h"
#include "storage/log.h"

using namespace mk;
namespace fs = std::filesystem;

namespace {

[[noreturn]] void fail(const std::string& what) {
    std::cerr << "FAILED: " << what << '\n';
    std::abort();
}

LogOptions small_log() {
    LogOptions options;
    options.segment_bytes = 400;
    options.index_interval_bytes = 80;
    return options;
}

struct File {
    std::string name;
    std::string contents;
};

// The undamaged log that every input starts from.
struct Original {
    std::vector<Record> records;
    std::vector<File> files;

    explicit Original(const fs::path& dir) {
        Log log(dir, small_log());
        for (int i = 0; i < 12; ++i) {
            std::vector<Record> batch(1);
            batch[0].timestamp_ms = 1000 + i;
            batch[0].value = "message " + std::to_string(i) + std::string(static_cast<size_t>(i) * 7 % 40, '.');
            if (i % 3 == 0) batch[0].key = "key";
            if (i % 4 == 0) batch[0].headers.push_back({"name", "value"});
            log.append(batch);
            records.push_back(batch[0]);
        }
        for (const auto& entry : fs::directory_iterator(dir)) {
            std::ifstream in(entry.path(), std::ios::binary);
            files.push_back({entry.path().filename().string(), std::string(std::istreambuf_iterator<char>(in), {})});
        }
        std::sort(files.begin(), files.end(), [](const File& a, const File& b) { return a.name < b.name; });
    }
};

void empty_folder(const fs::path& dir) {
    fs::remove_all(dir);
    fs::create_directories(dir);
}

// Makes the checksum of the record at `position` fit its contents again.
void repair_checksum(std::string& file, size_t position) {
    if (position + kRecordPrefix > file.size()) return;
    const auto length = load_le<uint32_t>(file.data() + position);
    if (length > file.size() - position - kRecordPrefix) return;
    std::string covered = file.substr(position, 4);
    covered += file.substr(position + kRecordPrefix, length);
    store_le(file.data() + position + 4, crc32c(covered));
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    static const fs::path dir = fs::temp_directory_path() / ("mk-recovery-fuzzer-" + std::to_string(::getpid()));
    static const Original original = [] {
        empty_folder(dir);
        return Original(dir);
    }();

    std::vector<File> files = original.files;
    bool checksums_repaired = false;
    const uint8_t* const end = data + size;
    while (end - data >= 5) {
        std::string& file = files[data[0] % files.size()].contents;
        const size_t position = (data[1] | data[2] << 8) % (file.size() + 1);
        switch (data[3] % 4) {
            case 0:
                if (position < file.size()) file[position] = static_cast<char>(data[4]);
                break;
            case 1: file.resize(position); break;
            case 2: file.append(data[4] % 64, static_cast<char>(data[4])); break;
            case 3:
                repair_checksum(file, position);
                checksums_repaired = true;
                break;
        }
        data += 5;
    }

    empty_folder(dir);
    for (const File& file : files) std::ofstream(dir / file.name, std::ios::binary) << file.contents;

    try {
        uint64_t next = 0;
        {
            Log log(dir, small_log());
            for (uint64_t offset = log.start_offset(); offset < log.end_offset(); ++offset) {
                try {
                    const Record record = log.read_one(offset);
                    if (record.offset != offset) fail("wrong offset");
                    if (!checksums_repaired && record != original.records.at(offset)) fail("changed message");
                } catch (const Error&) {
                    // Damage in an older segment shows up when it is read.
                }
            }
            std::vector<Record> more(1);
            more[0].value = "life goes on";
            next = log.append(more);
            if (log.read_one(next).value != "life goes on") fail("cannot read a new message");
        }
        const Log log(dir, small_log());
        if (log.end_offset() != next + 1) fail("lost a message after recovery");
        if (log.read_one(next).value != "life goes on") fail("cannot read a new message after a restart");
    } catch (const Error&) {
        // Refusing to open is fine.
    }
    return 0;
}
