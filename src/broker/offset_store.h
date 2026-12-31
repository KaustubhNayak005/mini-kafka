#pragma once

#include <compare>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/file.h"

namespace mk {

// Remembers how far each consumer group has got, in one append-only file.
// Every change adds a record; when most of the file is out of date it is
// replaced by one with only the newest record of each partition.
//
// A change is in the file before put() returns, so it survives the broker
// being killed. It is not fsynced there: flush() does that in the background.
// A power cut can therefore undo the last moment of commits, and then those
// messages are delivered again. That is allowed (at-least-once), and it saves
// every consumer from waiting for the disk.
//
// Safe to use from any thread.
class OffsetStore {
public:
    struct Key {
        std::string group;
        std::string topic;
        uint32_t partition = 0;
        auto operator<=>(const Key&) const = default;
    };

    struct Progress {
        uint64_t offset = 0;    // the next message to handle
        uint32_t attempts = 0;  // how often that message has failed already
        bool operator==(const Progress&) const = default;
    };

    // Opens or creates the file. Cuts off an unfinished record at the end.
    explicit OffsetStore(std::filesystem::path file, uint64_t compact_at_bytes = 4 * 1024 * 1024);

    std::optional<Progress> get(const Key& key) const;
    void put(const Key& key, const Progress& progress);
    std::vector<std::pair<Key, Progress>> all() const;

    void flush();  // makes everything so far survive a power cut

    uint64_t file_bytes() const;
    uint64_t truncated_bytes() const { return truncated_bytes_; }  // cut off at startup

private:
    void load();
    void reopen_locked();
    void compact_locked();

    const std::filesystem::path path_;
    const uint64_t compact_at_bytes_;

    mutable std::mutex mutex_;
    std::shared_ptr<UniqueFd> fd_;  // shared so that flush() can sync without the lock
    std::map<Key, Progress> progress_;
    uint64_t size_ = 0;
    uint64_t live_bytes_ = 0;  // what the file would shrink to
    uint64_t next_compaction_ = 0;
    uint64_t truncated_bytes_ = 0;
    bool dirty_ = false;  // written since the last flush()
};

}  // namespace mk
