#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <vector>

#include "common/file.h"
#include "storage/segment.h"

namespace mk {

// When a saved message counts as safe.
enum class FsyncMode {
    kAlways,    // on the disk before the producer gets an answer (survives power loss)
    kInterval,  // on the disk within a moment (power loss can cost that moment)
    kNever,     // whenever Linux decides (still survives the broker being killed)
};

std::optional<FsyncMode> parse_fsync_mode(std::string_view text);
std::string_view fsync_mode_name(FsyncMode mode);

struct LogOptions {
    uint64_t segment_bytes = 64 * 1024 * 1024;
    uint32_t index_interval_bytes = 4096;
    FsyncMode fsync = FsyncMode::kAlways;
    int64_t retention_bytes = -1;  // keep at least this much; -1 means keep everything
    int64_t retention_ms = -1;     // delete segments older than this; -1 means never
};

// One partition: an append-only sequence of records split over segment files.
// All methods can be called from any thread.
class Log {
public:
    Log(std::filesystem::path dir, LogOptions options);

    // Saves the records in order and returns the offset of the first. The
    // offsets are written back into `records`. With kAlways it returns only
    // once they are on disk; callers that arrive together share one fsync.
    uint64_t append(std::vector<Record>& records);

    // For a follower: saves records that already have their offsets, byte for
    // byte as the leader sent them. They must continue this log without a gap;
    // good_start() decides how many are taken. Returns the offset to ask for
    // next. With kAlways everything before it is on disk by then.
    uint64_t append_copy(std::string_view fetched);

    struct ReadResult {
        FileSlice data;  // whole records, except that the last may be cut off
        uint64_t start_offset = 0;
        uint64_t end_offset = 0;
    };

    // Finds the bytes starting at `offset`. Always includes one whole record,
    // even if it is larger than max_bytes. Empty when offset == end_offset().
    // Throws kOffsetOutOfRange for anything outside the log.
    ReadResult read(uint64_t offset, uint64_t max_bytes) const;

    // Convenience for the broker itself: one record, checksum verified.
    Record read_one(uint64_t offset) const;

    uint64_t start_offset() const;

    // One past the last record that consumers may see. With kAlways that is
    // the last one on disk, so nobody acts on a message a crash could undo.
    uint64_t end_offset() const { return readable_offset_.load(std::memory_order_acquire); }

    void flush();

    // Deletes whole old segments according to the retention settings. The one
    // being written is never deleted. Returns how many went.
    size_t enforce_retention(int64_t now);

    size_t segment_count() const;
    uint64_t truncated_bytes() const { return truncated_bytes_; }  // cut off at startup
    // Set if that was damage and not just a half-written end: a copy of it.
    const std::filesystem::path& damaged_copy() const { return damaged_copy_; }

private:
    // A point in the log that knows which file and byte it falls on.
    struct Mark {
        uint64_t offset = 0;
        uint64_t segment_base = 0;
        uint64_t position = 0;
    };

    Mark end_mark_locked() const;
    void set_readable_locked(const Mark& mark);
    uint64_t write_locked(std::string_view encoded, uint64_t record_count);
    void roll_locked();
    void sync_through(uint64_t offset);
    void throw_if_failed_locked() const;

    const std::filesystem::path dir_;
    const LogOptions options_;

    mutable std::mutex mutex_;
    bool flushing_ = false;  // a thread is in sync_through(), waiting for the disk
    std::condition_variable flush_done_;
    std::vector<std::shared_ptr<Segment>> segments_;  // oldest first; the last is being written
    Mark readable_;
    bool failed_ = false;

    std::atomic<uint64_t> readable_offset_{0};
    std::atomic<uint64_t> synced_offset_{0};
    uint64_t truncated_bytes_ = 0;
    std::filesystem::path damaged_copy_;
};

}  // namespace mk
