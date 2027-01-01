#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/file.h"
#include "storage/record.h"

namespace mk {

// Walks a segment file record by record, checking each checksum.
class RecordScanner {
public:
    RecordScanner(int fd, uint64_t position, uint64_t end);

    // Moves to the next record. False at the end or at the first bad record;
    // status() tells them apart (kOk means a clean end).
    bool next();

    RecordStatus status() const { return status_; }
    uint64_t position() const { return position_; }            // where this record starts
    uint64_t next_position() const { return next_position_; }  // where the next one starts
    uint64_t offset() const { return current_.offset; }
    std::string_view bytes() const { return {buffer_.data() + (position_ - buffer_start_), current_.size}; }

private:
    bool fill(size_t wanted);

    int fd_;
    uint64_t end_;
    uint64_t position_;
    uint64_t next_position_;
    uint64_t buffer_start_;
    std::string buffer_;
    RecordCheck current_;
    RecordStatus status_ = RecordStatus::kOk;
};

// One pair of files in a partition's log:
//
//   00000000000000001000.log    the records, back to back
//   00000000000000001000.index  "offset 1000+N starts at byte P", every few KB
//
// The name is the offset of the first record. The index only speeds up
// searching and can always be rebuilt from the .log file.
//
// Not thread-safe on its own: Log's mutex guards everything except
// find_position() and slice(), which only touch bytes that never change.
class Segment : public std::enable_shared_from_this<Segment> {
public:
    static std::shared_ptr<Segment> create(const std::filesystem::path& dir, uint64_t base_offset,
                                           uint32_t index_interval);

    // Opens a full segment. Trusts the .log file, which was synced before the
    // next segment was started, and rebuilds the index if it looks wrong.
    static std::shared_ptr<Segment> open_sealed(const std::filesystem::path& dir, uint64_t base_offset,
                                                uint64_t next_offset, uint32_t index_interval);

    // Opens the segment that was being written when the broker last stopped.
    // Checks every record and cuts the file at the first bad one.
    static std::shared_ptr<Segment> recover(const std::filesystem::path& dir, uint64_t base_offset,
                                            uint32_t index_interval);

    // Adds encoded records. If writing fails part way, the file is put back
    // the way it was before the error is passed on. If even that fails, the
    // segment is broken() and must not be written to again.
    void append(std::string_view records, uint64_t record_count);
    bool broken() const { return broken_; }

    void sync();

    // Makes the segment ready for a next one: both files are on disk and the
    // index is closed. Appending is still possible, in case the next segment
    // cannot be created; seal it again after that.
    void seal();

    void remove_files();

    uint64_t base_offset() const { return base_offset_; }
    uint64_t next_offset() const { return next_offset_; }
    uint64_t size() const { return size_; }
    uint64_t truncated_bytes() const { return truncated_bytes_; }  // cut off by recover()
    // Where recover() kept what it cut off, or empty if it was not worth keeping.
    const std::filesystem::path& damaged_copy() const { return damaged_copy_; }
    int64_t modified_ms() const;

    // A position at or before `offset` that is quick to look up.
    uint64_t index_floor(uint64_t offset) const;

    // The exact position of `offset`, searching from `hint` up to `end`.
    uint64_t find_position(uint64_t offset, uint64_t hint, uint64_t end) const;
    uint64_t record_size_at(uint64_t position) const;
    uint32_t checksum_at(uint64_t position) const;
    FileSlice slice(uint64_t position, uint64_t length) const;

    static std::string file_stem(uint64_t base_offset);

private:
    struct IndexEntry {
        uint32_t relative_offset;
        uint32_t position;
    };

    Segment(std::filesystem::path dir, uint64_t base_offset, uint32_t index_interval);

    void note_record(uint64_t offset, uint64_t position);
    bool load_index();
    void rebuild_index();
    bool good_record_after_damage(uint64_t file_end) const;
    void save_index();

    std::filesystem::path log_path_;
    std::filesystem::path index_path_;
    uint64_t base_offset_;
    uint64_t next_offset_;
    uint32_t index_interval_;
    uint64_t size_ = 0;
    uint64_t truncated_bytes_ = 0;
    std::filesystem::path damaged_copy_;
    UniqueFd log_fd_;
    UniqueFd index_fd_;
    std::vector<IndexEntry> index_;
    size_t index_entries_written_ = 0;
    bool broken_ = false;
};

}  // namespace mk
