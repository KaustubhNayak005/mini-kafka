#include "storage/segment.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <limits>

#include "common/bytes.h"

namespace mk {
namespace {

constexpr size_t kScanChunk = 256 * 1024;

}  // namespace

RecordScanner::RecordScanner(int fd, uint64_t position, uint64_t end)
    : fd_(fd), end_(end), position_(position), next_position_(position), buffer_start_(position) {}

// Makes sure `wanted` bytes from next_position_ are in the buffer.
bool RecordScanner::fill(size_t wanted) {
    const size_t used = next_position_ - buffer_start_;
    if (buffer_.size() - used >= wanted) return true;

    buffer_.erase(0, used);
    buffer_start_ = next_position_;
    const size_t have = buffer_.size();
    const uint64_t left_in_file = end_ - (buffer_start_ + have);
    const auto to_read = static_cast<size_t>(std::min<uint64_t>(std::max(wanted, kScanChunk) - have, left_in_file));
    buffer_.resize(have + to_read);
    const size_t got = pread_up_to(fd_, buffer_.data() + have, to_read, buffer_start_ + have);
    buffer_.resize(have + got);
    return buffer_.size() >= wanted;
}

bool RecordScanner::next() {
    if (status_ != RecordStatus::kOk) return false;
    position_ = next_position_;
    if (position_ >= end_) return false;

    size_t wanted = kRecordPrefix;
    while (true) {
        const bool complete = fill(wanted);
        current_ = check_record(std::string_view(buffer_).substr(next_position_ - buffer_start_));
        if (current_.status == RecordStatus::kIncomplete && complete && current_.size > wanted) {
            wanted = current_.size;  // now we know how long it is: load all of it
            continue;
        }
        break;
    }
    if (current_.status != RecordStatus::kOk) {
        status_ = current_.status;
        return false;
    }
    next_position_ = position_ + current_.size;
    return true;
}

std::string Segment::file_stem(uint64_t base_offset) {
    std::array<char, 24> name{};
    std::snprintf(name.data(), name.size(), "%020llu", static_cast<unsigned long long>(base_offset));
    return name.data();
}

Segment::Segment(std::filesystem::path dir, uint64_t base_offset, uint32_t index_interval)
    : log_path_(dir / (file_stem(base_offset) + ".log")),
      index_path_(dir / (file_stem(base_offset) + ".index")),
      base_offset_(base_offset),
      next_offset_(base_offset),
      index_interval_(index_interval) {}

std::shared_ptr<Segment> Segment::create(const std::filesystem::path& dir, uint64_t base_offset,
                                         uint32_t index_interval) {
    std::shared_ptr<Segment> segment(new Segment(dir, base_offset, index_interval));
    // Whatever can fail comes first. Only the .log file makes a segment exist.
    const UniqueFd folder = open_dir(dir);
    segment->index_fd_ = open_file(segment->index_path_, O_RDWR | O_CREAT | O_TRUNC);
    segment->log_fd_ = open_file(segment->log_path_, O_RDWR | O_CREAT | O_TRUNC);
    sync_dir(folder);
    return segment;
}

std::shared_ptr<Segment> Segment::open_sealed(const std::filesystem::path& dir, uint64_t base_offset,
                                              uint64_t next_offset, uint32_t index_interval) {
    std::shared_ptr<Segment> segment(new Segment(dir, base_offset, index_interval));
    segment->log_fd_ = open_file(segment->log_path_, O_RDONLY);
    segment->size_ = file_size(segment->log_fd_.get());
    segment->next_offset_ = next_offset;
    if (!segment->load_index()) {
        segment->rebuild_index();
        segment->save_index();
        segment->index_fd_.reset();
    }
    return segment;
}

std::shared_ptr<Segment> Segment::recover(const std::filesystem::path& dir, uint64_t base_offset,
                                          uint32_t index_interval) {
    std::shared_ptr<Segment> segment(new Segment(dir, base_offset, index_interval));
    segment->log_fd_ = open_file(segment->log_path_, O_RDWR);
    // After a failed flush Linux may still hold data in memory that never
    // reached the disk, marked as saved. Let go of it, so that the check below
    // sees what the disk really has.
    try {
        sync_file(segment->log_fd_.get());
    } catch (const Error&) {
        // Then the check will find out what is missing.
    }
    ::posix_fadvise(segment->log_fd_.get(), 0, 0, POSIX_FADV_DONTNEED);
    const uint64_t found = file_size(segment->log_fd_.get());
    segment->size_ = found;
    segment->rebuild_index();

    if (segment->size_ < found) {
        segment->truncated_bytes_ = found - segment->size_;
        if (segment->good_record_after_damage(found)) {
            // Not the usual half-written end but damage in the middle. Keep a
            // copy, because the records behind it may still be wanted.
            const FileSlice tail{nullptr, segment->log_fd_.get(), segment->size_, segment->truncated_bytes_};
            segment->damaged_copy_ = dir / (file_stem(base_offset) + ".damaged");
            write_file_atomically(segment->damaged_copy_, tail);
        }
        if (::ftruncate(segment->log_fd_.get(), static_cast<off_t>(segment->size_)) != 0) throw_errno("truncate");
    }
    // Whatever survived may only be in Linux's memory. Make it durable before
    // anyone is told it exists.
    sync_file(segment->log_fd_.get());
    segment->save_index();
    // The last start may have been interrupted between creating this file and
    // making its name durable (see create()).
    sync_dir(dir);
    return segment;
}

void Segment::append(std::string_view records, uint64_t record_count) {
    if (size_ + records.size() > std::numeric_limits<uint32_t>::max()) {
        throw Error(ErrorCode::kStorage, "segment would pass 4 GiB");
    }
    try {
        pwrite_all(log_fd_.get(), records, size_);
    } catch (const Error&) {
        if (::ftruncate(log_fd_.get(), static_cast<off_t>(size_)) != 0) {
            broken_ = true;
            throw_errno("undo a failed write");
        }
        throw;
    }

    const size_t first_new = index_.size();
    uint64_t offset = next_offset_;
    for (size_t at = 0; at < records.size(); ++offset) {
        note_record(offset, size_ + at);
        at += kRecordPrefix + load_le<uint32_t>(records.data() + at);
    }
    size_ += records.size();
    next_offset_ += record_count;

    if (index_.size() > first_new) {
        const std::string_view entries(reinterpret_cast<const char*>(index_.data() + index_entries_written_),
                                       (index_.size() - index_entries_written_) * sizeof(IndexEntry));
        try {
            pwrite_all(index_fd_.get(), entries, index_entries_written_ * sizeof(IndexEntry));
            index_entries_written_ = index_.size();
        } catch (const Error&) {
            // The records are safe and the index in memory is right. The next
            // append tries these entries again.
        }
    }
}

void Segment::note_record(uint64_t offset, uint64_t position) {
    if (index_.empty() || position - index_.back().position >= index_interval_) {
        index_.push_back({static_cast<uint32_t>(offset - base_offset_), static_cast<uint32_t>(position)});
    }
}

void Segment::sync() {
    sync_file(log_fd_.get());
}

void Segment::seal() {
    sync_file(log_fd_.get());
    if (index_entries_written_ != index_.size()) save_index();
    try {
        if (index_fd_.valid()) sync_file(index_fd_.get());
    } catch (const Error&) {
        // See save_index().
    }
    index_fd_.reset();
}

void Segment::remove_files() {
    // The .log goes first: a leftover .index is harmless and cleaned up later.
    for (const auto& path : {log_path_, index_path_}) {
        if (::unlink(path.c_str()) != 0 && errno != ENOENT) throw_errno("delete " + path.string());
    }
}

int64_t Segment::modified_ms() const {
    struct stat info{};
    if (::fstat(log_fd_.get(), &info) != 0) throw_errno("fstat");
    return static_cast<int64_t>(info.st_mtim.tv_sec) * 1000 + info.st_mtim.tv_nsec / 1'000'000;
}

uint64_t Segment::index_floor(uint64_t offset) const {
    const auto relative = offset - base_offset_;
    auto after = std::upper_bound(index_.begin(), index_.end(), relative,
                                  [](uint64_t value, const IndexEntry& e) { return value < e.relative_offset; });
    return after == index_.begin() ? 0 : std::prev(after)->position;
}

uint64_t Segment::find_position(uint64_t offset, uint64_t hint, uint64_t end) const {
    std::array<char, 4096> chunk;
    for (const uint64_t start : {hint, uint64_t{0}}) {  // a wrong hint costs a slow search, not a failure
        uint64_t chunk_start = 0;
        size_t chunk_size = 0;
        uint64_t position = start;
        while (position + kRecordPeek <= end) {
            if (position < chunk_start || position + kRecordPeek > chunk_start + chunk_size) {
                chunk_start = position;
                chunk_size = pread_up_to(log_fd_.get(), chunk.data(), chunk.size(), position);
                if (chunk_size < kRecordPeek) break;
            }
            const char* prefix = chunk.data() + (position - chunk_start);
            const auto body_size = load_le<uint32_t>(prefix);
            const auto found = load_le<uint64_t>(prefix + kRecordPrefix);
            if (body_size < kMinRecordBody || body_size > kMaxRecordBody || found > offset) break;
            if (found == offset) return position;
            position += kRecordPrefix + body_size;
        }
        if (start == 0) break;
    }
    throw Error(ErrorCode::kCorruptData,
                "offset " + std::to_string(offset) + " is missing from " + log_path_.filename().string());
}

uint64_t Segment::record_size_at(uint64_t position) const {
    std::array<char, 4> length{};
    if (pread_up_to(log_fd_.get(), length.data(), length.size(), position) != length.size()) {
        throw Error(ErrorCode::kCorruptData, "record is missing its length");
    }
    return kRecordPrefix + load_le<uint32_t>(length.data());
}

uint32_t Segment::checksum_at(uint64_t position) const {
    std::array<char, 4> checksum{};
    if (pread_up_to(log_fd_.get(), checksum.data(), checksum.size(), position + 4) != checksum.size()) {
        throw Error(ErrorCode::kCorruptData, "record is missing its checksum");
    }
    return load_le<uint32_t>(checksum.data());
}

FileSlice Segment::slice(uint64_t position, uint64_t length) const {
    return {shared_from_this(), log_fd_.get(), position, length};
}

bool Segment::load_index() {
    if (!std::filesystem::exists(index_path_)) return false;
    const UniqueFd fd = open_file(index_path_, O_RDONLY);
    const uint64_t bytes = file_size(fd.get());
    // Every entry stands for a record that is larger than the entry.
    if (bytes > size_ || bytes % sizeof(IndexEntry) != 0 || (bytes == 0) != (size_ == 0)) return false;

    index_.resize(bytes / sizeof(IndexEntry));
    if (pread_up_to(fd.get(), reinterpret_cast<char*>(index_.data()), bytes, 0) != bytes) return false;
    index_entries_written_ = index_.size();

    for (size_t i = 0; i < index_.size(); ++i) {
        const bool in_range = index_[i].position < size_ && base_offset_ + index_[i].relative_offset < next_offset_;
        const bool rising = i == 0 ? index_[i].position == 0 && index_[i].relative_offset == 0
                                   : index_[i].position > index_[i - 1].position &&
                                         index_[i].relative_offset > index_[i - 1].relative_offset;
        if (!in_range || !rising) return false;
    }
    return true;
}

// Reads the .log file from the start. Stops at the first record that is
// damaged or out of sequence, and sets size_ and next_offset_ to match.
void Segment::rebuild_index() {
    index_.clear();
    next_offset_ = base_offset_;
    RecordScanner scanner(log_fd_.get(), 0, size_);
    uint64_t good_end = 0;
    while (scanner.next() && scanner.offset() == next_offset_) {
        note_record(next_offset_, scanner.position());
        good_end = scanner.next_position();
        ++next_offset_;
    }
    size_ = good_end;
}

// After rebuild_index() stopped at size_: does a good record follow the bad one?
bool Segment::good_record_after_damage(uint64_t file_end) const {
    if (size_ + kRecordPrefix > file_end) return false;
    const uint64_t bad_record_size = record_size_at(size_);
    if (bad_record_size > kRecordPrefix + kMaxRecordBody) return false;
    RecordScanner scanner(log_fd_.get(), size_ + bad_record_size, file_end);
    return scanner.next();
}

// Writes the whole index file. If that fails, for example on a full disk, life
// goes on: the index in memory is right, the next append() or seal() tries
// again, and what is missing or wrong in the file is noticed when it is loaded.
void Segment::save_index() {
    index_entries_written_ = 0;
    try {
        index_fd_ = open_file(index_path_, O_RDWR | O_CREAT | O_TRUNC);
        const std::string_view entries(reinterpret_cast<const char*>(index_.data()),
                                       index_.size() * sizeof(IndexEntry));
        pwrite_all(index_fd_.get(), entries, 0);
        index_entries_written_ = index_.size();
    } catch (const Error&) {}
}

}  // namespace mk
