#include "storage/log.h"

#include <algorithm>
#include <charconv>
#include <exception>

#include "common/error.h"

namespace mk {
namespace fs = std::filesystem;

std::optional<FsyncMode> parse_fsync_mode(std::string_view text) {
    if (text == "always") return FsyncMode::kAlways;
    if (text == "interval") return FsyncMode::kInterval;
    if (text == "never") return FsyncMode::kNever;
    return std::nullopt;
}

std::string_view fsync_mode_name(FsyncMode mode) {
    switch (mode) {
        case FsyncMode::kAlways: return "always";
        case FsyncMode::kInterval: return "interval";
        case FsyncMode::kNever: return "never";
    }
    return "unknown";
}

Log::Log(fs::path dir, LogOptions options) try : dir_(std::move(dir)), options_(options) {
    if (options_.segment_bytes == 0 || options_.segment_bytes > (uint64_t{1} << 31)) {
        throw Error(ErrorCode::kInvalidArgument, "segment size must be between 1 byte and 2 GiB");
    }
    fs::create_directories(dir_);

    std::vector<uint64_t> bases;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        const std::string stem = entry.path().stem().string();
        uint64_t base = 0;
        const auto [end, error] = std::from_chars(stem.data(), stem.data() + stem.size(), base);
        if (error != std::errc() || end != stem.data() + stem.size()) continue;
        if (entry.path().extension() == ".log") bases.push_back(base);
        // An index whose log is gone: deleting that segment was interrupted.
        if (entry.path().extension() == ".index" && !fs::exists(dir_ / (stem + ".log"))) fs::remove(entry.path());
    }
    std::sort(bases.begin(), bases.end());

    for (size_t i = 0; i + 1 < bases.size(); ++i) {
        segments_.push_back(Segment::open_sealed(dir_, bases[i], bases[i + 1], options_.index_interval_bytes));
    }
    if (bases.empty()) {
        segments_.push_back(Segment::create(dir_, 0, options_.index_interval_bytes));
    } else {
        segments_.push_back(Segment::recover(dir_, bases.back(), options_.index_interval_bytes));
        truncated_bytes_ = segments_.back()->truncated_bytes();
        damaged_copy_ = segments_.back()->damaged_copy();
    }

    const Mark end = end_mark_locked();
    synced_offset_ = end.offset;
    set_readable_locked(end);
} catch (const fs::filesystem_error& e) {
    throw Error(ErrorCode::kStorage, e.what());
}

Log::Mark Log::end_mark_locked() const {
    const Segment& active = *segments_.back();
    return {active.next_offset(), active.base_offset(), active.size()};
}

void Log::set_readable_locked(const Mark& mark) {
    if (mark.offset < readable_.offset) return;
    readable_ = mark;
    readable_offset_.store(mark.offset, std::memory_order_release);
}

void Log::throw_if_failed_locked() const {
    if (failed_) throw Error(ErrorCode::kStorage, "partition stopped after a disk error; restart the broker");
}

uint64_t Log::append(std::vector<Record>& records) {
    uint64_t base = 0;
    uint64_t end = 0;
    {
        std::lock_guard lock(mutex_);
        throw_if_failed_locked();
        base = segments_.back()->next_offset();
        if (records.empty()) return base;

        const int64_t now = now_ms();
        std::string encoded;
        uint64_t offset = base;
        for (Record& record : records) {
            record.offset = offset++;
            if (record.timestamp_ms == 0) record.timestamp_ms = now;
            encode_record(encoded, record);
        }

        end = write_locked(encoded, records.size());
    }
    if (options_.fsync == FsyncMode::kAlways) sync_through(end);
    return base;
}

uint64_t Log::append_copy(std::string_view fetched) {
    uint64_t end = 0;
    {
        std::lock_guard lock(mutex_);
        throw_if_failed_locked();
        end = segments_.back()->next_offset();
        const GoodStart good = good_start(fetched, end);
        if (good.records > 0) end = write_locked(fetched.substr(0, good.bytes), good.records);
    }
    if (options_.fsync == FsyncMode::kAlways) sync_through(end);
    return end;
}

// Adds encoded records to the active segment, or to a new one if they no longer
// fit. Returns the new end of the log.
uint64_t Log::write_locked(std::string_view encoded, uint64_t record_count) {
    if (segments_.back()->size() > 0 && segments_.back()->size() + encoded.size() > options_.segment_bytes) {
        roll_locked();
    }
    try {
        segments_.back()->append(encoded, record_count);
    } catch (const Error&) {
        failed_ = segments_.back()->broken();
        throw;
    }
    if (options_.fsync != FsyncMode::kAlways) set_readable_locked(end_mark_locked());
    return segments_.back()->next_offset();
}

void Log::roll_locked() {
    // Everything in a finished segment is on disk before the next one exists.
    // Recovery relies on this: only the last segment can have a torn end.
    try {
        segments_.back()->seal();
    } catch (const Error&) {
        failed_ = true;
        throw;
    }
    const uint64_t next = segments_.back()->next_offset();
    try {
        segments_.push_back(Segment::create(dir_, next, options_.index_interval_bytes));
    } catch (const Error&) {
        // Usually a full disk. The old segment stays in use, and the next append
        // tries again. But if the new .log file does exist, the old segment must
        // not grow: after a restart it would seem to end where the new one starts.
        std::error_code unknown;
        const fs::file_type found = fs::status(dir_ / (Segment::file_stem(next) + ".log"), unknown).type();
        if (found == fs::file_type::regular || found == fs::file_type::none) failed_ = true;
        throw;
    }
}

// Makes every record before `offset` durable. This is a group commit: while
// one thread waits for the disk, others append and wait for it, and the next
// flush covers all of them at once. Everybody a flush has covered returns as
// soon as it ends. With a mutex around the flush they would queue for it one
// by one, only to find nothing left to do, and new arrivals would overtake them.
void Log::sync_through(uint64_t offset) {
    if (synced_offset_.load(std::memory_order_acquire) >= offset) return;
    std::unique_lock lock(mutex_);
    flush_done_.wait(lock, [&] { return !flushing_ || failed_ || synced_offset_.load() >= offset; });
    if (synced_offset_.load() >= offset) return;
    throw_if_failed_locked();

    flushing_ = true;
    const std::shared_ptr<Segment> active = segments_.back();
    const Mark end = end_mark_locked();
    lock.unlock();
    std::exception_ptr failure;
    try {
        active->sync();
    } catch (...) {
        failure = std::current_exception();
    }
    lock.lock();
    flushing_ = false;
    flush_done_.notify_all();  // they wake up once this function lets go of the lock
    if (failure) {
        // After a failed fsync Linux may drop the data and report success next
        // time, so trying again would be a lie. Stop taking writes instead.
        failed_ = true;
        std::rethrow_exception(failure);
    }
    // Linux reports a failed write once per open file. If a new segment was
    // started meanwhile, seal() flushed the same file and may have been told
    // about our failure instead of us.
    throw_if_failed_locked();
    set_readable_locked(end);
    // Last, because it lets other appends return without taking the lock, and
    // what they have confirmed must be readable by then.
    synced_offset_.store(end.offset, std::memory_order_release);
}

void Log::flush() {
    uint64_t end = 0;
    {
        std::lock_guard lock(mutex_);
        end = segments_.back()->next_offset();
    }
    sync_through(end);
}

uint64_t Log::start_offset() const {
    std::lock_guard lock(mutex_);
    return segments_.front()->base_offset();
}

size_t Log::segment_count() const {
    std::lock_guard lock(mutex_);
    return segments_.size();
}

void Log::throw_if_outside_locked(uint64_t offset) const {
    const uint64_t start = segments_.front()->base_offset();
    if (offset >= start && offset <= readable_.offset) return;
    throw Error(ErrorCode::kOffsetOutOfRange, "offset " + std::to_string(offset) + " is outside " +
                                                  std::to_string(start) + ".." + std::to_string(readable_.offset));
}

// For a record that exists and may be read.
Log::Place Log::place_locked(uint64_t offset) const {
    const auto after = std::upper_bound(segments_.begin(), segments_.end(), offset,
                                        [](uint64_t value, const auto& s) { return value < s->base_offset(); });
    Place place;
    place.segment = *std::prev(after);
    place.hint = place.segment->index_floor(offset);
    place.limit = place.segment->base_offset() == readable_.segment_base ? readable_.position : place.segment->size();
    return place;
}

Log::ReadResult Log::read(uint64_t offset, uint64_t max_bytes, uint64_t before) const {
    ReadResult result;
    Place place;
    std::optional<Place> stop;
    {
        std::lock_guard lock(mutex_);
        throw_if_outside_locked(offset);
        result.start_offset = segments_.front()->base_offset();
        result.end_offset = readable_.offset;
        if (offset >= std::min(before, result.end_offset)) return result;
        place = place_locked(offset);
        if (before < result.end_offset) stop = place_locked(before);
    }
    // From here on we only look at bytes that can no longer change.
    const uint64_t position = place.segment->find_position(offset, place.hint, place.limit);
    uint64_t end = place.limit;
    if (stop && stop->segment == place.segment) end = stop->segment->find_position(before, stop->hint, stop->limit);
    const uint64_t length = std::max(max_bytes, place.segment->record_size_at(position));
    result.data = place.segment->slice(position, std::min(length, end - position));
    return result;
}

std::optional<uint32_t> Log::checksum_before(uint64_t offset) const {
    Place place;
    {
        std::lock_guard lock(mutex_);
        throw_if_outside_locked(offset);
        if (offset == segments_.front()->base_offset()) return std::nullopt;
        place = place_locked(offset - 1);
    }
    return place.segment->checksum_at(place.segment->find_position(offset - 1, place.hint, place.limit));
}

Record Log::read_one(uint64_t offset) const {
    const ReadResult result = read(offset, 1);
    if (result.data.length == 0) throw Error(ErrorCode::kOffsetOutOfRange, "no record at this offset yet");
    std::vector<Record> records = decode_records(read_slice(result.data));
    if (records.empty()) throw Error(ErrorCode::kCorruptData, "record is cut off");
    return std::move(records.front());
}

size_t Log::enforce_retention(int64_t now, uint64_t before) {
    if (options_.retention_bytes < 0 && options_.retention_ms < 0) return 0;

    std::lock_guard deleting(delete_mutex_);
    std::vector<std::shared_ptr<Segment>> expired;
    {
        std::lock_guard lock(mutex_);
        if (failed_) return 0;
        const auto too_old = [&](const Segment& s) {
            return options_.retention_ms >= 0 && now - s.modified_ms() > options_.retention_ms;
        };
        // A quiet topic would otherwise keep its last segment for ever. Not during
        // a flush, which could be told about a failure that this one then misses;
        // the next round will do.
        const Mark end = end_mark_locked();
        if (!flushing_ && end.position > 0 && readable_.offset == end.offset && too_old(*segments_.back())) {
            roll_locked();
            set_readable_locked(end_mark_locked());
            synced_offset_.store(end.offset, std::memory_order_release);
        }

        uint64_t total = 0;
        for (const auto& segment : segments_) total += segment->size();
        while (segments_.size() > 1 && segments_.front()->base_offset() < readable_.segment_base &&
               segments_[1]->base_offset() <= before) {
            const Segment& oldest = *segments_.front();
            const bool too_big = options_.retention_bytes >= 0 &&
                                 total - oldest.size() >= static_cast<uint64_t>(options_.retention_bytes);
            if (!too_big && !too_old(oldest)) break;
            total -= oldest.size();
            expired.push_back(segments_.front());
            segments_.erase(segments_.begin());
        }
    }
    // Readers holding a slice keep the file open until they are done with it.
    for (const auto& segment : expired) {
        segment->remove_files();
        // One after the other: if a power cut brought an older file back but not
        // the one after it, the log would have a hole.
        sync_dir(dir_);
    }
    return expired.size();
}

void Log::restart_at(uint64_t offset) {
    std::lock_guard deleting(delete_mutex_);
    std::unique_lock lock(mutex_);
    // A flush that is still running would report the old end when it is done.
    flush_done_.wait(lock, [&] { return !flushing_; });
    throw_if_failed_locked();
    if (offset <= segments_.back()->next_offset()) {
        throw Error(ErrorCode::kInvalidArgument, "a log can only start again after its end");
    }
    // The oldest first and one after the other, so that what is left after a
    // power cut has no hole. Everybody has to wait for this, but it is rare.
    try {
        for (const auto& segment : segments_) {
            segment->remove_files();
            sync_dir(dir_);
        }
        segments_ = {Segment::create(dir_, offset, options_.index_interval_bytes)};
    } catch (...) {
        failed_ = true;
        throw;
    }
    set_readable_locked(end_mark_locked());
    synced_offset_.store(offset, std::memory_order_release);
}

}  // namespace mk
