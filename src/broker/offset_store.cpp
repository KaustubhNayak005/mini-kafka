#include "broker/offset_store.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>

#include "common/bytes.h"
#include "common/error.h"
#include "storage/record.h"
#include "storage/segment.h"

namespace mk {
namespace {

// The size depends only on the key, which keeps the live_bytes_ sum simple.
std::string encode(const OffsetStore::Key& key, const OffsetStore::Progress& progress) {
    ByteWriter k;
    k.str(key.group);
    k.str(key.topic);
    k.num(key.partition);
    ByteWriter v;
    v.num(progress.offset);
    v.num(progress.attempts);

    Record record;
    record.timestamp_ms = now_ms();
    record.key = k.take();
    record.value = v.take();
    std::string out;
    encode_record(out, record);
    return out;
}

std::pair<OffsetStore::Key, OffsetStore::Progress> decode(std::string_view bytes) {
    const Record record = decode_record(bytes);
    ByteReader k(record.key);
    OffsetStore::Key key;
    key.group = k.str();
    key.topic = k.str();
    key.partition = k.num<uint32_t>();
    k.expect_end();
    ByteReader v(record.value);
    OffsetStore::Progress progress;
    progress.offset = v.num<uint64_t>();
    progress.attempts = v.num<uint32_t>();
    v.expect_end();
    return {std::move(key), progress};
}

}  // namespace

OffsetStore::OffsetStore(std::filesystem::path file, uint64_t compact_at_bytes)
    : path_(std::move(file)), compact_at_bytes_(compact_at_bytes), next_compaction_(compact_at_bytes) {
    const bool is_new = !std::filesystem::exists(path_);
    fd_ = std::make_shared<UniqueFd>(open_file(path_, O_RDWR | O_CREAT));
    if (is_new) sync_dir(path_.parent_path());
    load();
}

void OffsetStore::load() {
    const uint64_t found = file_size(fd_->get());
    RecordScanner scanner(fd_->get(), 0, found);
    while (scanner.next()) {
        try {
            auto [key, progress] = decode(scanner.bytes());
            if (progress_.insert_or_assign(std::move(key), progress).second) live_bytes_ += scanner.bytes().size();
        } catch (const Error&) {
            // The checksum is right, so this is no accident on the disk.
            throw Error(ErrorCode::kCorruptData, path_.string() + " was not written by this version of the broker");
        }
        size_ = scanner.next_position();
    }
    if (size_ < found) {
        // Forgetting progress is safe: the messages are delivered again.
        truncated_bytes_ = found - size_;
        if (::ftruncate(fd_->get(), static_cast<off_t>(size_)) != 0) throw_errno("truncate " + path_.string());
    }
}

std::optional<OffsetStore::Progress> OffsetStore::get(const Key& key) const {
    std::lock_guard lock(mutex_);
    const auto it = progress_.find(key);
    if (it == progress_.end()) return std::nullopt;
    return it->second;
}

std::vector<std::pair<OffsetStore::Key, OffsetStore::Progress>> OffsetStore::all() const {
    std::lock_guard lock(mutex_);
    return {progress_.begin(), progress_.end()};
}

void OffsetStore::put(const Key& key, const Progress& progress) {
    const std::string bytes = encode(key, progress);
    std::lock_guard lock(mutex_);
    if (!fd_) reopen_locked();
    try {
        pwrite_all(fd_->get(), bytes, size_);
    } catch (const Error&) {
        if (::ftruncate(fd_->get(), static_cast<off_t>(size_)) != 0) throw_errno("undo a failed write");
        throw;
    }
    size_ += bytes.size();
    dirty_ = true;
    if (progress_.insert_or_assign(key, progress).second) live_bytes_ += bytes.size();
    if (size_ >= next_compaction_ && size_ >= 2 * live_bytes_) compact_locked();
}

void OffsetStore::reopen_locked() {
    fd_ = std::make_shared<UniqueFd>(open_file(path_, O_RDWR));
    size_ = file_size(fd_->get());
}

// Never throws: the caller's change is already saved, with or without this.
void OffsetStore::compact_locked() {
    std::string contents;
    contents.reserve(live_bytes_);
    for (const auto& [key, progress] : progress_) contents += encode(key, progress);
    try {
        write_file_atomically(path_, contents);
        dirty_ = false;
    } catch (const Error& e) {
        std::fprintf(stderr, "cannot shrink %s: %s\n", path_.c_str(), e.what());
    }
    // Even a failure may come after the rename, so open whichever file is
    // there now. Both hold the same progress. Writing on into a replaced file
    // would lose every later commit.
    fd_.reset();
    try {
        reopen_locked();
    } catch (const Error& e) {
        std::fprintf(stderr, "cannot reopen %s: %s\n", path_.c_str(), e.what());  // put() tries again
    }
    next_compaction_ = std::max(compact_at_bytes_, 2 * size_);
}

void OffsetStore::flush() {
    std::shared_ptr<UniqueFd> fd;
    {
        std::lock_guard lock(mutex_);
        if (!dirty_ || !fd_) return;
        fd = fd_;
        dirty_ = false;
    }
    try {
        sync_file(fd->get());
    } catch (const Error&) {
        std::lock_guard lock(mutex_);
        dirty_ = true;
        throw;
    }
}

uint64_t OffsetStore::file_bytes() const {
    std::lock_guard lock(mutex_);
    return size_;
}

}  // namespace mk
