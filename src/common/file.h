#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

namespace mk {

// Owns a file descriptor and closes it exactly once.
class UniqueFd {
public:
    UniqueFd() = default;
    explicit UniqueFd(int fd) : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(UniqueFd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = std::exchange(other.fd_, -1);
        }
        return *this;
    }

    int get() const { return fd_; }
    bool valid() const { return fd_ >= 0; }
    void reset();

private:
    int fd_ = -1;
};

// A range of bytes inside an open file. `owner` keeps the file open, so the
// range stays readable even if the file is deleted from disk meanwhile.
struct FileSlice {
    std::shared_ptr<const void> owner;
    int fd = -1;
    uint64_t position = 0;
    uint64_t length = 0;
};

// Throws a kStorage error that includes the reason from errno.
[[noreturn]] void throw_errno(const std::string& what);

UniqueFd open_file(const std::filesystem::path& path, int flags);

// Writes everything, however many calls that takes.
void pwrite_all(int fd, std::string_view data, uint64_t position);

// Reads up to `size` bytes; returns fewer only when the file ends first.
size_t pread_up_to(int fd, char* data, size_t size, uint64_t position);
std::string read_slice(const FileSlice& slice);

uint64_t file_size(int fd);

// Blocks until the data is on the disk itself, not just in Linux's memory.
void sync_file(int fd);
// A new, renamed or deleted file is only durable once its folder is synced.
void sync_dir(const std::filesystem::path& dir);
UniqueFd open_dir(const std::filesystem::path& dir);
void sync_dir(const UniqueFd& dir);

// Replaces a file so that a crash leaves either the old or the new contents.
void write_file_atomically(const std::filesystem::path& path, std::string_view contents);
void write_file_atomically(const std::filesystem::path& path, const FileSlice& contents);

int64_t now_ms();

}  // namespace mk
