#include "common/file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <system_error>

#include "common/error.h"

namespace mk {

void UniqueFd::reset() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
}

void throw_errno(const std::string& what) {
    const int code = errno;
    throw Error(ErrorCode::kStorage, what + ": " + std::generic_category().message(code));
}

UniqueFd open_file(const std::filesystem::path& path, int flags) {
    UniqueFd fd(::open(path.c_str(), flags | O_CLOEXEC, 0644));
    if (!fd.valid()) throw_errno("open " + path.string());
    return fd;
}

void pwrite_all(int fd, std::string_view data, uint64_t position) {
    while (!data.empty()) {
        const ssize_t written = ::pwrite(fd, data.data(), data.size(), static_cast<off_t>(position));
        if (written < 0) {
            if (errno == EINTR) continue;
            throw_errno("write");
        }
        data.remove_prefix(static_cast<size_t>(written));
        position += static_cast<uint64_t>(written);
    }
}

size_t pread_up_to(int fd, char* data, size_t size, uint64_t position) {
    size_t total = 0;
    while (total < size) {
        const ssize_t got = ::pread(fd, data + total, size - total, static_cast<off_t>(position + total));
        if (got < 0) {
            if (errno == EINTR) continue;
            throw_errno("read");
        }
        if (got == 0) break;
        total += static_cast<size_t>(got);
    }
    return total;
}

std::string read_slice(const FileSlice& slice) {
    std::string out(slice.length, '\0');
    if (pread_up_to(slice.fd, out.data(), out.size(), slice.position) != out.size()) {
        throw Error(ErrorCode::kStorage, "file is shorter than expected");
    }
    return out;
}

uint64_t file_size(int fd) {
    struct stat info{};
    if (::fstat(fd, &info) != 0) throw_errno("fstat");
    return static_cast<uint64_t>(info.st_size);
}

void sync_file(int fd) {
    while (::fdatasync(fd) != 0) {
        if (errno != EINTR) throw_errno("fdatasync");
    }
}

UniqueFd open_dir(const std::filesystem::path& dir) {
    return open_file(dir, O_RDONLY | O_DIRECTORY);
}

void sync_dir(const UniqueFd& dir) {
    while (::fsync(dir.get()) != 0) {
        if (errno != EINTR) throw_errno("fsync of a folder");
    }
}

void sync_dir(const std::filesystem::path& dir) {
    sync_dir(open_dir(dir));
}

namespace {

template <typename Write>
void replace_file(const std::filesystem::path& path, Write&& write) {
    const std::filesystem::path temporary = path.string() + ".tmp";
    {
        const UniqueFd fd = open_file(temporary, O_WRONLY | O_CREAT | O_TRUNC);
        write(fd.get());
        sync_file(fd.get());
    }
    if (::rename(temporary.c_str(), path.c_str()) != 0) throw_errno("rename " + temporary.string());
    sync_dir(path.parent_path());
}

}  // namespace

void write_file_atomically(const std::filesystem::path& path, std::string_view contents) {
    replace_file(path, [&](int fd) { pwrite_all(fd, contents, 0); });
}

void write_file_atomically(const std::filesystem::path& path, const FileSlice& contents) {
    constexpr uint64_t kPiece = 1024 * 1024;  // it may be far too large for memory
    replace_file(path, [&](int fd) {
        for (uint64_t done = 0; done < contents.length; done += kPiece) {
            const uint64_t size = std::min(kPiece, contents.length - done);
            pwrite_all(fd, read_slice({nullptr, contents.fd, contents.position + done, size}), done);
        }
    });
}

int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

}  // namespace mk
