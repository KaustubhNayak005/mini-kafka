// What happens when the disk itself fails. These tests replace a few system
// calls with versions that fail on request, which works for a whole program
// only. That is why they are not part of log_test.

#include <dlfcn.h>
#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <functional>
#include <optional>
#include <thread>

#include "storage/log.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

// A hook gets the call first. It returns a result, or nothing to let the real
// call go ahead.
std::function<std::optional<int>(int fd)> on_fdatasync;
std::function<std::optional<int>(int fd)> on_fsync;
std::function<std::optional<ssize_t>(int fd, const void* data, size_t size, off_t position)> on_pwrite;
std::function<std::optional<int>(int fd)> on_ftruncate;
std::function<void(const std::string& path)> on_unlink;
std::function<std::optional<int>()> on_open;

template <typename F>
F real(const char* name) {
    return reinterpret_cast<F>(::dlsym(RTLD_NEXT, name));
}

int fail(int code) {
    errno = code;
    return -1;
}

std::string path_of(int fd) {
    std::error_code ignored;
    return fs::read_symlink("/proc/self/fd/" + std::to_string(fd), ignored).string();
}

}  // namespace

extern "C" int fdatasync(int fd) {
    static const auto next = real<int (*)(int)>("fdatasync");
    if (on_fdatasync) {
        if (const auto result = on_fdatasync(fd)) return *result;
    }
    return next(fd);
}

extern "C" int fsync(int fd) {
    static const auto next = real<int (*)(int)>("fsync");
    if (on_fsync) {
        if (const auto result = on_fsync(fd)) return *result;
    }
    return next(fd);
}

extern "C" ssize_t pwrite(int fd, const void* data, size_t size, off_t position) {
    static const auto next = real<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
    if (on_pwrite) {
        if (const auto result = on_pwrite(fd, data, size, position)) return *result;
    }
    return next(fd, data, size, position);
}

extern "C" int ftruncate(int fd, off_t size) noexcept {
    static const auto next = real<int (*)(int, off_t)>("ftruncate");
    if (on_ftruncate) {
        if (const auto result = on_ftruncate(fd)) return *result;
    }
    return next(fd, size);
}

extern "C" int unlink(const char* path) noexcept {
    static const auto next = real<int (*)(const char*)>("unlink");
    if (on_unlink) on_unlink(path);
    return next(path);
}

extern "C" int open(const char* path, int flags, ...) {
    static const auto next = real<int (*)(const char*, int, ...)>("open");
    if (on_open) {
        if (const auto result = on_open()) return *result;
    }
    va_list rest;
    va_start(rest, flags);
    const mode_t mode = (flags & O_CREAT) != 0 ? va_arg(rest, mode_t) : 0;
    va_end(rest);
    return next(path, flags, mode);
}

namespace {

thread_local bool t_starts_new_segment = false;

class DiskFault : public testing::Test {
protected:
    ~DiskFault() override { work_again(); }

    static void work_again() {
        on_fdatasync = nullptr;
        on_fsync = nullptr;
        on_pwrite = nullptr;
        on_ftruncate = nullptr;
        on_unlink = nullptr;
        on_open = nullptr;
    }

    static LogOptions options(FsyncMode fsync, uint64_t segment_bytes = 1000) {
        LogOptions options;
        options.fsync = fsync;
        options.segment_bytes = segment_bytes;
        options.index_interval_bytes = 100;
        return options;
    }

    static uint64_t append(Log& log, size_t size) {
        std::vector<Record> one{make_record(std::string(size, 'x'))};
        return log.append(one);
    }

    static size_t count(const Log& log) {
        size_t records = 0;
        for (uint64_t at = log.start_offset(); at < log.end_offset(); ++records) at = log.read_one(at).offset + 1;
        return records;
    }

    TempDir dir_;
};

}  // namespace

// Linux reports a failed write only once per open file. If two threads flush
// the same file at the same time, one of them hears "fine". It must not believe
// that when the other one was told the truth.
TEST_F(DiskFault, AFailedFlushIsNotMissedWhenASegmentEndsAtTheSameTime) {
    Log log(dir_.path(), options(FsyncMode::kAlways));
    append(log, 300);

    std::atomic<int> inside{0};
    std::atomic<bool> reported{false};
    on_fdatasync = [&](int) -> std::optional<int> {
        ++inside;
        eventually([&] { return inside >= 2; });
        if (t_starts_new_segment) {
            reported = true;
            return fail(EIO);
        }
        eventually([&] { return reported.load(); });
        return 0;
    };
    ErrorCode first = ErrorCode::kNone;
    ErrorCode second = ErrorCode::kNone;
    std::thread flushing([&] { first = error_of([&] { append(log, 300); }); });
    ASSERT_TRUE(eventually([&] { return inside == 1; }));
    std::thread rolling([&] {
        t_starts_new_segment = true;
        second = error_of([&] { append(log, 900); });
    });
    flushing.join();
    rolling.join();

    EXPECT_EQ(first, ErrorCode::kStorage);
    EXPECT_EQ(second, ErrorCode::kStorage);
    EXPECT_EQ(log.end_offset(), 1u) << "nobody may read what was never saved";
}

TEST_F(DiskFault, AConfirmedMessageCanBeReadAtOnce) {
    on_fdatasync = [](int) { return 0; };  // a very fast disk makes the race likely
    Log log(dir_.path(), options(FsyncMode::kAlways, 1 << 20));
    std::atomic<int> too_early{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < 8; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < 4000; ++i) {
                const uint64_t offset = append(log, 20);
                if (log.end_offset() <= offset) ++too_early;
            }
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(too_early, 0);
}

// While one flush is running, the messages of all other writers gather for the
// next one. Without sharing, this would take 320 flushes.
TEST_F(DiskFault, WritersShareFlushes) {
    constexpr int kWriters = 16;
    constexpr int kEach = 20;
    Log log(dir_.path(), options(FsyncMode::kAlways, 1 << 20));
    std::atomic<int> flushes{0};
    on_fdatasync = [&](int) {
        ++flushes;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        return 0;
    };
    std::vector<std::thread> threads;
    for (int t = 0; t < kWriters; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < kEach; ++i) append(log, 20);
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(log.end_offset(), static_cast<uint64_t>(kWriters * kEach));
    EXPECT_LT(flushes, kWriters * kEach / 4);
}

TEST_F(DiskFault, AFailedFlushReachesEveryoneWaitingForIt) {
    Log log(dir_.path(), options(FsyncMode::kAlways, 1 << 20));
    std::atomic<int> written{0};
    std::atomic<int> refused{0};
    on_pwrite = [&](int fd, const void*, size_t, off_t) -> std::optional<ssize_t> {
        if (path_of(fd).ends_with(".log")) ++written;
        return std::nullopt;
    };
    on_fdatasync = [&](int) {
        eventually([&] { return written >= 5; });
        return fail(EIO);
    };
    std::vector<std::thread> threads;
    for (int t = 0; t < 5; ++t) {
        threads.emplace_back([&] {
            if (error_of([&] { append(log, 20); }) == ErrorCode::kStorage) ++refused;
        });
    }
    for (std::thread& thread : threads) thread.join();
    EXPECT_EQ(refused, 5);
    EXPECT_EQ(log.end_offset(), 0u) << "nobody may read what was never saved";
}

// The end of its log is what a follower will report to the leader. It must not
// claim a record that its disk does not have.
TEST_F(DiskFault, ACopyCountsOnlyOnceItIsOnTheDisk) {
    const TempDir leader_dir;
    Log leader(leader_dir.path(), options(FsyncMode::kNever));
    append(leader, 20);
    append(leader, 20);
    const auto from = [&](uint64_t offset) { return read_slice(leader.read(offset, 1).data); };

    Log follower(dir_.path(), options(FsyncMode::kAlways));
    std::optional<uint64_t> end_during_flush;
    on_fdatasync = [&](int) {
        end_during_flush = follower.end_offset();
        return 0;
    };
    EXPECT_EQ(follower.append_copy(from(0)), 1u);
    EXPECT_EQ(end_during_flush, 0u);
    EXPECT_EQ(follower.end_offset(), 1u);

    on_fdatasync = [](int) { return fail(EIO); };
    EXPECT_EQ(error_of([&] { follower.append_copy(from(1)); }), ErrorCode::kStorage);
    EXPECT_EQ(follower.end_offset(), 1u);
    work_again();
    EXPECT_EQ(error_of([&] { follower.append_copy(from(1)); }), ErrorCode::kStorage) << "stopped until a restart";
}

// Half of a batch is in the file and cannot be removed again. Anything written
// after it would be mixed up with it, so the partition has to stop.
TEST_F(DiskFault, AWriteThatCannotBeUndoneStopsThePartition) {
    {
        Log log(dir_.path(), options(FsyncMode::kNever));
        append(log, 10);
        bool half_written = false;
        on_pwrite = [&](int fd, const void* data, size_t size, off_t position) -> std::optional<ssize_t> {
            if (half_written) return fail(EIO);
            half_written = true;
            static const auto next = real<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
            return next(fd, data, size / 2, position);
        };
        on_ftruncate = [](int) { return fail(EIO); };
        std::vector<Record> batch{make_record("a"), make_record("b"), make_record("c")};
        EXPECT_EQ(error_of([&] { log.append(batch); }), ErrorCode::kStorage);
        work_again();
        EXPECT_EQ(error_of([&] { append(log, 10); }), ErrorCode::kStorage);
        EXPECT_EQ(count(log), 1u);
    }
    Log log(dir_.path(), options(FsyncMode::kNever));
    const uint64_t next = log.end_offset();
    EXPECT_EQ(append(log, 10), next);
    EXPECT_EQ(count(log), next + 1);
}

// The messages are all there; only the indexes cannot be written.
TEST_F(DiskFault, StartsOnAFullDisk) {
    {
        Log log(dir_.path(), options(FsyncMode::kNever));
        for (int i = 0; i < 30; ++i) append(log, 100);
        ASSERT_GT(log.segment_count(), 2u);
    }
    for (const auto& entry : fs::directory_iterator(dir_.path())) {
        if (entry.path().extension() == ".index") fs::remove(entry.path());
    }
    on_pwrite = [](int fd, const void*, size_t, off_t) -> std::optional<ssize_t> {
        if (path_of(fd).ends_with(".index")) return fail(ENOSPC);
        return std::nullopt;
    };
    Log log(dir_.path(), options(FsyncMode::kNever));
    EXPECT_EQ(count(log), 30u);
    work_again();
    for (int i = 0; i < 30; ++i) append(log, 100);
    EXPECT_EQ(count(log), 60u);
}

// The last start may have been cut short just after it made a new file, before
// the folder was saved. Messages in a file that can vanish are not safe.
TEST_F(DiskFault, RecoveryAlsoSavesTheFolder) {
    { Log log(dir_.path(), options(FsyncMode::kAlways)); }
    std::vector<std::string> saved;
    on_fsync = [&](int fd) -> std::optional<int> {
        saved.push_back(path_of(fd));
        return std::nullopt;
    };
    const Log log(dir_.path(), options(FsyncMode::kAlways));
    EXPECT_THAT(saved, testing::Contains(fs::canonical(dir_.path()).string()));
}

// If the second file were gone after a power cut but the first one back, the
// log would have a hole.
TEST_F(DiskFault, OldSegmentsAreDeletedOneByOne) {
    LogOptions keep_little = options(FsyncMode::kNever);
    keep_little.retention_bytes = 1;
    Log log(dir_.path(), keep_little);
    for (int i = 0; i < 40; ++i) append(log, 100);
    std::string events;
    on_unlink = [&](const std::string& path) {
        if (path.ends_with(".log")) events += 'd';
    };
    on_fsync = [&](int) -> std::optional<int> {
        events += 's';
        return std::nullopt;
    };
    const size_t deleted = log.enforce_retention(now_ms());
    ASSERT_GT(deleted, 2u);
    std::string expected;
    for (size_t i = 0; i < deleted; ++i) expected += "ds";
    EXPECT_EQ(events, expected);
}

// Too many open files is a passing problem and must not stop a partition for
// good, however far starting a new segment got.
TEST_F(DiskFault, RunningOutOfFileDescriptorsPasses) {
    for (int spare = 0; spare < 4; ++spare) {
        SCOPED_TRACE(spare);
        const TempDir dir;
        size_t written = 1;
        {
            Log log(dir.path(), options(FsyncMode::kNever));
            append(log, 600);
            int opened = 0;
            on_open = [&] { return ++opened > spare ? std::optional<int>(fail(EMFILE)) : std::nullopt; };
            const ErrorCode error = error_of([&] { append(log, 600); });
            work_again();
            if (error == ErrorCode::kNone) ++written;
            append(log, 600);
            append(log, 10);
            written += 2;
            EXPECT_EQ(count(log), written);
        }
        const Log log(dir.path(), options(FsyncMode::kNever));
        EXPECT_EQ(count(log), written);
    }
}

// The new file exists, but whether it would survive a power cut is unknown.
// Going on in the old segment could then hide what is written there.
TEST_F(DiskFault, AFolderThatCannotBeSavedStopsThePartition) {
    {
        Log log(dir_.path(), options(FsyncMode::kNever));
        append(log, 600);
        on_fsync = [](int) { return fail(EIO); };
        EXPECT_EQ(error_of([&] { append(log, 600); }), ErrorCode::kStorage);
        work_again();
        EXPECT_EQ(error_of([&] { append(log, 10); }), ErrorCode::kStorage);
        EXPECT_EQ(count(log), 1u);
    }
    Log log(dir_.path(), options(FsyncMode::kNever));
    EXPECT_EQ(append(log, 10), 1u);
    EXPECT_EQ(count(log), 2u);
}
