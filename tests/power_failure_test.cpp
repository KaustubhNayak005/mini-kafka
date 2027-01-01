// What is on the disk after a power failure? Everything that was flushed, and
// any part of what was not. kill -9 cannot test that, because Linux survives
// it. So this program plays the disk itself: it records every change that a log
// makes to its files, pulls the plug after each one, builds several of the disks
// that could be left behind, and starts the log on them.

#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdarg>
#include <cstdlib>
#include <map>
#include <random>

#include "storage/log.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

enum class Kind { kCreate, kWrite, kTruncate, kFlushFile, kRename, kRemove, kFlushFolder, kPromise };

struct Change {
    Kind kind;
    int file = -1;           // number of the file: names can change, and be used again
    std::string name{};      // kCreate, kRename, kRemove
    std::string new_name{};  // kRename
    uint64_t position = 0;
    std::string data{};
    // kPromise: consumers can now read the records from `start` up to `end`.
    uint64_t start = 0;
    uint64_t end = 0;
};

struct Killed {};

// Everything that happened in one folder.
class Recorder {
public:
    explicit Recorder(const fs::path& folder) : folder_(fs::canonical(folder).string()) {}

    bool covers(const std::string& path) const { return path.starts_with(folder_); }
    bool dead() const { return dead_; }

    int new_file(int fd) { return numbers_[inode(fd)] = next_number_++; }
    int file(int fd) const { return numbers_.at(inode(fd)); }

    void add(Change change) { changes.push_back(std::move(change)); }

    // The program dies at one of its next changes, and the power fails later.
    void kill_in(int steps) { steps_to_live_ = steps; }
    bool dies_now() {
        if (steps_to_live_ < 0 || steps_to_live_-- > 0) return false;
        return dead_ = true;
    }
    void live_again() { dead_ = false; }

    std::vector<Change> changes;

private:
    static ino_t inode(int fd) {
        struct stat info{};
        if (::fstat(fd, &info) != 0) throw_errno("fstat");
        return info.st_ino;
    }

    std::string folder_;
    std::map<ino_t, int> numbers_;
    int next_number_ = 0;
    int steps_to_live_ = -1;
    bool dead_ = false;  // destructors still run, but a dead program changes nothing
};

Recorder* g_recorder = nullptr;

template <typename F>
F real(const char* name) {
    return reinterpret_cast<F>(::dlsym(RTLD_NEXT, name));
}

std::string file_name(const std::string& path) {
    return fs::path(path).filename().string();
}

std::string path_of(int fd) {
    std::error_code ignored;
    return fs::read_symlink("/proc/self/fd/" + std::to_string(fd), ignored).string();
}

bool recorded(const std::string& path) {
    return g_recorder != nullptr && g_recorder->covers(path);
}

int flush(int fd, Kind kind) {
    if (!recorded(path_of(fd))) return 0;  // nobody pulls a real plug, so save the time
    if (g_recorder->dead()) return 0;
    if (g_recorder->dies_now()) throw Killed{};
    g_recorder->add({.kind = kind, .file = kind == Kind::kFlushFile ? g_recorder->file(fd) : -1});
    return 0;
}

}  // namespace

extern "C" int open(const char* path, int flags, ...) {
    static const auto next = real<int (*)(const char*, int, ...)>("open");
    va_list rest;
    va_start(rest, flags);
    const mode_t mode = (flags & O_CREAT) != 0 ? va_arg(rest, mode_t) : 0;
    va_end(rest);
    if ((flags & (O_CREAT | O_TRUNC)) == 0 || !recorded(path)) return next(path, flags, mode);
    if (g_recorder->dead() || g_recorder->dies_now()) throw Killed{};
    const bool existed = ::access(path, F_OK) == 0;
    const int fd = next(path, flags, mode);
    if (fd < 0) return fd;
    if (!existed) {
        g_recorder->add({.kind = Kind::kCreate, .file = g_recorder->new_file(fd), .name = file_name(path)});
    } else if ((flags & O_TRUNC) != 0) {
        g_recorder->add({.kind = Kind::kTruncate, .file = g_recorder->file(fd)});
    }
    return fd;
}

extern "C" ssize_t pwrite(int fd, const void* data, size_t size, off_t position) {
    static const auto next = real<ssize_t (*)(int, const void*, size_t, off_t)>("pwrite");
    if (!recorded(path_of(fd))) return next(fd, data, size, position);
    if (g_recorder->dead()) return static_cast<ssize_t>(size);
    const bool dies = g_recorder->dies_now();
    if (dies) size /= 2;
    g_recorder->add({.kind = Kind::kWrite,
                     .file = g_recorder->file(fd),
                     .position = static_cast<uint64_t>(position),
                     .data = std::string(static_cast<const char*>(data), size)});
    const ssize_t written = next(fd, data, size, position);
    if (dies) throw Killed{};
    return written;
}

extern "C" int ftruncate(int fd, off_t size) noexcept {
    static const auto next = real<int (*)(int, off_t)>("ftruncate");
    if (recorded(path_of(fd))) {
        if (g_recorder->dead()) return 0;
        const auto length = static_cast<uint64_t>(size);
        g_recorder->add({.kind = Kind::kTruncate, .file = g_recorder->file(fd), .position = length});
    }
    return next(fd, size);
}

extern "C" int fdatasync(int fd) {
    return flush(fd, Kind::kFlushFile);
}

extern "C" int fsync(int fd) {
    return flush(fd, Kind::kFlushFolder);  // the log uses fsync for folders only
}

extern "C" int rename(const char* from, const char* to) noexcept {
    static const auto next = real<int (*)(const char*, const char*)>("rename");
    if (recorded(from)) {
        if (g_recorder->dead()) return 0;
        g_recorder->add({.kind = Kind::kRename, .name = file_name(from), .new_name = file_name(to)});
    }
    return next(from, to);
}

extern "C" int unlink(const char* path) noexcept {
    static const auto next = real<int (*)(const char*)>("unlink");
    if (recorded(path)) {
        if (g_recorder->dead()) return 0;
        g_recorder->add({.kind = Kind::kRemove, .name = file_name(path)});
    }
    return next(path);
}

extern "C" int remove(const char* path) noexcept {
    return ::unlink(path);  // std::filesystem::remove() comes this way
}

namespace {

struct Disk {
    std::map<int, std::string> files;
    std::map<std::string, int> folder;

    void change_folder(const Change& change) {
        if (change.kind == Kind::kCreate) {
            folder[change.name] = change.file;
        } else if (const auto it = folder.find(change.name); it != folder.end()) {
            if (change.kind == Kind::kRename) folder[change.new_name] = it->second;
            folder.erase(change.name);
        }
    }

    // Only the part of the data from `from` to `to` arrives.
    void change_file(const Change& change, size_t from, size_t to) {
        std::string& contents = files[change.file];
        if (change.kind == Kind::kTruncate) return contents.resize(change.position);
        contents.resize(std::max<size_t>(contents.size(), change.position + to));
        contents.replace(change.position + from, to - from, change.data, from, to - from);
    }
    void change_file(const Change& change) { change_file(change, 0, change.data.size()); }

    void put_into(const fs::path& dir) const {
        for (const auto& [name, file] : folder) {
            const auto contents = files.find(file);
            write_file(dir / name, contents != files.end() ? contents->second : "");
        }
    }
};

// What is certain and what is not at one moment.
class Moment {
public:
    void add(const Change& change) {
        switch (change.kind) {
            case Kind::kCreate:
            case Kind::kRename:
            case Kind::kRemove: folder_changes_.push_back(&change); break;
            case Kind::kWrite:
            case Kind::kTruncate: file_changes_[change.file].push_back(&change); break;
            case Kind::kFlushFile:
                for (const Change* c : file_changes_[change.file]) saved_.change_file(*c);
                file_changes_.erase(change.file);
                break;
            case Kind::kFlushFolder:
                for (const Change* c : folder_changes_) saved_.change_folder(*c);
                folder_changes_.clear();
                break;
            case Kind::kPromise:
                start = change.start;
                end = change.end;
                break;
        }
    }

    Disk nothing_more_arrived() const { return saved_; }

    Disk everything_arrived() const {
        Disk disk = saved_;
        for (const Change* c : folder_changes_) disk.change_folder(*c);
        for (const auto& [file, changes] : file_changes_) {
            for (const Change* c : changes) disk.change_file(*c);
        }
        return disk;
    }

    // Disks write small blocks, in any order. The new size of a file can arrive
    // without the data, which then reads as zeros.
    Disk something_arrived(std::mt19937& random) const {
        constexpr size_t kBlock = 64;
        const auto coin = [&] { return random() % 2 == 0; };
        Disk disk = saved_;
        for (const Change* c : folder_changes_) {
            if (coin()) disk.change_folder(*c);
        }
        for (const auto& [file, changes] : file_changes_) {
            for (const Change* c : changes) {
                if (c->kind == Kind::kTruncate) {
                    if (coin()) disk.change_file(*c);
                    continue;
                }
                std::string& contents = disk.files[file];
                if (coin()) contents.resize(std::max<size_t>(contents.size(), c->position + c->data.size()));
                for (size_t from = 0; from < c->data.size();) {
                    const size_t block_end = ((c->position + from) / kBlock + 1) * kBlock - c->position;
                    const size_t to = std::min(block_end, c->data.size());
                    if (coin()) disk.change_file(*c, from, to);
                    from = to;
                }
            }
        }
        return disk;
    }

    uint64_t start = 0;
    uint64_t end = 0;

private:
    Disk saved_;
    std::vector<const Change*> folder_changes_;
    std::map<int, std::vector<const Change*>> file_changes_;
};

struct Case {
    const char* name;
    FsyncMode fsync;
    bool killed_first;
    bool retention;
    bool copied = false;  // the records arrive as on a follower, already numbered
};

void PrintTo(const Case& c, std::ostream* out) {
    *out << c.name;
}

class PowerFailure : public testing::TestWithParam<Case> {
protected:
    static int runs() {
        const char* wanted = std::getenv("MK_POWER_RUNS");
        return wanted != nullptr ? std::atoi(wanted) : 4;
    }

    // Uses a log for a while and records what it does. Fills in `values`, the
    // promised records by offset.
    std::vector<Change> use_a_log(const LogOptions& options, std::mt19937& random, std::vector<std::string>& values) {
        const TempDir dir;
        Recorder recorder(dir.path());
        if (GetParam().killed_first) recorder.kill_in(static_cast<int>(random() % 60));
        for (int life = 0; life < 2; ++life) {
            g_recorder = &recorder;
            try {
                Log log(dir.path(), options);
                const auto promise = [&] {
                    // With fsync always, this is a promise that they stay.
                    for (uint64_t i = values.size(); i < log.end_offset(); ++i) values.push_back(log.read_one(i).value);
                    recorder.add({.kind = Kind::kPromise, .start = log.start_offset(), .end = log.end_offset()});
                };
                EXPECT_GE(log.end_offset(), values.size()) << "lost by kill -9";
                promise();
                for (int i = 0; i < 14; ++i) {
                    std::vector<Record> batch(1 + random() % 3);
                    for (Record& r : batch) r.value = std::to_string(random()) + std::string(random() % 90, 'v');
                    if (GetParam().copied) {
                        std::string fetched;
                        for (size_t k = 0; k < batch.size(); ++k) {
                            batch[k].offset = log.end_offset() + k;
                            encode_record(fetched, batch[k]);
                        }
                        log.append_copy(fetched);
                    } else {
                        log.append(batch);
                    }
                    promise();
                    if (GetParam().retention && random() % 4 == 0) {
                        // The old segments may go from here on, even if the kill
                        // comes before all of them are deleted.
                        const size_t before = recorder.changes.size();
                        promise();
                        const auto allow_deleting = [&] { recorder.changes[before].start = log.start_offset(); };
                        try {
                            log.enforce_retention(now_ms());
                        } catch (const Killed&) {
                            allow_deleting();
                            throw;
                        }
                        allow_deleting();
                    }
                }
            } catch (const Killed&) {}
            g_recorder = nullptr;
            recorder.live_again();
        }
        return std::move(recorder.changes);
    }

    static void start_on(const Disk& disk, const Moment& moment, const LogOptions& options,
                         const std::vector<std::string>& values) {
        const TempDir dir;
        disk.put_into(dir.path());
        Log log(dir.path(), options);
        ASSERT_LE(log.start_offset(), moment.start) << "lost the beginning";
        // Without fsync the newest records may be gone, but never any before them.
        if (options.fsync == FsyncMode::kAlways) {
            ASSERT_GE(log.end_offset(), moment.end) << "lost the end";
        }
        for (uint64_t i = log.start_offset(); i < log.end_offset(); ++i) {
            const Record record = log.read_one(i);  // throws if there is a hole or damage
            if (i < moment.end) {
                ASSERT_EQ(record.value, values[i]) << "offset " << i;
            }
        }
        const uint64_t next = log.end_offset();
        std::vector<Record> more{make_record("life goes on")};
        ASSERT_EQ(log.append(more), next);
        ASSERT_EQ(log.read_one(next).value, "life goes on");
    }
};

}  // namespace

TEST_P(PowerFailure, LeavesAWorkingLog) {
    size_t disks = 0;
    for (int run = 0; run < runs(); ++run) {
        std::mt19937 random(static_cast<uint32_t>(run));
        LogOptions options;
        options.fsync = GetParam().fsync;
        options.segment_bytes = 300 + random() % 300;
        options.index_interval_bytes = 80;
        if (GetParam().retention) options.retention_bytes = 400;
        std::vector<std::string> values;
        const std::vector<Change> changes = use_a_log(options, random, values);

        Moment moment;
        for (size_t i = 0; i < changes.size(); ++i) {
            moment.add(changes[i]);
            std::vector<Disk> possible{moment.nothing_more_arrived(), moment.everything_arrived()};
            for (int n = 0; n < 4; ++n) possible.push_back(moment.something_arrived(random));
            for (size_t n = 0; n < possible.size(); ++n) {
                SCOPED_TRACE("run " + std::to_string(run) + ", power fails after change " + std::to_string(i + 1) +
                             " of " + std::to_string(changes.size()) + ", disk " + std::to_string(n));
                ASSERT_NO_THROW(start_on(possible[n], moment, options, values));
                if (HasFatalFailure()) return;
                ++disks;
            }
        }
    }
    std::cout << "[ power    ] " << disks << " possible disks, all good\n";
}

// A follower that is too far behind deletes all it has and goes on further up.
// Wherever that is interrupted, what is left must be a log without a hole, and
// the follower must be able to finish.
TEST(PowerFailureOnAFollower, StartingOverLeavesNoHole) {
    constexpr uint64_t kOldEnd = 20;
    constexpr uint64_t kNewStart = 50;
    LogOptions options;
    options.segment_bytes = 300;
    options.index_interval_bytes = 80;
    const auto copy_one = [](Log& log) {
        Record record = make_record("message " + std::to_string(log.end_offset()) + std::string(40, '.'));
        record.offset = log.end_offset();
        std::string fetched;
        encode_record(fetched, record);
        log.append_copy(fetched);
    };
    const auto expect_good = [](const Log& log) {
        for (uint64_t i = log.start_offset(); i < log.end_offset(); ++i) {
            ASSERT_TRUE(log.read_one(i).value.starts_with("message " + std::to_string(i) + "."));
        }
    };

    const TempDir used;
    Recorder recorder(used.path());
    g_recorder = &recorder;
    size_t deleting_from = 0;
    size_t finished = 0;
    {
        Log log(used.path(), options);
        while (log.end_offset() < kOldEnd) copy_one(log);
        ASSERT_GT(log.segment_count(), 3u);
        deleting_from = recorder.changes.size();
        log.restart_at(kNewStart);
        finished = recorder.changes.size();
        while (log.end_offset() < kNewStart + 10) copy_one(log);
    }
    g_recorder = nullptr;

    std::mt19937 random(1);
    size_t disks = 0;
    size_t half_way = 0;
    Moment moment;
    for (size_t i = 0; i < recorder.changes.size(); ++i) {
        moment.add(recorder.changes[i]);
        if (i + 1 < deleting_from) continue;  // the other tests cover that part
        std::vector<Disk> possible{moment.nothing_more_arrived(), moment.everything_arrived()};
        for (int n = 0; n < 10; ++n) possible.push_back(moment.something_arrived(random));
        for (size_t n = 0; n < possible.size(); ++n) {
            SCOPED_TRACE("power fails after change " + std::to_string(i + 1) + ", disk " + std::to_string(n));
            const TempDir dir;
            possible[n].put_into(dir.path());
            Log log(dir.path(), options);
            ASSERT_NO_FATAL_FAILURE(expect_good(log));
            if (i + 1 >= finished) {
                ASSERT_EQ(log.start_offset(), kNewStart);
            } else if (log.start_offset() != kNewStart) {
                // All of the old end, or nothing at all.
                ASSERT_TRUE(log.end_offset() == kOldEnd || log.end_offset() == 0) << log.end_offset();
                if (log.start_offset() > 0) ++half_way;
                log.restart_at(kNewStart);
            }
            copy_one(log);
            ASSERT_EQ(log.start_offset(), kNewStart);
            ASSERT_NO_FATAL_FAILURE(expect_good(log));
            ++disks;
        }
    }
    EXPECT_GT(half_way, 0u) << "never interrupted in the middle";
    std::cout << "[ power    ] " << disks << " possible disks, all good\n";
}

constexpr Case kCases[] = {
    {"Always", FsyncMode::kAlways, false, false},
    {"AlwaysAfterAKill", FsyncMode::kAlways, true, false},
    {"AlwaysWithDeleting", FsyncMode::kAlways, false, true},
    {"AlwaysWithDeletingAfterAKill", FsyncMode::kAlways, true, true},
    {"Never", FsyncMode::kNever, false, false},
    {"NeverWithDeletingAfterAKill", FsyncMode::kNever, true, true},
    {"AlwaysOnAFollower", FsyncMode::kAlways, false, false, true},
    {"AlwaysOnAFollowerAfterAKill", FsyncMode::kAlways, true, false, true},
};
INSTANTIATE_TEST_SUITE_P(Fsync, PowerFailure, testing::ValuesIn(kCases),
                         [](const auto& test) { return test.param.name; });
