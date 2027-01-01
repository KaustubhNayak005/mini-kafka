#include "storage/log.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <random>
#include <thread>

#include "common/crc32c.h"
#include "test_util.h"

using namespace mk;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

constexpr uint64_t kPlenty = 1 << 20;

LogOptions small_segments(uint64_t segment_bytes = 400) {
    LogOptions options;
    options.segment_bytes = segment_bytes;
    options.index_interval_bytes = 100;
    options.fsync = FsyncMode::kNever;  // speed; durability has its own tests
    return options;
}

void append_values(Log& log, int from, int to) {
    for (int i = from; i < to; ++i) {
        std::vector<Record> one{make_record("value-" + std::to_string(i), "key-" + std::to_string(i % 3))};
        log.append(one);
    }
}

// Reads the whole log the way a consumer does: fetch, decode, move on.
std::vector<Record> read_all(const Log& log, uint64_t from, uint64_t max_bytes = kPlenty) {
    std::vector<Record> all;
    for (uint64_t offset = from; offset < log.end_offset();) {
        const std::vector<Record> part = decode_records(read_slice(log.read(offset, max_bytes).data));
        if (part.empty()) throw std::runtime_error("read made no progress");
        for (const Record& record : part) {
            if (record.offset != offset) throw std::runtime_error("offsets are not in sequence");
            all.push_back(record);
            ++offset;
        }
    }
    return all;
}

void expect_values(const Log& log, uint64_t from, int count) {
    const std::vector<Record> all = read_all(log, from);
    ASSERT_EQ(all.size(), static_cast<size_t>(count));
    for (int i = 0; i < count; ++i) {
        EXPECT_EQ(all[static_cast<size_t>(i)].value, "value-" + std::to_string(static_cast<int>(from) + i));
    }
}

std::vector<fs::path> files_with(const fs::path& dir, const std::string& extension) {
    std::vector<fs::path> files;
    for (const auto& entry : fs::directory_iterator(dir)) {
        if (entry.path().extension() == extension) files.push_back(entry.path());
    }
    std::sort(files.begin(), files.end());
    return files;
}

// The records of a log as they are on disk, whatever files they are in.
std::string stored_bytes(const fs::path& dir) {
    std::string all;
    for (const fs::path& file : files_with(dir, ".log")) all += read_file(file);
    return all;
}

// What a follower does: ask for what comes next, save it, ask again.
void copy_all(const Log& leader, Log& follower, uint64_t max_bytes = kPlenty) {
    for (uint64_t next = follower.end_offset(); next < leader.end_offset();) {
        const uint64_t before = next;
        next = follower.append_copy(read_slice(leader.read(next, max_bytes).data));
        if (next == before) throw std::runtime_error("copying made no progress");
    }
}

void make_older(const fs::path& path, int seconds) {
    struct stat info{};
    ASSERT_EQ(::stat(path.c_str(), &info), 0);
    const struct timespec times[2] = {{info.st_atim.tv_sec, 0}, {info.st_mtim.tv_sec - seconds, 0}};
    ASSERT_EQ(::utimensat(AT_FDCWD, path.c_str(), times, 0), 0);
}

}  // namespace

TEST(Log, StartsEmpty) {
    const TempDir dir;
    const Log log(dir.path(), {});
    EXPECT_EQ(log.start_offset(), 0u);
    EXPECT_EQ(log.end_offset(), 0u);
    EXPECT_EQ(log.read(0, kPlenty).data.length, 0u);
    EXPECT_EQ(error_of([&] { log.read(1, kPlenty); }), ErrorCode::kOffsetOutOfRange);
}

TEST(Log, SavesCloseReopenReadsBack) {
    const TempDir dir;
    {
        Log log(dir.path(), {});
        std::vector<Record> batch{make_record("hello", "k"), make_record(""), make_record("my second message")};
        batch[0].headers = {{"h", "1"}};
        EXPECT_EQ(log.append(batch), 0u);
        EXPECT_EQ(batch[2].offset, 2u);
        EXPECT_GT(batch[2].timestamp_ms, 0);
    }
    Log log(dir.path(), {});
    EXPECT_EQ(log.truncated_bytes(), 0u);
    const std::vector<Record> all = read_all(log, 0);
    ASSERT_EQ(all.size(), 3u);
    EXPECT_EQ(all[0].value, "hello");
    EXPECT_EQ(all[0].headers, (std::vector<Header>{{"h", "1"}}));
    EXPECT_EQ(all[2].value, "my second message");

    std::vector<Record> more{make_record("after restart")};
    EXPECT_EQ(log.append(more), 3u);
    EXPECT_EQ(log.read_one(3).value, "after restart");
}

TEST(Log, EmptyBatchChangesNothing) {
    const TempDir dir;
    Log log(dir.path(), {});
    append_values(log, 0, 2);
    std::vector<Record> none;
    EXPECT_EQ(log.append(none), 2u);
    EXPECT_EQ(log.end_offset(), 2u);
}

TEST(Log, SplitsIntoSegmentsAndFindsEveryOffset) {
    const TempDir dir;
    Log log(dir.path(), small_segments());
    append_values(log, 0, 200);
    EXPECT_GT(log.segment_count(), 10u);
    for (uint64_t offset = 0; offset < 200; ++offset) {
        EXPECT_EQ(log.read_one(offset).value, "value-" + std::to_string(offset));
    }
    expect_values(log, 0, 200);
    expect_values(log, 137, 63);

    const Log reopened(dir.path(), small_segments());
    EXPECT_EQ(reopened.segment_count(), log.segment_count());
    expect_values(reopened, 0, 200);
}

TEST(Log, ReadHonoursTheSizeLimitButAlwaysMakesProgress) {
    const TempDir dir;
    Log log(dir.path(), {});
    std::vector<Record> batch{make_record(std::string(5000, 'a')), make_record("b"), make_record("c")};
    log.append(batch);

    const auto tiny = log.read(0, 1);
    EXPECT_EQ(decode_records(read_slice(tiny.data)).size(), 1u);
    EXPECT_EQ(log.read(1, 60).data.length, 60u);  // may end in the middle of a record
    EXPECT_EQ(read_all(log, 0, 1).size(), 3u);
}

// The leader asks for this when consumers must not see everything yet.
TEST(LogRead, StopsBeforeAGivenOffset) {
    const TempDir dir;
    Log log(dir.path(), small_segments());
    append_values(log, 0, 40);
    ASSERT_GT(log.segment_count(), 3u);
    for (uint64_t before = 0; before <= 41; ++before) {
        SCOPED_TRACE("before " + std::to_string(before));
        const uint64_t stop = std::min<uint64_t>(before, 40);
        uint64_t next = 0;
        while (next < stop) {
            const Log::ReadResult part = log.read(next, kPlenty, before);
            EXPECT_EQ(part.end_offset, 40u) << "the real end, in spite of the limit";
            const std::vector<Record> records = decode_records(read_slice(part.data));
            ASSERT_FALSE(records.empty());
            for (const Record& record : records) ASSERT_EQ(record.offset, next++);
        }
        EXPECT_EQ(next, stop);
        for (uint64_t offset = stop; offset <= 40; ++offset) EXPECT_EQ(log.read(offset, 1, before).data.length, 0u);
    }
    EXPECT_EQ(error_of([&] { log.read(41, 1, 5); }), ErrorCode::kOffsetOutOfRange);
}

TEST(LogRead, KnowsTheChecksumBeforeAnOffset) {
    const TempDir dir;
    LogOptions options = small_segments();
    options.retention_bytes = 800;
    uint64_t start = 0;
    {
        Log log(dir.path(), options);
        EXPECT_EQ(log.checksum_before(0), std::nullopt);
        append_values(log, 0, 40);
        log.enforce_retention(now_ms());
        start = log.start_offset();
        ASSERT_GT(start, 0u);
    }
    const Log log(dir.path(), options);
    EXPECT_EQ(log.checksum_before(start), std::nullopt) << "the record before it is gone";
    for (uint64_t offset = start; offset < 40; ++offset) {
        const std::string bytes = read_slice(log.read(offset, 1).data);
        const uint32_t expected = crc32c(bytes.substr(kRecordPrefix), crc32c(bytes.substr(0, 4)));
        EXPECT_EQ(log.checksum_before(offset + 1), expected) << offset;
    }
    EXPECT_EQ(error_of([&] { log.checksum_before(41); }), ErrorCode::kOffsetOutOfRange);
    EXPECT_EQ(error_of([&] { log.checksum_before(start - 1); }), ErrorCode::kOffsetOutOfRange);
}

TEST(Log, BatchLargerThanASegmentGetsItsOwn) {
    const TempDir dir;
    Log log(dir.path(), small_segments());
    append_values(log, 0, 1);
    std::vector<Record> big{make_record(std::string(3000, 'x')), make_record(std::string(3000, 'y'))};
    log.append(big);
    append_values(log, 3, 4);
    EXPECT_EQ(log.segment_count(), 3u);
    EXPECT_EQ(log.read_one(2).value, std::string(3000, 'y'));
    EXPECT_EQ(log.read_one(3).value, "value-3");
}

// The core promise. Cut the file at every possible byte, as a crash could, and
// check that exactly the whole messages survive and the log still works.
TEST(LogRecovery, SurvivesACutAtEveryByte) {
    const TempDir source;
    std::vector<uint64_t> record_ends;
    {
        Log log(source.path(), {});
        for (int i = 0; i < 6; ++i) {
            append_values(log, i, i + 1);
            record_ends.push_back(fs::file_size(files_with(source.path(), ".log").front()));
        }
    }
    const fs::path name = files_with(source.path(), ".log").front().filename();
    const std::string whole = read_file(source.path() / name);

    for (size_t cut = 0; cut <= whole.size(); ++cut) {
        const TempDir dir;
        write_file(dir.path() / name, whole.substr(0, cut));
        Log log(dir.path(), small_segments(100'000));
        const auto survivors = static_cast<int>(
            std::count_if(record_ends.begin(), record_ends.end(), [&](uint64_t end) { return end <= cut; }));
        const uint64_t kept = survivors == 0 ? 0 : record_ends[static_cast<size_t>(survivors) - 1];
        ASSERT_EQ(log.end_offset(), static_cast<uint64_t>(survivors)) << "cut at " << cut;
        ASSERT_EQ(log.truncated_bytes(), cut - kept) << "cut at " << cut;
        append_values(log, survivors, survivors + 1);
        expect_values(log, 0, survivors + 1);
    }
}

TEST(LogRecovery, DamageAtAnyByteNeverReturnsWrongData) {
    const TempDir source;
    {
        Log log(source.path(), {});
        append_values(log, 0, 5);
    }
    const fs::path name = files_with(source.path(), ".log").front().filename();
    const std::string whole = read_file(source.path() / name);
    const size_t record_size = whole.size() / 5;

    for (size_t at = 0; at < whole.size(); ++at) {
        const TempDir dir;
        std::string damaged = whole;
        damaged[at] = static_cast<char>(damaged[at] ^ 0x20);
        write_file(dir.path() / name, damaged);
        const Log log(dir.path(), {});
        ASSERT_EQ(log.end_offset(), at / record_size) << "damage at " << at;
        expect_values(log, 0, static_cast<int>(at / record_size));
    }
}

TEST(LogRecovery, KeepsACopyWhenGoodRecordsFollowTheDamage) {
    const TempDir dir;
    {
        Log log(dir.path(), {});
        append_values(log, 0, 5);
    }
    const fs::path path = files_with(dir.path(), ".log").front();
    std::string bytes = read_file(path);
    const size_t record_size = bytes.size() / 5;
    bytes[2 * record_size + 30] ^= 1;
    write_file(path, bytes);

    const Log log(dir.path(), {});
    EXPECT_EQ(log.end_offset(), 2u);
    const auto copies = files_with(dir.path(), ".damaged");
    ASSERT_EQ(copies.size(), 1u);
    EXPECT_EQ(log.damaged_copy(), copies.front());
    EXPECT_EQ(read_file(copies.front()), bytes.substr(2 * record_size));
}

TEST(LogRecovery, HalfWrittenEndLeavesNoCopy) {
    const TempDir dir;
    {
        Log log(dir.path(), {});
        append_values(log, 0, 5);
    }
    const fs::path path = files_with(dir.path(), ".log").front();
    fs::resize_file(path, fs::file_size(path) - 3);
    const Log log(dir.path(), {});
    EXPECT_EQ(log.end_offset(), 4u);
    EXPECT_TRUE(log.damaged_copy().empty());
    EXPECT_TRUE(files_with(dir.path(), ".damaged").empty());
}

TEST(LogRecovery, RecordsOutOfSequenceAreCutOff) {
    const TempDir dir;
    std::string bytes;
    for (const uint64_t offset : {0u, 1u, 5u}) {
        Record record = make_record("x");
        record.offset = offset;
        encode_record(bytes, record);
    }
    write_file(dir.path() / (Segment::file_stem(0) + ".log"), bytes);
    const Log log(dir.path(), {});
    EXPECT_EQ(log.end_offset(), 2u);
}

TEST(LogRecovery, RebuildsMissingOrBrokenIndexes) {
    const std::vector<std::string> bad_indexes{"", "abc", std::string(8, '\xFF'), std::string(64, '\0')};
    for (const std::string& bad : bad_indexes) {
        const TempDir dir;
        { append_values(*std::make_unique<Log>(dir.path(), small_segments()), 0, 60); }
        for (const fs::path& index : files_with(dir.path(), ".index")) write_file(index, bad);
        const Log log(dir.path(), small_segments());
        expect_values(log, 0, 60);
    }
    const TempDir dir;
    { append_values(*std::make_unique<Log>(dir.path(), small_segments()), 0, 60); }
    for (const fs::path& index : files_with(dir.path(), ".index")) fs::remove(index);
    expect_values(Log(dir.path(), small_segments()), 0, 60);
}

// Its size decides how much memory is needed to load it, so it must not be
// believed blindly.
TEST(LogRecovery, AnIndexOfAbsurdSizeIsRebuilt) {
    const TempDir dir;
    {
        Log log(dir.path(), small_segments());
        append_values(log, 0, 20);
    }
    const auto indexes = files_with(dir.path(), ".index");
    ASSERT_GT(indexes.size(), 2u);
    fs::resize_file(indexes.front(), uint64_t{1} << 40);  // takes no space on the disk
    const Log log(dir.path(), small_segments());
    expect_values(log, 0, 20);
    EXPECT_LT(fs::file_size(indexes.front()), 1000u);
}

TEST(LogRecovery, PlausibleButWrongIndexOnlyCostsTime) {
    const TempDir dir;
    { append_values(*std::make_unique<Log>(dir.path(), small_segments(100'000)), 0, 60); }
    // Force a second segment so that the first is opened as sealed.
    { append_values(*std::make_unique<Log>(dir.path(), small_segments(100)), 60, 61); }
    const fs::path index = files_with(dir.path(), ".index").front();
    std::string bytes = read_file(index);
    ASSERT_GE(bytes.size(), 24u);
    bytes[8 + 4] = static_cast<char>(bytes[8 + 4] + 1);  // second entry points one byte too far
    write_file(index, bytes);
    const Log log(dir.path(), small_segments(100'000));
    for (uint64_t offset = 0; offset < 61; ++offset) {
        EXPECT_EQ(log.read_one(offset).value, "value-" + std::to_string(offset));
    }
}

TEST(LogRecovery, ManyRestartsWithRandomCuts) {
    const TempDir dir;
    std::mt19937 random(2024);
    int count = 0;
    for (int round = 0; round < 60; ++round) {
        {
            Log log(dir.path(), small_segments());
            ASSERT_EQ(log.end_offset(), static_cast<uint64_t>(count)) << "round " << round;
            const int more = static_cast<int>(random() % 12);
            append_values(log, count, count + more);
            count += more;
        }
        const fs::path last = files_with(dir.path(), ".log").back();
        const uint64_t size = fs::file_size(last);
        if (size > 0 && random() % 2 == 0) {
            fs::resize_file(last, size - random() % std::min<uint64_t>(size, 50) - 1);
            count = static_cast<int>(Log(dir.path(), small_segments()).end_offset());
        }
        expect_values(Log(dir.path(), small_segments()), 0, count);
    }
    EXPECT_GT(count, 50);
}

TEST(LogRetention, BySizeDeletesOldestSegmentsOnly) {
    const TempDir dir;
    LogOptions options = small_segments();
    options.retention_bytes = 1000;
    Log log(dir.path(), options);
    append_values(log, 0, 100);
    const size_t before = log.segment_count();
    const size_t removed = log.enforce_retention(now_ms());
    EXPECT_GT(removed, 0u);
    EXPECT_EQ(log.segment_count(), before - removed);
    EXPECT_EQ(files_with(dir.path(), ".log").size(), log.segment_count());
    EXPECT_EQ(files_with(dir.path(), ".index").size(), log.segment_count());

    uint64_t kept = 0;
    for (const fs::path& path : files_with(dir.path(), ".log")) kept += fs::file_size(path);
    EXPECT_GE(kept, 1000u);
    EXPECT_LT(kept, 1000u + 2 * options.segment_bytes);

    const uint64_t start = log.start_offset();
    EXPECT_GT(start, 0u);
    EXPECT_EQ(error_of([&] { log.read(start - 1, kPlenty); }), ErrorCode::kOffsetOutOfRange);
    expect_values(log, start, static_cast<int>(100 - start));
    EXPECT_EQ(log.enforce_retention(now_ms()), 0u);

    const Log reopened(dir.path(), options);
    EXPECT_EQ(reopened.start_offset(), start);
    EXPECT_EQ(reopened.end_offset(), 100u);
}

TEST(LogRetention, ByAgeAlsoClearsAQuietTopicButKeepsNumbering) {
    const TempDir dir;
    LogOptions options = small_segments();
    options.retention_ms = 60'000;
    Log log(dir.path(), options);
    append_values(log, 0, 50);
    EXPECT_EQ(log.enforce_retention(now_ms()), 0u);
    for (const fs::path& path : files_with(dir.path(), ".log")) make_older(path, 3600);
    EXPECT_GT(log.enforce_retention(now_ms()), 0u);
    EXPECT_EQ(log.start_offset(), 50u);
    EXPECT_EQ(log.end_offset(), 50u);
    append_values(log, 50, 51);
    expect_values(log, 50, 1);
    expect_values(Log(dir.path(), options), 50, 1);
}

TEST(LogRetention, OffByDefault) {
    const TempDir dir;
    Log log(dir.path(), small_segments());
    append_values(log, 0, 50);
    EXPECT_EQ(log.enforce_retention(now_ms() + 1'000'000'000), 0u);
    EXPECT_EQ(log.start_offset(), 0u);
}

TEST(LogRetention, ReaderKeepsItsDataWhileTheFileIsDeleted) {
    const TempDir dir;
    LogOptions options = small_segments();
    options.retention_bytes = 0;
    Log log(dir.path(), options);
    append_values(log, 0, 50);
    const auto held = log.read(0, kPlenty);
    EXPECT_GT(log.enforce_retention(now_ms()), 0u);
    EXPECT_EQ(decode_records(read_slice(held.data)).front().value, "value-0");
}

TEST(LogRetention, SparesWhatIsNotConfirmedYet) {
    const TempDir dir;
    LogOptions options = small_segments();
    options.retention_bytes = 0;
    Log log(dir.path(), options);
    append_values(log, 0, 50);
    EXPECT_EQ(log.enforce_retention(now_ms(), 0), 0u);
    EXPECT_EQ(log.start_offset(), 0u);
    for (const uint64_t before : {uint64_t{20}, uint64_t{33}}) {
        EXPECT_GT(log.enforce_retention(now_ms(), before), 0u);
        EXPECT_LE(log.start_offset(), before);
        EXPECT_GT(log.start_offset(), before - 10) << "the rest may go";
        expect_values(log, log.start_offset(), static_cast<int>(50 - log.start_offset()));
    }
}

TEST(LogRetention, LeftoverIndexFromAnInterruptedDeleteIsCleanedUp) {
    const TempDir dir;
    { append_values(*std::make_unique<Log>(dir.path(), small_segments()), 0, 50); }
    fs::remove(files_with(dir.path(), ".log").front());
    const Log log(dir.path(), small_segments());
    EXPECT_GT(log.start_offset(), 0u);
    EXPECT_EQ(files_with(dir.path(), ".index").size(), log.segment_count());
    expect_values(log, log.start_offset(), static_cast<int>(50 - log.start_offset()));
}

// A follower's log holds the same bytes as the leader's. Only the files may
// start at other offsets, because each server has its own segment size.
TEST(LogCopy, IsTheSameByteForByte) {
    const TempDir leader_dir;
    Log leader(leader_dir.path(), small_segments());
    append_values(leader, 0, 60);
    std::vector<Record> special{make_record("", ""), make_record("v", "k")};
    special[1].headers = {{"source", "web"}, {"empty", ""}};
    special[1].timestamp_ms = 1'700'000'000'123;
    leader.append(special);
    ASSERT_GT(leader.segment_count(), 3u);

    for (const uint64_t max_bytes : {uint64_t{1}, uint64_t{150}, kPlenty}) {
        SCOPED_TRACE("max_bytes " + std::to_string(max_bytes));
        const TempDir dir;
        {
            Log follower(dir.path(), small_segments(700));
            copy_all(leader, follower, max_bytes);
            EXPECT_EQ(follower.end_offset(), 62u);
            EXPECT_EQ(read_all(follower, 0), read_all(leader, 0));
        }
        EXPECT_EQ(stored_bytes(dir.path()), stored_bytes(leader_dir.path()));
        EXPECT_EQ(Log(dir.path(), small_segments(700)).end_offset(), 62u) << "after a restart";
    }
}

TEST(LogCopy, ContinuesAfterARestartOfTheFollower) {
    const TempDir leader_dir;
    const TempDir dir;
    Log leader(leader_dir.path(), small_segments());
    for (int round = 1; round <= 5; ++round) {
        append_values(leader, (round - 1) * 10, round * 10);
        Log follower(dir.path(), small_segments());
        copy_all(leader, follower, 200);
        expect_values(follower, 0, round * 10);
    }
}

TEST(LogCopy, WhatDoesNotContinueTheLogIsRefusedAndChangesNothing) {
    const TempDir leader_dir;
    const TempDir dir;
    Log leader(leader_dir.path(), {});
    append_values(leader, 0, 10);
    const auto from = [&](uint64_t offset) { return read_slice(leader.read(offset, kPlenty).data); };

    Log follower(dir.path(), {});
    EXPECT_EQ(error_of([&] { follower.append_copy(from(3)); }), ErrorCode::kCorruptData) << "0 to 2 are missing";
    EXPECT_EQ(follower.append_copy(from(0).substr(0, leader.read(0, 1).data.length)), 1u);
    const std::string stored = stored_bytes(dir.path());
    EXPECT_EQ(error_of([&] { follower.append_copy(from(0)); }), ErrorCode::kCorruptData) << "0 is there already";
    EXPECT_EQ(error_of([&] { follower.append_copy(from(2)); }), ErrorCode::kCorruptData) << "1 is missing";
    EXPECT_EQ(follower.append_copy(""), 1u);
    EXPECT_EQ(follower.end_offset(), 1u);
    EXPECT_EQ(stored_bytes(dir.path()), stored);

    copy_all(leader, follower);  // nothing is broken: the right records still fit
    expect_values(follower, 0, 10);
}

TEST(LogCopy, SavesTheGoodRecordsInFrontOfDamage) {
    const TempDir leader_dir;
    const TempDir dir;
    Log leader(leader_dir.path(), {});
    append_values(leader, 0, 10);
    std::string bytes = read_slice(leader.read(0, kPlenty).data);
    bytes[bytes.size() / 2] ^= 1;

    Log follower(dir.path(), {});
    const uint64_t next = follower.append_copy(bytes);
    EXPECT_GT(next, 0u);
    EXPECT_LT(next, 10u);
    expect_values(follower, 0, static_cast<int>(next));
    copy_all(leader, follower);
    expect_values(follower, 0, 10);
}

TEST(LogCopy, StartsOverBehindAGap) {
    for (const FsyncMode fsync : {FsyncMode::kAlways, FsyncMode::kNever}) {
        SCOPED_TRACE(fsync_mode_name(fsync));
        const TempDir leader_dir;
        const TempDir dir;
        Log leader(leader_dir.path(), small_segments());
        append_values(leader, 0, 30);
        LogOptions options = small_segments();
        options.fsync = fsync;
        {
            Log follower(dir.path(), options);
            copy_all(leader, follower);
            const auto held = follower.read(0, kPlenty);
            EXPECT_EQ(error_of([&] { follower.restart_at(30); }), ErrorCode::kInvalidArgument) << "there is no gap";
            EXPECT_EQ(error_of([&] { follower.restart_at(7); }), ErrorCode::kInvalidArgument);
            expect_values(follower, 0, 30);

            follower.restart_at(40);
            EXPECT_EQ(follower.start_offset(), 40u);
            EXPECT_EQ(follower.end_offset(), 40u);
            EXPECT_EQ(follower.segment_count(), 1u);
            EXPECT_EQ(files_with(dir.path(), ".log").size(), 1u);
            EXPECT_EQ(follower.checksum_before(40), std::nullopt);
            EXPECT_EQ(decode_records(read_slice(held.data)).front().value, "value-0") << "a reader was still at it";

            append_values(leader, 30, 60);
            follower.append_copy(read_slice(leader.read(40, 1).data));
            expect_values(follower, 40, 1);
        }
        Log follower(dir.path(), options);
        EXPECT_EQ(follower.start_offset(), 40u);
        copy_all(leader, follower);
        expect_values(follower, 40, 20);
    }
}

// A full disk must fail the append cleanly and leave the log usable. The limit
// on file size stands in for the full disk; it needs its own process.
TEST(LogErrors, FailedWriteIsUndone) {
    const TempDir dir;
    const pid_t child = ::fork();
    if (child == 0) {
        ::signal(SIGXFSZ, SIG_IGN);
        LogOptions options;
        options.fsync = FsyncMode::kNever;
        Log log(dir.path(), options);
        append_values(log, 0, 3);
        const rlimit limit{4096, RLIM_INFINITY};
        if (::setrlimit(RLIMIT_FSIZE, &limit) != 0) ::_exit(10);
        std::vector<Record> big{make_record(std::string(10'000, 'x'))};
        if (error_of([&] { log.append(big); }) != ErrorCode::kStorage) ::_exit(11);
        if (log.end_offset() != 3) ::_exit(12);
        append_values(log, 3, 5);
        if (read_all(log, 0).size() != 5) ::_exit(13);
        ::_exit(0);
    }
    int status = 0;
    ASSERT_EQ(::waitpid(child, &status, 0), child);
    EXPECT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
    const Log log(dir.path(), {});
    EXPECT_EQ(log.truncated_bytes(), 0u);
    expect_values(log, 0, 5);
}

// A folder with the name of the next file stands in for a full disk: the new
// segment cannot be created. That must pass once there is space again.
TEST(LogErrors, FailingToStartANewSegmentIsNotForEver) {
    for (const std::string extension : {".log", ".index"}) {
        SCOPED_TRACE(extension);
        const TempDir dir;
        {
            Log log(dir.path(), small_segments());
            append_values(log, 0, 3);
            const fs::path obstacle = dir.path() / (Segment::file_stem(3) + extension);
            fs::create_directory(obstacle);
            for (int attempt = 0; attempt < 2; ++attempt) {
                std::vector<Record> big{make_record(std::string(400, 'x'))};
                EXPECT_EQ(error_of([&] { log.append(big); }), ErrorCode::kStorage);
            }
            EXPECT_EQ(log.end_offset(), 3u);
            append_values(log, 3, 5);  // small enough for the old segment
            EXPECT_EQ(log.segment_count(), 1u);
            fs::remove(obstacle);
        }
        // Nothing may be left over that hides the last two after a restart.
        Log log(dir.path(), small_segments());
        expect_values(log, 0, 5);
        append_values(log, 5, 40);
        EXPECT_GT(log.segment_count(), 2u);
        expect_values(log, 0, 40);
    }
}

TEST(LogErrors, WritingGoesOnAfterANewSegmentCouldNotBeStarted) {
    const TempDir dir;
    Log log(dir.path(), small_segments());
    append_values(log, 0, 3);
    const fs::path obstacle = dir.path() / (Segment::file_stem(3) + ".log");
    fs::create_directory(obstacle);
    std::vector<Record> big{make_record(std::string(400, 'x'))};
    EXPECT_EQ(error_of([&] { log.append(big); }), ErrorCode::kStorage);
    fs::remove(obstacle);
    EXPECT_EQ(log.append(big), 3u);
    EXPECT_EQ(log.segment_count(), 2u);
    EXPECT_EQ(read_all(log, 0).size(), 4u);
}

// The index is only a shortcut that can be rebuilt. Not being able to write it
// is no reason to refuse messages.
TEST(LogErrors, AnIndexThatCannotBeWrittenStopsNothing) {
    const TempDir dir;
    const fs::path next_log = dir.path() / (Segment::file_stem(3) + ".log");
    const fs::path index = dir.path() / (Segment::file_stem(0) + ".index");
    {
        Log log(dir.path(), small_segments());
        append_values(log, 0, 3);
        fs::create_directory(next_log);
        std::vector<Record> big{make_record(std::string(400, 'x'))};
        EXPECT_EQ(error_of([&] { log.append(big); }), ErrorCode::kStorage);
        append_values(log, 3, 5);  // needs a new index entry, but that file is closed
        fs::remove(next_log);
        fs::remove(index);
        fs::create_directory(index);
        append_values(log, 5, 20);
        EXPECT_GT(log.segment_count(), 1u);
        expect_values(log, 0, 20);
    }
    fs::remove(index);
    const Log log(dir.path(), small_segments());
    expect_values(log, 0, 20);
}

TEST(LogErrors, AFolderThatIsNotAFolder) {
    const TempDir dir;
    write_file(dir.path() / "file", "");
    EXPECT_EQ(error_of([&] { Log log(dir.path() / "file", {}); }), ErrorCode::kStorage);
}

TEST(LogErrors, ImpossibleOptionsAreRefused) {
    const TempDir dir;
    LogOptions options;
    options.segment_bytes = 0;
    EXPECT_EQ(error_of([&] { Log log(dir.path(), options); }), ErrorCode::kInvalidArgument);
}

class LogConcurrency : public testing::TestWithParam<FsyncMode> {};

TEST_P(LogConcurrency, WritersReadersAndRetentionTogether) {
    const TempDir dir;
    LogOptions options = small_segments(4000);
    options.fsync = GetParam();
    Log log(dir.path(), options);

    constexpr int kWriters = 4;
    constexpr int kEach = 250;
    std::atomic<bool> done{false};
    std::vector<std::thread> threads;
    std::vector<std::vector<uint64_t>> offsets(kWriters);
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            for (int i = 0; i < kEach; ++i) {
                std::vector<Record> batch{make_record(std::to_string(w) + ":" + std::to_string(i)), make_record("pad")};
                const uint64_t base = log.append(batch);
                EXPECT_LE(base + 2, log.end_offset());  // answered means visible
                offsets[static_cast<size_t>(w)].push_back(base);
            }
        });
    }
    std::atomic<int> reads{0};
    for (int r = 0; r < 2; ++r) {
        threads.emplace_back([&] {
            while (!done) {
                const std::vector<Record> seen = read_all(log, 0);
                for (size_t i = 0; i < seen.size(); ++i) EXPECT_EQ(seen[i].offset, i);
                ++reads;
            }
        });
    }
    threads.emplace_back([&] {
        while (!done) {
            log.flush();
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    });
    for (size_t i = 0; i < kWriters; ++i) threads[i].join();
    done = true;
    for (size_t i = kWriters; i < threads.size(); ++i) threads[i].join();

    EXPECT_GT(reads.load(), 0);
    const std::vector<Record> all = read_all(log, 0);
    ASSERT_EQ(all.size(), static_cast<size_t>(kWriters * kEach * 2));
    for (int w = 0; w < kWriters; ++w) {
        for (int i = 0; i < kEach; ++i) {
            const uint64_t at = offsets[static_cast<size_t>(w)][static_cast<size_t>(i)];
            EXPECT_EQ(all[at].value, std::to_string(w) + ":" + std::to_string(i));
        }
    }
}

INSTANTIATE_TEST_SUITE_P(EveryFsyncMode, LogConcurrency,
                         testing::Values(FsyncMode::kAlways, FsyncMode::kInterval, FsyncMode::kNever),
                         [](const auto& mode) { return std::string(fsync_mode_name(mode.param)); });
