#include "broker/offset_store.h"

#include <signal.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <thread>

#include "test_util.h"

using namespace mk;
using namespace mk::test;
namespace fs = std::filesystem;

namespace {

using Key = OffsetStore::Key;
using Progress = OffsetStore::Progress;

}  // namespace

TEST(OffsetStore, RemembersTheNewestValueOfEachKey) {
    const TempDir dir;
    OffsetStore store(dir.path() / "offsets.log");
    EXPECT_EQ(store.get({"g", "t", 0}), std::nullopt);
    store.put({"g", "t", 0}, {5, 0});
    store.put({"g", "t", 1}, {6, 2});
    store.put({"other", "t", 0}, {7, 0});
    store.put({"g", "t", 0}, {3, 1});  // going back is allowed
    EXPECT_EQ(store.get({"g", "t", 0}), (Progress{3, 1}));
    EXPECT_EQ(store.get({"g", "t", 1}), (Progress{6, 2}));
    EXPECT_EQ(store.get({"other", "t", 0}), (Progress{7, 0}));
    EXPECT_EQ(store.get({"g", "other", 0}), std::nullopt);
    const auto all = store.all();
    ASSERT_EQ(all.size(), 3u);
    EXPECT_EQ(all[0].first, (Key{"g", "t", 0}));
    EXPECT_EQ(all[0].second, (Progress{3, 1}));
}

TEST(OffsetStore, NamesAreNotMixedUp) {
    const TempDir dir;
    OffsetStore store(dir.path() / "offsets.log");
    store.put({"ab", "c", 0}, {1, 0});
    store.put({"a", "bc", 0}, {2, 0});
    EXPECT_EQ(store.get({"ab", "c", 0}), (Progress{1, 0}));
    EXPECT_EQ(store.get({"a", "bc", 0}), (Progress{2, 0}));
}

// put() alone must be enough: a killed broker never gets to call flush().
TEST(OffsetStore, SurvivesARestartWithoutFlush) {
    const TempDir dir;
    const fs::path file = dir.path() / "offsets.log";
    {
        OffsetStore store(file);
        store.put({"g", "t", 0}, {5, 3});
        store.put({"g", "t", 1}, {~uint64_t{0}, 0});
    }
    const OffsetStore store(file);
    EXPECT_EQ(store.get({"g", "t", 0}), (Progress{5, 3}));
    EXPECT_EQ(store.get({"g", "t", 1}), (Progress{~uint64_t{0}, 0}));
    EXPECT_EQ(store.truncated_bytes(), 0u);
}

TEST(OffsetStore, SurvivesACutAtEveryByte) {
    const TempDir source;
    const fs::path file = source.path() / "offsets.log";
    std::vector<uint64_t> ends;
    {
        OffsetStore store(file);
        for (uint64_t i = 1; i <= 5; ++i) {
            store.put({"group", "topic", 0}, {i, 0});
            ends.push_back(store.file_bytes());
        }
    }
    const std::string whole = read_file(file);
    ASSERT_EQ(whole.size(), ends.back());
    for (size_t cut = 0; cut <= whole.size(); ++cut) {
        const TempDir dir;
        write_file(dir.path() / "o", whole.substr(0, cut));
        const auto survivors =
            static_cast<size_t>(std::count_if(ends.begin(), ends.end(), [&](uint64_t end) { return end <= cut; }));
        {
            OffsetStore store(dir.path() / "o");
            ASSERT_EQ(store.get({"group", "topic", 0}).value_or(Progress{}).offset, survivors) << "cut at " << cut;
            ASSERT_EQ(store.truncated_bytes(), cut - (survivors > 0 ? ends[survivors - 1] : 0)) << "cut at " << cut;
            store.put({"group", "topic", 0}, {100, 0});  // and it still works afterwards
        }
        ASSERT_EQ(OffsetStore(dir.path() / "o").get({"group", "topic", 0}), (Progress{100, 0}));
    }
}

// Damage may cost progress (messages come again) but must never invent any.
TEST(OffsetStore, DamageNeverGivesAWrongOffset) {
    const TempDir source;
    const fs::path file = source.path() / "offsets.log";
    {
        OffsetStore store(file);
        for (uint64_t i = 1; i <= 4; ++i) store.put({"g", "t", 0}, {i * 1000, 0});
    }
    const std::string whole = read_file(file);
    for (size_t at = 0; at < whole.size(); ++at) {
        const TempDir dir;
        std::string damaged = whole;
        damaged[at] = static_cast<char>(damaged[at] ^ 0x10);
        write_file(dir.path() / "o", damaged);
        const auto value = OffsetStore(dir.path() / "o").get({"g", "t", 0});
        const uint64_t intact = at / (whole.size() / 4);
        ASSERT_EQ(value.value_or(Progress{}).offset, intact * 1000) << "damage at " << at;
    }
}

TEST(OffsetStore, AFileOfSomethingElseIsAClearError) {
    const TempDir dir;
    std::string bytes;
    encode_record(bytes, make_record("a perfectly good record", "but not one of ours"));
    write_file(dir.path() / "o", bytes);
    EXPECT_EQ(error_of([&] { OffsetStore(dir.path() / "o"); }), ErrorCode::kCorruptData);
    EXPECT_EQ(read_file(dir.path() / "o"), bytes);  // left alone
}
