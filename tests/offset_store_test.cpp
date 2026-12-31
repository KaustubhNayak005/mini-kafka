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
