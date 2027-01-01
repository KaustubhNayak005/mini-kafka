#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>

#include "broker/broker.h"
#include "broker/topic_manager.h"

namespace mk {

// The number by which a leader recognises this follower. Made up once and then
// kept in the data folder.
uint64_t follower_number(const std::filesystem::path& data_dir);

// Copies all topics of a leader, in the background, until it is destroyed.
//
// One thread asks for the list of topics again and again, and creates those
// that are missing here. Each topic has up to four threads of its own that
// share its partitions. They fetch, save, and fetch again. Asking for the next
// record tells the leader that everything before it is saved.
//
// A leader that is away is only a reason to try again. But if its log cannot
// be the one that ours is a copy of, that partition is left alone.
class Follower {
public:
    Follower(LeaderAddress leader, uint64_t number, TopicManager& topics);
    ~Follower();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mk
