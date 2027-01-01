#include "broker/topic_manager.h"

#include <fcntl.h>

#include <algorithm>
#include <charconv>
#include <cstdio>
#include <optional>

#include "common/error.h"
#include "common/file.h"

namespace mk {
namespace fs = std::filesystem;
namespace {

constexpr std::string_view kTemporaryPrefix = ".tmp-";
constexpr const char* kMetaFile = "topic.meta";

void check_config(const protocol::TopicConfig& config) {
    if (config.partitions == 0 || config.partitions > kMaxPartitions) {
        throw Error(ErrorCode::kInvalidArgument,
                    "a topic needs between 1 and " + std::to_string(kMaxPartitions) + " partitions");
    }
    if (config.retry_backoff_ms > kMaxRetryBackoffMs) {
        throw Error(ErrorCode::kInvalidArgument, "the retry pause can be at most 60000 ms");
    }
}

std::string encode_meta(const protocol::TopicConfig& config) {
    return "version=1\npartitions=" + std::to_string(config.partitions) +
           "\nmax_attempts=" + std::to_string(config.max_attempts) +
           "\nretry_backoff_ms=" + std::to_string(config.retry_backoff_ms) + "\n";
}

// Guessing a missing setting could hide partitions or drop retries, so
// anything unexpected in the file stops the broker with an explanation.
protocol::TopicConfig read_meta(const fs::path& path) {
    const auto damaged = [&](const std::string& why) {
        return Error(ErrorCode::kCorruptData, "topic settings in " + path.string() + " are damaged: " + why);
    };
    if (!fs::exists(path)) throw damaged("the file is missing");
    const UniqueFd fd = open_file(path, O_RDONLY);
    const std::string text = read_slice({nullptr, fd.get(), 0, file_size(fd.get())});

    std::map<std::string, uint32_t, std::less<>> values;
    for (size_t at = 0; at < text.size();) {
        const size_t end = text.find('\n', at);
        if (end == std::string::npos) throw damaged("the last line is cut off");
        const std::string line = text.substr(at, end - at);
        at = end + 1;
        const size_t equals = line.find('=');
        if (equals == std::string::npos) throw damaged("no '=' in \"" + line + "\"");
        uint32_t value = 0;
        const char* last = line.data() + line.size();
        const auto [stop, error] = std::from_chars(line.data() + equals + 1, last, value);
        if (error != std::errc() || stop != last) throw damaged("not a number in \"" + line + "\"");
        if (!values.emplace(line.substr(0, equals), value).second) throw damaged("\"" + line + "\" is repeated");
    }

    const auto need = [&](std::string_view name) {
        const auto it = values.find(name);
        if (it == values.end()) throw damaged(std::string(name) + " is missing");
        const uint32_t value = it->second;
        values.erase(it);
        return value;
    };
    if (need("version") != 1) throw damaged("it was written by a newer version");
    protocol::TopicConfig config;
    config.partitions = need("partitions");
    config.max_attempts = need("max_attempts");
    config.retry_backoff_ms = need("retry_backoff_ms");
    if (!values.empty()) throw damaged("unknown setting " + values.begin()->first);
    try {
        check_config(config);
    } catch (const Error& e) {
        throw damaged(e.what());
    }
    return config;
}

}  // namespace

bool is_valid_name(std::string_view name) {
    const auto allowed = [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' ||
               c == '-';
    };
    return !name.empty() && name.size() <= 200 && name.front() != '.' && std::all_of(name.begin(), name.end(), allowed);
}

bool is_dead_letter_topic(std::string_view name) {
    return name.ends_with(kDeadLetterSuffix);
}

Log& Topic::partition(uint32_t number) const {
    if (number >= partitions.size()) {
        throw Error(ErrorCode::kInvalidArgument, "topic '" + name + "' has no partition " + std::to_string(number) +
                                                     " (it has " + std::to_string(partitions.size()) + ")");
    }
    return *partitions[number];
}

uint64_t Topic::readable_end(uint32_t number) const {
    return confirmed.empty() ? partitions[number]->end_offset() : confirmed[number]->end();
}

TopicManager::TopicManager(fs::path dir, LogOptions options, uint32_t wait_for_followers)
    : dir_(std::move(dir)), options_(options), wait_for_followers_(wait_for_followers) {
    fs::create_directories(dir_);
    std::vector<std::string> names;
    for (const auto& entry : fs::directory_iterator(dir_)) {
        const std::string name = entry.path().filename().string();
        if (name.starts_with(kTemporaryPrefix)) {
            fs::remove_all(entry.path());  // the broker stopped while creating it; nobody was told it exists
        } else if (entry.is_directory()) {
            names.push_back(name);
        }
    }
    for (const std::string& name : names) {
        const protocol::TopicConfig config = read_meta(dir_ / name / kMetaFile);
        for (uint32_t p = 0; p < config.partitions; ++p) {
            // Opening a missing log would quietly start an empty one.
            const fs::path folder = dir_ / name / std::to_string(p);
            if (!fs::is_directory(folder)) {
                throw Error(ErrorCode::kCorruptData, "partition folder " + folder.string() + " is missing");
            }
        }
        topics_[name] = open(name, config);
    }
}

std::shared_ptr<const Topic> TopicManager::open(const std::string& name, const protocol::TopicConfig& config) const {
    auto topic = std::make_shared<Topic>();
    topic->name = name;
    topic->config = config;
    for (uint32_t p = 0; p < config.partitions; ++p) {
        topic->partitions.push_back(std::make_unique<Log>(dir_ / name / std::to_string(p), options_));
        const Log& log = *topic->partitions.back();
        if (wait_for_followers_ > 0) {
            topic->confirmed.push_back(std::make_unique<ConfirmedEnd>(wait_for_followers_, log.start_offset()));
        }
        if (log.truncated_bytes() == 0) continue;
        const auto cut = static_cast<unsigned long long>(log.truncated_bytes());
        if (log.damaged_copy().empty()) {
            std::fprintf(stderr, "recovered %s/%u: cut off %llu bytes of an unfinished write\n", name.c_str(), p, cut);
        } else {
            std::fprintf(stderr, "WARNING: %s/%u was damaged: cut off the last %llu bytes, copy kept in %s\n",
                         name.c_str(), p, cut, log.damaged_copy().c_str());
        }
    }
    return topic;
}

std::shared_ptr<const Topic> TopicManager::find(const std::string& name) const {
    std::shared_lock lock(topics_mutex_);
    const auto it = topics_.find(name);
    return it == topics_.end() ? nullptr : it->second;
}

std::shared_ptr<const Topic> TopicManager::get(const std::string& name) const {
    if (auto topic = find(name)) return topic;
    // Whatever the client sent ends up in this text, so keep it short.
    throw Error(ErrorCode::kUnknownTopic, "there is no topic '" + name.substr(0, 200) + "'");
}

std::vector<std::shared_ptr<const Topic>> TopicManager::all() const {
    std::shared_lock lock(topics_mutex_);
    std::vector<std::shared_ptr<const Topic>> topics;
    topics.reserve(topics_.size());
    for (const auto& [name, topic] : topics_) topics.push_back(topic);
    return topics;
}

std::shared_ptr<const Topic> TopicManager::create(const std::string& name, const protocol::TopicConfig& config) {
    if (!is_valid_name(name)) {
        throw Error(ErrorCode::kInvalidArgument,
                    "a topic name is 1 to 200 letters, digits, '.', '_' or '-', and does not start with '.'");
    }
    check_config(config);
    std::lock_guard lock(create_mutex_);
    if (find(name)) throw Error(ErrorCode::kTopicExists, "topic '" + name + "' already exists");
    return create_locked(name, config);
}

std::shared_ptr<const Topic> TopicManager::dead_letter_topic_for(const Topic& source) {
    const std::string name = source.name + std::string(kDeadLetterSuffix);
    if (auto topic = find(name)) return topic;
    std::lock_guard lock(create_mutex_);
    if (auto topic = find(name)) return topic;  // another thread was quicker
    protocol::TopicConfig config = source.config;
    config.max_attempts = 0;
    return create_locked(name, config);
}

// Builds the whole folder under a temporary name and renames it in one step,
// so after a crash a topic is either complete or not there at all.
std::shared_ptr<const Topic> TopicManager::create_locked(const std::string& name, const protocol::TopicConfig& config) {
    const fs::path temporary = dir_ / (std::string(kTemporaryPrefix) + name);
    const fs::path final_place = dir_ / name;
    std::shared_ptr<const Topic> topic;
    bool renamed = false;
    try {
        fs::remove_all(temporary);
        fs::create_directory(temporary);
        for (uint32_t p = 0; p < config.partitions; ++p) fs::create_directory(temporary / std::to_string(p));
        write_file_atomically(temporary / kMetaFile, encode_meta(config));  // also syncs the folder
        fs::rename(temporary, final_place);
        renamed = true;
        sync_dir(dir_);
        topic = open(name, config);
    } catch (const std::exception& e) {
        // It never held a message, so nothing is lost by clearing it away.
        std::error_code ignored;
        fs::remove_all(renamed ? final_place : temporary, ignored);
        throw Error(ErrorCode::kStorage, "cannot create topic '" + name + "': " + e.what());
    }
    std::unique_lock lock(topics_mutex_);
    topics_[name] = topic;
    return topic;
}

}  // namespace mk
