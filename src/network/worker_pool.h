#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace mk::net {

// A few threads that take jobs from one queue. They do the slow work (reading
// and writing files) so that the network thread never has to wait for a disk.
class WorkerPool {
public:
    explicit WorkerPool(size_t threads);
    ~WorkerPool() { stop(); }

    // Jobs must not throw. Ignored after stop().
    void submit(std::function<void()> job);

    // Finishes every job already in the queue, then ends the threads.
    void stop();

private:
    void work();

    std::mutex mutex_;
    std::condition_variable wake_;
    std::deque<std::function<void()>> jobs_;
    bool stopping_ = false;
    std::vector<std::thread> threads_;
};

}  // namespace mk::net
