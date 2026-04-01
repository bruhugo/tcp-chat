#pragma once

#include <thread>
#include <functional>
#include <vector>
#include <queue>
#include <algorithm>
#include <mutex>
#include <condition_variable>


using Workers = std::vector<std::thread>;
using Tasks = std::queue<std::function<void()>>;

class ThreadPool {

public:

    explicit ThreadPool(size_t thread_num = 5);
    ~ThreadPool();

    void submit(const std::function<void()>& f);

private:
    void threadLoop();

    Tasks tasks;
    Workers workers;

    std::condition_variable cv;
    std::mutex mu;
    bool stop = false;
};

