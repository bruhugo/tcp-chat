#include "threadpool.hpp"

ThreadPool::ThreadPool(size_t thread_num){
    for (size_t i = 0; i < thread_num; i++){
        workers.emplace_back([this]{threadLoop();});
    }
}

ThreadPool::~ThreadPool(){
    {
        std::lock_guard lk(mu);
        stop = true;
    }

    cv.notify_all();
    for (auto& t : workers)
        t.join();
}

void ThreadPool::submit(const std::function<void()>& f){
    {
        std::lock_guard lk(mu);
        tasks.push(f);
    }

    cv.notify_one();
}

void ThreadPool::threadLoop(){
    for(;;){
        std::function<void()> f;
        {
            std::unique_lock lk(mu);
            cv.wait(lk, [&](){return !tasks.empty() || stop;});
            if (stop && tasks.empty()) return;
            f = tasks.front();
            tasks.pop();
        }
        f();
    }
}