#include "pool.h"
#include <mutex>
#include <iostream>
#include <map> 
#include <condition_variable> 

static std::mutex cv_map_mtx;
static std::map<ThreadPool*, std::condition_variable*> cv_map;

std::condition_variable* get_cv(ThreadPool* pool) {
    std::lock_guard<std::mutex> lock(cv_map_mtx);
    return cv_map[pool];
}

Task::Task() = default;
Task::~Task() = default;

ThreadPool::ThreadPool(int num_threads) {

    {
        std::lock_guard<std::mutex> lock(cv_map_mtx);
        cv_map[this] = new std::condition_variable();
    }

    for (int i = 0; i < num_threads; i++) {
        threads.emplace_back(new std::thread(&ThreadPool::run_thread, this));
    }
}

ThreadPool::~ThreadPool() {
    Stop();

    for (std::thread *t: threads) {
        delete t;
    }
    threads.clear();

    for (Task *q: queue) {
        delete q;
    }
    queue.clear();

    {
        std::lock_guard<std::mutex> lock(cv_map_mtx);
        delete cv_map[this];
        cv_map.erase(this);
    }
}

void ThreadPool::SubmitTask(const std::string &name, Task *task) {
    //TODO: Add task to queue, make sure to lock the queue
    std::unique_lock<std::mutex> lock(mtx);
    
    if (done) {
        std::cout << "Cannot added task to queue" << std::endl;
        return;
    }

    task->name = name;
    queue.push_back(task);
    
    std::cout << "Added task " << name << " to queue" << std::endl;
    
    lock.unlock();
    
    get_cv(this)->notify_one();
}

void ThreadPool::run_thread() {
    while (true) {
        std::unique_lock<std::mutex> lock(mtx);
        std::condition_variable* cv = get_cv(this);

        while (!done && queue.empty()) {
            cv->wait(lock);
        }
        //TODO1: if done and no tasks left, break
        if (done && queue.empty()) {
            std::cout << "Stopping thread" << std::endl;
            return; 
        }

        // TODO2: if no tasks left, continue (wait 조건에서 처리되므로 생략 가능하지만 안전장치)
        if (queue.empty()) {
            continue;
        }

        // TODO3: get task from queue, remove it from queue, and run it
        Task *task = queue.front();
        queue.erase(queue.begin()); 
        
        lock.unlock();

        std::cout << "Started task " << task->name << std::endl;
        
        task->running = true;
        task->Run();
        task->running = false;

        std::cout << "Finished task " << task->name << std::endl;

        // TODO4: delete task 
        delete task;
    }
}

// Remove Task t from queue if it's there
void ThreadPool::remove_task(Task *t) {
    mtx.lock();
    for (auto it = queue.begin(); it != queue.end();) {
        if (*it == t) {
            queue.erase(it);
            mtx.unlock();
            return;
        }
        ++it;
    }
    mtx.unlock();
}

void ThreadPool::Stop() {
    //TODO: Delete threads, but remember to wait for them to finish first
    std::cout << "Called Stop()" << std::endl;

    {
        std::lock_guard<std::mutex> lock(mtx);
        if (done) return;
        done = true;
    }

    get_cv(this)->notify_all();

    for (std::thread *t : threads) {
        if (t->joinable()) {
            t->join();
        }
    }
}
