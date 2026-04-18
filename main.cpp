#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <queue>
#include <sstream>
#include <thread>
#include <utility>
#include <vector>

template <typename... Args>
void log_line(Args&&... args) {
    static std::mutex log_mutex;
    std::lock_guard<std::mutex> lock(log_mutex);
    std::ostringstream stream;
    stream << std::dec;
    (stream << ... << std::forward<Args>(args));
    std::cout << stream.str() << '\n';
}

class ThreadPool {
public:
    explicit ThreadPool(int num_threads) : stop_(false), next_task_id_(1) {
        if (num_threads <= 0) {
            num_threads = 1;
        }

        for (int index = 0; index < num_threads; ++index) {
            workers_.emplace_back([this, index] {
                log_line("Worker ", index, " started");

                while (true) {
                    TaskItem task_item;

                    {
                        // The mutex protects the shared queue and stop flag so only one
                        // thread can inspect or modify them at a time.
                        std::unique_lock<std::mutex> lock(queueMutex_);

                        // The condition variable lets workers sleep efficiently instead
                        // of busy-waiting while the queue is empty.
                        condition_.wait(lock, [this] {
                            return stop_ || !taskQueue_.empty();
                        });

                        if (stop_ && taskQueue_.empty()) {
                            log_line("[Worker ", index, "] stopped");
                            return;
                        }

                        task_item = std::move(taskQueue_.front());
                        taskQueue_.pop();
                    }

                    log_line("[Worker ", index, "] executing task ", task_item.id);
                    task_item.work();
                }
            });
        }
    }

    void submit(std::function<void()> task) {
        std::unique_lock<std::mutex> lock(queueMutex_);

        if (stop_) {
            log_line("[ThreadPool] stopping, task rejected");
            return;
        }

        TaskItem task_item;
        task_item.id = next_task_id_;
        task_item.work = std::move(task);
        ++next_task_id_;

        taskQueue_.push(std::move(task_item));
        log_line("[ThreadPool] Task added to queue: ", taskQueue_.back().id);
        lock.unlock();

        condition_.notify_one();
    }

    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(queueMutex_);
            stop_ = true;
        }

        condition_.notify_all();

        for (std::thread& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

private:
    struct TaskItem {
        int id = 0;
        std::function<void()> work;
    };

    std::vector<std::thread> workers_;
    std::queue<TaskItem> taskQueue_;
    std::mutex queueMutex_;
    std::condition_variable condition_;
    bool stop_;
    int next_task_id_;
};

int main() {
    log_line("[Main] Creating thread pool with 4 worker threads");
    ThreadPool pool(4);

    log_line("[Main] Submitting 10 tasks");
    for (int task_number = 1; task_number <= 10; ++task_number) {
        pool.submit([task_number] {
            log_line("[Task ", task_number, "] started");
            std::this_thread::sleep_for(std::chrono::seconds(1));
            log_line("[Task ", task_number, "] finished");
        });
    }

    log_line("[Main] All tasks submitted. Waiting for shutdown...");
    return 0;
}
