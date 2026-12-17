/*
*   BSD 3-Clause License, see file labled 'LICENSE' for the full License.
*   Copyright (c) 2026, Peter Ferranti
*   All rights reserved.
*/

#ifndef THREADPOOL_HPP_
#define THREADPOOL_HPP_

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>

class ThreadPool {
    public:
        typedef std::function<void(void)> TaskType;
        typedef std::size_t SizeType;

        enum PoolState : std::int8_t {
            RUNNING = 0,
            PAUSED = 1,
            SHUTTING_DOWN = 2,
            INACTIVE = -1
        };

        enum EnqueuePriority : bool {
            DEFAULT = false,
            EXPEDITED = true
        };

        enum QueueProcedure : bool {
            NONBLOCKING = false,
            BLOCKING = true
        };

    private:
        struct SharedState {
            SizeType workerLimit;
            SizeType queueLimit;
            QueueProcedure queueProcedure;

            PoolState poolState{RUNNING};

            SizeType workerCount{0};
            SizeType activeWorkers{0};

            std::deque<TaskType> tasks{};
            std::deque<TaskType> expeditedTasks{};

            std::mutex mtx{};
            std::condition_variable taskCV{};
            std::condition_variable queueCV{};
            std::condition_variable completionCV{};

            SharedState(
                SizeType workers,
                QueueProcedure procedure,
                SizeType limit
            ) :
                workerLimit(std::max(SizeType{1}, workers)),
                queueLimit(limit),
                queueProcedure(procedure) {}

            SizeType queueSize() const {
                return tasks.size() + expeditedTasks.size();
            }
        };

        std::shared_ptr<SharedState> m_state;

        static inline thread_local SharedState* s_workerState{nullptr};

        static void Worker(
            const std::shared_ptr<SharedState>& state
        ) {
            s_workerState = state.get();

            std::unique_lock lock(state->mtx);

            while (true) {
                state->taskCV.wait(lock, [&]() {
                    return
                        state->poolState == SHUTTING_DOWN ||
                        state->poolState == INACTIVE ||
                        (
                            state->poolState == RUNNING &&
                            state->queueSize() > 0
                        );
                });

                if (
                    state->poolState == INACTIVE ||
                    (
                        state->poolState == SHUTTING_DOWN &&
                        state->queueSize() == 0
                    )
                ) break;

                auto& queue{
                    state->expeditedTasks.empty()
                        ? state->tasks
                        : state->expeditedTasks
                };

                if (queue.empty()) continue;

                auto task{std::move(queue.front())};
                queue.pop_front();

                ++state->activeWorkers;

                state->queueCV.notify_all();

                lock.unlock();

                try {
                    task();
                }
                catch (...) {}

                task = {};

                lock.lock();

                --state->activeWorkers;

                state->completionCV.notify_all();
            }

            --state->workerCount;

            if (state->workerCount == 0) {
                state->poolState = INACTIVE;
            }

            s_workerState = nullptr;

            state->completionCV.notify_all();
            state->queueCV.notify_all();
        }

        static void AllocateWorker(
            const std::shared_ptr<SharedState>& state
        ) {
            if (state->workerCount >= state->workerLimit) return;

            ++state->workerCount;

            try {
                std::thread([state]() {
                    Worker(state);
                }).detach();
            }
            catch (...) {
                --state->workerCount;
                throw;
            }
        }

        void enqueueTask(
            TaskType task,
            const EnqueuePriority priority
        ) {
            const auto state{m_state};

            std::unique_lock lock(state->mtx);

            if (
                state->poolState == SHUTTING_DOWN ||
                state->poolState == INACTIVE
            ) {
                throw std::runtime_error(
                    "ThreadPool is shutting down"
                );
            }

            if (
                state->queueProcedure == BLOCKING &&
                state->queueLimit > 0
            ) {
                if (
                    s_workerState == state.get() &&
                    state->queueSize() >= state->queueLimit
                ) {
                    throw std::runtime_error(
                        "ThreadPool worker cannot wait on its own full queue"
                    );
                }

                state->queueCV.wait(lock, [&]() {
                    return
                        state->poolState == SHUTTING_DOWN ||
                        state->poolState == INACTIVE ||
                        state->queueProcedure == NONBLOCKING ||
                        state->queueSize() < state->queueLimit;
                });
            }

            if (
                state->poolState == SHUTTING_DOWN ||
                state->poolState == INACTIVE
            ) {
                throw std::runtime_error(
                    "ThreadPool is shutting down"
                );
            }

            if (
                state->workerCount < state->workerLimit &&
                state->queueSize() + state->activeWorkers
                    >= state->workerCount
            ) {
                AllocateWorker(state);
            }

            if (priority == EXPEDITED) {
                state->expeditedTasks.emplace_back(std::move(task));
            }
            else {
                state->tasks.emplace_back(std::move(task));
            }

            state->taskCV.notify_one();
        }

    public:
        ThreadPool(
            SizeType workerLimit,
            QueueProcedure qProcedure,
            SizeType queueLimit
        ) :
            m_state(std::make_shared<SharedState>(
                workerLimit,
                qProcedure,
                queueLimit
            )) {
            std::unique_lock lock(m_state->mtx);

            try {
                const auto workers{
                    std::min(SizeType{2}, m_state->workerLimit)
                };

                for (SizeType i{0}; i < workers; ++i) {
                    AllocateWorker(m_state);
                }
            }
            catch (...) {
                m_state->poolState = SHUTTING_DOWN;
                m_state->taskCV.notify_all();

                m_state->completionCV.wait(lock, [&]() {
                    return m_state->workerCount == 0;
                });

                throw;
            }
        }

        ThreadPool(const ThreadPool&) = delete;
        ThreadPool& operator=(const ThreadPool&) = delete;

        ThreadPool(ThreadPool&&) = delete;
        ThreadPool& operator=(ThreadPool&&) = delete;

        ~ThreadPool() {
            shutdown();
        }

        void TogglePause() {
            const auto state{m_state};

            std::lock_guard lock(state->mtx);

            if (state->poolState == RUNNING) {
                state->poolState = PAUSED;
            }
            else if (state->poolState == PAUSED) {
                state->poolState = RUNNING;
                state->taskCV.notify_all();
            }
        }

        void ToggleQueueProcedure() {
            const auto state{m_state};

            std::lock_guard lock(state->mtx);

            state->queueProcedure =
                state->queueProcedure == BLOCKING
                    ? NONBLOCKING
                    : BLOCKING;

            state->queueCV.notify_all();
        }

        PoolState getState() const {
            std::lock_guard lock(m_state->mtx);
            return m_state->poolState;
        }

        SizeType getWorkerCount() const {
            std::lock_guard lock(m_state->mtx);
            return m_state->workerCount;
        }

        SizeType getActiveWorkerCount() const {
            std::lock_guard lock(m_state->mtx);
            return m_state->activeWorkers;
        }

        SizeType getQueueSize() const {
            std::lock_guard lock(m_state->mtx);
            return m_state->queueSize();
        }

        void wait() {
            const auto state{m_state};

            if (s_workerState == state.get()) {
                throw std::runtime_error(
                    "ThreadPool worker cannot wait on its own pool"
                );
            }

            std::unique_lock lock(state->mtx);

            state->completionCV.wait(lock, [&]() {
                return
                    state->queueSize() == 0 &&
                    state->activeWorkers == 0;
            });
        }

        void shutdown(const bool drainQueue = true) {
            const auto state{m_state};

            std::deque<TaskType> discardedTasks{};
            std::deque<TaskType> discardedExpeditedTasks{};

            std::unique_lock lock(state->mtx);

            if (state->poolState == INACTIVE) return;

            state->poolState = SHUTTING_DOWN;

            if (!drainQueue) {
                discardedTasks.swap(state->tasks);
                discardedExpeditedTasks.swap(state->expeditedTasks);
            }

            state->taskCV.notify_all();
            state->queueCV.notify_all();
            state->completionCV.notify_all();

            lock.unlock();

            discardedTasks.clear();
            discardedExpeditedTasks.clear();

            if (s_workerState == state.get()) return;

            lock.lock();

            state->completionCV.wait(lock, [&]() {
                return state->workerCount == 0;
            });

            state->poolState = INACTIVE;
        }

        template<bool wRTN, typename F, typename... Args>
        auto enqueue_work(
            F&& f,
            Args&&... args
        ) {
            return enqueue_work_impl<wRTN>(
                std::forward<F>(f),
                std::forward_as_tuple(std::forward<Args>(args)...),
                std::make_index_sequence<sizeof...(Args) - 1>{}
            );
        }

    private:
        template<
            bool wRTN,
            typename F,
            typename Tuple,
            std::size_t... I
        >
        auto enqueue_work_impl(
            F&& f,
            Tuple&& args,
            std::index_sequence<I...>
        ) {
            const auto priority{
                static_cast<EnqueuePriority>(
                    std::get<sizeof...(I)>(args)
                )
            };

            auto work{
                [
                    f = std::forward<F>(f),
                    params = std::make_tuple(
                        std::get<I>(std::forward<Tuple>(args))...
                    )
                ]() mutable -> decltype(auto) {
                    return std::apply(
                        std::move(f),
                        std::move(params)
                    );
                }
            };

            if constexpr (wRTN) {
                using ReturnType = std::invoke_result_t<decltype(work)&>;

                auto task{
                    std::make_shared<
                        std::packaged_task<ReturnType()>
                    >(std::move(work))
                };

                auto result{task->get_future()};

                enqueueTask(
                    [task]() {
                        (*task)();
                    },
                    priority
                );

                return result;
            }
            else {
                auto task{
                    std::make_shared<decltype(work)>(
                        std::move(work)
                    )
                };

                enqueueTask(
                    [task]() {
                        (*task)();
                    },
                    priority
                );
            }
        }
};

#endif
