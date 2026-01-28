#ifndef LIGHT_ICEORYX_CONDITION_VARIABLE_DATA_HPP
#define LIGHT_ICEORYX_CONDITION_VARIABLE_DATA_HPP

#include "types.hpp"
#include <atomic>
#include <array>
#include <semaphore.h>
#include <unistd.h>
#include <ctime>
#include <cerrno>

namespace iox {

/**
 * @brief ConditionVariableData - 自定义跨进程条件变量
 *
 * 存储：
 * - m_activeNotifications[]: 标记哪些索引被触发
 * - m_semaphore: 系统信号量用于唤醒等待线程
 *
 * 用于在共享内存中实现进程间同步通知。
 */
class ConditionVariableData {
public:
    ConditionVariableData() noexcept = default;

    void init() noexcept {
        bool expected = false;
        if (!m_initialized.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;
        }

        for (size_t i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
            m_notificationCounts[i].store(0u, std::memory_order_release);
            sem_init(&m_semaphores[i], 1, 0);  // 进程间共享信号量
        }
    }

    void destroy() noexcept {
        if (!m_initialized.exchange(false, std::memory_order_acq_rel)) {
            return;
        }

        for (size_t i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
            sem_destroy(&m_semaphores[i]);
        }
    }

    /**
     * @brief 通知特定索引
     * @param index 要通知的索引
     */
    void notifyOne(Index index) noexcept {
        if (index >= MAX_SUBSCRIBER_COUNT) {
            return;  // 边界检查，防止数组越界
        }
        if (!m_initialized.load(std::memory_order_acquire)) {
            return;
        }
        m_notificationCounts[index].fetch_add(1u, std::memory_order_acq_rel);
        sem_post(&m_semaphores[index]);
    }

    /**
     * @brief 通知所有索引
     */
    void notifyAll() noexcept {
        if (!m_initialized.load(std::memory_order_acquire)) {
            return;
        }
        for (size_t i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
            m_notificationCounts[i].fetch_add(1u, std::memory_order_acq_rel);
            sem_post(&m_semaphores[i]);
        }
    }

    /**
     * @brief 等待特定索引被通知
     * @param index 要等待的索引
     * @return 是否被通知
     */
    bool wait(Index index) noexcept {
        if (index >= MAX_SUBSCRIBER_COUNT) {
            return false;
        }

        if (!m_initialized.load(std::memory_order_acquire)) {
            return false;
        }

        while (true) {
            uint32_t count = m_notificationCounts[index].load(std::memory_order_acquire);
            if (count > 0) {
                // 使用 CAS 消耗通知计数，防止竞态条件
                if (m_notificationCounts[index].compare_exchange_weak(
                        count, count - 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
                continue;  // CAS 失败，重试
            }
            sem_wait(&m_semaphores[index]);
            // 被唤醒后循环检查计数并消耗
        }
    }

    bool waitFor(Index index, int timeoutMs) noexcept {
        if (index >= MAX_SUBSCRIBER_COUNT) {
            return false;
        }

        if (!m_initialized.load(std::memory_order_acquire)) {
            return false;
        }

        if (timeoutMs < 0) {
            return wait(index);
        }

        timespec ts{};
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += timeoutMs / 1000;
        ts.tv_nsec += static_cast<long>(timeoutMs % 1000) * 1'000'000;
        if (ts.tv_nsec >= 1'000'000'000L) {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1'000'000'000L;
        }

        while (true) {
            uint32_t count = m_notificationCounts[index].load(std::memory_order_acquire);
            if (count > 0) {
                // 使用 CAS 消耗通知计数，防止竞态条件
                if (m_notificationCounts[index].compare_exchange_weak(
                        count, count - 1, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    return true;
                }
                continue;  // CAS 失败，重试
            }
            if (sem_timedwait(&m_semaphores[index], &ts) == -1) {
                if (errno == ETIMEDOUT) {
                    return false;
                }
                continue;
            }
            // 被唤醒后继续检查计数
        }
    }

    /**
     * @brief 获取信号量（用于非阻塞检查）
     */
    sem_t* getSemaphore(Index index) noexcept {
        if (index >= MAX_SUBSCRIBER_COUNT) {
            return nullptr;
        }
        if (!m_initialized.load(std::memory_order_acquire)) {
            return nullptr;
        }
        return &m_semaphores[index];
    }

private:
    std::atomic<bool> m_initialized{false};
    // 使用计数代替布尔标志，避免丢失多次通知
    std::array<std::atomic<uint32_t>, MAX_SUBSCRIBER_COUNT> m_notificationCounts{};
    std::array<sem_t, MAX_SUBSCRIBER_COUNT> m_semaphores{};
};

} // namespace iox

#endif // LIGHT_ICEORYX_CONDITION_VARIABLE_DATA_HPP
