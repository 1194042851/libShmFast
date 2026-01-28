/**
 * @file condition_variable_data.hpp
 * @brief 跨进程条件变量实现
 *
 * 本文件实现了基于 POSIX 信号量的跨进程条件变量，用于在共享内存中实现进程间同步通知。
 *
 * 设计原理：
 * - 每个订阅者（Subscriber）拥有独立的信号量和通知计数器
 * - 通知者（Publisher）通过 sem_post() 唤醒订阅者
 * - 使用通知计数器（而非布尔标志）避免丢失多次通知
 * - 通过 CAS 原子操作消费通知计数，防止竞态条件
 *
 * 核心概念：
 * - Per-Subscriber Notification：每个订阅者独立通知，避免不必要的唤醒
 * - Notification Counting：使用计数而非布尔，确保不丢失通知
 * - CAS-based Consumption：使用 compare_exchange_weak 消费通知，解决 load/fetch_sub 竞态
 *
 * 竞态条件分析：
 * 1. 如果使用布尔标志 + fetch_sub：
 *    - 线程A: load(count=1) → 判断>0
 *    - 线程B: load(count=1) → 判断>0 → fetch_sub(1) → count=0
 *    - 线程A: fetch_sub(1) → count=-1（错误）
 * 2. 使用 CAS（当前实现）：
 *    - 线程A: load(count=1) → CAS(1→0) → 成功
 *    - 线程B: load(count=1) → CAS(1→0) → 失败，重试 → load(count=0)
 *
 * 内存布局：
 * - m_initialized: 1字节，初始化标志
 * - m_notificationCounts[16]: 64字节，每个订阅者一个计数器
 * - m_semaphores[16]: POSIX信号量数组，每个信号量约32字节
 *
 * 使用场景：
 * - 订阅者等待新数据到达（wait/waitFor）
 * - 发布者通知订阅者有新数据（notifyOne/notifyAll）
 *
 * 注意事项：
 * - sem_init() 第二个参数必须为1，表示进程间共享
 * - waitFor() 使用 CLOCK_REALTIME，可能受系统时间调整影响
 * - 析构时必须调用 destroy() 清理信号量资源
 */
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
 * @brief 跨进程条件变量实现
 *
 * ConditionVariableData 为共享内存中的进程间通知机制提供基础设施。
 *
 * 职责：
 * - 管理每个订阅者的独立信号量
 * - 维护通知计数器，避免丢失通知
 * - 提供超时等待和无超时等待接口
 *
 * 数据成员：
 * - m_initialized: 初始化标志，防止重复初始化
 * - m_notificationCounts[16]: 通知计数数组，每个订阅者一个计数器
 * - m_semaphores[16]: POSIX 信号量数组，进程间共享
 *
 * 线程安全性：
 * - 所有公共方法都是线程安全的
 * - 使用原子操作和 CAS 循环保证正确性
 * - 支持多个发布者同时通知，多个订阅者同时等待
 *
 * 初始化要求：
 * - 必须在共享内存映射后调用 init()
 * - 最后一个进程释放前必须调用 destroy()
 */
class ConditionVariableData {
public:
    ConditionVariableData() noexcept = default;

    /**
     * @brief 初始化条件变量
     *
     * 初始化所有信号量和通知计数器，使其可用于进程间通知。
     * 使用 CAS 操作确保只有一个进程执行初始化逻辑（幂等）。
     *
     * 初始化内容：
     * 1. 使用 CAS 设置 m_initialized=true（失败则表示已初始化，直接返回）
     * 2. 重置所有通知计数器为0
     * 3. 初始化所有信号量为进程间共享（pshared=1），初始值为0
     *
     * 幂等性保证：
     * - 多个进程同时调用 init() 只有一个会执行初始化
     * - 后续调用会立即返回，不会重复初始化信号量
     *
     * 内存顺序：
     * - compare_exchange_strong 使用 acq_rel 保证初始化可见性
     * - store 使用 release 保证计数器初始化对其他进程可见
     *
     * 调用时机：
     * - 在共享内存首次创建后立即调用
     * - 只应调用一次，由第一个创建共享内存的进程调用
     *
     * 错误处理：
     * - sem_init() 失败会导致信号量处于未定义状态
     * - 实际使用中应检查返回值（当前实现省略）
     */
    void init() noexcept {
        bool expected = false;
        if (!m_initialized.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
            return;  // 已初始化，直接返回
        }

        for (size_t i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
            m_notificationCounts[i].store(0u, std::memory_order_release);
            sem_init(&m_semaphores[i], 1, 0);  // pshared=1: 进程间共享，初始值=0
        }
    }

    /**
     * @brief 销毁条件变量，释放信号量资源
     *
     * 清理所有信号量资源，防止资源泄漏。
     * 使用 exchange 操作确保只有一个进程执行销毁逻辑（幂等）。
     *
     * 销毁内容：
     * 1. 使用 exchange 原子地将 m_initialized 设置为 false
     *    - 如果原值为 false，说明未初始化或已销毁，直接返回
     *    - 如果原值为 true，继续执行销毁
     * 2. 调用 sem_destroy() 销毁所有信号量
     *
     * 幂等性保证：
     * - 多个进程同时调用 destroy() 只有一个会执行销毁
     * - 后续调用会立即返回，不会重复销毁信号量
     *
     * 调用时机：
     * - 在最后一个进程释放共享内存前调用
     * - 通常在 ShmManager 或 Subscriber 的析构函数中调用
     * - 应先检查 processCount，确定是最后一个进程时再调用
     *
     * 注意事项：
     * - 销毁后不能再使用任何通知/等待方法
     * - 如果有进程正在等待信号量，sem_destroy() 可能会失败
     * - 当前实现在析构前清空队列，确保没有等待者
     *
     * 线程安全性：
     * - 多个进程可以安全地同时调用 destroy()
     * - 只有一个进程会真正执行销毁操作
     */
    void destroy() noexcept {
        if (!m_initialized.exchange(false, std::memory_order_acq_rel)) {
            return;  // 未初始化或已销毁，直接返回
        }

        for (size_t i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
            sem_destroy(&m_semaphores[i]);
        }
    }

    /**
     * @brief 通知指定索引的订阅者
     *
     * 唤醒等待指定索引的订阅者进程，增加通知计数以避免丢失通知。
     *
     * @param index 订阅者索引（0 ~ MAX_SUBSCRIBER_COUNT-1）
     *
     * 实现步骤：
     * 1. 边界检查：index 必须在有效范围内
     * 2. 初始化检查：m_initialized 必须为 true
     * 3. 增加通知计数：fetch_add(1) 原子地增加 m_notificationCounts[index]
     * 4. 唤醒订阅者：sem_post() 释放信号量
     *
     * 通知计数的作用：
     * - 如果发布者快速发布多条数据，可能累积多次通知
     * - 使用计数而非布尔标志，确保订阅者不会遗漏通知
     * - 例如：发布者连续 notifyOne() 3次，计数变为3，订阅者循环消费3次
     *
     * 竞态场景：
     * - 订阅者正在 wait() 循环中检查计数
     * - 发布者调用 notifyOne() 增加计数并 sem_post()
     * - 订阅者被唤醒，CAS 成功消费计数，返回 true
     *
     * 内存顺序：
     * - load(m_initialized) 使用 acquire 确保看到初始化
     * - fetch_add 使用 acq_rel 确保计数增加对等待者可见
     * - sem_post 提供额外的 happens-before 保证
     *
     * 调用时机：
     * - Publisher 调用 dispatchChunk() 后
     * - 遍历订阅者端口时，对每个活跃订阅者调用 notifyOne()
     *
     * 错误处理：
     * - index 越界直接返回（静默失败）
     * - 未初始化时返回（避免操作未初始化的信号量）
     *
     * 示例：
     * @code
     * // 发布者分发数据后通知订阅者
     * void Publisher::dispatchChunk(ChunkHeader* chunk) {
     *     for (auto& port : m_subscriberPorts) {
     *         if (port.m_active) {
     *             port.m_queue.push(chunk);
     *             m_conditionVariable.notifyOne(port.m_index);
     *         }
     *     }
     * }
     * @endcode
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
     * @brief 通知所有订阅者
     *
     * 唤醒等待的所有订阅者进程，主要用于广播场景。
     *
     * 实现：
     * - 遍历所有 MAX_SUBSCRIBER_COUNT 个索引
     * - 对每个索引调用 notifyOne() 的逻辑（增加计数 + sem_post）
     *
     * 性能考虑：
     * - 即使订阅者不活跃，也会增加计数和 sem_post
     * - 可能造成不必要的信号量操作
     * - 建议使用 notifyOne() 进行定向通知
     *
     * 使用场景：
     * - 广播通知（当前 Light Iceoryx 中未使用）
     * - 特殊的全局事件通知
     *
     * 调用时机：
     * - 很少使用，通常用 notifyOne() 替代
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
     * @brief 无超时等待指定索引的通知
     *
     * 阻塞等待直到被 notifyOne() 唤醒。
     * 使用通知计数 + CAS 机制确保不丢失通知。
     *
     * @param index 订阅者索引（0 ~ MAX_SUBSCRIBER_COUNT-1）
     * @return true: 被唤醒并消费了通知
     *         false: 参数无效或未初始化
     *
     * 实现逻辑（无限循环）：
     * 1. 加载当前通知计数（memory_order_acquire）
     * 2. 如果计数 > 0：
     *    - 尝试用 CAS 将计数减 1（count → count-1）
     *    - CAS 成功：返回 true
     *    - CAS 失败：其他线程修改了计数，重试循环
     * 3. 如果计数 == 0：
     *    - 调用 sem_wait() 阻塞等待
     *    - 被唤醒后（可能是因为 spurious wakeup）继续循环检查计数
     *
     * 为什么需要 CAS 而不是 fetch_sub？
     * 竞态场景分析：
     * - 订阅者A: load(count=1) → 判断>0
     * - 订阅者B: load(count=1) → 判断>0 → fetch_sub(1) → count=0
     * - 订阅者A: fetch_sub(1) → count=-1（错误！）
     *
     * 使用 CAS 解决：
     * - 订阅者A: load(count=1) → CAS(1→0) → 成功
     * - 订阅者B: load(count=1) → CAS(1→0) → 失败 → 重试 → load(count=0) → sem_wait()
     *
     * 为什么 load 和 CAS 之间会失败？
     * - 其他线程可能调用了 notifyOne() 增加计数
     * - 其他订阅者可能消费了计数
     * - 需要重试加载最新值
     *
     * 线程安全性：
     * - 多个订阅者可以同时调用 wait()
     * - CAS 确保只有一个能成功消费计数
     * - 其他订阅者会继续等待 sem_wait()
     *
     * Spurious Wakeup（虚假唤醒）：
     * - POSIX 信号量可能会虚假唤醒（无 notifyOne 却被唤醒）
     * - 循环检查计数机制可以正确处理：
     *    - 被唤醒 → load(count) → 如果为0，继续 sem_wait()
     *
     * 使用示例：
     * @code
     * Subscriber sub("service");
     * while (running) {
     *     if (sub.wait()) {  // 阻塞等待通知
     *         ChunkHeader* chunk;
     *         if (sub.receive(chunk)) {
     *             process(chunk);
     *         }
     *     }
     * }
     * @endcode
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

    /**
     * @brief 带超时的等待指定索引的通知
     *
     * 阻塞等待直到被 notifyOne() 唤醒，或超时返回。
     * 使用 sem_timedwait() 实现精确的超时控制。
     *
     * @param index 订阅者索引（0 ~ MAX_SUBSCRIBER_COUNT-1）
     * @param timeoutMs 超时时间（毫秒），负数表示无超时
     * @return true: 被唤醒并消费了通知
     *         false: 超时或参数无效/未初始化
     *
     * 实现逻辑：
     * 1. 参数校验：index 范围、初始化状态
     * 2. 如果 timeoutMs < 0：直接调用 wait()（无超时）
     * 3. 计算绝对超时时间：
     *    - 使用 CLOCK_REALTIME 获取当前时间
     *    - 将 timeoutMs 转换为秒 + 纳秒
     *    - 处理纳秒溢出（>= 1秒则进位）
     * 4. 循环逻辑（与 wait() 类似）：
     *    - load(count) → 如果>0，CAS 消费并返回 true
     *    - 如果 == 0，sem_timedwait() 等待
     *    - 处理 ETIMEDOUT：返回 false
     *    - 其他错误：继续重试（如 EINTR 被中断）
     *    - 被唤醒后：继续循环检查计数
     *
     * 时间计算示例：
     * @code
     * timeoutMs = 1500
     * ts.tv_sec = current + 1  (1500ms = 1s + 500ms)
     * ts.tv_nsec = current_nsec + 500,000,000
     *
     * timeoutMs = 2500
     * ts.tv_sec = current + 2  (2500ms = 2s + 500ms)
     * ts.tv_nsec = current_nsec + 500,000,000
     *
     * 溢出处理：
     * ts.tv_nsec = 1'500'000'000 (>= 1'000'000'000)
     * ts.tv_sec += 1
     * ts.tv_nsec -= 1'000'000'000
     * @endcode
     *
     * 时钟选择：CLOCK_REALTIME
     * - 使用系统时钟，会受到系统时间调整影响
     * - 如果用户将系统时间调回，sem_timedwait 可能立即超时
     * - 更安全的替代方案：CLOCK_MONOTONIC（需要额外标志，Linux 2.6.28+）
     *
     * 超时语义：
     * - 从调用时开始计时（不是从进入循环开始）
     * - 即使多次 CAS 失败重试，也不会延长超时时间
     * - 超时后会返回 false，不会无限阻塞
     *
     * 错误处理：
     * - ETIMEDOUT: 超时，返回 false
     * - EINTR: 被信号中断，继续重试
     * - EINVAL: ts 时间无效（理论上不应发生）
     *
     * 使用示例：
     * @code
     * Subscriber sub("service");
     * while (running) {
     *     if (sub.waitFor(100)) {  // 等待 100ms
     *         ChunkHeader* chunk;
     *         if (sub.receive(chunk)) {
     *             process(chunk);
     *         }
     *     } else {
     *         // 超时，做其他工作
     *         doOtherWork();
     *     }
     * }
     * @endcode
     */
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
                continue;  // 其他错误（如 EINTR），重试
            }
            // 被唤醒后继续检查计数
        }
    }

    /**
     * @brief 获取指定索引的信号量指针
     *
     * 提供对底层 POSIX 信号量的访问，用于高级用途。
     * 当前 Light Iceoryx 实现中未使用此方法。
     *
     * @param index 订阅者索引（0 ~ MAX_SUBSCRIBER_COUNT-1）
     * @return 信号量指针，或 nullptr（参数无效/未初始化）
     *
     * 潜在用途：
     * - 实现非阻塞等待（sem_trywait）
     * - 实现轮询模式（避免阻塞）
     * - 调试和监控信号量状态
     *
     * 线程安全性：
     * - 返回的指针可以安全地使用
     * - 但调用者需要自己保证调用顺序（如先 init()）
     *
     * 注意事项：
     * - 不要手动调用 sem_post()/sem_wait() 破坏通知计数
     * - 使用 notifyOne()/wait()/waitFor() 接口更安全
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
    /**
     * @brief 初始化标志
     *
     * 使用 CAS 操作确保 init() 只执行一次。
     *
     * 状态转换：
     * - false → true: 首次 init() 成功
     * - true → false: 首次 destroy() 成功
     *
     * 内存顺序：
     * - compare_exchange_strong/exchange 使用 acq_rel
     * - load 使用 acquire
     *
     * 竞态保护：
     * - 防止多个进程同时初始化信号量
     * - 防止在未初始化状态下使用信号量
     */
    std::atomic<bool> m_initialized{false};

    /**
     * @brief 通知计数器数组
     *
     * 每个订阅者一个计数器，用于记录未消费的通知数量。
     *
     * 为什么使用计数而非布尔？
     * - 避免丢失快速连续的多次通知
     * - 发布者可能在订阅者唤醒期间多次 notifyOne()
     * - 使用布尔会导致后发通知丢失
     *
     * 示例场景：
     * - 订阅者正在 wait() 循环中
     * - 发布者连续 notifyOne() 3次
     * - 计数变为 3
     * - 订阅者被唤醒，CAS 消费 1，继续 wait()
     * - 再次 CAS 消费 1，继续 wait()
     * - 再次 CAS 消费 1，count=0，进入 sem_wait()
     *
     * 内存布局：
     * - 16 个 std::atomic<uint32_t>，每个 4 字节
     * - 总计 64 字节，适合缓存行对齐
     *
     * 内存顺序：
     * - load: acquire（获取通知）
     * - fetch_add: acq_rel（发布通知）
     * - compare_exchange: acq_rel/acquire（消费通知）
     */
    std::array<std::atomic<uint32_t>, MAX_SUBSCRIBER_COUNT> m_notificationCounts{};

    /**
     * @brief POSIX 信号量数组
     *
     * 每个订阅者一个进程间共享的信号量，用于阻塞唤醒。
     *
     * 信号量特性：
     * - 类型: sem_t（POSIX 有名信号量）
     * - 作用域: 进程间共享（pshared=1）
     * - 初始值: 0（表示"未通知"）
     * - 增减: sem_post() +1, sem_wait() -1（阻塞）
     *
     * init() 初始化：
     * @code
     * sem_init(&m_semaphores[i], 1, 0);
     *              ^^^^  ^^^
     *              |    +-- 初始值=0
     *              +------- pshared=1: 进程间共享
     * @endcode
     *
     * 内存占用：
     * - 每个 sem_t 约 32 字节（Linux glibc 实现）
     * - 16 个信号量约 512 字节
     *
     * 生命周期：
     * - init() 后可用
     * - destroy() 后不可用
     * - 共享内存释放后自动失效
     *
     * 注意事项：
     * - 必须在使用前调用 init()
     * - 必须在释放前调用 destroy()
     * - 不能跨进程传递 sem_t*（因为地址不同）
     * - 但可以通过共享内存索引访问
     */
    std::array<sem_t, MAX_SUBSCRIBER_COUNT> m_semaphores{};

} // namespace iox

#endif // LIGHT_ICEORYX_CONDITION_VARIABLE_DATA_HPP
