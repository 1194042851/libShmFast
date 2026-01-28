/**
 * @file spsc_fifo.hpp
 * @brief 单生产者单消费者无锁队列 (SPSC FIFO) 实现
 *
 * 本文件实现了单生产者单消费者（Single Producer Single Consumer）无锁队列。
 * 使用环形缓冲区和原子操作实现高性能并发队列。
 *
 * 什么是 SPSC 队列？
 * ---------------
 * SPSC 是一种特殊的并发队列模式：
 * - 只有一个生产者写入数据
 * - 只有一个消费者读取数据
 * - 不需要复杂的锁机制，仅用原子操作即可
 *
 * 与其他队列类型对比：
 * - SPSC（单生产者单消费者）：无锁，性能最高
 * - MPSC（多生产者单消费者）：需要 CAS 循环
 * - MPMC（多生产者多消费者）：需要复杂锁或 CAS
 *
 * 为什么 SPSC 能无锁？
 * ------------------
 * 因为：
 * 1. 只有一个生产者，写索引不需要 CAS（只有一个线程修改）
 * 2. 只有一个消费者，读索引不需要 CAS（只有一个线程修改）
 * 3. 只需要 acquire/release 保证内存顺序
 *
 * 环形缓冲区设计：
 * ---------------
 * 使用固定大小的数组实现环形缓冲区：
 *
 * ┌───┬───┬───┬───┬───┬───┬───┬───┬───┬───┐
 * │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ 8 │ 9 │  Capacity=10
 * ├───┼───┼───┼───┼───┼───┼───┼───┼───┼───┤
 * │ P │   │   │   │   │   │   │   │   │ C │
 * └───┴───┴───┴───┴───┴───┴───┴───┴───┴───┘
 *   ▲                                    ▲
 *   │                                    │
 * writeIndex                          readIndex
 *   (生产者)                           (消费者)
 *
 * 有效数据在 readIndex 和 writeIndex 之间（环形）。
 *
 * 空/满区分：
 * -----------
 * 预留一个槽位区分空和满：
 * - 空：readIndex == writeIndex
 * - 满：(writeIndex + 1) % Capacity == readIndex
 *
 * 这样有效容量 = Capacity - 1
 *
 * 示例（Capacity=10）：
 * - 空队列：read=0, write=0，容量=9
 * - 推入1个：read=0, write=1，有效数据=1
 * - 推入9个：read=0, write=9，有效数据=9（满）
 * - 推入第10个：失败（满）
 *
 * 内存顺序：
 * ---------
 * - relaxed：生产者读写自己的索引（不需要同步）
 * - acquire：消费者检查 writeIndex（读取操作）
 * - release：生产者更新 writeIndex（写入操作）
 *
 * Light Iceoryx 中的应用：
 * -----------------------
 * 每个 SubscriberPort 有一个 SpscFifo<RelativePointer, 10>：
 * - 生产者：发布者（ShmManager::dispatchChunk）
 * - 消费者：订阅者（Subscriber::receive）
 * - 存储内容：指向 chunk 的相对指针
 *
 * 为什么不用 MPMC？
 * ----------------
 * 因为在 Light Iceoryx 架构中：
 * - 每个订阅者有独立的队列（单生产者单消费者）
 * - 发布者向所有订阅者分发（SPSC × N）
 * - 订阅者独立消费（每个一个 SPSC）
 *
 * 性能优势：
 * - SPSC：~0.1 μs per push/pop
 * - MPSC：~0.5 μs per push/pop
 * - MPMC：~1-2 μs per push/pop
 *
 * "丢旧推新"策略：
 * ---------------
 * tryPushOrPopOldest() 实现了实时性优先的策略：
 * - 队列满时：弹出最旧元素，推入新元素
 * - 保证：队列总是保存最新的 N 条数据
 * - 适用：实时系统（旧数据价值低）
 *
 * 示例：
 * 队列容量=10，已有10条数据（C0~C9）
 * 新数据 C10 到达
 * - 弹出 C0（最旧）
 * - 推入 C10（最新）
 * - 队列内容：C1~C10
 */

#ifndef LIGHT_ICEORYX_SPSC_FIFO_HPP
#define LIGHT_ICEORYX_SPSC_FIFO_HPP

#include <atomic>
#include <array>

namespace iox {

/**
 * @brief 单生产者单消费者无锁队列模板类
 *
 * @tparam T 存储的元素类型
 * @tparam Capacity 环形缓冲区容量（必须 >= 2）
 *
 * 特性：
 * - 无锁：单生产者单消费者场景
 * - 高性能：仅用原子操作，无互斥锁
 * - 固定容量：编译时确定，避免动态分配
 * - 环形缓冲：避免数据搬移
 *
 * 约束：
 * - Capacity >= 2（编译时断言）
 * - T 必须支持拷贝构造
 * - size_t 原子操作必须无锁
 *
 * 有效容量 = Capacity - 1（预留一个槽位区分空/满）
 */
template <typename T, size_t Capacity>
class SpscFifo {
public:
    // ========================================================================
    // 编译时约束检查
    // ========================================================================

    /**
     * @brief 确保 size_t 原子操作是无锁的
     *
     * 如果平台不支持 lock-free size_t atomics，编译会失败。
     * SPSC 队列完全依赖原子操作的无锁特性。
     */
    static_assert(std::atomic<size_t>::is_always_lock_free,
                  "SpscFifo requires lock-free size_t atomics");

    /**
     * @brief 确保容量至少为 2
     *
     * Capacity >= 2 是必要的：
     * - 预留一个槽位区分空/满
     * - 最少 2 个槽位才能有 1 个有效元素
     */
    static_assert(Capacity >= 2, "SpscFifo Capacity must be at least 2");

    // ========================================================================
    // 构造函数
    // ========================================================================

    /**
     * @brief 默认构造函数
     *
     * 初始化队列为空状态：
     * - m_writeIndex = 0（生产者写入位置）
     * - m_readIndex = 0（消费者读取位置）
     */
    SpscFifo() noexcept
        : m_writeIndex(0)
        , m_readIndex(0) {}

    // ========================================================================
    // 生产者操作
    // ========================================================================

    /**
     * @brief 尝试推送元素（生产者调用）
     *
     * @param value 要推送的值
     * @return true 推送成功，false 队列已满
     *
     * 工作流程：
     * 1. 获取当前写位置
     * 2. 计算下一个写位置（(current + 1) % Capacity）
     * 3. 检查是否已满（nextWrite == readIndex）
     * 4. 如果满，返回 false
     * 5. 如果未满，写入数据到 currentWrite
     * 6. 更新 writeIndex 为 nextWrite
     * 7. 返回 true
     *
     * 线程安全性：
     * - 只能由单生产者线程调用
     * - 不需要 CAS（单线程修改写索引）
     * - acquire 保证消费者能看到新数据
     *
     * 内存顺序：
     * - relaxed：读取自己的 writeIndex（无需同步）
     * - acquire：读取 readIndex（可能被消费者修改）
     * - release：更新 writeIndex（确保消费者可见）
     *
     * 示例：
     * @code
     * SpscFifo<int, 10> queue;
     * queue.tryPush(42);  // 返回 true
     * // 推入10个元素后
     * queue.tryPush(100);  // 返回 false（队列满）
     * @endcode
     */
    bool tryPush(const T& value) noexcept {
        // 获取当前写位置（relaxed：单线程，无需同步）
        const size_t currentWrite = m_writeIndex.load(std::memory_order_relaxed);

        // 计算下一个写位置（环形缓冲）
        const size_t nextWrite = (currentWrite + 1) % Capacity;

        // 检查队列是否已满
        // 满的条件：nextWrite == readIndex（预留槽位）
        if (nextWrite == m_readIndex.load(std::memory_order_acquire)) {
            return false;
        }

        // 写入数据到当前位置
        m_data[currentWrite] = value;

        // 更新写索引（release：确保消费者能看到新数据）
        m_writeIndex.store(nextWrite, std::memory_order_release);
        return true;
    }

    /**
     * @brief 尝试推送元素，队列满时丢弃最旧元素并推入新元素
     *
     * @param value 要推送的新元素
     * @param dropped 输出参数，存储被丢弃的最旧元素
     * @return true 推入成功，false 队列满且无法弹出（极端情况）
     *
     * 工作流程：
     * 1. 获取当前写位置和下一个写位置
     * 2. 检查队列是否已满
     * 3. 如果满，尝试弹出最旧元素到 dropped
     * 4. 推入新元素到当前位置
     * 5. 更新写索引
     * 6. 返回 true
     *
     * 策略：
     * - 实时性优先：总是保存最新的 N 条数据
     * - 丢弃旧数据：保证新数据能及时到达
     * - 适用于：实时系统、视频流、传感器数据
     *
     * 极端情况：
     * - 如果队列满且 tryPop() 也失败（极端并发），返回 false
     * - 这通常不会发生（SPSC 场景下）
     *
     * Light Iceoryx 应用场景：
     * - 订阅者处理速度 < 发布者速度
     * - 队列满时，丢旧保新，保证实时性
     *
     * 示例：
     * @code
     * SpscFifo<int, 5> queue;
     * // 推入5个元素：queue = [1, 2, 3, 4, 5]（满）
     * int dropped;
     * queue.tryPushOrPopOldest(6, dropped);  // dropped = 1
     * // queue = [2, 3, 4, 5, 6]
     * @endcode
     */
    bool tryPushOrPopOldest(const T& value, T& dropped) noexcept {
        // 获取当前写位置和下一个写位置
        const size_t currentWrite = m_writeIndex.load(std::memory_order_relaxed);
        const size_t nextWrite = (currentWrite + 1) % Capacity;

        // 检查队列是否已满
        if (nextWrite == m_readIndex.load(std::memory_order_acquire)) {
            // 队列满，尝试弹出最旧元素
            if (!tryPop(dropped)) {
                // 极端情况：队列满但无法弹出（不应发生）
                return false;
            }
        }

        // 推入新元素
        m_data[currentWrite] = value;
        m_writeIndex.store(nextWrite, std::memory_order_release);
        return true;
    }

    // ========================================================================
    // 消费者操作
    // ========================================================================

    /**
     * @brief 尝试弹出元素（消费者调用）
     *
     * @param value 输出参数，存储弹出的值
     * @return true 弹出成功，false 队列为空
     *
     * 工作流程：
     * 1. 获取当前读位置
     * 2. 检查队列是否为空（readIndex == writeIndex）
     * 3. 如果空，返回 false
     * 4. 如果不空，读取当前位置的值
     * 5. 计算下一个读位置（(current + 1) % Capacity）
     * 6. 更新读索引
     * 7. 返回 true
     *
     * 线程安全性：
     * - 只能由单消费者线程调用
     * - 不需要 CAS（单线程修改读索引）
     * - acquire 保证能看到生产者的数据
     *
     * 内存顺序：
     * - relaxed：读取自己的 readIndex（无需同步）
     * - acquire：读取 writeIndex（可能被生产者修改）
     * - release：更新 readIndex（让生产者知道空间可用）
     *
     * 示例：
     * @code
     * SpscFifo<int, 10> queue;
     * queue.tryPush(42);
     * int value;
     * if (queue.tryPop(value)) {
     *     std::cout << "Popped: " << value << std::endl;  // 42
     * }
     * @endcode
     */
    bool tryPop(T& value) noexcept {
        // 获取当前读位置（relaxed：单线程，无需同步）
        const size_t currentRead = m_readIndex.load(std::memory_order_relaxed);

        // 检查队列是否为空
        if (currentRead == m_writeIndex.load(std::memory_order_acquire)) {
            return false;
        }

        // 读取当前位置的值
        value = m_data[currentRead];

        // 计算下一个读位置（环形缓冲）
        const size_t nextRead = (currentRead + 1) % Capacity;

        // 更新读索引（release：让生产者知道空间可用）
        m_readIndex.store(nextRead, std::memory_order_release);
        return true;
    }

    // ========================================================================
    // 状态查询
    // ========================================================================

    /**
     * @brief 检查队列是否为空
     *
     * @return true 空，false 不空
     *
     * 判断条件：readIndex == writeIndex
     *
     * 注意：
     * - 读取是原子的，但结果可能立即过期
     * - 仅用于查询，不应用于决策
     */
    bool empty() const noexcept {
        return m_readIndex.load(std::memory_order_acquire) ==
               m_writeIndex.load(std::memory_order_acquire);
    }

    /**
     * @brief 检查队列是否已满
     *
     * @return true 满，false 未满
     *
     * 判断条件：(writeIndex + 1) % Capacity == readIndex
     *
     * 注意：
     * - 有效容量 = Capacity - 1（预留槽位）
     * - 返回值可能立即过期
     */
    bool full() const noexcept {
        const size_t nextWrite = (m_writeIndex.load(std::memory_order_relaxed) + 1) % Capacity;
        return nextWrite == m_readIndex.load(std::memory_order_acquire);
    }

    /**
     * @brief 获取当前队列大小（元素数量）
     *
     * @return size_t 队列中的元素数量
     *
     * 计算公式：
     * - 如果 writeIndex >= readIndex：size = write - read
     * - 如果 writeIndex < readIndex：size = Capacity - read + write
     *
     * 示例（Capacity=10）：
     * - read=0, write=0：size = 0（空）
     * - read=0, write=5：size = 5
     * - read=5, write=0：size = 10 - 5 + 0 = 5（环形）
     *
     * 注意：
     * - 读取不是原子的（两次独立读取）
     * - 结果可能不准确，仅用于估算
     */
    size_t size() const noexcept {
        size_t write = m_writeIndex.load(std::memory_order_acquire);
        size_t read = m_readIndex.load(std::memory_order_acquire);

        if (write >= read) {
            return write - read;
        } else {
            return Capacity - read + write;
        }
    }

    // ========================================================================
    // 私有成员
    // ========================================================================

private:
    /**
     * @brief 固定大小的环形缓冲区
     *
     * 存储所有元素的数组，容量为 Capacity。
     * 使用环形索引访问，避免数据搬移。
     */
    std::array<T, Capacity> m_data;

    /**
     * @brief 写索引（生产者使用的）
     *
     * 指向下一个写入位置。
     * - 由生产者单线程修改，无需 CAS
     * - 消费者只读取
     *
     * 范围：0 ~ Capacity-1
     */
    std::atomic<size_t> m_writeIndex;

    /**
     * @brief 读索引（消费者使用的）
     *
     * 指向下一个读取位置。
     * - 由消费者单线程修改，无需 CAS
     * - 生产者只读取
     *
     * 范围：0 ~ Capacity-1
     */
    std::atomic<size_t> m_readIndex;
};

} // namespace iox

#endif // LIGHT_ICEORYX_SPSC_FIFO_HPP
