#ifndef LIGHT_ICEORYX_SPSC_FIFO_HPP
#define LIGHT_ICEORYX_SPSC_FIFO_HPP

#include <atomic>
#include <array>

namespace iox {

/**
 * @brief 单生产者单消费者无锁队列 (SPSC FIFO)
 *
 * 基于 Iceoryx 的 SpscFifo 实现。
 * 使用环形缓冲区和原子操作实现高性能并发队列。
 */
template <typename T, size_t Capacity>
class SpscFifo {
public:
    static_assert(std::atomic<size_t>::is_always_lock_free,
                  "SpscFifo requires lock-free size_t atomics");
    static_assert(Capacity >= 2, "SpscFifo Capacity must be at least 2");

    SpscFifo() noexcept
        : m_writeIndex(0)
        , m_readIndex(0) {}

    /**
     * @brief 尝试推送元素（生产者调用）
     * @param value 要推送的值
     * @return 成功返回 true，队列满返回 false
     */
    bool tryPush(const T& value) noexcept {
        // 预留一个槽位区分满/空，有效容量为 Capacity - 1
        const size_t currentWrite = m_writeIndex.load(std::memory_order_relaxed);
        const size_t nextWrite = (currentWrite + 1) % Capacity;

        // 检查队列是否已满
        if (nextWrite == m_readIndex.load(std::memory_order_acquire)) {
            return false;
        }

        m_data[currentWrite] = value;
        m_writeIndex.store(nextWrite, std::memory_order_release);
        return true;
    }

    /**
     * @brief 尝试推送元素，满时返回被丢弃的最旧元素
     * @param value 要推送的值
     * @param dropped 输出参数，保存被丢弃的最旧元素
     * @return true 表示成功推入；false 表示队列满且未推入
     */
    bool tryPushOrPopOldest(const T& value, T& dropped) noexcept {
        const size_t currentWrite = m_writeIndex.load(std::memory_order_relaxed);
        const size_t nextWrite = (currentWrite + 1) % Capacity;

        // 队列满：让调用方决定如何处理被丢弃元素
        if (nextWrite == m_readIndex.load(std::memory_order_acquire)) {
            if (!tryPop(dropped)) {
                return false;
            }
        }

        m_data[currentWrite] = value;
        m_writeIndex.store(nextWrite, std::memory_order_release);
        return true;
    }

    /**
     * @brief 尝试弹出元素（消费者调用）
     * @param value 输出参数，存储弹出的值
     * @return 成功返回 true，队列空返回 false
     */
    bool tryPop(T& value) noexcept {
        const size_t currentRead = m_readIndex.load(std::memory_order_relaxed);

        // 检查队列是否为空
        if (currentRead == m_writeIndex.load(std::memory_order_acquire)) {
            return false;
        }

        value = m_data[currentRead];
        const size_t nextRead = (currentRead + 1) % Capacity;
        m_readIndex.store(nextRead, std::memory_order_release);
        return true;
    }

    /**
     * @brief 检查队列是否为空
     */
    bool empty() const noexcept {
        return m_readIndex.load(std::memory_order_acquire) ==
               m_writeIndex.load(std::memory_order_acquire);
    }

    /**
     * @brief 检查队列是否已满
     */
    bool full() const noexcept {
        const size_t nextWrite = (m_writeIndex.load(std::memory_order_relaxed) + 1) % Capacity;
        return nextWrite == m_readIndex.load(std::memory_order_acquire);
    }

    /**
     * @brief 获取当前队列大小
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

private:
    std::array<T, Capacity> m_data;
    std::atomic<size_t> m_writeIndex;  // 生产者写入位置
    std::atomic<size_t> m_readIndex;   // 消费者读取位置
};

} // namespace iox

#endif // LIGHT_ICEORYX_SPSC_FIFO_HPP
