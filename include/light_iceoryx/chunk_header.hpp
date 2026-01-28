/**
 * @file chunk_header.hpp
 * @brief Chunk 头部定义 - Chunk 池的基本单元
 *
 * 本文件定义了 ChunkHeader 结构，它是 Chunk 池中每个数据块的元数据头部。
 *
 * Chunk 是什么？
 * ------------
 * Chunk 是共享内存数据区的固定大小块，用于存储发布/订阅数据。
 * 每个 chunk 包含：
 * - ChunkHeader：元数据头部（本文件定义）
 * - User Payload：用户实际数据
 *
 * 内存布局：
 * ---------
 * ┌─────────────────────────────────────────────────────┐
 * │ ChunkHeader (固定大小，约 80 字节）               │
 * ├─────────────────────────────────────────────────────┤
 * │ User Payload (可变大小，≤ chunkSize - sizeof(Header))│
 * └─────────────────────────────────────────────────────┘
 *
 * Chunk 的生命周期：
 * ---------------
 * 1. FREE（空闲）：在空闲链表中，等待分配
 * 2. IN_USE（使用中）：
 *    - 发布者 loan() → 分配 chunk，状态变成 IN_USE
 *    - 发布者 publish() → 分发给订阅者，引用计数增加
 *    - 订阅者 receive() → 接收 chunk，持有引用
 *    - 订阅者 release() → 释放引用，引用计数递减
 * 3. 引用计数归零 → 自动回收到空闲链表（状态变回 FREE）
 *
 * 引用计数机制：
 * -------------
 * ref_count 记录当前持有该 chunk 引用的进程数。
 * 典型引用计数变化：
 *
 * 发布者发布（3 个订阅者）：
 *   ref_count = 4  (发布者 + 3 个订阅者）
 *
 * 订阅者 1 release()：
 *   ref_count = 3
 *
 * 订阅者 2 release()：
 *   ref_count = 2
 *
 * 订阅者 3 release()：
 *   ref_count = 1
 *
 * 发布者 publish() 结束：
 *   ref_count = 0 → 回收 chunk 到空闲链表
 *
 * 双重释放保护：
 * -------------
 * 使用 CAS 循环和哨兵值防止 ref_count 下溢：
 * - 如果 ref_count 已经是 0，返回 RELEASE_REF_ALREADY_ZERO
 * - 调用方检测到该值，知道不应该回收 chunk
 * - 避免 ref_count 从 0 变成 0xFFFFFFFF（下溢）
 *
 * 序列号机制：
 * ------------
 * sequence_number 是单调递增的全局序号，用于：
 * - 检测丢包：订阅者可以检查序列号是否连续
 * - 消息排序：保证消息顺序
 * - 时序分析：可以计算消息之间的时间间隔
 */

#ifndef LIGHT_ICEORYX_CHUNK_HEADER_HPP
#define LIGHT_ICEORYX_CHUNK_HEADER_HPP

#include "types.hpp"
#include "relative_pointer.hpp"
#include <atomic>

namespace iox {

/**
 * @brief Chunk 头部结构
 *
 * 每个 chunk 的元数据头部，包含大小、状态、引用计数等信息。
 * 位于 chunk 的起始位置，占用固定大小。
 *
 * 字段说明：
 * - m_chunkSize：chunk 总大小（包括头部 + payload）
 * - m_userPayloadSize：用户数据大小
 * - sequence_number：全局单调递增序号
 * - ref_count：引用计数，管理 chunk 生命周期
 * - m_state：chunk 状态（FREE / IN_USE）
 * - m_nextChunk：指向下一个 chunk（用于链表管理）
 * - m_prevChunk：指向上一个 chunk（用于链表管理）
 */
struct ChunkHeader {
    // ========================================================================
    // 基本信息字段
    // ========================================================================

    /**
     * @brief chunk 总大小（字节数）
     *
     * 包括 ChunkHeader + User Payload 的总大小。
     * 所有 chunk 大小相同（由 ShmManager 构造参数指定）。
     *
     * 用途：
     * - 计算下一个 chunk 的起始地址
     * - 验证数据边界
     * - 空闲链表管理
     *
     * 示例：
     * chunkSize = 4096 字节（4KB）
     * chunk[0]: 0 ~ 4095
     * chunk[1]: 4096 ~ 8191
     * chunk[2]: 8192 ~ 12287
     */
    uint64_t m_chunkSize;

    /**
     * @brief 用户数据大小（字节数）
     *
     * 实际写入 User Payload 的数据大小。
     * 必须 ≤ m_chunkSize - sizeof(ChunkHeader)。
     *
     * 用途：
     * - 订阅者读取时知道有效数据大小
     * - 避免读取越界
     * - 支持可变长数据（payload 可以小于最大容量）
     *
     * 示例：
     * chunkSize = 4096
     * sizeof(ChunkHeader) = 80
     * 最大 payload = 4096 - 80 = 4016
     * 实际 payload = 256（用户只写了 256 字节）
     */
    uint64_t m_userPayloadSize;

    // ========================================================================
    // 原子控制字段
    // ========================================================================

    /**
     * @brief 序列号（单调递增）
     *
     * 全局唯一的递增序号，由发布者在 publish() 时分配。
     * 用于检测丢包和保证消息顺序。
     *
     * 特性：
     * - 原子操作：多线程安全
     * - 单调递增：每次 publish() +1
     * - 全局唯一：整个服务共享一个序列号生成器
     *
     * 用途：
     * - 丢包检测：订阅者检查序列号是否连续
     * - 消息排序：按序列号处理消息
     * - 历史回溯：记录特定序列号的消息
     *
     * 示例：
     * 发布者发布 3 条消息：
     *   Msg1: sequence_number = 0
     *   Msg2: sequence_number = 1
     *   Msg3: sequence_number = 2
     *
     * 订阅者收到：
     *   Msg1 (seq=0), Msg3 (seq=2)
     *   → 检测到 Msg2 (seq=1) 丢失
     */
    std::atomic<uint64_t> sequence_number{0};

    /**
     * @brief 引用计数
     *
     * 记录当前持有该 chunk 引用的进程数。
     * 引用计数归零时，chunk 自动回收到空闲链表。
     *
     * 初始值：
     * - 发布者 publish() 后：ref_count = 订阅者数 + 1（发布者自己）
     *
     * 递减时机：
     * - 订阅者 release() 或 receive() 自动释放前一条时
     * - 发布者 publish() 结束时
     *
     * 回收时机：
     * - ref_count == 0 → addToFreeList(chunk)
     *
     * 并发安全：
     * - 使用 fetch_add() 和 CAS 实现原子递增/递减
     * - 使用 RELEASE_REF_ALREADY_ZERO 哨兵值防止双重释放
     */
    std::atomic<uint64_t> ref_count{0};

    /**
     * @brief chunk 状态
     *
     * 标识 chunk 当前是在空闲链表中还是被使用。
     *
     * 状态转换：
     * FREE → IN_USE: 发布者 loan() 分配时
     * IN_USE → FREE: 引用计数归零回收时
     *
     * 用途：
     * - 快速判断 chunk 是否可用
     * - 调试和监控
     * - 防止重复分配
     */
    std::atomic<ChunkState> m_state;

    // ========================================================================
    // 链表指针字段
    // ========================================================================

    /**
     * @brief 指向下一个 chunk 的相对指针
     *
     * 用于构建链表：
     * - 空闲链表：FREE chunk 之间的链接
     * - 可能用于其他链表结构（如双向链表）
     *
     * 特性：
     * - 相对指针：跨进程安全
     * - tag 版本号：ABA 预防
     * - 无锁操作：支持 CAS 更新
     */
    RelativePointer m_nextChunk;

    /**
     * @brief 指向上一个 chunk 的相对指针
     *
     * 用于构建双向链表，当前实现中主要用于调试。
     * 未来可能用于：
     * - 双向遍历
     * - 快速删除
     * - LRU 缓存
     */
    RelativePointer m_prevChunk;

    // ========================================================================
    // 构造和初始化
    // ========================================================================

    /**
     * @brief 默认构造函数
     *
     * 初始化所有字段为默认值：
     * - m_chunkSize = 0
     * - m_userPayloadSize = 0
     * - sequence_number = 0
     * - ref_count = 0
     * - m_state = FREE
     */
    ChunkHeader() noexcept
        : m_chunkSize(0)
        , m_userPayloadSize(0)
        , m_state(ChunkState::FREE) {}

    /**
     * @brief 初始化 chunk（用于 chunk 池初始化）
     *
     * @param chunkSize chunk 总大小（字节数）
     * @param userPayloadSize 最大用户数据大小（字节数）
     *
     * 由 ShmManager::initChunkPool() 调用，初始化每个 chunk。
     *
     * 初始化操作：
     * - 设置 chunk 大小
     * - 设置 payload 最大容量
     * - 标记为 FREE 状态
     *
     * 注意：
     * - sequence_number 和 ref_count 在分配时才设置
     * - m_nextChunk 和 m_prevChunk 在构建空闲链表时设置
     */
    void init(uint64_t chunkSize, uint64_t userPayloadSize) noexcept {
        m_chunkSize = chunkSize;
        m_userPayloadSize = userPayloadSize;
        m_state = ChunkState::FREE;
    }

    // ========================================================================
    // Payload 访问
    // ========================================================================

    /**
     * @brief 获取用户数据区的指针
     *
     * @return void* 指向 user payload 起始地址的指针
     *
     * Payload 紧跟在 ChunkHeader 之后：
     * payload地址 = this + sizeof(ChunkHeader)
     *
     * 类型转换示例：
     * @code
     * struct Message {
     *     int id;
     *     float value;
     * };
     *
     * ChunkHeader* chunk = ...;
     * Message* msg = reinterpret_cast<Message*>(chunk->getUserPayload());
     * msg->id = 123;
     * msg->value = 456.78f;
     * @endcode
     */
    void* getUserPayload() noexcept {
        return reinterpret_cast<void*>(this + 1);
    }

    /**
     * @brief 获取用户数据区的指针（便捷方法）
     *
     * @return void* 指向 user payload 的指针
     *
     * 等价于 getUserPayload()，但使用字节偏移计算，更明确。
     */
    void* payload() {
        return reinterpret_cast<uint8_t*>(this) + sizeof(ChunkHeader);
    }

    /**
     * @brief 获取用户数据区的常量指针（便捷方法）
     *
     * @return const void* 指向 user payload 的常量指针
     */
    const void* payload() const {
        return reinterpret_cast<const uint8_t*>(this) + sizeof(ChunkHeader);
    }

    // ========================================================================
    // 引用计数管理
    // ========================================================================

    /**
     * @brief 增加引用计数
     *
     * @return uint32_t 递增后的引用计数
     *
     * 原子操作：使用 fetch_add() 原子递增 ref_count。
     *
     * 调用场景：
     * - dispatchChunk()：为每个订阅者增加引用
     *   初始：ref_count = 1（发布者）
     *   订阅者1: addRef() → ref_count = 2
     *   订阅者2: addRef() → ref_count = 3
     *   订阅者3: addRef() → ref_count = 4
     *
     * 内存顺序：acq_rel 确保递增操作对所有线程可见
     */
    uint32_t addRef() noexcept {
        return static_cast<uint32_t>(ref_count.fetch_add(1, std::memory_order_acq_rel) + 1);
    }

    /**
     * @brief 减少引用计数
     *
     * @return uint32_t 递减后的引用计数，或 RELEASE_REF_ALREADY_ZERO
     *
     * 原子操作：使用 CAS 循环实现原子递减，防止下溢。
     *
     * 返回值含义：
     * - 0：递减到 0，可以回收 chunk
     * - >0：递减后仍有引用，暂不回收
     * - RELEASE_REF_ALREADY_ZERO：已经是 0，未发生递减，不应回收
     *
     * CAS 循环流程：
     * 1. 读取当前 ref_count 到 current
     * 2. 如果 current == 0，返回哨兵值
     * 3. 尝试 CAS: current → current - 1
     * 4. CAS 成功：返回 current - 1
     * 5. CAS 失败：重新加载 current，继续循环
     *
     * 调用场景：
     * - 订阅者 release()：释放自己的引用
     * - 订阅者 receive()：自动释放上一条
     * - 发布者 publish()：释放自己的引用
     * - 队列满时丢弃旧数据：释放被丢弃 chunk 的引用
     *
     * 使用示例：
     * @code
     * uint32_t newCount = chunk->releaseRef();
     * if (newCount == 0) {
     *     // 所有引用都已释放，回收到池
     *     addToFreeList(chunk);
     * } else if (newCount == RELEASE_REF_ALREADY_ZERO) {
     *     // 已经是 0，防止双重释放
     *     std::cerr << "Warning: double release detected" << std::endl;
     * } else {
     *     // 还有其他引用，暂不回收
     * }
     * @endcode
     */
    uint32_t releaseRef() noexcept {
        uint64_t current = ref_count.load(std::memory_order_acquire);
        while (true) {
            if (current == 0) {
                // ref_count 已经是 0，返回哨兵值
                // 调用方检测到该值，知道不应该回收 chunk
                return RELEASE_REF_ALREADY_ZERO;
            }
            // 尝试 CAS：current → current - 1
            // acquire 用于读取 current，acq_rel 用于成功后的写入
            if (ref_count.compare_exchange_weak(current, current - 1,
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
                return static_cast<uint32_t>(current - 1);
            }
            // CAS 失败，current 已被更新为最新值，继续循环
        }
    }

    /**
     * @brief 获取当前引用计数
     *
     * @return uint32_t 当前引用计数值
     *
     * 原子读取，用于调试和监控。
     *
     * 注意：
     * - 读取的值可能立即过期（其他线程可能修改）
     * - 仅用于监控，不应用于决策
     */
    uint32_t getRefCount() const noexcept {
        return static_cast<uint32_t>(ref_count.load(std::memory_order_acquire));
    }

    // ========================================================================
    // 状态管理
    // ========================================================================

    /**
     * @brief 检查 chunk 是否空闲
     *
     * @return true 空闲（FREE），false 使用中（IN_USE）
     *
     * 用途：
     * - 空闲链表管理：只操作 FREE 状态的 chunk
     * - 状态检查：调试和监控
     */
    bool isFree() const noexcept {
        return m_state.load(std::memory_order_acquire) == ChunkState::FREE;
    }

    /**
     * @brief 标记 chunk 为使用中
     *
     * 调用时机：
     * - 发布者 allocateChunk() 分配 chunk 时
     *
     * 状态转换：
     * FREE → IN_USE
     *
     * 内存顺序：release 确保状态更新对其他线程可见
     */
    void markInUse() noexcept {
        m_state.store(ChunkState::IN_USE, std::memory_order_release);
    }

    /**
     * @brief 标记 chunk 为空闲
     *
     * 调用时机：
     * - ref_count 归零，chunk 回收到空闲链表时
     *
     * 状态转换：
     * IN_USE → FREE
     */
    void markFree() noexcept {
        m_state.store(ChunkState::FREE, std::memory_order_release);
    }
};

} // namespace iox

#endif // LIGHT_ICEORYX_CHUNK_HEADER_HPP
