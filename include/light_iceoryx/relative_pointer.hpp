/**
 * @file relative_pointer.hpp
 * @brief 相对指针实现 - Light Iceoryx 核心机制
 *
 * 本文件实现了相对指针（RelativePointer），用于解决不同进程间共享内存地址不一致的问题。
 *
 * 为什么要用相对指针？
 * -------------------
 * 在传统的跨进程通信中，不同进程映射同一块共享内存时，其虚拟地址可能不同：
 *
 * 进程 A: chunk 的虚拟地址 = 0x7F1234000000
 * 进程 B: 同一 chunk 的虚拟地址 = 0x7F4567800000
 *
 * 如果使用绝对指针，进程 A 存储的指针在进程 B 中无法正确解析。
 *
 * 相对指针解决方案：
 * -------------------
 * 相对指针使用段 ID + 偏移量的方式存储位置，而不是绝对地址：
 *
 * [Tag:16位][SegmentId:16位][Offset:32位]
 *
 * - SegmentId: 标识指向哪个共享内存段（管理段或数据段）
 * - Offset: 在该段内的字节偏移量
 * - Tag: 版本号，用于预防 ABA 问题
 *
 * 跨进程解析：
 * -----------
 * 每个进程映射共享内存时，记录自己的基址数组：
 * void* segmentBases[] = {managementBase, dataBase};
 *
 * 解析时：
 * 绝对地址 = segmentBases[SegmentId] + Offset
 *
 * 这样无论进程映射到什么地址，相对偏移不变，都能正确解析。
 *
 * ABA 问题预防：
 * -------------
 * 在无锁数据结构（如空闲链表）中，可能出现 ABA 问题：
 *
 * 时刻1: 链表 A -> B -> C，头指针 = A
 * 时刻2: A 被弹出并分配给发布者使用
 * 时刻3: A 被释放并回收到空闲链表（链表变成 A -> B -> C）
 * 时刻4: 线程尝试 CAS 操作，看到头指针还是 A，误认为没变化
 *
 * 解决方案：
 * - 每次指针更新时，tag 递增（A->B，tag 从 0 变成 1）
 * - 即使 offset 相同，tag 不同则视为不同指针
 * - CAS 操作会同时比较 tag，避免 ABA 问题
 *
 * 内存布局：
 * ---------
 * uint64_t m_raw 的位布局：
 * +--------------+--------------+-------------------------------+
 * | Tag (16位)   | SegID (16位) | Offset (32位)                |
 * | [63..48]     | [47..32]     | [31..0]                      |
 * +--------------+--------------+-------------------------------+
 *
 * 使用示例：
 * ---------
 * @code
 * // 1. 创建相对指针
 * RelativePointer ptr(SEGMENT_ID_DATA, 4096);
 *
 * // 2. 传递给其他进程（存储在共享内存中）
 * subscriberPort.m_queue.tryPush(ptr);
 *
 * // 3. 其他进程读取并解析
 * void* bases[] = {managementBase, dataBase};
 * ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(bases);
 *
 * // 4. bumped() 用于无锁栈，增加 tag 版本号
 * RelativePointer next = ptr.bumped();
 * @endcode
 */

#ifndef LIGHT_ICEORYX_RELATIVE_POINTER_HPP
#define LIGHT_ICEORYX_RELATIVE_POINTER_HPP

#include "types.hpp"
#include <cstdint>
#include <atomic>

namespace iox {

/**
 * @brief 相对指针类
 *
 * 使用段 ID + 偏移量 + 标签的三元组实现跨进程指针。
 * 整体占用 8 字节（64 位原子整数），支持无锁 CAS 操作。
 *
 * 特性：
 * - 原子操作：所有操作都是原子的，支持无锁数据结构
 * - 跨进程安全：不依赖绝对地址，适应不同进程映射地址
 * - ABA 预防：通过 tag 版本号避免 ABA 问题
 * - 类型安全：支持模板化的 toAbsolute() 方法
 */
class RelativePointer {
public:
    /**
     * @brief 编译时断言，确保平台支持无锁 64 位原子操作
     *
     * 如果平台不支持 lock-free 64-bit atomics，编译会失败。
     * 这是因为相对指针的核心功能（CAS）需要无锁原子操作。
     */
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "RelativePointer requires lock-free 64-bit atomics");

    /**
     * @brief 默认构造函数
     *
     * 初始化为无效指针（SegmentId=0, Offset=INVALID_OFFSET）
     */
    RelativePointer() noexcept {
        reset();
    }

    /**
     * @brief 构造函数（指定段 ID 和偏移量）
     *
     * @param segmentId 段 ID（0=管理段，1=数据段）
     * @param offset 在该段内的字节偏移量
     *
     * tag 初始化为 0
     */
    RelativePointer(SegmentId segmentId, Offset offset) noexcept {
        m_raw.store(pack(segmentId, offset, 0), std::memory_order_relaxed);
    }

    /**
     * @brief 拷贝构造函数
     *
     * @param other 要拷贝的相对指针
     *
     * 使用 acquire 语义读取源，确保可见性
     */
    RelativePointer(const RelativePointer& other) noexcept {
        m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_relaxed);
    }

    /**
     * @brief 拷贝赋值运算符
     *
     * @param other 要拷贝的相对指针
     * @return *this
     *
     * 使用 release 语义写入，确保其他线程可见
     */
    RelativePointer& operator=(const RelativePointer& other) noexcept {
        if (this != &other) {
            m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_release);
        }
        return *this;
    }

    /**
     * @brief 移动构造函数
     *
     * @param other 要移动的相对指针
     *
     * 相对指针没有资源所有权，移动和拷贝语义相同
     */
    RelativePointer(RelativePointer&& other) noexcept {
        m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_relaxed);
    }

    /**
     * @brief 移动赋值运算符
     *
     * @param other 要移动的相对指针
     * @return *this
     */
    RelativePointer& operator=(RelativePointer&& other) noexcept {
        if (this != &other) {
            m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_release);
        }
        return *this;
    }

    /**
     * @brief 获取段 ID
     *
     * @return SegmentId 段标识符（0=管理段，1=数据段）
     *
     * 从 m_raw 的高 16 位提取（[47..32]）
     */
    SegmentId getSegmentId() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<SegmentId>((raw >> 32) & 0xFFFF);
    }

    /**
     * @brief 获取偏移量
     *
     * @return Offset 在段内的字节偏移量
     *
     * 从 m_raw 的低 32 位提取（[31..0]）
     */
    Offset getOffset() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<Offset>(raw & 0xFFFFFFFFULL);
    }

    /**
     * @brief 获取标签（版本号）
     *
     * @return PointerTag 标签值（用于 ABA 预防）
     *
     * 从 m_raw 的最高 16 位提取（[63..48]）
     */
    PointerTag tag() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<PointerTag>((raw >> 48) & 0xFFFF);
    }

    /**
     * @brief 检查指针是否有效
     *
     * @return true 有效，false 无效
     *
     * 判断条件：
     * - SegmentId 不是 INVALID_SEGMENT_ID
     * - SegmentId < 2（只支持管理段和数据段）
     * - Offset 不是 INVALID_OFFSET
     */
    bool isValid() const noexcept {
        const SegmentId seg = getSegmentId();
        return (seg != INVALID_SEGMENT_ID) && (seg < 2) && (getOffset() != INVALID_OFFSET);
    }

    /**
     * @brief 设置指针值（tag 重置为 0）
     *
     * @param segmentId 段 ID
     * @param offset 偏移量
     *
     * 注意：tag 会被重置为 0，用于创建新指针
     */
    void set(SegmentId segmentId, Offset offset) noexcept {
        m_raw.store(pack(segmentId, offset, 0), std::memory_order_release);
    }

    /**
     * @brief 重置为无效指针
     *
     * 设置 SegmentId=0, Offset=INVALID_OFFSET, Tag=0
     * 用于标记指针为空状态
     */
    void reset() noexcept {
        m_raw.store(pack(0, INVALID_OFFSET, 0), std::memory_order_release);
    }

    /**
     * @brief 静态工厂方法：创建带指定 tag 的指针
     *
     * @param segmentId 段 ID
     * @param offset 偏移量
     * @param tag 标签（版本号）
     * @return RelativePointer 创建的相对指针
     *
     * 用途：在无锁数据结构中，需要保留原 tag 时使用
     */
    static RelativePointer withTag(SegmentId segmentId, Offset offset, PointerTag tag) noexcept {
        RelativePointer p;
        p.m_raw.store(pack(segmentId, offset, tag), std::memory_order_relaxed);
        return p;
    }

    /**
     * @brief 创建 tag 递增的新指针
     *
     * @return RelativePointer tag 递增后的新指针
     *
     * 用途：
     * - 用于无锁栈的 push 操作
     * - 每次指针修改都会 bump tag，避免 ABA 问题
     *
     * 示例：
     * @code
     * // 无锁栈的 push 操作
     * RelativePointer newHead(SEGMENT_ID_DATA, newChunkOffset);
     * RelativePointer expectedHead = freeHead.load();
     * do {
     *     newHead.m_nextChunk = expectedHead;  // 链接到原头
     *     newHead = newHead.bumped();         // tag 递增
     * } while (!freeHead.compare_exchange_strong(expectedHead, newHead));
     * @endcode
     */
    RelativePointer bumped() const noexcept {
        return withTag(getSegmentId(), getOffset(), static_cast<PointerTag>(tag() + 1));
    }

    /**
     * @brief 将相对指针解析为绝对地址
     *
     * @tparam U 目标类型
     * @param segmentBases 段基址数组，segmentBases[0]=管理段基址，segmentBases[1]=数据段基址
     * @return U* 绝对地址指针
     *
     * 解析公式：绝对地址 = segmentBases[SegmentId] + Offset
     *
     * 注意：
     * - segmentBases 必须由每个进程在映射共享内存时自己记录
     * - 不同进程的 segmentBases 不同，但解析出的绝对地址对本进程有效
     *
     * 示例：
     * @code
     * void* bases[] = {m_managementAddr, m_dataAddr};
     * ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(bases);
     * @endcode
     */
    template <typename U>
    U* toAbsolute(void* const* segmentBases) const noexcept {
        if (!isValid()) {
            return nullptr;
        }
        void* base = segmentBases[getSegmentId()];
        return reinterpret_cast<U*>(reinterpret_cast<uint8_t*>(base) + getOffset());
    }

    /**
     * @brief 将相对指针解析为常量绝对地址
     *
     * @tparam U 目标类型
     * @param segmentBases 段基址数组（const 版本）
     * @return const U* 常量绝对地址指针
     */
    template <typename U>
    const U* toAbsolute(const void* const* segmentBases) const noexcept {
        if (!isValid()) {
            return nullptr;
        }
        const void* base = segmentBases[getSegmentId()];
        return reinterpret_cast<const U*>(reinterpret_cast<const uint8_t*>(base) + getOffset());
    }

    /**
     * @brief 原子比较并交换操作（CAS）
     *
     * @param expected 期望的当前值（输入输出参数，失败时更新为实际值）
     * @param desired 期望的新值
     * @param order 内存顺序（默认 acq_rel）
     * @return true CAS 成功，false CAS 失败
     *
     * 用于无锁数据结构（如空闲链表）的原子更新。
     *
     * 工作流程：
     * 1. 读取当前值到 expected
     * 2. 如果当前值 == expected，则设置为 desired
     * 3. 如果当前值 != expected，则将实际值写回 expected
     * 4. 返回是否成功
     *
     * ABA 预防：
     * - CAS 比较的是完整的 64 位值（包括 tag）
     * - 即使 offset 相同，tag 不同则 CAS 失败
     *
     * 示例：
     * @code
     * RelativePointer expected = head.load();
     * RelativePointer desired = newChunk;
     * do {
     *     desired.m_nextChunk = expected;  // 链接到当前头
     *     desired = desired.bumped();     // tag 递增
     * } while (!head.compare_exchange_strong(expected, desired));
     * @endcode
     */
    bool compare_exchange_strong(RelativePointer& expected, const RelativePointer& desired, std::memory_order order = std::memory_order_acq_rel) noexcept {
        uint64_t exp = expected.m_raw.load(std::memory_order_acquire);
        const uint64_t des = desired.m_raw.load(std::memory_order_relaxed);
        bool ok = m_raw.compare_exchange_strong(exp, des, order);
        if (!ok) {
            expected.m_raw.store(exp, std::memory_order_relaxed);
        }
        return ok;
    }

    /**
     * @brief 原子加载操作
     *
     * @param order 内存顺序（默认 acquire）
     * @return RelativePointer 加载的相对指针副本
     *
     * 返回一个新的 RelativePointer 对象，避免直接暴露内部 m_raw
     */
    RelativePointer load(std::memory_order order = std::memory_order_acquire) const noexcept {
        RelativePointer out;
        out.m_raw.store(m_raw.load(order), std::memory_order_relaxed);
        return out;
    }

private:
    /**
     * @brief 打包三元组到 64 位整数
     *
     * @param seg 段 ID（16 位）
     * @param off 偏移量（32 位）
     * @param tag 标签（16 位）
     * @return uint64_t 打包后的 64 位值
     *
     * 位布局：
     * +--------------+--------------+-------------------------------+
     * | Tag (16位)   | SegID (16位) | Offset (32位)                |
     * | [63..48]     | [47..32]     | [31..0]                      |
     * +--------------+--------------+-------------------------------+
     */
    static constexpr uint64_t pack(SegmentId seg, Offset off, PointerTag tag) noexcept {
        return (static_cast<uint64_t>(tag) << 48) |
               (static_cast<uint64_t>(seg & 0xFFFF) << 32) |
               static_cast<uint64_t>(off);
    }

    /**
     * @brief 原子整数，存储打包后的指针值
     *
     * 原子操作确保线程安全，支持无锁数据结构。
     */
    std::atomic<uint64_t> m_raw{0};
};

} // namespace iox

#endif // LIGHT_ICEORYX_RELATIVE_POINTER_HPP
