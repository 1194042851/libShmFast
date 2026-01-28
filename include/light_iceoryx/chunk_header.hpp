#ifndef LIGHT_ICEORYX_CHUNK_HEADER_HPP
#define LIGHT_ICEORYX_CHUNK_HEADER_HPP

#include "types.hpp"
#include "relative_pointer.hpp"
#include <atomic>

namespace iox {

/**
 * @brief ChunkHeader - Chunk 的元数据头部
 *
 * 内存布局：
 * [ChunkHeader | User-Header | User-Payload | Back-Offset]
 *
 * 每个 chunk 以 ChunkHeader 开头，包含：
 * - chunk 大小
 * - 序列号
 * - 引用计数（用于 SharedChunk）
 * - chunk 状态
 */
struct ChunkHeader {
    // chunk 总大小（包括头部 + 用户负载）
    uint64_t m_chunkSize;

    // 用户数据大小
    uint64_t m_userPayloadSize;

    std::atomic<uint64_t> sequence_number{0};      // 单调递增序号，发布者写入
    std::atomic<uint64_t> ref_count{0};            // 活跃引用计数，发布者初始化=订阅者数

    // chunk 状态（FREE / IN_USE）
    std::atomic<ChunkState> m_state;

    // 相对指针，指向下一个 chunk（用于链表管理）
    RelativePointer m_nextChunk;

    // 相对指针，指向上一个 chunk
    RelativePointer m_prevChunk;

    ChunkHeader() noexcept
        : m_chunkSize(0)
        , m_userPayloadSize(0)
        , m_state(ChunkState::FREE) {}

    // 初始化 chunk
    void init(uint64_t chunkSize, uint64_t userPayloadSize) noexcept {
        m_chunkSize = chunkSize;
        m_userPayloadSize = userPayloadSize;
        m_state = ChunkState::FREE;
    }

    // 获取用户 payload 的指针
    void* getUserPayload() noexcept {
        return reinterpret_cast<void*>(this + 1);
    }

    uint32_t addRef() noexcept {
        return static_cast<uint32_t>(ref_count.fetch_add(1, std::memory_order_acq_rel) + 1);
    }

    uint32_t releaseRef() noexcept {
        uint64_t current = ref_count.load(std::memory_order_acquire);
        while (true) {
            if (current == 0) {
                // ref_count 已经是 0，返回哨兵值表示未发生递减
                return RELEASE_REF_ALREADY_ZERO;
            }
            if (ref_count.compare_exchange_weak(current, current - 1,
                                                std::memory_order_acq_rel,
                                                std::memory_order_acquire)) {
                return static_cast<uint32_t>(current - 1);
            }
            // CAS 失败，current 已被更新为最新值，继续循环
        }
    }

    uint32_t getRefCount() const noexcept {
        return static_cast<uint32_t>(ref_count.load(std::memory_order_acquire));
    }

    // 检查是否空闲
    bool isFree() const noexcept {
        return m_state.load(std::memory_order_acquire) == ChunkState::FREE;
    }

    // 标记为使用中
    void markInUse() noexcept {
        m_state.store(ChunkState::IN_USE, std::memory_order_release);
    }

    // 标记为空闲
    void markFree() noexcept {
        m_state.store(ChunkState::FREE, std::memory_order_release);
    }
    
    // 将数据区解释为相对指针时的便捷函数
    void* payload() {
        return reinterpret_cast<uint8_t*>(this) + sizeof(ChunkHeader);
    }

    const void* payload() const {
        return reinterpret_cast<const uint8_t*>(this) + sizeof(ChunkHeader);
    }
};

} // namespace iox

#endif // LIGHT_ICEORYX_CHUNK_HEADER_HPP
