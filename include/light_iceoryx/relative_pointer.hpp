#ifndef LIGHT_ICEORYX_RELATIVE_POINTER_HPP
#define LIGHT_ICEORYX_RELATIVE_POINTER_HPP

#include "types.hpp"
#include <cstdint>
#include <atomic>

namespace iox {

/**
 * @brief 相对指针 - Iceoryx 核心机制
 *
 * 解决不同进程之间共享内存地址不一致的问题。
 * 通过 segment_id + offset 定位共享内存中的数据。
 */
class RelativePointer {
public:
    static_assert(std::atomic<uint64_t>::is_always_lock_free,
                  "RelativePointer requires lock-free 64-bit atomics");
    RelativePointer() noexcept {
        reset();
    }

    RelativePointer(SegmentId segmentId, Offset offset) noexcept {
        m_raw.store(pack(segmentId, offset, 0), std::memory_order_relaxed);
    }

    RelativePointer(const RelativePointer& other) noexcept {
        m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_relaxed);
    }

    RelativePointer& operator=(const RelativePointer& other) noexcept {
        if (this != &other) {
            m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_release);
        }
        return *this;
    }

    RelativePointer(RelativePointer&& other) noexcept {
        m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_relaxed);
    }

    RelativePointer& operator=(RelativePointer&& other) noexcept {
        if (this != &other) {
            m_raw.store(other.m_raw.load(std::memory_order_acquire), std::memory_order_release);
        }
        return *this;
    }

    // 获取 segment_id
    SegmentId getSegmentId() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<SegmentId>((raw >> 32) & 0xFFFF);
    }

    // 获取 offset
    Offset getOffset() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<Offset>(raw & 0xFFFFFFFFULL);
    }

    PointerTag tag() const noexcept {
        const uint64_t raw = m_raw.load(std::memory_order_acquire);
        return static_cast<PointerTag>((raw >> 48) & 0xFFFF);
    }

    // 检查是否有效
    bool isValid() const noexcept {
        const SegmentId seg = getSegmentId();
        return (seg != INVALID_SEGMENT_ID) && (seg < 2) && (getOffset() != INVALID_OFFSET);
    }

    // 设置指针值（重置 tag 为 0）
    void set(SegmentId segmentId, Offset offset) noexcept {
        m_raw.store(pack(segmentId, offset, 0), std::memory_order_release);
    }

    // 重置为无效
    void reset() noexcept {
        m_raw.store(pack(0, INVALID_OFFSET, 0), std::memory_order_release);
    }

    // 构造带标签的新指针
    static RelativePointer withTag(SegmentId segmentId, Offset offset, PointerTag tag) noexcept {
        RelativePointer p;
        p.m_raw.store(pack(segmentId, offset, tag), std::memory_order_relaxed);
        return p;
    }

    RelativePointer bumped() const noexcept {
        return withTag(getSegmentId(), getOffset(), static_cast<PointerTag>(tag() + 1));
    }

    // 基于基址解析成绝对地址
    template <typename U>
    U* toAbsolute(void* const* segmentBases) const noexcept {
        if (!isValid()) {
            return nullptr;
        }
        void* base = segmentBases[getSegmentId()];
        return reinterpret_cast<U*>(reinterpret_cast<uint8_t*>(base) + getOffset());
    }

    template <typename U>
    const U* toAbsolute(const void* const* segmentBases) const noexcept {
        if (!isValid()) {
            return nullptr;
        }
        const void* base = segmentBases[getSegmentId()];
        return reinterpret_cast<const U*>(reinterpret_cast<const uint8_t*>(base) + getOffset());
    }

    // 原子 CAS 支持（用于无锁栈）
    bool compare_exchange_strong(RelativePointer& expected, const RelativePointer& desired, std::memory_order order = std::memory_order_acq_rel) noexcept {
        uint64_t exp = expected.m_raw.load(std::memory_order_acquire);
        const uint64_t des = desired.m_raw.load(std::memory_order_relaxed);
        bool ok = m_raw.compare_exchange_strong(exp, des, order);
        if (!ok) {
            expected.m_raw.store(exp, std::memory_order_relaxed);
        }
        return ok;
    }

    RelativePointer load(std::memory_order order = std::memory_order_acquire) const noexcept {
        RelativePointer out;
        out.m_raw.store(m_raw.load(order), std::memory_order_relaxed);
        return out;
    }

private:
    static constexpr uint64_t pack(SegmentId seg, Offset off, PointerTag tag) noexcept {
        return (static_cast<uint64_t>(tag) << 48) | (static_cast<uint64_t>(seg & 0xFFFF) << 32) | static_cast<uint64_t>(off);
    }

    std::atomic<uint64_t> m_raw{0};
};

} // namespace iox

#endif // LIGHT_ICEORYX_RELATIVE_POINTER_HPP
