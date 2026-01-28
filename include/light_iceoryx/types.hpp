#ifndef LIGHT_ICEORYX_TYPES_HPP
#define LIGHT_ICEORYX_TYPES_HPP

#include <cstdint>
#include <cstddef>

namespace iox {

// 类型定义
using SegmentId = uint32_t;
using Offset = uint32_t;
using PointerTag = uint32_t;
using Index = uint32_t;

// 常量
constexpr SegmentId INVALID_SEGMENT_ID = 0xFFFFFFFF;
constexpr Offset INVALID_OFFSET = 0xFFFFFFFF;
constexpr Index INVALID_INDEX = 0xFFFFFFFF;

// releaseRef() 返回该值表示 ref_count 已为 0，未发生递减
// 用于区分"递减到0"和"已经是0"两种情况，防止双重回收
constexpr uint32_t RELEASE_REF_ALREADY_ZERO = 0xFFFFFFFEu;

// 共享内存名称长度
constexpr size_t MAX_SHM_NAME_LENGTH = 64;

// 服务名称长度
constexpr size_t MAX_SERVICE_NAME_LENGTH = 64;

// 最大 chunk 数量
constexpr size_t MAX_CHUNK_COUNT = 1024;

// 最大订阅者数量
constexpr size_t MAX_SUBSCRIBER_COUNT = 16;

// 默认 chunk 大小（可由 ShmManager 构造参数覆盖）
constexpr size_t DEFAULT_CHUNK_SIZE = 4096; // 4KB

// 每个订阅者队列的容量（存放 RelativePointer）
constexpr size_t SUBSCRIBER_QUEUE_CAPACITY = 10;

// 段 ID 定义
constexpr SegmentId SEGMENT_ID_MANAGEMENT = 0;
constexpr SegmentId SEGMENT_ID_DATA = 1;

// Chunk 状态
enum class ChunkState : uint32_t {
    FREE = 0,
    IN_USE = 1
};

} // namespace iox

#endif // LIGHT_ICEORYX_TYPES_HPP
