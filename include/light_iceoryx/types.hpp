/**
 * @file types.hpp
 * @brief Light Iceoryx 基础类型和常量定义
 *
 * 本文件定义了整个 Light Iceoryx 项目使用的基础类型、常量枚举值。
 * 这些定义贯穿整个项目，包括：
 * - 相对指针的类型定义（SegmentId, Offset, PointerTag）
 * - 共享内存相关常量
 * - Chunk 状态枚举
 * - 发布/订阅配置参数
 */

#ifndef LIGHT_ICEORYX_TYPES_HPP
#define LIGHT_ICEORYX_TYPES_HPP

#include <cstdint>
#include <cstddef>

namespace iox {

// ============================================================================
// 基础类型定义
// ============================================================================

/**
 * @brief 段标识符类型
 *
 * 用于相对指针中标识指向的共享内存段：
 * - 0: 管理段（存储元数据和订阅者端口）
 * - 1: 数据段（存储 chunk 池和实际数据）
 */
using SegmentId = uint32_t;

/**
 * @brief 偏移量类型
 *
 * 表示在共享内存段内的字节偏移量（0 ~ 2^32-1）
 */
using Offset = uint32_t;

/**
 * @brief 指针标签类型
 *
 * 用于相对指针的 ABA 问题预防。
 * 每次指针更新时 tag 会递增，即使 offset 相同，tag 不同则视为不同指针。
 */
using PointerTag = uint32_t;

/**
 * @brief 索引类型
 *
 * 用于订阅者端口号索引（0 ~ MAX_SUBSCRIBER_COUNT-1）
 */
using Index = uint32_t;

// ============================================================================
// 无效值常量定义
// ============================================================================

/**
 * @brief 无效的段 ID
 *
 * 表示相对指针指向的段无效或未初始化
 */
constexpr SegmentId INVALID_SEGMENT_ID = 0xFFFFFFFF;

/**
 * @brief 无效的偏移量
 *
 * 表示相对指针的偏移量无效或未初始化
 */
constexpr Offset INVALID_OFFSET = 0xFFFFFFFF;

/**
 * @brief 无效的索引
 *
 * 表示订阅者端口号无效或未分配
 */
constexpr Index INVALID_INDEX = 0xFFFFFFFF;

// ============================================================================
// 引用计数相关常量
// ============================================================================

/**
 * @brief 引用计数已为 0 的哨兵值
 *
 * releaseRef() 返回该值表示 ref_count 在调用前已经是 0，未发生递减。
 *
 * 用途：
 * - 区分"递减到 0"和"已经是 0"两种情况
 * - 防止双重回收导致的内存损坏
 * - 调用方通过检查返回值是否为该值来判断是否需要回收 chunk
 *
 * 示例：
 * @code
 * uint32_t newCount = chunk->releaseRef();
 * if (newCount == 0) {
 *     // 正常递减到 0，可以回收 chunk
 *     addToFreeList(chunk);
 * } else if (newCount == RELEASE_REF_ALREADY_ZERO) {
 *     // 已经是 0，不做任何操作，防止双重回收
 * }
 * @endcode
 */
constexpr uint32_t RELEASE_REF_ALREADY_ZERO = 0xFFFFFFFEu;

// ============================================================================
// 共享内存配置常量
// ============================================================================

/**
 * @brief 共享内存名称最大长度
 *
 * 限制 POSIX 共享内存名称的长度（包括 null 终止符）
 */
constexpr size_t MAX_SHM_NAME_LENGTH = 64;

/**
 * @brief 服务名称最大长度
 *
 * 限制发布/订阅服务名称的长度，用于生成共享内存名称前缀
 * 例如：服务名 "demo_service" → 共享内存名 "iox_m_demo_service"
 */
constexpr size_t MAX_SERVICE_NAME_LENGTH = 64;

// ============================================================================
// Chunk 池配置常量
// ============================================================================

/**
 * @brief 最大 chunk 数量
 *
 * 限制数据区可以创建的 chunk 数量上限
 * 实际数量由 dataSize / chunkSize 决定，不应超过此值
 */
constexpr size_t MAX_CHUNK_COUNT = 1024;

/**
 * @brief 最小 chunk 大小
 *
 * 限制单个 chunk 的最小大小，确保至少能容纳 ChunkHeader
 * 实际定义为 sizeof(ChunkHeader) + 最小 payload
 */
constexpr size_t MIN_CHUNK_SIZE = 128;

/**
 * @brief 默认 chunk 大小
 *
 * 当 ShmManager 构造函数未指定 chunkSize 时使用的默认值
 * 4KB 是常见页大小，适合大多数场景
 */
constexpr size_t DEFAULT_CHUNK_SIZE = 4096; // 4KB

// ============================================================================
// 订阅者配置常量
// ============================================================================

/**
 * @brief 最大订阅者数量
 *
 * 限制同时连接到同一服务的订阅者数量
 * 订阅者通过共享内存中的端口数组注册，最多支持 16 个
 *
 * 设计考虑：
 * - 16 个足以覆盖大多数场景（自动驾驶、机器人等）
 * - 限制数量避免共享内存管理结构过大
 * - 订阅者端口占用固定空间：16 × (队列 + 元数据)
 */
constexpr size_t MAX_SUBSCRIBER_COUNT = 16;

/**
 * @brief 每个订阅者队列容量
 *
 * 订阅者队列的深度，存储 RelativePointer 指针。
 *
 * 作用：
 * - 缓冲发布速度和消费速度之间的差异
 * - 队列满时采用"丢旧推新"策略
 *
 * 容量选择考虑：
 * - 太小：容易丢包，实时性差
 * - 太大：占用共享内存过多，延迟增加
 * - 10 是平衡点，适合大多数实时系统
 */
constexpr size_t SUBSCRIBER_QUEUE_CAPACITY = 10;

// ============================================================================
// 段 ID 定义
// ============================================================================

/**
 * @brief 管理段 ID
 *
 * 共享内存的第一段，存储元数据和控制结构：
 * - ShmManagerHeader（订阅者端口数组、空闲链表头等）
 * - ConditionVariableData（跨进程通知）
 * - 配置信息（chunkSize、进程计数等）
 *
 * 大小：固定为 sizeof(ShmManagerHeader)，通常约 1KB
 */
constexpr SegmentId SEGMENT_ID_MANAGEMENT = 0;

/**
 * @brief 数据段 ID
 *
 * 共享内存的第二段，存储 chunk 池和实际数据：
 * - 固定大小 chunk 池
 * - ChunkHeader + User Payload
 *
 * 大小：可配置，默认 64MB，根据应用需求调整
 */
constexpr SegmentId SEGMENT_ID_DATA = 1;

// ============================================================================
// Chunk 状态枚举
// ============================================================================

/**
 * @brief Chunk 状态枚举
 *
 * 标识 chunk 的当前使用状态，用于 chunk 池管理
 */
enum class ChunkState : uint32_t {
    /**
     * @brief 空闲状态
     *
     * chunk 当前未被任何进程使用，可以被分配
     * 空闲 chunk 会链接在空闲链表中
     */
    FREE = 0,

    /**
     * @brief 使用中状态
     *
     * chunk 当前已被分配给发布者或订阅者
     * 使用中的 chunk 链接在订阅者队列中或被引用
     */
    IN_USE = 1
};

} // namespace iox

#endif // LIGHT_ICEORYX_TYPES_HPP
