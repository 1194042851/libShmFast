#ifndef LIGHT_ICEORYX_SHM_MANAGER_HPP
#define LIGHT_ICEORYX_SHM_MANAGER_HPP

#include "types.hpp"
#include "relative_pointer.hpp"
#include "chunk_header.hpp"
#include "condition_variable_data.hpp"
#include "spsc_fifo.hpp"
#include <array>
#include <string>
#include <sys/mman.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>

namespace iox {

// 编译期检查：确保默认 chunk 大小足够容纳 ChunkHeader
static_assert(DEFAULT_CHUNK_SIZE > sizeof(ChunkHeader),
              "DEFAULT_CHUNK_SIZE must be greater than sizeof(ChunkHeader)");

// 最小 chunkSize：必须能容纳 ChunkHeader + 至少 1 字节 payload
constexpr size_t MIN_CHUNK_SIZE = sizeof(ChunkHeader) + 1;

/**
 * @brief 订阅者端口信息（存储在共享内存）
 */
struct SubscriberPort {
    // 使用整数原子类型以满足共享内存兼容性（无锁要求）
    std::atomic<uint32_t> m_active{0};
    Index m_index{INVALID_INDEX};
    SpscFifo<RelativePointer, SUBSCRIBER_QUEUE_CAPACITY> m_queue; // 每个订阅者的 chunk 队列
    SubscriberPort() = default;
};

/**
 * @brief 共享内存管理区头部
 *
 * 存储元数据和全局状态：
 * - 订阅者端口池
 * - 条件变量（用于通知）
 * - Chunk 空闲链表头
 */
struct ShmManagerHeader {
    // 订阅者端口池
    std::array<SubscriberPort, MAX_SUBSCRIBER_COUNT> m_subscriberPorts;

    // 条件变量（用于通知订阅者）
    ConditionVariableData m_conditionVariable;

    // 管理区初始化标记与进程计数
    std::atomic<bool> m_initialized{false};
    std::atomic<uint32_t> m_processCount{0};

    // chunk 空闲链表头（存储 chunk 在数据区的相对指针）
    RelativePointer m_freeChunkHead;

    // chunk 总数
    std::atomic<uint32_t> m_totalChunkCount{0};

    // chunk 大小（包含头部），用于跨进程校验
    std::atomic<uint64_t> m_chunkSize{0};

    // 全局序列号（发布者递增）
    std::atomic<uint64_t> m_globalSequenceNumber{0};

    // 服务名称
    char m_serviceName[MAX_SERVICE_NAME_LENGTH];

    ShmManagerHeader() {
        std::strcpy(m_serviceName, "default");
    }
};

inline void pushFreeChunk(ShmManagerHeader* header, void* dataBase, ChunkHeader* chunk) noexcept {
    if (!header || !dataBase || !chunk) {
        return;
    }

    chunk->markFree();

    uint8_t* dataStart = reinterpret_cast<uint8_t*>(dataBase);
    Offset off = static_cast<Offset>(reinterpret_cast<uint8_t*>(chunk) - dataStart);
    RelativePointer* freeHead = &header->m_freeChunkHead;
    RelativePointer expected = freeHead->load(std::memory_order_acquire);
    do {
        chunk->m_nextChunk = expected;
    } while (!freeHead->compare_exchange_strong(expected,
               RelativePointer::withTag(SEGMENT_ID_DATA, off, expected.tag() + 1),
               std::memory_order_acq_rel));
}

/**
 * @brief 共享内存管理器
 *
 * 集成了 RouDi 的功能到发布者进程中。
 * 负责：
 * - 创建和管理共享内存
 * - Chunk 的分配和释放
 * - 订阅者管理
 */
class ShmManager {
public:
    /**
     * @brief 构造函数 - 创建共享内存
     * @param serviceName 服务名称（用于生成共享内存名称）
     * @param dataSize 数据区大小（字节）
     */
    // chunkSize: 单个 chunk 的大小（包含头部），若为 0 则使用默认值
    ShmManager(const std::string& serviceName, size_t dataSize, size_t chunkSize = 0) noexcept;

    /**
     * @brief 析构函数 - 清理共享内存
     */
    ~ShmManager() noexcept;

    /**
     * @brief 分配一个 chunk
     * @param size 用户数据大小
     * @return 返回 ChunkHeader 指针，失败返回 nullptr
     */
    ChunkHeader* allocateChunk(size_t size) noexcept;

    /**
     * @brief 释放一个 chunk
     * @param chunkHeader 要释放的 chunk
     */
    void freeChunk(ChunkHeader* chunkHeader) noexcept;

    /**
     * @brief 注册订阅者
     * @return 分配给订阅者的索引，失败返回 INVALID_INDEX
     */
    Index registerSubscriber() noexcept;

    /**
     * @brief 注销订阅者
     * @param index 订阅者索引
     */
    void unregisterSubscriber(Index index) noexcept;

    /**
     * @brief 通知特定订阅者
     * @param index 订阅者索引
     */
    void notifySubscriber(Index index) noexcept;

    /**
     * @brief 通知所有订阅者
     */
    void notifyAllSubscribers() noexcept;

    /**
     * @brief 等待通知（订阅者使用）
     * @param index 订阅者索引
     * @return 是否成功等待
     */
    bool waitForNotification(Index index) noexcept;

    /**
     * @brief 获取条件变量
     */
    ConditionVariableData* getConditionVariable() noexcept {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        return &header->m_conditionVariable;
    }

    ShmManagerHeader* getHeader() noexcept {
        return reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    }

    void* getDataBase() noexcept { return m_dataAddr; }

    /**
     * @brief 当前管理器是否成功初始化
     */
    bool isReady() const noexcept { return m_ready; }

    /**
     * @brief 将 chunk 分发到各订阅者队列，并负责通知和引用计数设置
     */
    bool dispatchChunk(ChunkHeader* chunk) noexcept;

    /**
     * @brief 获取服务名称
     */
    const char* getServiceName() const noexcept { return m_serviceName.c_str(); }

private:
    /**
     * @brief 初始化 chunk 池
     * @return 成功返回 true，失败返回 false
     */
    bool initChunkPool() noexcept;

    /**
     * @brief 将 chunk 添加到空闲链表
     */
    void addToFreeList(ChunkHeader* chunk) noexcept;

    /**
     * @brief 从空闲链表取出一个 chunk
     */
    ChunkHeader* popFromFreeList() noexcept;

    std::string m_serviceName;
    std::string m_managementShmName;
    std::string m_dataShmName;

    int m_managementFd{-1};
    int m_dataFd{-1};

    void* m_managementAddr{nullptr};
    void* m_dataAddr{nullptr};

    size_t m_managementSize{sizeof(ShmManagerHeader)};
    size_t m_dataSize{0};

    // 当前服务的 chunk 大小（包含头部）
    size_t m_chunkSize{DEFAULT_CHUNK_SIZE};

    // 初始化成功标记
    bool m_ready{false};
};

} // namespace iox

#endif // LIGHT_ICEORYX_SHM_MANAGER_HPP
