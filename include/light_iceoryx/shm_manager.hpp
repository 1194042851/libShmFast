/**
 * @file shm_manager.hpp
 * @brief 共享内存管理器声明
 *
 * 本文件声明了 ShmManager 类和相关结构体，负责共享内存的创建、管理和生命周期控制。
 *
 * 架构设计：
 * - 双层共享内存：管理区（metadata）+ 数据区（payload）
 * - 管理区：存储订阅者端口、条件变量、空闲链表等元数据
 * - 数据区：存储实际的数据 chunk
 * - RouDi 集成：将 Iceoryx 的 RouDi（Runtime Daemon）功能集成到发布者进程中
 *
 * 核心功能：
 * - 共享内存创建/打开和映射
 * - Chunk 分配和释放（空闲链表管理）
 * - 订阅者注册/注销管理
 * - 数据分发到订阅者队列
 * - 进程间通知机制
 *
 * 内存布局：
 * 管理区共享内存（/iox_m_serviceName）：
 * ┌──────────────────────────────────────────────┐
 * │ ShmManagerHeader                             │
 * │  - m_subscriberPorts[16] (16 × ~4KB)         │
 * │  - m_conditionVariable (~1KB)               │
 * │  - m_initialized, m_processCount             │
 * │  - m_freeChunkHead (RelativePointer)       │
 * │  - m_totalChunkCount, m_chunkSize           │
 * │  - m_globalSequenceNumber                  │
 * │  - m_serviceName[64]                       │
 * └──────────────────────────────────────────────┘
 *
 * 数据区共享内存（/iox_d_serviceName）：
 * ┌──────────────────────────────────────────────┐
 * │ Chunk 0 (chunkSize)                          │
 * │  - ChunkHeader                               │
 * │  - Payload Data                              │
 * ├──────────────────────────────────────────────┤
 * │ Chunk 1 (chunkSize)                          │
 * ├──────────────────────────────────────────────┤
 * │ ...                                          │
 * ├──────────────────────────────────────────────┤
 * │ Chunk N-1 (chunkSize)                        │
 * └──────────────────────────────────────────────┘
 *
 * 空闲链表（单链表，头在管理区）：
 * m_freeChunkHead → Chunk1 → Chunk5 → Chunk2 → ...
 *     (相对指针)    (相对指针)  (相对指针)
 *
 * 进程模型：
 * - 发布者进程：创建 ShmManager（首次创建或 attach）
 * - 订阅者进程：只 attach（打开共享内存），不创建
 * - 多个发布者进程：第一个创建，其他 attach
 * - 进程计数管理：m_processCount 跟踪附着进程数
 *
 * 线程安全性：
 * - 所有公共方法都是线程安全的（使用原子操作）
 * - 空闲链表使用 CAS 无锁栈
 * - 支持多发布者同时分配/释放
 *
 * 使用示例：
 * @code
 * // 发布者进程
 * ShmManager shm("my_service", 1024 * 1024); // 1MB 数据区
 * ChunkHeader* chunk = shm.allocateChunk(sizeof(MyData));
 * MyData* data = reinterpret_cast<MyData*>(chunk->payload());
 * data->value = 42;
 * shm.dispatchChunk(chunk);
 *
 * // 订阅者进程
 * Subscriber<MyData> sub("my_service");
 * sub.wait(100);
 * ChunkHeader* chunk;
 * if (sub.receive(chunk)) {
 *     MyData* data = reinterpret_cast<MyData*>(chunk->payload());
 *     std::cout << data->value << std::endl;
 *     sub.release(chunk);
 * }
 * @endcode
 */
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
 * @brief 订阅者端口信息（存储在管理区共享内存）
 *
 * SubscriberPort 是共享内存中每个订阅者的数据结构，用于维护订阅者的状态和队列。
 *
 * 数据成员：
 * - m_active: 订阅者是否活跃（原子标志）
 * - m_index: 订阅者索引（0 ~ 15）
 * - m_queue: 发布者发送给此订阅者的 chunk 队列
 *
 * 生命周期：
 * - 注册时：发布者/订阅者 CAS 设置 m_active=1
 * - 注销时：设置 m_active=0，其他发布者不再推送数据
 * - 析构时：必须清空队列并释放所有 chunk
 *
 * 线程安全性：
 * - m_active: 原子标志，使用 CAS 操作
 * - m_queue: SPSC 队列，发布者写入，订阅者读取
 *
 * 内存占用：
 * - m_active: 4 字节
 * - m_index: 4 字节
 * - m_queue: SUBSCRIBER_QUEUE_CAPACITY 个 RelativePointer (8 × 64 = 512 字节)
 * - 总计：约 520 字节/端口
 * - 16 个端口总计：约 8KB
 *
 * 使用场景：
 * - 发布者遍历 m_subscriberPorts[]，对每个活跃端口 dispatchChunk()
 * - 订阅者从自己的 port.m_queue 中 receive()
 */
struct SubscriberPort {
    // 使用整数原子类型以满足共享内存兼容性（无锁要求）
    std::atomic<uint32_t> m_active{0};
    Index m_index{INVALID_INDEX};
    SpscFifo<RelativePointer, SUBSCRIBER_QUEUE_CAPACITY> m_queue; // 每个订阅者的 chunk 队列
    SubscriberPort() = default;
};

/**
 * @brief 共享内存管理区头部（存储在管理区共享内存）
 *
 * ShmManagerHeader 是管理区共享内存的根结构体，存储所有元数据和全局状态。
 *
 * 数据成员说明：
 *
 * 1. m_subscriberPorts[16]:
 *    - 订阅者端口池
 *    - 每个端口包含状态、索引、队列
 *    - 总计约 8KB
 *
 * 2. m_conditionVariable:
 *    - 跨进程条件变量
 *    - 包含 16 个信号量和通知计数器
 *    - 用于发布者通知订阅者
 *
 * 3. m_initialized:
 *    - 初始化标志
 *    - 首次创建共享内存的进程设置为 true
 *    - 后续 attach 的进程等待此标志
 *
 * 4. m_processCount:
 *    - 附着进程计数
 *    - 每个进程 attach 时 +1，detach 时 -1
 *    - 最后一个进程负责销毁共享内存
 *
 * 5. m_freeChunkHead:
 *    - 空闲 chunk 链表头（RelativePointer）
 *    - 指向数据区中空闲 chunk 的单链表
 *    - 使用 CAS 无锁栈操作
 *
 * 6. m_totalChunkCount:
 *    - chunk 总数（初始化时计算）
 *    - 用于调试和统计
 *
 * 7. m_chunkSize:
 *    - 单个 chunk 的大小（包含 ChunkHeader）
 *    - 用于跨进程一致性校验
 *    - 所有进程必须使用相同的 chunkSize
 *
 * 8. m_globalSequenceNumber:
 *    - 全局序列号（发布者递增）
 *    - 用于标识发布顺序
 *
 * 9. m_serviceName[64]:
 *    - 服务名称字符串
 *    - 用于日志和调试
 *
 * 内存布局（总计约 12KB）：
 * ┌───────────────────────────────────┐
 * │ m_subscriberPorts[16]   ~8KB      │
 * ├───────────────────────────────────┤
 * │ m_conditionVariable       ~1KB     │
 * ├───────────────────────────────────┤
 * │ m_initialized, m_processCount  8B │
 * ├───────────────────────────────────┤
 * │ m_freeChunkHead           8B      │
 * ├───────────────────────────────────┤
 * │ m_totalChunkCount        4B       │
 * ├───────────────────────────────────┤
 * │ m_chunkSize              8B       │
 * ├───────────────────────────────────┤
 * │ m_globalSequenceNumber  8B       │
 * ├───────────────────────────────────┤
 * │ m_serviceName[64]      64B       │
 * └───────────────────────────────────┘
 *
 * 初始化顺序（首次创建）：
 * 1. 设置 m_serviceName
 * 2. 初始化 m_conditionVariable
 * 3. 初始化空闲链表（m_freeChunkHead, m_totalChunkCount）
 * 4. 设置 m_chunkSize
 * 5. 设置 m_initialized = true
 * 6. 设置 m_processCount = 1
 *
 * Attach 顺序（后续进程）：
 * 1. 等待 m_initialized == true
 * 2. 验证 m_chunkSize 匹配
 * 3. m_processCount.fetch_add(1)
 *
 * 销毁顺序（最后一个进程）：
 * 1. m_processCount.fetch_sub(1) == 1（最后一个）
 * 2. m_conditionVariable.destroy()
 * 3. munmap 管理区和数据区
 * 4. shm_unlink 共享内存
 *
 * 线程/进程安全性：
 * - 所有字段都是线程安全的（原子操作）
 * - m_freeChunkHead 使用 CAS 无锁栈
 * - 支持多进程同时访问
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

/**
 * @brief 将 chunk 回收到空闲链表（无锁 CAS 操作）
 *
 * 使用 CAS 原子操作将 chunk 推回空闲链表，实现无锁栈的 push 操作。
 *
 * @param header 管理区头部指针（必须非空）
 * @param dataBase 数据区基地址（必须非空）
 * @param chunk 要回收的 chunk 指针（必须非空）
 *
 * 实现原理（无锁 CAS 循环）：
 * 1. 参数校验：确保所有指针非空
 * 2. 标记 chunk 为空闲：chunk->markFree()
 * 3. 计算 chunk 相对数据区的偏移量
 * 4. CAS 循环：
 *    - 读取当前链表头 head = m_freeChunkHead.load()
 *    - 设置 chunk->m_nextChunk = head
 *    - 尝试 CAS: head → newHead (chunk 的相对指针)
 *    - 失败则重试（其他线程/进程修改了 head）
 *
 * ABA 问题预防：
 * - 使用 RelativePointer 的 tag 字段
 * - 每次 CAS 都增加 tag（expected.tag() + 1）
 * - 即使 chunk 被回收后又重新分配，tag 不同，CAS 会失败
 *
 * 内存顺序：
 * - load(acquire): 获取最新 head
 * - compare_exchange_strong(acq_rel): 确保修改可见
 *
 * 竞态示例：
 * - 线程A: pushFreeChunk(chunkX)
 *   - load(head = chunkY)
 *   - chunkX->m_nextChunk = chunkY
 * - 线程B: pushFreeChunk(chunkZ)
 *   - load(head = chunkY)
 *   - chunkZ->m_nextChunk = chunkY
 *   - CAS 成功: head → chunkZ
 * - 线程A: CAS 失败（head 已经是 chunkZ）
 *   - 重新 load(head = chunkZ)
 *   - chunkX->m_nextChunk = chunkZ
 *   - CAS 成功: head → chunkX
 * - 最终链表: head → chunkX → chunkZ → chunkY → ...
 *
 * 调用时机：
 * - 订阅者 release() 时，ref_count 降为 0
 * - 发布者分配失败，需要回滚
 * - 析构时清理队列
 *
 * 注意事项：
 * - chunk 必须是已分配的状态（markInUse）
 * - 回收后 chunk 内容被释放，不应再访问
 * - 多个进程可以同时调用此函数
 */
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
 * ShmManager 集成了 Iceoryx 的 RouDi（Runtime Daemon）功能到发布者进程中，
 * 负责共享内存的创建、映射、chunk 分配/释放、订阅者管理等核心功能。
 *
 * 职责：
 * 1. 共享内存管理：
 *    - 创建管理区和数据区共享内存（/iox_m_*, /iox_d_*）
 *    - 使用 mmap 映射到进程地址空间
 *    - 进程计数和生命周期管理
 *
 * 2. Chunk 池管理：
 *    - 初始化 chunk 池（构建空闲链表）
 *    - allocateChunk(): 从空闲链表分配 chunk
 *    - freeChunk(): 回收 chunk 到空闲链表
 *
 * 3. 订阅者管理：
 *    - registerSubscriber(): 注册新订阅者（CAS 分配索引）
 *    - unregisterSubscriber(): 注销订阅者
 *
 * 4. 数据分发：
 *    - dispatchChunk(): 将数据分发给所有活跃订阅者
 *    - 增加引用计数
 *    - 推入订阅者队列
 *    - 通知订阅者
 *
 * 5. 通知机制：
 *    - notifySubscriber(): 通知单个订阅者
 *    - waitForNotification(): 等待通知（订阅者使用）
 *
 * 架构设计（RouDi 集成）：
 * - 标准 Iceoryx: RouDi 独立进程，管理共享内存
 * - Light Iceoryx: 发布者进程自带 RouDi 功能（简化部署）
 * - 订阅者: 只 attach 共享内存，不创建
 *
 * 创建 vs Attach：
 * - 首次创建（第一个 ShmManager）：
 *   - shm_open(O_CREAT | O_EXCL)
 *   - ftruncate 设置大小
 *   - 初始化 ShmManagerHeader
 *   - 初始化 chunk 池
 *
 * - 后续 Attach（其他 ShmManager 或 Subscriber）：
 *   - shm_open(无 O_CREAT)
 *   - mmap 映射
 *   - 等待 m_initialized
 *   - 验证 m_chunkSize
 *   - 增加进程计数
 *
 * 线程安全性：
 * - 所有公共方法都是线程安全的
 * - 使用原子操作和 CAS 无锁算法
 * - 支持多发布者、多订阅者
 *
 * 资源管理：
 * - RAII 设计：构造函数创建，析构函数清理
 * - 进程计数确保最后一个进程销毁资源
 * - 共享内存自动 unlink
 *
 * 使用示例（发布者）：
 * @code
 * // 创建 ShmManager（首次创建或 attach）
 * ShmManager shm("radar", 1024 * 1024); // 1MB 数据区
 *
 * // 分配 chunk
 * ChunkHeader* chunk = shm.allocateChunk(sizeof(PointCloud));
 * if (chunk) {
 *     PointCloud* data = reinterpret_cast<PointCloud*>(chunk->payload());
 *     data->points = {...};
 *
 *     // 分发到所有订阅者
 *     shm.dispatchChunk(chunk);
 * }
 * // chunk 在所有订阅者释放后自动回收
 * @endcode
 *
 * 使用示例（订阅者 - 通过 Subscriber 类）：
 * @code
 * Subscriber<PointCloud> sub("radar"); // 自动 attach
 *
 * while (running) {
 *     if (sub.waitForNotification(100)) {  // 等待 100ms
 *         ChunkHeader* chunk;
 *         if (sub.receive(chunk)) {
 *             PointCloud* data = reinterpret_cast<PointCloud*>(chunk->payload());
 *             process(data);
 *             sub.release(chunk);  // 可选，析构自动释放
 *         }
 *     }
 * }
 * @endcode
 *
 * 错误处理：
 * - 共享内存创建失败：设置 m_ready=false，后续操作静默返回
 * - chunk 池耗尽：allocateChunk() 返回 nullptr
 * - chunkSize 不匹配：拒绝 attach，设置 m_ready=false
 * - 订阅者槽位满：registerSubscriber() 返回 INVALID_INDEX
 */
class ShmManager {
public:
    /**
     * @brief 构造函数 - 创建或 attach 共享内存
     *
     * 创建管理区和数据区共享内存，或 attach 到已存在的共享内存。
     *
     * @param serviceName 服务名称（用于生成共享内存名称 /iox_m_*, /iox_d_*）
     * @param dataSize 数据区大小（字节），必须 >= chunkSize
     * @param chunkSize 单个 chunk 大小（包含头部），0 表示使用 DEFAULT_CHUNK_SIZE
     *
     * 实现流程：
     * 1. 生成共享内存名称：
     *    - 管理区：/iox_m_serviceName
     *    - 数据区：/iox_d_serviceName
     *
     * 2. 创建/打开管理区共享内存：
     *    - 尝试 O_CREAT | O_EXCL（首次创建）
     *    - 如果 EEXIST，重新打开（attach 场景）
     *    - ftruncate() 设置大小为 sizeof(ShmManagerHeader)
     *
     * 3. 映射管理区：
     *    - mmap(MAP_SHARED) 映射到进程地址空间
     *    - 记录 m_managementAddr 和 m_managementFd
     *
     * 4. 初始化管理区（首次创建）：
     *    - 使用 CAS 设置 m_initialized = true
     *    - 初始化 m_conditionVariable
     *    - 设置 m_serviceName
     *    - 设置 m_chunkSize
     *
     * 5. Attach 场景（后续进程）：
     *    - 等待 m_initialized == true（最多 5s）
     *    - 验证 m_chunkSize 匹配
     *    - 增加 m_processCount
     *
     * 6. 创建/打开数据区共享内存：
     *    - 首次创建：O_CREAT | O_EXCL，ftruncate(dataSize)
     *    - Attach：直接打开
     *    - mmap 映射数据区
     *
     * 7. 初始化 chunk 池（首次创建）：
     *    - 构建 chunk 空闲链表
     *    - 设置 m_totalChunkCount
     *
     * 8. 设置 m_ready = true（成功）
     *
     * 首次创建 vs Attach：
     * - 首次创建：O_CREAT | O_EXCL 成功，执行初始化
     * - Attach：O_CREAT | O_EXCL 失败（EEXIST），重新打开，不初始化
     *
     * 错误处理：
     * - 共享内存创建失败：打印错误，设置 m_ready=false
     * - mmap 失败：清理已分配资源，m_ready=false
     * - chunkSize 不匹配：拒绝 attach，清理资源，m_ready=false
     * - 数据区太小：设置 m_ready=false
     *
     * 线程安全性：
     * - 多个进程同时构造：只有一个会执行初始化（CAS）
     * - 其他进程会等待初始化完成
     *
     * 资源管理：
     * - 成功时：m_managementFd, m_dataFd, m_managementAddr, m_dataAddr 有效
     * - 失败时：所有资源已清理，析构时无需额外操作
     *
     * 注意事项：
     * - dataSize 必须是 chunkSize 的整数倍（未严格检查）
     * - chunkSize 一旦设置，所有后续进程必须匹配
     * - serviceName 必须与订阅者使用的一致
     */
    ShmManager(const std::string& serviceName, size_t dataSize, size_t chunkSize = 0) noexcept;

    /**
     * @brief 析构函数 - 清理共享内存资源
     *
     * 销毁 ShmManager，释放资源。如果是最后一个进程，则销毁共享内存。
     *
     * 实现流程：
     * 1. 递减进程计数：
     *    - m_processCount.fetch_sub(1)
     *    - 如果原值为 1（最后一个进程），销毁资源
     *
     * 2. 最后一个进程操作：
     *    - m_conditionVariable.destroy()
     *    - shm_unlink() 管理区和数据区
     *
     * 3. 清理映射：
     *    - munmap(m_managementAddr)
     *    - munmap(m_dataAddr)
     *
     * 4. 关闭文件描述符：
     *    - close(m_managementFd)
     *    - close(m_dataFd)
     *
     * 销毁时机：
     * - m_processCount == 1 → 递减后为 0，执行销毁
     * - m_processCount > 1 → 递减但不销毁
     *
     * 线程安全性：
     * - 多个进程同时析构是安全的
     * - 只有一个进程会真正执行销毁（CAS）
     *
     * 错误处理：
     * - 如果未初始化（m_ready=false），静默返回
     * - munmap/shm_unlink 失败不影响其他进程
     *
     * 注意事项：
     * - 析构前应确保所有已分配 chunk 已释放
     * - 订阅者应在析构前清空队列
     */
    ~ShmManager() noexcept;

    /**
     * @brief 分配一个 chunk
     *
     * 从空闲链表中分配一个 chunk，用于存储发布者数据。
     *
     * @param size 用户数据大小（不包括 ChunkHeader）
     * @return ChunkHeader 指针（成功），nullptr（失败）
     *
     * 实现步骤：
     * 1. 检查是否就绪（m_ready）
     * 2. 从空闲链表弹出 chunk（popFromFreeList）
     * 3. 如果失败（链表空），返回 nullptr
     * 4. 验证 payload 大小是否足够
     * 5. 标记 chunk 为使用中（markInUse）
     * 6. 设置引用计数为 1（发布者占用）
     * 7. 分配序列号（m_globalSequenceNumber.fetch_add(1)）
     * 8. 返回 chunk 指针
     *
     * payload 大小计算：
     * @code
     * payloadSize = m_chunkSize - sizeof(ChunkHeader)
     * if (size > payloadSize) 返回 nullptr
     * @endcode
     *
     * 失败条件：
     * - 未就绪（m_ready=false）
     * - 空闲链表空（池耗尽）
     * - 请求大小超过 chunk 容量
     *
     * 线程安全性：
     * - 多个发布者可以同时调用
     * - popFromFreeList 使用 CAS 无锁栈
     *
     * 内存所有权：
     * - 返回的 chunk 引用计数为 1（发布者）
     * - 必须调用 dispatchChunk() 或 freeChunk() 释放引用
     * - dispatchChunk() 后引用计数转移给订阅者
     *
     * 使用示例：
     * @code
     * ChunkHeader* chunk = shm.allocateChunk(sizeof(MyData));
     * if (chunk) {
     *     MyData* data = reinterpret_cast<MyData*>(chunk->payload());
     *     data->value = 42;
     *     shm.dispatchChunk(chunk);  // 引用计数转移
     *     // chunk 现在由订阅者管理
     * } else {
     *     // 池耗尽，丢弃此消息
     * }
     * @endcode
     */
    ChunkHeader* allocateChunk(size_t size) noexcept;

    /**
     * @brief 释放一个 chunk（直接回收，不经过订阅者）
     *
     * 将 chunk 直接回收到空闲链表，通常用于错误恢复场景。
     * 正常情况下应使用 dispatchChunk() 分发给订阅者。
     *
     * @param chunkHeader 要释放的 chunk 指针
     *
     * 实现步骤：
     * 1. 检查 chunk 非空
     * 2. 调用 pushFreeChunk() 回收
     *
     * 使用场景：
     * - 分配 chunk 后决定不发布
     * - dispatchChunk() 失败，需要回滚
     * - 调试用：强制回收 chunk
     *
     * 注意事项：
     * - chunk 引用计数必须为 1（仅发布者持有）
     * - dispatchChunk() 后调用此函数是错误的（引用计数 > 1）
     *
     * 线程安全性：
     * - 多个进程可以同时调用
     * - pushFreeChunk 使用 CAS 无锁栈
     */
    void freeChunk(ChunkHeader* chunkHeader) noexcept;

    /**
     * @brief 注册新订阅者
     *
     * 在订阅者端口池中分配一个空闲槽位。
     *
     * @return 订阅者索引（0 ~ 15），INVALID_INDEX 表示失败
     *
     * 实现步骤：
     * 1. 遍历 m_subscriberPorts[0..15]
     * 2. 对每个端口，尝试 CAS 设置 m_active = 1
     * 3. CAS 成功：记录索引，返回索引
     * 4. 遍历完未成功：返回 INVALID_INDEX
     *
     * CAS 逻辑：
     * @code
     * expected = 0
     * if (m_active.compare_exchange_strong(expected, 1)) {
     *     return i;  // 注册成功
     * }
     * // CAS 失败，继续下一个
     * @endcode
     *
     * 失败条件：
     * - 所有 16 个槽位都已被占用
     * - 共享内存未初始化
     *
     * 线程安全性：
     * - 多个订阅者可以同时注册
     * - CAS 确保每个索引只分配给一个订阅者
     *
     * 使用场景：
     * - Subscriber 构造函数调用
     * - 每个进程/线程需要一个独立索引
     *
     * 注意事项：
     * - 必须在 attach 共享内存后调用
     * - 使用后必须调用 unregisterSubscriber() 注销
     */
    Index registerSubscriber() noexcept;

    /**
     * @brief 注销订阅者
     *
     * 释放订阅者端口，标记为非活跃。
     *
     * @param index 订阅者索引（之前 registerSubscriber 返回的值）
     *
     * 实现步骤：
     * 1. 检查索引有效性
     * 2. 设置 m_active = 0
     *
     * 注意事项：
     * - 注销前应清空队列并释放所有 chunk
     * - 注销后发布者不再向此端口推送数据
     *
     * 线程安全性：
     * - 线程安全，使用 store(memory_order_release)
     */
    void unregisterSubscriber(Index index) noexcept;

    /**
     * @brief 通知特定订阅者
     *
     * 唤醒等待指定索引的订阅者进程。
     *
     * @param index 订阅者索引
     *
     * 实现：
     * - 转发到 m_conditionVariable.notifyOne(index)
     *
     * 使用场景：
     * - dispatchChunk() 后通知订阅者
     * - 自定义通知场景
     */
    void notifySubscriber(Index index) noexcept;

    /**
     * @brief 通知所有订阅者
     *
     * 唤醒所有等待的订阅者进程。
     *
     * 实现：
     * - 转发到 m_conditionVariable.notifyAll()
     *
     * 使用场景：
     * - 广播通知（当前未使用）
     */
    void notifyAllSubscribers() noexcept;

    /**
     * @brief 等待通知（订阅者使用）
     *
     * 阻塞等待直到被通知。
     *
     * @param index 订阅者索引
     * @return true: 被唤醒，false: 参数无效/未初始化
     *
     * 实现：
     * - 转发到 m_conditionVariable.wait(index)
     *
     * 使用场景：
     * - 订阅者等待新数据
     * - Subscriber.wait() 内部调用
     *
     * 替代方案：
     * - Subscriber.wait() 是更易用的接口
     * - 此方法用于直接访问 ShmManager
     */
    bool waitForNotification(Index index) noexcept;

    /**
     * @brief 获取条件变量指针
     *
     * 返回管理区中的条件变量对象，用于高级操作。
     *
     * @return ConditionVariableData 指针
     *
     * 使用场景：
     * - Subscriber 需要 access condition variable
     * - Publisher 通知订阅者
     */
    ConditionVariableData* getConditionVariable() noexcept {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        return &header->m_conditionVariable;
    }

    /**
     * @brief 获取管理区头部指针
     *
     * 返回管理区共享内存的 ShmManagerHeader 指针。
     *
     * @return ShmManagerHeader 指针
     *
     * 使用场景：
     * - 访问订阅者端口
     * - 访问空闲链表
     * - 内部使用
     */
    ShmManagerHeader* getHeader() noexcept {
        return reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    }

    /**
     * @brief 获取数据区基地址
     *
     * 返回数据区共享内存的基地址，用于相对指针转换。
     *
     * @return 数据区基地址指针
     *
     * 使用场景：
     * - 相对指针转绝对指针
     * - 计算 chunk 偏移量
     */
    void* getDataBase() noexcept { return m_dataAddr; }

    /**
     * @brief 检查管理器是否成功初始化
     *
     * 返回 ShmManager 是否处于可用状态。
     *
     * @return true: 可用，false: 初始化失败
     *
     * 失败原因：
     * - 共享内存创建失败
     * - mmap 失败
     * - chunkSize 不匹配
     * - 数据区太小
     *
     * 使用场景：
     * - 操作前检查状态
     * - 错误恢复
     */
    bool isReady() const noexcept { return m_ready; }

    /**
     * @brief 分发 chunk 到所有订阅者
     *
     * 将 chunk 复制引用给所有活跃订阅者，并通知他们。
     *
     * @param chunk 要分发的 chunk 指针
     * @return true: 至少一个订阅者收到数据，false: 无订阅者或失败
     *
     * 实现流程：
     * 1. 检查 chunk 非空
     * 2. 计算 chunk 相对数据区的偏移量
     * 3. 创建 RelativePointer
     * 4. 计算当前序列号（m_globalSequenceNumber）
     * 5. 遍历所有订阅者端口（0..15）：
     *    a. 检查 m_active == 1
     *    b. chunk->addRef() 增加引用计数
     *    c. 尝试 tryPush() 推入队列
     *    d. 如果队列满，调用 tryPushOrPopOldest()（丢弃最旧的）
     *    e. notifyOne() 通知订阅者
     * 6. 如果无订阅者，释放 chunk（ref_count 降为 0）
     * 7. chunk->releaseRef() 释放发布者引用
     *
     * 引用计数管理：
     * - 初始：ref_count = 1（发布者）
     * - 分发：ref_count += N（N 个订阅者）
     * - 最终：ref_count = 1 + N
     * - 订阅者释放：ref_count -= 1
     * - 全部释放：ref_count = 0 → 回收
     *
     * 队列满策略（drop oldest）：
     * - tryPush() 失败（队列满）
     * - tryPushOrPopOldest() 弹出最旧的
     * - 新的 chunk 推入
     * - 释放最旧的 chunk 引用（ref_count -= 1）
     *
     * 线程安全性：
     * - 支持多个发布者同时 dispatch
     * - 多个订阅者同时 receive
     *
     * 使用示例：
     * @code
     * ChunkHeader* chunk = shm.allocateChunk(sizeof(MyData));
     * // ... 填充数据 ...
     * shm.dispatchChunk(chunk);  // 引用计数转移给订阅者
     * chunk = nullptr;  // 发布者不应再访问
     * @endcode
     *
     * 注意事项：
     * - dispatchChunk() 后发布者不应再访问 chunk
     * - chunk 生命周期由订阅者引用计数管理
     */
    bool dispatchChunk(ChunkHeader* chunk) noexcept;

    /**
     * @brief 获取服务名称
     *
     * 返回当前 ShmManager 管理的服务名称。
     *
     * @return 服务名称字符串（C 风格）
     */
    const char* getServiceName() const noexcept { return m_serviceName.c_str(); }

private:
    /**
     * @brief 初始化 chunk 池（构建空闲链表）
     *
     * 首次创建共享内存时调用，将数据区划分为多个 chunk 并构建空闲链表。
     *
     * @return true: 成功，false: 失败
     *
     * 实现步骤：
     * 1. 检查数据区和 chunk 大小
     * 2. 计算 chunk 数量：
     *    - chunkCount = m_dataSize / m_chunkSize
     *    - 确保 chunkCount >= 1
     * 3. 遍历所有 chunk：
     *    - 计算每个 chunk 的地址
     *    - 调用 pushFreeChunk() 推入链表
     *    - 设置 chunk 状态
     * 4. 设置 m_totalChunkCount
     *
     * 内存布局：
     * @code
     * 数据区：| Chunk 0 | Chunk 1 | ... | Chunk N-1 |
     * 空闲链表：m_freeChunkHead → Chunk 0 → Chunk 1 → ... → Chunk N-1 → nullptr
     * @endcode
     *
     * 线程安全性：
     * - 只在首次创建时调用，多进程 attach 不会调用
     * - 使用 m_totalChunkCount CAS 防止重复初始化
     *
     * 注意事项：
     * - 必须在共享内存首次创建后调用
     * - 只应调用一次（通过 CAS 保护）
     */
    bool initChunkPool() noexcept;

    /**
     * @brief 将 chunk 添加到空闲链表
     *
     * 内部方法，调用 pushFreeChunk() 回收 chunk。
     *
     * @param chunk 要回收的 chunk
     *
     * 实现：
     * - pushFreeChunk(header, m_dataAddr, chunk)
     *
     * 使用场景：
     * - 内部使用，外部应使用 freeChunk()
     */
    void addToFreeList(ChunkHeader* chunk) noexcept;

    /**
     * @brief 从空闲链表取出一个 chunk（无锁 CAS）
     *
     * 使用 CAS 原子操作从空闲链表弹出 chunk，实现无锁栈的 pop 操作。
     *
     * @return ChunkHeader 指针（成功），nullptr（链表空）
     *
     * 实现原理（CAS 循环）：
     * 1. 加载当前链表头：head = m_freeChunkHead.load()
     * 2. 检查 head 有效性（tag == 0 表示空）
     * 3. 读取 next：next = head.toAbsolute<ChunkHeader>()
     * 4. CAS 尝试弹出：
     *    - compare_exchange_strong(head, next)
     *    - 成功：返回 head 指向的 chunk
     *    - 失败：重试（其他线程修改了 head）
     *
     * ABA 问题预防：
     * - 使用 RelativePointer 的 tag 字段
     * - CAS 失败时会重试加载最新的 head
     *
     * 内存顺序：
     * - load(acquire): 获取最新 head
     * - compare_exchange_strong(acq_rel): 确保修改可见
     *
     * 竞态示例：
     * - 线程A: pop()
     *   - load(head = chunkX)
     *   - next = chunkY
     * - 线程B: pop()
     *   - load(head = chunkX)
     *   - next = chunkY
     *   - CAS 成功: head → chunkY
     * - 线程A: CAS 失败（head 已经是 chunkY）
     *   - 重新 load(head = chunkY)
     *   - next = chunkZ
     *   - CAS 成功: head → chunkZ
     *   - 返回 chunkY
     *
     * 失败条件：
     * - 链表空（m_freeChunkHead.tag() == 0）
     *
     * 线程安全性：
     * - 多个发布者可以同时调用
     * - 与 pushFreeChunk() 配合实现无锁栈
     *
     * 注意事项：
     * - 返回的 chunk 已标记为使用中（markInUse）
     * - 调用者应设置引用计数和序列号
     */
    ChunkHeader* popFromFreeList() noexcept;

    // -------------------------------------------------------------------------
    // 数据成员
    // -------------------------------------------------------------------------

    /**
     * @brief 服务名称（用户指定的标识符）
     *
     * 用于生成共享内存名称：
     * - 管理区：/iox_m_{m_serviceName}
     * - 数据区：/iox_d_{m_serviceName}
     *
     * 使用场景：
     * - 订阅者通过相同名称 attach
     * - 用于日志和调试
     */
    std::string m_serviceName;

    /**
     * @brief 管理区共享内存名称
     *
     * 格式："/iox_m_{serviceName}"
     */
    std::string m_managementShmName;

    /**
     * @brief 数据区共享内存名称
     *
     * 格式："/iox_d_{serviceName}"
     */
    std::string m_dataShmName;

    /**
     * @brief 管理区共享内存文件描述符
     *
     * 由 shm_open() 返回，用于 mmap 和 close。
     *
     * 初始值：-1（无效）
     */
    int m_managementFd{-1};

    /**
     * @brief 数据区共享内存文件描述符
     *
     * 由 shm_open() 返回，用于 mmap 和 close。
     *
     * 初始值：-1（无效）
     */
    int m_dataFd{-1};

    /**
     * @brief 管理区映射地址
     *
     * mmap() 返回的地址，指向 ShmManagerHeader。
     *
     * 初始值：nullptr
     */
    void* m_managementAddr{nullptr};

    /**
     * @brief 数据区映射地址
     *
     * mmap() 返回的地址，指向数据区的起始位置。
     *
     * 初始值：nullptr
     */
    void* m_dataAddr{nullptr};

    /**
     * @brief 管理区大小
     *
     * 固定为 sizeof(ShmManagerHeader)。
     */
    size_t m_managementSize{sizeof(ShmManagerHeader)};

    /**
     * @brief 数据区大小（字节）
     *
     * 由用户指定，必须是 chunkSize 的整数倍。
     *
     * 初始值：0
     */
    size_t m_dataSize{0};

    /**
     * @brief 单个 chunk 的大小（包含 ChunkHeader）
     *
     * 首次创建时设置，后续 attach 时验证一致性。
     *
     * 默认值：DEFAULT_CHUNK_SIZE
     */
    size_t m_chunkSize{DEFAULT_CHUNK_SIZE};

    /**
     * @brief 初始化成功标志
     *
     * true: ShmManager 成功创建/attach，可以正常使用
     * false: 初始化失败，所有操作无效
     *
     * 失败时，资源已清理，析构函数无需额外操作。
     */
    bool m_ready{false};
};

} // namespace iox

#endif // LIGHT_ICEORYX_SHM_MANAGER_HPP
