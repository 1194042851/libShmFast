/**
 * @file subscriber.hpp
 * @brief 订阅者类声明
 *
 * 本文件声明了 Subscriber 模板类，用于实现发布者-订阅者模式中的订阅者端。
 *
 * 核心功能：
 * - 连接到共享内存（attach）
 * - 注册订阅者端口
 * - 等待新数据（wait）
 * - 接收数据（receive）
 * - 释放数据（release）
 *
 * 工作流程：
 * 1. 构造函数：打开共享内存，注册订阅者
 * 2. wait(): 等待发布者通知
 * 3. receive(): 从队列弹出 chunk
 * 4. 处理数据
 * 5. release(): 释放 chunk 引用
 * 6. 析构函数：清空队列，注销订阅者
 *
 * 共享内存连接：
 * - 订阅者不创建共享内存，只 attach
 * - 打开 /iox_m_serviceName 和 /iox_d_serviceName
 * - mmap 映射到进程地址空间
 * - 增加 m_processCount
 *
 * 注册机制：
 * - 遍历 m_subscriberPorts[0..15]
 * - CAS 抢占空闲槽位（m_active = 0 → 1）
 * - 记录分配的索引 m_index
 * - 如果槽位满，返回 INVALID_INDEX
 *
 * 自动释放机制：
 * - 每次 receive() 前自动释放上一条 m_lastChunk
 * - 确保手上的 chunk 不超过 1 个
 * - 防止内存泄漏
 *
 * RAII 设计：
 * - 构造函数：打开共享内存，注册订阅者
 * - 析构函数：清空队列，释放引用，注销订阅者
 * - 自动管理资源，无需手动清理
 *
 * 使用示例：
 * @code
 * // 创建订阅者
 * Subscriber<PointCloud> sub("radar");
 *
 * // 主循环
 * while (running) {
 *     // 等待新数据（超时 100ms）
 *     if (sub.wait(100)) {
 *         ChunkHeader* chunk;
 *         if (sub.receive(chunk)) {
 *             // 访问数据
 *             PointCloud* data = reinterpret_cast<PointCloud*>(chunk->payload());
 *             std::cout << "Received " << data->pointCount << " points" << std::endl;
 *
 *             // 释放 chunk（可选，析构自动释放）
 *             sub.release(chunk);
 *         }
 *     } else {
 *         // 超时，做其他工作
 *         doOtherWork();
 *     }
 * }
 * // 析构时自动清理
 * @endcode
 *
 * 自动释放示例：
 * @code
 * ChunkHeader* chunk1;
 * if (sub.receive(chunk1)) {
 *     process(chunk1);
 *     // 不手动 release
 *
 *     ChunkHeader* chunk2;
 *     sub.receive(chunk2);  // 自动释放 chunk1
 *     process(chunk2);
 *
 *     sub.release(chunk2);  // 手动释放
 * }
 * @endcode
 *
 * 错误处理：
 * - 共享内存打开失败：打印错误，后续操作无效
 * - 注册失败：m_index = INVALID_INDEX
 * - receive() 失败：返回 false（队列空或无效）
 *
 * 线程安全性：
 * - 每个 Subscriber 应由单线程使用
 * - 多个 Subscriber 可以共存
 * - 发布者和订阅者可以并发运行
 */
#ifndef LIGHT_ICEORYX_SUBSCRIBER_HPP
#define LIGHT_ICEORYX_SUBSCRIBER_HPP

#include "shm_manager.hpp"
#include "chunk_header.hpp"
#include "publisher.hpp"
#include "relative_pointer.hpp"
#include <memory>

namespace iox {

/**
 * @brief Subscriber<T> - 订阅者模板类
 *
 * Subscriber 是订阅数据的入口点，提供 wait()、receive() 和 release() 接口。
 *
 * 核心特性：
 * - 类型安全：通过模板参数 T 指定数据类型
 * - 自动释放：每次 receive() 前自动释放上一条数据
 * - RAII：析构时自动清理队列和订阅者端口
 *
 * 生命周期：
 * 1. 构造函数：
 *    - 打开管理区和数据区共享内存
 *    - 等待初始化完成
 *    - 验证 chunkSize
 *    - 注册订阅者（CAS 抢占槽位）
 * 2. 运行时：
 *    - wait(): 等待通知
 *    - receive(): 从队列弹出 chunk
 *    - release(): 释放 chunk 引用
 * 3. 析构函数：
 *    - 清空队列，释放所有 chunk
 *    - 注销订阅者（设置 m_active = 0）
 *    - 递减 m_processCount
 *    - munmap 和 close 共享内存
 *
 * 自动释放机制：
 * - 记录最后一条未释放的 chunk（m_lastChunk）
 * - 每次 receive() 前调用 release(m_lastChunk)
 * - 确保手上的 chunk 不超过 1 个
 * - 防止内存泄漏
 *
 * 注册流程：
 * - 遍历 m_subscriberPorts[0..15]
 * - CAS 尝试设置 m_active = 1
 * - 成功则记录索引 m_index
 * - 失败则继续下一个
 * - 全部失败则返回 INVALID_INDEX
 *
 * 使用场景：
 * - 订阅特定服务的数据
 * - 通常在主循环中调用 wait() + receive()
 * - 可以在单独的线程中运行
 *
 * 使用示例：
 * @code
 * // 创建订阅者
 * Subscriber<PointCloud> sub("radar");
 *
 * if (sub.getIndex() == INVALID_INDEX) {
 *     std::cerr << "Failed to register subscriber" << std::endl;
 *     return;
 * }
 *
 * // 主循环
 * while (running) {
 *     // 等待数据（无限等待）
 *     sub.wait();
 *
 *     ChunkHeader* chunk;
 *     if (sub.receive(chunk)) {
 *         PointCloud* data = reinterpret_cast<PointCloud*>(chunk->payload());
 *         processPointCloud(data);
 *         sub.release(chunk);  // 可选，析构自动释放
 *     }
 * }
 * @endcode
 *
 * 非阻塞模式：
 * @code
 * // 轮询模式（不等待）
 * while (running) {
 *     ChunkHeader* chunk;
 *     if (sub.receive(chunk)) {
 *         process(chunk);
 *         sub.release(chunk);
 *     }
 *     doOtherWork();
 * }
 * @endcode
 *
 * 错误处理：
 * - 共享内存打开失败：打印错误，m_index = INVALID_INDEX
 * - 注册失败：槽位满，m_index = INVALID_INDEX
 * - receive() 失败：队列空或未初始化
 */
template <typename T>
class Subscriber {
public:
    /**
     * @brief 构造函数 - 连接到共享内存
     *
     * 打开管理区和数据区共享内存，注册订阅者。
     *
     * @param serviceName 服务名称（必须与发布者一致）
     *
     * 实现步骤（详见 subscriber.inl）：
     * 1. 生成共享内存名称：
     *    - 管理区：/iox_m_serviceName
     *    - 数据区：/iox_d_serviceName
     *
     * 2. 打开管理区共享内存：
     *    - shm_open(无 O_CREAT，仅 attach)
     *    - mmap 映射到 m_managementAddr
     *
     * 3. 等待初始化：
     *    - 最多等待 5 秒
     *    - 等待 m_initialized == true
     *    - 验证 m_chunkSize
     *
     * 4. 打开数据区共享内存：
     *    - shm_open
     *    - mmap 映射到 m_dataAddr
     *
     * 5. 注册订阅者：
     *    - 遍历 m_subscriberPorts[0..15]
     *    - CAS 抢占空闲槽位（m_active: 0 → 1）
     *    - 记录分配的索引 m_index
     *
     * 6. 增加 m_processCount
     *
     * 失败处理：
     * - 共享内存打开失败：打印错误，设置 m_index = INVALID_INDEX
     * - mmap 失败：清理已分配资源
     * - chunkSize 不匹配：清理资源
     * - 注册失败：槽位满，m_index = INVALID_INDEX
     *
     * 使用场景：
     * - 应用程序启动时创建
     * - 通常作为成员变量或全局变量
     *
     * 注意事项：
     * - 必须使用与发布者相同的 serviceName
     * - 发布者必须先创建共享内存
     * - 如果未初始化，最多等待 5 秒
     */
    Subscriber(const std::string& serviceName) noexcept;

    /**
     * @brief 析构函数 - 清理资源
     *
     * 清空队列，注销订阅者，释放共享内存资源。
     *
     * 实现步骤（详见 subscriber.inl）：
     * 1. 释放 m_lastChunk（如果有）
     * 2. 清空队列：
     *    - 遍历端口队列，弹出所有 chunk
     *    - 调用 chunk->releaseRef()
     *    - 如果 ref_count == 0，调用 pushFreeChunk()
     * 3. 注销订阅者：
     *    - 设置 m_subscriberPorts[m_index].m_active = 0
     * 4. 递减 m_processCount
     * 5. 如果是最后一个进程：
     *    - m_conditionVariable.destroy()
     * 6. 清理映射和文件描述符：
     *    - munmap(m_dataAddr)
     *    - munmap(m_managementAddr)
     *    - close(m_dataFd)
     *    - close(m_managementFd)
     *
     * 资源清理：
     * - 确保所有已接收的 chunk 都被释放
     * - 避免悬挂引用
     * - 正确递减进程计数
     *
     * 使用场景：
     * - 析构自动调用，无需手动清理
     * - RAII 保证资源释放
     */
    ~Subscriber() noexcept;

    /**
     * @brief 等待新数据
     *
     * 阻塞等待发布者通知有新数据到达。
     *
     * @param timeoutMs 超时时间（毫秒），-1 表示无限等待
     * @return true: 被唤醒（有数据），false: 超时或失败
     *
     * 实现：
     * - 转发到 m_conditionVariable.waitFor(m_index, timeoutMs)
     *
     * 等待机制：
     * - 使用 POSIX 信号量阻塞
     * - 发布者调用 notifyOne() 唤醒
     * - 支持超时设置
     *
     * 使用场景：
     * - 在主循环中等待数据
     * - 配合 receive() 使用
     *
     * 使用示例：
     * @code
     // 无限等待
     sub.wait();
     ChunkHeader* chunk;
     sub.receive(chunk);
     process(chunk);
     sub.release(chunk);
     @endcode
     *
     * @code
     * // 超时 100ms
     * if (sub.wait(100)) {
     *     ChunkHeader* chunk;
     *     sub.receive(chunk);
     *     process(chunk);
     *     sub.release(chunk);
     * } else {
     *     // 超时
     *     std::cout << "No data received" << std::endl;
     * }
     * @endcode
     *
     * 非阻塞模式：
     * - 不使用 wait()
     * - 直接调用 receive() 轮询
     * - 适合高频轮询场景
     */
    bool wait(int timeoutMs = -1) noexcept;

    /**
     * @brief 尝试接收数据
     *
     * 从订阅者队列中弹出一个 chunk，返回给调用者。
     *
     * @param chunkHeader 输出参数，接收到的 chunk 指针
     * @return true: 成功接收，false: 队列空或失败
     *
     * 实现步骤：
     * 1. 检查是否有效（m_index, m_managementAddr, m_dataAddr）
     * 2. 从端口队列弹出相对指针（port.m_queue.tryPop()）
     * 3. 转换为绝对地址（ptr.toAbsolute()）
     * 4. 自动释放上一条 m_lastChunk
     * 5. 更新 m_lastChunk 和 m_lastSequenceNumber
     * 6. 返回 chunk
     *
     * 自动释放机制：
     * - 每次 receive() 前自动释放 m_lastChunk
     * - 确保手上的 chunk 不超过 1 个
     * - 防止内存泄漏
     *
     * 序列号：
     * - 记录 m_lastSequenceNumber
     * - 可用于检测丢包（实际未使用）
     *
     * 使用示例：
     * @code
     * ChunkHeader* chunk;
     * if (sub.receive(chunk)) {
     *     PointCloud* data = reinterpret_cast<PointCloud*>(chunk->payload());
     *     process(data);
     *     sub.release(chunk);  // 可选，析构自动释放
     * }
     * @endcode
     *
     * 非阻塞接收：
     * - 不调用 wait()
     * - 直接 receive() 检查队列
     * - 返回 false 表示队列空
     *
     * 注意事项：
     * - receive() 后必须 release()（可选，析构自动释放）
     * - 不应同时持有多个 chunk
     */
    bool receive(ChunkHeader*& chunkHeader) noexcept;

    /**
     * @brief 释放 chunk
     *
     * 释放 chunk 的引用计数，如果 ref_count 降为 0，回收 chunk。
     *
     * @param chunkHeader 要释放的 chunk 指针
     *
     * 实现步骤：
     * 1. 检查 chunk 非空
     * 2. 如果是 m_lastChunk，清空 m_lastChunk
     * 3. 调用 chunk->releaseRef()
     * 4. 如果返回 0，调用 pushFreeChunk()
     *
     * 引用计数管理：
     * - 初始：ref_count = 1 + N（N 个订阅者）
     * - release(): ref_count -= 1
     * - ref_count == 0：chunk 回收
     *
     * 自动释放：
     * - receive() 前自动释放 m_lastChunk
     * - 析构时释放 m_lastChunk
     *
     * 使用示例：
     * @code
     * ChunkHeader* chunk;
     * if (sub.receive(chunk)) {
     *     process(chunk);
     *     sub.release(chunk);  // 手动释放
     * }
     *
     * // 下一次 receive() 会自动释放上一个
     * sub.receive(chunk2);
     * @endcode
     *
     * 注意事项：
     * - 释放后不应再访问 chunk
     * - 不应多次释放同一个 chunk
     */
    void release(ChunkHeader* chunkHeader) noexcept;

    /**
     * @brief 检查是否有新数据
     *
     * 检查订阅者队列是否非空，不阻塞。
     *
     * @return true: 队列非空（有数据），false: 队列空
     *
     * 实现：
     * - 检查 port.m_queue.empty()
     *
     * 使用场景：
     * - 轮询模式（非阻塞）
     * - 超时前检查
     *
     * 使用示例：
     * @code
     * // 轮询模式
     * while (running) {
     *     if (sub.hasData()) {
     *         ChunkHeader* chunk;
     *         sub.receive(chunk);
     *         process(chunk);
     *         sub.release(chunk);
     *     }
     *     doOtherWork();
     * }
     * @endcode
     */
    bool hasData() const noexcept;

    /**
     * @brief 获取订阅者索引
     *
     * @return 订阅者索引（0 ~ 15），INVALID_INDEX 表示注册失败
     *
     * 使用场景：
     * - 检查注册是否成功
     * - 调试用
     */
    Index getIndex() const noexcept { return m_index; }

    /**
     * @brief 获取管理区基址（用于测试验证）
     *
     * @return 管理区映射地址
     *
     * 使用场景：
     * - 调试和测试
     * - 访问内部状态
     */
    void* getHeader() const noexcept { return m_managementAddr; }

    /**
     * @brief 获取数据区基址（用于测试验证）
     *
     * @return 数据区映射地址
     *
     * 使用场景：
     * - 调试和测试
     * - 访问内部状态
     */
    void* getDataBase() const noexcept { return m_dataAddr; }

private:
    /**
     * @brief 服务名称
     */
    std::string m_serviceName;

    /**
     * @brief 管理区共享内存名称
     */
    std::string m_managementShmName;

    /**
     * @brief 数据区共享内存名称
     */
    std::string m_dataShmName;

    /**
     * @brief 管理区文件描述符
     */
    int m_managementFd{-1};

    /**
     * @brief 数据区文件描述符
     */
    int m_dataFd{-1};

    /**
     * @brief 管理区映射地址
     */
    void* m_managementAddr{nullptr};

    /**
     * @brief 数据区映射地址
     */
    void* m_dataAddr{nullptr};


    /**
     * @brief 订阅者索引（0 ~ 15，INVALID_INDEX 表示未注册）
     */
    Index m_index{INVALID_INDEX};

    /**
     * @brief 数据区大小（字节）
     */
    size_t m_dataSize{0};

    /**
     * @brief 上一次读取的序列号
     *
     * 用于检测丢包（当前未使用）。
     */
    uint64_t m_lastSequenceNumber{0};

    /**
     * @brief 上一次接收但未释放的 chunk
     *
     * 用于自动释放机制：
     * - 每次 receive() 前自动释放 m_lastChunk
     * - 确保手上的 chunk 不超过 1 个
     * - 防止内存泄漏
     */
    ChunkHeader* m_lastChunk{nullptr};
};

} // namespace iox

// 为了简化实现，将 Subscriber 的实现放在头文件中（模板类的标准做法）
#include "light_iceoryx/subscriber.inl"

#endif // LIGHT_ICEORYX_SUBSCRIBER_HPP
