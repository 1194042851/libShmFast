/**
 * @file subscriber.inl
 * @brief Subscriber<T> 模板类的实现文件
 *
 * 本文件实现了订阅者（Subscriber）的核心功能，包括：
 * - 共享内存的打开和映射（管理区 + 数据区）
 * - 订阅者槽位分配与注册
 * - 数据块的接收与自动释放机制
 * - 进程间同步通知等待
 * - 资源清理与析构
 *
 * 设计要点：
 * 1. 双层共享内存架构：管理区（ShmManagerHeader）+ 数据区（chunk池）
 * 2. RAII 资源管理：构造时完成所有初始化，析构时自动清理所有资源
 * 3. 自动释放机制：限制订阅者最多持有一个样本，自动释放上一条样本
 * 4. 进程引用计数：通过 m_processCount 追踪附着进程数量
 * 5. 错误处理链：任何步骤失败都会清理已分配资源
 *
 * 线程安全与竞态分析：
 * - 构造函数：单线程调用，无竞态
 * - 析构函数：单线程调用，但需要处理与 Publisher 的竞态
 * - receive()：单消费者线程调用，与 Publisher 的 dispatch() 竞态
 * - release()：可与 Publisher 同时调用，使用原子操作保证安全
 *
 * @author Light Iceoryx Team
 * @date 2025
 */

#ifndef LIGHT_ICEORYX_SUBSCRIBER_INL
#define LIGHT_ICEORYX_SUBSCRIBER_INL

#include "light_iceoryx/subscriber.hpp"
#include <iostream>
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <sys/stat.h>

namespace iox {

/**
 * @brief Subscriber 构造函数 - 打开并附着到共享内存
 *
 * 构造流程：
 * 1. 生成共享内存名称（管理区：/iox_m_{serviceName}，数据区：/iox_d_{serviceName}）
 * 2. 打开管理区共享内存并映射 ShmManagerHeader
 * 3. 打开数据区共享内存并映射数据块池
 * 4. 等待创建者完成头部初始化（避免竞态）
 * 5. 校验 chunkSize 合法性
 * 6. 增加进程引用计数
 * 7. 在管理区查找空闲订阅者槽位并注册
 *
 * 错误处理策略：
 * - 任何步骤失败都会清理已分配的资源
 * - 使用 goto 风格的错误处理（通过 if-else 嵌套实现）
 * - 确保不会部分初始化导致析构函数逻辑错误
 *
 * @param[in] serviceName 服务名称，用于生成共享内存名称
 *
 * @note 构造失败后对象处于无效状态，后续调用所有方法都会返回 false
 * @note 订阅者采用"附着模式"，不创建共享内存，只打开已存在的
 */
template <typename T>
Subscriber<T>::Subscriber(const std::string& serviceName) noexcept
    : m_serviceName(serviceName) {

    // ===== 步骤 1：生成共享内存名称 =====
    // 管理区：存储 ShmManagerHeader（包含订阅者端口队列、条件变量等元数据）
    // 数据区：存储实际的数据块（chunk）池
    m_managementShmName = "/iox_m_" + serviceName;
    m_dataShmName = "/iox_d_" + serviceName;

    // ===== 步骤 2：打开管理区共享内存 =====
    // O_RDWR：可读写模式
    // 0666：读写权限（八进制）
    m_managementFd = shm_open(m_managementShmName.c_str(), O_RDWR, 0666);
    if (m_managementFd < 0) {
        std::cerr << "Subscriber: Failed to open management shm: " << strerror(errno) << std::endl;
        return;
    }

    // ===== 步骤 3：映射管理区到进程地址空间 =====
    // 映射整个 ShmManagerHeader 结构
    // PROT_READ | PROT_WRITE：读写权限
    // MAP_SHARED：映射修改对其他进程可见
    m_managementAddr = mmap(nullptr, sizeof(ShmManagerHeader), PROT_READ | PROT_WRITE, MAP_SHARED, m_managementFd, 0);
    if (m_managementAddr == MAP_FAILED) {
        std::cerr << "Subscriber: Failed to mmap management shm: " << strerror(errno) << std::endl;
        // 【清理】关闭文件描述符
        close(m_managementFd);
        m_managementFd = -1;
        return;
    }

    // ===== 步骤 4：打开数据区共享内存 =====
    m_dataFd = shm_open(m_dataShmName.c_str(), O_RDWR, 0666);
    if (m_dataFd < 0) {
        std::cerr << "Subscriber: Failed to open data shm: " << strerror(errno) << std::endl;
        // 【清理】关闭管理区资源
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    // ===== 步骤 5：获取数据区大小 =====
    // 使用 fstat 获取共享内存的实际大小
    struct stat st;
    if (fstat(m_dataFd, &st) < 0) {
        std::cerr << "Subscriber: Failed to get data shm size: " << strerror(errno) << std::endl;
        // 【清理】关闭数据区和管理区
        close(m_dataFd);
        m_dataFd = -1;
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    size_t dataSize = st.st_size;
    m_dataSize = dataSize;

    // ===== 步骤 6：映射数据区到进程地址空间 =====
    // 映射整个数据块池
    m_dataAddr = mmap(nullptr, dataSize, PROT_READ | PROT_WRITE, MAP_SHARED, m_dataFd, 0);
    if (m_dataAddr == MAP_FAILED) {
        std::cerr << "Subscriber: Failed to mmap data shm: " << strerror(errno) << std::endl;
        // 【清理】关闭所有已分配资源
        close(m_dataFd);
        m_dataFd = -1;
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    // ===== 步骤 7：获取管理区头部指针 =====
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);

    // ===== 步骤 8：等待创建者完成管理区头部初始化 =====
    // 竞态场景：订阅者可能在 Publisher 正在初始化信号量时附着
    // 解决方案：循环等待 m_initialized 标志，最多等待 5 秒
    // 使用 acquire 语义确保看到所有初始化完成的修改
    const int maxWaitMs = 5000; // 5秒超时
    int waited = 0;
    while (!header->m_initialized.load(std::memory_order_acquire) && waited < maxWaitMs) {
        ::usleep(1000); // 每次休眠 1ms
        waited += 1;
    }
    if (!header->m_initialized.load(std::memory_order_acquire)) {
        std::cerr << "Subscriber: timeout waiting for management header initialization" << std::endl;
        // 超时后继续执行，但后续操作可能失败（如信号量未初始化）
    }

    // ===== 步骤 9：严格校验 chunkSize =====
    // 必须使用创建者记录的 chunk 大小，确保内存布局一致
    // 如果 chunkSize 为 0 或数据区小于 chunkSize，说明创建者初始化未完成或已损坏
    uint64_t creatorChunkSize = header->m_chunkSize.load(std::memory_order_acquire);
    if (creatorChunkSize == 0 || m_dataSize < creatorChunkSize) {
        std::cerr << "Subscriber: invalid chunkSize from creator: " << creatorChunkSize << std::endl;
        // 【清理】校验失败时清理所有资源，避免析构时 processCount 错误递减
        munmap(m_dataAddr, m_dataSize);
        close(m_dataFd);
        m_dataAddr = nullptr;
        m_dataFd = -1;
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }
    std::cout << "Subscriber: detected chunkSize=" << creatorChunkSize << std::endl;

    // ===== 步骤 10：增加进程引用计数 =====
    // 仅附着模式：此处不做全局初始化（信号量、队列等由 Publisher 创建）
    // 使用 acq_rel 语义确保修改对其他进程可见
    header->m_processCount.fetch_add(1, std::memory_order_acq_rel);

    // ===== 步骤 11：注册订阅者槽位 =====
    // 在 m_subscriberPorts 数组中查找空闲槽位（m_active == 0）
    // 使用 CAS 操作原子地获取槽位，避免多个订阅者同时注册时的竞态
    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        uint32_t expected = 0;
        if (header->m_subscriberPorts[i].m_active.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel)) {
            // CAS 成功：成功获取槽位 i
            header->m_subscriberPorts[i].m_index = i;
            m_index = i;
            break;
        }
        // CAS 失败：槽位已被占用，继续尝试下一个
    }

    // ===== 步骤 12：检查注册结果 =====
    if (m_index == INVALID_INDEX) {
        std::cerr << "Failed to register subscriber: no free slots" << std::endl;
        // 所有槽位已满，订阅者无法注册，但仍保持附着状态
    }

    std::cout << "Subscriber connected to service: " << serviceName << std::endl;
}

/**
 * @brief Subscriber 析构函数 - 清理资源并取消注册
 *
 * 析构流程：
 * 1. 释放当前持有的最后一条样本（如果有）
 * 2. 清空订阅者队列中的所有待处理样本
 * 3. 将槽位标记为非活跃状态（m_active = 0）
 * 4. 减少进程引用计数，如果是最后一个进程则销毁条件变量
 * 5. 解映射数据区共享内存
 * 6. 解映射管理区共享内存
 * 7. 关闭文件描述符
 *
 * 关键点：
 * - 必须清空队列，避免 Publisher 继续向已销毁的订阅者推送数据
 * - 使用 tryPop 而非 pop，避免阻塞
 * - 每个 chunk 调用 releaseRef()，只有引用计数归零才回收
 * - 条件变量由最后一个附着进程销毁
 *
 * 竞态分析：
 * - 订阅者析构时，Publisher 可能正在 dispatch()
 * - 通过设置 m_active = 0，dispatch() 会跳过此订阅者
 * - 已入队的 chunk 必须在析构前清理，避免内存泄漏
 */
template <typename T>
Subscriber<T>::~Subscriber() noexcept {
    // ===== 步骤 1：释放当前持有的样本 =====
    // 如果订阅者持有一个样本但忘记释放，析构时会自动释放
    if (m_lastChunk) {
        release(m_lastChunk);
        m_lastChunk = nullptr;
    }

    // ===== 步骤 2：清空订阅者队列 =====
    // 必须在析构前清空队列，原因：
    // 1. 避免悬挂引用：订阅者销毁后，队列中的指针变为无效
    // 2. 避免内存泄漏：队列中的 chunk 需要递减引用计数
    // 3. 避免 Publisher 继续入队：通过 m_active = 0 阻止
    if (m_index != INVALID_INDEX && m_managementAddr) {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        RelativePointer ptr;
        auto& port = header->m_subscriberPorts[m_index];

        // 循环弹出队列中的所有 chunk
        while (port.m_queue.tryPop(ptr)) {
            // 将相对指针转换为绝对指针
            // bases[0] = 管理区基址，bases[1] = 数据区基址
            void* bases[2] = {m_managementAddr, m_dataAddr};
            ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(reinterpret_cast<void* const*>(bases));

            if (chunk) {
                // 递减 chunk 的引用计数
                // 返回值：
                // - 0：引用计数归零，可以回收
                // - >0：仍有其他订阅者持有此 chunk
                // - RELEASE_REF_ALREADY_ZERO：已经归零（异常情况）
                uint32_t newCount = chunk->releaseRef();
                if (newCount == 0) {
                    // 引用计数归零，归还到空闲链表
                    pushFreeChunk(header, m_dataAddr, chunk);
                }
                // newCount == RELEASE_REF_ALREADY_ZERO 时不做任何操作（已经是0，重复释放）
            }
        }

        // 标记槽位为非活跃状态
        // 使用 release 语义确保修改对 Publisher 可见
        // Publisher 的 dispatch() 检查 m_active == 0 时会跳过此订阅者
        header->m_subscriberPorts[m_index].m_active.store(0u, std::memory_order_release);
        std::cout << "Subscriber unregistered: " << m_index << std::endl;
    }

    // ===== 步骤 3：减少进程引用计数 =====
    // 如果是最后一个附着进程，需要销毁条件变量
    // 条件变量的销毁必须在最后一个进程执行
    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        // fetch_sub 返回旧值，如果旧值为 1，说明当前是最后一个进程
        if (header->m_processCount.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            // 销毁条件变量（关闭 POSIX 信号量）
            header->m_conditionVariable.destroy();
        }
    }

    // ===== 步骤 4：解映射数据区共享内存 =====
    // 使用 fstat 获取实际大小，确保解映射正确的字节数
    if (m_dataAddr && m_dataAddr != MAP_FAILED) {
        struct stat st;
        if (fstat(m_dataFd, &st) == 0) {
            munmap(m_dataAddr, st.st_size);
        }
    }
    // 关闭数据区文件描述符
    if (m_dataFd >= 0) {
        close(m_dataFd);
    }

    // ===== 步骤 5：解映射管理区共享内存 =====
    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
    }
    // 关闭管理区文件描述符
    if (m_managementFd >= 0) {
        close(m_managementFd);
    }

    std::cout << "Subscriber disconnected" << std::endl;
}

/**
 * @brief 等待新数据通知
 *
 * 功能：阻塞等待 Publisher 发送新数据通知
 *
 * 实现原理：
 * - 使用共享内存中的条件变量（ConditionVariableData）
 * - 条件变量基于 POSIX 命名信号量实现
 * - 每个订阅者有独立的等待位（m_index）
 *
 * 超时处理：
 * - timeoutMs > 0：最多等待指定的毫秒数
 * - timeoutMs = 0：立即返回，不阻塞
 * - timeoutMs < 0：无限等待（不推荐）
 *
 * 返回值：
 * - true：收到通知（可能有新数据）
 * - false：超时或订阅者未注册
 *
 * 竞态分析：
 * - wait() 返回 true 后，队列可能仍为空（其他订阅者已取走）
 * - 建议在循环中使用：while (!subscriber.receive(chunk)) { subscriber.wait(100); }
 *
 * @param[in] timeoutMs 超时时间（毫秒），0 表示立即返回
 * @return true 表示收到通知，false 表示超时或无效状态
 *
 * @note 此方法不会自动调用 receive()，仅等待通知
 * @note 多个订阅者可能同时被唤醒（虚假唤醒），需要配合 receive() 使用
 */
template <typename T>
bool Subscriber<T>::wait(int timeoutMs) noexcept {
    // 检查订阅者是否已注册
    if (m_index == INVALID_INDEX || !m_managementAddr) {
        return false;
    }

    // 获取条件变量指针
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    ConditionVariableData* condVar = &header->m_conditionVariable;

    // 调用条件变量的 waitFor 方法
    // 传入 m_index 作为订阅者标识
    return condVar->waitFor(m_index, timeoutMs);
}

/**
 * @brief 接收一个数据块（非阻塞）
 *
 * 功能：从订阅者队列中弹出一个数据块
 *
 * 实现原理：
 * 1. 使用 tryPop() 尝试从队列中弹出（不阻塞）
 * 2. 将相对指针转换为绝对指针
 * 3. 自动释放上一条未释放的样本
 * 4. 记录当前样本信息
 *
 * 自动释放机制：
 * - 订阅者最多持有一个样本（限制在手数量为 1）
 * - 如果订阅者忘记调用 release()，receive() 会自动释放上一条样本
 * - 避免订阅者持有过多 chunk 导致内存池耗尽
 *
 * 内存管理：
 * - chunk 的引用计数在入队时已递增
 * - receive() 不会递减引用计数，由 release() 处理
 * - 如果订阅者不调用 release()，析构时会自动释放
 *
 * 返回值：
 * - true：成功接收到数据块
 * - false：队列为空或订阅者未注册
 *
 * @param[out] chunkHeader 输出参数，接收到的数据块指针
 * @return true 表示成功接收，false 表示无数据可用
 *
 * @note 非阻塞方法，立即返回
 * @note 接收后必须调用 release() 释放，或在下一次 receive() 时自动释放
 * @note 建议使用 Sample<T> 智能指针自动管理生命周期
 *
 * 使用示例：
 * @code
 * ChunkHeader* chunk = nullptr;
 * while (subscriber.receive(chunk)) {
 *     Sample<T> sample(chunk);
 *     const T& data = sample->getData();
 *     // 处理数据...
 *     // sample 析构时自动调用 release()
 * }
 * @endcode
 */
template <typename T>
bool Subscriber<T>::receive(ChunkHeader*& chunkHeader) noexcept {
    // 检查订阅者状态
    if (m_index == INVALID_INDEX || !m_managementAddr || !m_dataAddr) {
        return false;
    }

    // 获取订阅者端口指针
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    auto& port = header->m_subscriberPorts[m_index];

    // ===== 步骤 1：尝试从队列中弹出一个数据块 =====
    // tryPop() 是非阻塞的，队列空时立即返回 false
    RelativePointer ptr;
    if (!port.m_queue.tryPop(ptr)) {
        return false;
    }

    // ===== 步骤 2：将相对指针转换为绝对指针 =====
    // 使用订阅者的本地基址（m_managementAddr 和 m_dataAddr）
    // 这样即使不同进程的映射地址不同，也能正确访问
    void* bases[2] = {m_managementAddr, m_dataAddr};
    ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(reinterpret_cast<void* const*>(bases));

    if (!chunk) {
        return false;
    }

    // ===== 步骤 3：自动释放上一条未释放的样本 =====
    // 目的：限制订阅者最多持有一个样本，避免内存池耗尽
    // 场景：订阅者连续调用 receive() 但忘记调用 release()
    if (m_lastChunk) {
        release(m_lastChunk);
        m_lastChunk = nullptr;
    }

    // ===== 步骤 4：返回新接收的样本 =====
    chunkHeader = chunk;
    m_lastChunk = chunk;  // 记录当前持有的样本
    m_lastSequenceNumber = chunk->sequence_number;  // 记录序列号
    return true;
}

/**
 * @brief 释放一个数据块
 *
 * 功能：递减数据块的引用计数，如果引用计数归零则归还到空闲链表
 *
 * 引用计数机制：
 * - 每个 chunk 有一个引用计数（ChunkHeader::m_refCount）
 * - Publisher 分配时：引用计数 = 订阅者数量 + 1
 * - 每个订阅者 receive()：引用计数不变（chunk 已在队列中）
 * - 每个订阅者 release()：引用计数递减 1
 * - 引用计数归零：chunk 归还到空闲链表，可被重新分配
 *
 * 调用时机：
 * - 订阅者处理完数据后，必须调用 release()
 * - 如果忘记调用，析构时会自动释放
 * - 下一次 receive() 会自动释放上一条样本
 *
 * 线程安全：
 * - releaseRef() 使用原子操作，多个订阅者可同时调用
 * - pushFreeChunk() 只在引用计数归零时调用，保证只有一个订阅者执行
 *
 * @param[in] chunkHeader 要释放的数据块指针
 *
 * @note 空指针安全，传入 nullptr 不会产生错误
 * @note 同一个 chunk 可以多次调用 release()，但只有第一次会真正释放
 * @note 引用计数归零后，chunk 可能被 Publisher 立即重新分配
 *
 * 使用示例：
 * @code
 * ChunkHeader* chunk = nullptr;
 * if (subscriber.receive(chunk)) {
 *     Sample<T> sample(chunk);
 *     const T& data = sample->getData();
 *     // 处理数据...
 *     sample.release();  // 显式释放
 *     // 或等待 Sample 析构自动释放
 * }
 * @endcode
 */
template <typename T>
void Subscriber<T>::release(ChunkHeader* chunkHeader) noexcept {
    // 空指针检查
    if (!chunkHeader) {
        return;
    }

    // 如果释放的是当前持有的样本，清空 m_lastChunk
    // 避免后续操作误判为持有样本
    if (chunkHeader == m_lastChunk) {
        m_lastChunk = nullptr;
    }

    // ===== 步骤 1：递减引用计数 =====
    // 使用原子操作递减，保证线程安全
    // 返回值：
    // - 0：引用计数归零，可以回收
    // - >0：仍有其他订阅者持有此 chunk
    // - RELEASE_REF_ALREADY_ZERO：已经归零（重复释放）
    uint32_t newCount = chunkHeader->releaseRef();

    // ===== 步骤 2：引用计数归零时回收 =====
    if (newCount == 0) {
        // 所有订阅者都已释放此 chunk，可以归还到空闲链表
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        pushFreeChunk(header, m_dataAddr, chunkHeader);
    }
    // newCount > 0：仍有其他订阅者持有，不回收
    // newCount == RELEASE_REF_ALREADY_ZERO：已经归零，不做操作
}

/**
 * @brief 检查是否有可用的数据
 *
 * 功能：检查订阅者队列中是否有待处理的数据块
 *
 * 实现原理：
 * - 调用队列的 empty() 方法
 * - 不弹出数据，仅检查队列状态
 *
 * 返回值：
 * - true：队列中有数据可接收
 * - false：队列为空或订阅者未注册
 *
 * 使用场景：
 * - 轮询模式：定期检查是否有新数据，避免阻塞
 * - 非阻塞等待：结合 receive() 实现"有数据就处理，无数据就跳过"
 * - 性能优化：在调用 wait() 前先检查，避免不必要的阻塞
 *
 * 注意事项：
 * - 仅检查队列状态，不保证数据有效性
 * - 返回 true 后，receive() 可能仍失败（其他线程抢先取出）
 * - 多线程环境下，返回结果可能立即失效
 *
 * 竞态分析：
 * - 如果在多线程中使用，hasData() 和 receive() 之间可能有其他线程操作
 * - 建议在单线程中调用，或使用锁保护
 *
 * @return true 表示有数据可用，false 表示无数据或无效状态
 *
 * @note 非阻塞方法，立即返回
 * @note 建议在单线程中使用，多线程环境下需要额外同步
 *
 * 使用示例：
 * @code
 * // 轮询模式
 * while (running) {
 *     if (subscriber.hasData()) {
 *         ChunkHeader* chunk = nullptr;
 *         if (subscriber.receive(chunk)) {
 *             Sample<T> sample(chunk);
 *             // 处理数据...
 *         }
 *     }
 *     usleep(1000);  // 1ms 间隔
 * }
 *
 * // 非阻塞模式
 * ChunkHeader* chunk = nullptr;
 * if (subscriber.hasData() && subscriber.receive(chunk)) {
 *     Sample<T> sample(chunk);
 *     // 处理数据...
 * }
 * @endcode
 */
template <typename T>
bool Subscriber<T>::hasData() const noexcept {
    // 检查订阅者状态
    if (m_index == INVALID_INDEX || !m_managementAddr) {
        return false;
    }

    // 获取订阅者端口指针
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    const auto& port = header->m_subscriberPorts[m_index];

    // 检查队列是否为空
    // !empty() 表示队列中有数据
    return !port.m_queue.empty();
}

} // namespace iox

#endif // LIGHT_ICEORYX_SUBSCRIBER_INL

