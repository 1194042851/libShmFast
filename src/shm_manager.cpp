/**
 * @file shm_manager.cpp
 * @brief 共享内存管理器实现
 *
 * 本文件实现了 ShmManager 类，负责共享内存的创建、映射、chunk 池管理和订阅者管理。
 *
 * 核心功能：
 * 1. 共享内存管理：
 *    - 创建管理区和数据区共享内存（/iox_m_*, /iox_d_*）
 *    - 支持首次创建和后续 attach 两种模式
 *    - 使用 mmap 映射到进程地址空间
 *    - 管理进程计数，最后一个进程负责销毁
 *
 * 2. Chunk 池管理：
 *    - initChunkPool(): 初始化 chunk 池，构建空闲链表
 *    - allocateChunk(): 从空闲链表分配 chunk
 *    - freeChunk(): 回收 chunk 到空闲链表
 *    - 使用 CAS 无锁栈实现线程安全
 *
 * 3. 订阅者管理：
 *    - registerSubscriber(): 注册新订阅者（CAS 分配索引）
 *    - unregisterSubscriber(): 注销订阅者
 *
 * 4. 数据分发：
 *    - dispatchChunk(): 将 chunk 分发给所有活跃订阅者
 *    - 增加引用计数
 *    - 推入订阅者队列
 *    - 通知订阅者
 *    - 处理队列满（丢旧推新策略）
 *
 * 5. 通知机制：
 *    - notifySubscriber(): 通知单个订阅者
 *    - waitForNotification(): 等待通知
 *
 * 首次创建 vs Attach：
 * - 首次创建（第一个 ShmManager）：
 *   - shm_open(O_CREAT | O_EXCL) 成功
 *   - ftruncate 设置大小
 *   - 初始化 ShmManagerHeader
 *   - 初始化条件变量
 *   - 初始化 chunk 池
 *   - 设置 m_initialized = true
 *   - 设置 m_processCount = 1
 *
 * - 后续 Attach（其他 ShmManager 或 Subscriber）：
 *   - shm_open(无 O_CREAT)
 *   - mmap 映射
 *   - 等待 m_initialized == true（最多 5s）
 *   - 验证 m_chunkSize 匹配
 *   - 增加 m_processCount
 *
 * 线程安全性：
 * - 所有公共方法都是线程安全的
 * - 使用原子操作和 CAS 无锁算法
 * - 支持多发布者、多订阅者并发访问
 *
 * 错误处理：
 * - 共享内存创建失败：打印错误，设置 m_ready=false
 * - mmap 失败：清理已分配资源，m_ready=false
 * - chunkSize 不匹配：拒绝 attach，清理资源
 * - chunk 池耗尽：allocateChunk() 返回 nullptr
 *
 * 资源管理：
 * - RAII 设计：构造函数创建，析构函数清理
 * - 进程计数确保最后一个进程销毁资源
 * - 共享内存自动 unlink
 */
#include "light_iceoryx/shm_manager.hpp"
#include <iostream>
#include <cstring>
#include <cerrno>
#include <system_error>
#include <array>
#include <sys/stat.h>

namespace iox {

/**
 * @brief ShmManager 构造函数
 *
 * 创建或 attach 到共享内存，初始化 chunk 池和订阅者管理。
 *
 * @param serviceName 服务名称（用于生成共享内存名称）
 * @param dataSize 数据区大小（字节）
 * @param chunkSize 单个 chunk 大小（包含头部），0 表示使用默认值
 *
 * 实现流程：
 * 1. 初始化参数：
 *    - 设置 m_chunkSize（如果为 0，使用 DEFAULT_CHUNK_SIZE）
 *    - 检查 chunkSize >= MIN_CHUNK_SIZE
 *    - 生成共享内存名称
 *
 * 2. 创建/打开管理区共享内存：
 *    - 尝试 O_CREAT | O_EXCL（首次创建）
 *    - 如果 EEXIST，重新打开（attach 场景）
 *    - ftruncate 设置大小（仅首次创建）
 *    - mmap 映射
 *
 * 3. 初始化管理区头部：
 *    - 首次创建：new (header) ShmManagerHeader()，初始化所有字段
 *    - 首次创建：调用 init() 初始化条件变量
 *    - 首次创建：设置 m_initialized = true, m_processCount = 1
 *    - Attach：等待 m_initialized == true（最多 5s）
 *    - Attach：增加 m_processCount
 *    - 恢复场景：如果未初始化，CAS 争抢初始化权
 *
 * 4. 验证 chunkSize 一致性：
 *    - 检查 existingChunkSize 与 m_chunkSize 是否匹配
 *    - 不匹配则拒绝 attach，清理资源
 *
 * 5. 创建/打开数据区共享内存：
 *    - 尝试 O_CREAT | O_EXCL（首次创建）
 *    - 如果 EEXIST，重新打开（attach 场景）
 *    - ftruncate 设置大小（仅首次创建）
 *    - Attach：使用 fstat 获取实际大小
 *    - mmap 映射
 *
 * 6. 初始化 chunk 池：
 *    - 首次创建：调用 initChunkPool()
 *    - 失败则清理所有资源
 *    - 恢复场景：如果 totalChunkCount == 0，CAS 争抢初始化权
 *    - 等待初始化完成（最多 5s）
 *
 * 7. 设置 m_ready = true
 *
 * 错误处理：
 * - chunkSize 太小：打印错误，直接返回
 * - shm_open 失败：打印错误，直接返回
 * - ftruncate 失败：关闭 fd，unlink，返回
 * - mmap 失败：关闭 fd，unlink，munmap，返回
 * - chunkSize 不匹配：递减 processCount，munmap，close，返回
 * - initChunkPool 失败：清理所有资源（管理区 + 数据区），返回
 *
 * 竞态处理：
 * - 首次创建 vs Attach：使用 O_CREAT | O_EXCL 区分
 * - 多进程同时 attach：等待 m_initialized
 * - 恢复场景初始化：CAS 争抢初始化权
 * - 进程计数：使用 fetch_add/fetch_sub
 */
ShmManager::ShmManager(const std::string& serviceName, size_t dataSize, size_t chunkSize) noexcept
    : m_serviceName(serviceName), m_dataSize(dataSize) {
    m_ready = false;

    if (chunkSize > 0) {
        m_chunkSize = chunkSize;
    } else {
        m_chunkSize = DEFAULT_CHUNK_SIZE;
    }

    // 【修复】提前检查 chunkSize 有效性，防止后续下溢
    if (m_chunkSize < MIN_CHUNK_SIZE) {
        std::cerr << "ShmManager: chunkSize too small, minimum is "
                  << MIN_CHUNK_SIZE << " (sizeof(ChunkHeader)=" << sizeof(ChunkHeader)
                  << "), got " << m_chunkSize << std::endl;
        return;  // m_ready 保持 false
    }

    // 生成共享内存名称
    m_managementShmName = "/iox_m_" + serviceName;
    m_dataShmName = "/iox_d_" + serviceName;

    bool managementCreated = false;

    // 尝试创建管理区共享内存，如已存在则仅打开
    m_managementFd = shm_open(m_managementShmName.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
    if (m_managementFd < 0 && errno == EEXIST) {
        m_managementFd = shm_open(m_managementShmName.c_str(), O_RDWR, 0666);
    } else if (m_managementFd >= 0) {
        managementCreated = true;
    }

    if (m_managementFd < 0) {
        std::cerr << "Failed to open management shm: " << strerror(errno) << std::endl;
        return;
    }

    if (managementCreated) {
        if (ftruncate(m_managementFd, m_managementSize) < 0) {
            std::cerr << "Failed to set management shm size: " << strerror(errno) << std::endl;
            close(m_managementFd);
            shm_unlink(m_managementShmName.c_str());
            m_managementFd = -1;
            return;
        }
    }

    // 映射管理区
    m_managementAddr = mmap(nullptr, m_managementSize, PROT_READ | PROT_WRITE, MAP_SHARED, m_managementFd, 0);
    if (m_managementAddr == MAP_FAILED) {
        std::cerr << "Failed to mmap management shm: " << strerror(errno) << std::endl;
        close(m_managementFd);
        shm_unlink(m_managementShmName.c_str());
        m_managementFd = -1;
        m_managementAddr = nullptr;
        return;
    }

    // 初始化管理区头部，处理首次创建或恢复初始化场景
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    std::cout << "ShmManager: managementCreated=" << managementCreated
              << " prior_initialized=" << header->m_initialized.load(std::memory_order_acquire)
              << " processCount=" << header->m_processCount.load(std::memory_order_acquire)
              << std::endl;

    if (managementCreated) {
        // 首次创建者初始化头部与条件变量
        new (header) ShmManagerHeader();
        std::strncpy(header->m_serviceName, serviceName.c_str(), MAX_SERVICE_NAME_LENGTH - 1);
        header->m_serviceName[MAX_SERVICE_NAME_LENGTH - 1] = '\0';

        // 初始化条件变量并标记已初始化
        header->m_conditionVariable.init();
        header->m_processCount.store(1, std::memory_order_release);
        header->m_initialized.store(true, std::memory_order_release);
    } else {
        // 已存在段若未初始化，尝试安全初始化
        bool prior = header->m_initialized.load(std::memory_order_acquire);
        if (!prior) {
            bool expected = false;
            // 争抢初始化权
            if (header->m_initialized.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
                // 重新初始化头部，修复异常状态
                new (header) ShmManagerHeader();
                std::strncpy(header->m_serviceName, serviceName.c_str(), MAX_SERVICE_NAME_LENGTH - 1);
                header->m_serviceName[MAX_SERVICE_NAME_LENGTH - 1] = '\0';
                header->m_conditionVariable.init();
                header->m_processCount.store(1, std::memory_order_release);
                header->m_initialized.store(true, std::memory_order_release);
                std::cout << "ShmManager: recovered and initialized existing management segment" << std::endl;
            } else {
                // 其他进程正在初始化，等待完成
                int waited = 0;
                while (!header->m_initialized.load(std::memory_order_acquire) && waited < 5000) {
                    ::usleep(1000);
                    ++waited;
                }
                if (!header->m_initialized.load(std::memory_order_acquire)) {
                    std::cerr << "ShmManager: timeout waiting for other initializer" << std::endl;
                }
                header->m_processCount.fetch_add(1, std::memory_order_acq_rel);
            }
        } else {
            // 常规附着
            header->m_processCount.fetch_add(1, std::memory_order_acq_rel);
        }
    }

    uint64_t existingChunkSize = header->m_chunkSize.load(std::memory_order_acquire);
    if (existingChunkSize == 0) {
        header->m_chunkSize.store(m_chunkSize, std::memory_order_release);
    } else if (existingChunkSize != m_chunkSize) {
        std::cerr << "ShmManager: chunkSize mismatch, existing=" << existingChunkSize
                  << " local=" << m_chunkSize << std::endl;
        // 严格拒绝：避免不同 chunkSize 读写同一数据区导致错位/越界
        header->m_processCount.fetch_sub(1, std::memory_order_acq_rel);
        munmap(m_managementAddr, m_managementSize);
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    // 【修复】跨进程 attach 时检查已有段的 chunkSize 是否有效
    // 防止 attach 到被损坏的段（可能由之前的错误参数创建）
    uint64_t finalChunkSize = header->m_chunkSize.load(std::memory_order_acquire);
    if (finalChunkSize < MIN_CHUNK_SIZE) {
        std::cerr << "ShmManager: existing segment has invalid chunkSize=" << finalChunkSize
                  << ", minimum is " << MIN_CHUNK_SIZE << std::endl;
        header->m_processCount.fetch_sub(1, std::memory_order_acq_rel);
        munmap(m_managementAddr, m_managementSize);
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    bool dataCreated = false;
    m_dataFd = shm_open(m_dataShmName.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
    if (m_dataFd < 0 && errno == EEXIST) {
        m_dataFd = shm_open(m_dataShmName.c_str(), O_RDWR, 0666);
    } else if (m_dataFd >= 0) {
        dataCreated = true;
    }

    if (m_dataFd < 0) {
        std::cerr << "Failed to open data shm: " << strerror(errno) << std::endl;
        return;
    }

    if (dataCreated) {
        if (ftruncate(m_dataFd, m_dataSize) < 0) {
            std::cerr << "Failed to set data shm size: " << strerror(errno) << std::endl;
            close(m_dataFd);
            shm_unlink(m_dataShmName.c_str());
            m_dataFd = -1;
            return;
        }
    } else {
        struct stat st;
        if (fstat(m_dataFd, &st) == 0) {
            m_dataSize = st.st_size;
        }
    }

    // 映射数据区
    m_dataAddr = mmap(nullptr, m_dataSize, PROT_READ | PROT_WRITE, MAP_SHARED, m_dataFd, 0);
    if (m_dataAddr == MAP_FAILED) {
        std::cerr << "Failed to mmap data shm: " << strerror(errno) << std::endl;
        close(m_dataFd);
        shm_unlink(m_dataShmName.c_str());
        m_dataFd = -1;
        m_dataAddr = nullptr;
        return;
    }

    // 初始化 chunk 池（首次创建或恢复时）
    // 【修复】initChunkPool 返回 bool，失败时清理并返回
    if (dataCreated) {
        if (!initChunkPool()) {
            // 初始化失败，清理已创建的数据区
            std::cerr << "ShmManager: initChunkPool failed, cleaning up" << std::endl;
            munmap(m_dataAddr, m_dataSize);
            close(m_dataFd);
            shm_unlink(m_dataShmName.c_str());
            m_dataAddr = nullptr;
            m_dataFd = -1;
            // 也清理管理区
            header->m_processCount.fetch_sub(1, std::memory_order_acq_rel);
            munmap(m_managementAddr, m_managementSize);
            close(m_managementFd);
            // 【修复】仅当管理区由本进程创建时才 unlink，避免影响其他进程
            if (managementCreated) {
                shm_unlink(m_managementShmName.c_str());
            }
            m_managementAddr = nullptr;
            m_managementFd = -1;
            return;
        }
    } else {
        // 如果总 chunk 数为 0，尝试初始化数据区（恢复场景）
        uint32_t total = header->m_totalChunkCount.load(std::memory_order_acquire);
        if (total == 0) {
            uint32_t expected = 0;
            if (header->m_totalChunkCount.compare_exchange_strong(expected, 1u, std::memory_order_acq_rel)) {
                // 抢到初始化权，进行数据区初始化
                if (!initChunkPool()) {
                    // 初始化失败，回滚 CAS 标记
                    header->m_totalChunkCount.store(0, std::memory_order_release);
                    std::cerr << "ShmManager: initChunkPool failed in recovery" << std::endl;
                    munmap(m_dataAddr, m_dataSize);
                    close(m_dataFd);
                    m_dataAddr = nullptr;
                    m_dataFd = -1;
                    header->m_processCount.fetch_sub(1, std::memory_order_acq_rel);
                    munmap(m_managementAddr, m_managementSize);
                    close(m_managementFd);
                    m_managementAddr = nullptr;
                    m_managementFd = -1;
                    return;
                }
            } else {
                // 等待初始化完成
                int waited = 0;
                while (header->m_totalChunkCount.load(std::memory_order_acquire) <= 1 && waited < 5000) {
                    ::usleep(1000);
                    ++waited;
                }
                if (header->m_totalChunkCount.load(std::memory_order_acquire) <= 1) {
                    std::cerr << "ShmManager: timeout waiting for data area initialization" << std::endl;
                    // 超时也视为失败
                    munmap(m_dataAddr, m_dataSize);
                    close(m_dataFd);
                    m_dataAddr = nullptr;
                    m_dataFd = -1;
                    header->m_processCount.fetch_sub(1, std::memory_order_acq_rel);
                    munmap(m_managementAddr, m_managementSize);
                    close(m_managementFd);
                    m_managementAddr = nullptr;
                    m_managementFd = -1;
                    return;
                }
            }
        }
    }

    // 【修复】只有所有初始化都成功才设置 m_ready = true
    m_ready = true;
    std::cout << "ShmManager created successfully for service: " << serviceName << std::endl;
}

/**
 * @brief ShmManager 析构函数
 *
 * 销毁 ShmManager，清理共享内存资源。如果是最后一个进程，则销毁共享内存。
 *
 * 实现流程：
 * 1. 递减进程计数：
 *    - m_processCount.fetch_sub(1)
 *    - 如果原值为 1（最后一个进程），设置 shouldDestroy = true
 *
 * 2. 如果是最后一个进程：
 *    - 调用 m_conditionVariable.destroy()
 *
 * 3. 清理映射和文件描述符：
 *    - munmap(m_dataAddr)
 *    - munmap(m_managementAddr)
 *    - close(m_dataFd)
 *    - close(m_managementFd)
 *
 * 4. 如果是最后一个进程：
 *    - shm_unlink(m_managementShmName)
 *    - shm_unlink(m_dataShmName)
 *
 * 销毁时机：
 * - m_processCount == 1 → 递减后为 0，执行销毁
 * - m_processCount > 1 → 递减但不销毁
 *
 * 线程安全性：
 * - 多个进程同时析构是安全的
 * - 只有一个进程会真正执行销毁（CAS）
 *
 * 注意事项：
 * - 应确保所有已分配 chunk 已释放
 * - 订阅者应在析构前清空队列
 * - 销毁后，其他进程无法 attach
 */
ShmManager::~ShmManager() noexcept {
    bool shouldDestroy = false;
    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        if (header->m_processCount.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            shouldDestroy = true;
        }
        if (shouldDestroy) {
            header->m_conditionVariable.destroy();
        }
    }

    if (m_dataAddr && m_dataAddr != MAP_FAILED) {
        munmap(m_dataAddr, m_dataSize);
    }
    if (m_dataFd >= 0) {
        close(m_dataFd);
    }

    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        munmap(m_managementAddr, m_managementSize);
    }
    if (m_managementFd >= 0) {
        close(m_managementFd);
    }

    if (shouldDestroy) {
        shm_unlink(m_managementShmName.c_str());
        shm_unlink(m_dataShmName.c_str());
    }

    std::cout << "ShmManager destroyed" << std::endl;
}

/**
 * @brief 初始化 chunk 池（构建空闲链表）
 *
 * 首次创建共享内存时调用，将数据区划分为多个 chunk 并构建空闲链表。
 *
 * @return true: 成功，false: 失败
 *
 * 实现步骤：
 * 1. 防御性检查：
 *    - chunkSize >= MIN_CHUNK_SIZE
 *    - chunkSize != 0
 *    - dataSize >= chunkSize
 *
 * 2. 计算 chunk 数量：
 *    - chunkCount = dataSize / chunkSize
 *    - 确保 chunkCount >= 1
 *
 * 3. 计算每个 chunk 的地址：
 *    - dataStart = m_dataAddr
 *    - firstChunk = dataStart
 *
 * 4. 计算 payload 大小：
 *    - payloadSize = chunkSize - sizeof(ChunkHeader)
 *    - 确保 chunkSize >= MIN_CHUNK_SIZE，减法安全
 *
 * 5. 遍历所有 chunk：
 *    - 初始化 chunk（init()）
 *    - 设置 m_userPayloadSize = payloadSize
 *    - 计算下一个 chunk 的地址：nextChunkPtr = currentChunk + chunkSize
 *    - 设置 m_nextChunk 指向下一个 chunk（相对指针）
 *    - 最后一个 chunk 的 m_nextChunk = nullptr（链表终止）
 *
 * 6. 设置空闲链表头：
 *    - m_freeChunkHead.set(SEGMENT_ID_DATA, 0)
 *    - m_totalChunkCount = chunkCount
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
 * - chunkCount 必须为正数
 */
bool ShmManager::initChunkPool() noexcept {
    // 【修复】防御性检查：确保 chunkSize 足够大，防止下溢
    if (m_chunkSize < MIN_CHUNK_SIZE) {
        std::cerr << "initChunkPool: chunkSize too small, minimum is "
                  << MIN_CHUNK_SIZE << ", got " << m_chunkSize << std::endl;
        return false;
    }

    // 配置异常：块大小为 0 或数据区不足 1 个块
    if (m_chunkSize == 0 || m_dataSize < m_chunkSize) {
        std::cerr << "initChunkPool: invalid chunk size or data size" << std::endl;
        return false;
    }

    const size_t chunkCount = m_dataSize / m_chunkSize;
    if (chunkCount == 0) {
        std::cerr << "initChunkPool: no chunks can be created" << std::endl;
        return false;
    }

    uint8_t* dataStart = reinterpret_cast<uint8_t*>(m_dataAddr);
    ChunkHeader* firstChunk = reinterpret_cast<ChunkHeader*>(dataStart);
    ChunkHeader* currentChunk = firstChunk;

    // 此时 m_chunkSize >= MIN_CHUNK_SIZE > sizeof(ChunkHeader)，减法安全
    const size_t payloadSize = m_chunkSize - sizeof(ChunkHeader);

    for (size_t i = 0; i < chunkCount; ++i) {
        // 初始化 chunk
        currentChunk->init(m_chunkSize, payloadSize);

        // 计算下一个 chunk 的偏移
        uint8_t* nextChunkPtr = reinterpret_cast<uint8_t*>(currentChunk) + m_chunkSize;
        if (i == chunkCount - 1) {
            // 最后一个 chunk 不指向任何有效位置，链表终止
            currentChunk->m_nextChunk.reset();
        } else {
            uint64_t nextOffset = nextChunkPtr - dataStart;
            currentChunk->m_nextChunk.set(SEGMENT_ID_DATA, static_cast<Offset>(nextOffset));
        }

        currentChunk = reinterpret_cast<ChunkHeader*>(nextChunkPtr);
    }

    // 设置空闲链表头指向第一个 chunk
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    header->m_freeChunkHead.set(SEGMENT_ID_DATA, 0);
    header->m_totalChunkCount.store(static_cast<uint32_t>(chunkCount), std::memory_order_release);

    std::cout << "Initialized chunk pool with " << chunkCount << " chunks of size " << m_chunkSize << std::endl;
    return true;
}

/**
 * @brief 分配一个 chunk
 *
 * 从空闲链表中分配一个 chunk，用于存储发布者数据。
 *
 * @param size 用户数据大小（不包括 ChunkHeader）
 * @return ChunkHeader 指针（成功），nullptr（失败）
 *
 * 实现步骤：
 * 1. 检查是否就绪：
 *    - m_ready == true
 *    - m_managementAddr 有效
 *    - m_dataAddr 有效
 *
 * 2. 检查 chunkSize 有效性（防御性）：
 *    - chunkSize >= sizeof(ChunkHeader)
 *
 * 3. 验证请求大小：
 *    - 检查 size + sizeof(ChunkHeader) 是否会溢出
 *    - 检查 size + sizeof(ChunkHeader) <= chunkSize
 *
 * 4. 从空闲链表弹出 chunk：
 *    - 调用 popFromFreeList()
 *    - 如果失败（链表空），返回 nullptr
 *
 * 5. 初始化 chunk：
 *    - markInUse(): 标记为使用中
 *    - m_userPayloadSize = size
 *    - sequence_number = 0（dispatch 时更新）
 *    - ref_count = 1（发布者持有）
 *
 * 失败条件：
 * - 未就绪（m_ready=false）
 * - 空闲链表空（池耗尽）
 * - 请求大小超过 chunk 容量
 * - 请求大小会导致溢出
 *
 * 线程安全性：
 * - 多个发布者可以同时调用
 * - popFromFreeList() 使用 CAS 无锁栈
 *
 * 使用示例：
 * @code
 * ChunkHeader* chunk = shm.allocateChunk(sizeof(MyData));
 * if (chunk) {
 *     MyData* data = reinterpret_cast<MyData*>(chunk->payload());
 *     data->value = 42;
 *     shm.dispatchChunk(chunk);
 * } else {
 *     // 池耗尽，丢弃此消息
 * }
 * @endcode
 */
ChunkHeader* ShmManager::allocateChunk(size_t size) noexcept {
    if (!m_ready || !m_managementAddr || !m_dataAddr) {
        return nullptr;
    }

    // 【修复】使用安全的比较方式，避免下溢
    // 方案：先检查 chunkSize 是否足够（防御性），再用加法比较避免减法下溢
    // 同时检查加法溢出（虽然实际中不太可能发生）
    if (m_chunkSize < sizeof(ChunkHeader)) {
        // 防御性检查：如果 m_ready=true 但 chunkSize 无效，说明有 bug
        std::cerr << "allocateChunk: invalid chunkSize state" << std::endl;
        return nullptr;
    }

    // 使用加法比较：size + sizeof(ChunkHeader) > m_chunkSize
    // 先检查加法是否会溢出（size_t 最大值用 static_cast<size_t>(-1) 表示）
    constexpr size_t SIZE_T_MAX = static_cast<size_t>(-1);
    if (size > SIZE_T_MAX - sizeof(ChunkHeader)) {
        std::cerr << "Requested size too large (would overflow): " << size << std::endl;
        return nullptr;
    }

    if (size + sizeof(ChunkHeader) > m_chunkSize) {
        std::cerr << "Requested size too large: " << size
                  << ", max payload is " << (m_chunkSize - sizeof(ChunkHeader)) << std::endl;
        return nullptr;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    RelativePointer& freeHead = header->m_freeChunkHead;

    if (!freeHead.isValid()) {
        std::cerr << "No free chunks available" << std::endl;
        return nullptr;
    }

    // 从空闲链表取出一个 chunk
    ChunkHeader* chunk = popFromFreeList();
    if (!chunk) {
        std::cerr << "Failed to allocate chunk" << std::endl;
        return nullptr;
    }

    // 标记为使用中
    chunk->markInUse();
    chunk->m_userPayloadSize = size;

    // 序列号与引用计数在分发时设置
    chunk->sequence_number.store(0, std::memory_order_release);
    chunk->ref_count.store(1, std::memory_order_release); // 发布者持有 1 个引用

    return chunk;
}

/**
 * @brief 释放一个 chunk（直接回收，不经过订阅者）
 *
 * 将 chunk 直接回收到空闲链表，通常用于错误恢复场景。
 * 正常情况下应使用 dispatchChunk() 分发给订阅者。
 *
 * @param chunkHeader 要释放的 chunk 指针
 *
 * 实现：
 * - 调用 addToFreeList()
 * - addToFreeList() 调用 pushFreeChunk()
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
 * - pushFreeChunk() 使用 CAS 无锁栈
 */
void ShmManager::freeChunk(ChunkHeader* chunkHeader) noexcept {
    if (!chunkHeader) {
        return;
    }

    addToFreeList(chunkHeader);
}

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
void ShmManager::addToFreeList(ChunkHeader* chunk) noexcept {
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    pushFreeChunk(header, m_dataAddr, chunk);
}

/**
 * @brief 从空闲链表取出一个 chunk（无锁 CAS）
 *
 * 使用 CAS 原子操作从空闲链表弹出 chunk，实现无锁栈的 pop 操作。
 *
 * @return ChunkHeader 指针（成功），nullptr（链表空）
 *
 * 实现原理（CAS 循环）：
 * 1. 加载当前链表头：head = m_freeChunkHead.load()
 * 2. 检查 head 有效性（isValid()）
 * 3. 计算地址：chunk = dataStart + head.offset
 * 4. 读取 next：next = chunk->m_nextChunk
 * 5. CAS 尝试弹出：
 *    - compare_exchange_strong(head, next.bumped())
 *    - 成功：返回 chunk
 *    - 失败：重试（其他线程修改了 head）
 *
 * ABA 问题预防：
 * - 使用 bumped() 增加版本号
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
 * - 链表空（m_freeChunkHead.invalid()）
 *
 * 线程安全性：
 * - 多个发布者可以同时调用
 * - 与 pushFreeChunk() 配合实现无锁栈
 */
ChunkHeader* ShmManager::popFromFreeList() noexcept {
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    RelativePointer* freeHead = &header->m_freeChunkHead;

    while (true) {
        RelativePointer head = freeHead->load(std::memory_order_acquire);
        if (!head.isValid()) {
            return nullptr;
        }

        uint8_t* dataStart = reinterpret_cast<uint8_t*>(m_dataAddr);
        Offset offset = head.getOffset();
        ChunkHeader* chunk = reinterpret_cast<ChunkHeader*>(dataStart + offset);
        RelativePointer next = chunk->m_nextChunk;

        if (freeHead->compare_exchange_strong(head, next.bumped(), std::memory_order_acq_rel)) {
            return chunk;
        }
    }
}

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
Index ShmManager::registerSubscriber() noexcept {
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);

    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        uint32_t expected = 0;
        if (header->m_subscriberPorts[i].m_active.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel)) {
            header->m_subscriberPorts[i].m_index = i;
            std::cout << "Subscriber registered with index: " << i << std::endl;
            return i;
        }
    }

    std::cerr << "Failed to register subscriber: no free slots" << std::endl;
    return INVALID_INDEX;
}

/**
 * @brief 分发 chunk 到所有订阅者
 *
 * 将 chunk 复制引用给所有活跃订阅者，并通知他们。
 *
 * @param chunk 要分发的 chunk 指针
 * @return true: 至少一个订阅者收到数据，false: 无订阅者或失败
 *
 * 实现流程：
 * 1. 检查有效性：
 *    - m_ready == true
 *    - m_managementAddr 有效
 *    - m_dataAddr 有效
 *    - chunk 非空
 *
 * 2. 计算偏移和序列号：
 *    - offset = chunk - dataBase
 *    - seq = m_globalSequenceNumber.fetch_add(1)
 *    - chunk->sequence_number = seq
 *
 * 3. 统计活跃订阅者：
 *    - 遍历 m_subscriberPorts[0..15]
 *    - 统计 m_active == 1 的端口数
 *
 * 4. 遍历所有订阅者端口：
 *    a. 检查 m_active == 1
 *    b. chunk->addRef() 增加引用计数
 *    c. 创建 RelativePointer(offset)
 *    d. 尝试 tryPush() 推入队列
 *    e. 如果队列满，调用 tryPushOrPopOldest()（丢弃最旧的）
 *       - 释放最旧的 chunk 引用（ref_count -= 1）
 *       - 如果 ref_count == 0，回收最旧的 chunk
 *    f. notifyOne() 通知订阅者
 *
 * 5. 如果无订阅者：
 *    - 释放发布者引用（ref_count -= 1）
 *    - 如果 ref_count == 0，回收 chunk
 *    - 返回 false
 *
 * 6. 释放发布者引用：
 *    - chunk->releaseRef()
 *    - 如果 ref_count == 0，回收 chunk
 *
 * 7. 返回是否发生溢出
 *
 * 引用计数管理：
 * - 初始：ref_count = 1（发布者）
 * - 分发：ref_count += N（N 个订阅者）
 * - 发布者释放：ref_count -= 1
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
bool ShmManager::dispatchChunk(ChunkHeader* chunk) noexcept {
    if (!m_ready || !m_managementAddr || !m_dataAddr || !chunk) {
        return false;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    auto& ports = header->m_subscriberPorts;

    uint8_t* dataBase = reinterpret_cast<uint8_t*>(m_dataAddr);
    Offset off = static_cast<Offset>(reinterpret_cast<uint8_t*>(chunk) - dataBase);

    uint32_t delivered = 0;
    bool overflow = false;

    // 分配新的序列号，通知前确保订阅者可读到
    uint64_t seq = header->m_globalSequenceNumber.fetch_add(1, std::memory_order_acq_rel);
    chunk->sequence_number.store(seq, std::memory_order_release);

    // 统计活跃订阅槽位（调试输出）
    uint32_t activeCount = 0;
    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        if (ports[i].m_active.load(std::memory_order_acquire) != 0) {
            ++activeCount;
        }
    }
    std::cout << "dispatchChunk: activeSlots=" << activeCount << std::endl;

    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        if (ports[i].m_active.load(std::memory_order_acquire) == 0) {
            continue;
        }
        RelativePointer ptr(SEGMENT_ID_DATA, off);
        // 先为该订阅者预留引用，确保通知前引用已就绪
        chunk->addRef();
        if (ports[i].m_queue.tryPush(ptr)) {
            ++delivered;
            header->m_conditionVariable.notifyOne(i);
        } else {
            // 丢弃最旧并释放其引用，再推送最新
            RelativePointer dropped;
            if (ports[i].m_queue.tryPushOrPopOldest(ptr, dropped)) {
                void* bases[2] = {m_managementAddr, m_dataAddr};
                ChunkHeader* droppedChunk = dropped.toAbsolute<ChunkHeader>(reinterpret_cast<void* const*>(bases));
                if (droppedChunk) {
                    // 【修复】使用 uint32_t 接收返回值
                    uint32_t newCount = droppedChunk->releaseRef();
                    if (newCount == 0) {
                        addToFreeList(droppedChunk);
                    }
                    // newCount == RELEASE_REF_ALREADY_ZERO 时不做任何操作
                }
                ++delivered;
                overflow = true;
                header->m_conditionVariable.notifyOne(i);
            } else {
                // 未入队，撤销本订阅者的引用
                // 【修复】使用 uint32_t 接收返回值
                uint32_t newCount = chunk->releaseRef();
                if (newCount == 0) {
                    addToFreeList(chunk);
                }
                overflow = true;
            }
        }
    }

    if (delivered == 0) {
        // 无订阅者接收，释放发布者引用并回收
        // 【修复】使用 uint32_t 接收返回值
        uint32_t refCount = chunk->releaseRef();
        if (refCount == 0) {
            addToFreeList(chunk);
        }
        return false;
    }

    // 发布者释放自己的引用
    // 【修复】使用 uint32_t 接收返回值
    uint32_t remaining = chunk->releaseRef();
    if (remaining == 0) {
        addToFreeList(chunk);
    }

    // overflow 表示有订阅者队列满
    return !overflow;
}

/**
 * @brief 注销订阅者
 *
 * 释放订阅者端口，标记为非活跃。
 *
 * @param index 订阅者索引（之前 registerSubscriber 返回的值）
 *
 * 实现：
 * - 设置 m_subscriberPorts[index].m_active = 0
 *
 * 使用场景：
 * - Subscriber 析构函数调用
 *
 * 注意事项：
 * - 注销前应清空队列并释放所有 chunk
 * - 注销后发布者不再向此端口推送数据
 *
 * 线程安全性：
 * - 线程安全，使用 store(memory_order_release)
 */
void ShmManager::unregisterSubscriber(Index index) noexcept {
    if (index >= MAX_SUBSCRIBER_COUNT) {
        return;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    header->m_subscriberPorts[index].m_active.store(0u, std::memory_order_release);
}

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
 *
 * 注意事项：
 * - index 必须在有效范围内
 */
void ShmManager::notifySubscriber(Index index) noexcept {
    if (index >= MAX_SUBSCRIBER_COUNT) {
        return;
    }

    if (index >= MAX_SUBSCRIBER_COUNT || !m_ready || !m_managementAddr) {
        return;
    }
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    header->m_conditionVariable.notifyOne(index);
}

/**
 * @brief 通知所有订阅者
 *
 * 唤醒所有等待的订阅者进程。
 *
 * 实现：
 * - 遍历所有 m_subscriberPorts[0..15]
 * - 对每个活跃端口调用 notifyOne()
 *
 * 使用场景：
 * - 广播通知（当前未使用）
 */
void ShmManager::notifyAllSubscribers() noexcept {
    if (!m_ready || !m_managementAddr) {
        return;
    }
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    // 主动向所有活跃订阅者 post，以匹配 per-subscriber wait
    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        if (header->m_subscriberPorts[i].m_active.load(std::memory_order_acquire) != 0) {
            header->m_conditionVariable.notifyOne(i);
        }
    }
}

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
 *
 * 注意事项：
 * - index 必须在有效范围内
 * - m_ready 必须为 true
 * - m_managementAddr 必须有效
 */
bool ShmManager::waitForNotification(Index index) noexcept {
    if (index >= MAX_SUBSCRIBER_COUNT) {
        return false;
    }

    if (index >= MAX_SUBSCRIBER_COUNT || !m_ready || !m_managementAddr) {
        return false;
    }
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    return header->m_conditionVariable.wait(index);
}

} // namespace iox
