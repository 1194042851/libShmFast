#include "light_iceoryx/shm_manager.hpp"
#include <iostream>
#include <cstring>
#include <cerrno>
#include <system_error>
#include <array>
#include <sys/stat.h>

namespace iox {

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

void ShmManager::freeChunk(ChunkHeader* chunkHeader) noexcept {
    if (!chunkHeader) {
        return;
    }

    addToFreeList(chunkHeader);
}

void ShmManager::addToFreeList(ChunkHeader* chunk) noexcept {
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    pushFreeChunk(header, m_dataAddr, chunk);
}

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

void ShmManager::unregisterSubscriber(Index index) noexcept {
    if (index >= MAX_SUBSCRIBER_COUNT) {
        return;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    header->m_subscriberPorts[index].m_active.store(0u, std::memory_order_release);
}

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
