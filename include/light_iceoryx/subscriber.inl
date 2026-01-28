#ifndef LIGHT_ICEORYX_SUBSCRIBER_INL
#define LIGHT_ICEORYX_SUBSCRIBER_INL

#include "light_iceoryx/subscriber.hpp"
#include <iostream>
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <sys/stat.h>

namespace iox {

template <typename T>
Subscriber<T>::Subscriber(const std::string& serviceName) noexcept
    : m_serviceName(serviceName) {

    // 生成共享内存名称
    m_managementShmName = "/iox_m_" + serviceName;
    m_dataShmName = "/iox_d_" + serviceName;

    // 打开管理区共享内存
    m_managementFd = shm_open(m_managementShmName.c_str(), O_RDWR, 0666);
    if (m_managementFd < 0) {
        std::cerr << "Subscriber: Failed to open management shm: " << strerror(errno) << std::endl;
        return;
    }

    // 映射管理区
    m_managementAddr = mmap(nullptr, sizeof(ShmManagerHeader), PROT_READ | PROT_WRITE, MAP_SHARED, m_managementFd, 0);
    if (m_managementAddr == MAP_FAILED) {
        std::cerr << "Subscriber: Failed to mmap management shm: " << strerror(errno) << std::endl;
        close(m_managementFd);
        m_managementFd = -1;
        return;
    }

    // 打开数据区共享内存
    m_dataFd = shm_open(m_dataShmName.c_str(), O_RDWR, 0666);
    if (m_dataFd < 0) {
        std::cerr << "Subscriber: Failed to open data shm: " << strerror(errno) << std::endl;
        // 【修复】清理管理区资源
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    // 获取数据区大小
    struct stat st;
    if (fstat(m_dataFd, &st) < 0) {
        std::cerr << "Subscriber: Failed to get data shm size: " << strerror(errno) << std::endl;
        // 【修复】清理已分配资源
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

    // 映射数据区
    m_dataAddr = mmap(nullptr, dataSize, PROT_READ | PROT_WRITE, MAP_SHARED, m_dataFd, 0);
    if (m_dataAddr == MAP_FAILED) {
        std::cerr << "Subscriber: Failed to mmap data shm: " << strerror(errno) << std::endl;
        // 【修复】清理已分配资源
        close(m_dataFd);
        m_dataFd = -1;
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
        close(m_managementFd);
        m_managementAddr = nullptr;
        m_managementFd = -1;
        return;
    }

    // 注册订阅者
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);

    // 等待创建者完成管理区头部初始化
    // 避免与仍在初始化信号量的创建者发生竞态
    const int maxWaitMs = 5000; // 5s
    int waited = 0;
    while (!header->m_initialized.load(std::memory_order_acquire) && waited < maxWaitMs) {
        ::usleep(1000); // 1ms
        waited += 1;
    }
    if (!header->m_initialized.load(std::memory_order_acquire)) {
        std::cerr << "Subscriber: timeout waiting for management header initialization" << std::endl;
        // 仍继续执行，但后续操作可能失败
    }

    // 严格校验：必须使用创建者记录的 chunk 大小
    uint64_t creatorChunkSize = header->m_chunkSize.load(std::memory_order_acquire);
    if (creatorChunkSize == 0 || m_dataSize < creatorChunkSize) {
        std::cerr << "Subscriber: invalid chunkSize from creator: " << creatorChunkSize << std::endl;
        // 【修复】校验失败时清理已分配资源，避免析构时 processCount 错误递减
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

    // 仅附着模式：此处不做全局初始化
    header->m_processCount.fetch_add(1, std::memory_order_acq_rel);

    for (Index i = 0; i < MAX_SUBSCRIBER_COUNT; ++i) {
        uint32_t expected = 0;
        if (header->m_subscriberPorts[i].m_active.compare_exchange_strong(
                expected, 1u, std::memory_order_acq_rel)) {
            header->m_subscriberPorts[i].m_index = i;
            m_index = i;
            break;
        }
    }

    if (m_index == INVALID_INDEX) {
        std::cerr << "Failed to register subscriber: no free slots" << std::endl;
    }

    std::cout << "Subscriber connected to service: " << serviceName << std::endl;
}

template <typename T>
Subscriber<T>::~Subscriber() noexcept {
    if (m_lastChunk) {
        release(m_lastChunk);
        m_lastChunk = nullptr;
    }
    if (m_index != INVALID_INDEX && m_managementAddr) {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        // 析构前清空自身队列，避免悬挂引用
        RelativePointer ptr;
        auto& port = header->m_subscriberPorts[m_index];
        while (port.m_queue.tryPop(ptr)) {
            void* bases[2] = {m_managementAddr, m_dataAddr};
            ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(reinterpret_cast<void* const*>(bases));
            if (chunk) {
                // 【修复】检查返回值，只有真正递减到0才回收
                uint32_t newCount = chunk->releaseRef();
                if (newCount == 0) {
                    pushFreeChunk(header, m_dataAddr, chunk);
                }
                // newCount == RELEASE_REF_ALREADY_ZERO 时不做任何操作（已经是0）
            }
        }
        header->m_subscriberPorts[m_index].m_active.store(0u, std::memory_order_release);
        std::cout << "Subscriber unregistered: " << m_index << std::endl;
    }

    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        if (header->m_processCount.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            header->m_conditionVariable.destroy();
        }
    }

    if (m_dataAddr && m_dataAddr != MAP_FAILED) {
        // 获取数据区大小
        struct stat st;
        if (fstat(m_dataFd, &st) == 0) {
            munmap(m_dataAddr, st.st_size);
        }
    }
    if (m_dataFd >= 0) {
        close(m_dataFd);
    }

    if (m_managementAddr && m_managementAddr != MAP_FAILED) {
        munmap(m_managementAddr, sizeof(ShmManagerHeader));
    }
    if (m_managementFd >= 0) {
        close(m_managementFd);
    }

    std::cout << "Subscriber disconnected" << std::endl;
}

template <typename T>
bool Subscriber<T>::wait(int timeoutMs) noexcept {
    if (m_index == INVALID_INDEX || !m_managementAddr) {
        return false;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    ConditionVariableData* condVar = &header->m_conditionVariable;

    return condVar->waitFor(m_index, timeoutMs);
}

template <typename T>
bool Subscriber<T>::receive(ChunkHeader*& chunkHeader) noexcept {
    if (m_index == INVALID_INDEX || !m_managementAddr || !m_dataAddr) {
        return false;
    }

    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    auto& port = header->m_subscriberPorts[m_index];

    RelativePointer ptr;
    if (!port.m_queue.tryPop(ptr)) {
        return false;
    }

    // 解出绝对地址，使用订阅者本地基址
    void* bases[2] = {m_managementAddr, m_dataAddr};
    ChunkHeader* chunk = ptr.toAbsolute<ChunkHeader>(reinterpret_cast<void* const*>(bases));
    if (!chunk) {
        return false;
    }

    // 自动释放上一条未释放的样本，限制在手数量为 1
    if (m_lastChunk) {
        release(m_lastChunk);
        m_lastChunk = nullptr;
    }

    chunkHeader = chunk;
    m_lastChunk = chunk;
    m_lastSequenceNumber = chunk->sequence_number;
    return true;
}

template <typename T>
void Subscriber<T>::release(ChunkHeader* chunkHeader) noexcept {
    if (!chunkHeader) {
        return;
    }

    if (chunkHeader == m_lastChunk) {
        m_lastChunk = nullptr;
    }

    // 【修复】使用 uint32_t 接收返回值，只有真正递减到0才回收
    uint32_t newCount = chunkHeader->releaseRef();
    if (newCount == 0) {
        // 所有订阅者已释放，归还内存池
        ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
        pushFreeChunk(header, m_dataAddr, chunkHeader);
    }
}

template <typename T>
bool Subscriber<T>::hasData() const noexcept {
    if (m_index == INVALID_INDEX || !m_managementAddr) {
        return false;
    }
    ShmManagerHeader* header = reinterpret_cast<ShmManagerHeader*>(m_managementAddr);
    const auto& port = header->m_subscriberPorts[m_index];
    return !port.m_queue.empty();
}

} // namespace iox

#endif // LIGHT_ICEORYX_SUBSCRIBER_INL
