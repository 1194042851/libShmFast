#ifndef LIGHT_ICEORYX_PUBLISHER_HPP
#define LIGHT_ICEORYX_PUBLISHER_HPP

#include "shm_manager.hpp"
#include "chunk_header.hpp"
#include <memory>

namespace iox {

/**
 * @brief SharedChunk - 共享 chunk 的智能指针
 *
 * 使用引用计数管理 chunk 生命周期。
 * 支持多个订阅者共享同一个 chunk（多订阅场景）。
 */
template <typename T>
class Sample;

class SharedChunk {
public:
    SharedChunk() noexcept
        : m_chunkHeader(nullptr), m_manager(nullptr) {}

    SharedChunk(ChunkHeader* chunk, ShmManager* manager) noexcept
        : m_chunkHeader(chunk), m_manager(manager) {}

    ~SharedChunk() noexcept {
        release();
    }

    // 禁止拷贝
    SharedChunk(const SharedChunk&) = delete;
    SharedChunk& operator=(const SharedChunk&) = delete;

    // 允许移动
    SharedChunk(SharedChunk&& other) noexcept
        : m_chunkHeader(other.m_chunkHeader), m_manager(other.m_manager) {
        other.m_chunkHeader = nullptr;
        other.m_manager = nullptr;
    }

    SharedChunk& operator=(SharedChunk&& other) noexcept {
        if (this != &other) {
            release();
            m_chunkHeader = other.m_chunkHeader;
            m_manager = other.m_manager;
            other.m_chunkHeader = nullptr;
            other.m_manager = nullptr;
        }
        return *this;
    }

    /**
     * @brief 获取 chunk 指针
     */
    ChunkHeader* get() const noexcept { return m_chunkHeader; }

    /**
     * @brief 获取用户 payload
     */
    void* getUserPayload() const noexcept {
        return m_chunkHeader ? m_chunkHeader->getUserPayload() : nullptr;
    }

    /**
     * @brief 检查是否有效
     */
    bool isValid() const noexcept { return m_chunkHeader != nullptr; }

    /**
     * @brief 获取引用计数
     */
    uint32_t getRefCount() const noexcept {
        return m_chunkHeader ? m_chunkHeader->getRefCount() : 0;
    }

    // 允许 Sample 访问私有成员
    template <typename U>
    friend class Sample;

private:
    void release() noexcept {
        if (m_chunkHeader && m_manager) {
            // 发布前的提前销毁：释放发布者自己的引用
            // 【修复】使用 uint32_t 接收返回值
            uint32_t newCount = m_chunkHeader->releaseRef();
            if (newCount == 0) {
                m_manager->freeChunk(m_chunkHeader);
            }
            // newCount == RELEASE_REF_ALREADY_ZERO 时不做任何操作
        }
        m_chunkHeader = nullptr;
        m_manager = nullptr;
    }

    ChunkHeader* m_chunkHeader;
    ShmManager* m_manager;
};

/**
 * @brief Sample - 样本封装
 *
 * RAII 设计：
 * - 构造时获取 chunk 所有权
 * - 析构时自动释放 chunk
 * - publish() 后 chunk 转移给队列
 */
template <typename T>
class Sample {
public:
    Sample() noexcept : m_chunk() {}

    Sample(SharedChunk chunk) noexcept : m_chunk(std::move(chunk)) {}

    ~Sample() = default;

    // 禁止拷贝
    Sample(const Sample&) = delete;
    Sample& operator=(const Sample&) = delete;

    // 允许移动
    Sample(Sample&& other) noexcept = default;
    Sample& operator=(Sample&& other) noexcept = default;

    /**
     * @brief 指针语义访问数据
     */
    T* operator->() noexcept {
        return reinterpret_cast<T*>(m_chunk.getUserPayload());
    }

    const T* operator->() const noexcept {
        return reinterpret_cast<const T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief 解引用访问数据
     */
    T& operator*() noexcept {
        return *reinterpret_cast<T*>(m_chunk.getUserPayload());
    }

    const T& operator*() const noexcept {
        return *reinterpret_cast<const T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief 发布数据
     * @return 成功返回 true
     */
    bool publish() noexcept;

    /**
     * @brief 检查是否有效
     */
    bool isValid() const noexcept { return m_chunk.isValid(); }

private:
    // 允许 Publisher 访问 m_chunk
    template <typename U>
    friend class Publisher;

    SharedChunk m_chunk;
};

/**
 * @brief Publisher - 发布者
 *
 * 功能：
 * - 申请 chunk 内存
 * - 提供样本访问接口
 * - 发布数据到订阅者队列
 */
template <typename T>
class Publisher {
public:
    /**
     * @brief 构造函数
     * @param shmManager 共享内存管理器
     */
    Publisher(ShmManager* shmManager) noexcept
        : m_shmManager(shmManager) {}

    /**
     * @brief 获取一个样本
     * @return Sample 对象，失败返回无效样本
     */
    Sample<T> loan() noexcept {
        ChunkHeader* chunk = m_shmManager->allocateChunk(sizeof(T));
        if (!chunk) {
            return Sample<T>();
        }
        return Sample<T>(SharedChunk(chunk, m_shmManager));
    }

    /**
     * @brief 按字节数申请样本（适合变长数据）
     * @param payloadSize 用户负载大小
     */
    Sample<T> loan(size_t payloadSize) noexcept {
        ChunkHeader* chunk = m_shmManager->allocateChunk(payloadSize);
        if (!chunk) {
            return Sample<T>();
        }
        return Sample<T>(SharedChunk(chunk, m_shmManager));
    }

    /**
     * @brief 发布样本
     * @param sample 要发布的样本
     * @return 成功返回 true
     */
    bool publish(Sample<T>&& sample) noexcept {
        if (!sample.isValid()) {
            return false;
        }

        ChunkHeader* chunk = sample.m_chunk.get();
        if (!chunk) {
            return false;
        }

        bool dispatched = m_shmManager->dispatchChunk(chunk);

        // 发布后将 sample 置空，引用交给订阅者/管理器
        sample.m_chunk.m_chunkHeader = nullptr;
        sample.m_chunk.m_manager = nullptr;
        return dispatched;
    }

private:
    ShmManager* m_shmManager;
};

// publish() 方法实现
template <typename T>
bool Sample<T>::publish() noexcept {
    if (!m_chunk.isValid()) {
        return false;
    }

    ChunkHeader* chunk = m_chunk.get();
    ShmManager* manager = m_chunk.m_manager;

    if (!chunk || !manager) {
        return false;
    }

    // 直接分发并清空
    bool dispatched = manager->dispatchChunk(chunk);
    m_chunk.m_chunkHeader = nullptr;
    m_chunk.m_manager = nullptr;
    return dispatched;
}

} // namespace iox

#endif // LIGHT_ICEORYX_PUBLISHER_HPP
