/**
 * @file publisher.hpp
 * @brief 发布者类和相关智能指针声明
 *
 * 本文件声明了 Publisher、Sample 和 SharedChunk 类，用于实现发布者-订阅者模式中的发布者端。
 *
 * 核心概念：
 * - Publisher: 发布数据的入口，提供 loan() 和 publish() 接口
 * - Sample<T>: 样本的 RAII 包装，提供类型安全的访问接口
 * - SharedChunk: 底层 chunk 的智能指针，管理引用计数
 *
 * 设计模式：
 * - RAII (Resource Acquisition Is Initialization): 自动资源管理
 * - 移动语义: Sample 和 SharedChunk 支持移动，禁止拷贝
 * - 智能指针: SharedChunk 自动管理 chunk 引用计数
 *
 * 工作流程：
 * 1. 发布者调用 loan() 申请 chunk
 * 2. 返回 Sample<T> 包装的 chunk
 * 3. 发布者使用 operator-> 或 operator* 写入数据
 * 4. 发布者调用 sample.publish() 或 publisher.publish(std::move(sample))
 * 5. chunk 分发到所有订阅者队列
 * 6. 订阅者接收后释放引用
 * 7. 所有订阅者释放后，chunk 自动回收
 *
 * 引用计数管理：
 * - loan() 后：ref_count = 1（发布者持有）
 * - publish() 后：ref_count = 1 + N（N 个订阅者）
 * - 订阅者 release()：ref_count -= 1
 * - ref_count == 0：chunk 回收到空闲链表
 *
 * RAII 设计：
 * - Sample 析构时自动释放 chunk（如果未发布）
 * - SharedChunk 析构时调用 releaseRef()
 * - 防止资源泄漏
 *
 * 类型安全：
 * - Sample<T> 提供类型化访问接口
 * - operator-> 和 operator* 返回 T* 或 T&
 * - 避免手动类型转换
 *
 * 使用示例：
 * @code
 * // 创建发布者
 * ShmManager shm("radar", 1024 * 1024);
 * Publisher<PointCloud> publisher(&shm);
 *
 * // 申请样本
 * auto sample = publisher.loan();
 * if (sample.isValid()) {
 *     // 使用指针语义写入数据
 *     sample->timestamp = getCurrentTime();
 *     sample->points = loadPointCloud();
 *     sample->pointCount = 100;
 *
 *     // 发布样本
 *     sample.publish();
 * }
 * // 如果未发布，sample 析构时自动释放 chunk
 *
 * // 或者使用 publisher.publish()
 * auto sample2 = publisher.loan();
 * if (sample2.isValid()) {
 *     sample2->data = compute();
 *     publisher.publish(std::move(sample2));
 * }
 * @endcode
 *
 * 变长数据支持：
 * @code
 * // loan(size_t) 支持变长数据
 * auto sample = publisher.loan(variableSize);
 * if (sample.isValid()) {
 *     uint8_t* data = reinterpret_cast<uint8_t*>(sample.operator->());
 *     memcpy(data, source, variableSize);
 *     sample.publish();
 * }
 * @endcode
 *
 * 错误处理：
 * - loan() 失败返回无效样本（isValid() == false）
 * - chunk 池耗尽时 loan() 失败
 * - 发布无效样本返回 false
 * - 未发布的样本在析构时自动释放
 */
#ifndef LIGHT_ICEORYX_PUBLISHER_HPP
#define LIGHT_ICEORYX_PUBLISHER_HPP

#include "shm_manager.hpp"
#include "chunk_header.hpp"
#include <memory>

namespace iox {

// 前向声明
template <typename T>
class Sample;

/**
 * @brief SharedChunk - 共享 chunk 的智能指针
 *
 * SharedChunk 是管理 chunk 生命周期的智能指针，使用引用计数机制确保 chunk 在所有持有者释放后回收。
 *
 * 核心特性：
 * - 引用计数：多个对象可以持有同一个 chunk
 * - 移动语义：支持移动，禁止拷贝（唯一所有权语义）
 * - RAII：析构时自动释放引用
 *
 * 引用计数流程：
 * 1. 创建时：ref_count = 1（发布者持有）
 * 2. dispatchChunk() 后：ref_count += N（N 个订阅者）
 * 3. 订阅者释放：ref_count -= 1
 * 4. ref_count == 0：chunk 回收
 *
 * 内存管理：
 * - 持有 ChunkHeader* 指针和 ShmManager* 指针
 * - 析构时调用 chunk->releaseRef()
 * - 如果 ref_count == 0，调用 manager->freeChunk()
 *
 * 线程安全性：
 * - 多个线程可以同时持有 SharedChunk
 * - releaseRef() 使用原子操作
 *
 * 使用场景：
 * - Sample 内部使用
 * - 不直接暴露给用户
 */
class SharedChunk {
public:
    /**
     * @brief 默认构造函数
     *
     * 创建一个空的 SharedChunk，不持有任何 chunk。
     * 后续可以通过移动构造赋值。
     */
    SharedChunk() noexcept
        : m_chunkHeader(nullptr), m_manager(nullptr) {}

    /**
     * @brief 构造函数
     *
     * 从 chunk 和 manager 创建 SharedChunk，增加 chunk 引用计数。
     *
     * @param chunk ChunkHeader 指针（必须非空）
     * @param manager ShmManager 指针（必须非空）
     *
     * 所有权：
     * - SharedChunk 不拥有所有权（引用计数共享）
     * - 多个 SharedChunk 可以指向同一个 chunk
     */
    SharedChunk(ChunkHeader* chunk, ShmManager* manager) noexcept
        : m_chunkHeader(chunk), m_manager(manager) {}

    /**
     * @brief 析构函数
     *
     * 释放 chunk 引用计数。如果 ref_count 降为 0，回收 chunk。
     *
     * 实现：
     * - 调用 release()
     * - release() 调用 chunk->releaseRef()
     * - 如果 newCount == 0，调用 manager->freeChunk()
     */
    ~SharedChunk() noexcept {
        release();
    }

    // 禁止拷贝
    SharedChunk(const SharedChunk&) = delete;
    SharedChunk& operator=(const SharedChunk&) = delete;

    /**
     * @brief 移动构造函数
     *
     * 从另一个 SharedChunk 移动所有权，原对象变为空。
     *
     * @param other 要移动的对象
     *
     * 所有权转移：
     * - this 获取 other 的 chunk 和 manager
     * - other.m_chunkHeader = nullptr
     * - other.m_manager = nullptr
     * - 引用计数不变（所有权内部转移）
     */
    SharedChunk(SharedChunk&& other) noexcept
        : m_chunkHeader(other.m_chunkHeader), m_manager(other.m_manager) {
        other.m_chunkHeader = nullptr;
        other.m_manager = nullptr;
    }

    /**
     * @brief 移动赋值运算符
     *
     * 释放当前持有的 chunk，然后从另一个对象移动所有权。
     *
     * @param other 要移动的对象
     * @return *this
     *
     * 实现：
     * 1. 自我赋值检查
     * 2. 释放当前 chunk（release()）
     * 3. 移动 other 的 chunk 和 manager
     * 4. other 变为空
     */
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
     *
     * @return ChunkHeader 指针，可能为 nullptr
     */
    ChunkHeader* get() const noexcept { return m_chunkHeader; }

    /**
     * @brief 获取用户 payload 指针
     *
     * @return 用户数据指针，可能为 nullptr
     *
     * 实现：
     * - 调用 chunkHeader->getUserPayload()
     * - 如果 chunk 为 nullptr，返回 nullptr
     */
    void* getUserPayload() const noexcept {
        return m_chunkHeader ? m_chunkHeader->getUserPayload() : nullptr;
    }

    /**
     * @brief 检查 SharedChunk 是否持有有效 chunk
     *
     * @return true: 持有有效 chunk，false: 为空
     */
    bool isValid() const noexcept { return m_chunkHeader != nullptr; }

    /**
     * @brief 获取当前引用计数
     *
     * @return 引用计数值，0 表示无效 chunk
     *
     * 用途：
     * - 调试和监控
     * - 检查 chunk 是否被其他持有者
     */
    uint32_t getRefCount() const noexcept {
        return m_chunkHeader ? m_chunkHeader->getRefCount() : 0;
    }

    // 允许 Sample 访问私有成员
    template <typename U>
    friend class Sample;

private:
    /**
     * @brief 释放 chunk 引用
     *
     * 调用 chunk->releaseRef()，如果 ref_count 降为 0，回收 chunk。
     *
     * 实现：
     * - 调用 chunk->releaseRef()
     * - 如果返回 0，调用 manager->freeChunk(chunk)
     * - 如果返回 RELEASE_REF_ALREADY_ZERO，不做操作（防止重复释放）
     * - 重置指针为 nullptr
     *
     * 场景：
     * - 析构函数调用
     * - 移动赋值前释放旧对象
     * - publish() 后清空 Sample 的持有
     */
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

    /**
     * @brief chunk 头部指针
     *
     * 指向共享内存中的 ChunkHeader。
     */
    ChunkHeader* m_chunkHeader;

    /**
     * @brief 共享内存管理器指针
     *
     * 用于释放 chunk（freeChunk()）。
     */
    ShmManager* m_manager;
};

/**
 * @brief Sample<T> - 样本的 RAII 封装
 *
 * Sample 是类型化的样本包装器，提供类型安全的数据访问接口。
 * 它持有 SharedChunk，并通过 operator-> 和 operator* 提供对用户数据的访问。
 *
 * 核心特性：
 * - 类型安全：通过模板参数 T 提供类型化访问
 * - RAII：析构时自动释放 chunk（如果未发布）
 * - 移动语义：支持移动，禁止拷贝
 *
 * 数据访问：
 * - operator->()：返回 T*，类似智能指针
 * - operator*()：返回 T&，类似解引用
 * - 类型安全：避免手动 reinterpret_cast
 *
 * RAII 语义：
 * - 构造时：从 SharedChunk 构造
 * - publish() 后：释放所有权，chunk 转移给订阅者
 * - 析构时：如果未发布，释放 chunk（自动回收）
 *
 * 防止资源泄漏：
 * - 即使忘记调用 publish()，析构时也会释放 chunk
 * - 发布后清空内部指针，避免重复发布
 *
 * 使用场景：
 * - 发布者调用 loan() 获得样本
 * - 写入数据后调用 publish() 发布
 * - 或者遗忘发布，析构时自动释放
 *
 * 使用示例：
 * @code
 * // 申请样本
 * auto sample = publisher.loan();
 * if (sample.isValid()) {
 *     // 指针语义访问
 *     sample->value = 42;
 *     sample->timestamp = getCurrentTime();
 *
 *     // 解引用访问
 *     MyData& data = *sample;
 *     data.array = {...};
 *
 *     // 发布
 *     sample.publish();
 * }
 * // 如果忘记发布，sample 析构时自动释放 chunk
 * @endcode
 */
template <typename T>
class Sample {
public:
    /**
     * @brief 默认构造函数
     *
     * 创建一个空样本（不持有任何 chunk）。
     */
    Sample() noexcept : m_chunk() {}

    /**
     * @brief 从 SharedChunk 构造
     *
     * 从 SharedChunk 创建样本，持有 chunk 的所有权。
     *
     * @param chunk 要包装的 SharedChunk
     */
    Sample(SharedChunk chunk) noexcept : m_chunk(std::move(chunk)) {}

    /**
     * @brief 析构函数
     *
     * 如果样本未被发布，自动释放 chunk。
     */
    ~Sample() = default;

    // 禁止拷贝
    Sample(const Sample&) = delete;
    Sample& operator=(const Sample&) = delete;

    /**
     * @brief 移动构造函数
     *
     * 移动样本所有权。
     */
    Sample(Sample&& other) noexcept = default;
    Sample& operator=(Sample&& other) noexcept = default;

    /**
     * @brief 指针语义访问数据
     *
     * 类似智能指针的 operator->，返回用户数据的 T* 指针。
     *
     * @return T* 指针，指向 chunk 的 payload 区域
     *
     * 使用示例：
     * @code
     * sample->value = 42;
     * sample->array[0] = 100;
     * @endcode
     */
    T* operator->() noexcept {
        return reinterpret_cast<T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief const 版本的指针语义访问
     */
    const T* operator->() const noexcept {
        return reinterpret_cast<const T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief 解引用访问数据
     *
     * 返回用户数据的 T& 引用。
     *
     * @return T& 引用，指向 chunk 的 payload 区域
     *
     * 使用示例：
     * @code
     * MyData& data = *sample;
     * data.value = 42;
     * @endcode
     */
    T& operator*() noexcept {
        return *reinterpret_cast<T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief const 版本的解引用访问
     */
    const T& operator*() const noexcept {
        return *reinterpret_cast<const T*>(m_chunk.getUserPayload());
    }

    /**
     * @brief 发布样本
     *
     * 将样本分发给所有订阅者，释放 Sample 的所有权。
     *
     * @return true: 至少一个订阅者收到数据，false: 无订阅者或失败
     *
     * 实现步骤：
     * 1. 检查样本有效性
     * 2. 调用 manager->dispatchChunk(chunk)
     * 3. 清空内部 SharedChunk（置空指针）
     * 4. 返回 dispatchChunk 的结果
     *
     * 所有权转移：
     * - 发布前：Sample 持有 chunk（ref_count 包含发布者）
     * - 发布后：chunk 转移给订阅者（ref_count 包含订阅者）
     * - Sample 内部指针置空，不再持有 chunk
     *
     * 重复发布保护：
     * - 发布后 m_chunk 被清空
     * - 再次调用 publish() 会失败（isValid() == false）
     *
     * 使用示例：
     * @code
     * auto sample = publisher.loan();
     * if (sample.isValid()) {
     *     sample->data = compute();
     *     sample.publish();  // 发布并清空
     * }
     * sample.publish();  // 无效（已发布）
     * @endcode
     */
    bool publish() noexcept;

    /**
     * @brief 检查样本是否有效
     *
     * @return true: 持有有效 chunk，false: 为空
     */
    bool isValid() const noexcept { return m_chunk.isValid(); }

private:
    // 允许 Publisher 访问 m_chunk
    template <typename U>
    friend class Publisher;

    /**
     * @brief 内部持有的 SharedChunk
     */
    SharedChunk m_chunk;
};

/**
 * @brief Publisher<T> - 发布者
 *
 * Publisher 是发布数据的入口点，提供类型安全的 loan() 和 publish() 接口。
 *
 * 核心功能：
 * - loan()：申请 chunk，返回 Sample<T>
 * - publish()：发布样本，分发给订阅者
 * - 变长数据支持：loan(size_t) 支持动态大小的数据
 *
 * 类型安全：
 * - 模板参数 T 指定数据类型
 * - 返回 Sample<T> 提供类型化访问
 * - 避免手动类型转换
 *
 * 资源管理：
 * - loan() 成功：返回有效 Sample
 * - loan() 失败：返回无效 Sample（chunk 池耗尽）
 * - 未发布的 Sample 在析构时自动释放
 *
 * 工作流程：
 * 1. 创建 Publisher<T>（传入 ShmManager）
 * 2. 调用 loan() 申请样本
 * 3. 使用 Sample<T> 的 operator-> 或 operator* 写入数据
 * 4. 调用 sample.publish() 或 publisher.publish(std::move(sample))
 * 5. chunk 分发到订阅者队列
 *
 * 使用示例：
 * @code
 * // 创建发布者
 * ShmManager shm("service", 1024 * 1024);
 * Publisher<PointCloud> publisher(&shm);
 *
 * // 申请并发布样本
 * auto sample = publisher.loan();
 * if (sample.isValid()) {
 *     sample->timestamp = getCurrentTime();
 *     sample->points = loadPointCloud();
 *     sample.publish();  // 或 publisher.publish(std::move(sample))
 * }
 * @endcode
 *
 * 变长数据：
 * @code
 * // 申请指定大小的样本
 * size_t dataSize = calculateSize();
 * auto sample = publisher.loan(dataSize);
 * if (sample.isValid()) {
 *     uint8_t* data = reinterpret_cast<uint8_t*>(sample.operator->());
 *     memcpy(data, source, dataSize);
 *     sample.publish();
 * }
 * @endcode
 *
 * 错误处理：
 * - chunk 池耗尽：loan() 返回无效样本
 * - 发布无效样本：publish() 返回 false
 * - 未发布样本：析构时自动释放
 *
 * 线程安全性：
 * - 多个线程可以同时调用 loan()
 * - 多个线程可以同时调用 publish()
 */
template <typename T>
class Publisher {
public:
    /**
     * @brief 构造函数
     *
     * 从 ShmManager 创建发布者。
     *
     * @param shmManager 共享内存管理器指针（必须非空）
     *
     * 生命周期：
     * - Publisher 不拥有 ShmManager 所有权
     * - ShmManager 必须在 Publisher 析构前存在
     *
     * 使用场景：
     * - 通常在应用程序启动时创建
     * - 全局或长时间存在
     */
    Publisher(ShmManager* shmManager) noexcept
        : m_shmManager(shmManager) {}

    /**
     * @brief 申请样本（固定大小）
     *
     * 从 chunk 池中分配一个足够容纳 sizeof(T) 的 chunk，并包装为 Sample<T>。
     *
     * @return Sample<T> 对象，失败返回无效样本（isValid() == false）
     *
     * 实现步骤：
     * 1. 调用 m_shmManager->allocateChunk(sizeof(T))
     * 2. 如果失败（池耗尽），返回空 Sample
     * 3. 如果成功，创建 SharedChunk 并包装为 Sample<T>
     *
     * Chunk 大小计算：
     * - 请求大小：sizeof(T)
     * - 实际分配：m_chunkSize（固定大小）
     * - 剩余空间：m_chunkSize - sizeof(ChunkHeader) - sizeof(T)
     *
     * 失败条件：
     * - chunk 池耗尽（所有 chunk 都在使用中）
     * - sizeof(T) 超过 chunk 容量
     * - m_shmManager 为 nullptr
     *
     * 线程安全性：
     * - 多个线程可以同时调用
     * - allocateChunk() 使用 CAS 无锁栈
     *
     * 使用示例：
     * @code
     * auto sample = publisher.loan();
     * if (sample.isValid()) {
     *     sample->value = 42;
     *     sample.publish();
     * } else {
     *     // 池耗尽，丢弃此消息
     *     std::cerr << "Failed to allocate chunk" << std::endl;
     * }
     * @endcode
     */
    Sample<T> loan() noexcept {
        ChunkHeader* chunk = m_shmManager->allocateChunk(sizeof(T));
        if (!chunk) {
            return Sample<T>();
        }
        return Sample<T>(SharedChunk(chunk, m_shmManager));
    }

    /**
     * @brief 按字节数申请样本（支持变长数据）
     *
     * 从 chunk 池中分配一个足够容纳指定 payload 大小的 chunk。
     *
     * @param payloadSize 用户负载大小（字节）
     * @return Sample<T> 对象，失败返回无效样本
     *
     * 实现步骤：
     * 1. 调用 m_shmManager->allocateChunk(payloadSize)
     * 2. 失败返回空 Sample
     * 3. 成功创建 SharedChunk 并包装为 Sample<T>
     *
     * 与 loan() 的区别：
     * - loan()：固定大小 sizeof(T)
     * - loan(size_t)：动态大小 payloadSize
     *
     * 使用场景：
     * - 变长数据（如字符串、序列化数据）
     * - 动态计算的缓冲区大小
     *
     * 使用示例：
     * @code
     * std::string data = serializeObject(obj);
     * auto sample = publisher.loan(data.size());
     * if (sample.isValid()) {
     *     uint8_t* payload = reinterpret_cast<uint8_t*>(sample.operator->());
     *     memcpy(payload, data.data(), data.size());
     *     sample.publish();
     * }
     * @endcode
     *
     * 注意事项：
     * - payloadSize 不能超过 chunk 容量
     * - 使用 operator->() 获取 payload 指针后需要手动类型转换
     */
    Sample<T> loan(size_t payloadSize) noexcept {
        ChunkHeader* chunk = m_shmManager->allocateChunk(payloadSize);
        if (!chunk) {
            return Sample<T>();
        }
        return Sample<T>(SharedChunk(chunk, m_shmManager));
    }

    /**
     * @brief 发布样本（移动语义）
     *
     * 将样本分发给所有订阅者，并清空 Sample 的内部指针。
     *
     * @param sample 要发布的样本（使用 std::move 传递）
     * @return true: 至少一个订阅者收到数据，false: 无订阅者或失败
     *
     * 实现步骤：
     * 1. 检查样本有效性
     * 2. 获取 chunk 指针
     * 3. 调用 m_shmManager->dispatchChunk(chunk)
     * 4. 清空 sample.m_chunk（置空指针）
     * 5. 返回 dispatchChunk 的结果
     *
     * 所有转移：
     * - 发布前：Sample 持有 chunk（ref_count = 1）
     * - 发布后：chunk 分发给订阅者（ref_count = 1 + N）
     * - Sample 内部：m_chunk 被置空，不再持有 chunk
     *
     * 重复发布保护：
     * - 发布后 sample 的 m_chunk 被清空
     * - 对同一 sample 再次调用 publish() 会失败
     *
     * 参数传递：
     * - 使用移动语义（Sample<T>&&）
     * - 调用：publisher.publish(std::move(sample))
     *
     * 与 sample.publish() 的区别：
     * - sample.publish()：Sample 的成员方法
     * - publisher.publish(std::move(sample))：Publisher 的方法
     * - 两者效果相同，任选其一
     *
     * 使用示例：
     * @code
     * auto sample = publisher.loan();
     * if (sample.isValid()) {
     *     sample->data = compute();
     *     publisher.publish(std::move(sample));
     * }
     * // sample 现在为空，不能再使用
     * @endcode
     *
     * 线程安全性：
     * - 多个线程可以同时发布
     * - dispatchChunk() 使用原子操作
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
    /**
     * @brief 共享内存管理器指针
     *
     * 用于申请和分发 chunk。
     * Publisher 不拥有所有权。
     */
    ShmManager* m_shmManager;
};

// ============================================================================
// Sample<T>::publish() 实现
// ============================================================================

/**
 * @brief Sample<T>::publish() 方法实现
 *
 * 将样本分发给所有订阅者，并清空 Sample 的内部指针。
 *
 * 实现：
 * 1. 检查样本有效性（m_chunk.isValid()）
 * 2. 获取 chunk 和 manager 指针
 * 3. 调用 manager->dispatchChunk(chunk)
 * 4. 清空 m_chunk（置空指针）
 * 5. 返回 dispatchChunk 的结果
 *
 * 使用示例：
 * @code
 * auto sample = publisher.loan();
 * if (sample.isValid()) {
 *     sample->data = compute();
 *     sample.publish();  // Sample 的方法
 * }
 * @endcode
 */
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
