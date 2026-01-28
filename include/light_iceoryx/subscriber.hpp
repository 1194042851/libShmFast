#ifndef LIGHT_ICEORYX_SUBSCRIBER_HPP
#define LIGHT_ICEORYX_SUBSCRIBER_HPP

#include "shm_manager.hpp"
#include "chunk_header.hpp"
#include "publisher.hpp"
#include "relative_pointer.hpp"
#include <memory>

namespace iox {

/**
 * @brief Subscriber - 订阅者
 *
 * 功能：
 * - 连接到共享内存
 * - 接收数据样本
 * - 管理订阅状态
 */
template <typename T>
class Subscriber {
public:
    /**
     * @brief 构造函数 - 打开共享内存
     * @param serviceName 服务名称
     */
    Subscriber(const std::string& serviceName) noexcept;

    /**
     * @brief 析构函数 - 注销订阅
     */
    ~Subscriber() noexcept;

    /**
     * @brief 等待新数据
     * @param timeoutMs 超时时间（毫秒），-1 表示无限等待
     * @return 成功返回 true
     */
    bool wait(int timeoutMs = -1) noexcept;

    /**
     * @brief 尝试接收数据
     * @param chunkHeader 输出参数，接收到的 chunk
     * @return 成功返回 true
     */
    bool receive(ChunkHeader*& chunkHeader) noexcept;

    /**
     * @brief 释放 chunk（使用完毕后调用）
     * @param chunkHeader 要释放的 chunk
     */
    void release(ChunkHeader* chunkHeader) noexcept;

    /**
     * @brief 检查是否有新数据
     */
    bool hasData() const noexcept;

    /**
     * @brief 获取订阅者索引
     */
    Index getIndex() const noexcept { return m_index; }

    /**
     * @brief 获取管理区基址（用于测试验证）
     */
    void* getHeader() const noexcept { return m_managementAddr; }

    /**
     * @brief 获取数据区基址（用于测试验证）
     */
    void* getDataBase() const noexcept { return m_dataAddr; }

private:
    std::string m_serviceName;
    std::string m_managementShmName;
    std::string m_dataShmName;

    int m_managementFd{-1};
    int m_dataFd{-1};

    void* m_managementAddr{nullptr};
    void* m_dataAddr{nullptr};


    Index m_index{INVALID_INDEX};
    size_t m_dataSize{0};

    // 上一次读取的序列号
    uint64_t m_lastSequenceNumber{0};

    // 上一次接收但未释放的 chunk（自动释放机制）
    ChunkHeader* m_lastChunk{nullptr};
};

} // namespace iox

// 为了简化实现，将 Subscriber 的实现放在头文件中（模板类的标准做法）
#include "light_iceoryx/subscriber.inl"

#endif // LIGHT_ICEORYX_SUBSCRIBER_HPP
