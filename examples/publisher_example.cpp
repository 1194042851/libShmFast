/**
 * @file publisher_example.cpp
 * @brief 发布者示例 - 展示如何使用 Publisher 发布消息
 * 
 * 本示例演示创建一个简单的 Publisher 来发布包含多种数据类型的消息。
 * 适合初学者理解 Light_Iceoryx 的基本使用方式。
 * 
 * 核心概念：
 * 1. ShmManager：共享内存管理器，负责创建和初始化共享内存区域
 * 2. Publisher：发布者，负责向订阅者推送数据
 * 3. Chunk（数据块）：共享内存中的数据单元，使用 loan/publish 模式管理
 * 4. Smart Chunk：智能指针，自动管理 chunk 的生命周期
 * 
 * 运行方式：
 *   先启动本程序（Publisher），再启动 subscriber_example（Subscriber）
 *   
 * 数据流：
 *   Publisher -> 共享内存 -> Subscriber
 */

#include "light_iceoryx/publisher.hpp"
#include <iostream>
#include <thread>
#include <chrono>
#include <cstring>

using namespace iox;

/**
 * @struct Message
 * @brief 订单消息结构体示例
 * 
 * 演示如何在共享内存中使用复合数据类型。
 * 包含整数、字符串和浮点数，可以涵盖大多数应用场景。
 */
struct Message {
    int id;                    // 消息唯一标识符
    char text[128];           // 消息文本内容
    double value;             // 数值数据，可以代表价格、温度等

    /**
     * @brief 默认构造函数，初始化为默认值
     */
    Message() : id(0), value(0.0) {
        std::memset(text, 0, sizeof(text));
    }

    /**
     * @brief 参数化构造函数，快速初始化消息
     * @param i 消息ID
     * @param t 消息文本
     * @param v 消息数值
     */
    Message(int i, const char* t, double v) : id(i), value(v) {
        std::strncpy(text, t, sizeof(text) - 1);
        text[sizeof(text) - 1] = '\0';  // 确保字符串以 null 结尾
    }
};

int main() {
    std::cout << "=== Publisher Example ===" << std::endl;

    // ========================= 共享内存初始化 =========================
    
    // 创建共享内存管理器
    // 在 Light_Iceoryx 中，RouDi（运行时守护进程）的功能集成在 ShmManager 中
    // 
    // 参数说明：
    //   - "demo_service": 服务名称，用于唯一标识此发布/订阅服务
    //   - DATA_SIZE: 共享内存池的总大小，决定可容纳的最大数据量
    //   - CHUNK_SIZE: 每个数据块（chunk）的大小，必须是消息头部 + Chunk 头部的总大小
    //
    // 内存规划建议：
    //   DATA_SIZE 的大小应该根据：
    //     1. 消息大小（CHUNK_SIZE）
    //     2. 预期的同时存在的 chunk 数量（发布速率 × 发送间隔）
    //     3. 订阅者数量（每个订阅者可能有自己的队列）
    constexpr size_t DATA_SIZE = 1024 * 1024;  // 1MB 共享内存池
    constexpr size_t CHUNK_SIZE = sizeof(Message) + sizeof(ChunkHeader);
    
    // 创建 ShmManager 实例
    // 首次运行会创建共享内存，后续运行会连接到已存在的共享内存
    ShmManager shmManager("demo_service", DATA_SIZE, CHUNK_SIZE);
    
    // 验证共享内存是否就绪
    // 必须在操作共享内存前检查，否则可能导致未定义行为
    if (!shmManager.isReady()) {
        std::cerr << "ShmManager not ready for service demo_service" << std::endl;
        return 1;
    }

    // ========================= 发布者创建 =========================
    
    // 创建 Publisher 实例
    // Publisher 模板参数是消息的头部结构（如果只需要消息体，可以不使用头部）
    // 此处直接将 Message 结构作为数据类型
    Publisher<Message> publisher(&shmManager);

    std::cout << "Publisher started, sending messages..." << std::endl;

    // ========================= 消息发布循环 =========================
    
    // 消息计数器，用于生成递增的消息ID
    int counter = 0;
    
    while (true) {
        // ========================= 步骤 1：申请数据块（loan）=========================
        // 从共享内存池中申请一个数据块
        // loan() 方法返回一个 Smart Chunk 智能指针
        // Smart Chunk 会在其生命周期结束时自动归还数据块（如果未发布）
        auto sample = publisher.loan();
        
        if (!sample.isValid()) {
            // 分配失败的原因可能包括：
            //   - 所有 chunk 都在使用中（内存池耗尽）
            //   - 需要增加 DATA_SIZE 或 CHUNK_COUNT
            //   - 订阅者处理速度太慢，导致积压
            std::cerr << "Failed to allocate chunk" << std::endl;
            
            // 短暂等待后重试，避免空转消耗CPU
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }

        // ========================= 步骤 2：填充数据 =========================
        // 使用智能指针的箭头操作符可以直接访问 Message 成员
        Smart Chunk 提供了类似原生指针的接口
        sample->id = counter;
        
        // 使用 snprintf 安全地格式化字符串，防止缓冲区溢出
        std::snprintf(sample->text, sizeof(sample->text), 
                      "Hello from publisher! Message #%d", counter);
        
        // 设置数值字段，演示不同类型数据的传递
        sample->value = counter * 1.5;

        // 打印当前发送的消息信息
        std::cout << "Publishing: ID=" << sample->id 
                  << ", Text=" << sample->text 
                  << ", Value=" << sample->value << std::endl;

        // ========================= 步骤 3：发布数据（publish）=========================
        // 将数据块发布到所有已连接的订阅者
        // publish() 会：
        //   1. 将数据块引用放入每个订阅者的队列中
        //   2. 通过条件变量通知等待的订阅者
        //   3. 释放 Publisher 对该数据块的所有权
        //
        // 返回值：
        //   - true: 发布成功
        //   - false: 队列已满，数据丢失（某些订阅者可能没收到此消息）
        if (!sample.publish()) {
            std::cerr << "Failed to publish sample" << std::endl;
            // 此时 sample 会自动释放，归还给内存池
        }

        // 增加计数器，准备下一条消息
        counter++;

        // ========================= 步骤 4：控制发布速率 =========================
        // 等待 1 秒，模拟真实应用中的消息发布间隔
        // 在实际应用中，可能根据业务需求、性能调优或事件触发来控制发布频率
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    // 注意：在这个无限循环中，程序不会到达这里
    // 在实际应用中，应该提供优雅的退出机制（如信号处理）
    return 0;
}
