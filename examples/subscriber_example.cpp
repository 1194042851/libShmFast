/**
 * @file subscriber_example.cpp
 * @brief 订阅者示例 - 展示如何使用 Subscriber 接收消息
 * 
 * 本示例演示创建一个简单的 Subscriber 来接收来自 Publisher 的消息。
 * 配合 publisher_example.cpp 使用，展示完整的发布/订阅流程。
 * 
 * 核心概念：
 * 1. 服务连接：通过 Publisher 创建时使用的服务名称连接到共享内存
 * 2. 零拷贝传输：数据不需要在进程间复制，订阅者直接访问共享内存
 * 3. 等待机制：使用条件变量实现高效的事件通知
 * 4. 内存回收：接收数据后必须释放chunk，避免内存泄漏
 * 
 * 运行方式：
 *   ./subscriber_example [service_name]
 *   默认连接 "demo_service" 服务
 *   
 * 运行顺序：
 *   1. 先运行 publisher_example 启动发布者
 *   2. 再运行 subscriber_example 启动订阅者
 *   
 * 数据流：
 *   Publisher -> 共享内存 -> Subscriber
 *   
 * 接收流程：
 *   wait() 阻塞等待 -> receive() 获取chunk -> 处理数据 -> release() 释放chunk -> 循环
 */

#include "light_iceoryx/subscriber.hpp"
#include <iostream>
#include <thread>
#include <cstring>

using namespace iox;

/**
 * @struct Message
 * @brief 订单消息结构体（必须与 Publisher 端定义完全一致）
 * 
 * 重要：此结构体必须与 publisher_example.cpp 中的定义完全一致，包括：
 *   - 成员变量的类型和顺序
 *   - 结构体的大小和对齐
 *   - 数组的大小
 * 
 * 否则会导致数据解析错误或内存访问异常
 */
struct Message {
    int id;                    // 消息唯一标识符
    char text[128];           // 消息文本内容
    double value;             // 数值数据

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

int main(int argc, char* argv[]) {
    std::cout << "=== Subscriber Example ===" << std::endl;

    // ========================= 服务名获取 =========================
    
    // 从命令行参数获取要订阅的服务名
    // 如果没有提供参数，使用默认的 "demo_service"
    std::string serviceName = (argc > 1) ? argv[1] : "demo_service";

    // ========================= 订阅者创建 =========================
    
    // 创建订阅者实例
    // 参数：服务名称，必须与 Publisher 创建时使用的名称完全一致
    //  
    // 订阅者创建过程：
    //   1. 通过服务名称定位共享内存区域
    //   2. 连接到共享内存，读取头部信息和数据基础结构
    //   3. 初始化订阅队列和等待条件
    //   4. 准备接收数据
    Subscriber<Message> subscriber(serviceName);
    
    // 验证订阅者是否成功连接
    // getHeader(): 检查是否能访问共享内存的头部信息（元数据）
    // getDataBase(): 检查是否能访问数据区域
    // 
    // 如果任一检查失败，说明：
    //   - 尚未创建对应的共享内存（需要先运行 Publisher）
    //   - 服务名称错误
    //   - 共享内存权限不足
    if (!subscriber.getHeader() || !subscriber.getDataBase()) {
        std::cerr << "Subscriber not ready for service: " << serviceName << std::endl;
        std::cerr << "Please make sure the publisher is running first." << std::endl;
        return 1;
    }

    std::cout << "Subscriber connected to service: " << serviceName << std::endl;
    std::cout << "Waiting for messages..." << std::endl;

    // ========================= 消息接收循环 =========================
    
    // 接收计数器，用于统计接收到的消息数量
    int msgCount = 0;
    
    // 设置接收消息上限，避免无限循环
    // 在实际应用中，通常使用信号处理或标志位来控制退出
    constexpr int MAX_MESSAGES = 10000;
    
    while (msgCount < MAX_MESSAGES) {
        // ========================= 步骤 1：等待数据到达（wait）=========================
        
        // wait() 方法会阻塞当前线程，直到有新消息到达
        // 内部实现：
        //   1. 检查队列中是否有未处理的消息
        //   2. 如果没有，进入睡眠状态
        //   3. 当 Publisher 调用 publish() 时，通过条件变量唤醒此线程
        //   4. 返回 true 表示有新数据可读
        //
        // 优点：
        //   - 高效：不消耗 CPU 资源
        //   - 低延迟：比轮询方式响应更快
        //   - 线程安全：基于共享内存中的条件变量
        if (!subscriber.wait()) {
            // 如果是超时或其他错误，可以选择继续等待
            std::cerr << "Wait failed" << std::endl;
            continue;
        }

        // ========================= 步骤 2：接收数据（receive）=========================
        
        // receive() 从订阅队列中取出一个数据块
        // 参数：ChunkHeader 指针的引用，用于返回数据块地址
        //
        // 返回值：
        //   - true 且 chunk != nullptr: 成功接收到数据块
        //   - false: 接收失败（如数据被其他订阅者优先获取）
        ChunkHeader* chunk = nullptr;
        if (subscriber.receive(chunk) && chunk) {
            // 成功接收到数据块
            
            // ========================= 步骤 3：处理数据 ==========================
            
            // 获取用户数据区
            // ChunkHeader 是每个数据前的管理信息头
            // getUserPayload() 返回紧跟在 ChunkHeader 之后的用户数据指针
            // 零拷贝访问：直接读取共享内存，无需复制
            Message* msg = reinterpret_cast<Message*>(chunk->getUserPayload());

            // 打印接收到的消息信息
            std::cout << "Received: ID=" << msg->id 
                      << ", Text=" << msg->text 
                      << ", Value=" << msg->value << std::endl;
            
            // 更新计数器
            msgCount++;

            // ========================= 步骤 4：释放数据块（release）=========================
            
            // 释放数据块，归还给内存池
            // 重要：必须调用此方法，否则会导致内存泄漏
            // 
            // release() 的作用：
            //   1. 减少该 chunk 的引用计数
            //   2. 如果引用计数为 0，将该 chunk 标记为可用
            //   3. 使其在 Publisher 可以重新 loan() 使用
            //   4. 如果是最后一个订阅者，可能触发 Publisher 的配额恢复
            subscriber.release(chunk);
        }
    }

    std::cout << "Received " << msgCount << " messages. Exiting." << std::endl;

    // 注意：在此示例中，Subscriber 析构时会自动清理资源
    // 在实际应用中，应确保在退出前释放所有资源，避免挂起的条件变量

    return 0;
}
