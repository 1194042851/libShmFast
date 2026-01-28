/**
 * @file multi_sub.cpp
 * @brief 多订阅者示例 - 订阅雷达或相机数据
 * 
 * 本示例展示如何创建订阅者来接收来自 Publisher 的数据。
 * 同一个进程可以选择订阅 "radar_service" 或 "camera_service"。
 * 
 * 使用方法：
 *   ./multi_sub radar    # 订阅雷达数据
 *   ./multi_sub camera   # 订阅相机数据
 *   
 * 核心概念：
 * 1. 服务发现：通过服务名称连接到对应的共享内存区域
 * 2. 等待机制：使用条件变量实现高效的等待通知
 * 3. 内存管理：接收数据后必须释放chunk，避免内存泄漏
 * 4. 数据安全：通过所有权和引用计数确保数据访问安全
 * 
 * 接收流程：
 *   wait() -> receive() -> 处理数据 -> release() -> 循环
 */

#include "light_iceoryx/subscriber.hpp"
#include <cstdint>
#include <iostream>
#include <thread>

using namespace iox;

/**
 * @struct RadarHeader
 * @brief 雷达数据头部结构
 * 
 * 与发布者端定义的结构必须完全一致
 */
struct RadarHeader {
    uint32_t payload_size;  // 有效载荷大小（字节数）
    uint32_t seq;           // 序列号，用于检测数据丢失和排序
};

/**
 * @struct CameraHeader
 * @brief 相机数据头部结构
 * 
 * 与发布者端定义的结构必须完全一致
 */
struct CameraHeader {
    uint32_t payload_size;  // 有效载荷大小（字节数）
    uint32_t seq;           // 序列号，用于检测数据丢失和排序
};

int main(int argc, char* argv[]) {
    std::cout << "=== Multi Subscriber ===" << std::endl;

    // 从命令行参数获取订阅模式
    // 默认订阅 radar 服务
    std::string mode = (argc > 1) ? argv[1] : "radar";

    // ========================= 订阅雷达服务 =========================
    if (mode == "radar") {
        // 创建订阅者，连接到 radar_service
        // 参数：服务名称，与 Publisher 创建时使用的名称一致
        Subscriber<RadarHeader> sub("radar_service");
        
        // 检查订阅者是否成功连接到共享内存
        // getHeader(): 获取共享内存头部信息是否可用
        // getDataBase(): 获取数据段是否可用
        if (!sub.getHeader() || !sub.getDataBase()) {
            std::cerr << "Subscriber not ready for service: radar_service" << std::endl;
            return 1;
        }
        std::cout << "Subscribed to radar_service" << std::endl;
        
        // 无限循环接收雷达数据
        while (true) {
            // 等待数据到达
            // wait() 会阻塞，直到有新数据可读
            // 使用共享内存中的条件变量实现零拷贝通知
            // 返回 true 表示有新数据，false 表示超时或错误
            if (!sub.wait()) {
                continue;
            }
            
            // 接收数据
            // receive() 从队列中取出一个数据块的指针
            // 参数：ChunkHeader 指针的引用，用于返回数据块地址
            ChunkHeader* chunk = nullptr;
            if (sub.receive(chunk) && chunk) {
                // 成功接收到数据块
                
                // 获取用户数据区
                // getUserPayload() 返回指向有效载荷的指针
                // 该指针指向紧跟在头部之后的用户数据
                auto* header = reinterpret_cast<RadarHeader*>(chunk->getUserPayload());
                
                // 打印接收到的数据信息
                std::cout << "Radar seq=" << header->seq
                          << " payload_size=" << header->payload_size << std::endl;
                
                // 释放数据块
                // release() 将数据块归还给内存池，使其可被 Publisher 重新分配
                // 必须调用此方法，否则会导致内存泄漏
                sub.release(chunk);
            }
        }
    }
    // ========================= 订阅相机服务 =========================
    else if (mode == "camera") {
        // 创建订阅者，连接到 camera_service
        Subscriber<CameraHeader> sub("camera_service");
        
        // 检查连接状态
        if (!sub.getHeader() || !sub.getDataBase()) {
            std::cerr << "Subscriber not ready for service: camera_service" << std::endl;
            return 1;
        }
        std::cout << "Subscribed to camera_service" << std::endl;
        
        // 无限循环接收相机数据
        while (true) {
            // 等待数据到达
            if (!sub.wait()) {
                continue;
            }
            
            // 接收数据
            ChunkHeader* chunk = nullptr;
            if (sub.receive(chunk) && chunk) {
                // 获取用户数据区
                auto* header = reinterpret_cast<CameraHeader*>(chunk->getUserPayload());
                
                // 打印接收到的数据信息
                std::cout << "Camera seq=" << header->seq
                          << " payload_size=" << header->payload_size << std::endl;
                
                // 释放数据块
                sub.release(chunk);
            }
        }
    }
    // ========================= 错误处理 =========================
    else {
        // 参数错误，提示正确用法
        std::cerr << "Usage: multi_sub [radar|camera]" << std::endl;
        return 1;
    }

    return 0;
}
