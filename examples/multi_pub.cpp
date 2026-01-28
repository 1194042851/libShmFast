/**
 * @file multi_pub.cpp
 * @brief 多发布者示例 - 同时发布雷达和相机数据
 * 
 * 本示例展示如何在同一进程中创建多个 Publisher，每个 Publisher
 * 发布不同类型和大小的数据。模拟自动驾驶场景中的传感器数据发布。
 * 
 * 核心概念：
 * 1. 多服务支持：每个 Publisher 有独立的共享内存区域和 ShmManager
 * 2. Chunk（数据块）：共享内存分配的基本单位
 * 3. 内存池管理：必须合理计算 chunk 总数以避免内存不足
 * 
 * Chunk 数量计算公式：
 * total_chunks > subscribers × (queue_capacity + 1) + publisher_inflight
 * 
 * 其中：
 * - subscribers: 订阅者进程数量
 * - queue_capacity: 每个订阅者的队列容量
 * - publisher_inflight: 发布者正在发送但未完成发布的 chunk 数
 */

#include "light_iceoryx/publisher.hpp"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <random>
#include <thread>

using namespace iox;

/**
 * @struct RadarHeader
 * @brief 雷达数据头部结构
 * 
 * 包含雷达数据包的元信息，实际雷达数据紧跟在头部之后
 */
struct RadarHeader {
    uint32_t payload_size;  // 有效载荷大小（字节数）
    uint32_t seq;           // 序列号，用于检测数据丢失和排序
};

/**
 * @struct CameraHeader
 * @brief 相机数据头部结构
 * 
 * 包含相机图像数据的元信息，实际图像数据紧跟在头部之后
 */
struct CameraHeader {
    uint32_t payload_size;  // 有效载荷大小（字节数）
    uint32_t seq;           // 序列号，用于检测数据丢失和排序
};

int main() {
    std::cout << "=== Multi Publisher (radar + camera) ===" << std::endl;

    // ========================= 雷达服务配置 =========================
    // 雷达数据特点：可变大小载荷，范围 1KB ~ 1MB
    // Chunk（数据块）总数必须满足：
    //   total_chunks > 订阅者数 × (队列容量 + 1) + 发布者在途数量
    // 这样可以确保订阅者不会错过数据，发布者也不会阻塞
    
    constexpr size_t RADAR_DATA_SIZE = 64 * 1024 * 1024;  // 共享内存池总大小：64MB
    // Chunk 大小 = 头部 + 最大载荷 + Chunk 头部管理信息
    constexpr size_t RADAR_CHUNK_SIZE = sizeof(RadarHeader) + 1024 * 1024 + sizeof(ChunkHeader);
    
    // 创建雷达共享内存管理器
    // 参数说明：
    //   "radar_service" - 服务名称，用于标识不同的服务
    //   RADAR_DATA_SIZE - 共享内存池的总大小
    //   RADAR_CHUNK_SIZE - 每个数据块（chunk）的大小
    ShmManager radarManager("radar_service", RADAR_DATA_SIZE, RADAR_CHUNK_SIZE);
    
    // 检查共享内存是否成功创建/连接
    if (!radarManager.isReady()) {
        std::cerr << "ShmManager not ready for service radar_service" << std::endl;
        return 1;
    }
    
    // 创建雷达发布者
    // Publisher 模板参数指定头部数据结构，实际数据紧跟在头部之后
    Publisher<RadarHeader> radarPub(&radarManager);

    // ========================= 相机服务配置 =========================
    // 相机数据特点：固定大小载荷，3.1MB（模拟一帧 640x480x4 的 RGBA 图像）
    // 相机数据通常比雷达数据大，因此需要更大的内存池
    
    constexpr size_t CAMERA_PAYLOAD = 3100 * 1024;       // 固定载荷大小：3.1MB
    constexpr size_t CAMERA_DATA_SIZE = 256 * 1024 * 1024; // 共享内存池总大小：256MB
    // Chunk 大小 = 头部 + 固定载荷 + Chunk 头部管理信息
    constexpr size_t CAMERA_CHUNK_SIZE = sizeof(CameraHeader) + CAMERA_PAYLOAD + sizeof(ChunkHeader);
    
    // 创建相机共享内存管理器
    ShmManager cameraManager("camera_service", CAMERA_DATA_SIZE, CAMERA_CHUNK_SIZE);
    
    // 检查共享内存是否成功创建/连接
    if (!cameraManager.isReady()) {
        std::cerr << "ShmManager not ready for service camera_service" << std::endl;
        return 1;
    }
    
    // 创建相机发布者
    Publisher<CameraHeader> cameraPub(&cameraManager);

    // ========================= 数据模拟器初始化 =========================
    
    // 创建随机数生成器
    // std::mt19937: Mersenne Twister 19937 算法，是一个高质量、快速的伪随机数生成器
    // std::random_device{}(): 用于提供随机种子，通常从硬件熵源获取
    // 这样可以保证每次运行程序时生成的随机序列不同
    std::mt19937 rng{std::random_device{}()};
    
    // 定义雷达载荷大小的均匀分布
    // 参数：最小值 1024 (1KB)，最大值 1024*1024 (1MB)
    // 用于模拟真实雷达数据的随机大小变化
    std::uniform_int_distribution<size_t> radarSizeDist(1024, 1024 * 1024);

    // 初始化消息序列号
    // 序列号用于：
    //   1. 检测数据丢失：如果订阅者发现序列号跳变，说明有数据包丢失
    //   2. 数据排序：如果使用多线程或多进程发布，可通过序列号恢复顺序
    uint32_t radarSeq = 0;   // 雷达数据序列号
    uint32_t cameraSeq = 0;  // 相机数据序列号

    // ========================= 主循环：持续发布数据 =========================
    
    while (true) {
        // ------------------------- 发布雷达数据 -------------------------
        
        // 步骤 1: 生成随机载荷大小
        size_t radarPayload = radarSizeDist(rng);
        
        // 步骤 2: 从共享内存池申请数据块（loan）
        // 参数：总分配大小 = 头部大小 + 实际载荷大小
        // 此处使用动态大小，每次申请的空间可能不同
        auto radarSample = radarPub.loan(sizeof(RadarHeader) + radarPayload);
        
        if (radarSample.isValid()) {
            // 分配成功，填充数据
            
            // 填充头部信息
            radarSample->payload_size = static_cast<uint32_t>(radarPayload);  // 记录当前载荷大小
            radarSample->seq = radarSeq++;  // 分配序列号并递增
            
            // 步骤 3: 填充载荷数据
            // 通过偏移指针获取载荷区域（跳过 RadarHeader）
            // reinterpret_cast<uint8_t*> 将指针转换为字节指针，以便进行字节级操作
            // operator->() 返回 Smart Chunk 内部的 ChunkHeader 指针
            auto* payload = reinterpret_cast<uint8_t*>(radarSample.operator->()) + sizeof(RadarHeader);
            // 使用 0xAB 作为雷达数据的特征字节填充
            // 在实际应用中，这里会填充真实的雷达点云数据或目标检测结果
            std::memset(payload, 0xAB, radarPayload);
            
            // 步骤 4: 发布数据到所有订阅者
            // publish() 会：
            //   - 将数据块引用放入每个订阅者的队列
            //   - 通过条件变量唤醒等待的订阅者
            //   - 释放 Publisher 对该 chunk 的所有权
            // 返回 false 表示队列已满，部分订阅者可能错过此数据
            if (!radarSample.publish()) {
                std::cerr << "Radar publish failed" << std::endl;
            }
        } else {
            // 分配失败的可能原因：
            //   - 订阅者处理速度太慢，导致所有 chunk 都被占用
            //   - 需要增加 DATA_SIZE 或减少发布频率
            //   - 订阅者数量过多，超出队列容量
            std::cerr << "Radar loan failed" << std::endl;
        }

        // ------------------------- 发布相机数据 -------------------------
        
        // 步骤 1: 从共享内存池申请数据块（loan）
        // 相机数据大小固定，每次申请相同大小的内存
        auto cameraSample = cameraPub.loan(sizeof(CameraHeader) + CAMERA_PAYLOAD);
        
        if (cameraSample.isValid()) {
            // 分配成功，填充数据
            
            // 填充头部信息
            cameraSample->payload_size = static_cast<uint32_t>(CAMERA_PAYLOAD);
            cameraSample->seq = cameraSeq++;  // 分配序列号并递增
            
            // 步骤 2: 填充载荷数据
            // 通过偏移指针获取载荷区域（跳过 CameraHeader）
            auto* payload = reinterpret_cast<uint8_t*>(cameraSample.operator->()) + sizeof(CameraHeader);
            // 使用 0xCD 作为相机数据的特征字节填充
            // 在实际应用中，这里会填充真实的图像数据（BGR/RGBA 格式等）
            std::memset(payload, 0xCD, CAMERA_PAYLOAD);
            
            // 步骤 3: 发布数据到所有订阅者
            if (!cameraSample.publish()) {
                std::cerr << "Camera publish failed" << std::endl;
            }
        } else {
            // 分配失败
            std::cerr << "Camera loan failed" << std::endl;
        }

        // ------------------------- 发布速率控制 -------------------------
        
        // 休眠 33 毫秒，约等于 30 FPS（每秒 30 帧）
        // 常见视频帧率：
        //   - 24 FPS: 电影标准
        //   - 30 FPS: 标准视频/摄像头
        //   - 60 FPS: 高帧率，通常用于游戏或专业应用
        // 33ms = 1000ms / 30 ≈ 33.33ms
        std::this_thread::sleep_for(std::chrono::milliseconds(33));
    }

    return 0;
}
