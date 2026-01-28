#include "light_iceoryx/publisher.hpp"
#include <iostream>
#include <thread>
#include <chrono>
#include <cstring>

using namespace iox;

// 定义消息数据结构
struct Message {
    int id;
    char text[128];
    double value;

    Message() : id(0), value(0.0) {
        std::memset(text, 0, sizeof(text));
    }

    Message(int i, const char* t, double v) : id(i), value(v) {
        std::strncpy(text, t, sizeof(text) - 1);
        text[sizeof(text) - 1] = '\0';
    }
};

int main() {
    std::cout << "=== Publisher Example ===" << std::endl;

    // 创建共享内存管理器（相当于 RouDi 功能集成在 Publisher 进程中）
    // 参数：服务名称, 数据区大小, 单个 chunk 大小（包含头部）；此处按消息大小配置
    constexpr size_t DATA_SIZE = 1024 * 1024;  // 1MB
    constexpr size_t CHUNK_SIZE = sizeof(Message) + sizeof(ChunkHeader);
    ShmManager shmManager("demo_service", DATA_SIZE, CHUNK_SIZE);
    if (!shmManager.isReady()) {
        std::cerr << "ShmManager not ready for service demo_service" << std::endl;
        return 1;
    }

    // 创建发布者
    Publisher<Message> publisher(&shmManager);

    std::cout << "Publisher started, sending messages..." << std::endl;

    // 发送消息循环
    int counter = 0;
    while (true) {
        // 申请一个 chunk
        auto sample = publisher.loan();
        if (!sample.isValid()) {
            std::cerr << "Failed to allocate chunk" << std::endl;
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }

        // 填充数据
        sample->id = counter;
        std::snprintf(sample->text, sizeof(sample->text), "Hello from publisher! Message #%d", counter);
        sample->value = counter * 1.5;

        std::cout << "Publishing: ID=" << sample->id << ", Text=" << sample->text << ", Value=" << sample->value << std::endl;

        // 发布数据
        if (!sample.publish()) {
            std::cerr << "Failed to publish sample" << std::endl;
        }

        counter++;

        // 等待 1 秒
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    return 0;
}
