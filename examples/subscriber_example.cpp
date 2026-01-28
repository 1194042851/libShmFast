#include "light_iceoryx/subscriber.hpp"
#include <iostream>
#include <thread>
#include <cstring>

using namespace iox;

// 定义消息数据结构（必须与 Publisher 中的定义一致）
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

int main(int argc, char* argv[]) {
    std::cout << "=== Subscriber Example ===" << std::endl;

    // 订阅指定服务
    std::string serviceName = (argc > 1) ? argv[1] : "demo_service";

    // 创建订阅者（会连接到共享内存）
    Subscriber<Message> subscriber(serviceName);
    if (!subscriber.getHeader() || !subscriber.getDataBase()) {
        std::cerr << "Subscriber not ready for service: " << serviceName << std::endl;
        return 1;
    }

    std::cout << "Subscriber connected to service: " << serviceName << std::endl;
    std::cout << "Waiting for messages..." << std::endl;

    // 接收消息循环
    int msgCount = 0;
    while (msgCount < 10000) {  // 只接收 10000 条消息用于测试
        // 等待通知
        if (!subscriber.wait()) {
            std::cerr << "Wait failed" << std::endl;
            continue;
        }

        // 尝试接收数据
        ChunkHeader* chunk = nullptr;
        if (subscriber.receive(chunk) && chunk) {
            // 获取用户数据
            Message* msg = reinterpret_cast<Message*>(chunk->getUserPayload());

            std::cout << "Received: ID=" << msg->id << ", Text=" << msg->text << ", Value=" << msg->value << std::endl;
            msgCount++;

            // 使用完释放，归还给内存池
            subscriber.release(chunk);
        }
    }

    std::cout << "Received " << msgCount << " messages. Exiting." << std::endl;

    return 0;
}
