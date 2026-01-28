#include "light_iceoryx/subscriber.hpp"
#include <cstdint>
#include <iostream>
#include <thread>

using namespace iox;

struct RadarHeader {
    uint32_t payload_size;
    uint32_t seq;
};

struct CameraHeader {
    uint32_t payload_size;
    uint32_t seq;
};

int main(int argc, char* argv[]) {
    std::cout << "=== Multi Subscriber ===" << std::endl;

    std::string mode = (argc > 1) ? argv[1] : "radar";
    if (mode == "radar") {
        Subscriber<RadarHeader> sub("radar_service");
        if (!sub.getHeader() || !sub.getDataBase()) {
            std::cerr << "Subscriber not ready for service: radar_service" << std::endl;
            return 1;
        }
        std::cout << "Subscribed to radar_service" << std::endl;
        while (true) {
            if (!sub.wait()) {
                continue;
            }
            ChunkHeader* chunk = nullptr;
            if (sub.receive(chunk) && chunk) {
                auto* header = reinterpret_cast<RadarHeader*>(chunk->getUserPayload());
                std::cout << "Radar seq=" << header->seq
                          << " payload_size=" << header->payload_size << std::endl;
                sub.release(chunk);
            }
        }
    } else if (mode == "camera") {
        Subscriber<CameraHeader> sub("camera_service");
        if (!sub.getHeader() || !sub.getDataBase()) {
            std::cerr << "Subscriber not ready for service: camera_service" << std::endl;
            return 1;
        }
        std::cout << "Subscribed to camera_service" << std::endl;
        while (true) {
            if (!sub.wait()) {
                continue;
            }
            ChunkHeader* chunk = nullptr;
            if (sub.receive(chunk) && chunk) {
                auto* header = reinterpret_cast<CameraHeader*>(chunk->getUserPayload());
                std::cout << "Camera seq=" << header->seq
                          << " payload_size=" << header->payload_size << std::endl;
                sub.release(chunk);
            }
        }
    } else {
        std::cerr << "Usage: multi_sub [radar|camera]" << std::endl;
        return 1;
    }

    return 0;
}
