#include "light_iceoryx/publisher.hpp"
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <random>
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

int main() {
    std::cout << "=== Multi Publisher (radar + camera) ===" << std::endl;

    // Radar service: variable payload 1K..1M
    // chunk总数  >  订阅者数 × (有效队列容量 + 1)  + 发布者在途数量
    constexpr size_t RADAR_DATA_SIZE = 64 * 1024 * 1024; // 64MB pool
    constexpr size_t RADAR_CHUNK_SIZE = sizeof(RadarHeader) + 1024 * 1024 + sizeof(ChunkHeader);
    ShmManager radarManager("radar_service", RADAR_DATA_SIZE, RADAR_CHUNK_SIZE);
    if (!radarManager.isReady()) {
        std::cerr << "ShmManager not ready for service radar_service" << std::endl;
        return 1;
    }
    Publisher<RadarHeader> radarPub(&radarManager);

    // Camera service: fixed payload 3.1MB
    // chunk总数  >  订阅者数 × (有效队列容量 + 1)  + 发布者在途数量
    constexpr size_t CAMERA_PAYLOAD = 3100 * 1024; // 3.1MB
    constexpr size_t CAMERA_DATA_SIZE = 256 * 1024 * 1024; // 256MB pool
    constexpr size_t CAMERA_CHUNK_SIZE = sizeof(CameraHeader) + CAMERA_PAYLOAD + sizeof(ChunkHeader);
    ShmManager cameraManager("camera_service", CAMERA_DATA_SIZE, CAMERA_CHUNK_SIZE);
    if (!cameraManager.isReady()) {
        std::cerr << "ShmManager not ready for service camera_service" << std::endl;
        return 1;
    }
    Publisher<CameraHeader> cameraPub(&cameraManager);

    std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<size_t> radarSizeDist(1024, 1024 * 1024);

    uint32_t radarSeq = 0;
    uint32_t cameraSeq = 0;

    while (true) {
        // Radar publish
        size_t radarPayload = radarSizeDist(rng);
        auto radarSample = radarPub.loan(sizeof(RadarHeader) + radarPayload);
        if (radarSample.isValid()) {
            radarSample->payload_size = static_cast<uint32_t>(radarPayload);
            radarSample->seq = radarSeq++;
            auto* payload = reinterpret_cast<uint8_t*>(radarSample.operator->()) + sizeof(RadarHeader);
            std::memset(payload, 0xAB, radarPayload);
            if (!radarSample.publish()) {
                std::cerr << "Radar publish failed" << std::endl;
            }
        } else {
            std::cerr << "Radar loan failed" << std::endl;
        }

        // Camera publish
        auto cameraSample = cameraPub.loan(sizeof(CameraHeader) + CAMERA_PAYLOAD);
        if (cameraSample.isValid()) {
            cameraSample->payload_size = static_cast<uint32_t>(CAMERA_PAYLOAD);
            cameraSample->seq = cameraSeq++;
            auto* payload = reinterpret_cast<uint8_t*>(cameraSample.operator->()) + sizeof(CameraHeader);
            std::memset(payload, 0xCD, CAMERA_PAYLOAD);
            if (!cameraSample.publish()) {
                std::cerr << "Camera publish failed" << std::endl;
            }
        } else {
            std::cerr << "Camera loan failed" << std::endl;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(33)); // ~30 FPS
    }

    return 0;
}
