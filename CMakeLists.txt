cmake_minimum_required(VERSION 3.10)
project(light_iceoryx CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 查找所需依赖
find_package(Threads REQUIRED)

# 头文件目录
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

# 源文件（其他实现都在头文件中）
set(SOURCES
    src/shm_manager.cpp
)

# 生成库
add_library(light_iceoryx SHARED ${SOURCES})
target_link_libraries(light_iceoryx Threads::Threads rt)

# 示例：publisher
add_executable(publisher_example examples/publisher_example.cpp)
target_link_libraries(publisher_example light_iceoryx Threads::Threads)

# 示例：subscriber
add_executable(subscriber_example examples/subscriber_example.cpp)
target_link_libraries(subscriber_example light_iceoryx Threads::Threads)

# 示例：multi publisher/subscriber
add_executable(multi_pub examples/multi_pub.cpp)
target_link_libraries(multi_pub light_iceoryx Threads::Threads)

add_executable(multi_sub examples/multi_sub.cpp)
target_link_libraries(multi_sub light_iceoryx Threads::Threads)

# 注意：测试程序已移至 tests/ 目录，使用 tests/CMakeLists.txt 构建
