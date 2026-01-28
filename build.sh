#!/bin/bash

# 编译脚本

# set -e（需要时可打开严格模式）

# 检查是否在正确的目录
if [ ! -f "CMakeLists.txt" ]; then
    echo "Error: CMakeLists.txt not found. Please run this script in the light_iceoryx directory."
    exit 1
fi

# 创建构建目录
mkdir -p build
cd build

# 运行 CMake
cmake ..

# 编译
make -j$(nproc)

echo "Build completed successfully!"
echo ""
echo "Executable files:"
ls -lh publisher_example subscriber_example 2>/dev/null || echo "No executables found"
