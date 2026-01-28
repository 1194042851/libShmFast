# Light Iceoryx

一个极简的共享内存 Pub/Sub 实验工程，用来学习 iceoryx 的核心思想：
在一个"管理区 + 数据区"的共享内存里，用固定 chunk 池、相对指针、引用计数和 SPSC 队列构建零拷贝传输。

本文档完整描述当前项目的设计核心、原理、使用方式、注意事项，以及项目内为规避隐蔽问题所做的"小巧思"。

## 设计核心与原理

### 整体结构

共享内存分为两段：

- **管理区（management shm）**：存放元数据与控制结构。
- **数据区（data shm）**：存放实际的 chunk 数据池。

核心类型：

- `ShmManager`：创建/打开共享内存、初始化池、分配/释放 chunk、分发给订阅者。
- `ChunkHeader`：chunk 头，包含大小、状态、引用计数、序列号等。
- `RelativePointer`：在共享内存中使用相对地址，跨进程可解析。
- `SubscriberPort`：每个订阅者一个 SPSC 队列，保存 chunk 相对指针。
- `ConditionVariableData`：跨进程通知订阅者。

### 数据流

1. **发布者 `loan()`** 从空闲链表拿到一个 chunk，写入 payload。
2. **`dispatchChunk()`** 为每个活跃订阅者 `addRef()`，把 chunk 指针推入其 SPSC 队列。
3. **订阅者 `receive()`** 从队列取出指针，解析 payload。
4. **订阅者 `release()`** 释放引用，引用计数归零时回收进池。

### 关键机制

- **固定大小 chunk 池**：避免频繁分配、便于零拷贝。
- **引用计数**：一个 chunk 可被多个订阅者同时持有。
- **相对指针**：进程间共享同一段内存，但基址不同。
- **SPSC 队列**：每个订阅者一个队列，减少锁竞争。

## 目录结构

```
light_iceoryx/
├── include/light_iceoryx/   # 核心头文件
│   ├── types.hpp            # 基础类型定义
│   ├── relative_pointer.hpp # 相对指针
│   ├── chunk_header.hpp     # Chunk 头部
│   ├── spsc_fifo.hpp        # SPSC 队列
│   ├── condition_variable_data.hpp  # 条件变量
│   ├── shm_manager.hpp      # 共享内存管理器
│   ├── publisher.hpp        # 发布者
│   ├── subscriber.hpp       # 订阅者
│   └── subscriber.inl       # 订阅者模板实现
├── src/
│   └── shm_manager.cpp      # 共享内存管理器实现
├── examples/                # 示例程序
│   ├── publisher_example.cpp
│   ├── subscriber_example.cpp
│   ├── multi_pub.cpp
│   └── multi_sub.cpp
├── CMakeLists.txt
├── build.sh
└── README.md
```

## 使用方法

### 构建

```bash
mkdir -p build && cd build
cmake ..
make -j
```

或使用构建脚本：

```bash
./build.sh
```

### 示例运行

#### 单服务示例

```bash
# 终端 1：启动发布者
./build/publisher_example

# 终端 2：启动订阅者
./build/subscriber_example demo_service
```

#### 多服务示例（雷达 + 相机）

```bash
# 终端 1：启动多服务发布者
./build/multi_pub

# 终端 2：订阅雷达服务
./build/multi_sub radar

# 终端 3：订阅相机服务
./build/multi_sub camera
```

### 测试

测试程序已移至项目根目录的 `tests/` 目录，详见 [tests/README.md](../tests/README.md)。

```bash
# 运行单元测试
cd ../tests
mkdir -p build && cd build
cmake .. && make -j
rm -f /dev/shm/iox_* && ./unit_tests

# 运行性能测试
cd ../tests
./scripts/run_all_tests.sh
```

### 清理共享内存

```bash
rm -f /dev/shm/iox_*
```

## 注意事项

- **发布/订阅必须一致的 chunkSize**。不同 chunkSize 访问同一 service 会导致错位解析或越界。
- **订阅端必须释放**。未释放会一直占用 chunk，导致发布端 `loan()` 失败。
- **共享内存段可能残留**。异常退出后可能需要手动清理 `/dev/shm/iox_*`。
- **示例程序已加入 isReady 检查**，避免初始化失败后继续使用。

## 小巧思与隐蔽问题（含示例）

下面列出项目中为避免隐蔽问题做的关键处理，每条都有例子。

### 1) 管理区初始化竞态

**问题**：两个进程同时打开已存在但未初始化的管理区，可能读到未初始化的数据结构。
**处理**：`m_initialized` + CAS 争抢初始化权，其他进程等待完成。
**例子**：

- 进程 A 创建管理区但崩溃，`m_initialized=false`。
- 进程 B 打开管理区，检测未初始化，CAS 成功后重新初始化。

### 2) `m_chunkSize` 同步不一致

**问题**：不同进程使用不同 `chunkSize` 连接同一 service，容易产生错位解析或越界。
**处理**：管理区记录 `m_chunkSize`，一旦不一致，直接失败返回（不再仅警告）。
**例子**：

- 进程 A 使用 `chunkSize=4MB` 创建服务。
- 进程 B 使用 `chunkSize=3MB` 连接。
- 旧实现只打印警告继续运行，B 写的 chunk 会被 A 以 4MB 边界解析，导致错位或崩溃。
- 现在 B 会直接失败退出，避免隐患。

### 3) 队列丢旧只能控制队列，不保证池可持续

**问题**：`tryPushOrPopOldest()` 只能保证队列不增长，但订阅者取出后不释放，会持续占用 chunk。
最终池耗尽，发布端 `loan()` 失败。
**处理**：订阅端增加"自动释放上一条样本"机制，保证每个订阅者在手最多 1 条。
**例子**：

- 池 30 个 chunk，队列容量 5，2 个订阅者。
- 订阅者 A 每次 `receive()` 后不 `release()`。
- 旧逻辑：A 持有的 chunk 不断累积，几十个 chunk 被占满，发布端开始 `loan()` 失败。
- 新逻辑：每次 `receive()` 前自动释放上一条，A 最多持有 1 个 chunk，池可持续。

### 4) 发布端分发与丢旧策略

**问题**：订阅者队列满时，若直接丢当前新样本，实时性变差；若不释放旧样本引用，会造成引用泄露。
**处理**：队列满时丢最旧并释放其引用，再推最新样本。
**例子**：

- 订阅者队列满，推送新样本失败。
- 旧样本被弹出并 `releaseRef()`，确保引用计数一致。

### 5) "失败但继续用"的隐蔽风险

**问题**：共享内存初始化失败，但业务仍继续使用对象，可能导致空指针访问或错误写入。
**处理**：`ShmManager::isReady()` 对外暴露状态，示例代码在启动时检查并退出。
**例子**：

- `chunkSize` 不一致导致 `ShmManager` 初始化失败。
- 示例程序检测 `!isReady()` 立即退出，不再进入发布循环。

### 6) chunkSize 与 payload 的一致性

**问题**：payload 太大时仍尝试分配，会越界写入数据区。
**处理**：`allocateChunk()` 检查 `payload <= m_chunkSize - sizeof(ChunkHeader)`。
**例子**：

- 请求 3000B，但 chunk 只支持 2048B。
- 分配直接失败，避免越界。

### 7) releaseRef 双重回收保护

**问题**：引用计数已为 0 时再次调用 `releaseRef()` 会导致下溢，返回值看起来像"递减到 0"，触发双重回收。
**处理**：使用 CAS 操作和哨兵值 `RELEASE_REF_ALREADY_ZERO` 区分"递减到 0"和"已经是 0"。
**例子**：

- chunk 引用计数已为 0，被错误地再次 `releaseRef()`。
- 旧实现返回 0，调用方误以为是最后一个引用，再次回收导致双重释放。
- 新实现返回哨兵值，调用方识别后不做任何操作。

## 设计要点（总结）

- "数据区固定 chunk 池 + 引用计数"保证零拷贝与多订阅共享。
- "管理区元数据 + 相对指针"保证跨进程一致性。
- "SPSC 队列 + 条件变量"保证低开销通知。
- "严格一致性校验"避免隐蔽跨进程错位。
- "哨兵值保护"防止引用计数下溢导致的双重回收。

## 使用建议

- **所有进程必须使用相同的 `chunkSize` 与协议结构**。
- 订阅端推荐依赖自动释放机制，或显式调用 `release()`。
- 若业务需要同时持有多帧，需自行实现 "在手上限" 或采用 RAII 句柄模式。
- 性能测试可参考 `tests/results/` 中的测试结果。
