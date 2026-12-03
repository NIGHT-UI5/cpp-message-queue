# cpp-message-queue

[![CI](https://github.com/NIGHT-UI5/cpp-message-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/NIGHT-UI5/cpp-message-queue/actions/workflows/ci.yml)

一个基于 C++11、Muduo、Protobuf 与 SQLite3 实现的轻量级消息队列中间件（单节点 Broker），对标 RabbitMQ 的核心发布-订阅语义，运行于 Linux 环境。

项目包含三个命令行程序：`broker` 负责网络连接、消息路由、持久化与投递调度，`producer` 用于发布消息并等待落盘确认，`consumer` 负责声明拓扑、订阅消费并回传 ACK。

## 核心特性

- **多模式消息路由**：支持 `Direct`（精确匹配）、`Fanout`（广播）与 `Topic`（`.` 分段，`*` / `#` 通配符）三种交换机，同一队列命中多条绑定规则时自动去重。
- **高并发网络与二进制协议**：服务端基于 Muduo 主从 Reactor 模型处理并发连接，采用 `4 字节网络序长度头 + Protobuf Envelope` 解决 TCP 粘包与半包问题。
- **持久化与低写放大存储**：基于 SQLite WAL 模式持久化交换机、队列、绑定及消息数据；一条消息路由至多个队列时仅保存一份正文 BLOB 与多条轻量队列引用，待所有目标队列 ACK 后自动回收正文。
- **At-Least-Once 可靠投递**：支持发布事务确认（Publisher Confirm）、显式消费 ACK、消费者断线未确认消息保序回队及 Broker 崩溃重启恢复。
- **消费流控与发布背压**：支持消费端 `prefetch` 窗口流控与轮询调度以隔离慢消费者；发布队列满时直接返回 `BUSY` 背压，且不阻塞 ACK 与断线回收事件。
- **Group Commit 批量提交**：支持按条数与等待窗口将相邻发布合并至同一 SQLite 事务提交，降低 `synchronous=FULL` 下的同步刷盘开销。

## 架构设计

```mermaid
flowchart LR
    Acceptor["主 Reactor / Acceptor"] -->|分发连接| IO["I/O EventLoop 线程池"]
    Producer["producer"] <-->|TCP| IO
    Consumer["consumer"] <-->|TCP| IO
    IO -->|请求与断线事件| FIFO["FIFO 任务队列"]
    FIFO --> Core["BrokerCore 单工作线程"]
    Core <-->|事务与恢复| DB[("SQLite WAL")]
    Core -->|按 session_id 回包| IO
```

- **线程模型**：Muduo I/O 线程池负责连接管理与帧编解码，单工作线程（`BrokerCore`）独占路由表、投递状态机和 SQLite 写连接，避免写锁竞争。每条连接分配递增的 `session_id` 并以 `weak_ptr` 索引，回包时切回原连接所属 `EventLoop` 发送，避免连接断开并复用 fd 时发生串包。
- **客户端并发**：`MqClient` 内置独立 I/O 线程处理收发，`consumer` 主线程从本地阻塞队列取出 `Delivery` 处理后再同步发送 ACK，避免在网络回调线程中阻塞等待回包造成死锁。

### 通信协议与路由规则

每帧由 **4 字节无符号长度前缀（网络字节序）** 和 **Protobuf `Envelope`** 组成，单帧正文上限 4 MiB；遇到零长度、超限或反序列化失败的连接将直接关闭。客户端通过递增的非零 `request_id` 关联请求与 `Result`，服务端主动推送的 `Delivery` 固定使用 `request_id = 0`。具体字段与错误码见 [proto/mq.proto](proto/mq.proto)。

| 交换机类型 | 路由匹配规则 |
| --- | --- |
| `DIRECT` | 路由键与绑定键完全一致时命中 |
| `FANOUT` | 忽略路由键，广播至该交换机下所有绑定队列 |
| `TOPIC` | 按 `.` 切分词段，`*` 匹配单个词段，`#` 匹配零个或多个词段 |

声明交换机、队列及绑定均支持幂等重试；若以不同类型重复声明同名交换机则返回 `TYPE_CONFLICT`，交换机不存在返回 `NOT_FOUND`，无匹配队列时返回 `UNROUTABLE` 且不落盘。

### 持久化、流控与崩溃恢复

- **发布确认与引用存储**：发布消息时在单个 SQLite 事务内写入一份 `messages` 正文及各目标队列的 `queue_entries` 记录（内存侧多队列共享同一份 `shared_ptr` 负载），事务提交成功后才向生产者回复 `OK`。数据库默认开启外键、`WAL` 及 `synchronous=FULL`。
- **消费流控与 ACK**：队列在未达到各自 `prefetch` 上限的订阅者之间轮询投递，每条连接独立维护递增 `delivery_tag`。收到 ACK 后先在事务中删除对应的 `queue_entries` 记录，若通过 `message_row_id` 索引确认已无其他队列引用，则在同一事务中删除 `messages` 正文。
- **断线重投与重启恢复**：消费者异常断线时，其未确认消息会按原投递顺序放回队头并标记 `redelivered=true`；Broker 进程崩溃重启后，会按 `entry_id` 顺序从 SQLite 恢复剩余未确认记录（同样标记 `redelivered=true`），下游业务可结合 `message_id` 实现幂等消费。
- **背压与 Group Commit**：待处理发布任务默认上限为 4096，超限时直接返回 `BUSY`，同时保证 ACK、声明和断线事件不受限以防死锁。开启批量提交后，工作线程会将队列中连续的发布请求按条数（`--batch-size`）或时间窗（`--linger-ms`）合并进同一事务提交，遇到控制或 ACK 任务则立即截断提交以维持顺序。

## 目录结构

```text
├── CMakeLists.txt                # CMake 构建配置、Muduo 依赖管理与 CTest 注册
├── proto/mq.proto                # Protobuf 协议定义（Envelope、错误码与交换机类型）
├── src/
│   ├── net/frame_codec.{h,cc}    # 4 字节定长帧头编解码（处理 TCP 粘包与半包）
│   ├── net/broker_server.{h,cc}  # Muduo 多 I/O 线程服务端与 session_id/weak_ptr 会话管理
│   ├── broker/router.{h,cc}      # Direct、Fanout、Topic（* / #）路由匹配与声明校验
│   ├── broker/broker_core.{h,cc} # 单工作线程状态机、prefetch 轮询、背压与 Group Commit
│   ├── store/sqlite_store.{h,cc} # SQLite WAL 持久化、单正文引用清理与启动恢复
│   └── client/mq_client.{h,cc}   # 基于 EventLoopThread + TcpClient 的客户端封装
├── apps/                         # broker、producer、consumer 命令行入口
├── tests/                        # C++ 单元测试与 Python 多进程端到端测试（e2e_test.py）
└── bench/confirm_latency.py      # 单条提交与 Group Commit 吞吐/延迟对比压测脚本
```

## 构建与测试

在 Ubuntu 22.04 / 24.04 环境下安装基础编译依赖后即可直接构建。CMake 会自动拉取并校验 [Muduo v2.0.3](https://github.com/chenshuo/muduo/tree/v2.0.3) 官方源码包（SHA-256 校验），仅编译所需的 `muduo_base` 与 `muduo_net`，Protobuf 代码则由系统 `protoc` 自动生成至构建目录：

```sh
sudo apt-get update
sudo apt-get install -y build-essential cmake ca-certificates libboost-dev \
  libprotobuf-dev protobuf-compiler libsqlite3-dev python3

cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j2
ctest --test-dir build --output-on-failure
```

离线环境或本地已有 Muduo 源码包时，可在配置阶段追加 `-DMQ_MUDUO_ARCHIVE=/绝对路径/muduo-v2.0.3.tar.gz` 跳过下载。

CTest 包含 6 组 C++ 单元测试（协议、拆帧、真实 TCP 闭环、三种路由、SQLite 事务恢复、Broker 状态机与背压/批处理）及 1 组 Python 真实进程端到端测试，可使用 `ctest --test-dir build -R e2e_test -V` 查看端到端分项输出。

## 快速演示（四终端崩溃恢复）

下面通过四个终端演示 Topic 多路路由、独立 ACK 与 `kill -9` 强杀后的消息恢复（使用全新数据库 `./mq-demo.db`）：

**终端 1：启动 Broker**

```sh
./build/broker --listen 127.0.0.1:9000 --db ./mq-demo.db &
broker_pid=$!
```

**终端 2：启动积分消费者（订阅 `order.*`，自动 ACK）**

```sh
./build/consumer --addr 127.0.0.1:9000 --exchange orders --exchange-type topic \
  --queue points --binding-key 'order.*' --prefetch 1
```

**终端 3：启动通知消费者（订阅 `order.paid`，开启 `--hold-ack` 模拟暂未确认）**

```sh
./build/consumer --addr 127.0.0.1:9000 --exchange orders --exchange-type topic \
  --queue notice --binding-key 'order.paid' --prefetch 1 --hold-ack
```

**终端 4：待两个消费者均输出 `READY` 后发布消息**

```sh
./build/producer --addr 127.0.0.1:9000 --exchange orders --routing-key 'order.paid' \
  --message-id pay-001 --body '{"order_id":42}'
```

此时两个消费者都会收到 `pay-001`（`redelivered=false`），其中 `points` 自动完成 ACK，`notice` 保持未确认。查询 SQLite 可见磁盘中仅保留 `notice` 的引用记录：

```sh
python3 - <<'PY'
import sqlite3

with sqlite3.connect("./mq-demo.db") as db:
    print(db.execute("""
        SELECT e.queue_name, m.message_id
        FROM queue_entries AS e JOIN messages AS m ON e.message_row_id = m.row_id
    """).fetchall())
PY
# 预期输出：[('notice', 'pay-001')]
```

随后在终端 1 强杀 Broker 并使用同一数据库重启：

```sh
kill -9 "$broker_pid"
wait "$broker_pid" 2>/dev/null || true
./build/broker --listen 127.0.0.1:9000 --db ./mq-demo.db &
broker_pid=$!
```

重新启动终端 2 和终端 3 的消费者（这次去掉终端 3 的 `--hold-ack`），可以看到 `points` 不再重复消费，只有 `notice` 重新收到 `pay-001`（`redelivered=true`）并自动 ACK。确认完成后再次重启 Broker，消息表与队列引用表均已清空。

## 性能压测（Group Commit）

在 Release 构建下使用 [bench/confirm_latency.py](bench/confirm_latency.py) 对比单条提交与 Group Commit 的持久化确认性能：

- **测试环境**：Ubuntu 24.04（WSL 2 / ext4）、Intel Core i5-12500H、GCC 13.3
- **测试参数**：4 个长连接生产者、2 个实时消费者（`prefetch=32`）、1 KiB 消息体、`synchronous=FULL`，每生产者同步发送 1,500 条（总计 6,000 条），结束后校验所有消息完成 ACK 且数据库表清空

| 提交模式 | Confirm QPS | P50 延迟 (ms) | P99 延迟 (ms) | 成功确认 | 错误数 | BUSY |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 单条事务（`batch-size=1, linger-ms=0`） | 2111.33 | 1.716 | 4.889 | 6000 | 0 | 0 |
| Group Commit（`batch-size=64, linger-ms=2`） | 2554.18 | 1.227 | 4.714 | 6000 | 0 | 0 |

在该负载下，Group Commit 将确认吞吐提升了约 21%，P50 确认延迟下降约 28%。由于 `producer` 当前采用单连接同步等待确认（4 并发下同时在途发布上限为 4 条），且消费端实时回传的 ACK 事务会在 FIFO 队列中与发布任务交替执行，实际单批合并条数较小；进一步扩大生产并发或引入异步流水线发布与批量 ACK 事务后，批提交的吞吐增益会更明显。

复现压测命令：

```sh
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j2
ctest --test-dir build-release --output-on-failure
python3 bench/confirm_latency.py --bin-dir build-release
```

如需单连接压测，可直接在 `producer` 命令后附加 `--count N`（复用长连接连续发布并输出确认统计）。三个命令行程序的完整参数说明均可通过 `--help` 查看。
