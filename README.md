# cpp-message-queue

[![CI](https://github.com/NIGHT-UI5/cpp-message-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/NIGHT-UI5/cpp-message-queue/actions/workflows/ci.yml)

`cpp-message-queue` 是一个运行在 Linux 上的 C++11 单节点消息代理。`broker` 通过 Muduo 处理并发 TCP 连接，`producer` 发布消息并等待确认，`consumer` 订阅队列、处理投递并发送 ACK。交换机、队列、绑定和待确认消息存放在 SQLite 中。

## 架构

```mermaid
flowchart LR
    Acceptor["主 Reactor / Acceptor"] -->|分配连接| IO["I/O EventLoop 池"]
    Producer["producer"] <-->|TCP| IO
    Consumer["consumer"] <-->|TCP| IO
    IO -->|请求与断线事件| FIFO["FIFO 任务队列"]
    FIFO --> Core["BrokerCore 单工作线程"]
    Core <-->|事务与恢复| DB[("SQLite WAL")]
    Core -->|按 session_id 发送| IO
```

I/O 线程负责拆帧和连接管理，工作线程独占路由表、消费状态和 SQLite 写连接。回包按 `session_id` 找到原连接，再交给该连接所属的 EventLoop 发送。客户端也有独立的 I/O 线程，`consumer` 的主线程从投递缓冲队列取消息，处理后同步发送 ACK。

### 协议与路由

每帧以 4 字节网络序无符号长度打头，后接 Protobuf `Envelope`，正文上限为 4 MiB。帧编解码器处理半包和粘包。长度为 0、超限或 Protobuf 解析失败会关闭连接。客户端用递增的非零 `request_id` 匹配 `Result`，主动推送的 `Delivery` 使用 `request_id=0`。

| 交换机 | 匹配方式 |
| --- | --- |
| Direct | 路由键与绑定键精确匹配 |
| Fanout | 投递到该交换机的所有绑定队列 |
| Topic | 用 `.` 分隔词段，`*` 匹配一个词段，`#` 匹配零个或多个词段 |

同一队列被多条规则命中时只生成一条队列引用。声明与绑定可以重复提交。交换机不存在返回 `NOT_FOUND`，没有匹配队列返回 `UNROUTABLE`。协议字段和错误码见 [proto/mq.proto](proto/mq.proto)。

### 持久化、流控与恢复

- **Publisher Confirm。** 在同一 SQLite 事务中写入一份 `messages` 正文以及每个目标队列的 `queue_entries` 引用，提交成功后回复 `OK`。默认 `WAL` 和 `synchronous=FULL`。
- **消费流控。** 每个队列在未达到各自 `prefetch` 上限的订阅者之间轮询。`delivery_tag` 在连接内递增。ACK 按连接和标签定位引用，事务删除后才回复成功。最后一个引用删掉时，同一事务清理正文。
- **至少一次投递。** 消费者断线时，未确认记录按原投递顺序回到队头。Broker 重启时按 `entry_id` 恢复 SQLite 中的未确认记录。两种恢复都设置 `redelivered=true`，下游可按业务 `message_id` 做幂等处理。
- **发布背压与 Group Commit。** 发布入队数上限默认 4096，满时返回 `BUSY`。ACK、声明和断线事件仍可入队。批量模式在同一个事务中提交 FIFO 中相邻的有效发布，可按条数或等待窗口截止，遇到控制任务时提前截止。

## 目录结构

```text
├── CMakeLists.txt                # CMake 构建配置、Muduo 源码依赖与 CTest 注册
├── proto/mq.proto                # Protobuf 协议定义（Envelope、错误码与交换机类型）
├── src/
│   ├── net/frame_codec.{h,cc}    # 4 字节定长帧头拆帧/组帧（处理 TCP 半包与粘包）
│   ├── net/broker_server.{h,cc}  # Muduo 多 I/O 线程服务端与 session_id/weak_ptr 会话管理
│   ├── broker/router.{h,cc}      # Direct、Fanout、Topic（* / #）路由匹配与声明校验
│   ├── broker/broker_core.{h,cc} # 单工作线程状态机、prefetch 轮询、背压与 Group Commit
│   ├── store/sqlite_store.{h,cc} # SQLite WAL 持久化、单正文引用计数清理与启动恢复
│   └── client/mq_client.{h,cc}   # 基于 EventLoopThread + TcpClient 的客户端通信封装
├── apps/                         # broker、producer、consumer 命令行入口
├── tests/                        # C++ 单元测试与 Python 多进程端到端测试（e2e_test.py）
└── bench/confirm_latency.py      # 单条提交与 Group Commit 吞吐及延迟对比压测脚本
```

## 构建与测试

在 Ubuntu 22.04 或 24.04 的项目根目录执行。编译器和开发库由 Ubuntu 管理，CMake 从固定 SHA-256 的官方源码包在构建目录中编译 `muduo_base` 和 `muduo_net`。 [Muduo v2.0.3](https://github.com/chenshuo/muduo/tree/v2.0.3)

```sh
sudo apt-get update
sudo apt-get install -y build-essential cmake ca-certificates libboost-dev \
  libprotobuf-dev protobuf-compiler libsqlite3-dev python3

cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build -j2
ctest --test-dir build --output-on-failure
```

已有 Muduo 源码归档时，在配置命令追加 `-DMQ_MUDUO_ARCHIVE=/绝对路径/muduo-v2.0.3.tar.gz`，CMake 会校验同一个 SHA-256。`mq.pb.cc` 和 `mq.pb.h` 由系统的 `protoc` 生成到构建目录。

CTest 覆盖协议与帧、真实 TCP 请求闭环、三种路由、SQLite 事务和恢复、Broker 流控与批量事务，以及真实进程的端到端验收。可用 `ctest --test-dir build -R e2e_test -V` 查看端到端测试的分项输出。

## 四终端演示

在四个终端进入项目根目录，选一个新数据库路径。以下命令使用 `./mq-demo.db`。

**终端 1 启动 Broker**

```sh
./build/broker --listen 127.0.0.1:9000 --db ./mq-demo.db &
broker_pid=$!
```

**终端 2 启动自动确认的积分消费者**

```sh
./build/consumer --addr 127.0.0.1:9000 --exchange orders --exchange-type topic \
  --queue points --binding-key 'order.*' --prefetch 1
```

**终端 3 启动暂缓确认的通知消费者**

```sh
./build/consumer --addr 127.0.0.1:9000 --exchange orders --exchange-type topic \
  --queue notice --binding-key 'order.paid' --prefetch 1 --hold-ack
```

**终端 4 等两个消费者输出 `READY` 后发布**

```sh
./build/producer --addr 127.0.0.1:9000 --exchange orders --routing-key 'order.paid' \
  --message-id pay-001 --body '{"order_id":42}'
```

两个消费者首次都输出 `redelivered=false`，`points` 随后打印 `ACK`。在终端 4 查询数据库，输出应只剩 `('notice', 'pay-001')`。

```sh
python3 - <<'PY'
import sqlite3

with sqlite3.connect("./mq-demo.db") as db:
    print(db.execute("""
        SELECT e.queue_name, m.message_id
        FROM queue_entries AS e JOIN messages AS m ON e.message_row_id = m.row_id
    """).fetchall())
PY
```

在终端 1 强杀并用同一数据库启动。

```sh
kill -9 "$broker_pid"
wait "$broker_pid" 2>/dev/null || true
./build/broker --listen 127.0.0.1:9000 --db ./mq-demo.db &
broker_pid=$!
```

重新启动终端 2 和 3 的消费者，并去掉终端 3 的 `--hold-ack`。只有 `notice` 会收到 `pay-001`，显示 `redelivered=true` 并自动 ACK。确认后再次重启 Broker、重新订阅，两端都只输出 `READY`，消息表和队列引用表均为空。

## Group Commit 实测

Release 实测环境为 Ubuntu 24.04 / WSL 2、Intel Core i5-12500H（16 个逻辑 CPU）、GCC 13.3 和 ext4。每种模式从新数据库启动，使用 4 个长连接生产者、2 个消费者、1 KiB 正文、`prefetch=32`、`synchronous=FULL`。每个生产者发布 1,500 条消息。

| 模式 | Confirm QPS | P50 (ms) | P99 (ms) | 确认数 | 错误 | BUSY |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 单条事务，`batch-size=1`、`linger-ms=0` | 2111.33 | 1.716 | 4.889 | 6000 | 0 | 0 |
| Group Commit，`batch-size=64`、`linger-ms=2` | 2554.18 | 1.227 | 4.714 | 6000 | 0 | 0 |

这组负载下 Group Commit 的确认吞吐提高约 21%。每个生产者一次等待一个发布确认。QPS 以开始启动生产者到收齐进程结果的总耗时计算。P50 和 P99 来自四个生产者的全部成功确认样本，单条延迟从调用同步发布接口到收到确认。脚本另外等待全部 ACK，并检查 SQLite 中的正文与队列引用已清空。

```sh
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release -j2
ctest --test-dir build-release --output-on-failure
python3 bench/confirm_latency.py --bin-dir build-release
```

要单独测一个生产者，在发布命令追加 `--count N`。该模式复用连接，输出确认数、P50/P99、错误和 `BUSY`。当 `N > 1` 时，消息 ID 依次追加 `-1`、`-2` 等后缀。三个程序均可使用 `--help` 查看参数。
