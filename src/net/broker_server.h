#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <unordered_map>

#include <muduo/net/TcpServer.h>

#include "mq.pb.h"

namespace mq {

class BrokerServer {
 public:
  using RequestHandler = std::function<ErrorCode(std::uint64_t, Envelope)>;
  using CloseHandler = std::function<void(std::uint64_t)>;

  BrokerServer(muduo::net::EventLoop* loop, const muduo::net::InetAddress& address,
               int io_threads, RequestHandler on_request, CloseHandler on_close);

  void Start();
  void Send(std::uint64_t session_id, Envelope envelope);

 private:
  void OnConnection(const muduo::net::TcpConnectionPtr& connection);
  void OnMessage(const muduo::net::TcpConnectionPtr& connection, muduo::net::Buffer* input);

  RequestHandler on_request_;
  CloseHandler on_close_;
  std::atomic<std::uint64_t> next_session_{1};
  std::mutex sessions_mutex_;
  std::unordered_map<std::uint64_t, std::weak_ptr<muduo::net::TcpConnection>> sessions_;
  // TcpServer joins the I/O threads before the callbacks and session table are destroyed.
  muduo::net::TcpServer server_;
};

}  // namespace mq
