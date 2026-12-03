#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <unordered_map>

#include <muduo/net/Callbacks.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/net/InetAddress.h>

#include "mq.pb.h"

namespace muduo {
namespace net {
class TcpClient;
}
}

namespace mq {

class MqClient {
 public:
  using Timeout = std::chrono::milliseconds;
  enum class PopStatus { kDelivery, kTimeout, kDisconnected };

  explicit MqClient(const muduo::net::InetAddress& address);
  ~MqClient();

  bool WaitConnected(Timeout timeout);
  // Call from business threads. The I/O thread only dispatches replies and deliveries.
  Result Request(Envelope request, Timeout timeout = std::chrono::seconds(5));
  PopStatus PopDelivery(Delivery* delivery, Timeout timeout);

 private:
  struct Pending {
    std::condition_variable ready;
    Result result;
    bool completed = false;
  };

  void OnConnection(const muduo::net::TcpConnectionPtr& connection);
  bool OnEnvelope(Envelope&& envelope);

  std::mutex mutex_;
  std::condition_variable state_changed_;
  muduo::net::TcpConnectionPtr connection_;
  bool disconnected_ = false;
  std::uint64_t next_request_id_ = 1;
  std::unordered_map<std::uint64_t, std::shared_ptr<Pending>> pending_;
  std::deque<Delivery> deliveries_;

  muduo::net::EventLoopThread io_thread_;
  muduo::net::EventLoop* const loop_;
  std::unique_ptr<muduo::net::TcpClient> client_;
};

}  // namespace mq
