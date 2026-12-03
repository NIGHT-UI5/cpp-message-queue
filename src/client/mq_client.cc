#include "client/mq_client.h"

#include <future>
#include <utility>

#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpClient.h>
#include <muduo/net/TcpConnection.h>

#include "net/frame_codec.h"

namespace mq {
namespace {

Result Error(ErrorCode code, const char* detail) {
  Result result;
  result.set_code(code);
  result.set_detail(detail);
  return result;
}

}  // namespace

MqClient::MqClient(const muduo::net::InetAddress& address)
    : loop_(io_thread_.startLoop()),
      client_(new muduo::net::TcpClient(loop_, address, "mq-client")) {
  client_->setConnectionCallback(
      [this](const muduo::net::TcpConnectionPtr& connection) { OnConnection(connection); });
  client_->setMessageCallback(
      [this](const muduo::net::TcpConnectionPtr& connection, muduo::net::Buffer* input,
             muduo::Timestamp) {
        if (!FrameCodec::Decode(*input, [this](Envelope&& message) {
              return OnEnvelope(std::move(message));
            })) {
          connection->forceClose();
        }
      });
  client_->connect();
}

MqClient::~MqClient() {
  auto closed = std::make_shared<std::promise<void>>();
  auto finished = closed->get_future();
  loop_->queueInLoop([this, closed] {
    const auto connection = client_->connection();
    if (connection) {
      connection->setConnectionCallback(muduo::net::defaultConnectionCallback);
      connection->setMessageCallback(muduo::net::defaultMessageCallback);
      connection->forceClose();
    }
    client_.reset();
    // Muduo schedules socket/channel removal from its close and connector-stop callbacks.
    loop_->queueInLoop([this, closed] {
      loop_->queueInLoop([closed] { closed->set_value(); });
    });
  });
  finished.wait();
}

bool MqClient::WaitConnected(Timeout timeout) {
  std::unique_lock<std::mutex> lock(mutex_);
  state_changed_.wait_for(lock, timeout, [this] { return connection_ || disconnected_; });
  return static_cast<bool>(connection_);
}

Result MqClient::Request(Envelope request, Timeout timeout) {
  std::unique_lock<std::mutex> lock(mutex_);
  if (!connection_) {
    return Error(PROTOCOL_ERROR, "connection closed");
  }
  const auto request_id = next_request_id_++;
  request.set_request_id(request_id);

  auto frame = std::make_shared<std::string>();
  if (!FrameCodec::Encode(request, frame.get())) {
    return Error(BAD_REQUEST, "request cannot fit in a protocol frame");
  }

  auto pending = std::make_shared<Pending>();
  pending_.emplace(request_id, pending);
  const auto connection = connection_;
  loop_->queueInLoop([connection, frame] {
    if (connection->connected()) {
      connection->send(*frame);
    }
  });

  const bool replied = pending->ready.wait_for(lock, timeout, [&] { return pending->completed; });
  pending_.erase(request_id);
  if (!replied) {
    return Error(PROTOCOL_ERROR, "request timed out");
  }
  return std::move(pending->result);
}

MqClient::PopStatus MqClient::PopDelivery(Delivery* delivery, Timeout timeout) {
  std::unique_lock<std::mutex> lock(mutex_);
  if (!state_changed_.wait_for(lock, timeout, [this] {
        return !deliveries_.empty() || disconnected_;
      })) {
    return PopStatus::kTimeout;
  }
  if (deliveries_.empty()) {
    return PopStatus::kDisconnected;
  }
  *delivery = std::move(deliveries_.front());
  deliveries_.pop_front();
  return PopStatus::kDelivery;
}

void MqClient::OnConnection(const muduo::net::TcpConnectionPtr& connection) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (connection->connected()) {
    connection->setTcpNoDelay(true);
    connection_ = connection;
  } else {
    connection_.reset();
    disconnected_ = true;
    for (const auto& item : pending_) {
      auto& pending = *item.second;
      if (!pending.completed) {
        pending.result = Error(PROTOCOL_ERROR, "connection closed");
        pending.completed = true;
        pending.ready.notify_one();
      }
    }
  }
  state_changed_.notify_all();
}

bool MqClient::OnEnvelope(Envelope&& envelope) {
  std::lock_guard<std::mutex> lock(mutex_);
  const auto request_id = envelope.request_id();
  if (envelope.has_result() && request_id != 0) {
    const auto found = pending_.find(request_id);
    if (found != pending_.end() && !found->second->completed) {
      auto& pending = *found->second;
      pending.result = std::move(*envelope.mutable_result());
      pending.completed = true;
      pending.ready.notify_one();
    }
    return true;
  }
  if (envelope.has_delivery() && request_id == 0) {
    deliveries_.push_back(std::move(*envelope.mutable_delivery()));
    state_changed_.notify_all();
    return true;
  }
  return false;
}

}  // namespace mq
