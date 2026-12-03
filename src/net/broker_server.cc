#include "net/broker_server.h"

#include <string>
#include <utility>

#include <boost/any.hpp>
#include <muduo/base/Logging.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpConnection.h>

#include "net/frame_codec.h"

namespace mq {

BrokerServer::BrokerServer(muduo::net::EventLoop* loop, const muduo::net::InetAddress& address,
                           int io_threads, RequestHandler on_request, CloseHandler on_close)
    : on_request_(std::move(on_request)),
      on_close_(std::move(on_close)),
      server_(loop, address, "broker") {
  server_.setThreadNum(io_threads);
  server_.setConnectionCallback([this](const muduo::net::TcpConnectionPtr& connection) {
    OnConnection(connection);
  });
  server_.setMessageCallback(
      [this](const muduo::net::TcpConnectionPtr& connection, muduo::net::Buffer* input,
             muduo::Timestamp) { OnMessage(connection, input); });
}

void BrokerServer::Start() {
  server_.start();
}

void BrokerServer::OnConnection(const muduo::net::TcpConnectionPtr& connection) {
  if (connection->connected()) {
    const auto session_id = next_session_.fetch_add(1, std::memory_order_relaxed);
    connection->setTcpNoDelay(true);
    connection->setContext(session_id);
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    sessions_.emplace(session_id, connection);
    return;
  }

  const auto session_id = boost::any_cast<std::uint64_t>(connection->getContext());
  {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    sessions_.erase(session_id);
  }
  on_close_(session_id);
}

void BrokerServer::OnMessage(const muduo::net::TcpConnectionPtr& connection,
                             muduo::net::Buffer* input) {
  const auto session_id = boost::any_cast<std::uint64_t>(connection->getContext());
  const bool valid = FrameCodec::Decode(*input, [&](Envelope&& request) {
    const auto request_id = request.request_id();
    if (request_id == 0) {
      return false;
    }
    const auto status = on_request_(session_id, std::move(request));
    if (status != OK) {
      Envelope response;
      response.set_request_id(request_id);
      auto* result = response.mutable_result();
      result->set_code(status);
      result->set_detail(status == BUSY ? "publish queue is full" : ErrorCode_Name(status));
      Send(session_id, std::move(response));
    }
    return true;
  });
  if (!valid) {
    connection->forceClose();
  }
}

void BrokerServer::Send(std::uint64_t session_id, Envelope envelope) {
  muduo::net::TcpConnectionPtr connection;
  {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    const auto found = sessions_.find(session_id);
    if (found != sessions_.end()) {
      connection = found->second.lock();
    }
  }
  if (!connection) {
    return;
  }

  auto message = std::make_shared<const Envelope>(std::move(envelope));
  connection->getLoop()->runInLoop([connection, message] {
    if (!connection->connected()) {
      return;
    }
    std::string frame;
    if (FrameCodec::Encode(*message, &frame)) {
      connection->send(frame);
    } else {
      LOG_ERROR << "Cannot encode broker response";
      connection->forceClose();
    }
  });
}

}  // namespace mq
