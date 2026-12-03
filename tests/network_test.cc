#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <string>
#include <thread>
#include <utility>

#include <muduo/base/Logging.h>
#include <muduo/net/EventLoop.h>

#include "check.h"
#include "client/mq_client.h"
#include "net/broker_server.h"

namespace {

std::uint16_t FreePort() {
  const int socket_fd = socket(AF_INET, SOCK_STREAM, 0);
  CHECK(socket_fd != -1);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  CHECK(bind(socket_fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
  socklen_t length = sizeof(address);
  CHECK(getsockname(socket_fd, reinterpret_cast<sockaddr*>(&address), &length) == 0);
  CHECK(close(socket_fd) == 0);
  return ntohs(address.sin_port);
}

mq::Envelope Declare(const std::string& name) {
  mq::Envelope request;
  auto* declare = request.mutable_declare_exchange();
  declare->set_name(name);
  declare->set_type(mq::DIRECT);
  return request;
}

}  // namespace

int main() {
  muduo::Logger::setLogLevel(muduo::Logger::WARN);
  muduo::net::EventLoop loop;
  muduo::net::InetAddress address(FreePort(), true);
  mq::BrokerServer* server = nullptr;
  mq::BrokerServer listener(
      &loop, address, 1,
      [&](std::uint64_t session_id, mq::Envelope request) {
        CHECK(request.has_declare_exchange());
        CHECK(request.declare_exchange().type() == mq::DIRECT);
        const auto& name = request.declare_exchange().name();
        if (name == "timeout") {
          return mq::OK;
        }
        if (name == "busy") {
          return mq::BUSY;
        }
        mq::Envelope reply;
        reply.set_request_id(name == "disconnect" ? 0 : request.request_id());
        reply.mutable_result()->set_detail(std::to_string(request.request_id()) + ":" + name);
        server->Send(session_id, std::move(reply));
        return mq::OK;
      },
      [](std::uint64_t) {});
  server = &listener;
  listener.Start();

  std::thread business([&] {
    {
      mq::MqClient client(address);
      CHECK(client.WaitConnected(std::chrono::seconds(3)));
      const auto first = client.Request(Declare("orders"));
      CHECK(first.code() == mq::OK);
      CHECK(first.detail() == "1:orders");
      const auto timed_out = client.Request(Declare("timeout"), std::chrono::milliseconds(30));
      CHECK(timed_out.code() == mq::PROTOCOL_ERROR);
      CHECK(timed_out.detail() == "request timed out");
      const auto next = client.Request(Declare("events"));
      CHECK(next.code() == mq::OK);
      CHECK(next.detail() == "3:events");
      CHECK(client.Request(Declare("busy")).code() == mq::BUSY);
      const auto closed = client.Request(Declare("disconnect"));
      CHECK(closed.code() == mq::PROTOCOL_ERROR);
      CHECK(closed.detail() == "connection closed");
    }
    loop.quit();
  });

  loop.loop();
  business.join();
}
