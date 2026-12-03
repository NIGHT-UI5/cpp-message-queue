#include <chrono>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <utility>

#include <muduo/base/Logging.h>

#include "cli.h"
#include "client/mq_client.h"

namespace {

const char kUsage[] =
    "Usage: consumer --exchange NAME --exchange-type direct|fanout|topic --queue NAME\n"
    "                [--binding-key KEY] [--addr IP:PORT] [--prefetch N] [--hold-ack]\n"
    "Defaults: 127.0.0.1:9000, prefetch 1, empty binding key, automatic ACK.\n";

mq::ExchangeType ExchangeType(const std::string& value) {
  if (value == "direct") {
    return mq::DIRECT;
  }
  if (value == "fanout") {
    return mq::FANOUT;
  }
  if (value == "topic") {
    return mq::TOPIC;
  }
  throw std::invalid_argument("--exchange-type must be direct, fanout or topic");
}

void RequireSuccess(mq::MqClient& client, mq::Envelope request) {
  const auto reply = client.Request(std::move(request));
  if (reply.code() != mq::OK) {
    throw std::runtime_error(cli::Describe(reply));
  }
}

void Subscribe(mq::MqClient& client, const cli::Arguments& args) {
  const auto& exchange = args.Require("--exchange");
  const auto& queue = args.Require("--queue");
  const auto type = ExchangeType(args.Require("--exchange-type"));
  const auto prefetch = cli::Unsigned(args.Get("--prefetch", "1"), "--prefetch",
                                     1, std::numeric_limits<std::uint32_t>::max());

  mq::Envelope declare_exchange;
  auto* declare = declare_exchange.mutable_declare_exchange();
  declare->set_name(exchange);
  declare->set_type(type);
  RequireSuccess(client, std::move(declare_exchange));

  mq::Envelope declare_queue;
  declare_queue.mutable_declare_queue()->set_name(queue);
  RequireSuccess(client, std::move(declare_queue));

  mq::Envelope bind_request;
  auto* binding = bind_request.mutable_bind();
  binding->set_exchange(exchange);
  binding->set_queue(queue);
  binding->set_binding_key(args.Get("--binding-key"));
  RequireSuccess(client, std::move(bind_request));

  mq::Envelope subscribe_request;
  auto* subscribe = subscribe_request.mutable_subscribe();
  subscribe->set_queue(queue);
  subscribe->set_prefetch(static_cast<std::uint32_t>(prefetch));
  RequireSuccess(client, std::move(subscribe_request));
}

void Consume(mq::MqClient& client, bool hold_ack) {
  for (;;) {
    mq::Delivery delivery;
    const auto status = client.PopDelivery(&delivery, std::chrono::seconds(1));
    if (status == mq::MqClient::PopStatus::kDisconnected) {
      throw std::runtime_error("connection closed");
    }
    if (status == mq::MqClient::PopStatus::kTimeout) {
      continue;
    }

    const auto queue = cli::Quote(delivery.queue());
    const auto id = cli::Quote(delivery.message_id());
    std::cout << "DELIVERY queue=" << queue << " delivery_tag=" << delivery.delivery_tag()
              << " message_id=" << id << " redelivered=" << std::boolalpha
              << delivery.redelivered() << " body=" << cli::Quote(delivery.body()) << std::endl;
    if (!hold_ack) {
      mq::Envelope request;
      request.mutable_ack()->set_delivery_tag(delivery.delivery_tag());
      RequireSuccess(client, std::move(request));
      std::cout << "ACK queue=" << queue << " delivery_tag=" << delivery.delivery_tag()
                << " message_id=" << id << std::endl;
    }
  }
}

}  // namespace

int main(int argc, char* argv[]) {
  if (cli::HelpRequested(argc, argv)) {
    std::cout << kUsage;
    return 0;
  }

  try {
    const cli::Arguments args(argc, argv, {"--addr", "--exchange", "--exchange-type",
                                          "--queue", "--binding-key", "--prefetch"},
                              {"--hold-ack"});
    const auto address = cli::Address(args.Get("--addr", "127.0.0.1:9000"));

    muduo::Logger::setLogLevel(muduo::Logger::WARN);
    mq::MqClient client(address);
    if (!client.WaitConnected(std::chrono::seconds(5))) {
      throw std::runtime_error("connection timed out");
    }

    Subscribe(client, args);
    std::cout << "READY" << std::endl;
    Consume(client, args.Has("--hold-ack"));
  } catch (const std::exception& error) {
    std::cerr << "consumer: " << error.what() << '\n';
    return 1;
  }
}
