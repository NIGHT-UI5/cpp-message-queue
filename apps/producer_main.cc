#include <algorithm>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

#include <muduo/base/Logging.h>

#include "cli.h"
#include "client/mq_client.h"

namespace {

const char kUsage[] =
    "Usage: producer --exchange NAME --message-id ID --body BODY\n"
    "                [--routing-key KEY] [--addr IP:PORT]\n"
    "                [--count N] [--latency-samples]\n"
    "Defaults: 127.0.0.1:9000 and an empty routing key.\n";

using Clock = std::chrono::steady_clock;
using Microseconds = std::chrono::duration<double, std::micro>;

double Percentile(const std::vector<double>& sorted, unsigned percentile) {
  if (sorted.empty()) {
    return 0;
  }
  const auto rank = (static_cast<std::uint64_t>(sorted.size()) * percentile + 99) / 100;
  return sorted[rank - 1];
}

int PublishMany(mq::MqClient& client, mq::Envelope& request, const std::string& message_id,
                std::uint64_t count, bool include_samples) {
  std::vector<double> latencies;
  std::uint64_t errors = 0;
  std::uint64_t busy = 0;
  std::string first_error;

  const auto started = Clock::now();
  for (std::uint64_t index = 0; index < count; ++index) {
    if (count > 1) {
      request.mutable_publish()->set_message_id(message_id + "-" + std::to_string(index + 1));
    }
    const auto sent = Clock::now();
    const auto reply = client.Request(request);
    const auto received = Clock::now();
    if (reply.code() == mq::OK) {
      latencies.push_back(Microseconds(received - sent).count());
    } else {
      if (reply.code() == mq::BUSY) {
        ++busy;
      } else {
        ++errors;
      }
      if (first_error.empty()) {
        first_error = cli::Describe(reply);
      }
    }
  }

  const double elapsed_ms = Microseconds(Clock::now() - started).count() / 1000.0;
  std::sort(latencies.begin(), latencies.end());
  std::cout << std::fixed << std::setprecision(3)
            << "STATS attempted=" << count << " confirmed=" << latencies.size()
            << " errors=" << errors << " busy=" << busy << " elapsed_ms=" << elapsed_ms
            << " p50_us=" << Percentile(latencies, 50) << " p99_us=" << Percentile(latencies, 99)
            << '\n';
  if (include_samples) {
    std::cout << "LATENCIES_US";
    for (const auto latency : latencies) {
      std::cout << ' ' << latency;
    }
    std::cout << '\n';
  }
  if (!first_error.empty()) {
    std::cerr << "producer: " << first_error << '\n';
  }
  return errors == 0 && busy == 0 ? 0 : 1;
}

}  // namespace

int main(int argc, char* argv[]) {
  if (cli::HelpRequested(argc, argv)) {
    std::cout << kUsage;
    return 0;
  }

  try {
    const cli::Arguments args(argc, argv,
                              {"--addr", "--exchange", "--routing-key", "--message-id", "--body",
                               "--count"},
                              {"--latency-samples"});
    const auto address = cli::Address(args.Get("--addr", "127.0.0.1:9000"));
    const auto count = cli::Unsigned(args.Get("--count", "1"), "--count",
                                     1, std::numeric_limits<std::uint32_t>::max());
    const auto& message_id = args.Require("--message-id");
    mq::Envelope request;
    auto* publish = request.mutable_publish();
    publish->set_exchange(args.Require("--exchange"));
    publish->set_routing_key(args.Get("--routing-key"));
    publish->set_message_id(message_id);
    publish->set_body(args.Require("--body"));

    muduo::Logger::setLogLevel(muduo::Logger::WARN);
    mq::MqClient client(address);
    if (!client.WaitConnected(std::chrono::seconds(5))) {
      throw std::runtime_error("connection timed out");
    }

    if (args.Has("--count") || args.Has("--latency-samples")) {
      return PublishMany(client, request, message_id, count, args.Has("--latency-samples"));
    }
    const auto reply = client.Request(std::move(request));
    if (reply.code() != mq::OK) {
      throw std::runtime_error(cli::Describe(reply));
    }
    std::cout << "CONFIRM message_id=" << cli::Quote(message_id) << std::endl;
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "producer: " << error.what() << '\n';
    return 1;
  }
}
