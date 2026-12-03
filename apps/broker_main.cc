#include <chrono>
#include <iostream>
#include <limits>
#include <memory>
#include <stdexcept>
#include <utility>

#include <muduo/base/Logging.h>
#include <muduo/net/EventLoop.h>

#include "broker/broker_core.h"
#include "cli.h"
#include "net/broker_server.h"

namespace {

const char kUsage[] =
    "Usage: broker [--listen IP:PORT] [--db PATH] [--io-threads N]\n"
    "              [--max-pending-publishes N] [--sync-mode full|normal]\n"
    "              [--batch-size N] [--linger-ms T]\n"
    "Defaults: 127.0.0.1:9000, mq.db, 2 I/O threads, 4096 pending publishes,\n"
    "          full sync, batch size 1, linger 0 ms.\n";

}  // namespace

int main(int argc, char* argv[]) {
  if (cli::HelpRequested(argc, argv)) {
    std::cout << kUsage;
    return 0;
  }

  try {
    const cli::Arguments args(argc, argv, {"--listen", "--db", "--io-threads",
                                          "--max-pending-publishes", "--sync-mode",
                                          "--batch-size", "--linger-ms"});
    const auto address = cli::Address(args.Get("--listen", "127.0.0.1:9000"));
    const auto io_threads = cli::Unsigned(args.Get("--io-threads", "2"), "--io-threads",
                                          0, std::numeric_limits<int>::max());
    mq::BrokerConfig config;
    config.database = args.Get("--db", config.database);
    config.max_pending_publishes =
        cli::Unsigned(args.Get("--max-pending-publishes", "4096"), "--max-pending-publishes",
                      1, std::numeric_limits<std::size_t>::max());
    config.batch_size = cli::Unsigned(args.Get("--batch-size", "1"), "--batch-size",
                                     1, std::numeric_limits<std::uint32_t>::max());
    config.linger = std::chrono::milliseconds(
        cli::Unsigned(args.Get("--linger-ms", "0"), "--linger-ms",
                      0, std::numeric_limits<int>::max()));
    const auto sync_mode = args.Get("--sync-mode", "full");
    if (sync_mode == "normal") {
      config.sync_mode = mq::SyncMode::kNormal;
    } else if (sync_mode != "full") {
      throw std::invalid_argument("--sync-mode must be full or normal");
    }

    muduo::Logger::setLogLevel(muduo::Logger::WARN);
    muduo::net::EventLoop loop;
    std::unique_ptr<mq::BrokerCore> core;
    mq::BrokerServer server(
        &loop, address, static_cast<int>(io_threads),
        [&](std::uint64_t session_id, mq::Envelope request) {
          return core->Submit(session_id, std::move(request));
        },
        [&](std::uint64_t session_id) { core->SessionClosed(session_id); });
    core.reset(new mq::BrokerCore(std::move(config),
                                  [&](std::uint64_t session_id, mq::Envelope response) {
                                    server.Send(session_id, std::move(response));
                                  }));
    core->Start();
    server.Start();
    std::cout << "READY " << address.toIpPort() << std::endl;
    loop.loop();
    core->Stop();
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "broker: " << error.what() << '\n';
    return 1;
  }
}
