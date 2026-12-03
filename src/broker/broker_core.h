#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

#include "mq.pb.h"
#include "store/sqlite_store.h"

namespace mq {

struct BrokerConfig {
  std::string database = "mq.db";
  SyncMode sync_mode = SyncMode::kFull;
  std::size_t max_pending_publishes = 4096;
  std::size_t batch_size = 1;
  std::chrono::milliseconds linger{0};
};

class BrokerCore {
 public:
  using Sender = std::function<void(std::uint64_t, Envelope)>;

  BrokerCore(BrokerConfig config, Sender send);
  ~BrokerCore();

  void Start();
  ErrorCode Submit(std::uint64_t session_id, Envelope request);
  void SessionClosed(std::uint64_t session_id);
  void Stop();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace mq
