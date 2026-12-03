#pragma once

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "mq.pb.h"

namespace mq {

enum class SyncMode { kFull, kNormal };

struct MessagePayload {
  std::int64_t row_id;
  std::string message_id;
  std::string body;
};

struct QueueEntry {
  std::int64_t entry_id;
  std::shared_ptr<const MessagePayload> payload;
  bool redelivered;
};

struct StoredEntry {
  std::string queue;
  QueueEntry entry;
};

struct BindingRecord {
  std::string exchange;
  std::string queue;
  std::string key;
};

struct StoredState {
  std::vector<std::pair<std::string, ExchangeType>> exchanges;
  std::vector<std::string> queues;
  std::vector<BindingRecord> bindings;
  std::vector<StoredEntry> entries;
};

struct PublishRecord {
  std::string message_id;
  std::string body;
  std::vector<std::string> queues;
};

class StorageError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

class SqliteStore {
 public:
  explicit SqliteStore(const std::string& path, SyncMode sync_mode = SyncMode::kFull);
  ~SqliteStore();

  void DeclareExchange(const std::string& name, ExchangeType type);
  void DeclareQueue(const std::string& name);
  void Bind(const std::string& exchange, const std::string& queue, const std::string& key);
  std::vector<StoredEntry> Append(std::vector<PublishRecord> messages);
  void Ack(std::int64_t entry_id, std::int64_t message_row_id);
  StoredState Load() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace mq
