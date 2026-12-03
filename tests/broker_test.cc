#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <utility>

#include <sqlite3.h>

#include "broker/broker_core.h"
#include "check.h"
#include "temp_database.h"

namespace {

constexpr std::uint64_t kPublisher = 1;
constexpr std::uint64_t kSlow = 2;
constexpr std::uint64_t kFast = 3;

class Mailbox {
 public:
  void Push(std::uint64_t session_id, mq::Envelope envelope) {
    const bool reply = envelope.has_result();
    std::unique_lock<std::mutex> lock(mutex_);
    messages_.emplace_back(session_id, std::move(envelope));
    ready_.notify_all();
    if (reply && paused_) {
      ready_.wait(lock, [this] { return !paused_; });
    }
  }

  mq::Envelope Next(std::uint64_t session_id) {
    std::unique_lock<std::mutex> lock(mutex_);
    const auto find = [&] {
      return std::find_if(messages_.begin(), messages_.end(),
                          [&](const Item& item) { return item.first == session_id; });
    };
    CHECK(ready_.wait_for(lock, std::chrono::seconds(3), [&] { return find() != messages_.end(); }));
    const auto item = find();
    mq::Envelope response = std::move(item->second);
    messages_.erase(item);
    return response;
  }

  void SetPaused(bool paused) {
    std::lock_guard<std::mutex> lock(mutex_);
    paused_ = paused;
    ready_.notify_all();
  }

  void CheckEmpty(std::uint64_t session_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    CHECK(std::none_of(messages_.begin(), messages_.end(),
                       [&](const Item& item) { return item.first == session_id; }));
  }

 private:
  using Item = std::pair<std::uint64_t, mq::Envelope>;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::deque<Item> messages_;
  bool paused_ = false;
};

mq::BrokerConfig Config(const std::string& database, std::size_t max_pending,
                        std::size_t batch_size) {
  mq::BrokerConfig config;
  config.database = database;
  config.max_pending_publishes = max_pending;
  config.batch_size = batch_size;
  config.linger = std::chrono::milliseconds(batch_size > 1 ? 3 : 0);
  return config;
}

mq::Envelope Queue(const std::string& name) {
  mq::Envelope request;
  request.mutable_declare_queue()->set_name(name);
  return request;
}

mq::Envelope Subscribe(std::uint32_t prefetch, const std::string& queue = "mail") {
  mq::Envelope request;
  request.mutable_subscribe()->set_queue(queue);
  request.mutable_subscribe()->set_prefetch(prefetch);
  return request;
}

mq::Envelope Publish(const std::string& id) {
  mq::Envelope request;
  auto* publish = request.mutable_publish();
  publish->set_exchange("letters");
  publish->set_routing_key("send");
  publish->set_message_id(id);
  publish->set_body(id);
  return request;
}

mq::Envelope Ack(std::uint64_t tag) {
  mq::Envelope request;
  request.mutable_ack()->set_delivery_tag(tag);
  return request;
}

class Fixture {
 public:
  explicit Fixture(std::size_t max_pending = 4096, std::size_t batch_size = 1)
      : core(Config(database.path(), max_pending, batch_size),
             [this](std::uint64_t session_id, mq::Envelope envelope) {
               mailbox.Push(session_id, std::move(envelope));
             }) {
    core.Start();
    mq::Envelope declare_exchange;
    declare_exchange.mutable_declare_exchange()->set_name("letters");
    declare_exchange.mutable_declare_exchange()->set_type(mq::DIRECT);
    Call(kPublisher, std::move(declare_exchange));

    Call(kPublisher, Queue("mail"));
    mq::Envelope bind_request;
    auto* bind = bind_request.mutable_bind();
    bind->set_exchange("letters");
    bind->set_queue("mail");
    bind->set_binding_key("send");
    Call(kPublisher, std::move(bind_request));
  }

  std::uint64_t Post(std::uint64_t session_id, mq::Envelope request, mq::ErrorCode submit = mq::OK) {
    const auto request_id = next_id++;
    request.set_request_id(request_id);
    CHECK(core.Submit(session_id, std::move(request)) == submit);
    return request_id;
  }

  void Reply(std::uint64_t session_id, std::uint64_t request_id, mq::ErrorCode code = mq::OK) {
    const auto response = mailbox.Next(session_id);
    CHECK(response.has_result());
    CHECK(response.request_id() == request_id);
    CHECK(response.result().code() == code);
  }

  void Call(std::uint64_t session_id, mq::Envelope request, mq::ErrorCode code = mq::OK) {
    Reply(session_id, Post(session_id, std::move(request)), code);
  }

  std::uint64_t Delivery(std::uint64_t session_id, const std::string& id, bool redelivered = false) {
    const auto response = mailbox.Next(session_id);
    CHECK(response.has_delivery());
    CHECK(response.request_id() == 0);
    const auto& delivery = response.delivery();
    CHECK(delivery.queue() == "mail");
    CHECK(delivery.message_id() == id);
    CHECK(delivery.body() == id);
    CHECK(delivery.redelivered() == redelivered);
    return delivery.delivery_tag();
  }

  TempDatabase database;
  Mailbox mailbox;
  mq::BrokerCore core;
  std::uint64_t next_id = 1;
};

void PrefetchAndAck() {
  Fixture fixture;
  fixture.Call(kSlow, Subscribe(0), mq::BAD_REQUEST);
  fixture.Call(kSlow, Subscribe(1, "missing"), mq::NOT_FOUND);
  fixture.Call(kSlow, Subscribe(1));
  fixture.Call(kSlow, Subscribe(1), mq::BAD_REQUEST);
  fixture.Call(kFast, Subscribe(1));

  fixture.Call(kPublisher, Publish("first"));
  CHECK(fixture.Delivery(kSlow, "first") == 1);
  fixture.Call(kPublisher, Ack(1), mq::INVALID_ACK);

  fixture.Call(kPublisher, Publish("second"));
  const auto second = fixture.Delivery(kFast, "second");
  fixture.Call(kFast, Ack(999), mq::INVALID_ACK);
  fixture.Call(kFast, Ack(second));
  fixture.Call(kFast, Ack(second), mq::INVALID_ACK);

  fixture.Call(kPublisher, Publish("third"));
  const auto third = fixture.Delivery(kFast, "third");
  fixture.Call(kFast, Ack(third));
  fixture.mailbox.CheckEmpty(kSlow);

  fixture.core.SessionClosed(kSlow);
  const auto again = fixture.Delivery(kFast, "first", true);
  CHECK(again > third);
  fixture.Call(kFast, Ack(again));
}

void OrderedRedelivery() {
  Fixture fixture;
  fixture.Call(kSlow, Subscribe(2));
  fixture.Call(kPublisher, Publish("first"));
  fixture.Delivery(kSlow, "first");
  fixture.Call(kPublisher, Publish("second"));
  fixture.Delivery(kSlow, "second");
  fixture.Call(kPublisher, Publish("waiting"));
  fixture.core.SessionClosed(kSlow);

  fixture.Call(kFast, Subscribe(3));
  CHECK(fixture.Delivery(kFast, "first", true) == 1);
  CHECK(fixture.Delivery(kFast, "second", true) == 2);
  CHECK(fixture.Delivery(kFast, "waiting") == 3);
  for (std::uint64_t tag = 1; tag <= 3; ++tag) {
    fixture.Call(kFast, Ack(tag));
  }
}

void Backpressure() {
  Fixture fixture(1);
  fixture.Call(kSlow, Subscribe(1));
  fixture.Call(kFast, Subscribe(1));
  fixture.Call(kPublisher, Publish("slow"));
  fixture.Delivery(kSlow, "slow");
  fixture.Call(kPublisher, Publish("fast"));
  const auto fast = fixture.Delivery(kFast, "fast");

  // Hold the sole worker in its completion callback to fill the FIFO deterministically.
  fixture.mailbox.SetPaused(true);
  fixture.Call(kPublisher, Queue("barrier"));
  const auto queued = fixture.Post(kPublisher, Publish("queued"));
  fixture.Post(kPublisher, Publish("rejected"), mq::BUSY);
  const auto ack = fixture.Post(kFast, Ack(fast));
  fixture.core.SessionClosed(kSlow);
  fixture.mailbox.SetPaused(false);

  fixture.Reply(kPublisher, queued);
  fixture.Reply(kFast, ack);
  fixture.Call(kFast, Ack(fixture.Delivery(kFast, "queued")));
  fixture.Call(kFast, Ack(fixture.Delivery(kFast, "slow", true)));
  fixture.mailbox.CheckEmpty(kPublisher);
}

void GroupCommit() {
  Fixture fixture(16, 8);
  fixture.Call(kFast, Subscribe(8));
  sqlite3* db = nullptr;
  CHECK(sqlite3_open(fixture.database.path().c_str(), &db) == SQLITE_OK);
  CHECK(sqlite3_exec(db,
                     "CREATE TRIGGER reject_publish BEFORE INSERT ON messages "
                     "WHEN NEW.message_id = 'reject' "
                     "BEGIN SELECT RAISE(ABORT, 'test write failure'); END",
                     nullptr, nullptr, nullptr) == SQLITE_OK);
  CHECK(sqlite3_close(db) == SQLITE_OK);

  fixture.mailbox.SetPaused(true);
  fixture.Call(kPublisher, Queue("barrier"));
  const auto first = fixture.Post(kPublisher, Publish("first"));
  auto unroutable = Publish("unroutable");
  unroutable.mutable_publish()->set_routing_key("other");
  const auto unrelated = fixture.Post(kPublisher, std::move(unroutable));
  const auto reject = fixture.Post(kPublisher, Publish("reject"));
  const auto control = fixture.Post(kPublisher, Queue("control"));
  const auto after = fixture.Post(kPublisher, Publish("after"));
  fixture.mailbox.SetPaused(false);

  fixture.Reply(kPublisher, first, mq::STORAGE_ERROR);
  fixture.Reply(kPublisher, unrelated, mq::UNROUTABLE);
  fixture.Reply(kPublisher, reject, mq::STORAGE_ERROR);
  fixture.Reply(kPublisher, control);
  fixture.Reply(kPublisher, after);
  fixture.Call(kFast, Ack(fixture.Delivery(kFast, "after")));
  fixture.mailbox.CheckEmpty(kFast);
}

}  // namespace

int main() {
  PrefetchAndAck();
  OrderedRedelivery();
  Backpressure();
  GroupCommit();
}
