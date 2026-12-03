#include "broker/broker_core.h"

#include <algorithm>
#include <condition_variable>
#include <deque>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "broker/router.h"
#include "net/frame_codec.h"

namespace mq {
namespace {

struct Task {
  std::uint64_t session_id;
  Envelope request;
  bool closed;
};

struct Session {
  std::string queue;
  std::uint32_t prefetch;
  std::uint64_t next_tag;
  // Iteration by tag retains the original delivery order on disconnect.
  std::map<std::uint64_t, QueueEntry> unacked;
};

struct QueueState {
  std::deque<QueueEntry> pending;
  std::vector<std::uint64_t> subscribers;
  std::size_t next_idx = 0;
};

bool FitsDelivery(const Publish& publish, const std::vector<std::string>& queues) {
  const auto longest = std::max_element(queues.begin(), queues.end(),
                                        [](const std::string& left, const std::string& right) {
                                          return left.size() < right.size();
                                        });
  Envelope preview;
  auto* delivery = preview.mutable_delivery();
  delivery->set_queue(*longest);
  delivery->set_delivery_tag(std::numeric_limits<std::uint64_t>::max());
  delivery->set_message_id(publish.message_id());
  delivery->set_body(publish.body());
  delivery->set_redelivered(true);
  return preview.ByteSizeLong() <= FrameCodec::kMaxFrameSize;
}

class Engine {
 public:
  Engine(const BrokerConfig& config, const BrokerCore::Sender& send)
      : send_(send), store_(config.database, config.sync_mode) {
    auto state = store_.Load();
    for (const auto& exchange : state.exchanges) {
      if (router_.DeclareExchange(exchange.first, exchange.second) != OK) {
        throw StorageError("invalid stored exchange: " + exchange.first);
      }
    }
    for (const auto& queue : state.queues) {
      if (router_.DeclareQueue(queue) != OK) {
        throw StorageError("invalid stored queue: " + queue);
      }
      queues_.emplace(queue, QueueState{});
    }
    for (const auto& binding : state.bindings) {
      if (router_.Bind(binding.exchange, binding.queue, binding.key) != OK) {
        throw StorageError("invalid stored binding for queue: " + binding.queue);
      }
    }
    for (auto& entry : state.entries) {
      queues_.at(entry.queue).pending.push_back(std::move(entry.entry));
    }
  }

  void Handle(const Task& task) {
    if (task.closed) {
      Disconnect(task.session_id);
      return;
    }
    try {
      switch (task.request.payload_case()) {
        case Envelope::kDeclareExchange:
          Reply(task, Declare(task.request.declare_exchange()));
          return;
        case Envelope::kDeclareQueue:
          Reply(task, Declare(task.request.declare_queue()));
          return;
        case Envelope::kBind:
          Reply(task, BindQueue(task.request.bind()));
          return;
        case Envelope::kSubscribe:
          SubscribeQueue(task);
          return;
        case Envelope::kAck:
          Acknowledge(task);
          return;
        default:
          Reply(task, BAD_REQUEST, "expected a client request");
      }
    } catch (const StorageError& error) {
      Reply(task, STORAGE_ERROR, error.what());
    }
  }

  void PublishBatch(std::vector<Task>& batch) {
    struct Outcome {
      ErrorCode code;
      std::string detail;
    };
    std::vector<Outcome> replies;
    std::vector<PublishRecord> messages;
    replies.reserve(batch.size());
    messages.reserve(batch.size());
    for (auto& task : batch) {
      auto* request = task.request.mutable_publish();
      auto route = router_.Route(request->exchange(), request->routing_key());
      if (route.code != OK) {
        replies.push_back({route.code, {}});
      } else if (!FitsDelivery(*request, route.queues)) {
        replies.push_back({BAD_REQUEST, "delivery would exceed the maximum frame size"});
      } else {
        replies.push_back({OK, {}});
        messages.push_back({std::move(*request->mutable_message_id()),
                            std::move(*request->mutable_body()), std::move(route.queues)});
      }
    }

    std::vector<StoredEntry> entries;
    try {
      entries = store_.Append(std::move(messages));
    } catch (const StorageError& error) {
      for (auto& reply : replies) {
        if (reply.code == OK) {
          reply = {STORAGE_ERROR, error.what()};
        }
      }
    }

    std::set<std::string> affected_queues;
    for (auto& entry : entries) {
      queues_.at(entry.queue).pending.push_back(std::move(entry.entry));
      affected_queues.insert(std::move(entry.queue));
    }
    for (std::size_t index = 0; index < batch.size(); ++index) {
      Reply(batch[index], replies[index].code, replies[index].detail);
    }
    for (const auto& queue : affected_queues) {
      Schedule(queue);
    }
  }

 private:
  void Reply(const Task& task, ErrorCode code, const std::string& detail = {}) const {
    Envelope response;
    response.set_request_id(task.request.request_id());
    auto* result = response.mutable_result();
    result->set_code(code);
    result->set_detail(detail);
    send_(task.session_id, std::move(response));
  }

  ErrorCode Declare(const DeclareExchange& request) {
    const auto status = router_.ValidateExchange(request.name(), request.type());
    if (status != OK) {
      return status;
    }
    store_.DeclareExchange(request.name(), request.type());
    return router_.DeclareExchange(request.name(), request.type());
  }

  ErrorCode Declare(const DeclareQueue& request) {
    const auto& name = request.name();
    if (name.empty()) {
      return BAD_REQUEST;
    }
    if (queues_.count(name) == 0) {
      store_.DeclareQueue(name);
      router_.DeclareQueue(name);
      queues_.emplace(name, QueueState{});
    }
    return OK;
  }

  ErrorCode BindQueue(const Bind& request) {
    const auto status =
        router_.ValidateBinding(request.exchange(), request.queue(), request.binding_key());
    if (status != OK) {
      return status;
    }
    store_.Bind(request.exchange(), request.queue(), request.binding_key());
    return router_.Bind(request.exchange(), request.queue(), request.binding_key());
  }

  void SubscribeQueue(const Task& task) {
    const auto& request = task.request.subscribe();
    if (request.prefetch() == 0 || sessions_.count(task.session_id) != 0) {
      Reply(task, BAD_REQUEST);
      return;
    }
    auto queue = queues_.find(request.queue());
    if (queue == queues_.end()) {
      Reply(task, NOT_FOUND);
      return;
    }
    sessions_.emplace(task.session_id, Session{request.queue(), request.prefetch(), 1, {}});
    queue->second.subscribers.push_back(task.session_id);
    Reply(task, OK);
    Schedule(request.queue());
  }

  void Acknowledge(const Task& task) {
    auto found = sessions_.find(task.session_id);
    if (found == sessions_.end()) {
      Reply(task, INVALID_ACK);
      return;
    }

    auto& session = found->second;
    const auto tag = task.request.ack().delivery_tag();
    const auto delivery = session.unacked.find(tag);
    if (delivery == session.unacked.end()) {
      Reply(task, INVALID_ACK);
      return;
    }

    store_.Ack(delivery->second.entry_id, delivery->second.payload->row_id);
    session.unacked.erase(delivery);
    Reply(task, OK);
    Schedule(session.queue);
  }

  void Disconnect(std::uint64_t session_id) {
    const auto found = sessions_.find(session_id);
    if (found == sessions_.end()) {
      return;
    }

    auto& session = found->second;
    const std::string name = session.queue;
    auto& queue = queues_.at(name);
    for (auto entry = session.unacked.rbegin(); entry != session.unacked.rend(); ++entry) {
      entry->second.redelivered = true;
      queue.pending.push_front(std::move(entry->second));
    }

    auto& subscribers = queue.subscribers;
    const auto subscriber = std::find(subscribers.begin(), subscribers.end(), session_id);
    const auto index = static_cast<std::size_t>(subscriber - subscribers.begin());
    subscribers.erase(subscriber);
    if (index < queue.next_idx) {
      --queue.next_idx;
    }
    if (queue.next_idx >= subscribers.size()) {
      queue.next_idx = 0;
    }

    sessions_.erase(found);
    Schedule(name);
  }

  void Schedule(const std::string& name) {
    auto& queue = queues_.at(name);
    const auto count = queue.subscribers.size();
    while (!queue.pending.empty() && count != 0) {
      bool sent = false;
      for (std::size_t scanned = 0; scanned < count; ++scanned) {
        const auto session_id = queue.subscribers[queue.next_idx];
        queue.next_idx = (queue.next_idx + 1) % count;
        auto& session = sessions_.at(session_id);
        if (session.unacked.size() >= session.prefetch) {
          continue;
        }

        const auto tag = session.next_tag++;
        const auto inserted = session.unacked.emplace(tag, std::move(queue.pending.front()));
        queue.pending.pop_front();
        const auto& entry = inserted.first->second;
        Envelope envelope;
        auto* delivery = envelope.mutable_delivery();
        delivery->set_queue(name);
        delivery->set_delivery_tag(tag);
        delivery->set_message_id(entry.payload->message_id);
        delivery->set_body(entry.payload->body);
        delivery->set_redelivered(entry.redelivered);
        send_(session_id, std::move(envelope));
        sent = true;
        break;
      }
      if (!sent) {
        break;
      }
    }
  }

  const BrokerCore::Sender& send_;
  SqliteStore store_;
  Router router_;
  std::unordered_map<std::string, QueueState> queues_;
  std::unordered_map<std::uint64_t, Session> sessions_;
};

}  // namespace

struct BrokerCore::Impl {
  Impl(BrokerConfig config, Sender send)
      : config_(std::move(config)), send_(std::move(send)) {
    if (config_.batch_size == 0 || config_.linger.count() < 0 ||
        config_.max_pending_publishes == 0) {
      throw std::invalid_argument("invalid publish batch or queue settings");
    }
  }

  void Start() {
    std::promise<void> started;
    auto ready = started.get_future();
    worker_ = std::thread(&Impl::Run, this, std::move(started));
    ready.get();
  }

  ErrorCode Submit(std::uint64_t session_id, Envelope request) {
    const bool publish = request.has_publish();
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (stopping_ || (publish && queued_publishes_ >= config_.max_pending_publishes)) {
        return BUSY;
      }
      tasks_.push_back({session_id, std::move(request), false});
      if (publish) {
        ++queued_publishes_;
      }
    }
    condition_.notify_one();
    return OK;
  }

  void SessionClosed(std::uint64_t session_id) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (stopping_) {
        return;
      }
      tasks_.push_back({session_id, Envelope{}, true});
    }
    condition_.notify_one();
  }

  void Stop() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stopping_ = true;
    }
    condition_.notify_one();
    if (worker_.joinable()) {
      worker_.join();
    }
  }

 private:
  void Run(std::promise<void> started) {
    std::unique_ptr<Engine> engine;
    try {
      engine.reset(new Engine(config_, send_));
    } catch (...) {
      started.set_exception(std::current_exception());
      return;
    }
    started.set_value();

    std::vector<Task> batch;
    while (Take(batch)) {
      if (batch.front().request.has_publish()) {
        engine->PublishBatch(batch);
      } else {
        engine->Handle(batch.front());
      }
      batch.clear();
    }
  }

  bool Take(std::vector<Task>& batch) {
    std::unique_lock<std::mutex> lock(mutex_);
    condition_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
    if (tasks_.empty()) {
      return false;
    }

    const auto take_front = [&] {
      if (tasks_.front().request.has_publish()) {
        --queued_publishes_;
      }
      batch.push_back(std::move(tasks_.front()));
      tasks_.pop_front();
    };
    take_front();
    if (!batch.front().request.has_publish() || config_.batch_size == 1) {
      return true;
    }

    const auto deadline = std::chrono::steady_clock::now() + config_.linger;
    while (batch.size() < config_.batch_size) {
      if (tasks_.empty() && !stopping_ && config_.linger.count() > 0) {
        condition_.wait_until(lock, deadline, [this] { return stopping_ || !tasks_.empty(); });
      }
      // Leave control and disconnect events at the front of the FIFO.
      if (tasks_.empty() || !tasks_.front().request.has_publish()) {
        break;
      }
      take_front();
    }
    return true;
  }

  const BrokerConfig config_;
  const Sender send_;
  std::mutex mutex_;
  std::condition_variable condition_;
  std::deque<Task> tasks_;
  std::size_t queued_publishes_ = 0;
  bool stopping_ = false;
  std::thread worker_;
};

BrokerCore::BrokerCore(BrokerConfig config, Sender send)
    : impl_(new Impl(std::move(config), std::move(send))) {}

BrokerCore::~BrokerCore() {
  Stop();
}

void BrokerCore::Start() {
  impl_->Start();
}

ErrorCode BrokerCore::Submit(std::uint64_t session_id, Envelope request) {
  return impl_->Submit(session_id, std::move(request));
}

void BrokerCore::SessionClosed(std::uint64_t session_id) {
  impl_->SessionClosed(session_id);
}

void BrokerCore::Stop() {
  impl_->Stop();
}

}  // namespace mq
