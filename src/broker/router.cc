#include "broker/router.h"

namespace mq {
namespace {

bool ParseTopicKey(const std::string& key, std::vector<std::string>* words) {
  std::size_t start = 0;
  for (;;) {
    const auto separator = key.find('.', start);
    const auto end = separator == std::string::npos ? key.size() : separator;
    const auto length = end - start;
    const auto special = key.find_first_of("*#.", start);
    if (length == 0 || (special < end && length != 1)) {
      return false;
    }
    if (words) {
      words->emplace_back(key, start, length);
    }
    if (separator == std::string::npos) {
      return true;
    }
    start = separator + 1;
  }
}

bool TopicMatches(const std::vector<std::string>& pattern,
                  const std::vector<std::string>& words) {
  std::size_t token = 0;
  std::size_t word = 0;
  std::size_t last_hash = pattern.size();
  std::size_t hash_end = 0;
  while (word < words.size()) {
    if (token < pattern.size() && pattern[token] == "#") {
      last_hash = token++;
      hash_end = word;
    } else if (token < pattern.size() &&
               (pattern[token] == "*" || pattern[token] == words[word])) {
      ++token;
      ++word;
    } else if (last_hash < pattern.size()) {
      // Retry the suffix after the last '#' with one more word consumed by '#'.
      token = last_hash + 1;
      word = ++hash_end;
    } else {
      return false;
    }
  }
  while (token < pattern.size() && pattern[token] == "#") {
    ++token;
  }
  return token == pattern.size();
}

}  // namespace

ErrorCode Router::ValidateExchange(const std::string& name, ExchangeType type) const {
  if (name.empty() || (type != DIRECT && type != FANOUT && type != TOPIC)) {
    return BAD_REQUEST;
  }
  const auto existing = exchanges_.find(name);
  if (existing != exchanges_.end() && existing->second.type != type) {
    return TYPE_CONFLICT;
  }
  return OK;
}

ErrorCode Router::ValidateBinding(const std::string& exchange, const std::string& queue,
                                  const std::string& binding_key) const {
  const auto found = exchanges_.find(exchange);
  if (found == exchanges_.end() || queues_.count(queue) == 0) {
    return NOT_FOUND;
  }
  if (found->second.type == TOPIC && !ParseTopicKey(binding_key, nullptr)) {
    return BAD_REQUEST;
  }
  return OK;
}

ErrorCode Router::DeclareExchange(const std::string& name, ExchangeType type) {
  const auto status = ValidateExchange(name, type);
  if (status == OK) {
    exchanges_.emplace(name, Exchange(type));
  }
  return status;
}

ErrorCode Router::DeclareQueue(const std::string& name) {
  if (name.empty()) {
    return BAD_REQUEST;
  }
  queues_.insert(name);
  return OK;
}

ErrorCode Router::Bind(const std::string& exchange, const std::string& queue,
                       const std::string& binding_key) {
  const auto status = ValidateBinding(exchange, queue, binding_key);
  if (status != OK) {
    return status;
  }
  auto& target = exchanges_.at(exchange);
  std::vector<std::string> pattern;
  if (target.type == TOPIC) {
    ParseTopicKey(binding_key, &pattern);
  }
  target.bindings.emplace(std::make_pair(queue, binding_key), std::move(pattern));
  return OK;
}

Router::RouteResult Router::Route(const std::string& exchange,
                                 const std::string& routing_key) const {
  const auto found = exchanges_.find(exchange);
  if (found == exchanges_.end()) {
    return {NOT_FOUND, {}};
  }
  const auto& source = found->second;
  std::vector<std::string> words;
  if (source.type == TOPIC && !ParseTopicKey(routing_key, &words)) {
    return {BAD_REQUEST, {}};
  }

  std::set<std::string> routed;
  for (const auto& binding : source.bindings) {
    const auto& key = binding.first;
    if (source.type == FANOUT ||
        (source.type == DIRECT && key.second == routing_key) ||
        (source.type == TOPIC && TopicMatches(binding.second, words))) {
      routed.insert(key.first);
    }
  }
  if (routed.empty()) {
    return {UNROUTABLE, {}};
  }
  return {OK, std::vector<std::string>(routed.begin(), routed.end())};
}

}  // namespace mq
