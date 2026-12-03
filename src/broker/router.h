#pragma once

#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "mq.pb.h"

namespace mq {

class Router {
 public:
  struct RouteResult {
    ErrorCode code;
    std::vector<std::string> queues;
  };

  ErrorCode ValidateExchange(const std::string& name, ExchangeType type) const;
  ErrorCode ValidateBinding(const std::string& exchange, const std::string& queue,
                            const std::string& binding_key) const;

  ErrorCode DeclareExchange(const std::string& name, ExchangeType type);
  ErrorCode DeclareQueue(const std::string& name);
  ErrorCode Bind(const std::string& exchange, const std::string& queue,
                 const std::string& binding_key);
  RouteResult Route(const std::string& exchange, const std::string& routing_key) const;

 private:
  struct Exchange {
    explicit Exchange(ExchangeType exchange_type) : type(exchange_type) {}

    ExchangeType type;
    // A key is (queue name, binding key). Topic entries also retain the parsed words.
    std::map<std::pair<std::string, std::string>, std::vector<std::string>> bindings;
  };

  std::unordered_map<std::string, Exchange> exchanges_;
  std::set<std::string> queues_;
};

}  // namespace mq
