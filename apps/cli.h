#pragma once

#include <arpa/inet.h>

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>

#include <muduo/net/InetAddress.h>

#include "mq.pb.h"

namespace cli {

inline bool HelpRequested(int argc, char* argv[]) {
  return argc == 2 && std::string(argv[1]) == "--help";
}

inline std::uint64_t Unsigned(const std::string& text, const std::string& name,
                              std::uint64_t minimum, std::uint64_t maximum) {
  const auto bad_value = [&] {
    return std::invalid_argument(name + " must be between " + std::to_string(minimum) +
                                 " and " + std::to_string(maximum));
  };
  if (text.empty() || text.find_first_not_of("0123456789") != std::string::npos) {
    throw bad_value();
  }
  unsigned long long value;
  try {
    value = std::stoull(text);
  } catch (const std::out_of_range&) {
    throw bad_value();
  }
  if (value < minimum || value > maximum) {
    throw bad_value();
  }
  return static_cast<std::uint64_t>(value);
}

class Arguments {
 public:
  Arguments(int argc, char* argv[], std::initializer_list<std::string> values,
            std::initializer_list<std::string> flags = {}) {
    for (int index = 1; index < argc; ++index) {
      const std::string name = argv[index];
      std::string value;
      if (std::find(values.begin(), values.end(), name) != values.end()) {
        if (++index == argc) {
          throw std::invalid_argument("missing value for " + name);
        }
        value = argv[index];
      } else if (std::find(flags.begin(), flags.end(), name) == flags.end()) {
        throw std::invalid_argument("unknown option " + name);
      }
      if (!arguments_.emplace(name, std::move(value)).second) {
        throw std::invalid_argument("duplicate option " + name);
      }
    }
  }

  bool Has(const std::string& name) const { return arguments_.count(name) != 0; }

  std::string Get(const std::string& name, const std::string& fallback = {}) const {
    const auto found = arguments_.find(name);
    return found == arguments_.end() ? fallback : found->second;
  }

  const std::string& Require(const std::string& name) const {
    const auto found = arguments_.find(name);
    if (found == arguments_.end()) {
      throw std::invalid_argument("missing required option " + name);
    }
    return found->second;
  }

 private:
  std::map<std::string, std::string> arguments_;
};

inline muduo::net::InetAddress Address(const std::string& text) {
  const auto error = std::invalid_argument("expected IPv4:port or [IPv6]:port: " + text);
  const auto colon = text.rfind(':');
  if (colon == std::string::npos || colon == 0) {
    throw error;
  }
  const auto port = Unsigned(text.substr(colon + 1), "port", 1, 65535);
  auto host = text.substr(0, colon);
  const bool ipv6 = host.front() == '[' && host.back() == ']';
  if (ipv6) {
    host = host.substr(1, host.size() - 2);
  }
  in6_addr binary{};
  if (inet_pton(ipv6 ? AF_INET6 : AF_INET, host.c_str(), &binary) != 1) {
    throw error;
  }
  return muduo::net::InetAddress(host, static_cast<std::uint16_t>(port), ipv6);
}

inline std::string Describe(const mq::Result& reply) {
  const auto& name = mq::ErrorCode_Name(reply.code());
  return reply.detail().empty() ? name : name + ": " + reply.detail();
}

inline std::string Quote(const std::string& bytes) {
  constexpr char hex[] = "0123456789abcdef";
  std::string quoted(1, '"');
  for (unsigned char byte : bytes) {
    if (byte == '"' || byte == '\\') {
      quoted.push_back('\\');
      quoted.push_back(static_cast<char>(byte));
    } else if (byte < 32 || byte >= 127) {
      quoted += "\\x";
      quoted.push_back(hex[byte >> 4]);
      quoted.push_back(hex[byte & 15]);
    } else {
      quoted.push_back(static_cast<char>(byte));
    }
  }
  quoted.push_back('"');
  return quoted;
}

}  // namespace cli
