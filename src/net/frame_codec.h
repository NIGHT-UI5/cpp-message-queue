#pragma once

#include <cstdint>
#include <functional>
#include <string>

#include "mq.pb.h"

namespace muduo {
namespace net {
class Buffer;
}
}

namespace mq {

class FrameCodec {
 public:
  static constexpr std::uint32_t kMaxFrameSize = 4 * 1024 * 1024;
  using Receiver = std::function<bool(Envelope&&)>;

  static bool Encode(const Envelope& envelope, std::string* frame);
  static bool Decode(muduo::net::Buffer& input, const Receiver& receive);
};

}  // namespace mq
