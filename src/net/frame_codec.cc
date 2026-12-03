#include "net/frame_codec.h"

#include <arpa/inet.h>

#include <cstring>
#include <utility>

#include <muduo/net/Buffer.h>

namespace mq {

constexpr std::uint32_t FrameCodec::kMaxFrameSize;

bool FrameCodec::Encode(const Envelope& envelope, std::string* frame) {
  const auto size = envelope.ByteSizeLong();
  if (size == 0 || size > kMaxFrameSize) {
    return false;
  }

  const auto header = htonl(static_cast<std::uint32_t>(size));
  frame->resize(sizeof(header) + size);
  std::memcpy(&(*frame)[0], &header, sizeof(header));
  return envelope.SerializeToArray(&(*frame)[sizeof(header)], static_cast<int>(size));
}

bool FrameCodec::Decode(muduo::net::Buffer& input, const Receiver& receive) {
  std::uint32_t header;
  while (input.readableBytes() >= sizeof(header)) {
    std::memcpy(&header, input.peek(), sizeof(header));
    const auto size = ntohl(header);
    if (size == 0 || size > kMaxFrameSize) {
      return false;
    }
    if (input.readableBytes() < sizeof(header) + size) {
      break;
    }

    Envelope envelope;
    if (!envelope.ParseFromArray(input.peek() + sizeof(header), static_cast<int>(size))) {
      return false;
    }
    input.retrieve(sizeof(header) + size);
    if (!receive(std::move(envelope))) {
      return false;
    }
  }
  return true;
}

}  // namespace mq
