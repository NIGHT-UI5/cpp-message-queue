#include <arpa/inet.h>

#include <string>
#include <vector>

#include <muduo/net/Buffer.h>

#include "check.h"
#include "net/frame_codec.h"

int main() {
  mq::Envelope publish;
  publish.set_request_id(11);
  publish.mutable_publish()->set_body(std::string("\xff\0hello", 7));
  std::string first;
  CHECK(mq::FrameCodec::Encode(publish, &first));

  publish.set_request_id(12);
  std::string second;
  CHECK(mq::FrameCodec::Encode(publish, &second));

  muduo::net::Buffer input;
  std::vector<mq::Envelope> messages;
  const auto receive = [&](mq::Envelope&& message) {
    messages.push_back(std::move(message));
    return true;
  };

  input.append(first.data(), 2);
  CHECK(mq::FrameCodec::Decode(input, receive));
  CHECK(input.readableBytes() == 2);
  CHECK(messages.empty());

  input.append(first.data() + 2, 3);
  CHECK(mq::FrameCodec::Decode(input, receive));
  CHECK(input.readableBytes() == 5);
  CHECK(messages.empty());

  input.append(first.data() + 5, first.size() - 5);
  input.append(second);
  CHECK(mq::FrameCodec::Decode(input, receive));
  CHECK(messages.size() == 2);
  CHECK(messages[0].request_id() == 11);
  CHECK(messages[1].request_id() == 12);
  CHECK(messages[0].publish().body() == publish.publish().body());
  CHECK(input.readableBytes() == 0);

  for (const std::uint32_t size : {0U, mq::FrameCodec::kMaxFrameSize + 1, 0xffffffffU}) {
    input.retrieveAll();
    const auto header = htonl(size);
    input.append(&header, sizeof(header));
    CHECK(!mq::FrameCodec::Decode(input, receive));
  }

  input.retrieveAll();
  const auto header = htonl(1);
  input.append(&header, sizeof(header));
  input.append("\x80", 1);
  CHECK(!mq::FrameCodec::Decode(input, receive));
  CHECK(messages.size() == 2);

  publish.mutable_publish()->set_body(std::string(mq::FrameCodec::kMaxFrameSize, 'x'));
  CHECK(!mq::FrameCodec::Encode(publish, &first));
}
