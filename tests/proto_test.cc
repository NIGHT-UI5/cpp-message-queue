#include <string>

#include "check.h"
#include "mq.pb.h"

int main() {
  GOOGLE_PROTOBUF_VERIFY_VERSION;

  const std::string body("a\0\xff\x80", 4);
  mq::Envelope outgoing;
  outgoing.set_request_id(37);
  auto* publish = outgoing.mutable_publish();
  publish->set_exchange("orders");
  publish->set_routing_key("order.paid");
  publish->set_message_id("pay-001");
  publish->set_body(body);

  std::string bytes;
  CHECK(outgoing.SerializeToString(&bytes));

  mq::Envelope incoming;
  CHECK(incoming.ParseFromString(bytes));
  CHECK(incoming.request_id() == 37);
  CHECK(incoming.has_publish());
  CHECK(incoming.publish().exchange() == "orders");
  CHECK(incoming.publish().routing_key() == "order.paid");
  CHECK(incoming.publish().message_id() == "pay-001");
  CHECK(incoming.publish().body() == body);
}
