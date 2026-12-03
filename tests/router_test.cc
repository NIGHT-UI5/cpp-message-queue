#include <initializer_list>
#include <string>
#include <vector>

#include "broker/router.h"
#include "check.h"

namespace {

void Expect(const mq::Router& router, const char* exchange, const char* key,
            mq::ErrorCode code, std::initializer_list<std::string> queues = {}) {
  const auto result = router.Route(exchange, key);
  CHECK(result.code == code);
  CHECK(result.queues == std::vector<std::string>(queues));
}

void Direct() {
  mq::Router router;
  CHECK(router.DeclareExchange("", mq::DIRECT) == mq::BAD_REQUEST);
  CHECK(router.DeclareExchange("orders", mq::EXCHANGE_TYPE_UNSPECIFIED) == mq::BAD_REQUEST);
  CHECK(router.DeclareExchange("orders", mq::DIRECT) == mq::OK);
  CHECK(router.DeclareExchange("orders", mq::TOPIC) == mq::TYPE_CONFLICT);
  CHECK(router.DeclareQueue("") == mq::BAD_REQUEST);
  CHECK(router.DeclareQueue("points") == mq::OK);
  CHECK(router.Bind("missing", "points", "order.paid") == mq::NOT_FOUND);
  CHECK(router.Bind("orders", "missing", "order.paid") == mq::NOT_FOUND);
  CHECK(router.Bind("orders", "points", "order.paid") == mq::OK);
  CHECK(router.Bind("orders", "points", "order.paid") == mq::OK);
  CHECK(router.DeclareExchange("orders", mq::DIRECT) == mq::OK);
  CHECK(router.DeclareQueue("points") == mq::OK);
  Expect(router, "missing", "order.paid", mq::NOT_FOUND);
  Expect(router, "orders", "order", mq::UNROUTABLE);
  Expect(router, "orders", "order.paid", mq::OK, {"points"});

  CHECK(router.Bind("orders", "points", "a..b") == mq::OK);
  CHECK(router.Bind("orders", "points", "") == mq::OK);
  Expect(router, "orders", "a..b", mq::OK, {"points"});
  Expect(router, "orders", "", mq::OK, {"points"});
}

void Fanout() {
  mq::Router router;
  CHECK(router.DeclareExchange("broadcast", mq::FANOUT) == mq::OK);
  CHECK(router.DeclareQueue("notice") == mq::OK);
  CHECK(router.DeclareQueue("points") == mq::OK);
  CHECK(router.Bind("broadcast", "notice", "") == mq::OK);
  CHECK(router.Bind("broadcast", "notice", ".ignored.") == mq::OK);
  CHECK(router.Bind("broadcast", "points", "ignored") == mq::OK);
  Expect(router, "broadcast", "any..key", mq::OK, {"notice", "points"});
}

void Topic() {
  mq::Router router;
  CHECK(router.DeclareExchange("events", mq::TOPIC) == mq::OK);
  for (const auto* queue : {"all", "errors", "orders", "complex"}) {
    CHECK(router.DeclareQueue(queue) == mq::OK);
  }
  CHECK(router.Bind("events", "all", "#") == mq::OK);
  CHECK(router.Bind("events", "orders", "order.*") == mq::OK);
  CHECK(router.Bind("events", "orders", "order.paid") == mq::OK);
  CHECK(router.Bind("events", "errors", "#.error") == mq::OK);
  CHECK(router.Bind("events", "complex", "#.*.paid.#.done.#") == mq::OK);

  Expect(router, "events", "order.paid", mq::OK, {"all", "orders"});
  Expect(router, "events", "order.paid.extra", mq::OK, {"all"});
  Expect(router, "events", "order", mq::OK, {"all"});
  Expect(router, "events", "error", mq::OK, {"all", "errors"});
  Expect(router, "events", "app.service.error", mq::OK, {"all", "errors"});
  Expect(router, "events", "order.paid.done", mq::OK, {"all", "complex"});
  Expect(router, "events", "x.order.paid.one.two.done.last", mq::OK, {"all", "complex"});
  for (const auto* invalid : {"", ".", "a..b", ".a", "a.", "a*b", "**", "b#"}) {
    CHECK(router.Bind("events", "orders", invalid) == mq::BAD_REQUEST);
    Expect(router, "events", invalid, mq::BAD_REQUEST);
  }
}

}  // namespace

int main() {
  Direct();
  Fanout();
  Topic();
}
