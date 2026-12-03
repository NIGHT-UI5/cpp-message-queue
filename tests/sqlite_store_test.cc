#include <string>

#include <sqlite3.h>

#include "check.h"
#include "store/sqlite_store.h"
#include "temp_database.h"

namespace {

int Scalar(const std::string& path, const char* query) {
  sqlite3* db = nullptr;
  CHECK(sqlite3_open_v2(path.c_str(), &db, SQLITE_OPEN_READONLY, nullptr) == SQLITE_OK);
  sqlite3_stmt* statement = nullptr;
  CHECK(sqlite3_prepare_v2(db, query, -1, &statement, nullptr) == SQLITE_OK);
  CHECK(sqlite3_step(statement) == SQLITE_ROW);
  const int value = sqlite3_column_int(statement, 0);
  CHECK(sqlite3_finalize(statement) == SQLITE_OK);
  CHECK(sqlite3_close(db) == SQLITE_OK);
  return value;
}

void CheckRows(const std::string& path, int messages, int entries) {
  CHECK(Scalar(path, "SELECT count(*) FROM messages") == messages);
  CHECK(Scalar(path, "SELECT count(*) FROM queue_entries") == entries);
}

}  // namespace

int main() {
  TempDatabase database;
  const std::string bytes("first\0\xff", 7);
  {
    mq::SqliteStore store(database.path());
    store.DeclareExchange("orders", mq::TOPIC);
    store.DeclareExchange("orders", mq::TOPIC);
    store.DeclareQueue("points");
    store.DeclareQueue("notice");
    store.Bind("orders", "points", "order.*");
    store.Bind("orders", "points", "order.*");
    store.Bind("orders", "notice", "order.paid");

    auto entries = store.Append({{"pay-001", bytes, {"points", "notice"}}});
    CHECK(entries.size() == 2);
    CHECK(entries[0].entry.payload == entries[1].entry.payload);
    CHECK(!entries[0].entry.redelivered);
    CheckRows(database.path(), 1, 2);
    CHECK(Scalar(database.path(), "SELECT count(*) FROM pragma_journal_mode "
                                  "WHERE journal_mode = 'wal'") == 1);
    CHECK(Scalar(database.path(), "SELECT count(*) FROM pragma_index_list('queue_entries') "
                                  "WHERE name = 'idx_queue_entries_msg'") == 1);

    bool rolled_back = false;
    try {
      store.Append({{"before-error", "", {"notice"}}, {"bad", "", {"points", "missing"}}});
    } catch (const mq::StorageError&) {
      rolled_back = true;
    }
    CHECK(rolled_back);
    CheckRows(database.path(), 1, 2);
    store.Append({{"pay-002", "", {"points"}}});
    CheckRows(database.path(), 2, 3);
  }
  {
    mq::SqliteStore store(database.path(), mq::SyncMode::kNormal);
    const auto state = store.Load();
    CHECK(state.exchanges.size() == 1);
    CHECK(state.exchanges[0].first == "orders");
    CHECK(state.exchanges[0].second == mq::TOPIC);
    CHECK(state.queues.size() == 2);
    CHECK(state.bindings.size() == 2);
    CHECK(state.bindings[0].queue == "notice");
    CHECK(state.bindings[0].key == "order.paid");
    CHECK(state.bindings[1].queue == "points");
    CHECK(state.bindings[1].key == "order.*");

    CHECK(state.entries.size() == 3);
    const auto& points = state.entries[0].entry;
    const auto& notice = state.entries[1].entry;
    const auto& second = state.entries[2].entry;
    CHECK(points.entry_id < notice.entry_id && notice.entry_id < second.entry_id);
    CHECK(state.entries[0].queue == "points");
    CHECK(state.entries[1].queue == "notice");
    CHECK(state.entries[2].queue == "points");
    CHECK(points.redelivered && notice.redelivered && second.redelivered);
    CHECK(points.payload == notice.payload);
    CHECK(points.payload->message_id == "pay-001");
    CHECK(points.payload->body == bytes);
    CHECK(second.payload->message_id == "pay-002");
    CHECK(second.payload->body.empty());

    store.Ack(points.entry_id, points.payload->row_id);
    CheckRows(database.path(), 2, 2);
    store.Ack(notice.entry_id, notice.payload->row_id);
    CheckRows(database.path(), 1, 1);
    store.Ack(second.entry_id, second.payload->row_id);
    CheckRows(database.path(), 0, 0);
  }
  mq::SqliteStore store(database.path());
  CHECK(store.Load().entries.empty());
}
