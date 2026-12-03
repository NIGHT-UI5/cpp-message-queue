#include "store/sqlite_store.h"

#include <unordered_map>

#include <sqlite3.h>

namespace mq {
namespace {

using Database = std::unique_ptr<sqlite3, decltype(&sqlite3_close)>;
using Statement = std::unique_ptr<sqlite3_stmt, decltype(&sqlite3_finalize)>;

[[noreturn]] void Fail(sqlite3* db, const char* action) {
  throw StorageError(std::string(action) + ": " + sqlite3_errmsg(db));
}

void Check(sqlite3* db, int status, const char* action) {
  if (status != SQLITE_OK) {
    Fail(db, action);
  }
}

void Execute(sqlite3* db, const char* sql) {
  Check(db, sqlite3_exec(db, sql, nullptr, nullptr, nullptr), sql);
}

Statement Prepare(sqlite3* db, const char* sql) {
  sqlite3_stmt* prepared = nullptr;
  const int status = sqlite3_prepare_v2(db, sql, -1, &prepared, nullptr);
  Statement statement(prepared, sqlite3_finalize);
  Check(db, status, sql);
  return statement;
}

class Cursor {
 public:
  explicit Cursor(const Statement& statement) : statement_(statement.get()) {}
  ~Cursor() {
    sqlite3_reset(statement_);
    sqlite3_clear_bindings(statement_);
  }

  Cursor(const Cursor&) = delete;
  Cursor& operator=(const Cursor&) = delete;

  void Text(int index, const std::string& value) {
    CheckBind(sqlite3_bind_text64(statement_, index, value.c_str(), value.size(),
                                  SQLITE_TRANSIENT, SQLITE_UTF8));
  }

  void Blob(int index, const std::string& value) {
    CheckBind(sqlite3_bind_blob64(statement_, index, value.c_str(), value.size(),
                                  SQLITE_TRANSIENT));
  }

  void Int(int index, std::int64_t value) {
    CheckBind(sqlite3_bind_int64(statement_, index, value));
  }

  std::int64_t Int(int index) const {
    return sqlite3_column_int64(statement_, index);
  }

  std::string Bytes(int index, bool blob = false) const {
    const void* value = blob ? sqlite3_column_blob(statement_, index)
                             : sqlite3_column_text(statement_, index);
    const auto size = sqlite3_column_bytes(statement_, index);
    return size == 0 ? std::string() : std::string(static_cast<const char*>(value), size);
  }

  bool Row() {
    const int status = sqlite3_step(statement_);
    if (status == SQLITE_ROW) {
      return true;
    }
    if (status == SQLITE_DONE) {
      return false;
    }
    Fail(sqlite3_db_handle(statement_), sqlite3_sql(statement_));
  }

  void Done() {
    if (Row()) {
      throw StorageError("unexpected row from SQLite write");
    }
  }

 private:
  void CheckBind(int status) const {
    Check(sqlite3_db_handle(statement_), status, "bind SQLite parameter");
  }

  sqlite3_stmt* const statement_;
};

class Transaction {
 public:
  explicit Transaction(sqlite3* db, const char* begin = "BEGIN IMMEDIATE") : db_(db) {
    Execute(db_, begin);
  }
  ~Transaction() {
    if (!committed_) {
      sqlite3_exec(db_, "ROLLBACK", nullptr, nullptr, nullptr);
    }
  }

  Transaction(const Transaction&) = delete;
  Transaction& operator=(const Transaction&) = delete;

  void Commit() {
    Execute(db_, "COMMIT");
    committed_ = true;
  }

 private:
  sqlite3* const db_;
  bool committed_ = false;
};

Database Open(const std::string& path, SyncMode sync_mode) {
  sqlite3* handle = nullptr;
  const int status = sqlite3_open_v2(path.c_str(), &handle,
                                    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE |
                                        SQLITE_OPEN_NOMUTEX,
                                    nullptr);
  Database db(handle, sqlite3_close);
  if (!db) {
    throw StorageError(std::string("open SQLite: ") + sqlite3_errstr(status));
  }
  Check(db.get(), status, "open SQLite");
  Check(db.get(), sqlite3_busy_timeout(db.get(), 2000), "set SQLite busy timeout");
  Execute(db.get(), "PRAGMA foreign_keys = ON");
  {
    const auto pragma = Prepare(db.get(), "PRAGMA journal_mode = WAL");
    Cursor mode(pragma);
    if (!mode.Row() || mode.Bytes(0) != "wal") {
      throw StorageError("SQLite database did not enter WAL mode");
    }
  }
  Execute(db.get(), sync_mode == SyncMode::kFull
                        ? "PRAGMA synchronous = FULL"
                        : "PRAGMA synchronous = NORMAL");
  Execute(db.get(), R"SQL(
    CREATE TABLE IF NOT EXISTS exchanges (
      name TEXT PRIMARY KEY, type INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS queues (
      name TEXT PRIMARY KEY
    );
    CREATE TABLE IF NOT EXISTS bindings (
      exchange_name TEXT NOT NULL REFERENCES exchanges(name),
      queue_name TEXT NOT NULL REFERENCES queues(name),
      binding_key TEXT NOT NULL,
      PRIMARY KEY (exchange_name, queue_name, binding_key)
    );
    CREATE TABLE IF NOT EXISTS messages (
      row_id INTEGER PRIMARY KEY AUTOINCREMENT,
      message_id TEXT NOT NULL,
      body BLOB NOT NULL
    );
    CREATE TABLE IF NOT EXISTS queue_entries (
      entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
      queue_name TEXT NOT NULL REFERENCES queues(name),
      message_row_id INTEGER NOT NULL REFERENCES messages(row_id),
      UNIQUE (queue_name, message_row_id)
    );
    CREATE INDEX IF NOT EXISTS idx_queue_entries_msg ON queue_entries(message_row_id);
  )SQL");
  return db;
}

}  // namespace

struct SqliteStore::Impl {
  Impl(const std::string& path, SyncMode mode)
      : db(Open(path, mode)),
        insert_exchange(Prepare(db.get(), "INSERT INTO exchanges VALUES (?, ?) "
                                          "ON CONFLICT(name) DO NOTHING")),
        insert_queue(Prepare(db.get(), "INSERT INTO queues VALUES (?) "
                                       "ON CONFLICT(name) DO NOTHING")),
        insert_binding(Prepare(db.get(), "INSERT INTO bindings VALUES (?, ?, ?) "
                                         "ON CONFLICT(exchange_name, queue_name, binding_key) "
                                         "DO NOTHING")),
        insert_message(Prepare(db.get(), "INSERT INTO messages(message_id, body) VALUES (?, ?)")),
        insert_entry(Prepare(db.get(), "INSERT INTO queue_entries(queue_name, message_row_id) "
                                       "VALUES (?, ?)")),
        delete_entry(Prepare(db.get(), "DELETE FROM queue_entries "
                                       "WHERE entry_id = ? AND message_row_id = ?")),
        has_entries(Prepare(db.get(), "SELECT EXISTS(SELECT 1 FROM queue_entries "
                                       "WHERE message_row_id = ?)")),
        delete_message(Prepare(db.get(), "DELETE FROM messages WHERE row_id = ?")) {}

  Database db;
  Statement insert_exchange;
  Statement insert_queue;
  Statement insert_binding;
  Statement insert_message;
  Statement insert_entry;
  Statement delete_entry;
  Statement has_entries;
  Statement delete_message;
};

SqliteStore::SqliteStore(const std::string& path, SyncMode sync_mode)
    : impl_(new Impl(path, sync_mode)) {}

SqliteStore::~SqliteStore() = default;

void SqliteStore::DeclareExchange(const std::string& name, ExchangeType type) {
  Cursor cursor(impl_->insert_exchange);
  cursor.Text(1, name);
  cursor.Int(2, type);
  cursor.Done();
}

void SqliteStore::DeclareQueue(const std::string& name) {
  Cursor cursor(impl_->insert_queue);
  cursor.Text(1, name);
  cursor.Done();
}

void SqliteStore::Bind(const std::string& exchange, const std::string& queue,
                       const std::string& key) {
  Cursor cursor(impl_->insert_binding);
  cursor.Text(1, exchange);
  cursor.Text(2, queue);
  cursor.Text(3, key);
  cursor.Done();
}

std::vector<StoredEntry> SqliteStore::Append(std::vector<PublishRecord> messages) {
  std::vector<StoredEntry> entries;
  if (messages.empty()) {
    return entries;
  }

  auto* db = impl_->db.get();
  Transaction transaction(db);
  for (auto& message : messages) {
    if (message.queues.empty()) {
      throw StorageError("cannot append a message without a queue");
    }
    {
      Cursor cursor(impl_->insert_message);
      cursor.Text(1, message.message_id);
      cursor.Blob(2, message.body);
      cursor.Done();
    }
    const auto payload = std::make_shared<const MessagePayload>(MessagePayload{
        sqlite3_last_insert_rowid(db), std::move(message.message_id), std::move(message.body)});
    for (auto& queue : message.queues) {
      Cursor cursor(impl_->insert_entry);
      cursor.Text(1, queue);
      cursor.Int(2, payload->row_id);
      cursor.Done();
      entries.push_back({std::move(queue), {sqlite3_last_insert_rowid(db), payload, false}});
    }
  }
  transaction.Commit();
  return entries;
}

void SqliteStore::Ack(std::int64_t entry_id, std::int64_t message_row_id) {
  auto* db = impl_->db.get();
  Transaction transaction(db);
  {
    Cursor cursor(impl_->delete_entry);
    cursor.Int(1, entry_id);
    cursor.Int(2, message_row_id);
    cursor.Done();
    if (sqlite3_changes(db) != 1) {
      throw StorageError("acknowledged queue entry is missing from SQLite");
    }
  }
  bool has_entries;
  {
    Cursor cursor(impl_->has_entries);
    cursor.Int(1, message_row_id);
    if (!cursor.Row()) {
      throw StorageError("missing SQLite queue reference count");
    }
    has_entries = cursor.Int(0) != 0;
  }
  if (!has_entries) {
    Cursor cursor(impl_->delete_message);
    cursor.Int(1, message_row_id);
    cursor.Done();
  }
  transaction.Commit();
}

StoredState SqliteStore::Load() const {
  auto* db = impl_->db.get();
  Transaction transaction(db, "BEGIN");
  StoredState state;
  {
    const auto query = Prepare(db, "SELECT name, type FROM exchanges ORDER BY name");
    Cursor cursor(query);
    while (cursor.Row()) {
      state.exchanges.emplace_back(cursor.Bytes(0), static_cast<ExchangeType>(cursor.Int(1)));
    }
  }
  {
    const auto query = Prepare(db, "SELECT name FROM queues ORDER BY name");
    Cursor cursor(query);
    while (cursor.Row()) {
      state.queues.push_back(cursor.Bytes(0));
    }
  }
  {
    const auto query = Prepare(db, "SELECT exchange_name, queue_name, binding_key "
                                   "FROM bindings ORDER BY exchange_name, queue_name, binding_key");
    Cursor cursor(query);
    while (cursor.Row()) {
      state.bindings.push_back({cursor.Bytes(0), cursor.Bytes(1), cursor.Bytes(2)});
    }
  }
  {
    const auto query = Prepare(db, "SELECT e.entry_id, e.queue_name, m.row_id, m.message_id, m.body "
                                   "FROM queue_entries AS e JOIN messages AS m "
                                   "ON m.row_id = e.message_row_id ORDER BY e.entry_id ASC");
    Cursor cursor(query);
    std::unordered_map<std::int64_t, std::shared_ptr<const MessagePayload>> payloads;
    while (cursor.Row()) {
      const auto row_id = cursor.Int(2);
      auto& payload = payloads[row_id];
      if (!payload) {
        payload = std::make_shared<const MessagePayload>(
            MessagePayload{row_id, cursor.Bytes(3), cursor.Bytes(4, true)});
      }
      state.entries.push_back({cursor.Bytes(1), {cursor.Int(0), payload, true}});
    }
  }
  transaction.Commit();
  return state;
}

}  // namespace mq
