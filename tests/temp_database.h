#pragma once

#include <cstdlib>
#include <string>
#include <unistd.h>

#include "check.h"

class TempDatabase {
 public:
  TempDatabase() {
    char path[] = "/tmp/cpp-message-queue-XXXXXX";
    const int file = mkstemp(path);
    CHECK(file >= 0);
    CHECK(close(file) == 0);
    path_ = path;
  }

  ~TempDatabase() {
    unlink(path_.c_str());
    unlink((path_ + "-wal").c_str());
    unlink((path_ + "-shm").c_str());
  }

  TempDatabase(const TempDatabase&) = delete;
  TempDatabase& operator=(const TempDatabase&) = delete;

  const std::string& path() const { return path_; }

 private:
  std::string path_;
};
