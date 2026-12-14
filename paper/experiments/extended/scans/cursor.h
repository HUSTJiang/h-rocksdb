#pragma once
#include "scan.h"
#include <cstdint>

// This binding has one foreground worker. Each write ends the current view.
class Cursor {
 public:
  explicit Cursor(bool reuse) : reuse_(reuse) {}
  Cursor(const Cursor&) = delete;
  Cursor& operator=(const Cursor&) = delete;
  ~Cursor() { release(); }
  void release();
  int range(void* worker, const unsigned char* key, int n, Row* rows);
  uint64_t opens() const { return opens_; }
 private:
  void* ptr_ = nullptr;
  const bool reuse_;
  uint64_t opens_ = 0;
};
