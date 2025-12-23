#pragma once

#include <queue>
#include <mutex>

#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/stream_message.h"

namespace ROCKSDB_NAMESPACE {

using std_stream = std::queue<StreamMsg>;

// A basic thread safe queue (one writer and one reader)
class Stream {
public:
Stream() : stream_(std::make_unique<std_stream>()) {}

StreamMsg back() {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    return stream_->back();
}

StreamMsg front() {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    return stream_->front();
}

bool empty() {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    return stream_->empty();
}

size_t size() {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    return stream_->size();
}

void push(StreamMsg msg) {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    stream_->push(msg);
}

void pop() {
    std::lock_guard<std::mutex> lock(stream_mutex_);
    stream_->pop();
}

protected:
    std::unique_ptr<std_stream> stream_;
    std::mutex stream_mutex_;
};

}  // namespace ROCKSDB_NAMESPACE
