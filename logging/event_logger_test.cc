//  Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "logging/event_logger.h"

#include <string>

#include "test_util/testharness.h"

namespace ROCKSDB_NAMESPACE {

class EventLoggerTest : public testing::Test {};

class StringLogger : public Logger {
 public:
  using Logger::Logv;
  void Logv(const char* format, va_list ap) override {
    vsnprintf(buffer_, sizeof(buffer_), format, ap);
  }
  char* buffer() { return buffer_; }

 private:
  char buffer_[1000];
};

TEST_F(EventLoggerTest, SimpleTest) {
  StringLogger logger;
  EventLogger event_logger(&logger);
  event_logger.Log() << "id" << 5 << "event"
                     << "just_testing";
  std::string output(logger.buffer());
  ASSERT_TRUE(output.find("\"event\": \"just_testing\"") != std::string::npos);
  ASSERT_TRUE(output.find("\"id\": 5") != std::string::npos);
  ASSERT_TRUE(output.find("\"time_micros\"") != std::string::npos);
}

TEST_F(EventLoggerTest, DebugEventRespectsLoggerLevel) {
  StringLogger logger;
  logger.SetInfoLogLevel(InfoLogLevel::INFO_LEVEL);
  EventLogger event_logger(&logger);
  event_logger.Log() << "event" << "visible";
  ASSERT_FALSE(event_logger.IsEnabled(InfoLogLevel::DEBUG_LEVEL));
  event_logger.Log(InfoLogLevel::DEBUG_LEVEL) << "event" << "debug_only";
  const std::string info_output(logger.buffer());
  ASSERT_NE(std::string::npos, info_output.find("visible"));
  ASSERT_EQ(std::string::npos, info_output.find("debug_only"));

  logger.SetInfoLogLevel(InfoLogLevel::DEBUG_LEVEL);
  ASSERT_TRUE(event_logger.IsEnabled(InfoLogLevel::DEBUG_LEVEL));
  event_logger.Log(InfoLogLevel::DEBUG_LEVEL) << "event" << "debug_only";
  const std::string output(logger.buffer());
  ASSERT_NE(std::string::npos, output.find("[DEBUG]"));
  ASSERT_NE(std::string::npos, output.find("debug_only"));
}

}  // namespace ROCKSDB_NAMESPACE

int main(int argc, char** argv) {
  ROCKSDB_NAMESPACE::port::InstallStackTraceHandler();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
