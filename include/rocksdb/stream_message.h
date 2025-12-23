#pragma once

#include <cassert>
#include <string>

#include "rocksdb/rocksdb_namespace.h"

#define LSN_TYPE uint64_t

namespace ROCKSDB_NAMESPACE {
enum MsgType : uint8_t {
  kMsgTypeData,
  kMsgTypeTerminate,
  kMsgTypeMaxValid,
  kMsgTypeMaxValue = 0x7F
};

class StreamMsg {
public:
  StreamMsg(const MsgType type) :type_(type) {};
  StreamMsg(const MsgType type, const std::string &content, LSN_TYPE lsn) :type_(type), content_(content), lsn_(lsn) {};
  bool IsDataMsg() const {
    return type_ == MsgType::kMsgTypeData;
  }
  MsgType GetMsgType() const {
    return type_;
  }

  const std::string& GetData() const {
    assert(IsDataMsg());
    return content_;
  }

  LSN_TYPE GetLSN() const {
    assert(IsDataMsg());
    return lsn_;
  }
protected:
  MsgType type_;
  std::string content_;
  LSN_TYPE lsn_;
};


class CommandMsg: public StreamMsg {
public:
  static CommandMsg BuildTerminateMsg() {
    return CommandMsg(MsgType::kMsgTypeTerminate);
  }
private:
  CommandMsg(const MsgType type): StreamMsg(type) {};
};

}  // namespace ROCKSDB_NAMESPACE
