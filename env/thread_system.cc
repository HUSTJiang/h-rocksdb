#include "rocksdb/thread_system.h"

#include <thread>

#include "env/composite_env_wrapper.h"
#include "rocksdb/convenience.h"
#include "rocksdb/utilities/customizable_util.h"
#include "rocksdb/utilities/object_registry.h"
#include "rocksdb/utilities/options_type.h"
#include "util/string_util.h"

namespace ROCKSDB_NAMESPACE {

ThreadSystem::ThreadSystem() {}

ThreadSystem::~ThreadSystem() {}

uint64_t ThreadSystem::GetThreadID() const {
  std::hash<std::thread::id> hasher;
  return hasher(std::this_thread::get_id());
}

class DefaultThreadSystem : public ThreadSystemWrapper {
 public:
  explicit DefaultThreadSystem(const std::shared_ptr<ThreadSystem>& base)
      : ThreadSystemWrapper(base) {}

  static const char* kClassName() { return "DefaultThreadSystem"; }
  const char* Name() const override { return kClassName(); }
};

static int RegisterBuiltinThreadSystems(ObjectLibrary& library,
                                        const std::string& /*arg*/) {
  library.AddFactory<ThreadSystem>(
      DefaultThreadSystem::kClassName(),
      [](const std::string& /*uri*/, std::unique_ptr<ThreadSystem>* guard,
         std::string* /* errmsg */) {
        guard->reset(new DefaultThreadSystem(ThreadSystem::Default()));
        return guard->get();
      });
  size_t num_types;
  return static_cast<int>(library.GetFactoryCount(&num_types));
}

Status ThreadSystem::CreateFromString(const ConfigOptions& config_options,
                                      const std::string& value,
                                      std::shared_ptr<ThreadSystem>* result) {
  auto default_ts = ThreadSystem::Default();
  if (default_ts->IsInstanceOf(value)) {
    *result = default_ts;
    return Status::OK();
  } else {
    static std::once_flag once;
    std::call_once(once, [&]() {
      RegisterBuiltinThreadSystems(*(ObjectLibrary::Default().get()), "");
    });
    return LoadSharedObject<ThreadSystem>(config_options, value, result);
  }
}

namespace {
static std::unordered_map<std::string, OptionTypeInfo> ts_wrapper_type_info = {
    {"target",
     OptionTypeInfo::AsCustomSharedPtr<ThreadSystem>(
         0, OptionVerificationType::kByName, OptionTypeFlags::kDontSerialize)},
};
}  // namespace
ThreadSystemWrapper::ThreadSystemWrapper(const std::shared_ptr<ThreadSystem>& t)
    : target_(t) {
  RegisterOptions("", &target_, &ts_wrapper_type_info);
}

Status ThreadSystemWrapper::PrepareOptions(const ConfigOptions& options) {
  if (target_ == nullptr) {
    target_ = ThreadSystem::Default();
  }
  return ThreadSystem::PrepareOptions(options);
}

std::string ThreadSystemWrapper::SerializeOptions(
    const ConfigOptions& config_options, const std::string& header) const {
  auto parent = ThreadSystem::SerializeOptions(config_options, "");
  if (config_options.IsShallow() || target_ == nullptr ||
      target_->IsInstanceOf(ThreadSystem::kDefaultName())) {
    return parent;
  } else {
    std::string result = header;
    if (!StartsWith(parent, OptionTypeInfo::kIdPropName())) {
      result.append(OptionTypeInfo::kIdPropName()).append("=");
    }
    result.append(parent);
    if (!EndsWith(result, config_options.delimiter)) {
      result.append(config_options.delimiter);
    }
    result.append("target=").append(target_->ToString(config_options));
    return result;
  }
}

}  // namespace ROCKSDB_NAMESPACE
