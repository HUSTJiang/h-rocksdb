#pragma once

#include "rocksdb/customizable.h"
#include "rocksdb/env.h"
#include "rocksdb/status.h"

namespace ROCKSDB_NAMESPACE {

struct ConfigOptions;

// A ThreadSystem is an interface used by the rocksdb implementation to access
// concurrent functionalities, such as posix multi threads
// The interface allows for fine grained control of individual thread
// operations, such as schdule/unscheule functions, scale out/in thread pool
// size, etc
//
// NewCompositeEnv can be used to create an Env with a custom ThreadSystem for
// DBOptions::env.
//
// Exceptions MUST NOT propagate out of overridden functions into RocksDB,
// because RocksDB is not exception-safe. This could cause undefined behavior
// including data loss, unreported corruption, deadlocks, and more.
class ThreadSystem : public Customizable {
 public:
  ThreadSystem();

  // No copying allowed
  ThreadSystem(const ThreadSystem&) = delete;
  void operator=(const ThreadSystem&) = delete;

  virtual ~ThreadSystem();

  static const char* Type() { return "ThreadSystem"; }
  static const char* kDefaultName() { return "DefaultThreadSystem"; }

  // Loads the ThreadSystem specified by the input value into the result
  // @see Customizable for a more detailed description of the parameters and
  // return codes
  // @param config_options Controls how the ThreadSystem is loaded
  // @param value The name and optional properties describing the thread system
  //      to load.
  // @param result On success, returns the loaded ThreadSystem
  // @return OK if the ThreadSystem was successfully loaded.
  // @return not-OK if the load failed.
  static Status CreateFromString(const ConfigOptions& options,
                                 const std::string& value,
                                 std::shared_ptr<ThreadSystem>* result);

  // Return a default ThreadSystem suitable for the current operating
  // system.
  static std::shared_ptr<ThreadSystem> Default();

  // Arrange to run "(*function)(arg)" once in a background thread, in
  // the thread pool specified by pri. By default, jobs go to the 'Env::Priority::LOW'
  // priority thread pool.

  // "function" may run in an unspecified thread.  Multiple functions
  // added to the same thread system may run concurrently in different threads.
  // I.e., the caller may not assume that background work items are
  // serialized.
  // When the UnSchedule function is called, the unschedFunction
  // registered at the time of Schedule is invoked with arg as a parameter.
  virtual void Schedule(void (*function)(void* arg), void* arg,
                        Env::Priority pri = Env::Priority::LOW, void* tag = nullptr,
                        void (*unschedFunction)(void* arg) = nullptr) = 0;

  // Arrange to remove jobs for given arg from the queue_ if they are not
  // already scheduled. Caller is expected to have exclusive lock on arg.
  virtual int UnSchedule(void* /*arg*/, Env::Priority /*pri*/) { return 0; }

  // Start a new thread, invoking "function(arg)" within the new thread.
  // When "function(arg)" returns, the thread will be destroyed.
  virtual void StartThread(void (*function)(void* arg), void* arg) = 0;

  // Start a new thread, invoking "function(args...)" within the new thread.
  // When "function(args...)" returns, the thread will be destroyed.
  template <typename FunctionT, typename... Args>
  void StartThreadTyped(FunctionT function, Args&&... args) {
    using FWType = FunctorWrapper<Args...>;
    StartThread(
        [](void* arg) {
          auto* functor = static_cast<FWType*>(arg);
          functor->invoke();
          delete functor;
        },
        new FWType(std::function<void(Args...)>(function),
                   std::forward<Args>(args)...));
  }

  // Wait for all threads started by StartThread to terminate.
  virtual void WaitForJoin() {}

  // Reserve available background threads in the specified thread pool.
  virtual int ReserveThreads(int /*threads_to_be_reserved*/, Env::Priority /*pri*/) {
    return 0;
  }

  // Release a specific number of reserved threads from the specified thread
  // pool
  virtual int ReleaseThreads(int /*threads_to_be_released*/, Env::Priority /*pri*/) {
    return 0;
  }

  // Get thread pool queue length for specific thread pool.
  virtual unsigned int GetThreadPoolQueueLen(Env::Priority /*pri*/ = Env::Priority::LOW) const {
    return 0;
  }

  // The number of background worker threads of a specific thread pool
  // for this thread system. 'Env::Priority::LOW' is the default pool.
  // default number: 1
  virtual void SetBackgroundThreads(int number, Env::Priority pri = Env::Priority::LOW) = 0;
  virtual int GetBackgroundThreads(Env::Priority pri = Env::Priority::LOW) = 0;

  // Enlarge number of background worker threads of a specific thread pool
  // for this thread system if it is smaller than specified. 'Env::Priority::LOW' is the
  // default pool.
  virtual void IncBackgroundThreadsIfNeeded(int number, Env::Priority pri) = 0;

  // Lower IO priority for threads from the specified pool.
  virtual void LowerThreadPoolIOPriority(Env::Priority /*pool*/ = Env::Priority::LOW) {}

  // Lower CPU priority for threads from the specified pool.
  virtual Status LowerThreadPoolCPUPriority(Env::Priority /*pool*/,
                                            CpuPriority /*pri*/) {
    return Status::NotSupported(
        "ThreadSystem::LowerThreadPoolCPUPriority(Priority, CpuPriority) not "
        "supported");
  }

  // Lower CPU priority for threads from the specified pool.
  virtual void LowerThreadPoolCPUPriority(Env::Priority /*pool*/ = Env::Priority::LOW) {}

  // Returns the ID of the current thread.
  virtual uint64_t GetThreadID() const;

  virtual void SetHostEnv(Env * /*env*/) {}
};

// An implementation of ThreadSystem that forwards all calls to another
// ThreadSystem. May be useful to clients who wish to override just part of the
// functionality of another ThreadSystem.
class ThreadSystemWrapper : public ThreadSystem {
 public:
  // Initialize an ThreadSystem that delegates all calls to *t
  explicit ThreadSystemWrapper(const std::shared_ptr<ThreadSystem>& t);
  ~ThreadSystemWrapper() override {}

  // Return the target to which this ThreadSystem forwards all calls
  ThreadSystem* target() const { return target_.get(); }

  // The following text is boilerplate that forwards all methods to target()
  virtual void Schedule(void (*function)(void* arg), void* arg,
                        Env::Priority pri = Env::Priority::LOW, void* tag = nullptr,
                        void (*unschedFunction)(void* arg) = nullptr) override {
    target_->Schedule(function, arg, pri, tag, unschedFunction);
  }

  virtual int UnSchedule(void* arg, Env::Priority pri) override {
    return target_->UnSchedule(arg, pri);
  }

  virtual void StartThread(void (*function)(void* arg), void* arg) override {
    return target_->StartThread(function, arg);
  };

  virtual void WaitForJoin() override { return target_->WaitForJoin(); }

  virtual int ReserveThreads(int threads_to_be_reserved,
                             Env::Priority pri) override {
    return target_->ReserveThreads(threads_to_be_reserved, pri);
  }

  virtual int ReleaseThreads(int threads_to_be_released,
                             Env::Priority pri) override {
    return target_->ReleaseThreads(threads_to_be_released, pri);
  }

  virtual unsigned int GetThreadPoolQueueLen(
      Env::Priority pri = Env::Priority::LOW) const override {
    return target_->GetThreadPoolQueueLen(pri);
  }

  virtual void SetBackgroundThreads(int number, Env::Priority pri = Env::Priority::LOW) override {
    return target_->SetBackgroundThreads(number, pri);
  }

  virtual int GetBackgroundThreads(Env::Priority pri = Env::Priority::LOW) override {
    return target_->GetBackgroundThreads(pri);
  }

  virtual void IncBackgroundThreadsIfNeeded(int number, Env::Priority pri) override {
    return target_->IncBackgroundThreadsIfNeeded(number, pri);
  }

  virtual void LowerThreadPoolIOPriority(Env::Priority pool = Env::Priority::LOW) override {
    return target_->LowerThreadPoolIOPriority(pool);
  }

  virtual Status LowerThreadPoolCPUPriority(Env::Priority pool,
                                            CpuPriority pri) override {
    return target_->LowerThreadPoolCPUPriority(pool, pri);
  }

  virtual void LowerThreadPoolCPUPriority(Env::Priority pool = Env::Priority::LOW) override {
    return target_->LowerThreadPoolCPUPriority(pool);
  }

  virtual uint64_t GetThreadID() const override {
    return target_->GetThreadID();
  }

  Status PrepareOptions(const ConfigOptions& options) override;
  std::string SerializeOptions(const ConfigOptions& config_options,
                               const std::string& header) const override;
  const Customizable* Inner() const override { return target_.get(); }

 protected:
  std::shared_ptr<ThreadSystem> target_;
};

}  // namespace ROCKSDB_NAMESPACE