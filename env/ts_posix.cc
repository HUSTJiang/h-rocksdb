#include "port/lang.h"
#if !defined(OS_WIN)

#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <deque>
#include <set>
#include <vector>

#include "env/composite_env_wrapper.h"
#include "port/port.h"
#include "rocksdb/env.h"
#include "rocksdb/options.h"
#include "rocksdb/thread_system.h"
#include "test_util/sync_point.h"
#include "util/random.h"
#include "util/string_util.h"
#include "util/thread_local.h"
#include "util/threadpool_imp.h"

namespace ROCKSDB_NAMESPACE {

namespace {

class PosixThreadSystem : public ThreadSystem {
 public:
  PosixThreadSystem();

  static const char* kClassName() { return "PosixThreadSystem"; }
  const char* Name() const override { return kClassName(); }
  const char* NickName() const override { return kDefaultName(); }

  ~PosixThreadSystem() override { Shutdown(); }

  void Shutdown() {
    WaitForJoin();
    for (int pool_id = 0; pool_id < Env::Priority::TOTAL; ++pool_id) {
      thread_pools_[pool_id].JoinAllThreads();
    }
  }

  void Schedule(void (*function)(void* arg1), void* arg,
                Env::Priority pri = Env::Priority::LOW, void* tag = nullptr,
                void (*unschedFunction)(void* arg) = nullptr) override;

  int UnSchedule(void* arg, Env::Priority pri) override;

  void StartThread(void (*function)(void* arg), void* arg) override;

  void WaitForJoin() override;

  unsigned int GetThreadPoolQueueLen(
      Env::Priority pri = Env::Priority::LOW) const override;

  int ReserveThreads(int threads_to_be_reserved, Env::Priority pri) override;

  int ReleaseThreads(int threads_to_be_released, Env::Priority pri) override;

  uint64_t GetThreadID() const override {
    uint64_t thread_id = 0;
#if defined(_GNU_SOURCE) && defined(__GLIBC_PREREQ)
#if __GLIBC_PREREQ(2, 30)
    thread_id = ::gettid();
#else   // __GLIBC_PREREQ(2, 30)
    pthread_t tid = pthread_self();
    memcpy(&thread_id, &tid, std::min(sizeof(thread_id), sizeof(tid)));
#endif  // __GLIBC_PREREQ(2, 30)
#else   // defined(_GNU_SOURCE) && defined(__GLIBC_PREREQ)
    pthread_t tid = pthread_self();
    memcpy(&thread_id, &tid, std::min(sizeof(thread_id), sizeof(tid)));
#endif  // defined(_GNU_SOURCE) && defined(__GLIBC_PREREQ)
    return thread_id;
  }

  // Allow increasing the number of worker threads.
  void SetBackgroundThreads(int num, Env::Priority pri) override {
    assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
    thread_pools_[pri].SetBackgroundThreads(num);
  }

  int GetBackgroundThreads(Env::Priority pri) override {
    assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
    return thread_pools_[pri].GetBackgroundThreads();
  }

  // Allow increasing the number of worker threads.
  void IncBackgroundThreadsIfNeeded(int num, Env::Priority pri) override {
    assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
    thread_pools_[pri].IncBackgroundThreadsIfNeeded(num);
  }

  void LowerThreadPoolIOPriority(Env::Priority pool) override {
    assert(pool >= Env::Priority::BOTTOM && pool <= Env::Priority::HIGH);
#ifdef OS_LINUX
    thread_pools_[pool].LowerIOPriority();
#else
    (void)pool;
#endif
  }

  void LowerThreadPoolCPUPriority(Env::Priority pool) override {
    assert(pool >= Env::Priority::BOTTOM && pool <= Env::Priority::HIGH);
    thread_pools_[pool].LowerCPUPriority(CpuPriority::kLow);
  }

  Status LowerThreadPoolCPUPriority(Env::Priority pool,
                                    CpuPriority pri) override {
    assert(pool >= Env::Priority::BOTTOM && pool <= Env::Priority::HIGH);
    thread_pools_[pool].LowerCPUPriority(pri);
    return Status::OK();
  }

  void SetHostEnv(Env *env) override;

 private:
  // The below 4 members are only used by the default PosixThreadSystem
  // instance. Non-default instances simply maintain references to the backing
  // members in te default instance
  std::vector<ThreadPoolImpl> thread_pools_storage_;
  pthread_mutex_t mu_storage_;
  std::vector<pthread_t> threads_to_join_storage_;

  std::vector<ThreadPoolImpl>& thread_pools_;
  pthread_mutex_t& mu_;
  std::vector<pthread_t>& threads_to_join_;
};

PosixThreadSystem::PosixThreadSystem()
    : thread_pools_storage_(Env::Priority::TOTAL),
      thread_pools_(thread_pools_storage_),
      mu_(mu_storage_),
      threads_to_join_(threads_to_join_storage_) {
  ThreadPoolImpl::PthreadCall("mutex_init", pthread_mutex_init(&mu_, nullptr));
  for (int pool_id = 0; pool_id < Env::Priority::TOTAL; ++pool_id) {
    thread_pools_[pool_id].SetThreadPriority(
        static_cast<Env::Priority>(pool_id));
  }
}

void PosixThreadSystem::Schedule(void (*function)(void* arg1), void* arg,
                                 Env::Priority pri, void* tag,
                                 void (*unschedFunction)(void* arg)) {
  assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
  thread_pools_[pri].Schedule(function, arg, tag, unschedFunction);
}

int PosixThreadSystem::UnSchedule(void* arg, Env::Priority pri) {
  return thread_pools_[pri].UnSchedule(arg);
}

unsigned int PosixThreadSystem::GetThreadPoolQueueLen(Env::Priority pri) const {
  assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
  return thread_pools_[pri].GetQueueLen();
}

int PosixThreadSystem::ReserveThreads(int threads_to_reserved,
                                      Env::Priority pri) {
  assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
  return thread_pools_[pri].ReserveThreads(threads_to_reserved);
}

int PosixThreadSystem::ReleaseThreads(int threads_to_released,
                                      Env::Priority pri) {
  assert(pri >= Env::Priority::BOTTOM && pri <= Env::Priority::HIGH);
  return thread_pools_[pri].ReleaseThreads(threads_to_released);
}

struct StartThreadState {
  void (*user_function)(void*);
  void* arg;
};

static void* StartThreadWrapper(void* arg) {
  StartThreadState* state = reinterpret_cast<StartThreadState*>(arg);
  state->user_function(state->arg);
  delete state;
  return nullptr;
}

void PosixThreadSystem::StartThread(void (*function)(void* arg), void* arg) {
  pthread_t t;
  StartThreadState* state = new StartThreadState;
  state->user_function = function;
  state->arg = arg;
  ThreadPoolImpl::PthreadCall(
      "start thread", pthread_create(&t, nullptr, &StartThreadWrapper, state));
  ThreadPoolImpl::PthreadCall("lock", pthread_mutex_lock(&mu_));
  threads_to_join_.push_back(t);
  ThreadPoolImpl::PthreadCall("unlock", pthread_mutex_unlock(&mu_));
}

void PosixThreadSystem::WaitForJoin() {
  for (const auto tid : threads_to_join_) {
    pthread_join(tid, nullptr);
  }
  threads_to_join_.clear();
}

void PosixThreadSystem::SetHostEnv(Env* env) {
  for (int pool_id = 0; pool_id < Env::Priority::TOTAL; ++pool_id) {
    // This allows later initializing the thread-local-env of each thread.
    thread_pools_[pool_id].SetHostEnv(env);
  }
}

}  // namespace

//
// Default Posix ThreadSystem
//
std::shared_ptr<ThreadSystem> ThreadSystem::Default() {
  STATIC_AVOID_DESTRUCTION(std::shared_ptr<ThreadSystem>, instance)
  (std::make_shared<PosixThreadSystem>());
  return instance;
}

// The default singleton outlives Env::Default(), so its destructor cannot
// provide the shutdown barrier needed by worker thread status registration.
void ShutdownDefaultPosixThreadSystem() {
  static_cast<PosixThreadSystem*>(ThreadSystem::Default().get())->Shutdown();
}

}  // namespace ROCKSDB_NAMESPACE

#endif
