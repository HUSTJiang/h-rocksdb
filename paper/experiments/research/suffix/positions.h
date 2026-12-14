// Experimental global class -> set of upper-file slots. Fixed 22-bit classes.
// Each sorted 4-byte row is a 16-bit low fingerprint and 16 membership bits.
// The shard number supplies the other six fingerprint bits.
#pragma once
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <map>
#include <memory>
#include <stdexcept>
#include <vector>
#include "db/epoch/epoch_engine.h"
#include "util/coding.h"
namespace ROCKSDB_NAMESPACE { namespace epoch {
extern thread_local bool keep_markers, record_suffix;
extern thread_local uint64_t suffix_edits, suffix_erased;
}}

namespace posbench {
namespace ep=ROCKSDB_NAMESPACE::epoch;
using Projection=ep::ReadSourceProjection;
using Editor=ep::ReadSourceProjectionEditor;
using Arena=ep::ReadProjectionArena;
using Cap=std::shared_ptr<const ep::ReadCapsuleOutput>;
using Caps=std::map<uint64_t,Cap>;
using Files=std::vector<uint64_t>;
using Words=std::vector<uint32_t,ep::ReadProjectionAllocator<uint32_t>>;
inline void ensure(bool condition,const char* msg) { if (!condition) throw std::runtime_error(msg); }
inline void check(ROCKSDB_NAMESPACE::Status s) { if (!s.ok()) throw std::runtime_error(s.ToString()); }
inline uint64_t cpu() { timespec t; clock_gettime(CLOCK_THREAD_CPUTIME_ID,&t);return t.tv_sec*uint64_t(1000000000)+t.tv_nsec; }
struct Delta {uint16_t key,clear,set;};
struct Meter {
  uint64_t visited=0,new_words=0,segments=0,edits=0,touched_rows=0,scratch_max=0;
};
struct Image {
  std::array<std::shared_ptr<const Words>,64> chunks{};
  std::array<uint64_t,16> slots{};
  std::array<unsigned,16> canonical{};
  size_t size=0;
  ep::ReadClassSpec classes{};
  Projection::Probe find(uint32_t id) const {
    using B=Projection::Branch;
    if (!size) return {B::kCleanMiss,0,0};
    if (size==1) return {B::kProven,slots[canonical[0]],0};
    uint32_t c=classes.ClassOf(id);
    const auto& w=chunks[c>>16];
    uint32_t target=(c&65535u)<<16;
    if(w) {
      auto it=std::lower_bound(w->begin(),w->end(),target);
      if(it!=w->end() && (*it>>16)==(c&65535u)) {
        for (uint32_t j=0;j<size;j++) if ((*it)&(1u<<canonical[j])) return {B::kProven,slots[canonical[j]],j};
        throw std::runtime_error("positions mask outlived file");
      }
    }
    return {B::kCleanMiss,0,0};
  }
};
using Snapshot=std::shared_ptr<const Image>;
inline bool has(const Files& fs,uint64_t n) {return std::find(fs.begin(),fs.end(),n)!=fs.end();}
inline Snapshot update(const Snapshot& old,const Files& files,const Files& removed,const Files& added,
                       const Caps& caps,uint32_t route,ep::ReadClassSpec spec,
                       const std::shared_ptr<Arena>& arena,Meter& meter) {
  auto next=std::allocate_shared<Image>(ep::ReadProjectionAllocator<Image>(arena));
  ensure(files.size()<=16 && spec.bits==22,"positions directory capacity");
  next->classes=spec;next->size=files.size();++meter.edits;
  bool keep=old&&old->size>1&&files.size()>1;
  if(keep){next->slots=old->slots;next->chunks=old->chunks;}
  std::array<std::vector<Delta>,64> change;
  auto visit=[&](uint64_t file,unsigned slot,bool add) {
    const auto& cap=caps.at(file);
    ensure(cap->binding.range_length==0&&cap->binding.point_complete&&cap->binding.range_complete,"invalid evidence");
    check(cap->view.Visit([&](uint32_t r,const ROCKSDB_NAMESPACE::Slice& bytes){
      if(r==route) {
        meter.visited+=bytes.size()/4;
        for(size_t i=0;i<bytes.size();i+=4) {
          uint32_t c=spec.ClassOf(ROCKSDB_NAMESPACE::DecodeFixed32(bytes.data()+i));
          uint16_t mask=uint16_t(1u<<slot);
          change[c>>16].push_back({uint16_t(c),uint16_t(add?0:mask),uint16_t(add?mask:0)});
        }
      }
      return ROCKSDB_NAMESPACE::Status::OK();
    }));
  };
  if(keep) for(uint64_t f:removed) {
    auto at=std::find(next->slots.begin(),next->slots.end(),f);
    ensure(at!=next->slots.end(),"missing old slot");visit(f,at-next->slots.begin(),false);*at=0;
  }
  for(unsigned i=0;i<files.size();++i){
    uint64_t f=files[i];auto at=std::find(next->slots.begin(),next->slots.end(),f);
    if(at==next->slots.end()){
      at=std::find(next->slots.begin(),next->slots.end(),0);ensure(at!=next->slots.end(),"all slots busy");
      *at=f;if(files.size()>1)visit(f,at-next->slots.begin(),true);
    }
    next->canonical[i]=at-next->slots.begin();
  }
  uint64_t scratch=0;for(auto& v:change)scratch+=v.capacity()*sizeof(Delta);
  meter.scratch_max=std::max(meter.scratch_max,scratch);
  for(unsigned s=0;s<64;++s){
    auto& v=change[s];if(v.empty())continue;
    ++meter.segments;
    std::sort(v.begin(),v.end(),[](Delta a,Delta b){return a.key<b.key;});
    const auto& previous=next->chunks[s];
    auto out=std::allocate_shared<Words>(ep::ReadProjectionAllocator<Words>(arena),ep::ReadProjectionAllocator<uint32_t>(arena));
    size_t n=previous?previous->size():0;
    // Count output rows before allocation so deleted entries do not remain charged.
    auto merge=[&](bool emit) {
      size_t i=0,j=0,count=0;
      while(i<n||j<v.size()) {
        uint32_t a=i<n?((*previous)[i]>>16):65536,b=j<v.size()?v[j].key:65536,k=std::min(a,b);
        uint32_t mask=0,del=0,ins=0;
        if(a==k)mask=(*previous)[i++]&65535;
        while(j<v.size()&&v[j].key==k){del|=v[j].clear;ins|=v[j++].set;}
        uint32_t fresh=(mask&~del)|ins;
        if(emit && mask!=fresh)++meter.touched_rows;
        if(fresh){++count;if(emit)out->push_back((k<<16)|fresh);}
      }
      return count;
    };
    out->reserve(merge(false));merge(true);meter.new_words+=out->size();
    next->chunks[s]=out;
  }
  return next;
}
// Replay both policies on the same physical version. All three lookups go
// through this wrapper and a route pointer comparison on the same DB::Get.
struct Pair {
  const Projection* owner = nullptr;
  std::array<std::shared_ptr<const Projection>,2> lookup{};
  Snapshot mask;
  Projection::Probe find(unsigned arm, uint32_t id) const;
};
inline thread_local int comparing = -1;
inline thread_local std::array<Pair,4> images;
inline thread_local uint64_t routed = 0;
constexpr unsigned permutations[][3] = {{0,1,2}, {1,2,0}, {2,0,1},
                                        {2,1,0}, {0,2,1}, {1,0,2}};
inline unsigned order(unsigned round, size_t step, unsigned position) {
  return permutations[(round + step) % 6][position];
}
}  // namespace posbench

extern "C" posbench::Projection::Probe
__real__ZNK7rocksdb5epoch20ReadSourceProjection14LookupIdentityEj(
    const posbench::Projection*, uint32_t);

inline posbench::Projection::Probe posbench::Pair::find(unsigned arm,
                                                       uint32_t id) const {
  if (arm == 2) return mask->find(id);
  return __real__ZNK7rocksdb5epoch20ReadSourceProjection14LookupIdentityEj(
      lookup.at(arm).get(), id);
}

extern "C" posbench::Projection::Probe
__wrap__ZNK7rocksdb5epoch20ReadSourceProjection14LookupIdentityEj(
    const posbench::Projection* p, uint32_t id) {
  if (posbench::comparing >= 0) {
    for (const auto& r : posbench::images) {
      if (r.owner == p) {
        ++posbench::routed;
        return r.find(static_cast<unsigned>(posbench::comparing), id);
      }
    }
    throw std::runtime_error("unbound reader view");
  }
  return __real__ZNK7rocksdb5epoch20ReadSourceProjection14LookupIdentityEj(p,id);
}
