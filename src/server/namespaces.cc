// Copyright 2024, DragonflyDB authors.  All rights reserved.
// See LICENSE for licensing terms.
//

#include "server/namespaces.h"

#include <ranges>

#include "base/flags.h"
#include "base/logging.h"
#include "server/blocking_controller.h"
#include "server/db_slice.h"
#include "server/engine_shard_set.h"

ABSL_DECLARE_FLAG(bool, cache_mode);
ABSL_DECLARE_FLAG(std::string, notify_keyspace_events);

namespace dfly {

using namespace std;

Namespace::Namespace() {
  shard_db_slices_.resize(shard_set->size());
  shard_blocking_controller_.resize(shard_set->size());
  shard_set->RunBriefInParallel([&](EngineShard* es) {
    CHECK(es != nullptr);
    ShardId sid = es->shard_id();
    shard_db_slices_[sid] = make_unique<DbSlice>(sid, absl::GetFlag(FLAGS_cache_mode), es, this);
  });
}

DbSlice& Namespace::GetCurrentDbSlice() {
  EngineShard* es = EngineShard::tlocal();
  CHECK(es != nullptr);
  return GetDbSlice(es->shard_id());
}

DbSlice& Namespace::GetDbSlice(ShardId sid) {
  CHECK_LT(sid, shard_db_slices_.size());
  return *shard_db_slices_[sid];
}

BlockingController* Namespace::GetOrAddBlockingController(EngineShard* shard) {
  if (!shard_blocking_controller_[shard->shard_id()]) {
    shard_blocking_controller_[shard->shard_id()] = make_unique<BlockingController>(shard, this);
  }

  return shard_blocking_controller_[shard->shard_id()].get();
}

Namespaces::Namespaces() {
  {
    // Startup only: CONFIG SET is not reachable yet, the validated flag is safe to read.
    util::fb2::LockGuard guard(mu_);
    expired_events_recording_default_ = !absl::GetFlag(FLAGS_notify_keyspace_events).empty();
  }
  default_namespace_ = &GetOrInsert("");
}

Namespaces::~Namespaces() {
  Clear();
}

void Namespaces::Clear() {
  util::fb2::LockGuard guard(mu_);

  default_namespace_ = nullptr;

  if (namespaces_.empty()) {
    return;
  }

  shard_set->RunBriefInParallel([&](EngineShard* es) {
    CHECK(es != nullptr);
    DbSlice::ShutdownThreadLocal();

    for (auto& val : ABSL_TS_UNCHECKED_READ(namespaces_) | std::views::values) {
      auto& db_slice = val.shard_db_slices_[es->shard_id()];
      db_slice->PrepareForSingleShotHeapDestroy();
      db_slice.reset();
    }
  });

  namespaces_.clear();
  size_.store(0, memory_order_relaxed);
}

Namespace& Namespaces::GetDefaultNamespace() const {
  CHECK(default_namespace_ != nullptr);
  return *default_namespace_;
}

void Namespaces::SetExpiredEventsRecording(bool enable) {
  util::fb2::LockGuard guard(mu_);
  expired_events_recording_default_ = enable;
  // mu_ serializes this with namespace creation, which inherits the default.
  shard_set->pool()->AwaitFiberOnAll([&](unsigned, util::ProactorBase*) {
    EngineShard* shard = EngineShard::tlocal();
    if (shard) {
      for (auto& entry : ABSL_TS_UNCHECKED_READ(namespaces_)) {
        entry.second.GetDbSlice(shard->shard_id()).SetExpiredEventsRecording(enable);
      }
    }
  });
}

std::vector<Namespace*> Namespaces::SnapshotAll() {
  std::vector<Namespace*> snapshot;
  dfly::SharedLock guard(mu_);
  snapshot.reserve(namespaces_.size());
  for (auto& entry : ABSL_TS_UNCHECKED_READ(namespaces_)) {
    snapshot.push_back(&entry.second);
  }
  return snapshot;
}

void Namespaces::ForEachDbSlice(ShardId sid, absl::FunctionRef<void(DbSlice&)> cb) {
  dfly::SharedLock guard(mu_);
  for (auto& entry : namespaces_)
    cb(entry.second.GetDbSlice(sid));
}

const Namespace* Namespaces::Find(std::string_view ns) {
  dfly::SharedLock guard(mu_);
  auto it = namespaces_.find(ns);
  return it == namespaces_.end() ? nullptr : &it->second;
}

Namespace& Namespaces::GetOrInsert(std::string_view ns) {
  {
    // Try to look up under a shared lock
    dfly::SharedLock guard(mu_);
    auto it = namespaces_.find(ns);
    if (it != namespaces_.end()) {
      return it->second;
    }
  }

  {
    // Key was not found, so we create create it under unique lock
    util::fb2::LockGuard guard(mu_);
    auto it = namespaces_.find(ns);
    if (it != namespaces_.end()) {
      return it->second;
    }

    Namespace& new_ns = namespaces_[ns];
    // Not published yet (mu_ is held), so plain writes are safe.
    for (ShardId sid = 0; sid < shard_set->size(); ++sid) {
      new_ns.GetDbSlice(sid).SetExpiredEventsRecording(expired_events_recording_default_);
    }
    size_.store(namespaces_.size(), memory_order_relaxed);
    return new_ns;
  }
}

}  // namespace dfly
