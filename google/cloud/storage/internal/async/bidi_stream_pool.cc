// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "google/cloud/storage/internal/async/bidi_stream_pool.h"
#include <algorithm>
#include <iterator>
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

void RetireDescriptor(
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
    BidiStreamLease::RetireFn const& retire_fn) {
  if (!descriptor) return;
  if (retire_fn) {
    retire_fn(std::move(descriptor));
    return;
  }
  descriptor.reset();
}

}  // namespace

BidiStreamLease::BidiStreamLease(
    std::weak_ptr<BidiStreamPool> pool, BidiCacheKey key,
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
    BidiStreamBudgetLease budget_lease,
    std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
    std::chrono::steady_clock::time_point created_at,
    std::uint64_t observed_epoch, RetireFn retire_fn)
    : pool_(std::move(pool)),
      key_(std::move(key)),
      descriptor_(std::move(descriptor)),
      budget_lease_(std::move(budget_lease)),
      resume_state_(std::move(resume_state)),
      created_at_(created_at),
      observed_epoch_(observed_epoch),
      retire_fn_(std::move(retire_fn)) {}

BidiStreamLease::~BidiStreamLease() { Release(); }

BidiStreamLease::BidiStreamLease(BidiStreamLease&& other) noexcept
    : pool_(std::move(other.pool_)),
      key_(std::move(other.key_)),
      descriptor_(std::move(other.descriptor_)),
      budget_lease_(std::move(other.budget_lease_)),
      resume_state_(std::move(other.resume_state_)),
      created_at_(other.created_at_),
      observed_epoch_(other.observed_epoch_),
      retire_fn_(std::move(other.retire_fn_)),
      dirty_(other.dirty_) {
  other.dirty_ = false;
}

BidiStreamLease& BidiStreamLease::operator=(BidiStreamLease&& other) {
  if (this == &other) return *this;
  Release();
  pool_ = std::move(other.pool_);
  key_ = std::move(other.key_);
  descriptor_ = std::move(other.descriptor_);
  budget_lease_ = std::move(other.budget_lease_);
  resume_state_ = std::move(other.resume_state_);
  created_at_ = other.created_at_;
  observed_epoch_ = other.observed_epoch_;
  retire_fn_ = std::move(other.retire_fn_);
  dirty_ = other.dirty_;
  other.dirty_ = false;
  return *this;
}

void BidiStreamLease::Release() {
  if (!descriptor_) {
    budget_lease_.Release();
    return;
  }
  std::shared_ptr<storage::ObjectDescriptorConnection> desc =
      std::move(descriptor_);
  BidiStreamBudgetLease budget_lease = std::move(budget_lease_);
  std::shared_ptr<std::atomic<PoolResumeState>> resume_state =
      std::move(resume_state_);
  RetireFn retire_fn = std::move(retire_fn_);
  bool const was_dirty = dirty_;
  dirty_ = false;

  std::shared_ptr<BidiStreamPool> const pool = pool_.lock();
  pool_.reset();
  if (!pool) {
    RetireDescriptor(std::move(desc), retire_fn);
    budget_lease.Release();
    return;
  }
  pool->ReturnLease(std::move(key_), std::move(desc), std::move(budget_lease),
                    std::move(resume_state), created_at_, observed_epoch_,
                    std::move(retire_fn), was_dirty);
}

std::shared_ptr<BidiStreamPool> BidiStreamPool::Create(
    Config config, std::shared_ptr<BidiStreamBudget> budget, CompletionQueue cq,
    ClockFn clock) {
  return std::make_shared<BidiStreamPool>(
      PrivateTag{}, config, std::move(budget), std::move(cq), std::move(clock));
}

BidiStreamPool::BidiStreamPool(PrivateTag, Config config,
                               std::shared_ptr<BidiStreamBudget> budget,
                               CompletionQueue cq, ClockFn clock)
    : config_(config),
      budget_(std::move(budget)),
      cq_(std::move(cq)),
      clock_(clock ? std::move(clock)
                   : ClockFn(&std::chrono::steady_clock::now)) {
  if (enabled()) epoch_stripes_.assign(kEpochStripes, 0);
}

BidiStreamPool::~BidiStreamPool() { Shutdown(); }

bool BidiStreamPool::enabled() const noexcept {
  return budget_ != nullptr && config_.max_streams > 0 &&
         config_.max_per_object > 0 &&
         config_.idle_ttl > std::chrono::milliseconds(0) &&
         config_.max_stream_age > std::chrono::milliseconds(0);
}

BidiCacheKey BidiStreamPool::NormalizeKey(BidiCacheKey key) {
  key.bucket = NormalizeBidiBucketName(key.bucket);
  return key;
}

std::size_t BidiStreamPool::StripeForObjectId(
    std::string_view object_id) noexcept {
  return std::hash<std::string_view>{}(object_id) % kEpochStripes;
}

void BidiStreamPool::RetireAll(std::vector<RetiredItem> items) {
  for (RetiredItem& item : items) {
    RetireDescriptor(std::move(item.descriptor), item.retire_fn);
    item.budget_lease.Release();
  }
}

std::uint64_t BidiStreamPool::CurrentEpochLocked(
    std::unique_lock<std::mutex> const&, std::size_t stripe) const noexcept {
  if (epoch_stripes_.empty()) return floor_epoch_;
  return (std::max)(epoch_stripes_[stripe], floor_epoch_);
}

bool BidiStreamPool::IsEntryExpiredLocked(
    std::unique_lock<std::mutex> const&, ParkedEntry const& entry,
    std::chrono::steady_clock::time_point now,
    bool& expired_by_age) const noexcept {
  if (now - entry.created_at >= config_.max_stream_age) {
    expired_by_age = true;
    return true;
  }
  if (now - entry.parked_at >= config_.idle_ttl) {
    expired_by_age = false;
    return true;
  }
  expired_by_age = false;
  return false;
}

std::uint64_t BidiStreamPool::ObserveEpoch(std::string_view bucket,
                                           std::string_view object) const {
  std::string const object_id = MakeBidiObjectId(bucket, object);
  std::size_t const stripe = StripeForObjectId(object_id);
  std::unique_lock<std::mutex> lk(mu_);
  return CurrentEpochLocked(lk, stripe);
}

BidiStreamBudgetLease BidiStreamPool::AcquireSlotForNewOpen() {
  if (!enabled()) return BidiStreamBudgetLease{};
  return budget_->AcquireOrSteal(
      [this]() { return EvictOneIdleAndStealLease(); });
}

BidiStreamBudgetLease BidiStreamPool::EvictOneIdleAndStealLease() {
  std::shared_ptr<storage::ObjectDescriptorConnection> retired_desc;
  RetireFn retired_fn;
  BidiStreamBudgetLease stolen_lease;
  {
    std::unique_lock<std::mutex> lk(mu_);
    if (lru_.empty()) return BidiStreamBudgetLease{};
    ParkedEntry entry =
        DetachIteratorLocked(lk, std::prev(lru_.end()), true, true);
    ++evict_lru_;
    retired_desc = std::move(entry.descriptor);
    retired_fn = std::move(entry.retire_fn);
    stolen_lease = std::move(entry.budget_lease);
  }
  RetireDescriptor(std::move(retired_desc), retired_fn);
  return stolen_lease;
}

std::optional<BidiStreamLease> BidiStreamPool::TryCheckout(
    BidiCacheKey const& key) {
  if (!enabled()) {
    std::unique_lock<std::mutex> lk(mu_);
    ++checkout_misses_;
    return std::nullopt;
  }

  BidiCacheKey const normalized = NormalizeKey(key);
  std::chrono::steady_clock::time_point const now = clock_();
  std::vector<RetiredItem> to_retire;

  while (true) {
    ParkedEntry candidate;
    {
      std::unique_lock<std::mutex> lk(mu_);
      if (shutdown_) {
        ++checkout_misses_;
        break;
      }
      KeyMap::iterator const key_it = by_key_.find(normalized);
      if (key_it == by_key_.end() || key_it->second.empty()) {
        ++checkout_misses_;
        break;
      }
      candidate = DetachIteratorLocked(lk, key_it->second.front(), true, true);

      bool expired_by_age = false;
      if (IsEntryExpiredLocked(lk, candidate, now, expired_by_age)) {
        if (expired_by_age) {
          ++evict_max_age_;
        } else {
          ++evict_idle_ttl_;
        }
        to_retire.push_back(RetiredItem{std::move(candidate.descriptor),
                                        std::move(candidate.budget_lease),
                                        std::move(candidate.retire_fn)});
        continue;
      }
    }

    // Transition parked -> active and call `IsOpen()` strictly outside `mu_`.
    bool resume_ok = true;
    if (candidate.resume_state) {
      PoolResumeState expected = PoolResumeState::kParked;
      resume_ok = candidate.resume_state->compare_exchange_strong(
          expected, PoolResumeState::kActive, std::memory_order_acq_rel,
          std::memory_order_acquire);
    }

    if (!resume_ok || !candidate.descriptor ||
        !candidate.descriptor->IsOpen()) {
      {
        std::unique_lock<std::mutex> lk(mu_);
        ++evict_closed_;
      }
      to_retire.push_back(RetiredItem{std::move(candidate.descriptor),
                                      std::move(candidate.budget_lease),
                                      std::move(candidate.retire_fn)});
      continue;
    }

    {
      std::unique_lock<std::mutex> lk(mu_);
      ++checkout_hits_;
    }
    RetireAll(std::move(to_retire));
    return BidiStreamLease(
        weak_from_this(), normalized, std::move(candidate.descriptor),
        std::move(candidate.budget_lease), std::move(candidate.resume_state),
        candidate.created_at, candidate.observed_epoch,
        std::move(candidate.retire_fn));
  }

  RetireAll(std::move(to_retire));
  return std::nullopt;
}

BidiStreamLease BidiStreamPool::MakeLease(
    BidiCacheKey key,
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
    BidiStreamBudgetLease budget_lease,
    std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
    std::chrono::steady_clock::time_point created_at,
    std::uint64_t observed_epoch, RetireFn retire_fn) {
  return BidiStreamLease(weak_from_this(), NormalizeKey(std::move(key)),
                         std::move(descriptor), std::move(budget_lease),
                         std::move(resume_state), created_at, observed_epoch,
                         std::move(retire_fn));
}

void BidiStreamPool::ReturnLease(
    BidiCacheKey key,
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
    BidiStreamBudgetLease budget_lease,
    std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
    std::chrono::steady_clock::time_point created_at,
    std::uint64_t observed_epoch, RetireFn retire_fn, bool dirty) {
  // Check `IsOpen()` and compute keys strictly outside `mu_`.
  bool const is_open = !dirty && descriptor && descriptor->IsOpen();
  std::chrono::steady_clock::time_point const now = clock_();
  BidiCacheKey normalized = NormalizeKey(std::move(key));
  std::string object_id =
      MakeBidiObjectId(normalized.bucket, normalized.object);
  std::size_t const stripe = StripeForObjectId(object_id);
  std::vector<RetiredItem> to_retire;

  auto retire_outside_lock = [&](std::unique_lock<std::mutex> lk,
                                 std::int64_t& counter) {
    ++counter;
    lk.unlock();
    RetireDescriptor(std::move(descriptor), retire_fn);
    budget_lease.Release();
  };

  std::unique_lock<std::mutex> lk(mu_);
  if (shutdown_ || !enabled()) {
    return retire_outside_lock(std::move(lk), evict_shutdown_);
  }
  if (dirty) return retire_outside_lock(std::move(lk), evict_dirty_);
  if (!is_open) return retire_outside_lock(std::move(lk), evict_closed_);
  if (!budget_lease.active()) {
    return retire_outside_lock(std::move(lk), evict_lru_);
  }
  if (now - created_at >= config_.max_stream_age) {
    return retire_outside_lock(std::move(lk), evict_max_age_);
  }
  if (observed_epoch < CurrentEpochLocked(lk, stripe)) {
    return retire_outside_lock(std::move(lk), evict_invalidated_);
  }

  if (resume_state) {
    PoolResumeState expected = PoolResumeState::kActive;
    if (!resume_state->compare_exchange_strong(
            expected, PoolResumeState::kParked, std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      return retire_outside_lock(std::move(lk), evict_closed_);
    }
  }

  while (true) {
    KeyMap::iterator const key_it = by_key_.find(normalized);
    if (key_it == by_key_.end() ||
        key_it->second.size() < config_.max_per_object) {
      break;
    }
    ParkedEntry victim =
        DetachIteratorLocked(lk, key_it->second.back(), true, true);
    ++evict_per_object_;
    to_retire.push_back(RetiredItem{std::move(victim.descriptor),
                                    std::move(victim.budget_lease),
                                    std::move(victim.retire_fn)});
  }
  while (lru_.size() >= config_.max_streams) {
    ParkedEntry victim =
        DetachIteratorLocked(lk, std::prev(lru_.end()), true, true);
    ++evict_lru_;
    to_retire.push_back(RetiredItem{std::move(victim.descriptor),
                                    std::move(victim.budget_lease),
                                    std::move(victim.retire_fn)});
  }

  KeyMap::iterator const park_it =
      by_key_.emplace(std::move(normalized), std::list<LruList::iterator>{})
          .first;
  lru_.push_front(ParkedEntry{&park_it->first, std::move(object_id),
                              std::move(descriptor), std::move(budget_lease),
                              std::move(resume_state), created_at, now,
                              observed_epoch, std::move(retire_fn)});
  LruList::iterator const inserted_it = lru_.begin();
  park_it->second.push_front(inserted_it);
  by_object_[inserted_it->object_id].push_back(inserted_it);
  ++parks_;

  MaybeArmReaper(std::move(lk));
  RetireAll(std::move(to_retire));
}

void BidiStreamPool::InvalidateObject(std::string_view bucket,
                                      std::string_view object) {
  std::string const object_id = MakeBidiObjectId(bucket, object);
  std::size_t const stripe = StripeForObjectId(object_id);
  std::vector<RetiredItem> to_retire;
  {
    std::unique_lock<std::mutex> lk(mu_);
    ++next_epoch_;
    if (!epoch_stripes_.empty()) epoch_stripes_[stripe] = next_epoch_;

    ObjectIndex::iterator const idx_it = by_object_.find(object_id);
    if (idx_it == by_object_.end()) return;

    std::vector<LruList::iterator> const nodes = std::move(idx_it->second);
    by_object_.erase(idx_it);
    to_retire.reserve(nodes.size());
    for (LruList::iterator const node_it : nodes) {
      ParkedEntry entry = DetachIteratorLocked(lk, node_it, true, false);
      ++evict_invalidated_;
      to_retire.push_back(RetiredItem{std::move(entry.descriptor),
                                      std::move(entry.budget_lease),
                                      std::move(entry.retire_fn)});
    }
  }
  RetireAll(std::move(to_retire));
}

void BidiStreamPool::SweepExpired() {
  std::chrono::steady_clock::time_point const now = clock_();
  std::vector<RetiredItem> to_retire;
  std::vector<std::shared_ptr<storage::ObjectDescriptorConnection>> to_probe;
  {
    std::unique_lock<std::mutex> lk(mu_);
    for (LruList::iterator it = lru_.begin(); it != lru_.end();) {
      LruList::iterator const current = it++;
      bool expired_by_age = false;
      bool const expired =
          IsEntryExpiredLocked(lk, *current, now, expired_by_age);
      bool const stopped =
          !expired && current->resume_state != nullptr &&
          current->resume_state->load(std::memory_order_acquire) ==
              PoolResumeState::kStopped;
      if (!expired && !stopped && current->descriptor != nullptr) {
        to_probe.push_back(current->descriptor);
        continue;
      }

      if (expired) {
        if (expired_by_age) {
          ++evict_max_age_;
        } else {
          ++evict_idle_ttl_;
        }
      } else {
        ++evict_closed_;
      }
      ParkedEntry victim = DetachIteratorLocked(lk, current, true, true);
      to_retire.push_back(RetiredItem{std::move(victim.descriptor),
                                      std::move(victim.budget_lease),
                                      std::move(victim.retire_fn)});
    }
  }

  // Probe `IsOpen()` strictly outside `mu_`, then evict closed descriptors.
  std::vector<storage::ObjectDescriptorConnection const*> closed_ptrs;
  for (std::shared_ptr<storage::ObjectDescriptorConnection> const& desc :
       to_probe) {
    if (!desc->IsOpen()) closed_ptrs.push_back(desc.get());
  }
  to_probe.clear();

  if (!closed_ptrs.empty()) {
    std::unique_lock<std::mutex> lk(mu_);
    for (LruList::iterator it = lru_.begin(); it != lru_.end();) {
      LruList::iterator const current = it++;
      if (std::find(closed_ptrs.begin(), closed_ptrs.end(),
                    current->descriptor.get()) == closed_ptrs.end()) {
        continue;
      }
      ++evict_closed_;
      ParkedEntry victim = DetachIteratorLocked(lk, current, true, true);
      to_retire.push_back(RetiredItem{std::move(victim.descriptor),
                                      std::move(victim.budget_lease),
                                      std::move(victim.retire_fn)});
    }
  }

  RetireAll(std::move(to_retire));
}

void BidiStreamPool::Shutdown() {
  future<void> timer_to_cancel;
  std::vector<RetiredItem> to_retire;
  {
    std::unique_lock<std::mutex> lk(mu_);
    if (shutdown_) return;
    shutdown_ = true;
    ++next_epoch_;
    floor_epoch_ = next_epoch_;
    reaper_armed_ = false;
    ++reaper_gen_;
    timer_to_cancel = std::move(reaper_timer_);

    to_retire.reserve(lru_.size());
    for (ParkedEntry& entry : lru_) {
      ++evict_shutdown_;
      to_retire.push_back(RetiredItem{std::move(entry.descriptor),
                                      std::move(entry.budget_lease),
                                      std::move(entry.retire_fn)});
    }
    lru_.clear();
    by_key_.clear();
    by_object_.clear();
  }
  if (timer_to_cancel.valid()) timer_to_cancel.cancel();
  RetireAll(std::move(to_retire));
}

BidiStreamPool::StatsSnapshot BidiStreamPool::Stats() const {
  std::unique_lock<std::mutex> lk(mu_);
  return StatsSnapshot{
      checkout_hits_,
      checkout_misses_,
      parks_,
      evict_idle_ttl_,
      evict_max_age_,
      evict_lru_,
      evict_per_object_,
      evict_dirty_,
      evict_closed_,
      evict_invalidated_,
      evict_shutdown_,
      lru_.size(),
      budget_ ? budget_->in_use() : 0U,
  };
}

BidiStreamPool::ParkedEntry BidiStreamPool::DetachIteratorLocked(
    std::unique_lock<std::mutex> const&, LruList::iterator it,
    bool remove_from_key_map, bool remove_from_object_index) {
  BidiCacheKey const key_copy = *it->key_ptr;
  std::string const object_id = it->object_id;
  ParkedEntry detached = std::move(*it);
  detached.key_ptr = nullptr;

  if (remove_from_key_map) {
    KeyMap::iterator const key_it = by_key_.find(key_copy);
    if (key_it != by_key_.end()) {
      key_it->second.remove(it);
      if (key_it->second.empty()) by_key_.erase(key_it);
    }
  }
  if (remove_from_object_index) {
    ObjectIndex::iterator const idx_it = by_object_.find(object_id);
    if (idx_it != by_object_.end()) {
      std::vector<LruList::iterator>& vec = idx_it->second;
      for (std::size_t i = 0; i < vec.size(); ++i) {
        if (vec[i] == it) {
          vec[i] = vec.back();
          vec.pop_back();
          break;
        }
      }
      if (vec.empty()) by_object_.erase(idx_it);
    }
  }
  lru_.erase(it);
  return detached;
}

void BidiStreamPool::MaybeArmReaper(std::unique_lock<std::mutex> lk) {
  if (shutdown_ || reaper_armed_ || lru_.empty() ||
      config_.reaper_interval <= std::chrono::milliseconds(0)) {
    return;
  }
  reaper_armed_ = true;
  std::uint64_t const my_gen = ++reaper_gen_;
  std::chrono::milliseconds const interval = config_.reaper_interval;
  std::weak_ptr<BidiStreamPool> weak = weak_from_this();
  lk.unlock();

  future<StatusOr<std::chrono::system_clock::time_point>> raw_timer =
      cq_.MakeRelativeTimer(interval);
  future<void> timer = raw_timer.then(
      [w = std::move(weak)](
          future<StatusOr<std::chrono::system_clock::time_point>> f) {
        std::shared_ptr<BidiStreamPool> const self = w.lock();
        if (!self) return;
        Status const status = f.get().status();
        self->OnReaperTick(status);
      });

  // Declare stale handle outside lock scope so `~future<void>()` runs unlocked.
  future<void> discarded_timer;
  bool should_cancel = false;
  lk.lock();
  if (shutdown_) {
    should_cancel = true;
    discarded_timer = std::move(timer);
  } else if (reaper_armed_ && reaper_gen_ == my_gen) {
    discarded_timer = std::move(reaper_timer_);
    reaper_timer_ = std::move(timer);
  } else {
    discarded_timer = std::move(timer);
  }
  lk.unlock();
  if (should_cancel && discarded_timer.valid()) discarded_timer.cancel();
}

void BidiStreamPool::OnReaperTick(Status const& status) {
  future<void> old_timer;
  if (!status.ok()) {
    std::unique_lock<std::mutex> lk(mu_);
    reaper_armed_ = false;
    old_timer = std::move(reaper_timer_);
    return;
  }
  SweepExpired();
  std::unique_lock<std::mutex> lk(mu_);
  reaper_armed_ = false;
  old_timer = std::move(reaper_timer_);
  MaybeArmReaper(std::move(lk));
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
