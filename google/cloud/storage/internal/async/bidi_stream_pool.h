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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_POOL_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_POOL_H

#include "google/cloud/storage/async/object_descriptor_connection.h"
#include "google/cloud/storage/internal/async/bidi_cache_key.h"
#include "google/cloud/storage/internal/async/bidi_stream_budget.h"
#include "google/cloud/completion_queue.h"
#include "google/cloud/future.h"
#include "google/cloud/status.h"
#include "google/cloud/version.h"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

class BidiStreamPool;

/**
 * Lock-free coordination state shared between a pooled descriptor's
 * `ResumePolicy` and `BidiStreamPool`.
 *
 * - `kActive`: checked out by a caller; normal stream resume applies.
 * - `kParked`: idle inside `BidiStreamPool`; server-side closes transition
 *   `kParked -> kStopped` and suppress background auto-resume.
 * - `kStopped`: stream terminated while parked; `TryCheckout()` and
 *   `SweepExpired()` immediately retire the entry instead of handing it out.
 */
enum class PoolResumeState {
  kActive,
  kParked,
  kStopped,
};

/**
 * Exclusive RAII lease for one checked-out `ObjectDescriptorConnection` managed
 * by a `BidiStreamPool`.
 *
 * Callers never share an active lease concurrently. On destruction or
 * `Release()`, a clean, healthy, unexpired lease returns to `BidiStreamPool`
 * for reuse; a dirty, closed, expired, or invalidated lease is retired outside
 * any pool lock and its `BidiStreamBudgetLease` is released.
 *
 * @warning `RetireFn` must not throw exceptions. Individual `BidiStreamLease`
 * instances have single-owner thread safety.
 */
class BidiStreamLease {
 public:
  using RetireFn =
      std::function<void(std::shared_ptr<storage::ObjectDescriptorConnection>)>;

  BidiStreamLease() = default;
  ~BidiStreamLease();

  BidiStreamLease(BidiStreamLease const&) = delete;
  BidiStreamLease& operator=(BidiStreamLease const&) = delete;

  BidiStreamLease(BidiStreamLease&& other) noexcept;
  BidiStreamLease& operator=(BidiStreamLease&& other);

  /// Returns true if this lease currently holds an active descriptor.
  explicit operator bool() const noexcept { return descriptor_ != nullptr; }

  /// Returns true if this lease currently holds an active descriptor.
  bool active() const noexcept { return descriptor_ != nullptr; }

  /// Returns the exclusively leased descriptor connection.
  std::shared_ptr<storage::ObjectDescriptorConnection> const& descriptor()
      const noexcept {
    return descriptor_;
  }

  /// Returns the normalized cache key associated with this lease.
  BidiCacheKey const& key() const noexcept { return key_; }

  /// Marks this stream unhealthy so `Release()` retires it instead of parking
  /// it back into the pool.
  void MarkDirty() noexcept { dirty_ = true; }

  /// Returns true if `MarkDirty()` has been called on this lease.
  bool dirty() const noexcept { return dirty_; }

  /// Returns the descriptor to its owning pool if healthy, or retires it.
  /// Idempotent.
  void Release();

 private:
  friend class BidiStreamPool;

  BidiStreamLease(
      std::weak_ptr<BidiStreamPool> pool, BidiCacheKey key,
      std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
      BidiStreamBudgetLease budget_lease,
      std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
      std::chrono::steady_clock::time_point created_at,
      std::uint64_t observed_epoch, RetireFn retire_fn);

  std::weak_ptr<BidiStreamPool> pool_;
  BidiCacheKey key_;
  std::shared_ptr<storage::ObjectDescriptorConnection> descriptor_;
  BidiStreamBudgetLease budget_lease_;
  std::shared_ptr<std::atomic<PoolResumeState>> resume_state_;
  std::chrono::steady_clock::time_point created_at_;
  std::uint64_t observed_epoch_ = 0;
  RetireFn retire_fn_;
  bool dirty_ = false;
};

/**
 * Layer 2 exclusive-checkout pool of warm idle BiDi descriptors with active
 * timer-driven idle reaping (`StreamReaper`), Layer 1 `BidiStreamBudget`
 * enforcement, and ABA-safe write invalidation.
 *
 * Locking invariants:
 * - `mu_` is never held while invoking `RetireFn`, calling
 *   `ObjectDescriptorConnection::IsOpen()`, destroying an
 *   `ObjectDescriptorConnection` or `future<void>`, cancelling a timer future,
 *   or scheduling a `CompletionQueue` timer (whose continuation may run
 *   inline).
 * - Reaper timer continuations capture `std::weak_ptr<BidiStreamPool>`, never
 *   raw `this`.
 *
 * Thread-safe: all public methods may be called concurrently from any thread.
 */
class BidiStreamPool : public std::enable_shared_from_this<BidiStreamPool> {
 public:
  using ClockFn = std::function<std::chrono::steady_clock::time_point()>;
  using RetireFn = BidiStreamLease::RetireFn;

  /// Fixed stripe count for the write-invalidation epoch table (4096 * 8 B =
  /// 32 KiB when enabled).
  static constexpr std::size_t kEpochStripes = 4096;

  /// Configuration for `BidiStreamPool`.
  struct Config {
    std::size_t max_streams = 0;
    std::size_t max_per_object = 0;
    std::chrono::milliseconds idle_ttl{0};
    std::chrono::milliseconds max_stream_age{0};
    std::chrono::milliseconds reaper_interval{0};
  };

  /// Point-in-time counters and occupancy snapshot for diagnostics and tests.
  struct StatsSnapshot {
    std::int64_t checkout_hits = 0;
    std::int64_t checkout_misses = 0;
    std::int64_t parks = 0;
    std::int64_t evict_idle_ttl = 0;
    std::int64_t evict_max_age = 0;
    std::int64_t evict_lru = 0;
    std::int64_t evict_per_object = 0;
    std::int64_t evict_dirty = 0;
    std::int64_t evict_closed = 0;
    std::int64_t evict_invalidated = 0;
    std::int64_t evict_shutdown = 0;
    std::size_t idle_now = 0;
    std::size_t budget_in_use = 0;
  };

  /// Creates a `BidiStreamPool` backed by @p budget, @p cq (for `StreamReaper`
  /// timers), and injectable @p clock.
  static std::shared_ptr<BidiStreamPool> Create(
      Config config, std::shared_ptr<BidiStreamBudget> budget,
      CompletionQueue cq, ClockFn clock);

  ~BidiStreamPool();

  /// Returns true when pooling is configured with positive stream limits and
  /// lifetimes.
  bool enabled() const noexcept;

  /// Returns a monotonic write-invalidation epoch for `(bucket, object)`
  /// (normalizing @p bucket internally) to capture before starting a cold open.
  std::uint64_t ObserveEpoch(std::string_view bucket,
                             std::string_view object) const;

  /// Reserves a Layer 1 budget slot for a new open, stealing the slot from the
  /// globally oldest parked idle stream when at capacity.
  BidiStreamBudgetLease AcquireSlotForNewOpen();

  /// Attempts an O(1) exclusive checkout of a clean, unexpired idle stream
  /// matching @p key (LIFO per key to keep hot streams warm).
  std::optional<BidiStreamLease> TryCheckout(BidiCacheKey const& key);

  /// Wraps a newly opened descriptor and its budget lease into an exclusive
  /// `BidiStreamLease` that will park into this pool on clean release.
  BidiStreamLease MakeLease(
      BidiCacheKey key,
      std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
      BidiStreamBudgetLease budget_lease,
      std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
      std::chrono::steady_clock::time_point created_at,
      std::uint64_t observed_epoch, RetireFn retire_fn);

  /// Invalidates and retires all parked streams for `(bucket, object)` and
  /// advances the object's write-invalidation stripe.
  void InvalidateObject(std::string_view bucket, std::string_view object);

  /// Runs one synchronous reaper sweep, retiring all parked streams that are
  /// stopped, closed, idle-expired, or age-expired.
  void SweepExpired();

  /// Shuts down the pool, cancelling the reaper timer and retiring all parked
  /// streams outside `mu_`. Idempotent.
  void Shutdown();

  /// Returns a consistent snapshot of pool counters and occupancy.
  StatsSnapshot Stats() const;

 private:
  friend class BidiStreamLease;

  struct PrivateTag {};

  struct ParkedEntry {
    BidiCacheKey const* key_ptr = nullptr;
    std::string object_id;
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor;
    BidiStreamBudgetLease budget_lease;
    std::shared_ptr<std::atomic<PoolResumeState>> resume_state;
    std::chrono::steady_clock::time_point created_at;
    std::chrono::steady_clock::time_point parked_at;
    std::uint64_t observed_epoch = 0;
    RetireFn retire_fn;
  };

  struct RetiredItem {
    std::shared_ptr<storage::ObjectDescriptorConnection> descriptor;
    BidiStreamBudgetLease budget_lease;
    RetireFn retire_fn;
  };

  using LruList = std::list<ParkedEntry>;
  using KeyMap = std::unordered_map<BidiCacheKey, std::list<LruList::iterator>,
                                    BidiCacheKeyHash>;
  using ObjectIndex =
      std::unordered_map<std::string, std::vector<LruList::iterator>>;

 public:
  BidiStreamPool(PrivateTag, Config config,
                 std::shared_ptr<BidiStreamBudget> budget, CompletionQueue cq,
                 ClockFn clock);

 private:
  static BidiCacheKey NormalizeKey(BidiCacheKey key);
  static std::size_t StripeForObjectId(std::string_view object_id) noexcept;
  static void RetireAll(std::vector<RetiredItem> items);

  std::uint64_t CurrentEpochLocked(std::unique_lock<std::mutex> const& lk,
                                   std::size_t stripe) const noexcept;
  bool IsEntryExpiredLocked(std::unique_lock<std::mutex> const& lk,
                            ParkedEntry const& entry,
                            std::chrono::steady_clock::time_point now,
                            bool& expired_by_age) const noexcept;
  ParkedEntry DetachIteratorLocked(std::unique_lock<std::mutex> const& lk,
                                   LruList::iterator it,
                                   bool remove_from_key_map,
                                   bool remove_from_object_index);
  BidiStreamBudgetLease EvictOneIdleAndStealLease();
  void ReturnLease(
      BidiCacheKey key,
      std::shared_ptr<storage::ObjectDescriptorConnection> descriptor,
      BidiStreamBudgetLease budget_lease,
      std::shared_ptr<std::atomic<PoolResumeState>> resume_state,
      std::chrono::steady_clock::time_point created_at,
      std::uint64_t observed_epoch, RetireFn retire_fn, bool dirty);
  void MaybeArmReaper(std::unique_lock<std::mutex> lk);
  void OnReaperTick(Status const& status);

  Config const config_;
  std::shared_ptr<BidiStreamBudget> const budget_;
  CompletionQueue cq_;
  ClockFn const clock_;

  mutable std::mutex mu_;
  bool shutdown_ = false;
  bool reaper_armed_ = false;
  std::uint64_t reaper_gen_ = 0;
  future<void> reaper_timer_;

  LruList lru_;
  KeyMap by_key_;
  ObjectIndex by_object_;

  std::uint64_t next_epoch_ = 0;
  std::uint64_t floor_epoch_ = 0;
  std::vector<std::uint64_t> epoch_stripes_;

  std::int64_t checkout_hits_ = 0;
  std::int64_t checkout_misses_ = 0;
  std::int64_t parks_ = 0;
  std::int64_t evict_idle_ttl_ = 0;
  std::int64_t evict_max_age_ = 0;
  std::int64_t evict_lru_ = 0;
  std::int64_t evict_per_object_ = 0;
  std::int64_t evict_dirty_ = 0;
  std::int64_t evict_closed_ = 0;
  std::int64_t evict_invalidated_ = 0;
  std::int64_t evict_shutdown_ = 0;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_POOL_H
