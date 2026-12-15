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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_BUDGET_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_BUDGET_H

#include "google/cloud/version.h"
#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

class BidiStreamBudget;

/**
 * Move-only RAII token representing one reserved stream slot in a
 * `BidiStreamBudget`.
 *
 * Destruction or `Release()` atomically decrements the owning budget's slot
 * counter at most once. Individual `BidiStreamBudgetLease` instances have
 * single-owner thread safety (do not mutate the same instance concurrently
 * across threads). Safe to destroy after the owning `BidiStreamBudget` has
 * been destroyed because it references the budget via `std::weak_ptr`.
 */
class BidiStreamBudgetLease {
 public:
  BidiStreamBudgetLease() = default;
  ~BidiStreamBudgetLease();

  BidiStreamBudgetLease(BidiStreamBudgetLease const&) = delete;
  BidiStreamBudgetLease& operator=(BidiStreamBudgetLease const&) = delete;

  BidiStreamBudgetLease(BidiStreamBudgetLease&& other) noexcept;
  BidiStreamBudgetLease& operator=(BidiStreamBudgetLease&& other) noexcept;

  /// Returns true when this lease holds an active slot in its owning budget.
  explicit operator bool() const noexcept { return active_; }

  /// Returns true when this lease holds an active slot in its owning budget.
  bool active() const noexcept { return active_; }

  /// Releases the reserved slot early. Idempotent.
  void Release() noexcept;

 private:
  friend class BidiStreamBudget;

  explicit BidiStreamBudgetLease(std::weak_ptr<BidiStreamBudget> budget);

  std::weak_ptr<BidiStreamBudget> budget_;
  bool active_ = false;
};

/**
 * Layer 1 atomic HTTP/2 stream budget controller.
 *
 * Bounds the total number of pooled and leased BiDi streams tracked by an
 * `AsyncConnectionImpl`. Callers targeting CloudPath channels (where GFE caps
 * `MAX_CONCURRENT_STREAMS` at 100 per channel) should size `max_streams` with
 * headroom (e.g., 25 per channel) for unpooled misses and transiently draining
 * cancelled streams.
 *
 * Thread-safe: all methods may be called concurrently from any thread.
 * Eviction callbacks invoked by `AcquireOrSteal()` run without holding any
 * internal lock.
 */
class BidiStreamBudget : public std::enable_shared_from_this<BidiStreamBudget> {
 public:
  /// Creates a budget allowing at most @p max_streams simultaneous leases.
  static std::shared_ptr<BidiStreamBudget> Create(std::size_t max_streams);

  /// Returns the configured maximum number of concurrent leases.
  std::size_t max_streams() const noexcept { return max_streams_; }

  /// Returns the number of currently active leases.
  std::size_t in_use() const noexcept {
    return in_use_.load(std::memory_order_acquire);
  }

  /// Returns the number of immediately available lease slots.
  std::size_t available() const noexcept;

  /// Attempts to acquire one slot without eviction. Returns an inactive lease
  /// when the budget is exhausted or `max_streams() == 0`.
  BidiStreamBudgetLease TryAcquire();

  /**
   * Acquires one slot, falling back to direct lease transfer via @p steal_one
   * when at capacity.
   *
   * Directly transferring an evicted stream's `BidiStreamBudgetLease` avoids
   * TOCTOU slot-stealing races and over-eviction while the evicted stream
   * closes asynchronously. Returns an inactive lease if `max_streams() == 0`
   * or @p steal_one yields an inactive/foreign lease and a final `TryAcquire()`
   * still finds the budget full.
   */
  BidiStreamBudgetLease AcquireOrSteal(
      std::function<BidiStreamBudgetLease()> const& steal_one);

 private:
  friend class BidiStreamBudgetLease;

  struct PrivateTag {};

 public:
  BidiStreamBudget(PrivateTag, std::size_t max_streams);

 private:
  bool OwnsLease(BidiStreamBudgetLease const& lease) const noexcept;
  void ReleaseSlot() noexcept;

  std::size_t const max_streams_;
  std::atomic<std::size_t> in_use_{0};
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_STREAM_BUDGET_H
