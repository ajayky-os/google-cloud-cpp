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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_READ_HANDLE_CACHE_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_READ_HANDLE_CACHE_H

#include "google/cloud/storage/internal/async/bidi_cache_key.h"
#include "google/cloud/version.h"
#include "google/storage/v2/storage.pb.h"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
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

/**
 * Layer 2 Tier-A cache for lightweight `BidiReadHandle` tokens, routing tokens,
 * and full `google::storage::v2::Object` metadata (0 open gRPC streams).
 *
 * Self-activating: entries are admitted only when GCS returns a non-empty
 * `BidiReadHandle` (Zonal Rapid / Anywhere Cache) and finalized object
 * metadata (`has_finalize_time()`). Full `Object` metadata is retained so
 * warm handle opens preserve `ObjectDescriptor::metadata()` parity when GCS
 * omits metadata on handle-based opens; oversized entries are rejected by
 * `max_bytes`.
 *
 * Write-invalidation ABA races are prevented by a fixed 4096-stripe monotonic
 * epoch table (32 KiB, allocated only when enabled) plus an O(1) `floor_epoch_`
 * raised by `Clear()`. When disabled, the table is not allocated (0 bytes).
 *
 * Thread-safe: all public methods are safe to call concurrently.
 */
class BidiReadHandleCache {
 public:
  using ClockFn = std::function<std::chrono::steady_clock::time_point()>;

  /// Fixed stripe count for the write-invalidation epoch table (4096 * 8 B =
  /// 32 KiB when enabled). Hash collisions cause only conservative false
  /// rejections on concurrent writes and never admit stale handles.
  static constexpr std::size_t kEpochStripes = 4096;

  /// Configuration for `BidiReadHandleCache`.
  struct Config {
    std::size_t max_entries = 0;
    std::size_t max_bytes = 0;
    std::chrono::milliseconds ttl{0};
  };

  /// Cached Tier-A handle payload returned by `Lookup()`.
  struct Entry {
    google::storage::v2::BidiReadHandle read_handle;
    std::string routing_token;
    google::storage::v2::Object metadata;
    std::chrono::steady_clock::time_point minted_at;
  };

  /// Point-in-time counters and occupancy snapshot for diagnostics and tests.
  struct StatsSnapshot {
    std::int64_t hits = 0;
    std::int64_t misses = 0;
    std::int64_t inserts = 0;
    std::int64_t evict_lru = 0;
    std::int64_t evict_bytes = 0;
    std::int64_t evict_ttl = 0;
    std::int64_t evict_invalidated = 0;
    std::int64_t rejected_unfinalized = 0;
    std::int64_t rejected_empty_handle = 0;
    std::int64_t rejected_metadata_mismatch = 0;
    std::int64_t rejected_stale_epoch = 0;
    std::int64_t rejected_oversized = 0;
    std::size_t entries_now = 0;
    std::size_t bytes_now = 0;
  };

  /// Constructs a handle cache with @p config and injectable @p clock.
  BidiReadHandleCache(Config config, ClockFn clock);

  /// Returns true when positive entry, byte, and TTL limits are configured.
  bool enabled() const noexcept;

  /// Returns a monotonic epoch for `(bucket, object)` (normalizing @p bucket
  /// internally) to capture before starting a cold `Open()` RPC and pass to
  /// `Insert()`.
  std::uint64_t ObserveEpoch(std::string_view bucket,
                             std::string_view object) const;

  /// Looks up a fresh cached handle. Expired entries are evicted on access.
  std::optional<Entry> Lookup(BidiCacheKey const& key);

  /**
   * Admits or refreshes a handle entry if:
   * - `enabled()` is true,
   * - `read_handle.handle()` is non-empty,
   * - `metadata` is finalized (`IsFinalizedBidiObject(metadata)`) and matches
   *   `key.generation` when `key.generation != 0`,
   * - no write invalidation or `Clear()` occurred since @p observed_epoch, and
   * - the estimated entry footprint fits within `max_bytes`.
   *
   * @p minted_at should be captured when the `Open()` RPC started (or `clock()`
   * at response time) so TTL bounds true handle age. Returns true if stored.
   */
  bool Insert(BidiCacheKey const& key,
              google::storage::v2::BidiReadHandle read_handle,
              std::string routing_token, google::storage::v2::Object metadata,
              std::uint64_t observed_epoch,
              std::chrono::steady_clock::time_point minted_at);

  /**
   * Compare-and-erase: removes the cached entry for @p key only if its stored
   * `read_handle.handle()` matches @p expected_handle.
   *
   * Prevents ABA eviction where a thread falling back from stale handle H1
   * accidentally deletes fresh handle H2 inserted concurrently by another
   * thread. Returns true if a matching entry was erased.
   */
  bool EraseIfMatches(BidiCacheKey const& key,
                      std::string_view expected_handle);

  /// Invalidates all cached entries for `(bucket, object)` across all
  /// generations and keys, and advances the object's write-invalidation stripe.
  void InvalidateObject(std::string_view bucket, std::string_view object);

  /// Clears all cached entries and raises `floor_epoch_` so in-flight opens
  /// observed before `Clear()` cannot repopulate the cache.
  void Clear();

  /// Returns a consistent snapshot of cache counters and current occupancy.
  StatsSnapshot Stats() const;

 private:
  struct StoredNode {
    BidiCacheKey key;
    std::string object_id;
    Entry entry;
    std::size_t estimated_bytes;
  };

  struct KeyPtrHash {
    std::size_t operator()(BidiCacheKey const* key) const noexcept {
      return BidiCacheKeyHash{}(*key);
    }
  };

  struct KeyPtrEqual {
    bool operator()(BidiCacheKey const* lhs,
                    BidiCacheKey const* rhs) const noexcept {
      return *lhs == *rhs;
    }
  };

  using LruList = std::list<StoredNode>;
  using KeyMap = std::unordered_map<BidiCacheKey const*, LruList::iterator,
                                    KeyPtrHash, KeyPtrEqual>;
  using ObjectIndex =
      std::unordered_map<std::string, std::vector<LruList::iterator>>;

  static BidiCacheKey NormalizeKey(BidiCacheKey const& key);
  static std::size_t StripeForObjectId(std::string_view object_id) noexcept;
  static std::size_t EstimateNodeBytes(BidiCacheKey const& key,
                                       std::string const& object_id,
                                       Entry const& entry);

  std::uint64_t CurrentEpochLocked(std::unique_lock<std::mutex> const& lk,
                                   std::size_t stripe) const noexcept;
  void EraseIteratorLocked(std::unique_lock<std::mutex> const& lk,
                           LruList::iterator it, bool remove_from_object_index);
  void EvictToFitLocked(std::unique_lock<std::mutex> const& lk,
                        std::size_t incoming_bytes);

  Config const config_;
  ClockFn const clock_;

  mutable std::mutex mu_;
  LruList lru_;
  KeyMap by_key_;
  ObjectIndex by_object_;
  std::size_t current_bytes_ = 0;

  std::uint64_t next_epoch_ = 0;
  std::uint64_t floor_epoch_ = 0;
  std::vector<std::uint64_t> epoch_stripes_;

  std::int64_t hits_ = 0;
  std::int64_t misses_ = 0;
  std::int64_t inserts_ = 0;
  std::int64_t evict_lru_ = 0;
  std::int64_t evict_bytes_ = 0;
  std::int64_t evict_ttl_ = 0;
  std::int64_t evict_invalidated_ = 0;
  std::int64_t rejected_unfinalized_ = 0;
  std::int64_t rejected_empty_handle_ = 0;
  std::int64_t rejected_metadata_mismatch_ = 0;
  std::int64_t rejected_stale_epoch_ = 0;
  std::int64_t rejected_oversized_ = 0;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_READ_HANDLE_CACHE_H
