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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_OPEN_CACHE_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_OPEN_CACHE_H

#include "google/cloud/completion_queue.h"
#include "google/cloud/future.h"
#include "google/cloud/options.h"
#include "google/cloud/status_or.h"
#include "google/cloud/storage/async/object_descriptor_connection.h"
#include "google/cloud/storage/internal/async/object_descriptor_impl.h"
#include "google/cloud/storage/internal/async/open_stream.h"
#include "google/cloud/version.h"
#include "google/storage/v2/storage.pb.h"
#include "absl/hash/hash.h"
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
#include <unordered_map>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * Caller-agnostic two-tier open handle and warm-stream cache for GCS
 * `BidiReadObject` behind `AsyncConnectionImpl::Open()`.
 *
 * - Tier-B (`StreamSlot` pool): `K = 1` exclusive-checkout pool of idle,
 *   wire-clean `ObjectDescriptorImpl` instances (`0-RTT` open hits with zero
 *   concurrent head-of-line stream sharing), bounded by global LRU, per-object
 *   cap, idle TTL, hard non-sliding `max_stream_age`, and optional
 *   Caffeine-style scan-resistant admission (`admission_min_hits`).
 * - Tier-A (`HandleEntry` cache): `BidiReadHandle` + `routing_token` +
 *   `google::storage::v2::Object` metadata (`1-RTT` handle re-opens when no
 *   idle stream is available, with automatic fallback on stale handles).
 */
class BidiOpenCache : public std::enable_shared_from_this<BidiOpenCache> {
 public:
  struct Config {
    bool enabled = false;
    std::size_t max_entries = 10'000;
    std::size_t max_streams = 256;
    std::size_t max_idle_per_object = 8;
    std::chrono::milliseconds handle_ttl{300'000};
    std::chrono::milliseconds idle_stream_ttl{60'000};
    std::chrono::milliseconds max_stream_age{60'000};
    bool allow_unversioned = false;
    std::size_t admission_min_hits = 1;
  };

  struct StatsSnapshot {
    bool enabled = false;
    std::int64_t requests = 0;
    std::int64_t hit_stream = 0;
    std::int64_t hit_handle = 0;
    std::int64_t hit_handle_fallback = 0;
    std::int64_t hit_handle_error = 0;
    std::int64_t miss_cold = 0;
    std::int64_t bypass = 0;
    std::int64_t wire_open_rpcs = 0;
    std::int64_t parks = 0;
    std::int64_t evict_idle_ttl = 0;
    std::int64_t evict_max_age = 0;
    std::int64_t evict_admission_reject = 0;
    std::int64_t evict_lru_streams = 0;
    std::int64_t evict_per_obj = 0;
    std::int64_t evict_entry_lru = 0;
    std::int64_t evict_server_closed = 0;
    std::int64_t evict_dirty = 0;
    std::int64_t evict_invalidated = 0;
    std::int64_t evict_shutdown = 0;
    std::int64_t graceful_closes = 0;
    std::int64_t timeout_cancels = 0;
    std::int64_t active_leases = 0;
    std::int64_t idle_now = 0;
    std::int64_t entries_now = 0;
    std::int64_t peak_idle_streams = 0;
    std::int64_t peak_entries = 0;
  };

  using WireOpenFn = std::function<future<StatusOr<OpenStreamResult>>(
      google::storage::v2::BidiReadObjectSpec)>;
  using DescriptorBuilderFn =
      std::function<std::shared_ptr<ObjectDescriptorImpl>(
          google::storage::v2::BidiReadObjectSpec, OpenStreamResult, Options)>;

  static std::shared_ptr<BidiOpenCache> Create(CompletionQueue cq,
                                               Options const& connection_options);

  ~BidiOpenCache();

  bool enabled() const { return config_.enabled; }

  std::shared_ptr<std::atomic<std::int64_t>> wire_open_rpcs_counter() const {
    return wire_open_rpcs_;
  }

  void RecordWireOpenRpc() {
    wire_open_rpcs_->fetch_add(1, std::memory_order_relaxed);
  }

  /**
   * Fast-path Tier-B checkout attempted before building retry/backoff/hedge
   * closures in `AsyncConnectionImpl::Open()`. Returns an engaged future only
   * on a Tier-B stream hit (dispatched asynchronously onto `cq_` to prevent
   * inline continuation deadlocks).
   */
  std::optional<
      future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>>
  TryFastCheckout(google::storage::v2::BidiReadObjectSpec const& read_spec,
                  Options const& call_options);

  future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>> Open(
      google::storage::v2::BidiReadObjectSpec read_spec, Options call_options,
      WireOpenFn wire_open, DescriptorBuilderFn build_descriptor);

  void InvalidateObject(std::string const& bucket, std::string const& object);

  void Shutdown();

  StatsSnapshot GetStats() const;

 private:
  struct CacheKey {
    std::string bucket;
    std::string object;
    std::int64_t requested_generation = 0;
    bool enable_crc32c = true;
    bool enable_md5 = false;

    bool operator==(CacheKey const& rhs) const {
      return requested_generation == rhs.requested_generation &&
             enable_crc32c == rhs.enable_crc32c &&
             enable_md5 == rhs.enable_md5 && object == rhs.object &&
             bucket == rhs.bucket;
    }

    template <typename H>
    friend H AbslHashValue(H h, CacheKey const& k) {
      return H::combine(std::move(h), k.bucket, k.object,
                        k.requested_generation, k.enable_crc32c, k.enable_md5);
    }
  };

  struct StreamSlot {
    std::uint64_t slot_id = 0;
    std::uint64_t epoch = 0;
    CacheKey key;
    std::shared_ptr<ObjectDescriptorImpl> descriptor;
    std::chrono::steady_clock::time_point created_at{};
    std::chrono::steady_clock::time_point parked_at{};
    std::string peer;
    std::int64_t reuse_count = 0;
    std::int64_t channel_age_at_open_ms = 0;
    bool in_pool = false;
    std::list<std::shared_ptr<StreamSlot>>::iterator entry_idle_it{};
    std::list<std::shared_ptr<StreamSlot>>::iterator global_idle_it{};
  };

  struct Entry {
    std::uint64_t epoch = 0;
    std::optional<google::storage::v2::Object> metadata;
    google::storage::v2::BidiReadHandle read_handle;
    std::string routing_token;
    std::chrono::steady_clock::time_point handle_expires_at{};
    std::list<CacheKey>::iterator entry_lru_it{};
    std::list<std::shared_ptr<StreamSlot>> idle_streams;
  };

  struct SeenInfo {
    std::size_t count = 0;
    std::list<CacheKey>::iterator lru_it{};
  };

  class CheckoutToken;
  class ScopedDescriptorLease;

  BidiOpenCache(CompletionQueue cq, Config config, Options connection_options);

  void StartReaperLoop();
  void ScheduleNextReaperTick();
  void OnReaperTick(bool timer_ok);

  bool ShouldBypass(google::storage::v2::BidiReadObjectSpec const& spec,
                    Options const& call_options) const;
  CacheKey MakeKey(google::storage::v2::BidiReadObjectSpec const& spec,
                   Options const& call_options) const;
  static std::string MakeObjectId(std::string const& norm_bucket,
                                  std::string const& object);

  bool IsSlotAgeExpired(StreamSlot const& slot,
                        std::chrono::steady_clock::time_point now) const;
  bool IsSlotIdleExpired(StreamSlot const& slot,
                         std::chrono::steady_clock::time_point now) const;

  void RecordSeenKeyLocked(CacheKey const& key);
  std::size_t GetSeenCountLocked(CacheKey const& key) const;

  std::optional<
      future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>>
  TryCheckoutTierB(
      CacheKey const& key,
      std::chrono::steady_clock::time_point lookup_start,
      bool multi_stream_enabled);

  future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>
  DispatchHitAsync(
      std::shared_ptr<storage::ObjectDescriptorConnection> lease);

  std::shared_ptr<storage::ObjectDescriptorConnection> WrapSlotInLease(
      std::shared_ptr<StreamSlot> slot,
      storage::ObjectDescriptorConnection::OpenTimings timings,
      bool multi_stream_enabled);

  std::shared_ptr<StreamSlot> TryCheckoutExtraSlotSync(
      CacheKey const& key, std::vector<std::string> const& avoid_peers);
  void QuarantinePeer(std::string const& peer);
  void CloseOpenStreamsGracefully(
      std::vector<std::shared_ptr<OpenStream>> streams);

  std::shared_ptr<StreamSlot> MakeManagedSlot(
      CacheKey const& key, std::uint64_t epoch,
      std::shared_ptr<ObjectDescriptorImpl> descriptor);

  void ReturnCheckedOutSlot(std::shared_ptr<StreamSlot> slot,
                            bool caller_marked_dirty);
  void OnParkedSlotDisconnected(std::weak_ptr<StreamSlot> weak_slot);
  void UpdateHandleFromStream(CacheKey const& key, std::uint64_t epoch,
                              google::storage::v2::BidiReadHandle handle,
                              std::string routing_token);
  void PopulateTierAOnOpen(
      CacheKey const& key, std::uint64_t expected_epoch,
      google::storage::v2::BidiReadObjectSpec const& resolved_spec,
      std::optional<google::storage::v2::Object> const& metadata);

  Entry& TouchOrCreateEntryLocked(
      CacheKey const& key,
      std::vector<std::shared_ptr<ObjectDescriptorImpl>>& evicted_to_close);
  void EraseEntryLocked(
      std::unordered_map<CacheKey, Entry, absl::Hash<CacheKey>>::iterator it,
      std::vector<std::shared_ptr<ObjectDescriptorImpl>>& evicted_to_close,
      bool count_entry_lru);
  void MaybePruneEmptyEntryLocked(CacheKey const& key);

  void CloseGracefullyAsync(
      std::vector<std::shared_ptr<ObjectDescriptorImpl>> descriptors);

  void MaybeLogSummary(bool force);
  std::int64_t TotalTrackedEvents() const;

  CompletionQueue cq_;
  Config const config_;
  Options const connection_options_;
  bool const clog_enabled_;
  std::string const instance_id_;
  std::chrono::steady_clock::time_point const created_at_{
      std::chrono::steady_clock::now()};
  int const profile_force_reopen_pct_;
  int const profile_hit_jitter_ms_;
  int const profile_prewarm_ms_;
  bool const profile_checkout_fifo_;
  std::size_t const max_ranges_per_stream_;
  std::size_t const max_streams_per_lease_;
  std::int64_t const peer_quarantine_ms_;

  mutable std::mutex mu_;
  bool shutdown_ = false;
  future<void> reaper_timer_;
  std::uint64_t next_epoch_ = 1;
  std::list<CacheKey> entry_lru_;
  std::unordered_map<CacheKey, Entry, absl::Hash<CacheKey>> entries_;
  std::unordered_map<std::string, std::vector<CacheKey>> object_index_;
  std::unordered_map<std::string, std::uint64_t> object_invalidation_epoch_;
  std::list<CacheKey> seen_lru_;
  std::unordered_map<CacheKey, SeenInfo, absl::Hash<CacheKey>> seen_counts_;
  std::list<std::shared_ptr<StreamSlot>> global_idle_streams_;
  std::vector<std::weak_ptr<OpenStream>> closing_streams_;
  std::uint64_t next_slot_id_ = 0;

  std::chrono::steady_clock::time_point last_log_time_{
      std::chrono::steady_clock::now()};
  std::int64_t last_logged_events_ = 0;
  std::atomic<std::int64_t> log_seq_{0};

  // Monotonic telemetry counters.
  std::atomic<std::int64_t> requests_{0};
  std::atomic<std::int64_t> hit_stream_{0};
  std::atomic<std::int64_t> hit_handle_{0};
  std::atomic<std::int64_t> hit_handle_fallback_{0};
  std::atomic<std::int64_t> hit_handle_error_{0};
  std::atomic<std::int64_t> miss_cold_{0};
  std::atomic<std::int64_t> bypass_{0};
  std::shared_ptr<std::atomic<std::int64_t>> wire_open_rpcs_{
      std::make_shared<std::atomic<std::int64_t>>(0)};
  std::atomic<std::int64_t> parks_{0};
  std::atomic<std::int64_t> evict_idle_ttl_{0};
  std::atomic<std::int64_t> evict_max_age_{0};
  std::atomic<std::int64_t> evict_admission_reject_{0};
  std::atomic<std::int64_t> evict_lru_streams_{0};
  std::atomic<std::int64_t> evict_per_obj_{0};
  std::atomic<std::int64_t> evict_entry_lru_{0};
  std::atomic<std::int64_t> evict_server_closed_{0};
  std::atomic<std::int64_t> evict_dirty_{0};
  std::atomic<std::int64_t> evict_invalidated_{0};
  std::atomic<std::int64_t> evict_shutdown_{0};
  std::atomic<std::int64_t> graceful_closes_{0};
  std::shared_ptr<std::atomic<std::int64_t>> timeout_cancels_{
      std::make_shared<std::atomic<std::int64_t>>(0)};
  std::atomic<std::int64_t> active_leases_{0};
  std::atomic<std::int64_t> peak_idle_streams_{0};
  std::atomic<std::int64_t> peak_entries_{0};
  std::atomic<std::int64_t> extra_stream_hits_{0};
  std::atomic<std::int64_t> evict_quarantine_{0};
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_OPEN_CACHE_H
