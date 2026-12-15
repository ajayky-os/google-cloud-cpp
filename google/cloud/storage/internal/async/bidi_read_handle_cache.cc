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

#include "google/cloud/storage/internal/async/bidi_read_handle_cache.h"
#include <algorithm>
#include <iterator>
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

// Estimated per-entry container node overhead across `std::list`, `by_key_`
// hash bucket node, and `by_object_` iterator slot.
constexpr std::size_t kPerNodeContainerOverheadBytes = 96;

}  // namespace

BidiReadHandleCache::BidiReadHandleCache(Config config, ClockFn clock)
    : config_(config),
      clock_(clock ? std::move(clock)
                   : ClockFn(&std::chrono::steady_clock::now)) {
  if (enabled()) epoch_stripes_.assign(kEpochStripes, 0);
}

bool BidiReadHandleCache::enabled() const noexcept {
  return config_.max_entries > 0 && config_.max_bytes > 0 &&
         config_.ttl > std::chrono::milliseconds(0);
}

BidiCacheKey BidiReadHandleCache::NormalizeKey(BidiCacheKey const& key) {
  BidiCacheKey normalized = key;
  normalized.bucket = NormalizeBidiBucketName(key.bucket);
  return normalized;
}

std::size_t BidiReadHandleCache::StripeForObjectId(
    std::string_view object_id) noexcept {
  return std::hash<std::string_view>{}(object_id) % kEpochStripes;
}

std::size_t BidiReadHandleCache::EstimateNodeBytes(BidiCacheKey const& key,
                                                   std::string const& object_id,
                                                   Entry const& entry) {
  std::size_t bytes = sizeof(StoredNode) + kPerNodeContainerOverheadBytes;
  bytes += key.bucket.size() + key.object.size() + key.user_project.size() +
           key.csek_algorithm.size() + key.csek_sha256.size();
  // Account for both `StoredNode::object_id` and the `by_object_` map key.
  bytes += object_id.size() * 2;
  bytes += entry.read_handle.handle().size() + entry.routing_token.size();
  bytes += entry.metadata.SpaceUsedLong();
  return bytes;
}

std::uint64_t BidiReadHandleCache::CurrentEpochLocked(
    std::unique_lock<std::mutex> const&, std::size_t stripe) const noexcept {
  if (epoch_stripes_.empty()) return floor_epoch_;
  return (std::max)(epoch_stripes_[stripe], floor_epoch_);
}

std::uint64_t BidiReadHandleCache::ObserveEpoch(std::string_view bucket,
                                                std::string_view object) const {
  std::string const object_id = MakeBidiObjectId(bucket, object);
  std::size_t const stripe = StripeForObjectId(object_id);
  std::unique_lock<std::mutex> lk(mu_);
  return CurrentEpochLocked(lk, stripe);
}

std::optional<BidiReadHandleCache::Entry> BidiReadHandleCache::Lookup(
    BidiCacheKey const& key) {
  if (!enabled()) {
    std::unique_lock<std::mutex> lk(mu_);
    ++misses_;
    return std::nullopt;
  }

  BidiCacheKey const normalized = NormalizeKey(key);
  std::chrono::steady_clock::time_point const now = clock_();
  std::unique_lock<std::mutex> lk(mu_);
  KeyMap::iterator const it = by_key_.find(&normalized);
  if (it == by_key_.end()) {
    ++misses_;
    return std::nullopt;
  }

  LruList::iterator const node_it = it->second;
  if (now - node_it->entry.minted_at >= config_.ttl) {
    ++evict_ttl_;
    ++misses_;
    EraseIteratorLocked(lk, node_it, true);
    return std::nullopt;
  }

  lru_.splice(lru_.begin(), lru_, node_it);
  ++hits_;
  return node_it->entry;
}

bool BidiReadHandleCache::Insert(
    BidiCacheKey const& key, google::storage::v2::BidiReadHandle read_handle,
    std::string routing_token, google::storage::v2::Object metadata,
    std::uint64_t observed_epoch,
    std::chrono::steady_clock::time_point minted_at) {
  if (!enabled()) return false;

  if (read_handle.handle().empty()) {
    std::unique_lock<std::mutex> lk(mu_);
    ++rejected_empty_handle_;
    return false;
  }
  if (!IsFinalizedBidiObject(metadata)) {
    std::unique_lock<std::mutex> lk(mu_);
    ++rejected_unfinalized_;
    return false;
  }

  // Normalize, validate, and estimate memory footprint outside `mu_`.
  BidiCacheKey normalized = NormalizeKey(key);
  if (normalized.generation != 0 &&
      metadata.generation() != normalized.generation) {
    std::unique_lock<std::mutex> lk(mu_);
    ++rejected_metadata_mismatch_;
    return false;
  }

  std::string object_id =
      MakeBidiObjectId(normalized.bucket, normalized.object);
  std::size_t const stripe = StripeForObjectId(object_id);
  Entry entry{std::move(read_handle), std::move(routing_token),
              std::move(metadata), minted_at};
  std::size_t const incoming_bytes =
      EstimateNodeBytes(normalized, object_id, entry);
  if (incoming_bytes > config_.max_bytes) {
    std::unique_lock<std::mutex> lk(mu_);
    ++rejected_oversized_;
    return false;
  }

  std::unique_lock<std::mutex> lk(mu_);
  if (observed_epoch < CurrentEpochLocked(lk, stripe)) {
    ++rejected_stale_epoch_;
    return false;
  }

  KeyMap::iterator const existing = by_key_.find(&normalized);
  if (existing != by_key_.end())
    EraseIteratorLocked(lk, existing->second, true);

  EvictToFitLocked(lk, incoming_bytes);

  lru_.push_front(StoredNode{std::move(normalized), std::move(object_id),
                             std::move(entry), incoming_bytes});
  LruList::iterator const inserted_it = lru_.begin();
  by_key_.emplace(&inserted_it->key, inserted_it);
  by_object_[inserted_it->object_id].push_back(inserted_it);
  current_bytes_ += incoming_bytes;
  ++inserts_;
  return true;
}

bool BidiReadHandleCache::EraseIfMatches(BidiCacheKey const& key,
                                         std::string_view expected_handle) {
  BidiCacheKey const normalized = NormalizeKey(key);
  std::unique_lock<std::mutex> lk(mu_);
  KeyMap::iterator const it = by_key_.find(&normalized);
  if (it == by_key_.end()) return false;
  if (it->second->entry.read_handle.handle() != expected_handle) return false;
  EraseIteratorLocked(lk, it->second, true);
  return true;
}

void BidiReadHandleCache::InvalidateObject(std::string_view bucket,
                                           std::string_view object) {
  std::string const object_id = MakeBidiObjectId(bucket, object);
  std::size_t const stripe = StripeForObjectId(object_id);
  std::unique_lock<std::mutex> lk(mu_);
  ++next_epoch_;
  if (!epoch_stripes_.empty()) epoch_stripes_[stripe] = next_epoch_;

  ObjectIndex::iterator const idx_it = by_object_.find(object_id);
  if (idx_it == by_object_.end()) return;

  std::vector<LruList::iterator> const nodes = std::move(idx_it->second);
  by_object_.erase(idx_it);
  for (LruList::iterator const node_it : nodes) {
    EraseIteratorLocked(lk, node_it, false);
    ++evict_invalidated_;
  }
}

void BidiReadHandleCache::Clear() {
  std::unique_lock<std::mutex> lk(mu_);
  ++next_epoch_;
  floor_epoch_ = next_epoch_;
  lru_.clear();
  by_key_.clear();
  by_object_.clear();
  current_bytes_ = 0;
}

BidiReadHandleCache::StatsSnapshot BidiReadHandleCache::Stats() const {
  std::unique_lock<std::mutex> lk(mu_);
  return StatsSnapshot{
      hits_,
      misses_,
      inserts_,
      evict_lru_,
      evict_bytes_,
      evict_ttl_,
      evict_invalidated_,
      rejected_unfinalized_,
      rejected_empty_handle_,
      rejected_metadata_mismatch_,
      rejected_stale_epoch_,
      rejected_oversized_,
      lru_.size(),
      current_bytes_,
  };
}

void BidiReadHandleCache::EraseIteratorLocked(
    std::unique_lock<std::mutex> const&, LruList::iterator it,
    bool remove_from_object_index) {
  current_bytes_ -= it->estimated_bytes;
  by_key_.erase(&it->key);
  if (remove_from_object_index) {
    ObjectIndex::iterator const idx_it = by_object_.find(it->object_id);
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
}

void BidiReadHandleCache::EvictToFitLocked(
    std::unique_lock<std::mutex> const& lk, std::size_t incoming_bytes) {
  while (!lru_.empty() && lru_.size() >= config_.max_entries) {
    EraseIteratorLocked(lk, std::prev(lru_.end()), true);
    ++evict_lru_;
  }
  while (!lru_.empty() && current_bytes_ > config_.max_bytes - incoming_bytes) {
    EraseIteratorLocked(lk, std::prev(lru_.end()), true);
    ++evict_bytes_;
  }
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
