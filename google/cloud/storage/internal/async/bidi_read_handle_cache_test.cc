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
#include <gmock/gmock.h>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::testing::Eq;
using ::testing::Field;
using ::testing::Gt;
using ::testing::Le;
using ::testing::Optional;
using ::testing::Property;
using ::testing::StrEq;

BidiCacheKey MakeKey(std::string object, std::int64_t generation) {
  return BidiCacheKey{
      "test-bucket", std::move(object), generation, "", "", "", true, false};
}

google::storage::v2::BidiReadHandle MakeHandle(std::string bytes) {
  google::storage::v2::BidiReadHandle handle;
  handle.set_handle(std::move(bytes));
  return handle;
}

google::storage::v2::Object MakeFinalizedMetadata(std::string object,
                                                  std::int64_t generation) {
  google::storage::v2::Object meta;
  meta.set_bucket("projects/_/buckets/test-bucket");
  meta.set_name(std::move(object));
  meta.set_generation(generation);
  meta.set_size(4096);
  meta.set_content_type("application/octet-stream");
  (*meta.mutable_metadata())["custom-key"] = "custom-value";
  // 2026-01-01T00:00:00Z (date -u +%s --date=2026-01-01T00:00:00Z)
  meta.mutable_finalize_time()->set_seconds(1767225600);
  return meta;
}

/// @test Verify insert, lookup, full metadata retention, and compare-and-erase
/// (ABA-safe) behavior.
TEST(BidiReadHandleCacheTest, InsertLookupFullMetadataAndCompareErase) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(100));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{16, 1024 * 1024, std::chrono::minutes(5)},
      [&]() { return now; });

  BidiCacheKey const key = MakeKey("obj-a", 10);
  std::uint64_t const epoch = cache.ObserveEpoch(key.bucket, key.object);
  ASSERT_TRUE(cache.Insert(key, MakeHandle("handle-a"), "token-a",
                           MakeFinalizedMetadata("obj-a", 10), epoch, now));

  std::optional<BidiReadHandleCache::Entry> const hit = cache.Lookup(key);
  ASSERT_TRUE(hit.has_value());
  EXPECT_THAT(hit->read_handle.handle(), StrEq("handle-a"));
  EXPECT_THAT(hit->routing_token, StrEq("token-a"));
  EXPECT_THAT(hit->metadata.size(), Eq(4096));
  // Full metadata (including custom metadata) is preserved for cold/warm
  // parity.
  ASSERT_TRUE(hit->metadata.metadata().count("custom-key") == 1);
  EXPECT_THAT(hit->metadata.metadata().at("custom-key"), StrEq("custom-value"));

  // ABA safety: erasing with a stale handle string must NOT remove a newer
  // handle.
  ASSERT_TRUE(cache.Insert(key, MakeHandle("handle-b"), "token-b",
                           MakeFinalizedMetadata("obj-a", 10), epoch, now));
  EXPECT_FALSE(cache.EraseIfMatches(key, "handle-a"));
  EXPECT_THAT(
      cache.Lookup(key),
      Optional(Field(&BidiReadHandleCache::Entry::read_handle,
                     Property(&google::storage::v2::BidiReadHandle::handle,
                              StrEq("handle-b")))));

  EXPECT_TRUE(cache.EraseIfMatches(key, "handle-b"));
  EXPECT_THAT(cache.Lookup(key), Eq(std::nullopt));
  BidiReadHandleCache::StatsSnapshot const stats = cache.Stats();
  EXPECT_THAT(stats.entries_now, Eq(0U));
  EXPECT_THAT(stats.bytes_now, Eq(0U));
}

/// @test Verify disabled configurations reject inserts and record misses
/// cleanly.
TEST(BidiReadHandleCacheTest, DisabledConfigsDoNotAdmit) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  BidiReadHandleCache const zero_entries(
      BidiReadHandleCache::Config{0, 1024, std::chrono::minutes(5)},
      [&]() { return now; });
  EXPECT_FALSE(zero_entries.enabled());

  BidiReadHandleCache zero_ttl(
      BidiReadHandleCache::Config{16, 1024, std::chrono::milliseconds(0)},
      [&]() { return now; });
  EXPECT_FALSE(zero_ttl.enabled());
  BidiCacheKey const key = MakeKey("obj", 1);
  EXPECT_FALSE(zero_ttl.Insert(key, MakeHandle("h"), "t",
                               MakeFinalizedMetadata("obj", 1), 0, now));
  EXPECT_THAT(zero_ttl.Lookup(key), Eq(std::nullopt));
}

/// @test Verify empty handles, unfinalized objects, and metadata generation
/// mismatches are rejected.
TEST(BidiReadHandleCacheTest, RejectsEmptyUnfinalizedAndMismatchedMetadata) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(100));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{16, 1024 * 1024, std::chrono::minutes(5)},
      [&]() { return now; });

  BidiCacheKey const key = MakeKey("obj-a", 10);
  std::uint64_t const epoch = cache.ObserveEpoch(key.bucket, key.object);

  EXPECT_FALSE(cache.Insert(key, MakeHandle(""), "token-a",
                            MakeFinalizedMetadata("obj-a", 10), epoch, now));

  google::storage::v2::Object unfinalized = MakeFinalizedMetadata("obj-a", 10);
  unfinalized.clear_finalize_time();
  EXPECT_FALSE(cache.Insert(key, MakeHandle("handle-a"), "token-a",
                            std::move(unfinalized), epoch, now));

  EXPECT_FALSE(cache.Insert(key, MakeHandle("handle-a"), "token-a",
                            MakeFinalizedMetadata("obj-a", 99), epoch, now));

  BidiReadHandleCache::StatsSnapshot const stats = cache.Stats();
  EXPECT_THAT(stats.rejected_empty_handle, Eq(1));
  EXPECT_THAT(stats.rejected_unfinalized, Eq(1));
  EXPECT_THAT(stats.rejected_metadata_mismatch, Eq(1));
  EXPECT_THAT(stats.entries_now, Eq(0U));
  EXPECT_THAT(stats.bytes_now, Eq(0U));
}

/// @test Verify hard non-sliding TTL expires entries even when accessed before
/// expiration.
TEST(BidiReadHandleCacheTest, NonSlidingTtlExpiresEntry) {
  std::chrono::steady_clock::time_point now(std::chrono::seconds(1000));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{16, 1024 * 1024, std::chrono::seconds(300)},
      [&]() { return now; });

  BidiCacheKey const key = MakeKey("obj-ttl", 1);
  ASSERT_TRUE(cache.Insert(key, MakeHandle("h1"), "t1",
                           MakeFinalizedMetadata("obj-ttl", 1),
                           cache.ObserveEpoch(key.bucket, key.object), now));

  now += std::chrono::seconds(200);
  EXPECT_TRUE(cache.Lookup(key).has_value());

  now += std::chrono::seconds(100);
  EXPECT_THAT(cache.Lookup(key), Eq(std::nullopt));
  BidiReadHandleCache::StatsSnapshot const stats = cache.Stats();
  EXPECT_THAT(stats.evict_ttl, Eq(1));
  EXPECT_THAT(stats.entries_now, Eq(0U));
}

/// @test Verify LRU eviction enforces max_entries and replacing an existing key
/// at capacity does not evict an unrelated neighbor.
TEST(BidiReadHandleCacheTest, EnforcesMaxEntriesAndReplaceAtCapDoesNotEvict) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{2, 1024 * 1024, std::chrono::minutes(5)},
      [&]() { return now; });

  BidiCacheKey const k1 = MakeKey("o1", 1);
  BidiCacheKey const k2 = MakeKey("o2", 1);
  BidiCacheKey const k3 = MakeKey("o3", 1);

  ASSERT_TRUE(cache.Insert(k1, MakeHandle("h1"), "t1",
                           MakeFinalizedMetadata("o1", 1), 0, now));
  ASSERT_TRUE(cache.Insert(k2, MakeHandle("h2"), "t2",
                           MakeFinalizedMetadata("o2", 1), 0, now));

  // Replacing k1 while full must keep k2 intact and not bump evict_lru.
  ASSERT_TRUE(cache.Insert(k1, MakeHandle("h1-v2"), "t1",
                           MakeFinalizedMetadata("o1", 1), 0, now));
  EXPECT_TRUE(cache.Lookup(k2).has_value());
  EXPECT_THAT(cache.Stats().evict_lru, Eq(0));

  // Touch k1 so k2 becomes the LRU victim on inserting k3.
  ASSERT_TRUE(cache.Lookup(k1).has_value());
  ASSERT_TRUE(cache.Insert(k3, MakeHandle("h3"), "t3",
                           MakeFinalizedMetadata("o3", 1), 0, now));

  EXPECT_TRUE(cache.Lookup(k1).has_value());
  EXPECT_THAT(cache.Lookup(k2), Eq(std::nullopt));
  EXPECT_TRUE(cache.Lookup(k3).has_value());
  EXPECT_THAT(cache.Stats().evict_lru, Eq(1));
}

/// @test Verify byte budget evicts older entries, rejects oversized inserts,
/// and supports replacing an existing entry near the byte limit.
TEST(BidiReadHandleCacheTest, EnforcesByteBudgetAndRejectsOversized) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  constexpr std::size_t kBudgetBytes = 4096;
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{100, kBudgetBytes, std::chrono::minutes(5)},
      [&]() { return now; });

  BidiCacheKey const k1 = MakeKey("o1", 1);
  BidiCacheKey const k2 = MakeKey("o2", 1);
  BidiCacheKey const k_big = MakeKey("big", 1);

  ASSERT_TRUE(cache.Insert(k1, MakeHandle(std::string(1800, 'a')), "t1",
                           MakeFinalizedMetadata("o1", 1), 0, now));
  // Replacing k1 with an equal-sized handle stays under budget without
  // eviction.
  ASSERT_TRUE(cache.Insert(k1, MakeHandle(std::string(1800, 'c')), "t1",
                           MakeFinalizedMetadata("o1", 1), 0, now));
  EXPECT_THAT(cache.Stats().evict_bytes, Eq(0));

  ASSERT_TRUE(cache.Insert(k2, MakeHandle(std::string(1800, 'b')), "t2",
                           MakeFinalizedMetadata("o2", 1), 0, now));
  EXPECT_THAT(cache.Stats().bytes_now, Le(kBudgetBytes));
  EXPECT_THAT(cache.Stats().evict_bytes, Gt(0));

  EXPECT_FALSE(cache.Insert(k_big, MakeHandle(std::string(8192, 'z')), "tb",
                            MakeFinalizedMetadata("big", 1), 0, now));
  EXPECT_THAT(cache.Stats().rejected_oversized, Eq(1));
}

/// @test Verify bucket normalization is symmetric across ObserveEpoch, Insert,
/// Lookup, and InvalidateObject, and that invalidation evicts all keys for an
/// object (generations, user_project, checksums) while preventing ABA inserts.
TEST(BidiReadHandleCacheTest, SymmetricNormalizationAndAbaWriteInvalidation) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{16, 1024 * 1024, std::chrono::minutes(5)},
      [&]() { return now; });

  // Deliberately pass prefixed bucket to Insert and ObserveEpoch, and bare
  // bucket to InvalidateObject.
  BidiCacheKey k_prefixed = MakeKey("shared.parquet", 1);
  k_prefixed.bucket = "projects/_/buckets/test-bucket";
  BidiCacheKey k_user_proj = MakeKey("shared.parquet", 1);
  k_user_proj.user_project = "billing-proj";
  BidiCacheKey const k_other = MakeKey("other.parquet", 1);

  std::uint64_t const stale_epoch =
      cache.ObserveEpoch("projects/_/buckets/test-bucket", "shared.parquet");
  ASSERT_TRUE(cache.Insert(k_prefixed, MakeHandle("h1"), "t1",
                           MakeFinalizedMetadata("shared.parquet", 1),
                           stale_epoch, now));
  ASSERT_TRUE(cache.Insert(k_user_proj, MakeHandle("h2"), "t2",
                           MakeFinalizedMetadata("shared.parquet", 1),
                           stale_epoch, now));
  ASSERT_TRUE(cache.Insert(k_other, MakeHandle("ho"), "to",
                           MakeFinalizedMetadata("other.parquet", 1), 0, now));

  cache.InvalidateObject("test-bucket", "shared.parquet");

  EXPECT_THAT(cache.Lookup(k_prefixed), Eq(std::nullopt));
  EXPECT_THAT(cache.Lookup(k_user_proj), Eq(std::nullopt));
  EXPECT_TRUE(cache.Lookup(k_other).has_value());

  // Concurrent Open() observed before the write must not repopulate.
  EXPECT_FALSE(cache.Insert(k_prefixed, MakeHandle("stale-h1"), "t1",
                            MakeFinalizedMetadata("shared.parquet", 1),
                            stale_epoch, now));
  EXPECT_THAT(cache.Stats().rejected_stale_epoch, Eq(1));

  // Fresh Open() observing post-write epoch (using prefixed bucket) succeeds.
  std::uint64_t const fresh_epoch =
      cache.ObserveEpoch("projects/_/buckets/test-bucket", "shared.parquet");
  EXPECT_TRUE(cache.Insert(k_prefixed, MakeHandle("fresh-h1"), "t1",
                           MakeFinalizedMetadata("shared.parquet", 1),
                           fresh_epoch, now));
  EXPECT_THAT(
      cache.Lookup(k_prefixed),
      Optional(Field(&BidiReadHandleCache::Entry::read_handle,
                     Property(&google::storage::v2::BidiReadHandle::handle,
                              StrEq("fresh-h1")))));
}

/// @test Verify Clear() raises floor_epoch_ so in-flight opens observed before
/// Clear() cannot repopulate the cache.
TEST(BidiReadHandleCacheTest, ClearRejectsPreClearInFlightInsert) {
  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{16, 1024 * 1024, std::chrono::minutes(5)},
      [&]() { return now; });

  BidiCacheKey const key = MakeKey("obj-clear", 1);
  std::uint64_t const pre_clear_epoch =
      cache.ObserveEpoch(key.bucket, key.object);
  cache.Clear();

  EXPECT_FALSE(cache.Insert(key, MakeHandle("stale"), "t",
                            MakeFinalizedMetadata("obj-clear", 1),
                            pre_clear_epoch, now));
  EXPECT_THAT(cache.Stats().rejected_stale_epoch, Eq(1));

  std::uint64_t const post_clear_epoch =
      cache.ObserveEpoch(key.bucket, key.object);
  EXPECT_TRUE(cache.Insert(key, MakeHandle("fresh"), "t",
                           MakeFinalizedMetadata("obj-clear", 1),
                           post_clear_epoch, now));
}

/// @test Verify concurrent lookup, insert, and invalidation remain thread-safe
/// with consistent byte accounting.
TEST(BidiReadHandleCacheTest, ConcurrentAccessMaintainsInvariants) {
  BidiReadHandleCache cache(
      BidiReadHandleCache::Config{32, 64 * 1024, std::chrono::minutes(5)},
      &std::chrono::steady_clock::now);

  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    workers.emplace_back([&, t]() {
      for (int i = 0; i < 200; ++i) {
        std::string const obj = "obj-" + std::to_string(i % 16);
        BidiCacheKey const key = MakeKey(obj, 1);
        std::uint64_t const epoch = cache.ObserveEpoch(key.bucket, key.object);
        cache.Insert(key, MakeHandle("handle-" + std::to_string(t)), "tok",
                     MakeFinalizedMetadata(obj, 1), epoch,
                     std::chrono::steady_clock::now());
        (void)cache.Lookup(key);
        if (i % 10 == 0) cache.InvalidateObject("test-bucket", obj);
      }
    });
  }
  for (std::thread& w : workers) w.join();

  BidiReadHandleCache::StatsSnapshot const stats = cache.Stats();
  EXPECT_THAT(stats.entries_now, Le(32U));
  EXPECT_THAT(stats.bytes_now, Le(64U * 1024U));
  cache.Clear();
  EXPECT_THAT(cache.Stats().entries_now, Eq(0U));
  EXPECT_THAT(cache.Stats().bytes_now, Eq(0U));
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
