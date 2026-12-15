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
#include "google/cloud/testing_util/mock_completion_queue_impl.h"
#include <gmock/gmock.h>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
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

using ::google::cloud::testing_util::MockCompletionQueueImpl;
using ::testing::Eq;
using ::testing::Le;

class FakeDescriptorConnection : public storage::ObjectDescriptorConnection {
 public:
  explicit FakeDescriptorConnection(int id) : id_(id) {}

  int id() const noexcept { return id_; }
  void set_open(bool open) noexcept { open_.store(open); }

  Options options() const override { return Options{}; }
  std::optional<google::storage::v2::Object> metadata() const override {
    return std::nullopt;
  }
  std::unique_ptr<storage::AsyncReaderConnection> Read(ReadParams) override {
    return nullptr;
  }
  void MakeSubsequentStream() override {}
  bool IsOpen() const override { return open_.load(); }

 private:
  int const id_;
  std::atomic<bool> open_{true};
};

BidiCacheKey MakeKey(std::string object, std::int64_t generation) {
  return BidiCacheKey{
      "test-bucket", std::move(object), generation, "", "", "", true, false};
}

BidiStreamPool::Config MakeDefaultConfig() {
  return BidiStreamPool::Config{
      /*max_streams=*/4,
      /*max_per_object=*/2,
      /*idle_ttl=*/std::chrono::seconds(60),
      /*max_stream_age=*/std::chrono::seconds(120),
      /*reaper_interval=*/std::chrono::seconds(15),
  };
}

/// @test Verify exclusive checkout, clean park on release, LIFO reuse, and
/// dirty eviction on MarkDirty().
TEST(BidiStreamPoolTest, ExclusiveCheckoutLifoReuseAndDirtyEviction) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(100));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  BidiCacheKey const key = MakeKey("file.parquet", 1);
  EXPECT_THAT(pool->TryCheckout(key), Eq(std::nullopt));

  int retired_count = 0;
  BidiStreamLease::RetireFn const retire =
      [&](std::shared_ptr<storage::ObjectDescriptorConnection>) {
        ++retired_count;
      };

  auto d1 = std::make_shared<FakeDescriptorConnection>(1);
  auto d2 = std::make_shared<FakeDescriptorConnection>(2);
  std::uint64_t const epoch = pool->ObserveEpoch(key.bucket, key.object);

  {
    BidiStreamLease lease1 = pool->MakeLease(
        key, d1, pool->AcquireSlotForNewOpen(), nullptr, now, epoch, retire);
    BidiStreamLease lease2 = pool->MakeLease(
        key, d2, pool->AcquireSlotForNewOpen(), nullptr, now, epoch, retire);
    EXPECT_THAT(budget->in_use(), Eq(2U));
    lease1.Release();
    lease2.Release();
  }
  EXPECT_THAT(pool->Stats().idle_now, Eq(2U));
  EXPECT_THAT(retired_count, Eq(0));

  std::optional<BidiStreamLease> hit1 = pool->TryCheckout(key);
  ASSERT_TRUE(hit1.has_value());
  EXPECT_THAT(
      std::static_pointer_cast<FakeDescriptorConnection>(hit1->descriptor())
          ->id(),
      Eq(2));

  std::optional<BidiStreamLease> hit2 = pool->TryCheckout(key);
  ASSERT_TRUE(hit2.has_value());
  EXPECT_THAT(
      std::static_pointer_cast<FakeDescriptorConnection>(hit2->descriptor())
          ->id(),
      Eq(1));
  EXPECT_THAT(pool->TryCheckout(key), Eq(std::nullopt));

  hit1->MarkDirty();
  hit1->Release();
  EXPECT_THAT(retired_count, Eq(1));
  EXPECT_THAT(budget->in_use(), Eq(1U));

  hit2->Release();
  EXPECT_THAT(pool->Stats().idle_now, Eq(1U));
  pool->Shutdown();
  EXPECT_THAT(retired_count, Eq(2));
  EXPECT_THAT(budget->in_use(), Eq(0U));
}

/// @test Verify idle TTL, hard non-sliding max_stream_age, and StreamReaper
/// timer sweep.
TEST(BidiStreamPoolTest, IdleTtlMaxAgeAndReaperTimer) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  std::vector<promise<StatusOr<std::chrono::system_clock::time_point>>> timers;
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([&]() {
    timers.emplace_back();
    return timers.back().get_future();
  });

  std::chrono::steady_clock::time_point now(std::chrono::seconds(1000));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  BidiCacheKey const key = MakeKey("ttl.parquet", 1);
  int retired = 0;
  BidiStreamLease::RetireFn const retire =
      [&](std::shared_ptr<storage::ObjectDescriptorConnection>) { ++retired; };

  {
    auto d1 = std::make_shared<FakeDescriptorConnection>(1);
    BidiStreamLease lease = pool->MakeLease(
        key, d1, pool->AcquireSlotForNewOpen(), nullptr, now, 0, retire);
  }
  ASSERT_THAT(timers.size(), Eq(1U));
  EXPECT_THAT(pool->Stats().idle_now, Eq(1U));

  now += std::chrono::seconds(61);
  timers[0].set_value(std::chrono::system_clock::now());

  EXPECT_THAT(pool->Stats().idle_now, Eq(0U));
  EXPECT_THAT(pool->Stats().evict_idle_ttl, Eq(1));
  EXPECT_THAT(retired, Eq(1));
  EXPECT_THAT(budget->in_use(), Eq(0U));
  EXPECT_THAT(timers.size(), Eq(1U));

  std::chrono::steady_clock::time_point const created = now;
  auto d2 = std::make_shared<FakeDescriptorConnection>(2);
  BidiStreamLease lease2 = pool->MakeLease(
      key, d2, pool->AcquireSlotForNewOpen(), nullptr, created, 0, retire);
  now += std::chrono::seconds(121);
  lease2.Release();
  EXPECT_THAT(pool->Stats().evict_max_age, Eq(1));
  EXPECT_THAT(pool->Stats().idle_now, Eq(0U));
  EXPECT_THAT(budget->in_use(), Eq(0U));
}

/// @test Verify an inline-firing reaper timer that re-arms timer 2 does NOT
/// allow stale timer 1 to overwrite timer 2's cancellation handle.
TEST(BidiStreamPoolTest, InlineReaperRearmPreservesSecondTimerCancellation) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  int timer_calls = 0;
  bool timer2_cancelled = false;
  promise<StatusOr<std::chrono::system_clock::time_point>> timer2_promise(
      [&]() { timer2_cancelled = true; });

  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([&]() {
    ++timer_calls;
    if (timer_calls == 1) {
      // Immediately satisfied: OnReaperTick runs inline before outer
      // MaybeArmReaper re-acquires `mu_` and arms timer 2.
      return make_ready_future(StatusOr<std::chrono::system_clock::time_point>(
          std::chrono::system_clock::now()));
    }
    return timer2_promise.get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  {
    BidiStreamLease lease =
        pool->MakeLease(MakeKey("inline.parquet", 1),
                        std::make_shared<FakeDescriptorConnection>(1),
                        pool->AcquireSlotForNewOpen(), nullptr, now, 0, {});
  }
  EXPECT_THAT(timer_calls, Eq(2));
  EXPECT_FALSE(timer2_cancelled);

  pool->Shutdown();
  EXPECT_TRUE(timer2_cancelled);
}

/// @test Verify PoolResumeState tri-state coordination evicts streams that
/// stopped while parked instead of handing them out on checkout.
TEST(BidiStreamPoolTest, StoppedResumeStateEvictsParkedEntryOnCheckout) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  BidiCacheKey const key = MakeKey("stopped.parquet", 1);
  auto resume_state =
      std::make_shared<std::atomic<PoolResumeState>>(PoolResumeState::kActive);
  {
    BidiStreamLease lease = pool->MakeLease(
        key, std::make_shared<FakeDescriptorConnection>(1),
        pool->AcquireSlotForNewOpen(), resume_state, now, 0, {});
  }
  EXPECT_THAT(resume_state->load(), Eq(PoolResumeState::kParked));

  // Simulate PoolAwareResumePolicy transitioning kParked -> kStopped on an
  // idle server close before ObjectDescriptorImpl updates IsOpen().
  resume_state->store(PoolResumeState::kStopped);
  EXPECT_THAT(pool->TryCheckout(key), Eq(std::nullopt));
  EXPECT_THAT(pool->Stats().evict_closed, Eq(1));
  EXPECT_THAT(budget->in_use(), Eq(0U));
  pool->Shutdown();
}

/// @test Verify AcquireSlotForNewOpen steals the oldest parked stream's budget
/// lease under capacity pressure without exceeding max_streams.
TEST(BidiStreamPoolTest, BudgetPressureStealsOldestIdleStream) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(2);
  BidiStreamPool::Config cfg = MakeDefaultConfig();
  cfg.max_streams = 2;
  std::shared_ptr<BidiStreamPool> const pool = BidiStreamPool::Create(
      cfg, budget, CompletionQueue(mock_cq), [&]() { return now; });

  std::vector<int> retired_ids;
  BidiStreamLease::RetireFn const retire =
      [&](std::shared_ptr<storage::ObjectDescriptorConnection> d) {
        retired_ids.push_back(
            std::static_pointer_cast<FakeDescriptorConnection>(d)->id());
      };

  {
    BidiStreamLease l1 = pool->MakeLease(
        MakeKey("o1", 1), std::make_shared<FakeDescriptorConnection>(1),
        pool->AcquireSlotForNewOpen(), nullptr, now, 0, retire);
  }
  {
    BidiStreamLease l2 = pool->MakeLease(
        MakeKey("o2", 1), std::make_shared<FakeDescriptorConnection>(2),
        pool->AcquireSlotForNewOpen(), nullptr, now, 0, retire);
  }
  ASSERT_THAT(budget->in_use(), Eq(2U));

  BidiStreamBudgetLease stolen = pool->AcquireSlotForNewOpen();
  EXPECT_TRUE(stolen.active());
  EXPECT_THAT(budget->in_use(), Eq(2U));
  EXPECT_THAT(pool->Stats().evict_lru, Eq(1));
  ASSERT_THAT(retired_ids.size(), Eq(1U));
  EXPECT_THAT(retired_ids[0], Eq(1));
  EXPECT_THAT(pool->TryCheckout(MakeKey("o1", 1)), Eq(std::nullopt));
  EXPECT_TRUE(pool->TryCheckout(MakeKey("o2", 1)).has_value());

  stolen.Release();
  pool->Shutdown();
}

/// @test Verify write invalidation retires parked streams for the object and
/// prevents in-flight streams observed before the write from parking.
TEST(BidiStreamPoolTest, WriteInvalidationRetiresParkedAndRejectsInFlight) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  BidiCacheKey const k_target = MakeKey("target.parquet", 1);
  BidiCacheKey const k_other = MakeKey("other.parquet", 1);
  std::uint64_t const pre_write_epoch =
      pool->ObserveEpoch("projects/_/buckets/test-bucket", "target.parquet");

  {
    BidiStreamLease parked_target = pool->MakeLease(
        k_target, std::make_shared<FakeDescriptorConnection>(1),
        pool->AcquireSlotForNewOpen(), nullptr, now, pre_write_epoch, {});
    BidiStreamLease parked_other =
        pool->MakeLease(k_other, std::make_shared<FakeDescriptorConnection>(2),
                        pool->AcquireSlotForNewOpen(), nullptr, now, 0, {});
  }
  BidiStreamLease inflight_target = pool->MakeLease(
      k_target, std::make_shared<FakeDescriptorConnection>(3),
      pool->AcquireSlotForNewOpen(), nullptr, now, pre_write_epoch, {});

  pool->InvalidateObject("projects/_/buckets/test-bucket", "target.parquet");
  EXPECT_THAT(pool->TryCheckout(k_target), Eq(std::nullopt));
  EXPECT_TRUE(pool->TryCheckout(k_other).has_value());

  inflight_target.Release();
  EXPECT_THAT(pool->TryCheckout(k_target), Eq(std::nullopt));
  EXPECT_THAT(pool->Stats().evict_invalidated, Eq(2));
  pool->Shutdown();
}

/// @test Verify per-object cap evicts oldest stream for the same key and
/// closed descriptors are evicted on checkout and sweep.
TEST(BidiStreamPoolTest, PerObjectCapAndClosedDescriptorEviction) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  std::chrono::steady_clock::time_point const now(std::chrono::seconds(10));
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(4);
  std::shared_ptr<BidiStreamPool> const pool =
      BidiStreamPool::Create(MakeDefaultConfig(), budget,
                             CompletionQueue(mock_cq), [&]() { return now; });

  BidiCacheKey const key = MakeKey("cap.parquet", 1);
  auto d1 = std::make_shared<FakeDescriptorConnection>(1);
  auto d2 = std::make_shared<FakeDescriptorConnection>(2);
  auto d3 = std::make_shared<FakeDescriptorConnection>(3);
  {
    BidiStreamLease l1 = pool->MakeLease(key, d1, pool->AcquireSlotForNewOpen(),
                                         nullptr, now, 0, {});
  }
  {
    BidiStreamLease l2 = pool->MakeLease(key, d2, pool->AcquireSlotForNewOpen(),
                                         nullptr, now, 0, {});
  }
  {
    BidiStreamLease l3 = pool->MakeLease(key, d3, pool->AcquireSlotForNewOpen(),
                                         nullptr, now, 0, {});
  }
  EXPECT_THAT(pool->Stats().evict_per_object, Eq(1));
  EXPECT_THAT(pool->Stats().idle_now, Eq(2U));

  d3->set_open(false);
  std::optional<BidiStreamLease> hit = pool->TryCheckout(key);
  ASSERT_TRUE(hit.has_value());
  EXPECT_THAT(
      std::static_pointer_cast<FakeDescriptorConnection>(hit->descriptor())
          ->id(),
      Eq(2));
  EXPECT_THAT(pool->Stats().evict_closed, Eq(1));

  hit->Release();
  d2->set_open(false);
  pool->SweepExpired();
  EXPECT_THAT(pool->Stats().idle_now, Eq(0U));
  EXPECT_THAT(pool->Stats().evict_closed, Eq(2));
  pool->Shutdown();
}

/// @test Verify concurrent checkout, park, steal, invalidation, and sweep
/// preserve budget accounting and zero leaks.
TEST(BidiStreamPoolTest, ConcurrentStressPreservesBudgetInvariants) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer).WillRepeatedly([]() {
    return promise<StatusOr<std::chrono::system_clock::time_point>>{}
        .get_future();
  });

  constexpr std::size_t kCap = 8;
  std::shared_ptr<BidiStreamBudget> const budget =
      BidiStreamBudget::Create(kCap);
  BidiStreamPool::Config cfg = MakeDefaultConfig();
  cfg.max_streams = kCap;
  cfg.max_per_object = 4;
  std::shared_ptr<BidiStreamPool> const pool = BidiStreamPool::Create(
      cfg, budget, CompletionQueue(mock_cq), &std::chrono::steady_clock::now);

  std::vector<std::thread> workers;
  workers.reserve(4);
  for (int t = 0; t < 4; ++t) {
    workers.emplace_back([&, t]() {
      for (int i = 0; i < 150; ++i) {
        std::string const obj = "obj-" + std::to_string((t + i) % 6);
        BidiCacheKey const key = MakeKey(obj, 1);
        std::optional<BidiStreamLease> hit = pool->TryCheckout(key);
        if (!hit.has_value()) {
          std::uint64_t const epoch = pool->ObserveEpoch(key.bucket, obj);
          BidiStreamBudgetLease slot = pool->AcquireSlotForNewOpen();
          if (slot.active()) {
            BidiStreamLease lease = pool->MakeLease(
                key, std::make_shared<FakeDescriptorConnection>(i),
                std::move(slot), nullptr, std::chrono::steady_clock::now(),
                epoch, {});
            if (i % 7 == 0) lease.MarkDirty();
          }
        }
        if (i % 13 == 0) pool->InvalidateObject("test-bucket", obj);
        if (i % 29 == 0) pool->SweepExpired();
      }
    });
  }
  for (std::thread& w : workers) w.join();

  EXPECT_THAT(budget->in_use(), Le(kCap));
  pool->Shutdown();
  EXPECT_THAT(pool->Stats().idle_now, Eq(0U));
  EXPECT_THAT(budget->in_use(), Eq(0U));
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
