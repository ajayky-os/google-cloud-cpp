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

#include "google/cloud/storage/internal/async/bidi_stream_budget.h"
#include <gmock/gmock.h>
#include <atomic>
#include <cstddef>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::testing::Eq;
using ::testing::Le;

/// @test Verify zero-capacity budget rejects all acquisitions and does not
/// invoke steal_one.
TEST(BidiStreamBudgetTest, ZeroCapacityRejectsAcquireAndSkipsSteal) {
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(0);
  EXPECT_THAT(budget->max_streams(), Eq(0U));
  EXPECT_THAT(budget->in_use(), Eq(0U));
  EXPECT_THAT(budget->available(), Eq(0U));

  BidiStreamBudgetLease const lease = budget->TryAcquire();
  EXPECT_FALSE(lease.active());
  EXPECT_FALSE(static_cast<bool>(lease));

  std::size_t steal_calls = 0;
  BidiStreamBudgetLease const stolen = budget->AcquireOrSteal([&]() {
    ++steal_calls;
    return BidiStreamBudgetLease{};
  });
  EXPECT_FALSE(stolen.active());
  EXPECT_THAT(steal_calls, Eq(0U));
}

/// @test Verify RAII lease acquisition, capacity limit, move semantics, and
/// idempotent release.
TEST(BidiStreamBudgetTest, AcquireMoveAndRelease) {
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(2);

  BidiStreamBudgetLease lease1 = budget->TryAcquire();
  ASSERT_TRUE(lease1.active());
  EXPECT_THAT(budget->in_use(), Eq(1U));
  EXPECT_THAT(budget->available(), Eq(1U));

  BidiStreamBudgetLease lease2 = budget->TryAcquire();
  ASSERT_TRUE(lease2.active());
  EXPECT_THAT(budget->in_use(), Eq(2U));
  EXPECT_THAT(budget->available(), Eq(0U));

  BidiStreamBudgetLease const lease3 = budget->TryAcquire();
  EXPECT_FALSE(lease3.active());

  // Move constructor transfers ownership without double-releasing.
  BidiStreamBudgetLease moved_lease = std::move(lease1);
  // Verifying moved-from state is explicitly under test.
  EXPECT_FALSE(lease1.active());  // NOLINT(bugprone-use-after-move)
  EXPECT_TRUE(moved_lease.active());
  EXPECT_THAT(budget->in_use(), Eq(2U));

  // Move assignment releases the previous slot first.
  moved_lease = std::move(lease2);
  // Verifying moved-from state is explicitly under test.
  EXPECT_FALSE(lease2.active());  // NOLINT(bugprone-use-after-move)
  EXPECT_TRUE(moved_lease.active());
  EXPECT_THAT(budget->in_use(), Eq(1U));

  // Idempotent explicit release.
  moved_lease.Release();
  moved_lease.Release();
  EXPECT_FALSE(moved_lease.active());
  EXPECT_THAT(budget->in_use(), Eq(0U));
  EXPECT_THAT(budget->available(), Eq(2U));
}

/// @test Verify a lease destroyed after the budget is gone does not crash or
/// access freed memory.
TEST(BidiStreamBudgetTest, LeaseOutlivesBudgetSafely) {
  BidiStreamBudgetLease lease;
  {
    std::shared_ptr<BidiStreamBudget> const budget =
        BidiStreamBudget::Create(1);
    lease = budget->TryAcquire();
    ASSERT_TRUE(lease.active());
  }
  lease.Release();
  EXPECT_FALSE(lease.active());
}

/// @test Verify AcquireOrSteal transfers an evicted slot's lease directly
/// without releasing and reacquiring, rejects foreign leases, and handles empty
/// callbacks.
TEST(BidiStreamBudgetTest, AcquireOrStealTransfersLeaseAndRejectsForeign) {
  std::shared_ptr<BidiStreamBudget> const budget = BidiStreamBudget::Create(1);
  BidiStreamBudgetLease parked = budget->TryAcquire();
  ASSERT_TRUE(parked.active());

  std::size_t steal_calls = 0;
  BidiStreamBudgetLease acquired = budget->AcquireOrSteal([&]() {
    ++steal_calls;
    return std::move(parked);
  });
  EXPECT_TRUE(acquired.active());
  EXPECT_FALSE(parked.active());  // NOLINT(bugprone-use-after-move)
  EXPECT_THAT(steal_calls, Eq(1U));
  EXPECT_THAT(budget->in_use(), Eq(1U));

  // A lease belonging to a different budget is rejected and released safely.
  std::shared_ptr<BidiStreamBudget> const foreign_budget =
      BidiStreamBudget::Create(1);
  BidiStreamBudgetLease const rejected =
      budget->AcquireOrSteal([&]() { return foreign_budget->TryAcquire(); });
  EXPECT_FALSE(rejected.active());
  EXPECT_THAT(foreign_budget->in_use(), Eq(0U));
  EXPECT_THAT(budget->in_use(), Eq(1U));

  // Empty callback behaves like TryAcquire().
  BidiStreamBudgetLease const denied = budget->AcquireOrSteal({});
  EXPECT_FALSE(denied.active());
}

/// @test Verify concurrent acquire/release across threads never exceeds
/// max_streams and returns in_use to zero on completion.
TEST(BidiStreamBudgetTest, ConcurrentStressNeverExceedsCap) {
  constexpr std::size_t kCap = 8;
  constexpr std::size_t kThreads = 8;
  constexpr std::size_t kIterations = 500;

  std::shared_ptr<BidiStreamBudget> const budget =
      BidiStreamBudget::Create(kCap);
  std::atomic<std::size_t> max_observed{0};

  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (std::size_t t = 0; t < kThreads; ++t) {
    workers.emplace_back([&]() {
      for (std::size_t i = 0; i < kIterations; ++i) {
        BidiStreamBudgetLease const lease = budget->TryAcquire();
        if (!lease) continue;
        std::size_t const cur = budget->in_use();
        std::size_t prev = max_observed.load(std::memory_order_relaxed);
        while (cur > prev && !max_observed.compare_exchange_weak(
                                 prev, cur, std::memory_order_relaxed)) {
        }
      }
    });
  }
  for (std::thread& w : workers) w.join();

  EXPECT_THAT(max_observed.load(), Le(kCap));
  EXPECT_THAT(budget->in_use(), Eq(0U));
  EXPECT_THAT(budget->available(), Eq(kCap));
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
