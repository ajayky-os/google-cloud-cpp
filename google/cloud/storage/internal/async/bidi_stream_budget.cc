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
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

BidiStreamBudgetLease::BidiStreamBudgetLease(
    std::weak_ptr<BidiStreamBudget> budget)
    : budget_(std::move(budget)), active_(true) {}

BidiStreamBudgetLease::~BidiStreamBudgetLease() { Release(); }

BidiStreamBudgetLease::BidiStreamBudgetLease(
    BidiStreamBudgetLease&& other) noexcept
    : budget_(std::move(other.budget_)), active_(other.active_) {
  other.active_ = false;
}

BidiStreamBudgetLease& BidiStreamBudgetLease::operator=(
    BidiStreamBudgetLease&& other) noexcept {
  if (this == &other) return *this;
  Release();
  budget_ = std::move(other.budget_);
  active_ = other.active_;
  other.active_ = false;
  return *this;
}

void BidiStreamBudgetLease::Release() noexcept {
  if (!active_) return;
  active_ = false;
  std::shared_ptr<BidiStreamBudget> budget = budget_.lock();
  budget_.reset();
  if (budget) budget->ReleaseSlot();
}

std::shared_ptr<BidiStreamBudget> BidiStreamBudget::Create(
    std::size_t max_streams) {
  return std::make_shared<BidiStreamBudget>(PrivateTag{}, max_streams);
}

BidiStreamBudget::BidiStreamBudget(PrivateTag, std::size_t max_streams)
    : max_streams_(max_streams) {}

std::size_t BidiStreamBudget::available() const noexcept {
  std::size_t const used = in_use_.load(std::memory_order_acquire);
  return used >= max_streams_ ? 0 : max_streams_ - used;
}

BidiStreamBudgetLease BidiStreamBudget::TryAcquire() {
  if (max_streams_ == 0) return BidiStreamBudgetLease{};
  std::size_t current = in_use_.load(std::memory_order_acquire);
  while (current < max_streams_) {
    if (in_use_.compare_exchange_weak(current, current + 1,
                                      std::memory_order_acq_rel,
                                      std::memory_order_acquire)) {
      return BidiStreamBudgetLease(weak_from_this());
    }
  }
  return BidiStreamBudgetLease{};
}

BidiStreamBudgetLease BidiStreamBudget::AcquireOrSteal(
    std::function<BidiStreamBudgetLease()> const& steal_one) {
  if (max_streams_ == 0) return BidiStreamBudgetLease{};
  BidiStreamBudgetLease lease = TryAcquire();
  if (lease || !steal_one) return lease;
  BidiStreamBudgetLease stolen = steal_one();
  if (stolen && OwnsLease(stolen)) return stolen;
  // Release any foreign lease before attempting one final non-evicting retry
  // in case another caller freed a slot while `steal_one` ran.
  stolen.Release();
  return TryAcquire();
}

bool BidiStreamBudget::OwnsLease(
    BidiStreamBudgetLease const& lease) const noexcept {
  std::weak_ptr<BidiStreamBudget const> const self = weak_from_this();
  return !lease.budget_.owner_before(self) && !self.owner_before(lease.budget_);
}

void BidiStreamBudget::ReleaseSlot() noexcept {
  in_use_.fetch_sub(1, std::memory_order_acq_rel);
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
