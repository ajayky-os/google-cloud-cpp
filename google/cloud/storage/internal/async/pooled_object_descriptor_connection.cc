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

#include "google/cloud/storage/internal/async/pooled_object_descriptor_connection.h"
#include <utility>
#include <variant>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

class LeaseTrackedReaderConnection : public storage::AsyncReaderConnection {
 public:
  LeaseTrackedReaderConnection(
      std::unique_ptr<storage::AsyncReaderConnection> child,
      std::shared_ptr<std::atomic<std::int64_t>> active_reads,
      std::shared_ptr<std::atomic<bool>> unclean)
      : child_(std::move(child)),
        active_reads_(std::move(active_reads)),
        unclean_(std::move(unclean)),
        finished_cleanly_(std::make_shared<std::atomic<bool>>(false)) {
    active_reads_->fetch_add(1, std::memory_order_acq_rel);
  }

  ~LeaseTrackedReaderConnection() override {
    // If the reader is destroyed before observing an OK terminal `Status`, an
    // active `ReadRange` may still be streaming on the underlying bidi stream.
    // Mark the lease unclean before decrementing `active_reads_` so the pool
    // retires the descriptor instead of handing a busy stream to another
    // caller.
    if (!finished_cleanly_->load(std::memory_order_acquire)) {
      unclean_->store(true, std::memory_order_release);
    }
    child_.reset();
    active_reads_->fetch_sub(1, std::memory_order_acq_rel);
  }

  void Cancel() override {
    // Do not eagerly mark the lease unclean here. `AsyncReader::~AsyncReader()`
    // calls `Cancel()` followed by `Discard()` whenever a caller destroys the
    // reader after reading all requested bytes without issuing the final EOF
    // `Read()` call. If the underlying `ReadRange` had already finished OK,
    // `child_->Cancel()` is a no-op and `Discard()` observes `Status{}` (OK),
    // setting `finished_cleanly_ = true`. If the read was genuinely aborted
    // mid-stream, `child_->Cancel()` completes it with `CANCELLED` (setting
    // `unclean_ = true`), or destruction sees `!finished_cleanly_`.
    child_->Cancel();
  }

  future<ReadResponse> Read() override {
    std::shared_ptr<std::atomic<bool>> unclean = unclean_;
    std::shared_ptr<std::atomic<bool>> finished_cleanly = finished_cleanly_;
    return child_->Read().then([unclean = std::move(unclean),
                                finished_cleanly = std::move(finished_cleanly)](
                                   future<ReadResponse> f) {
      ReadResponse response = f.get();
      if (auto const* status = std::get_if<Status>(&response)) {
        if (status->ok()) {
          finished_cleanly->store(true, std::memory_order_release);
        } else {
          unclean->store(true, std::memory_order_release);
        }
      }
      return response;
    });
  }

  RpcMetadata GetRequestMetadata() override {
    return child_->GetRequestMetadata();
  }

 private:
  std::unique_ptr<storage::AsyncReaderConnection> child_;
  std::shared_ptr<std::atomic<std::int64_t>> active_reads_;
  std::shared_ptr<std::atomic<bool>> unclean_;
  std::shared_ptr<std::atomic<bool>> finished_cleanly_;
};

}  // namespace

PooledObjectDescriptorConnection::PooledObjectDescriptorConnection(
    BidiStreamLease lease)
    : lease_(std::move(lease)),
      reader_state_(std::make_shared<ReaderState>()) {}

PooledObjectDescriptorConnection::~PooledObjectDescriptorConnection() {
  if (reader_state_->active_reads.load(std::memory_order_acquire) > 0 ||
      reader_state_->saw_error.load(std::memory_order_acquire)) {
    lease_.MarkDirty();
  }
  lease_.Release();
}

Options PooledObjectDescriptorConnection::options() const {
  return lease_.descriptor()->options();
}

std::optional<google::storage::v2::Object>
PooledObjectDescriptorConnection::metadata() const {
  return lease_.descriptor()->metadata();
}

std::unique_ptr<storage::AsyncReaderConnection>
PooledObjectDescriptorConnection::Read(ReadParams p) {
  std::unique_ptr<storage::AsyncReaderConnection> reader =
      lease_.descriptor()->Read(p);
  if (!reader) return nullptr;
  auto active_reads = std::shared_ptr<std::atomic<std::int64_t>>(
      reader_state_, &reader_state_->active_reads);
  auto unclean = std::shared_ptr<std::atomic<bool>>(reader_state_,
                                                    &reader_state_->saw_error);
  return std::make_unique<LeaseTrackedReaderConnection>(
      std::move(reader), std::move(active_reads), std::move(unclean));
}

void PooledObjectDescriptorConnection::MakeSubsequentStream() {
  // Adding extra streams breaks the 1:1 stream-to-budget accounting; retire
  // this descriptor on release rather than parking multiple streams under one
  // budget slot.
  lease_.MarkDirty();
  lease_.descriptor()->MakeSubsequentStream();
}

bool PooledObjectDescriptorConnection::IsOpen() const {
  return lease_.descriptor()->IsOpen();
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
