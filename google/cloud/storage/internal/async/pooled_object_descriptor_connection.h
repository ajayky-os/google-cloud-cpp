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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_POOLED_OBJECT_DESCRIPTOR_CONNECTION_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_POOLED_OBJECT_DESCRIPTOR_CONNECTION_H

#include "google/cloud/storage/async/object_descriptor_connection.h"
#include "google/cloud/storage/internal/async/bidi_stream_pool.h"
#include "google/cloud/version.h"
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * RAII decorator implementing `storage::ObjectDescriptorConnection` around an
 * exclusively leased descriptor from `BidiStreamPool`.
 *
 * Tracks active `AsyncReaderConnection` instances created via `Read()`. If the
 * descriptor is destroyed while any reader is still alive, or if any reader
 * observes a cancellation or non-OK terminal status, the underlying
 * `BidiStreamLease` is marked dirty so the descriptor is retired rather than
 * returned to the pool while in use or unhealthy.
 */
class PooledObjectDescriptorConnection
    : public storage::ObjectDescriptorConnection {
 public:
  explicit PooledObjectDescriptorConnection(BidiStreamLease lease);
  ~PooledObjectDescriptorConnection() override;

  Options options() const override;
  std::optional<google::storage::v2::Object> metadata() const override;
  std::unique_ptr<storage::AsyncReaderConnection> Read(ReadParams p) override;
  void MakeSubsequentStream() override;
  bool IsOpen() const override;

 private:
  struct ReaderState {
    std::atomic<std::int64_t> active_reads{0};
    std::atomic<bool> saw_error{false};
  };

  BidiStreamLease lease_;
  std::shared_ptr<ReaderState> reader_state_;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_POOLED_OBJECT_DESCRIPTOR_CONNECTION_H
