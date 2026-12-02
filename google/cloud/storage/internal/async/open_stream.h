// Copyright 2024 Google LLC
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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_OPEN_STREAM_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_OPEN_STREAM_H

#include "google/cloud/async_streaming_read_write_rpc.h"
#include "google/cloud/completion_queue.h"
#include "google/cloud/future.h"
#include "google/cloud/internal/async_read_write_stream_timeout.h"
#include "google/cloud/status.h"
#include "google/cloud/status_or.h"
#include "google/cloud/version.h"
#include "google/storage/v2/storage.pb.h"
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * An open bidi streaming read RPC.
 *
 * gRPC imposes a number of restrictions on how to close bidi streaming RPCs.
 * This class automates most of these restrictions. In particular, it waits
 * (using background threads) until all pending `Read()` and `Write()` calls
 * complete before trying to `Finish()` and then delete the stream.
 *
 * gRPC will assert if one deletes a streaming read-write RPC before waiting for
 * the result of `Finish()` calls. It will also assert if one calls `Finish()`
 * while there are pending `Read()` or `Write()` calls.
 *
 * This class tracks what operations, if any, are pending. On cancel, it waits
 * until all pending operations complete, then calls `Finish()` and then deletes
 * the streaming RPC (and itself).
 *
 * One may wonder if this class should be a reusable feature in the common
 * libraries. That may be, but there are not enough use-cases to determine how
 * a generalized version would look like. And in other cases (e.g.
 * `AsyncWriterConnectionImpl`) the usage was restricted in ways that did not
 * require this helper class.
 */
class OpenStream : public std::enable_shared_from_this<OpenStream> {
 public:
  using StreamingRpc = google::cloud::AsyncStreamingReadWriteRpc<
      google::storage::v2::BidiReadObjectRequest,
      google::storage::v2::BidiReadObjectResponse>;
  using ReadType = std::optional<google::storage::v2::BidiReadObjectResponse>;

  explicit OpenStream(
      std::unique_ptr<StreamingRpc> rpc,
      std::shared_ptr<google::cloud::internal::AsyncStreamReadActivityState>
          activity = {});

  void Cancel();
  void CloseGracefully(
      CompletionQueue& cq,
      std::chrono::milliseconds timeout = std::chrono::milliseconds(1000),
      std::shared_ptr<std::atomic<std::int64_t>> timeout_cancels_counter = {});
  void SetReadActive(bool active);
  future<bool> Start();
  future<bool> Write(google::storage::v2::BidiReadObjectRequest const& request);
  future<bool> WritesDone();
  future<ReadType> Read();
  future<Status> Finish();

 private:
  void OnStart();
  void OnWrite();
  void OnRead();
  void MaybeFinishLocked(std::unique_lock<std::mutex> lk);
  void LaunchFinish(std::shared_ptr<promise<Status>> deferred_promise);
  void DrainReadLoop();

  std::mutex state_mu_;
  bool cancel_ = false;
  bool closing_gracefully_ = false;
  bool writes_done_completed_ = false;
  bool finish_requested_ = false;
  bool pending_start_ = false;
  bool pending_read_ = false;
  bool pending_write_ = false;
  bool finish_issued_ = false;
  std::shared_ptr<promise<Status>> deferred_finish_promise_;
  std::shared_ptr<OpenStream> graceful_keepalive_;
  future<void> graceful_timer_;
  std::unique_ptr<StreamingRpc> rpc_;
  std::shared_ptr<google::cloud::internal::AsyncStreamReadActivityState>
      activity_;
};

struct OpenStreamTimings {
  std::int64_t start_ns = 0;
  std::int64_t write_ns = 0;
  std::int64_t reply_ns = 0;
  bool wire_rpc_issued = true;
  int cache_outcome = 0;
  std::int64_t cache_lookup_ns = 0;
  std::string peer;
  std::uint64_t stream_uid = 0;
  std::int64_t stream_age_ms = 0;
  std::int64_t stream_idle_ms = 0;
  std::int64_t stream_reuse_count = 0;
  std::int64_t stream_bytes_before = 0;
  std::int64_t channel_age_at_open_ms = 0;
  bool forced_reopen = false;
  std::string avoided_peer;
};

struct OpenStreamResult {
  std::shared_ptr<OpenStream> stream;
  google::storage::v2::BidiReadObjectResponse first_response;
  OpenStreamTimings timings = {};
  google::storage::v2::BidiReadObjectSpec resolved_spec = {};
};

using OpenStreamFactory = std::function<future<StatusOr<OpenStreamResult>>(
    google::storage::v2::BidiReadObjectRequest)>;

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_OPEN_STREAM_H
