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

#include "google/cloud/mocks/mock_async_streaming_read_write_rpc.h"
#include "google/cloud/storage/async/object_descriptor.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/connection_impl.h"
#include "google/cloud/storage/internal/async/default_options.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/storage/testing/mock_storage_stub.h"
#include "google/cloud/credentials.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/testing_util/mock_completion_queue_impl.h"
#include "google/cloud/testing_util/status_matchers.h"
#include <gmock/gmock.h>
#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::google::cloud::storage::testing::MockStorageStub;
using ::google::cloud::testing_util::IsOk;
using ::google::cloud::testing_util::MockCompletionQueueImpl;
using ::google::cloud::testing_util::StatusIs;
using ::testing::Eq;
using ::testing::NiceMock;
using ::testing::StrEq;

using BidiReadStream = google::cloud::AsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;
using MockStream = google::cloud::mocks::MockAsyncStreamingReadWriteRpc<
    google::storage::v2::BidiReadObjectRequest,
    google::storage::v2::BidiReadObjectResponse>;

Options MakeBaseTestOptions(Options extra) {
  Options opts = internal::MergeOptions(
      std::move(extra),
      Options{}
          .set<GrpcNumChannelsOption>(1)
          .set<storage::DownloadStallTimeoutOption>(std::chrono::seconds(0))
          .set<storage::EnableMultiStreamOptimizationOption>(false)
          .set<storage::AsyncRetryPolicyOption>(
              storage::LimitedErrorCountAsyncRetryPolicy(0).clone())
          .set<storage::BackoffPolicyOption>(
              storage::ExponentialBackoffPolicy(std::chrono::milliseconds(1),
                                                std::chrono::milliseconds(1), 2)
                  .clone()));
  return DefaultOptionsAsync(std::move(opts));
}

google::storage::v2::BidiReadObjectSpec MakeSpec(std::string object,
                                                 std::int64_t generation) {
  google::storage::v2::BidiReadObjectSpec spec;
  spec.set_bucket("projects/_/buckets/test-bucket");
  spec.set_object(std::move(object));
  spec.set_generation(generation);
  return spec;
}

google::storage::v2::BidiReadObjectResponse MakeInitialResponse(
    std::string object, std::int64_t generation, std::string handle_bytes,
    bool include_metadata, bool finalized) {
  google::storage::v2::BidiReadObjectResponse response;
  if (!handle_bytes.empty()) {
    response.mutable_read_handle()->set_handle(std::move(handle_bytes));
  }
  if (include_metadata) {
    google::storage::v2::Object* meta = response.mutable_metadata();
    meta->set_bucket("projects/_/buckets/test-bucket");
    meta->set_name(std::move(object));
    meta->set_generation(generation);
    meta->set_size(4096);
    (*meta->mutable_metadata())["owner"] = "analytics";
    if (finalized) {
      // 2026-01-01T00:00:00Z (date -u +%s --date=2026-01-01T00:00:00Z)
      meta->mutable_finalize_time()->set_seconds(1767225600);
    }
  }
  return response;
}

std::shared_ptr<MockCompletionQueueImpl> MakePoolMockCq(
    std::atomic<int>* zero_timer_hops) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  EXPECT_CALL(*mock_cq, MakeRelativeTimer)
      .WillRepeatedly([zero_timer_hops](std::chrono::nanoseconds d) {
        if (d == std::chrono::nanoseconds(0)) {
          if (zero_timer_hops != nullptr) ++(*zero_timer_hops);
          return make_ready_future(
              StatusOr<std::chrono::system_clock::time_point>(
                  std::chrono::system_clock::now()));
        }
        return promise<StatusOr<std::chrono::system_clock::time_point>>{}
            .get_future();
      });
  return mock_cq;
}

std::unique_ptr<BidiReadStream> MakeIdleMockStream(
    google::storage::v2::BidiReadObjectResponse first_response,
    std::vector<google::storage::v2::BidiReadObjectRequest>* captured_writes,
    std::shared_ptr<
        promise<std::optional<google::storage::v2::BidiReadObjectResponse>>>*
        out_idle_read_promise) {
  auto stream = std::make_unique<NiceMock<MockStream>>();
  auto read_promise = std::make_shared<
      promise<std::optional<google::storage::v2::BidiReadObjectResponse>>>();
  if (out_idle_read_promise != nullptr) *out_idle_read_promise = read_promise;

  EXPECT_CALL(*stream, Start).WillOnce([]() {
    return make_ready_future(true);
  });
  EXPECT_CALL(*stream, Write)
      .WillRepeatedly([captured_writes](
                          google::storage::v2::BidiReadObjectRequest const& req,
                          grpc::WriteOptions) {
        if (captured_writes != nullptr) captured_writes->push_back(req);
        return make_ready_future(true);
      });
  EXPECT_CALL(*stream, Read)
      .WillOnce([first = std::move(first_response)]() mutable {
        return make_ready_future(std::make_optional(std::move(first)));
      })
      .WillRepeatedly([read_promise]() { return read_promise->get_future(); });
  EXPECT_CALL(*stream, Cancel).WillRepeatedly([read_promise]() {
    read_promise->set_value(std::nullopt);
  });
  EXPECT_CALL(*stream, Finish).WillRepeatedly([]() {
    return make_ready_future(Status{});
  });
  return stream;
}

/// @test Verify caching is disabled by default and issues a wire open on every
/// Open() call.
TEST(ConnectionImplBidiPoolTest, DisabledByDefaultIssuesWireOpenEveryTime) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("obj.parquet", 7, "", true, true), nullptr,
            nullptr);
      });

  Options const opts = MakeBaseTestOptions(Options{});
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
  }
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d2, IsOk());
  }
  EXPECT_THAT(wire_opens.load(), Eq(2));
}

/// @test Verify Tier-B warm pooling reuses an idle descriptor via a 0-ns CQ
/// timer hop (1 wire RPC total) while keeping concurrent opens exclusive.
TEST(ConnectionImplBidiPoolTest, TierBWarmReuseViaCqHopAndExclusiveCheckout) {
  std::atomic<int> zero_timer_hops{0};
  auto mock_cq = MakePoolMockCq(&zero_timer_hops);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("obj.parquet", 7, "", true, true), nullptr,
            nullptr);
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  pool_cfg.max_per_object = 2;
  Options const opts = MakeBaseTestOptions(
      Options{}.set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
  }
  EXPECT_THAT(wire_opens.load(), Eq(1));

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d2, IsOk());
    EXPECT_THAT(zero_timer_hops.load(), Eq(1));

    // Concurrent open while d2 is checked out must open a second stream.
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d3 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d3, IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(2));
  }

  // Next 2 concurrent opens reuse both parked streams with 0 new wire RPCs.
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d4 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d5 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d4, IsOk());
    ASSERT_THAT(d5, IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(2));
    EXPECT_THAT(zero_timer_hops.load(), Eq(3));
  }
}

/// @test Verify an abandoned reader destroyed before EOF (without Cancel) marks
/// the lease dirty so a busy stream is never parked back into the pool.
TEST(ConnectionImplBidiPoolTest, AbandonedReaderBeforeEofIsNotPooled) {
  auto mock_cq = MakePoolMockCq(nullptr);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("obj.parquet", 7, "", true, true), nullptr,
            nullptr);
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  Options const opts = MakeBaseTestOptions(
      Options{}.set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
    {
      // Start a range read and destroy the reader BEFORE EOF (no Cancel()).
      std::unique_ptr<storage::AsyncReaderConnection> reader =
          (*d1)->Read({0, 1024});
      ASSERT_NE(reader, nullptr);
    }
  }
  // Next open must NOT reuse the dirty descriptor -> 2nd wire open.
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("obj.parquet", 7), opts}).get();
    ASSERT_THAT(d2, IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(2));
  }
}

/// @test Verify destroying an `AsyncReader` right after receiving exact
/// requested bytes (without an extra EOF `Read()` call, as in Velox) still
/// returns the clean descriptor to `BidiStreamPool`, whereas destroying it
/// mid-stream retires the descriptor.
TEST(ConnectionImplBidiPoolTest,
     ExactLengthAsyncReaderEarlyExitPoolsWhileMidStreamCancelRetires) {
  auto run_case = [](std::string chunk_bytes, bool range_end,
                     int expected_wire_opens, int expected_hops) {
    std::atomic<int> zero_timer_hops{0};
    auto mock_cq = MakePoolMockCq(&zero_timer_hops);
    auto stub = std::make_shared<NiceMock<MockStorageStub>>();
    std::atomic<int> wire_opens{0};

    EXPECT_CALL(*stub, AsyncBidiReadObject)
        .WillRepeatedly([&](CompletionQueue const&,
                            std::shared_ptr<grpc::ClientContext>,
                            google::cloud::internal::ImmutableOptions const&) {
          ++wire_opens;
          auto stream = std::make_unique<NiceMock<MockStream>>();
          auto pending_read = std::make_shared<std::optional<promise<
              std::optional<google::storage::v2::BidiReadObjectResponse>>>>();

          EXPECT_CALL(*stream, Start).WillOnce([]() {
            return make_ready_future(true);
          });
          EXPECT_CALL(*stream, Write)
              .WillRepeatedly(
                  [pending_read, chunk_bytes, range_end](
                      google::storage::v2::BidiReadObjectRequest const& req,
                      grpc::WriteOptions) {
                    if (req.read_ranges_size() > 0 &&
                        pending_read->has_value()) {
                      google::storage::v2::BidiReadObjectResponse resp;
                      auto* data = resp.add_object_data_ranges();
                      data->mutable_read_range()->set_read_id(
                          req.read_ranges(0).read_id());
                      data->mutable_read_range()->set_read_offset(
                          req.read_ranges(0).read_offset());
                      data->mutable_checksummed_data()->set_content(
                          chunk_bytes);
                      data->set_range_end(range_end);
                      auto p = std::move(**pending_read);
                      pending_read->reset();
                      p.set_value(std::make_optional(std::move(resp)));
                    }
                    return make_ready_future(true);
                  });
          EXPECT_CALL(*stream, Read)
              .WillOnce([]() {
                return make_ready_future(std::make_optional(
                    MakeInitialResponse("velox.parquet", 7, "", true, true)));
              })
              .WillRepeatedly([pending_read]() {
                pending_read->emplace();
                return (*pending_read)->get_future();
              });
          EXPECT_CALL(*stream, Cancel).WillRepeatedly([pending_read]() {
            if (pending_read->has_value()) {
              auto p = std::move(**pending_read);
              pending_read->reset();
              p.set_value(std::nullopt);
            }
          });
          EXPECT_CALL(*stream, Finish).WillRepeatedly([]() {
            return make_ready_future(Status{});
          });
          return stream;
        });

    storage_experimental::BidiStreamPoolConfig pool_cfg;
    pool_cfg.max_streams = 4;
    Options const opts = MakeBaseTestOptions(
        Options{}
            .set<storage_experimental::BidiStreamPoolOption>(pool_cfg)
            .set<storage::DownloadChecksumValidationOption>(
                storage::ChecksumAlgorithm::kNone));
    std::shared_ptr<storage::AsyncConnection> conn =
        MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

    {
      StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
          conn->Open({MakeSpec("velox.parquet", 7), opts}).get();
      ASSERT_THAT(d1, IsOk());
      storage::ObjectDescriptor desc(std::move(*d1));
      auto [reader, token] = desc.Read(0, 4);
      auto r = reader.Read(std::move(token)).get();
      ASSERT_THAT(r, IsOk());
      EXPECT_THAT(r->first.size(), Eq(chunk_bytes.size()));
      // Destroy `reader` and `desc` without calling `Read(r->second)` for EOF.
      EXPECT_TRUE(r->second.valid());
    }
    EXPECT_THAT(wire_opens.load(), Eq(1));

    {
      StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
          conn->Open({MakeSpec("velox.parquet", 7), opts}).get();
      ASSERT_THAT(d2, IsOk());
      EXPECT_THAT(wire_opens.load(), Eq(expected_wire_opens));
      EXPECT_THAT(zero_timer_hops.load(), Eq(expected_hops));
    }
  };

  // Exact-length completed range (range_end=true) -> cleanly pooled & reused.
  run_case("abcd", /*range_end=*/true, /*expected_wire_opens=*/1,
           /*expected_hops=*/1);
  // Mid-stream abandoned range (2 of 4 bytes, range_end=false) -> retired.
  run_case("ab", /*range_end=*/false, /*expected_wire_opens=*/2,
           /*expected_hops=*/0);
}

/// @test Verify an idle parked descriptor whose underlying stream is closed by
/// the server with Status{} suppresses background auto-resume and is evicted.
TEST(ConnectionImplBidiPoolTest, ParkedDescriptorSuppressesIdleAutoResume) {
  auto mock_cq = MakePoolMockCq(nullptr);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};
  std::shared_ptr<
      promise<std::optional<google::storage::v2::BidiReadObjectResponse>>>
      idle_read_promise;

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("idle.parquet", 7, "", true, true), nullptr,
            &idle_read_promise);
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  Options const opts = MakeBaseTestOptions(
      Options{}.set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("idle.parquet", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
  }
  ASSERT_THAT(wire_opens.load(), Eq(1));
  ASSERT_NE(idle_read_promise, nullptr);

  // Server closes the parked idle stream cleanly (EOF + OK Finish).
  // PoolAwareResumePolicy must return kStop so ZERO background reconnect opens.
  idle_read_promise->set_value(std::nullopt);
  EXPECT_THAT(wire_opens.load(), Eq(1));

  // Next Open() detects kStopped/closed and opens a fresh wire stream.
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("idle.parquet", 7), opts}).get();
    ASSERT_THAT(d2, IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(2));
  }
}

/// @test Verify pooled descriptors disable EnableMultiStreamOptimizationOption
/// so 1 pooled descriptor uses 1 HTTP/2 stream even under default options.
TEST(ConnectionImplBidiPoolTest, MultiStreamDisabledOnPooledDescriptors) {
  auto mock_cq = MakePoolMockCq(nullptr);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("ms.parquet", 7, "", true, true), nullptr,
            nullptr);
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  // Explicitly leave EnableMultiStreamOptimizationOption=true (the default).
  Options const opts = MakeBaseTestOptions(
      Options{}
          .set<storage::EnableMultiStreamOptimizationOption>(true)
          .set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("ms.parquet", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
    // Must have opened only 1 stream (not 2 with eager pending_stream_).
    EXPECT_THAT(wire_opens.load(), Eq(1));
  }
}

/// @test Verify unfinalized appendable objects (lacking finalize_time) are
/// never pooled in Tier-B.
TEST(ConnectionImplBidiPoolTest, UnfinalizedObjectIsNotPooled) {
  auto mock_cq = MakePoolMockCq(nullptr);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("appendable.bin", 7, "h1", true, false),
            nullptr, nullptr);
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  Options const opts = MakeBaseTestOptions(
      Options{}.set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d1 =
        conn->Open({MakeSpec("appendable.bin", 7), opts}).get();
    ASSERT_THAT(d1, IsOk());
  }
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("appendable.bin", 7), opts}).get();
    ASSERT_THAT(d2, IsOk());
  }
  EXPECT_THAT(wire_opens.load(), Eq(2));
}

/// @test Verify Tier-A handle reuse, metadata parity, classified fallback on
/// handle rejection, and NO fallback on terminal errors (kPermissionDenied).
TEST(ConnectionImplBidiPoolTest, TierAHandleReuseAndClassifiedFallback) {
  auto mock_cq = std::make_shared<MockCompletionQueueImpl>();
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();

  std::vector<google::storage::v2::BidiReadObjectRequest> writes;
  std::atomic<int> call_num{0};
  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        int const idx = ++call_num;
        if (idx == 1) {
          return MakeIdleMockStream(
              MakeInitialResponse("zonal.parquet", 9, "handle-v1", true, true),
              &writes, nullptr);
        }
        if (idx == 2) {
          // GCS omits metadata on handle-based open.
          return MakeIdleMockStream(
              MakeInitialResponse("zonal.parquet", 9, "handle-v1", false, true),
              &writes, nullptr);
        }
        if (idx == 3) {
          // Terminal error: must NOT trigger fallback or evict handle-v1.
          auto stream = std::make_unique<NiceMock<MockStream>>();
          EXPECT_CALL(*stream, Start).WillOnce([]() {
            return make_ready_future(true);
          });
          EXPECT_CALL(*stream, Write)
              .WillOnce(
                  [&writes](
                      google::storage::v2::BidiReadObjectRequest const& req,
                      grpc::WriteOptions) {
                    writes.push_back(req);
                    return make_ready_future(true);
                  });
          EXPECT_CALL(*stream, Read).WillOnce([]() {
            return make_ready_future(
                std::optional<google::storage::v2::BidiReadObjectResponse>{});
          });
          EXPECT_CALL(*stream, Finish).WillOnce([]() {
            return make_ready_future(
                internal::PermissionDeniedError("denied", GCP_ERROR_INFO()));
          });
          return std::unique_ptr<BidiReadStream>(std::move(stream));
        }
        if (idx == 4) {
          // Handle rejection (kFailedPrecondition): evicts handle-v1 and falls
          // back once to cold open.
          auto stream = std::make_unique<NiceMock<MockStream>>();
          EXPECT_CALL(*stream, Start).WillOnce([]() {
            return make_ready_future(true);
          });
          EXPECT_CALL(*stream, Write)
              .WillOnce(
                  [&writes](
                      google::storage::v2::BidiReadObjectRequest const& req,
                      grpc::WriteOptions) {
                    writes.push_back(req);
                    return make_ready_future(true);
                  });
          EXPECT_CALL(*stream, Read).WillOnce([]() {
            return make_ready_future(
                std::optional<google::storage::v2::BidiReadObjectResponse>{});
          });
          EXPECT_CALL(*stream, Finish).WillOnce([]() {
            return make_ready_future(internal::FailedPreconditionError(
                "stale handle", GCP_ERROR_INFO()));
          });
          return std::unique_ptr<BidiReadStream>(std::move(stream));
        }
        return MakeIdleMockStream(
            MakeInitialResponse("zonal.parquet", 9, "handle-v2", true, true),
            &writes, nullptr);
      });

  storage_experimental::BidiReadHandleCacheConfig handle_cfg;
  handle_cfg.max_entries = 16;
  Options const opts = MakeBaseTestOptions(
      Options{}.set<storage_experimental::BidiReadHandleCacheOption>(
          handle_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  // 1st open populates Tier-A.
  ASSERT_THAT(conn->Open({MakeSpec("zonal.parquet", 9), opts}).get(), IsOk());

  // 2nd open reuses handle-v1 and preserves full metadata parity.
  {
    StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>> d2 =
        conn->Open({MakeSpec("zonal.parquet", 9), opts}).get();
    ASSERT_THAT(d2, IsOk());
    ASSERT_THAT(writes.size(), Eq(2U));
    EXPECT_THAT(writes[1].read_object_spec().read_handle().handle(),
                StrEq("handle-v1"));
    ASSERT_TRUE((*d2)->metadata().has_value());
    EXPECT_THAT((*d2)->metadata()->metadata().at("owner"), StrEq("analytics"));
  }

  // 3rd open gets PERMISSION_DENIED -> returned immediately with NO fallback.
  EXPECT_THAT(conn->Open({MakeSpec("zonal.parquet", 9), opts}).get(),
              StatusIs(StatusCode::kPermissionDenied));
  EXPECT_THAT(writes.size(), Eq(3U));

  // 4th open still uses handle-v1 (not evicted on PERMISSION_DENIED), receives
  // FAILED_PRECONDITION, evicts handle-v1, and falls back once to cold open.
  ASSERT_THAT(conn->Open({MakeSpec("zonal.parquet", 9), opts}).get(), IsOk());
  ASSERT_THAT(writes.size(), Eq(5U));
  EXPECT_THAT(writes[3].read_object_spec().read_handle().handle(),
              StrEq("handle-v1"));
  EXPECT_FALSE(writes[4].read_object_spec().has_read_handle());
}

/// @test Verify DeleteObject, RewriteObject post-Iterate(), preconditions, and
/// per-call credential overrides enforce invalidation and bypass invariants.
TEST(ConnectionImplBidiPoolTest, WriteInvalidationRewriteAndCredentialBypass) {
  auto mock_cq = MakePoolMockCq(nullptr);
  auto stub = std::make_shared<NiceMock<MockStorageStub>>();
  std::atomic<int> wire_opens{0};

  EXPECT_CALL(*stub, AsyncBidiReadObject)
      .WillRepeatedly([&](CompletionQueue const&,
                          std::shared_ptr<grpc::ClientContext>,
                          google::cloud::internal::ImmutableOptions const&) {
        ++wire_opens;
        return MakeIdleMockStream(
            MakeInitialResponse("obj.parquet", 7, "", true, true), nullptr,
            nullptr);
      });
  EXPECT_CALL(*stub, AsyncDeleteObject)
      .WillOnce([](CompletionQueue const&, std::shared_ptr<grpc::ClientContext>,
                   google::cloud::internal::ImmutableOptions const&,
                   google::storage::v2::DeleteObjectRequest const&) {
        return make_ready_future(Status{});
      });
  EXPECT_CALL(*stub, AsyncRewriteObject)
      .WillOnce([](CompletionQueue const&, std::shared_ptr<grpc::ClientContext>,
                   google::cloud::internal::ImmutableOptions const&,
                   google::storage::v2::RewriteObjectRequest const&) {
        google::storage::v2::RewriteResponse resp;
        resp.set_done(true);
        resp.mutable_resource()->set_bucket("projects/_/buckets/test-bucket");
        resp.mutable_resource()->set_name("obj.parquet");
        return make_ready_future(make_status_or(std::move(resp)));
      });

  storage_experimental::BidiStreamPoolConfig pool_cfg;
  pool_cfg.max_streams = 4;
  std::shared_ptr<Credentials> const conn_creds = MakeInsecureCredentials();
  Options const opts = MakeBaseTestOptions(
      Options{}
          .set<UnifiedCredentialsOption>(conn_creds)
          .set<storage_experimental::BidiStreamPoolOption>(pool_cfg));
  std::shared_ptr<storage::AsyncConnection> conn =
      MakeAsyncConnection(CompletionQueue(mock_cq), stub, opts);

  {
    ASSERT_THAT(conn->Open({MakeSpec("obj.parquet", 7), opts}).get(), IsOk());
  }
  EXPECT_THAT(wire_opens.load(), Eq(1));

  // Precondition and per-call credential overrides bypass the parked stream.
  {
    google::storage::v2::BidiReadObjectSpec precond_spec =
        MakeSpec("obj.parquet", 7);
    precond_spec.set_if_generation_match(7);
    ASSERT_THAT(conn->Open({precond_spec, opts}).get(), IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(2));
  }
  {
    Options per_call_creds = opts;
    per_call_creds.set<UnifiedCredentialsOption>(MakeInsecureCredentials());
    ASSERT_THAT(conn->Open({MakeSpec("obj.parquet", 7), per_call_creds}).get(),
                IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(3));
  }

  // DeleteObject invalidates parked stream.
  google::storage::v2::DeleteObjectRequest del_req;
  del_req.set_bucket("projects/_/buckets/test-bucket");
  del_req.set_object("obj.parquet");
  ASSERT_THAT(conn->DeleteObject({del_req, opts}).get(), IsOk());
  {
    ASSERT_THAT(conn->Open({MakeSpec("obj.parquet", 7), opts}).get(), IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(4));
  }

  // RewriteObject invalidates again on Iterate() completion even when an open
  // happened between RewriteObject() start and Iterate() done.
  google::storage::v2::RewriteObjectRequest rw_req;
  rw_req.set_source_bucket("projects/_/buckets/test-bucket");
  rw_req.set_source_object("src.parquet");
  rw_req.set_destination_bucket("projects/_/buckets/test-bucket");
  rw_req.set_destination_name("obj.parquet");
  std::shared_ptr<storage::AsyncRewriterConnection> rewriter =
      conn->RewriteObject({rw_req, opts});
  // Open between rewrite start and rewrite completion parks a pre-rewrite
  // stream.
  {
    ASSERT_THAT(conn->Open({MakeSpec("obj.parquet", 7), opts}).get(), IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(5));
  }
  // Iterate() completes rewrite -> must invalidate the parked stream!
  ASSERT_THAT(rewriter->Iterate().get(), IsOk());
  {
    ASSERT_THAT(conn->Open({MakeSpec("obj.parquet", 7), opts}).get(), IsOk());
    EXPECT_THAT(wire_opens.load(), Eq(6));
  }
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
