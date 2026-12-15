// Copyright 2022 Google LLC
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

#include "google/cloud/internal/disable_deprecation_warnings.inc"
#include "google/cloud/storage/internal/async/connection_impl.h"
#include "google/cloud/storage/async/idempotency_policy.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/read_all.h"
#include "google/cloud/storage/async/reader.h"
#include "google/cloud/storage/async/resume_policy.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/bidi_cache_key.h"
#include "google/cloud/storage/internal/async/bidi_read_handle_cache.h"
#include "google/cloud/storage/internal/async/bidi_stream_budget.h"
#include "google/cloud/storage/internal/async/bidi_stream_pool.h"
#include "google/cloud/storage/internal/async/checksum_helpers.h"
#include "google/cloud/storage/internal/async/default_options.h"
#include "google/cloud/storage/internal/async/handle_redirect_error.h"
#include "google/cloud/storage/internal/async/insert_object.h"
#include "google/cloud/storage/internal/async/object_descriptor_impl.h"
#include "google/cloud/storage/internal/async/open_object.h"
#include "google/cloud/storage/internal/async/open_stream.h"
#include "google/cloud/storage/internal/async/options.h"
#include "google/cloud/storage/internal/async/pooled_object_descriptor_connection.h"
#include "google/cloud/storage/internal/async/read_payload_impl.h"
#include "google/cloud/storage/internal/async/read_range.h"
#include "google/cloud/storage/internal/async/reader_connection_impl.h"
#include "google/cloud/storage/internal/async/reader_connection_resume.h"
#include "google/cloud/storage/internal/async/rewriter_connection_impl.h"
#include "google/cloud/storage/internal/async/write_object.h"
#include "google/cloud/storage/internal/async/write_payload_impl.h"
#include "google/cloud/storage/internal/async/writer_connection_buffered.h"
#include "google/cloud/storage/internal/async/writer_connection_finalized.h"
#include "google/cloud/storage/internal/async/writer_connection_impl.h"
#include "google/cloud/storage/internal/async/writer_connection_resumed.h"
#include "google/cloud/storage/internal/crc32c.h"
#include "google/cloud/storage/internal/grpc/channel_refresh.h"
#include "google/cloud/storage/internal/grpc/configure_client_context.h"
#include "google/cloud/storage/internal/grpc/ctype_cord_workaround.h"
#include "google/cloud/storage/internal/grpc/enable_metrics.h"
#include "google/cloud/storage/internal/grpc/object_metadata_parser.h"
#include "google/cloud/storage/internal/grpc/object_request_parser.h"
#include "google/cloud/storage/internal/grpc/scale_stall_timeout.h"
#include "google/cloud/storage/internal/hash_function.h"
#include "google/cloud/storage/internal/hash_function_impl.h"
#include "google/cloud/storage/internal/hash_validator.h"
#include "google/cloud/storage/internal/hash_validator_impl.h"
#include "google/cloud/storage/internal/retry_logging.h"
#include "google/cloud/storage/internal/storage_stub.h"
#include "google/cloud/storage/internal/storage_stub_factory.h"
#include "google/cloud/storage/internal/tracked_features.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/internal/async_read_write_stream_timeout.h"
#include "google/cloud/internal/async_retry_loop.h"
#include "google/cloud/internal/async_streaming_read_rpc_timeout.h"
#include "google/cloud/internal/async_streaming_write_rpc_timeout.h"
#include "google/cloud/internal/make_status.h"
#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

inline std::unique_ptr<storage::AsyncRetryPolicy> retry_policy(
    Options const& options) {
  return options.get<storage::AsyncRetryPolicyOption>()->clone();
}

inline std::unique_ptr<BackoffPolicy> backoff_policy(Options const& options) {
  return options.get<storage::BackoffPolicyOption>()->clone();
}

inline std::unique_ptr<storage::AsyncIdempotencyPolicy> idempotency_policy(
    Options const& options) {
  return options.get<storage::AsyncIdempotencyPolicyOption>()();
}

std::unique_ptr<storage::internal::HashFunction> CreateHashFunction(
    Options const& options,
    storage_internal::ChecksumSettings const& settings) {
  auto crc32c = std::unique_ptr<storage::internal::HashFunction>();
  auto const enable_crc32c = settings.enable_crc32c;
  auto const enable_md5 = settings.enable_md5;

  if (options.has<storage::UseCrc32cValueOption>()) {
    crc32c = std::make_unique<storage::internal::PrecomputedHashFunction>(
        storage::internal::HashValues{
            Crc32cFromProto(options.get<storage::UseCrc32cValueOption>()),
            /*.md5=*/{}});
  } else if (enable_crc32c) {
    crc32c = std::make_unique<storage::internal::Crc32cHashFunction>();
  }

  auto md5 = std::unique_ptr<storage::internal::HashFunction>();
  if (options.has<storage::UseMD5ValueOption>()) {
    md5 = std::make_unique<storage::internal::PrecomputedHashFunction>(
        storage::internal::HashValues{
            /*.crc32=*/{},
            MD5FromProto(options.get<storage::UseMD5ValueOption>())});
  } else if (enable_md5) {
    md5 = storage::internal::MD5HashFunction::Create();
  }

  if (crc32c && md5) {
    return std::make_unique<storage::internal::CompositeFunction>(
        std::move(crc32c), std::move(md5));
  }
  if (crc32c) return crc32c;
  if (md5) return md5;
  return storage::internal::CreateNullHashFunction();
}

std::unique_ptr<storage::internal::HashValidator> CreateHashValidator(
    google::storage::v2::ReadObjectRequest const& request,
    Options const& options) {
  auto const is_ranged_read =
      request.read_limit() != 0 || request.read_offset() != 0;
  if (is_ranged_read) return storage::internal::CreateNullHashValidator();

  auto const settings = GetDownloadChecksumSettings(options);
  auto const enable_crc32c = settings.enable_crc32c;
  auto const enable_md5 = settings.enable_md5;

  if (enable_crc32c && enable_md5) {
    return std::make_unique<storage::internal::CompositeValidator>(
        std::make_unique<storage::internal::Crc32cHashValidator>(),
        std::make_unique<storage::internal::MD5HashValidator>());
  }
  if (!enable_crc32c && !enable_md5) {
    return std::make_unique<storage::internal::NullHashValidator>();
  }
  if (enable_crc32c) {
    return std::make_unique<storage::internal::Crc32cHashValidator>();
  }
  return std::make_unique<storage::internal::MD5HashValidator>();
}

/// Whether the retry loop opening a bidi read stream reports its retries.
enum class OpenLogging { kEnabled, kDisabled };

/**
 * Creates the factory that opens a bidi read stream.
 *
 * The same factory shape serves two callers, and one narrow case does not want
 * diagnostics.
 *
 * Everything a caller waits on uses an `OpenLogging::kEnabled` factory: the
 * `AsyncConnectionImpl::Open()` call itself, the descriptor's resume after a
 * stream failure or a per-range error, and the extra streams
 * `ObjectDescriptorImpl::MakeSubsequentStream()` opens. A silent retry in any
 * of those is exactly the stall worth reporting.
 *
 * The `OpenLogging::kDisabled` factory is used for one case:
 * `ObjectDescriptorImpl` re-opening a stream that ended *cleanly*. It does that
 * because `ResumePolicy::OnFinish()` returns `kContinue` for an OK status, and
 * that re-open routinely races with descriptor teardown and fails with an
 * internal "stream closed successfully" error, which this policy counts as
 * transient. Reporting it would put a warning on a download that in fact
 * succeeded, and there is no failure behind it to report.
 */
OpenStreamFactory MakeOpenStreamFactory(
    std::shared_ptr<StorageStub> stub, CompletionQueue cq,
    std::shared_ptr<storage::AsyncRetryPolicy> retry,
    std::shared_ptr<storage::BackoffPolicy> backoff,
    google::cloud::internal::ImmutableOptions current,
    char const* function_name, OpenLogging logging) {
  return OpenStreamFactory(
      [stub = std::move(stub), cq = std::move(cq), retry = std::move(retry),
       backoff = std::move(backoff), current = std::move(current),
       function_name,
       logging](google::storage::v2::BidiReadObjectRequest request) {
        struct DummyRequest {};

        std::string resource =
            logging == OpenLogging::kEnabled
                ? RetryLogResource(request.read_object_spec().bucket(),
                                   request.read_object_spec().object())
                : std::string{};
        auto call = [stub, request = std::move(request)](
                        CompletionQueue& cq,
                        std::shared_ptr<grpc::ClientContext> context,
                        google::cloud::internal::ImmutableOptions options,
                        DummyRequest const&) mutable {
          // Every stream the descriptor opens (the first one, resumes, and
          // the extra streams of the multi-stream optimization) goes through
          // this factory, so this is where the service learns which client
          // features are in play for the read.
          std::uint32_t features = 0;
          if (options->get<storage::EnableMultiStreamOptimizationOption>()) {
            features |= FeatureBit(TrackedFeature::kMultistreamInMrd);
          }
          AddFeaturesHeader(*context, features);
          auto open = std::make_shared<OpenObject>(
              *stub, cq, std::move(context), std::move(options), request);
          // Extend the lifetime of the coroutine until it finishes.
          return open->Call().then([open, &request](auto f) mutable {
            open.reset();
            auto response = f.get();
            if (response) {
              response->routing_token =
                  request.read_object_spec().routing_token();
              return response;
            }
            ApplyRedirectErrors(*request.mutable_read_object_spec(),
                                ExtractGrpcStatus(response.status()));
            return response;
          });
        };

        // Wrapping the policy, rather than counting attempts here, means the
        // record is emitted by whichever thread the loop consults the policy
        // on, exactly once per granted retry. There is no counter shared
        // between the caller and the CompletionQueue threads to race on, and
        // the final give-up attempt stays silent.
        std::unique_ptr<google::cloud::RetryPolicy> policy = retry->clone();
        if (logging == OpenLogging::kEnabled) {
          policy = std::make_unique<LoggingRetryPolicy>(
              std::move(policy), "Open", std::move(resource));
        }
        return google::cloud::internal::AsyncRetryLoop(
            std::move(policy), backoff->clone(), Idempotency::kIdempotent, cq,
            std::move(call), current, DummyRequest{}, function_name);
      });
}

class PoolAwareResumePolicy : public storage::ResumePolicy {
 public:
  PoolAwareResumePolicy(std::unique_ptr<storage::ResumePolicy> child,
                        std::shared_ptr<std::atomic<PoolResumeState>> state)
      : child_(std::move(child)), state_(std::move(state)) {}

  std::unique_ptr<storage::ResumePolicy> clone() const override {
    return std::make_unique<PoolAwareResumePolicy>(child_->clone(), state_);
  }

  void OnStartSuccess() override { child_->OnStartSuccess(); }

  Action OnFinish(Status const& status) override {
    PoolResumeState expected = PoolResumeState::kParked;
    if (state_->compare_exchange_strong(expected, PoolResumeState::kStopped,
                                        std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
      return Action::kStop;
    }
    if (expected == PoolResumeState::kStopped) return Action::kStop;
    return child_->OnFinish(status);
  }

 private:
  std::unique_ptr<storage::ResumePolicy> child_;
  std::shared_ptr<std::atomic<PoolResumeState>> state_;
};

using InvalidateFn = std::function<void(std::string_view, std::string_view)>;

class InvalidatingWriterConnection : public storage::AsyncWriterConnection {
 public:
  InvalidatingWriterConnection(
      std::unique_ptr<storage::AsyncWriterConnection> child, std::string bucket,
      std::string object, InvalidateFn invalidate)
      : child_(std::move(child)),
        bucket_(std::move(bucket)),
        object_(std::move(object)),
        invalidate_(std::move(invalidate)) {}

  void Cancel() override { child_->Cancel(); }
  std::string UploadId() const override { return child_->UploadId(); }
  std::variant<std::int64_t, google::storage::v2::Object> PersistedState()
      const override {
    return child_->PersistedState();
  }
  future<Status> Write(storage::WritePayload payload) override {
    return child_->Write(std::move(payload));
  }
  future<StatusOr<google::storage::v2::Object>> Finalize(
      storage::WritePayload payload) override {
    InvalidateFn inv = invalidate_;
    std::string bucket = bucket_;
    std::string object = object_;
    return child_->Finalize(std::move(payload))
        .then([inv = std::move(inv), bucket = std::move(bucket),
               object = std::move(object)](
                  future<StatusOr<google::storage::v2::Object>> f) {
          StatusOr<google::storage::v2::Object> res = f.get();
          if (res && !res->bucket().empty() && !res->name().empty()) {
            inv(res->bucket(), res->name());
          } else if (!bucket.empty() && !object.empty()) {
            inv(bucket, object);
          }
          return res;
        });
  }
  future<Status> Flush(storage::WritePayload payload) override {
    InvalidateFn inv = invalidate_;
    std::string bucket = bucket_;
    std::string object = object_;
    return child_->Flush(std::move(payload))
        .then([inv = std::move(inv), bucket = std::move(bucket),
               object = std::move(object)](future<Status> f) {
          Status res = f.get();
          if (!bucket.empty() && !object.empty()) inv(bucket, object);
          return res;
        });
  }
  future<Status> Close(storage::WritePayload payload) override {
    InvalidateFn inv = invalidate_;
    std::string bucket = bucket_;
    std::string object = object_;
    return child_->Close(std::move(payload))
        .then([inv = std::move(inv), bucket = std::move(bucket),
               object = std::move(object)](future<Status> f) {
          Status res = f.get();
          if (!bucket.empty() && !object.empty()) inv(bucket, object);
          return res;
        });
  }
  future<StatusOr<std::int64_t>> Query() override { return child_->Query(); }
  RpcMetadata GetRequestMetadata() override {
    return child_->GetRequestMetadata();
  }
  std::optional<google::storage::v2::BidiWriteHandle> WriteHandle()
      const override {
    return child_->WriteHandle();
  }
  std::optional<google::storage::v2::ObjectChecksums> PersistedChecksums()
      const override {
    return child_->PersistedChecksums();
  }

 private:
  std::unique_ptr<storage::AsyncWriterConnection> child_;
  std::string bucket_;
  std::string object_;
  InvalidateFn invalidate_;
};

class InvalidatingRewriterConnection : public storage::AsyncRewriterConnection {
 public:
  InvalidatingRewriterConnection(
      std::shared_ptr<storage::AsyncRewriterConnection> child,
      std::string bucket, std::string object, InvalidateFn invalidate)
      : child_(std::move(child)),
        bucket_(std::move(bucket)),
        object_(std::move(object)),
        invalidate_(std::move(invalidate)) {}

  future<StatusOr<google::storage::v2::RewriteResponse>> Iterate() override {
    InvalidateFn inv = invalidate_;
    std::string bucket = bucket_;
    std::string object = object_;
    return child_->Iterate().then(
        [inv = std::move(inv), bucket = std::move(bucket),
         object = std::move(object)](
            future<StatusOr<google::storage::v2::RewriteResponse>> f) {
          StatusOr<google::storage::v2::RewriteResponse> res = f.get();
          if (res && res->done()) {
            if (res->has_resource() && !res->resource().bucket().empty() &&
                !res->resource().name().empty()) {
              inv(res->resource().bucket(), res->resource().name());
            } else if (!bucket.empty() && !object.empty()) {
              inv(bucket, object);
            }
          }
          return res;
        });
  }

 private:
  std::shared_ptr<storage::AsyncRewriterConnection> child_;
  std::string bucket_;
  std::string object_;
  InvalidateFn invalidate_;
};

google::storage::v2::BidiReadObjectRequest MakeInitialReadRequest(
    google::storage::v2::BidiReadObjectSpec const& spec,
    google::cloud::internal::ImmutableOptions const& current) {
  google::storage::v2::BidiReadObjectRequest req;
  *req.mutable_read_object_spec() = spec;
  if (current->has<ReadRangesOption>()) {
    auto const& ranges = current->get<ReadRangesOption>();
    for (auto const& r : DeduplicateRanges(ranges)) {
      auto* proto_range = req.add_read_ranges();
      proto_range->set_read_offset(r.config.offset);
      proto_range->set_read_length(r.config.length);
      proto_range->set_read_id(r.read_id);
    }
  }
  return req;
}

enum class TierAFallbackDecision {
  kHandleRejection,
  kTransientFallback,
  kTerminalNoFallback,
};

TierAFallbackDecision ClassifyTierAError(Status const& status,
                                         bool generation_pinned_from_cache) {
  switch (status.code()) {
    case StatusCode::kFailedPrecondition:
    case StatusCode::kInvalidArgument:
      return TierAFallbackDecision::kHandleRejection;
    case StatusCode::kNotFound:
      return generation_pinned_from_cache
                 ? TierAFallbackDecision::kHandleRejection
                 : TierAFallbackDecision::kTerminalNoFallback;
    case StatusCode::kUnavailable:
    case StatusCode::kAborted:
    case StatusCode::kInternal:
      return TierAFallbackDecision::kTransientFallback;
    default:
      return TierAFallbackDecision::kTerminalNoFallback;
  }
}

struct TierAOpenOutcome {
  StatusOr<OpenStreamResult> result;
  bool used_cached_handle = false;
};

google::storage::v2::BidiReadObjectSpec PinReadSpecForResume(
    google::storage::v2::BidiReadObjectSpec spec,
    OpenStreamResult const& result, std::string_view used_tier_a_handle,
    bool used_cached_handle) {
  if (spec.generation() == 0 && result.first_response.has_metadata() &&
      result.first_response.metadata().generation() != 0) {
    spec.set_generation(result.first_response.metadata().generation());
  }
  if (!result.routing_token.empty()) {
    spec.set_routing_token(result.routing_token);
  }
  if (result.first_response.has_read_handle() &&
      !result.first_response.read_handle().handle().empty()) {
    *spec.mutable_read_handle() = result.first_response.read_handle();
  } else if (used_cached_handle && !used_tier_a_handle.empty()) {
    spec.mutable_read_handle()->set_handle(std::string(used_tier_a_handle));
  }
  return spec;
}

}  // namespace

AsyncConnectionImpl::AsyncConnectionImpl(
    CompletionQueue cq, std::shared_ptr<GrpcChannelRefresh> refresh,
    std::shared_ptr<StorageStub> stub, Options options)
    : cq_(std::move(cq)),
      refresh_(std::move(refresh)),
      stub_(std::move(stub)),
      options_(std::move(options)) {
  if (options_.has<storage_experimental::BidiReadHandleCacheOption>()) {
    storage_experimental::BidiReadHandleCacheConfig const& cfg =
        options_.get<storage_experimental::BidiReadHandleCacheOption>();
    bidi_handle_allow_unversioned_ = cfg.allow_unversioned;
    auto handle_cache = std::make_shared<BidiReadHandleCache>(
        BidiReadHandleCache::Config{cfg.max_entries, cfg.max_bytes, cfg.ttl},
        &std::chrono::steady_clock::now);
    if (handle_cache->enabled()) bidi_handle_cache_ = std::move(handle_cache);
  }
  if (options_.has<storage_experimental::BidiStreamPoolOption>()) {
    storage_experimental::BidiStreamPoolConfig const& cfg =
        options_.get<storage_experimental::BidiStreamPoolOption>();
    bidi_pool_allow_unversioned_ = cfg.allow_unversioned;
    std::shared_ptr<BidiStreamBudget> budget =
        BidiStreamBudget::Create(cfg.max_streams);
    std::shared_ptr<BidiStreamPool> pool = BidiStreamPool::Create(
        BidiStreamPool::Config{cfg.max_streams, cfg.max_per_object,
                               cfg.idle_ttl, cfg.max_stream_age,
                               cfg.reaper_interval},
        std::move(budget), cq_, &std::chrono::steady_clock::now);
    if (pool->enabled()) bidi_stream_pool_ = std::move(pool);
  }
}

AsyncConnectionImpl::~AsyncConnectionImpl() {
  if (bidi_stream_pool_) bidi_stream_pool_->Shutdown();
}

void AsyncConnectionImpl::InvalidateBidiCaches(std::string_view bucket,
                                               std::string_view object) const {
  if (bucket.empty() || object.empty()) return;
  if (bidi_handle_cache_) bidi_handle_cache_->InvalidateObject(bucket, object);
  if (bidi_stream_pool_) bidi_stream_pool_->InvalidateObject(bucket, object);
}

std::unique_ptr<storage::AsyncWriterConnection>
AsyncConnectionImpl::MaybeWrapWriterInvalidation(
    std::unique_ptr<storage::AsyncWriterConnection> writer, std::string bucket,
    std::string object) {
  if (!writer || (!bidi_handle_cache_ && !bidi_stream_pool_)) return writer;
  std::weak_ptr<AsyncConnectionImpl> weak = WeakFromThis();
  InvalidateFn inv = [weak = std::move(weak)](std::string_view b,
                                              std::string_view o) {
    if (std::shared_ptr<AsyncConnectionImpl> const self = weak.lock()) {
      self->InvalidateBidiCaches(b, o);
    }
  };
  return std::make_unique<InvalidatingWriterConnection>(
      std::move(writer), std::move(bucket), std::move(object), std::move(inv));
}

std::shared_ptr<storage::ObjectDescriptorConnection>
AsyncConnectionImpl::BuildObjectDescriptor(
    std::shared_ptr<GrpcChannelRefresh> refresh,
    std::unique_ptr<storage::ResumePolicy> resume_policy,
    OpenStreamFactory factory, OpenStreamFactory clean_resume_factory,
    google::storage::v2::BidiReadObjectSpec read_spec, OpenStreamResult result,
    Options options) {
  // The descriptor remains open if at least one gRPC channel is in a
  // functional state. We consider READY, IDLE, and CONNECTING to be
  // functional. TRANSIENT_FAILURE and SHUTDOWN are not included because
  // they indicate a definitive loss of connectivity or terminal closure.
  auto transport_ok = [refresh = std::move(refresh)] {
    if (!refresh) return true;
    auto const& channels = refresh->channels();
    return std::any_of(
        channels.begin(), channels.end(), [](auto const& channel) {
          auto state = channel->GetState(false);
          return state == GRPC_CHANNEL_READY || state == GRPC_CHANNEL_IDLE ||
                 state == GRPC_CHANNEL_CONNECTING;
        });
  };
  auto impl = std::make_shared<ObjectDescriptorImpl>(
      std::move(resume_policy), std::move(factory),
      std::move(clean_resume_factory), std::move(read_spec),
      std::move(result.stream), std::move(options), std::move(transport_ok));
  impl->Start(std::move(result.first_response));
  return impl;
}

future<StatusOr<google::storage::v2::Bucket>> AsyncConnectionImpl::GetBucket(
    GetBucketParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto request = std::move(p.request);
  auto const idempotency = idempotency_policy(*current)->GetBucket(request);

  auto call = [stub = stub_](
                  CompletionQueue& cq,
                  std::shared_ptr<grpc::ClientContext> context,
                  google::cloud::internal::ImmutableOptions options,
                  google::storage::v2::GetBucketRequest const& request) {
    ApplyUnaryRpcDeadline(*context, *options);
    return stub->AsyncGetBucket(cq, std::move(context), std::move(options),
                                request);
  };
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  return google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_, std::move(call),
      std::move(current), std::move(request), __func__);
}

future<StatusOr<google::storage::v2::Object>> AsyncConnectionImpl::InsertObject(
    InsertObjectParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto request = std::move(p.request);
  auto payload = std::move(p.payload);
  auto const idempotency = idempotency_policy(*current)->InsertObject(request);

  auto call = [stub = stub_, payload = std::move(payload),
               id = invocation_id_generator_.MakeInvocationId()](
                  CompletionQueue& cq,
                  std::shared_ptr<grpc::ClientContext> context,
                  google::cloud::internal::ImmutableOptions options,
                  google::storage::v2::WriteObjectRequest const& request) {
    using StreamingRpcTimeout =
        google::cloud::internal::AsyncStreamingWriteRpcTimeout<
            google::storage::v2::WriteObjectRequest,
            google::storage::v2::WriteObjectResponse>;
    auto timeout = ScaleStallTimeout(
        options->get<storage::TransferStallTimeoutOption>(),
        options->get<storage::TransferStallMinimumRateOption>(),
        google::storage::v2::ServiceConstants::MAX_WRITE_CHUNK_BYTES);

    auto hash_function =
        CreateHashFunction(*options, GetUploadChecksumSettings(*options));
    ApplyRoutingHeaders(*context, request.write_object_spec());
    AddIdempotencyToken(*context, id);
    auto rpc = stub->AsyncWriteObject(cq, std::move(context), options);
    rpc = std::make_unique<StreamingRpcTimeout>(cq, timeout, timeout,
                                                std::move(rpc));
    auto running = InsertObject::Call(
        std::move(rpc), std::move(hash_function), request,
        WritePayloadImpl::GetImpl(payload), std::move(options));
    return running->Start().then([running](auto f) mutable {
      running.reset();  // extend the life of the co-routine until it co-returns
      return f.get();
    });
  };
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  std::string const inv_bucket =
      request.write_object_spec().resource().bucket();
  std::string const inv_object = request.write_object_spec().resource().name();
  InvalidateBidiCaches(inv_bucket, inv_object);
  future<StatusOr<google::storage::v2::Object>> pending =
      google::cloud::internal::AsyncRetryLoop(
          std::move(retry), std::move(backoff), idempotency, cq_,
          std::move(call), std::move(current), std::move(request), __func__);
  if (!bidi_handle_cache_ && !bidi_stream_pool_) return pending;
  return pending.then([w = WeakFromThis(), inv_bucket, inv_object](
                          future<StatusOr<google::storage::v2::Object>> f) {
    StatusOr<google::storage::v2::Object> result = f.get();
    if (std::shared_ptr<AsyncConnectionImpl> const self = w.lock()) {
      self->InvalidateBidiCaches(inv_bucket, inv_object);
    }
    return result;
  });
}

future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>
AsyncConnectionImpl::Open(OpenParams p) {
  using ReturnType = std::shared_ptr<storage::ObjectDescriptorConnection>;

  bool const pool_eligible =
      bidi_stream_pool_ != nullptr &&
      CheckBidiStreamPoolEligibility(p.read_spec, p.options, options_,
                                     bidi_pool_allow_unversioned_) ==
          BidiCacheBypassReason::kNone;
  bool const handle_eligible =
      bidi_handle_cache_ != nullptr &&
      CheckBidiHandleCacheEligibility(p.read_spec, p.options, options_,
                                      bidi_handle_allow_unversioned_) ==
          BidiCacheBypassReason::kNone;

  BidiCacheKey cache_key;
  if (pool_eligible || handle_eligible) {
    cache_key = MakeBidiCacheKey(p.read_spec, p.options);
  }

  // Tier-B fast path: hop through a 0-ns CQ timer so continuations stay
  // off-thread (preventing caller mutex self-deadlock and stack recursion) and
  // always complete even during CQ shutdown.
  if (pool_eligible) {
    std::optional<BidiStreamLease> hit =
        bidi_stream_pool_->TryCheckout(cache_key);
    if (hit.has_value()) {
      return cq_.MakeRelativeTimer(std::chrono::nanoseconds(0))
          .then(
              [lease = std::move(*hit)](
                  future<
                      StatusOr<std::chrono::system_clock::time_point>>) mutable
                  -> StatusOr<ReturnType> {
                return ReturnType(
                    std::make_shared<PooledObjectDescriptorConnection>(
                        std::move(lease)));
              });
    }
  }

  std::chrono::steady_clock::time_point const open_started_at =
      std::chrono::steady_clock::now();
  std::uint64_t const pool_epoch =
      pool_eligible ? bidi_stream_pool_->ObserveEpoch(p.read_spec.bucket(),
                                                      p.read_spec.object())
                    : 0;
  std::uint64_t const handle_epoch =
      handle_eligible ? bidi_handle_cache_->ObserveEpoch(p.read_spec.bucket(),
                                                         p.read_spec.object())
                      : 0;

  // Reserve a Layer 1 budget slot before opening a wire stream so parked idle
  // streams are evicted ahead of new opens. If full with no evictable idle
  // streams, proceed unpooled without blocking.
  BidiStreamBudgetLease budget_lease;
  if (pool_eligible) budget_lease = bidi_stream_pool_->AcquireSlotForNewOpen();
  bool const will_pool = pool_eligible && budget_lease.active();

  // Pooled descriptors disable multi-stream fan-out so each pooled descriptor
  // accounts strictly for one HTTP/2 stream against `BidiStreamBudget`.
  if (will_pool) {
    p.options.set<storage::EnableMultiStreamOptimizationOption>(false);
  }

  auto current = internal::MakeImmutableOptions(p.options);
  std::unique_ptr<storage::ResumePolicy> resume_policy =
      current->get<storage::ResumePolicyOption>()();
  std::shared_ptr<std::atomic<PoolResumeState>> resume_state;
  if (will_pool) {
    resume_state = std::make_shared<std::atomic<PoolResumeState>>(
        PoolResumeState::kActive);
    resume_policy = std::make_unique<PoolAwareResumePolicy>(
        std::move(resume_policy), resume_state);
  }

  auto retry =
      std::shared_ptr<storage::AsyncRetryPolicy>(retry_policy(*current));
  auto backoff =
      std::shared_ptr<storage::BackoffPolicy>(backoff_policy(*current));
  auto const* function_name = __func__;
  OpenStreamFactory factory =
      MakeOpenStreamFactory(stub_, cq_, retry, backoff, current, function_name,
                            OpenLogging::kEnabled);
  OpenStreamFactory clean_resume_factory =
      MakeOpenStreamFactory(stub_, cq_, retry, backoff, current, function_name,
                            OpenLogging::kDisabled);

  std::optional<BidiReadHandleCache::Entry> tier_a_entry;
  if (handle_eligible) tier_a_entry = bidi_handle_cache_->Lookup(cache_key);

  std::string used_tier_a_handle;
  std::optional<google::storage::v2::Object> cached_metadata;
  bool generation_pinned_from_cache = false;
  future<TierAOpenOutcome> pending;

  if (tier_a_entry.has_value()) {
    google::storage::v2::BidiReadObjectSpec attempt_spec = p.read_spec;
    *attempt_spec.mutable_read_handle() = tier_a_entry->read_handle;
    used_tier_a_handle = tier_a_entry->read_handle.handle();
    if (!tier_a_entry->routing_token.empty()) {
      attempt_spec.set_routing_token(tier_a_entry->routing_token);
    }
    if (attempt_spec.generation() == 0 &&
        tier_a_entry->metadata.generation() != 0) {
      attempt_spec.set_generation(tier_a_entry->metadata.generation());
      generation_pinned_from_cache = true;
    }
    cached_metadata = std::move(tier_a_entry->metadata);

    // One-shot fast attempt (0 retries) so a stale handle fails fast without
    // consuming the caller's retry budget; cold fallback uses fresh policies.
    auto oneshot_retry = std::shared_ptr<storage::AsyncRetryPolicy>(
        storage::LimitedErrorCountAsyncRetryPolicy(0).clone());
    OpenStreamFactory oneshot_factory =
        MakeOpenStreamFactory(stub_, cq_, std::move(oneshot_retry), backoff,
                              current, function_name, OpenLogging::kDisabled);
    auto fresh_retry =
        std::shared_ptr<storage::AsyncRetryPolicy>(retry_policy(*current));
    auto fresh_backoff =
        std::shared_ptr<storage::BackoffPolicy>(backoff_policy(*current));
    OpenStreamFactory cold_factory = MakeOpenStreamFactory(
        stub_, cq_, std::move(fresh_retry), std::move(fresh_backoff), current,
        function_name, OpenLogging::kEnabled);

    google::storage::v2::BidiReadObjectRequest fast_req =
        MakeInitialReadRequest(attempt_spec, current);
    google::storage::v2::BidiReadObjectRequest cold_req =
        MakeInitialReadRequest(p.read_spec, current);
    std::shared_ptr<BidiReadHandleCache> handle_cache = bidi_handle_cache_;
    pending =
        oneshot_factory(std::move(fast_req))
            .then([handle_cache = std::move(handle_cache), cache_key,
                   used_handle = used_tier_a_handle,
                   generation_pinned_from_cache,
                   cold_factory = std::move(cold_factory),
                   cold_req = std::move(cold_req)](
                      future<StatusOr<OpenStreamResult>> f) mutable
                      -> future<TierAOpenOutcome> {
              StatusOr<OpenStreamResult> fast_res = f.get();
              if (fast_res) {
                return make_ready_future(
                    TierAOpenOutcome{std::move(fast_res), true});
              }
              TierAFallbackDecision const decision = ClassifyTierAError(
                  fast_res.status(), generation_pinned_from_cache);
              if (decision == TierAFallbackDecision::kTerminalNoFallback) {
                return make_ready_future(
                    TierAOpenOutcome{std::move(fast_res), false});
              }
              if (decision == TierAFallbackDecision::kHandleRejection) {
                handle_cache->EraseIfMatches(cache_key, used_handle);
              }
              return cold_factory(std::move(cold_req))
                  .then([](future<StatusOr<OpenStreamResult>> cf) {
                    return TierAOpenOutcome{cf.get(), false};
                  });
            });
  } else {
    google::storage::v2::BidiReadObjectRequest initial_req =
        MakeInitialReadRequest(p.read_spec, current);
    pending = factory(std::move(initial_req))
                  .then([](future<StatusOr<OpenStreamResult>> f) {
                    return TierAOpenOutcome{f.get(), false};
                  });
  }

  return pending.then(
      [w = WeakFromThis(), refresh = refresh_, rp = std::move(resume_policy),
       fa = std::move(factory), qfa = std::move(clean_resume_factory),
       rs = std::move(p.read_spec), options = std::move(p.options),
       cache_key = std::move(cache_key), budget_lease = std::move(budget_lease),
       resume_state = std::move(resume_state),
       used_tier_a_handle = std::move(used_tier_a_handle),
       cached_metadata = std::move(cached_metadata), will_pool, handle_eligible,
       pool_epoch, handle_epoch, open_started_at](
          future<TierAOpenOutcome> f) mutable -> StatusOr<ReturnType> {
        TierAOpenOutcome outcome = f.get();
        if (!outcome.result) return std::move(outcome.result).status();
        OpenStreamResult result = *std::move(outcome.result);

        if (outcome.used_cached_handle &&
            !result.first_response.has_metadata() &&
            cached_metadata.has_value()) {
          *result.first_response.mutable_metadata() =
              std::move(*cached_metadata);
        }

        bool const is_finalized =
            result.first_response.has_metadata() &&
            IsFinalizedBidiObject(result.first_response.metadata());

        std::shared_ptr<AsyncConnectionImpl> const self = w.lock();
        if (self && handle_eligible && self->bidi_handle_cache_ &&
            result.first_response.has_read_handle() &&
            !result.first_response.read_handle().handle().empty() &&
            is_finalized) {
          self->bidi_handle_cache_->Insert(
              cache_key, result.first_response.read_handle(),
              result.routing_token, result.first_response.metadata(),
              handle_epoch, open_started_at);
        }

        if (will_pool || handle_eligible) {
          rs = PinReadSpecForResume(std::move(rs), result, used_tier_a_handle,
                                    outcome.used_cached_handle);
        }

        std::shared_ptr<storage::ObjectDescriptorConnection> descriptor =
            BuildObjectDescriptor(std::move(refresh), std::move(rp),
                                  std::move(fa), std::move(qfa), std::move(rs),
                                  std::move(result), std::move(options));

        if (self && will_pool && is_finalized && self->bidi_stream_pool_ &&
            budget_lease.active()) {
          BidiStreamLease lease = self->bidi_stream_pool_->MakeLease(
              std::move(cache_key), std::move(descriptor),
              std::move(budget_lease), std::move(resume_state), open_started_at,
              pool_epoch, {});
          return ReturnType(std::make_shared<PooledObjectDescriptorConnection>(
              std::move(lease)));
        }
        budget_lease.Release();
        return descriptor;
      });
}

future<StatusOr<std::unique_ptr<storage::AsyncReaderConnection>>>
AsyncConnectionImpl::ReadObject(ReadObjectParams p) {
  using ReturnType = StatusOr<std::unique_ptr<storage::AsyncReaderConnection>>;
  auto current = internal::MakeImmutableOptions(std::move(p.options));

  // Get the policy factory and immediately create a policy.
  auto resume_policy = current->get<storage::ResumePolicyOption>()();
  // Create the hash function and validator based on the original request. Note
  // that p.request will be moved-from, so we have to do it relatively early in
  // this function.
  auto const settings = GetDownloadChecksumSettings(*current);
  auto hash_function =
      std::make_shared<storage::internal::Crc32cMessageHashFunction>(
          CreateHashFunction(*current, settings));
  auto hash_validator = CreateHashValidator(p.request, *current);

  std::optional<std::int64_t> requested_length;
  if (p.request.read_limit() > 0) {
    requested_length = p.request.read_limit();
  }
  auto bucket = p.request.bucket();
  auto object = p.request.object();

  auto connection_factory = MakeReaderConnectionFactory(
      std::move(current), std::move(p.request), hash_function);
  auto connection = std::make_unique<AsyncReaderConnectionResume>(
      std::move(resume_policy), std::move(hash_function),
      std::move(hash_validator), std::move(connection_factory),
      requested_length, std::move(bucket), std::move(object));

  return make_ready_future(ReturnType(std::move(connection)));
}

future<StatusOr<storage::ReadPayload>> AsyncConnectionImpl::ReadObjectRange(
    ReadObjectParams p) {
  return ReadObject(std::move(p))
      .then([](auto f) -> future<StatusOr<storage::ReadPayload>> {
        auto r = f.get();
        if (!r) {
          return make_ready_future(
              StatusOr<storage::ReadPayload>(std::move(r).status()));
        }
        auto token = storage_internal::MakeAsyncToken(r->get());
        return storage::ReadAll(storage::AsyncReader(*std::move(r)),
                                std::move(token));
      });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::StartAppendableObjectUpload(AppendableUploadParams p) {
  return AppendableObjectUploadImpl(std::move(p));
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::ResumeAppendableObjectUpload(AppendableUploadParams p) {
  return AppendableObjectUploadImpl(std::move(p));
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::AppendableObjectUploadImpl(AppendableUploadParams p) {
  if (p.request.has_write_object_spec()) {
    InvalidateBidiCaches(p.request.write_object_spec().resource().bucket(),
                         p.request.write_object_spec().resource().name());
  } else if (p.request.has_append_object_spec()) {
    InvalidateBidiCaches(p.request.append_object_spec().bucket(),
                         p.request.append_object_spec().object());
  }
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto request = p.request;
  std::shared_ptr<storage::internal::HashFunction> hash_function =
      CreateHashFunction(*current, GetUploadChecksumSettings(*current));
  auto retry =
      std::shared_ptr<storage::AsyncRetryPolicy>(retry_policy(*current));
  auto backoff =
      std::shared_ptr<storage::BackoffPolicy>(backoff_policy(*current));
  using StreamingRpcTimeout =
      google::cloud::internal::AsyncStreamingReadWriteRpcTimeout<
          google::storage::v2::BidiWriteObjectRequest,
          google::storage::v2::BidiWriteObjectResponse>;
  struct RequestPlaceholder {};

  using WriteResultFactory =
      std::function<future<StatusOr<WriteObject::WriteResult>>(
          google::storage::v2::BidiWriteObjectRequest)>;

  auto factory = WriteResultFactory(
      [stub = stub_, cq = cq_, retry = std::move(retry),
       // NOLINTNEXTLINE(bugprone-lambda-function-name)
       backoff = std::move(backoff), current, function_name = __func__,
       // Use shared_ptr to propagate RoutingHeaderOptions across retries.
       current_routing_options = std::make_shared<RoutingHeaderOptions>(),
       id = invocation_id_generator_.MakeInvocationId()](
          google::storage::v2::BidiWriteObjectRequest req) {
        auto call = [stub, request = std::move(req), current_routing_options,
                     id](CompletionQueue& cq,
                         std::shared_ptr<grpc::ClientContext> context,
                         google::cloud::internal::ImmutableOptions options,
                         RequestPlaceholder const&) mutable
            -> future<StatusOr<WriteObject::WriteResult>> {
          auto start_timeout = ScaleStallTimeout(
              options->get<storage::TransferStallTimeoutOption>(),
              options->get<storage::TransferStallMinimumRateOption>(),
              google::storage::v2::ServiceConstants::MAX_WRITE_CHUNK_BYTES);
          auto per_read_timeout = start_timeout;
          auto per_write_timeout = start_timeout;

          // Apply the routing header
          if (request.has_write_object_spec())
            ApplyRoutingHeaders(*context, request.write_object_spec(),
                                *current_routing_options);
          else
            ApplyRoutingHeaders(*context, request.append_object_spec(),
                                *current_routing_options);

          AddIdempotencyToken(*context, id);

          auto rpc = stub->AsyncBidiWriteObject(cq, std::move(context),
                                                std::move(options));
          rpc = std::make_unique<StreamingRpcTimeout>(
              cq, start_timeout, per_read_timeout, per_write_timeout,
              std::move(rpc));
          request.set_state_lookup(true);
          auto open = std::make_shared<WriteObject>(std::move(rpc), request);
          return open->Call().then(
              [open, &request, current_routing_options](auto f) mutable {
                open.reset();
                auto response = f.get();
                if (!response) {
                  google::rpc::Status grpc_status =
                      ExtractGrpcStatus(response.status());
                  // Handle redirect and get info for updating routing options.
                  BidiWriteRedirectInfo redirect_info =
                      HandleBidiWriteRedirect(request, grpc_status);

                  // Only update the routing token if the new info has a
                  // non-empty token.
                  // Otherwise, retain the existing token for subsequent
                  // retries.
                  if (!redirect_info.routing_token.empty() &&
                      current_routing_options->routing_token !=
                          redirect_info.routing_token) {
                    current_routing_options->routing_token =
                        redirect_info.routing_token;
                  }
                }
                return response;
              });
        };

        return google::cloud::internal::AsyncRetryLoop(
            retry->clone(), backoff->clone(), Idempotency::kIdempotent, cq,
            std::move(call), std::move(current), RequestPlaceholder{},
            function_name);
      });

  auto pending = factory(std::move(request));
  std::string inv_bucket;
  std::string inv_object;
  if (p.request.has_write_object_spec()) {
    inv_bucket = p.request.write_object_spec().resource().bucket();
    inv_object = p.request.write_object_spec().resource().name();
  } else if (p.request.has_append_object_spec()) {
    inv_bucket = p.request.append_object_spec().bucket();
    inv_object = p.request.append_object_spec().object();
  }
  return pending.then(
      [w = WeakFromThis(), current, request = std::move(p.request),
       hash = std::move(hash_function), fa = std::move(factory),
       inv_bucket = std::move(inv_bucket),
       inv_object = std::move(inv_object)](auto f) mutable
          -> StatusOr<std::unique_ptr<storage::AsyncWriterConnection>> {
        auto rpc = f.get();
        if (!rpc) return std::move(rpc).status();
        std::unique_ptr<AsyncWriterConnectionImpl> impl;
        if (rpc->first_response.has_resource()) {
          impl = std::make_unique<AsyncWriterConnectionImpl>(
              current, request, std::move(rpc->stream), hash,
              rpc->first_response.resource(), false);
        } else {
          impl = std::make_unique<AsyncWriterConnectionImpl>(
              current, request, std::move(rpc->stream), hash,
              rpc->first_response.persisted_size(), false);
        }
        std::unique_ptr<storage::AsyncWriterConnection> writer =
            MakeWriterConnectionResumed(std::move(fa), std::move(impl),
                                        std::move(request), std::move(hash),
                                        rpc->first_response, *current);
        if (std::shared_ptr<AsyncConnectionImpl> const self = w.lock()) {
          writer = self->MaybeWrapWriterInvalidation(
              std::move(writer), std::move(inv_bucket), std::move(inv_object));
        }
        return writer;
      });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::StartUnbufferedUpload(UploadParams p) {
  InvalidateBidiCaches(p.request.write_object_spec().resource().bucket(),
                       p.request.write_object_spec().resource().name());
  auto current = internal::MakeImmutableOptions(std::move(p.options));

  auto response = StartResumableWrite(current, p.request);
  return response.then([w = WeakFromThis(), current = std::move(current),
                        request = std::move(p.request)](auto f) mutable {
    auto self = w.lock();
    if (auto self = w.lock()) {
      return self->StartUnbufferedUploadImpl(std::move(current),
                                             std::move(request), f.get());
    }
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>(
            internal::CancelledError("Cannot lock self", GCP_ERROR_INFO())));
  });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::StartBufferedUpload(UploadParams p) {
  auto current = internal::MakeImmutableOptions(p.options);
  auto async_write_object = [c = current, start = p.request,
                             w = WeakFromThis()](
                                std::string const& upload_id) mutable {
    auto query = google::storage::v2::QueryWriteStatusRequest{};
    query.set_upload_id(upload_id);
    *query.mutable_common_object_request_params() =
        start.common_object_request_params();
    if (auto self = w.lock()) return self->ResumeUpload(c, std::move(query));
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>{
            internal::CancelledError("Cannot lock self", GCP_ERROR_INFO())});
  };
  return StartUnbufferedUpload(std::move(p))
      .then([current = std::move(current),
             async_write_object = std::move(async_write_object)](auto f) mutable
                -> StatusOr<std::unique_ptr<storage::AsyncWriterConnection>> {
        auto w = f.get();
        if (!w) return std::move(w).status();
        auto factory = [upload_id = (*w)->UploadId(),
                        f = std::move(async_write_object)]() mutable {
          return f(upload_id);
        };
        return MakeWriterConnectionBuffered(std::move(factory), *std::move(w),
                                            *current);
      });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::ResumeUnbufferedUpload(ResumeUploadParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  return ResumeUpload(current, std::move(p.request));
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::ResumeBufferedUpload(ResumeUploadParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  // This is a factory to create unbuffered writer connections. We will call
  // it and wrap its result with a BufferedWriterConnection. Cleverly (too
  // cleverly?) this wrapper calls the factory again if it needs to resume an
  // upload.
  auto make_unbuffered = [c = current, query = p.request,
                          w = WeakFromThis()]() mutable {
    if (auto self = w.lock()) return self->ResumeUpload(c, std::move(query));
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>{
            internal::CancelledError("Cannot lock self", GCP_ERROR_INFO())});
  };

  auto f = make_unbuffered();
  return f.then(
      [current = std::move(current),
       make_unbuffered = std::move(make_unbuffered)](auto f) mutable
          -> StatusOr<std::unique_ptr<storage::AsyncWriterConnection>> {
        auto w = f.get();
        if (!w) return std::move(w).status();
        return MakeWriterConnectionBuffered(std::move(make_unbuffered),
                                            *std::move(w), *current);
      });
}

future<StatusOr<google::storage::v2::Object>>
AsyncConnectionImpl::ComposeObject(ComposeObjectParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto const idempotency =
      idempotency_policy(*current)->ComposeObject(p.request);
  auto call = [stub = stub_, id = invocation_id_generator_.MakeInvocationId()](
                  CompletionQueue& cq,
                  std::shared_ptr<grpc::ClientContext> context,
                  google::cloud::internal::ImmutableOptions options,
                  google::storage::v2::ComposeObjectRequest const& request) {
    ApplyUnaryRpcDeadline(*context, *options);
    AddIdempotencyToken(*context, id);
    return stub->AsyncComposeObject(cq, std::move(context), std::move(options),
                                    request);
  };
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  std::string const inv_bucket = p.request.destination().bucket();
  std::string const inv_object = p.request.destination().name();
  InvalidateBidiCaches(inv_bucket, inv_object);
  future<StatusOr<google::storage::v2::Object>> pending =
      google::cloud::internal::AsyncRetryLoop(
          std::move(retry), std::move(backoff), idempotency, cq_,
          std::move(call), current, std::move(p.request), __func__);
  if (!bidi_handle_cache_ && !bidi_stream_pool_) return pending;
  return pending.then([w = WeakFromThis(), inv_bucket, inv_object](
                          future<StatusOr<google::storage::v2::Object>> f) {
    StatusOr<google::storage::v2::Object> result = f.get();
    if (std::shared_ptr<AsyncConnectionImpl> const self = w.lock()) {
      self->InvalidateBidiCaches(inv_bucket, inv_object);
    }
    return result;
  });
}

future<Status> AsyncConnectionImpl::DeleteObject(DeleteObjectParams p) {
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto const idempotency =
      idempotency_policy(*current)->DeleteObject(p.request);
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  std::string const inv_bucket = p.request.bucket();
  std::string const inv_object = p.request.object();
  InvalidateBidiCaches(inv_bucket, inv_object);
  future<Status> pending = google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_,
      [stub = stub_, id = invocation_id_generator_.MakeInvocationId()](
          CompletionQueue& cq, std::shared_ptr<grpc::ClientContext> context,
          google::cloud::internal::ImmutableOptions options,
          google::storage::v2::DeleteObjectRequest const& proto) {
        ApplyUnaryRpcDeadline(*context, *options);
        AddIdempotencyToken(*context, id);
        return stub->AsyncDeleteObject(cq, std::move(context),
                                       std::move(options), proto);
      },
      std::move(current), std::move(p.request), __func__);
  if (!bidi_handle_cache_ && !bidi_stream_pool_) return pending;
  return pending.then(
      [w = WeakFromThis(), inv_bucket, inv_object](future<Status> f) {
        Status result = f.get();
        if (std::shared_ptr<AsyncConnectionImpl> const self = w.lock()) {
          self->InvalidateBidiCaches(inv_bucket, inv_object);
        }
        return result;
      });
}

std::shared_ptr<storage::AsyncRewriterConnection>
AsyncConnectionImpl::RewriteObject(RewriteObjectParams p) {
  std::string dst_bucket = p.request.destination_bucket();
  std::string dst_object = p.request.destination_name();
  InvalidateBidiCaches(dst_bucket, dst_object);
  auto current = internal::MakeImmutableOptions(std::move(p.options));

  std::shared_ptr<storage::AsyncRewriterConnection> rewriter =
      std::make_shared<RewriterConnectionImpl>(cq_, stub_, std::move(current),
                                               std::move(p.request));
  if (!bidi_handle_cache_ && !bidi_stream_pool_) return rewriter;
  std::weak_ptr<AsyncConnectionImpl> weak = WeakFromThis();
  InvalidateFn inv = [weak = std::move(weak)](std::string_view b,
                                              std::string_view o) {
    if (std::shared_ptr<AsyncConnectionImpl> const self = weak.lock()) {
      self->InvalidateBidiCaches(b, o);
    }
  };
  return std::make_shared<InvalidatingRewriterConnection>(
      std::move(rewriter), std::move(dst_bucket), std::move(dst_object),
      std::move(inv));
}

AsyncReaderConnectionFactory AsyncConnectionImpl::MakeReaderConnectionFactory(
    google::cloud::internal::ImmutableOptions current,
    google::storage::v2::ReadObjectRequest request,
    std::shared_ptr<storage::internal::HashFunction> hash_function) {
  using StreamingRpc = google::cloud::internal::AsyncStreamingReadRpc<
      google::storage::v2::ReadObjectResponse>;
  using StreamingRpcTimeout =
      google::cloud::internal::AsyncStreamingReadRpcTimeout<
          google::storage::v2::ReadObjectResponse>;

  // The bucket and object do not change across resumes, so format the resource
  // once.
  std::string const resource =
      RetryLogResource(request.bucket(), request.object());

  auto make_rpc = [stub = stub_](
                      CompletionQueue& cq,
                      std::shared_ptr<grpc::ClientContext> context,
                      google::cloud::internal::ImmutableOptions options,
                      google::storage::v2::ReadObjectRequest const& proto)
      -> future<StatusOr<std::unique_ptr<StreamingRpc>>> {
    auto timeout = ScaleStallTimeout(
        options->get<storage::DownloadStallTimeoutOption>(),
        options->get<storage::DownloadStallMinimumRateOption>(),
        google::storage::v2::ServiceConstants::MAX_READ_CHUNK_BYTES);
    auto rpc = stub->AsyncReadObject(cq, std::move(context), std::move(options),
                                     proto);
    rpc = std::make_unique<StreamingRpcTimeout>(cq, timeout, timeout,
                                                std::move(rpc));
    auto start = rpc->Start();
    return start.then([rpc = std::move(rpc)](auto f) mutable {
      if (f.get()) return make_ready_future(make_status_or(std::move(rpc)));
      auto pending = rpc->Finish();
      return pending.then([rpc = std::move(rpc)](auto f) mutable {
        // Extend the lifetime until Finish() completes, but not any longer.
        rpc.reset();
        auto status = f.get();
        return StatusOr<std::unique_ptr<StreamingRpc>>(std::move(status));
      });
    });
  };

  auto const* caller = __func__;
  return [caller, cq = cq_, current = std::move(current), resource,
          make_rpc = std::move(make_rpc),
          hash_function = std::move(hash_function),
          request = std::move(request)](storage::Generation generation,
                                        std::int64_t received_bytes) mutable {
    UpdateGeneration(request, std::move(generation));
    UpdateReadRange(request, received_bytes);

    // Make this mutable, because it is called only once and we can
    // `std::move()` the captured values.
    auto transform = [current, hash_function](auto f) mutable
        -> StatusOr<std::unique_ptr<storage::AsyncReaderConnection>> {
      auto rpc = f.get();
      if (!rpc) return std::move(rpc).status();
      return std::unique_ptr<storage::AsyncReaderConnection>(
          std::make_unique<AsyncReaderConnectionImpl>(
              std::move(current), *std::move(rpc), std::move(hash_function)));
    };

    auto retry = retry_policy(*current);
    auto backoff = backoff_policy(*current);
    // A fresh decorator per retry loop, so the attempt numbering restarts with
    // the loop and nothing is shared across threads.
    // Do not use `std::move()` for the captured variables, as we need to keep
    // such variables valid for all factory invocations.
    return google::cloud::internal::AsyncRetryLoop(
               std::make_unique<LoggingRetryPolicy>(
                   std::move(retry), "ReadObject/open", resource),
               std::move(backoff), Idempotency::kIdempotent, cq, make_rpc,
               current, request, caller)
        .then(std::move(transform));
  };
}

future<StatusOr<google::storage::v2::StartResumableWriteResponse>>
AsyncConnectionImpl::StartResumableWrite(
    internal::ImmutableOptions current,
    google::storage::v2::StartResumableWriteRequest request) {
  // Starting an upload is always idempotent. The side-effects, if any, are not
  // observable. That is, calling the RPC twice creates two upload sessions, but
  // there is no query, list, or any other RPC that can help you detect if the
  // first call ever happened. Not even billing, the upload id is free and
  // automatically garbage collected.
  auto const idempotency = Idempotency::kIdempotent;
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  return google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_,
      [stub = stub_](
          CompletionQueue& cq, std::shared_ptr<grpc::ClientContext> context,
          google::cloud::internal::ImmutableOptions options,
          google::storage::v2::StartResumableWriteRequest const& proto) {
        ApplyUnaryRpcDeadline(*context, *options);
        internal::ConfigureContext(*context, *options);
        return stub->AsyncStartResumableWrite(cq, std::move(context),
                                              std::move(options), proto);
      },
      std::move(current), std::move(request), __func__);
}

future<StatusOr<google::storage::v2::QueryWriteStatusResponse>>
AsyncConnectionImpl::QueryWriteStatus(
    internal::ImmutableOptions current,
    google::storage::v2::QueryWriteStatusRequest request) {
  // Starting a new upload is always idempotent. Any side-effects of early
  // attempts are not observable.
  auto const idempotency = Idempotency::kIdempotent;
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  return google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_,
      [stub = stub_](
          CompletionQueue& cq, std::shared_ptr<grpc::ClientContext> context,
          google::cloud::internal::ImmutableOptions options,
          google::storage::v2::QueryWriteStatusRequest const& proto) {
        ApplyUnaryRpcDeadline(*context, *options);
        google::cloud::internal::ConfigurePollContext(*context, *options);
        return stub->AsyncQueryWriteStatus(cq, std::move(context),
                                           std::move(options), proto);
      },
      std::move(current), std::move(request), __func__);
}

// Combines a call to QueryWriteStatus and creates an unbuffered upload.
future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::ResumeUpload(
    internal::ImmutableOptions current,
    google::storage::v2::QueryWriteStatusRequest query) {
  auto response = QueryWriteStatus(current, query);
  return response.then([w = WeakFromThis(), c = std::move(current),
                        q = std::move(query)](auto f) mutable {
    auto self = w.lock();
    if (auto self = w.lock()) {
      return self->ResumeUnbufferedUploadImpl(std::move(c), std::move(q),
                                              f.get());
    }
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>(
            internal::CancelledError("Cannot lock self", GCP_ERROR_INFO())));
  });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::StartUnbufferedUploadImpl(
    internal::ImmutableOptions current,
    google::storage::v2::StartResumableWriteRequest request,
    StatusOr<google::storage::v2::StartResumableWriteResponse> response) {
  if (!response) {
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>(
            std::move(response).status()));
  }
  auto hash_function =
      CreateHashFunction(*current, GetUploadChecksumSettings(*current));
  auto configure =
      [current, upload = response->upload_id()](grpc::ClientContext& context) {
        ApplyResumableUploadRoutingHeader(context, upload);
      };

  auto proto = google::storage::v2::BidiWriteObjectRequest{};
  proto.set_upload_id(*response->mutable_upload_id());
  *proto.mutable_common_object_request_params() =
      std::move(*request.mutable_common_object_request_params());

  return UnbufferedUploadImpl(std::move(current), std::move(configure),
                              std::move(proto), std::move(hash_function), 0);
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::ResumeUnbufferedUploadImpl(
    internal::ImmutableOptions current,
    google::storage::v2::QueryWriteStatusRequest query,
    StatusOr<google::storage::v2::QueryWriteStatusResponse> response) {
  if (!response) {
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>(
            std::move(response).status()));
  }
  if (response->has_resource()) {
    InvalidateBidiCaches(response->resource().bucket(),
                         response->resource().name());
    return make_ready_future(
        StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>(
            std::make_unique<AsyncWriterConnectionFinalized>(
                std::move(*query.mutable_upload_id()),
                std::move(*response->mutable_resource()))));
  }

  // In most cases computing a hash for a resumed upload is not feasible. We
  // lack the data to initialize the hash functions. The one exception is when
  // the upload resumes from the beginning of the file.
  auto hash_function = storage::internal::CreateNullHashFunction();
  if (response->persisted_size() == 0) {
    hash_function =
        CreateHashFunction(*current, GetUploadChecksumSettings(*current));
  }
  auto configure =
      [current, upload_id = query.upload_id()](grpc::ClientContext& context) {
        internal::ConfigureContext(context, *current);
        ApplyResumableUploadRoutingHeader(context, upload_id);
      };
  auto proto = google::storage::v2::BidiWriteObjectRequest{};
  proto.set_upload_id(std::move(*query.mutable_upload_id()));
  *proto.mutable_common_object_request_params() =
      std::move(*query.mutable_common_object_request_params());
  return UnbufferedUploadImpl(std::move(current), std::move(configure),
                              std::move(proto), std::move(hash_function),
                              response->persisted_size());
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::UnbufferedUploadImpl(
    internal::ImmutableOptions current,
    std::function<void(grpc::ClientContext&)> configure_context,
    google::storage::v2::BidiWriteObjectRequest request,
    std::shared_ptr<storage::internal::HashFunction> hash_function,
    std::int64_t persisted_size) {
  using StreamingRpc = AsyncWriterConnectionImpl::StreamingRpc;
  using StreamingRpcTimeout =
      google::cloud::internal::AsyncStreamingReadWriteRpcTimeout<
          google::storage::v2::BidiWriteObjectRequest,
          google::storage::v2::BidiWriteObjectResponse>;
  struct RequestPlaceholder {};

  auto call = [stub = stub_, configure_context = std::move(configure_context)](
                  CompletionQueue& cq,
                  std::shared_ptr<grpc::ClientContext> context,
                  google::cloud::internal::ImmutableOptions options,
                  RequestPlaceholder const&)
      -> future<StatusOr<std::unique_ptr<StreamingRpc>>> {
    configure_context(*context);
    auto timeout = ScaleStallTimeout(
        options->get<storage::TransferStallTimeoutOption>(),
        options->get<storage::TransferStallMinimumRateOption>(),
        google::storage::v2::ServiceConstants::MAX_WRITE_CHUNK_BYTES);
    auto rpc =
        stub->AsyncBidiWriteObject(cq, std::move(context), std::move(options));
    rpc = std::make_unique<StreamingRpcTimeout>(cq, timeout, timeout, timeout,
                                                std::move(rpc));
    auto start = rpc->Start();
    return start.then([rpc = std::move(rpc)](auto f) mutable {
      if (f.get()) return make_ready_future(make_status_or(std::move(rpc)));
      auto pending = rpc->Finish();
      return pending.then([rpc = std::move(rpc)](auto f) mutable {
        // Extend the lifetime until Finish() completes, but not any longer.
        rpc.reset();
        auto status = f.get();
        return StatusOr<std::unique_ptr<StreamingRpc>>(std::move(status));
      });
    });
  };

  std::string inv_bucket = request.has_write_object_spec()
                               ? request.write_object_spec().resource().bucket()
                               : std::string{};
  std::string inv_object = request.has_write_object_spec()
                               ? request.write_object_spec().resource().name()
                               : std::string{};
  auto transform = [w = WeakFromThis(), current, request = std::move(request),
                    persisted_size, hash = std::move(hash_function),
                    inv_bucket = std::move(inv_bucket),
                    inv_object = std::move(inv_object)](auto f) mutable
      -> StatusOr<std::unique_ptr<storage::AsyncWriterConnection>> {
    auto rpc = f.get();
    if (!rpc) return std::move(rpc).status();
    std::unique_ptr<storage::AsyncWriterConnection> writer =
        std::make_unique<AsyncWriterConnectionImpl>(
            current, std::move(request), *std::move(rpc), std::move(hash),
            persisted_size, true);
    if (std::shared_ptr<AsyncConnectionImpl> const self = w.lock()) {
      writer = self->MaybeWrapWriterInvalidation(
          std::move(writer), std::move(inv_bucket), std::move(inv_object));
    }
    return writer;
  };

  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  return google::cloud::internal::AsyncRetryLoop(
             std::move(retry), std::move(backoff), Idempotency::kIdempotent,
             cq_, std::move(call), std::move(current), RequestPlaceholder{},
             __func__)
      .then(std::move(transform));
}

std::shared_ptr<storage::AsyncConnection> MakeAsyncConnection(
    CompletionQueue cq, Options options) {
  options = DefaultOptionsAsync(std::move(options));
  EnableGrpcMetrics(options);
  auto p = CreateStorageStub(cq, options);
  return std::make_shared<AsyncConnectionImpl>(
      std::move(cq), std::move(p.first), std::move(p.second),
      std::move(options));
}

std::shared_ptr<storage::AsyncConnection> MakeAsyncConnection(
    CompletionQueue cq, std::shared_ptr<StorageStub> stub, Options options) {
  return std::make_shared<AsyncConnectionImpl>(
      std::move(cq), std::shared_ptr<GrpcChannelRefresh>{}, std::move(stub),
      std::move(options));
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
