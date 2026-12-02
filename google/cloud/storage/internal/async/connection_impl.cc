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

#include "google/cloud/storage/internal/async/connection_impl.h"
#include "google/cloud/storage/async/idempotency_policy.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/read_all.h"
#include "google/cloud/storage/async/reader.h"
#include "google/cloud/storage/async/resume_policy.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/bidi_open_cache.h"
#include "google/cloud/storage/internal/async/checksum_helpers.h"
#include "google/cloud/storage/internal/async/default_options.h"
#include "google/cloud/storage/internal/async/handle_redirect_error.h"
#include "google/cloud/storage/internal/async/insert_object.h"
#include "google/cloud/storage/internal/async/object_descriptor_impl.h"
#include "google/cloud/storage/internal/async/open_object.h"
#include "google/cloud/storage/internal/async/open_stream.h"
#include "google/cloud/storage/internal/async/options.h"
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
#include "google/cloud/storage/internal/hedged_read_metrics.h"
#include "google/cloud/storage/internal/retry_logging.h"
#include "google/cloud/storage/internal/storage_stub.h"
#include "google/cloud/storage/internal/storage_stub_factory.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/async_read_write_stream_timeout.h"
#include "google/cloud/internal/async_retry_loop.h"
#include "google/cloud/internal/async_streaming_read_rpc_timeout.h"
#include "google/cloud/internal/async_streaming_write_rpc_timeout.h"
#include "google/cloud/internal/getenv.h"
#include "google/cloud/internal/make_status.h"
#include "absl/container/inlined_vector.h"
#include <grpcpp/grpcpp.h>
#include <opentelemetry/metrics/provider.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <utility>
#include <vector>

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
    char const* function_name, OpenLogging logging,
    std::shared_ptr<std::atomic<std::int64_t>> wire_open_rpcs = {}) {
  return OpenStreamFactory(
      [stub = std::move(stub), cq = std::move(cq), retry = std::move(retry),
       backoff = std::move(backoff), current = std::move(current),
       function_name, logging,
       wire_open_rpcs = std::move(wire_open_rpcs)](
          google::storage::v2::BidiReadObjectRequest request) {
        struct DummyRequest {};

        std::string resource =
            logging == OpenLogging::kEnabled
                ? RetryLogResource(request.read_object_spec().bucket(),
                                   request.read_object_spec().object())
                : std::string{};
        auto req_state =
            std::make_shared<google::storage::v2::BidiReadObjectRequest>(
                std::move(request));
        auto call = [stub, req_state, wire_open_rpcs](
                        CompletionQueue& cq,
                        std::shared_ptr<grpc::ClientContext> context,
                        google::cloud::internal::ImmutableOptions options,
                        DummyRequest const&) mutable {
          if (wire_open_rpcs) {
            wire_open_rpcs->fetch_add(1, std::memory_order_relaxed);
          }
          auto open = std::make_shared<OpenObject>(
              *stub, cq, std::move(context), std::move(options), *req_state);
          // Extend the lifetime of the coroutine until it finishes.
          return open->Call().then([open, req_state](auto f) mutable {
            open.reset();
            auto response = f.get();
            if (response) {
              auto resolved = req_state->read_object_spec();
              if (response->first_response.has_read_handle() &&
                  !response->first_response.read_handle().handle().empty()) {
                *resolved.mutable_read_handle() =
                    response->first_response.read_handle();
              }
              response->resolved_spec = std::move(resolved);
              return response;
            }
            ApplyRedirectErrors(*req_state->mutable_read_object_spec(),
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

}  // namespace

struct AsyncHedgeBudget {
  std::int64_t const max_concurrent;
  std::int64_t const max_total;
  std::atomic<std::int64_t> active_concurrent{0};
  std::atomic<std::int64_t> total_granted{0};

  AsyncHedgeBudget(std::int64_t mc, std::int64_t mt)
      : max_concurrent(mc), max_total(mt) {}

  bool IsTotalBudgetSpent() const {
    return max_total > 0 &&
           total_granted.load(std::memory_order_relaxed) >= max_total;
  }

  bool TryAcquire() {
    if (IsTotalBudgetSpent()) return false;
    if (max_concurrent > 0) {
      std::int64_t cur = active_concurrent.load(std::memory_order_relaxed);
      do {
        if (cur >= max_concurrent) return false;
      } while (!active_concurrent.compare_exchange_weak(
          cur, cur + 1, std::memory_order_relaxed));
    }
    if (max_total > 0) {
      std::int64_t granted = total_granted.load(std::memory_order_relaxed);
      do {
        if (granted >= max_total) {
          ReleaseSlot();
          return false;
        }
      } while (!total_granted.compare_exchange_weak(
          granted, granted + 1, std::memory_order_relaxed));
    }
    return true;
  }

  void ReleaseSlot() {
    if (max_concurrent > 0) {
      active_concurrent.fetch_sub(1, std::memory_order_relaxed);
    }
  }
};

struct HedgedOpenState;

class AsyncHedgeTimerQueue {
 public:
  explicit AsyncHedgeTimerQueue(CompletionQueue cq)
      : cq_(std::move(cq)), thread_([this] { Run(); }) {}

  ~AsyncHedgeTimerQueue() {
    {
      std::lock_guard<std::mutex> lk(mu_);
      shutdown_ = true;
    }
    cv_.notify_one();
    if (thread_.joinable()) thread_.join();
  }

  void Schedule(std::chrono::steady_clock::time_point deadline,
                std::weak_ptr<HedgedOpenState> state, int hedge_idx) {
    std::unique_lock<std::mutex> lk(mu_);
    if (shutdown_) return;
    while (!queue_.empty() && queue_.front().state.expired()) {
      queue_.pop_front();
    }
    bool const notify = queue_.empty() || deadline < queue_.front().deadline;
    queue_.push_back(Entry{deadline, std::move(state), hedge_idx});
    if (notify) {
      lk.unlock();
      cv_.notify_one();
    }
  }

 private:
  struct Entry {
    std::chrono::steady_clock::time_point deadline;
    std::weak_ptr<HedgedOpenState> state;
    int hedge_idx;
  };

  void Run();

  CompletionQueue cq_;
  std::mutex mu_;
  std::condition_variable cv_;
  std::deque<Entry> queue_;
  bool shutdown_ = false;
  std::thread thread_;
};

struct HedgedOpenState : public std::enable_shared_from_this<HedgedOpenState> {
  CompletionQueue cq;
  OpenStreamFactory factory;
  google::storage::v2::BidiReadObjectRequest initial_request;
  std::chrono::milliseconds delay;
  int max_hedges;
  std::shared_ptr<storage::internal::HedgedReadMetrics> metrics;
  std::shared_ptr<AsyncHedgeBudget> budget;
  std::shared_ptr<AsyncHedgeTimerQueue> timer_queue;

  promise<StatusOr<OpenStreamResult>> result_promise;
  std::atomic<bool> resolved{false};
  std::atomic<int> active_attempts{0};

  std::mutex mu;
  Status primary_error;                           // GUARDED_BY(mu)
  Status last_error;                              // GUARDED_BY(mu)
  future<void> timer_future;                      // GUARDED_BY(mu)
  absl::InlinedVector<future<void>, 4> attempts;  // GUARDED_BY(mu)

  HedgedOpenState(CompletionQueue c, OpenStreamFactory f,
                  google::storage::v2::BidiReadObjectRequest req,
                  std::chrono::milliseconds d, int mh,
                  std::shared_ptr<storage::internal::HedgedReadMetrics> m,
                  std::shared_ptr<AsyncHedgeBudget> b,
                  std::shared_ptr<AsyncHedgeTimerQueue> tq)
      : cq(std::move(c)),
        factory(std::move(f)),
        initial_request(std::move(req)),
        delay(d),
        max_hedges(mh),
        metrics(std::move(m)),
        budget(std::move(b)),
        timer_queue(std::move(tq)) {
    attempts.resize(static_cast<std::size_t>(max_hedges) + 1);
  }

  bool TryClaim() {
    bool expected = false;
    return resolved.compare_exchange_strong(expected, true,
                                            std::memory_order_acq_rel);
  }

  Status FinalError() {
    std::lock_guard<std::mutex> lk(mu);
    if (!primary_error.ok()) return primary_error;
    return last_error;
  }

  void CancelAllExcept(int winner_idx) {
    future<void> timer_to_cancel;
    absl::InlinedVector<future<void>, 4> to_cancel;
    {
      std::lock_guard<std::mutex> lk(mu);
      timer_to_cancel = std::move(timer_future);
      for (std::size_t i = 0; i < attempts.size(); ++i) {
        if (static_cast<int>(i) != winner_idx && attempts[i].valid()) {
          to_cancel.push_back(std::move(attempts[i]));
        } else {
          attempts[i] = future<void>{};
        }
      }
    }
    if (timer_to_cancel.valid()) timer_to_cancel.cancel();
    for (auto& f : to_cancel) f.cancel();
  }

  void StartAttempt(int attempt_idx, bool has_budget_slot) {
    auto pending = factory(initial_request);
    auto self = shared_from_this();
    auto tracked = pending.then(
        [self, attempt_idx, has_budget_slot](
            future<StatusOr<OpenStreamResult>> f) {
          self->OnAttemptDone(attempt_idx, has_budget_slot, f.get());
        });
    bool already_resolved = false;
    {
      std::lock_guard<std::mutex> lk(mu);
      already_resolved = resolved.load(std::memory_order_acquire);
      if (!already_resolved &&
          static_cast<std::size_t>(attempt_idx) < attempts.size()) {
        attempts[attempt_idx] = std::move(tracked);
      }
    }
    if (already_resolved && tracked.valid()) {
      tracked.cancel();
    }
  }

  void ScheduleTimer(int next_hedge_idx) {
    if (next_hedge_idx > max_hedges) return;
    if (resolved.load(std::memory_order_acquire)) return;
    if (timer_queue) {
      timer_queue->Schedule(std::chrono::steady_clock::now() + delay,
                            weak_from_this(), next_hedge_idx);
      return;
    }
    auto self = shared_from_this();
    auto tf = cq.MakeRelativeTimer(delay).then(
        [self, next_hedge_idx](
            future<StatusOr<std::chrono::system_clock::time_point>> f) {
          self->OnTimer(next_hedge_idx, f.get());
        });
    bool already_resolved = false;
    {
      std::lock_guard<std::mutex> lk(mu);
      already_resolved = resolved.load(std::memory_order_acquire);
      if (!already_resolved) {
        timer_future = std::move(tf);
      }
    }
    if (already_resolved && tf.valid()) {
      tf.cancel();
    }
  }

  void OnTimer(int hedge_idx,
               StatusOr<std::chrono::system_clock::time_point> const& tp) {
    if (!tp.ok() || resolved.load(std::memory_order_acquire)) return;
    if (budget && !budget->TryAcquire()) {
      if (!budget->IsTotalBudgetSpent() &&
          delay > std::chrono::milliseconds::zero()) {
        ScheduleTimer(hedge_idx);
      }
      return;
    }
    {
      std::lock_guard<std::mutex> lk(mu);
      if (resolved.load(std::memory_order_acquire)) {
        if (budget) budget->ReleaseSlot();
        return;
      }
      active_attempts.fetch_add(1, std::memory_order_acq_rel);
    }
    if (metrics) metrics->OnHedgeDispatched();
    StartAttempt(hedge_idx, /*has_budget_slot=*/budget != nullptr);
    if (hedge_idx < max_hedges) {
      ScheduleTimer(hedge_idx + 1);
    }
  }

  void OnAttemptDone(int attempt_idx, bool has_budget_slot,
                     StatusOr<OpenStreamResult> result) {
    if (has_budget_slot && budget) {
      budget->ReleaseSlot();
    }
    bool const is_primary = (attempt_idx == 0);
    if (result.ok()) {
      if (TryClaim()) {
        if (!is_primary && metrics) metrics->OnHedgeWon();
        CancelAllExcept(attempt_idx);
        result_promise.set_value(std::move(result));
      } else {
        if (result->stream) result->stream->Cancel();
      }
      return;
    }

    Status status = std::move(result).status();
    bool const permanent =
        is_primary &&
        storage::internal::AsyncStatusTraits::IsPermanentFailure(status) &&
        status.code() != StatusCode::kCancelled;
    int remaining = 0;
    {
      std::lock_guard<std::mutex> lk(mu);
      if (is_primary) {
        primary_error = std::move(status);
      } else {
        last_error = std::move(status);
      }
      remaining = active_attempts.fetch_sub(1, std::memory_order_acq_rel) - 1;
    }
    if (permanent && TryClaim()) {
      CancelAllExcept(attempt_idx);
      result_promise.set_value(FinalError());
      return;
    }
    if (remaining == 0) {
      if (TryClaim()) {
        CancelAllExcept(attempt_idx);
        result_promise.set_value(FinalError());
      }
    }
  }
};

void AsyncHedgeTimerQueue::Run() {
  std::unique_lock<std::mutex> lk(mu_);
  while (!shutdown_) {
    while (!queue_.empty() && queue_.front().state.expired()) {
      queue_.pop_front();
    }
    if (queue_.empty()) {
      cv_.wait(lk, [this] { return shutdown_ || !queue_.empty(); });
      continue;
    }
    auto const now = std::chrono::steady_clock::now();
    if (queue_.front().deadline > now) {
      auto const wait_until = queue_.front().deadline;
      cv_.wait_until(lk, wait_until);
      continue;
    }
    auto entry = std::move(queue_.front());
    queue_.pop_front();
    auto state = entry.state.lock();
    if (!state || state->resolved.load(std::memory_order_acquire)) {
      continue;
    }
    lk.unlock();
    auto const tp = std::chrono::system_clock::now();
    cq_.RunAsync([s = std::move(state), idx = entry.hedge_idx, tp]() mutable {
      s->OnTimer(idx, StatusOr<std::chrono::system_clock::time_point>(tp));
    });
    lk.lock();
  }
}

namespace {

std::shared_ptr<AsyncHedgeBudget> MakeAsyncHedgeBudget(Options const& options) {
  auto const max_concurrent =
      options.has<storage_experimental::MaxConcurrentHedgesOption>()
          ? options.get<storage_experimental::MaxConcurrentHedgesOption>()
          : std::int64_t{0};
  auto const max_total =
      options.has<storage_experimental::MaxTotalHedgesOption>()
          ? options.get<storage_experimental::MaxTotalHedgesOption>()
          : std::int64_t{0};
  return std::make_shared<AsyncHedgeBudget>(max_concurrent, max_total);
}

future<StatusOr<OpenStreamResult>> HedgedOpenStream(
    CompletionQueue const& cq, OpenStreamFactory const& factory,
    google::storage::v2::BidiReadObjectRequest initial_request,
    std::chrono::milliseconds delay, int max_hedges,
    std::shared_ptr<storage::internal::HedgedReadMetrics> metrics,
    std::shared_ptr<AsyncHedgeBudget> budget,
    std::shared_ptr<AsyncHedgeTimerQueue> timer_queue) {
  auto state = std::make_shared<HedgedOpenState>(
      cq, factory, std::move(initial_request), delay, max_hedges,
      std::move(metrics), std::move(budget), std::move(timer_queue));
  std::weak_ptr<HedgedOpenState> weak(state);
  state->result_promise = promise<StatusOr<OpenStreamResult>>([weak] {
    if (auto self = weak.lock()) {
      if (self->TryClaim()) {
        self->CancelAllExcept(-1);
        self->result_promise.set_value(google::cloud::internal::CancelledError(
            "Hedged Open() cancelled by caller", GCP_ERROR_INFO()));
      }
    }
  });
  auto fut = state->result_promise.get_future();
  state->active_attempts.store(1, std::memory_order_relaxed);
  state->StartAttempt(0, /*has_budget_slot=*/false);
  state->ScheduleTimer(1);
  return fut;
}

}  // namespace

AsyncConnectionImpl::AsyncConnectionImpl(
    CompletionQueue cq, std::shared_ptr<GrpcChannelRefresh> refresh,
    std::shared_ptr<StorageStub> stub, Options options)
    : cq_(std::move(cq)),
      refresh_(std::move(refresh)),
      stub_(std::move(stub)),
      options_(std::move(options)),
      bidi_open_cache_(BidiOpenCache::Create(cq_, options_)) {
  if (options_.has<storage_experimental::EnableReadHedgingOption>() &&
      options_.get<storage_experimental::EnableReadHedgingOption>()) {
    hedged_read_metrics_ =
        std::make_shared<storage::internal::HedgedReadMetrics>(
            opentelemetry::metrics::Provider::GetMeterProvider());
    hedge_budget_ = MakeAsyncHedgeBudget(options_);
    hedge_timer_queue_ = std::make_shared<AsyncHedgeTimerQueue>(cq_);
  }
}

AsyncConnectionImpl::~AsyncConnectionImpl() {
  if (bidi_open_cache_) {
    bidi_open_cache_->Shutdown();
  }
  if (hedge_budget_) {
    auto v = google::cloud::internal::GetEnv("GOOGLE_CLOUD_CPP_ENABLE_CLOG");
    if (v.has_value() && !v->empty()) {
      std::fprintf(stderr, "[gcs-open-hedge-summary] total_granted=%lld\n",
                   static_cast<long long>(hedge_budget_->total_granted.load(
                       std::memory_order_relaxed)));
    }
  }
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
  std::string inv_bucket;
  std::string inv_object;
  if (bidi_open_cache_ && p.request.has_write_object_spec() &&
      p.request.write_object_spec().has_resource()) {
    inv_bucket = p.request.write_object_spec().resource().bucket();
    inv_object = p.request.write_object_spec().resource().name();
    bidi_open_cache_->InvalidateObject(inv_bucket, inv_object);
  }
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
  auto result = google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_, std::move(call),
      std::move(current), std::move(request), __func__);
  if (bidi_open_cache_ && !inv_object.empty()) {
    std::weak_ptr<BidiOpenCache> weak_cache = bidi_open_cache_;
    return result.then(
        [weak_cache, inv_bucket = std::move(inv_bucket),
         inv_object = std::move(inv_object)](auto f) mutable {
          auto res = f.get();
          if (auto c = weak_cache.lock()) {
            c->InvalidateObject(inv_bucket, inv_object);
          }
          return res;
        });
  }
  return result;
}

future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>
AsyncConnectionImpl::Open(OpenParams p) {
  // P1-5 fast path: check Tier-B idle stream pool before allocating retry,
  // backoff, hedging, and factory closures.
  if (bidi_open_cache_) {
    if (auto fast_hit =
            bidi_open_cache_->TryFastCheckout(p.read_spec, p.options)) {
      return *std::move(fast_hit);
    }
  }
  auto current = internal::MakeImmutableOptions(p.options);
  auto const* function_name = __func__;
  bool const enable_hedging =
      current->has<storage_experimental::EnableReadHedgingOption>() &&
      current->get<storage_experimental::EnableReadHedgingOption>();
  int const max_hedges =
      current->has<storage_experimental::MaxReadHedgesOption>()
          ? current->get<storage_experimental::MaxReadHedgesOption>()
          : 2;
  auto const hedge_delay =
      current->has<storage_experimental::ReadHedgeDelayOption>()
          ? current->get<storage_experimental::ReadHedgeDelayOption>()
          : std::chrono::milliseconds(500);

  std::shared_ptr<AsyncHedgeBudget> budget;
  std::shared_ptr<storage::internal::HedgedReadMetrics> metrics;
  std::shared_ptr<AsyncHedgeTimerQueue> timer_queue;
  if (enable_hedging && max_hedges > 0) {
    std::lock_guard<std::mutex> lk(hedge_init_mu_);
    if (!hedge_budget_) {
      hedge_budget_ = MakeAsyncHedgeBudget(*current);
    }
    if (!hedged_read_metrics_) {
      hedged_read_metrics_ =
          std::make_shared<storage::internal::HedgedReadMetrics>(
              opentelemetry::metrics::Provider::GetMeterProvider());
    }
    if (!hedge_timer_queue_) {
      hedge_timer_queue_ = std::make_shared<AsyncHedgeTimerQueue>(cq_);
    }
    budget = hedge_budget_;
    metrics = hedged_read_metrics_;
    timer_queue = hedge_timer_queue_;
  }

  auto wire_counter =
      bidi_open_cache_ ? bidi_open_cache_->wire_open_rpcs_counter() : nullptr;

  auto retry =
      std::shared_ptr<storage::AsyncRetryPolicy>(retry_policy(*current));
  auto backoff =
      std::shared_ptr<storage::BackoffPolicy>(backoff_policy(*current));
  // The application is waiting on this open, so its retries are reported. So
  // are the descriptor's, with one exception below.
  auto factory = MakeOpenStreamFactory(stub_, cq_, retry, backoff, current,
                                       function_name, OpenLogging::kEnabled,
                                       wire_counter);
  // Used only when the descriptor re-opens a stream that ended cleanly: see
  // `MakeOpenStreamFactory()` and `ObjectDescriptorImpl`.
  auto clean_resume_factory = MakeOpenStreamFactory(
      stub_, cq_, std::move(retry), std::move(backoff), current, function_name,
      OpenLogging::kDisabled, wire_counter);

  auto wire_open =
      [cq = cq_, factory, current, enable_hedging, max_hedges, hedge_delay,
       metrics = std::move(metrics), budget = std::move(budget),
       timer_queue = std::move(timer_queue)](
          google::storage::v2::BidiReadObjectSpec spec) mutable
      -> future<StatusOr<OpenStreamResult>> {
    auto initial_request = google::storage::v2::BidiReadObjectRequest{};
    *initial_request.mutable_read_object_spec() = std::move(spec);
    if (current->has<ReadRangesOption>()) {
      auto const& ranges = current->get<ReadRangesOption>();
      for (auto const& r : DeduplicateRanges(ranges)) {
        auto* proto_range = initial_request.add_read_ranges();
        proto_range->set_read_offset(r.config.offset);
        proto_range->set_read_length(r.config.length);
        proto_range->set_read_id(r.read_id);
      }
    }
    bool const should_hedge =
        enable_hedging && max_hedges > 0 &&
        (!budget || !budget->IsTotalBudgetSpent());
    if (should_hedge) {
      return HedgedOpenStream(cq, factory, std::move(initial_request),
                              hedge_delay, max_hedges, metrics, budget,
                              timer_queue);
    }
    return factory(std::move(initial_request));
  };

  auto refresh = refresh_;
  auto build_descriptor =
      [factory = std::move(factory),
       clean_resume_factory = std::move(clean_resume_factory),
       refresh = std::move(refresh)](
          google::storage::v2::BidiReadObjectSpec effective_spec,
          OpenStreamResult result,
          Options opts) mutable -> std::shared_ptr<ObjectDescriptorImpl> {
    auto resume_policy = opts.get<storage::ResumePolicyOption>()();
    auto transport_ok = [refresh] {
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
        std::move(resume_policy), factory, clean_resume_factory,
        std::move(effective_spec), std::move(result.stream), std::move(opts),
        std::move(transport_ok), result.timings);
    impl->Start(std::move(result.first_response));
    return impl;
  };

  if (bidi_open_cache_) {
    return bidi_open_cache_->Open(std::move(p.read_spec), std::move(p.options),
                                  std::move(wire_open),
                                  std::move(build_descriptor));
  }

  using ReturnType = std::shared_ptr<storage::ObjectDescriptorConnection>;
  auto read_spec = std::move(p.read_spec);
  return wire_open(read_spec).then(
      [build_descriptor = std::move(build_descriptor),
       read_spec = std::move(read_spec),
       options = std::move(p.options)](auto f) mutable -> StatusOr<ReturnType> {
        auto result = f.get();
        if (!result) return std::move(result).status();
        auto effective_spec = !result->resolved_spec.bucket().empty()
                                  ? result->resolved_spec
                                  : read_spec;
        return ReturnType(build_descriptor(
            std::move(effective_spec), std::move(*result), std::move(options)));
      });
}

future<Status> AsyncConnectionImpl::WarmUp(WarmUpParams p) {
  auto initial_request = google::storage::v2::BidiReadObjectRequest{};
  *initial_request.mutable_read_object_spec() = std::move(p.read_spec);
  if (initial_request.read_object_spec().object().empty()) {
    initial_request.mutable_read_object_spec()->set_object(
        "__gcs_sdk_warmup_nonexistent_object__");
  }
  if (initial_request.read_object_spec().generation() == 0) {
    initial_request.mutable_read_object_spec()->set_generation(1);
  }
  auto const num_channels =
      (std::max)(1, p.options.get<GrpcNumChannelsOption>());
  auto current = internal::MakeImmutableOptions(std::move(p.options));

  struct SharedState {
    std::atomic<int> remaining;
    std::atomic<int> successes{0};
    std::mutex mu;
    Status first_error;
    promise<Status> done;
    explicit SharedState(int n) : remaining(n) {}
  };
  auto state = std::make_shared<SharedState>(num_channels);
  auto result_future = state->done.get_future();

  auto const* function_name = __func__;
  for (int i = 0; i < num_channels; ++i) {
    auto request = initial_request;
    struct DummyRequest {};
    auto call = [stub = stub_, request = std::move(request)](
                    CompletionQueue& cq,
                    std::shared_ptr<grpc::ClientContext> context,
                    google::cloud::internal::ImmutableOptions options,
                    DummyRequest const&) mutable {
      auto open = std::make_shared<OpenObject>(
          *stub, cq, std::move(context), std::move(options), request);
      return open->Call().then([open, &request](auto f) mutable {
        open.reset();
        auto response = f.get();
        if (response) return response;
        ApplyRedirectErrors(*request.mutable_read_object_spec(),
                            ExtractGrpcStatus(response.status()));
        return response;
      });
    };

    auto retry =
        storage::LimitedTimeAsyncRetryPolicy(std::chrono::seconds(10)).clone();
    auto backoff = backoff_policy(*current);
    google::cloud::internal::AsyncRetryLoop(
        std::move(retry), std::move(backoff), Idempotency::kIdempotent, cq_,
        std::move(call), current, DummyRequest{}, function_name)
        .then([state](auto f) {
          auto res = f.get();
          Status s;
          if (res.ok()) {
            res->stream->Cancel();
            s = Status{};
          } else if (res.status().code() == StatusCode::kNotFound) {
            s = Status{};
          } else {
            s = std::move(res).status();
          }
          if (s.ok()) {
            state->successes.fetch_add(1, std::memory_order_relaxed);
          } else {
            std::lock_guard<std::mutex> lk(state->mu);
            if (state->first_error.ok()) state->first_error = std::move(s);
          }
          if (state->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            if (state->successes.load(std::memory_order_relaxed) > 0) {
              state->done.set_value(Status{});
            } else {
              std::lock_guard<std::mutex> lk(state->mu);
              state->done.set_value(std::move(state->first_error));
            }
          }
        });
  }
  return result_future;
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
  if (bidi_open_cache_) {
    if (p.request.has_write_object_spec() &&
        p.request.write_object_spec().has_resource()) {
      bidi_open_cache_->InvalidateObject(
          p.request.write_object_spec().resource().bucket(),
          p.request.write_object_spec().resource().name());
    } else if (p.request.has_append_object_spec()) {
      bidi_open_cache_->InvalidateObject(
          p.request.append_object_spec().bucket(),
          p.request.append_object_spec().object());
    }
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
  return pending.then(
      [current, request = std::move(p.request), hash = std::move(hash_function),
       fa = std::move(factory)](auto f) mutable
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
        return MakeWriterConnectionResumed(std::move(fa), std::move(impl),
                                           std::move(request), std::move(hash),
                                           rpc->first_response, *current);
      });
}

future<StatusOr<std::unique_ptr<storage::AsyncWriterConnection>>>
AsyncConnectionImpl::StartUnbufferedUpload(UploadParams p) {
  if (bidi_open_cache_ && p.request.has_write_object_spec() &&
      p.request.write_object_spec().has_resource()) {
    bidi_open_cache_->InvalidateObject(
        p.request.write_object_spec().resource().bucket(),
        p.request.write_object_spec().resource().name());
  }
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
  return f.then([current = std::move(current),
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
  std::string inv_bucket;
  std::string inv_object;
  if (bidi_open_cache_ && p.request.has_destination()) {
    inv_bucket = p.request.destination().bucket();
    inv_object = p.request.destination().name();
    bidi_open_cache_->InvalidateObject(inv_bucket, inv_object);
  }
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto const idempotency =
      idempotency_policy(*current)->ComposeObject(p.request);
  auto call = [stub = stub_, id = invocation_id_generator_.MakeInvocationId()](
                  CompletionQueue& cq,
                  std::shared_ptr<grpc::ClientContext> context,
                  google::cloud::internal::ImmutableOptions options,
                  google::storage::v2::ComposeObjectRequest const& request) {
    AddIdempotencyToken(*context, id);
    return stub->AsyncComposeObject(cq, std::move(context), std::move(options),
                                    request);
  };
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  auto result = google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_, std::move(call),
      current, std::move(p.request), __func__);
  if (bidi_open_cache_ && !inv_object.empty()) {
    std::weak_ptr<BidiOpenCache> weak_cache = bidi_open_cache_;
    return result.then(
        [weak_cache, inv_bucket = std::move(inv_bucket),
         inv_object = std::move(inv_object)](auto f) mutable {
          auto res = f.get();
          if (auto c = weak_cache.lock()) {
            c->InvalidateObject(inv_bucket, inv_object);
          }
          return res;
        });
  }
  return result;
}

future<Status> AsyncConnectionImpl::DeleteObject(DeleteObjectParams p) {
  std::string inv_bucket;
  std::string inv_object;
  if (bidi_open_cache_) {
    inv_bucket = p.request.bucket();
    inv_object = p.request.object();
    bidi_open_cache_->InvalidateObject(inv_bucket, inv_object);
  }
  auto current = internal::MakeImmutableOptions(std::move(p.options));
  auto const idempotency =
      idempotency_policy(*current)->DeleteObject(p.request);
  auto retry = retry_policy(*current);
  auto backoff = backoff_policy(*current);
  auto result = google::cloud::internal::AsyncRetryLoop(
      std::move(retry), std::move(backoff), idempotency, cq_,
      [stub = stub_, id = invocation_id_generator_.MakeInvocationId()](
          CompletionQueue& cq, std::shared_ptr<grpc::ClientContext> context,
          google::cloud::internal::ImmutableOptions options,
          google::storage::v2::DeleteObjectRequest const& proto) {
        AddIdempotencyToken(*context, id);
        return stub->AsyncDeleteObject(cq, std::move(context),
                                       std::move(options), proto);
      },
      std::move(current), std::move(p.request), __func__);
  if (bidi_open_cache_ && !inv_object.empty()) {
    std::weak_ptr<BidiOpenCache> weak_cache = bidi_open_cache_;
    return result.then(
        [weak_cache, inv_bucket = std::move(inv_bucket),
         inv_object = std::move(inv_object)](auto f) mutable {
          auto res = f.get();
          if (auto c = weak_cache.lock()) {
            c->InvalidateObject(inv_bucket, inv_object);
          }
          return res;
        });
  }
  return result;
}

std::shared_ptr<storage::AsyncRewriterConnection>
AsyncConnectionImpl::RewriteObject(RewriteObjectParams p) {
  if (bidi_open_cache_) {
    bidi_open_cache_->InvalidateObject(p.request.destination_bucket(),
                                       p.request.destination_name());
  }
  auto current = internal::MakeImmutableOptions(std::move(p.options));

  return std::make_shared<RewriterConnectionImpl>(
      cq_, stub_, std::move(current), std::move(p.request));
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

  auto transform = [current, request = std::move(request), persisted_size,
                    hash = std::move(hash_function)](auto f) mutable
      -> StatusOr<std::unique_ptr<storage::AsyncWriterConnection>> {
    auto rpc = f.get();
    if (!rpc) return std::move(rpc).status();
    return std::unique_ptr<storage::AsyncWriterConnection>(
        std::make_unique<AsyncWriterConnectionImpl>(
            current, std::move(request), *std::move(rpc), std::move(hash),
            persisted_size, true));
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
