// Pre-flight verification & concurrency stress suite for BidiOpenCache POC (v13)
// and all 7 prerequisite SDK bugfixes.

#include "google/cloud/storage/async/client.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/async/retry_policy.h"
#include "google/cloud/storage/internal/async/bidi_open_cache.h"
#include "google/cloud/storage/internal/async/connection_impl.h"
#include "google/cloud/storage/internal/async/default_options.h"
#include "google/cloud/storage/internal/async/read_range.h"
#include "google/cloud/storage/internal/crc32c.h"
#include "google/cloud/storage/internal/grpc/ctype_cord_workaround.h"
#include "google/cloud/storage/internal/hash_function_impl.h"
#include "google/cloud/storage/internal/hash_validator_impl.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/storage/testing/mock_storage_stub.h"
#include "google/cloud/common_options.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/background_threads_impl.h"
#include "google/cloud/internal/make_status.h"
#include "google/cloud/internal/status_payload_keys.h"
#include "google/rpc/status.pb.h"
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace gcs = ::google::cloud::storage;
namespace gcs_ex = ::google::cloud::storage_experimental;
namespace gcs_internal = ::google::cloud::storage_internal;
using ::google::cloud::CompletionQueue;
using ::google::cloud::future;
using ::google::cloud::make_ready_future;
using ::google::cloud::Options;
using ::google::cloud::promise;
using ::google::cloud::Status;
using ::google::cloud::StatusCode;
using ::google::cloud::StatusOr;
using ::google::storage::v2::BidiReadObjectRedirectedError;
using ::google::storage::v2::BidiReadObjectRequest;
using ::google::storage::v2::BidiReadObjectResponse;

namespace {

// Thread-safe controllable fake BidiReadObject stream backed by CompletionQueue.
class FakeBidiStream
    : public google::cloud::AsyncStreamingReadWriteRpc<BidiReadObjectRequest,
                                                       BidiReadObjectResponse>,
      public std::enable_shared_from_this<FakeBidiStream> {
 public:
  struct Config {
    std::string payload = "0123456789abcdef0123456789abcdef";
    std::int64_t generation = 42;
    std::string issue_read_handle;
    bool omit_metadata_when_handle_present = false;
    Status fail_if_handle_equals_status;
    std::string fail_if_handle_equals;
    Status redirect_once_status;
    bool stall_reads_forever = false;
    bool ignore_writes_done = false;
    int delay_eof_after_writes_done_ms = 0;
    int delay_open_response_ms = 0;
  };

  FakeBidiStream(CompletionQueue cq, Config cfg,
                 std::shared_ptr<std::atomic<int>> cancel_calls,
                 std::shared_ptr<std::atomic<int>> writes_done_calls,
                 std::shared_ptr<std::atomic<int>> finish_calls,
                 std::shared_ptr<std::atomic<int>> contract_violations,
                 std::shared_ptr<std::mutex> req_mu,
                 std::shared_ptr<std::vector<BidiReadObjectRequest>> seen_reqs)
      : cq_(std::move(cq)),
        cfg_(std::move(cfg)),
        cancel_calls_(std::move(cancel_calls)),
        writes_done_calls_(std::move(writes_done_calls)),
        finish_calls_(std::move(finish_calls)),
        contract_violations_(std::move(contract_violations)),
        req_mu_(std::move(req_mu)),
        seen_reqs_(std::move(seen_reqs)) {}

  void Cancel() override {
    cancel_calls_->fetch_add(1, std::memory_order_relaxed);
    CloseStream(Status(StatusCode::kCancelled, "client cancelled stream"));
  }

  void ServerClose(Status s) { CloseStream(std::move(s)); }

  future<bool> Start() override {
    promise<bool> p;
    auto f = p.get_future();
    cq_.RunAsync([p = std::move(p)]() mutable { p.set_value(true); });
    return f;
  }

  future<std::optional<BidiReadObjectResponse>> Read() override {
    promise<std::optional<BidiReadObjectResponse>> p;
    auto f = p.get_future();
    std::optional<BidiReadObjectResponse> immediate;
    bool have_immediate = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!queued_.empty()) {
        immediate = std::move(queued_.front());
        queued_.pop_front();
        have_immediate = true;
      } else if (closed_) {
        immediate = std::nullopt;
        have_immediate = true;
      } else {
        pending_read_ = std::move(p);
      }
    }
    if (have_immediate) {
      cq_.RunAsync([p = std::move(p), msg = std::move(immediate)]() mutable {
        p.set_value(std::move(msg));
      });
    }
    return f;
  }

  future<bool> Write(BidiReadObjectRequest const& request,
                     grpc::WriteOptions) override {
    {
      std::lock_guard<std::mutex> lk(*req_mu_);
      seen_reqs_->push_back(request);
    }
    if (!cfg_.redirect_once_status.ok()) {
      CloseStream(cfg_.redirect_once_status);
      return AsyncBool(true);
    }
    if (!cfg_.fail_if_handle_equals.empty() &&
        request.read_object_spec().has_read_handle() &&
        request.read_object_spec().read_handle().handle() ==
            cfg_.fail_if_handle_equals) {
      CloseStream(cfg_.fail_if_handle_equals_status);
      return AsyncBool(true);
    }

    bool const first = !first_write_seen_.exchange(true);
    BidiReadObjectResponse resp;
    if (first) {
      bool const used_handle =
          request.read_object_spec().has_read_handle() &&
          !request.read_object_spec().read_handle().handle().empty();
      if (!(used_handle && cfg_.omit_metadata_when_handle_present)) {
        auto* meta = resp.mutable_metadata();
        meta->set_bucket(request.read_object_spec().bucket());
        meta->set_name(request.read_object_spec().object());
        meta->set_size(static_cast<std::int64_t>(cfg_.payload.size()));
        meta->set_generation(cfg_.generation);
      }
      if (!cfg_.issue_read_handle.empty()) {
        resp.mutable_read_handle()->set_handle(cfg_.issue_read_handle);
      }
    }

    if (!cfg_.stall_reads_forever) {
      for (auto const& rr : request.read_ranges()) {
        auto* data = resp.add_object_data_ranges();
        data->mutable_read_range()->set_read_id(rr.read_id());
        std::size_t off =
            static_cast<std::size_t>((std::max)(std::int64_t{0}, rr.read_offset()));
        std::size_t len =
            rr.read_length() > 0
                ? static_cast<std::size_t>(rr.read_length())
                : cfg_.payload.size();
        if (off > cfg_.payload.size()) off = cfg_.payload.size();
        len = (std::min)(len, cfg_.payload.size() - off);
        std::string slice = cfg_.payload.substr(off, len);
        data->mutable_read_range()->set_read_offset(static_cast<std::int64_t>(off));
        data->mutable_read_range()->set_read_length(static_cast<std::int64_t>(len));
        gcs_internal::SetContent(*data->mutable_checksummed_data(),
                                 gcs_internal::ContentType(slice));
        data->mutable_checksummed_data()->set_crc32c(
            gcs_internal::Crc32c(slice));
        data->set_range_end(true);
      }
      if (first || !request.read_ranges().empty()) {
        if (first && cfg_.delay_open_response_ms > 0) {
          auto self = shared_from_this();
          cq_.MakeRelativeTimer(
                std::chrono::milliseconds(cfg_.delay_open_response_ms))
              .then([self, r = std::move(resp)](auto) mutable {
                self->EnqueueResponse(std::move(r));
              });
        } else {
          EnqueueResponse(std::move(resp));
        }
      }
    } else if (first && request.read_ranges().empty()) {
      // Allow Open() handshake to succeed, then stall subsequent range reads!
      EnqueueResponse(std::move(resp));
    }

    return AsyncBool(true);
  }

  future<bool> WritesDone() override {
    writes_done_calls_->fetch_add(1, std::memory_order_relaxed);
    writes_done_in_flight_.store(true, std::memory_order_release);
    if (!cfg_.ignore_writes_done) {
      if (cfg_.delay_eof_after_writes_done_ms > 0) {
        auto self = shared_from_this();
        cq_.MakeRelativeTimer(
              std::chrono::milliseconds(cfg_.delay_eof_after_writes_done_ms))
            .then([self](auto) { self->CloseStream(Status{}); });
      } else {
        CloseStream(Status{});
      }
    }
    promise<bool> p;
    auto f = p.get_future();
    cq_.RunAsync([self = shared_from_this(), p = std::move(p)]() mutable {
      self->writes_done_in_flight_.store(false, std::memory_order_release);
      p.set_value(true);
    });
    return f;
  }

  future<Status> Finish() override {
    finish_calls_->fetch_add(1, std::memory_order_relaxed);
    if (writes_done_in_flight_.load(std::memory_order_acquire)) {
      contract_violations_->fetch_add(1, std::memory_order_relaxed);
    }
    Status s;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (pending_read_.has_value()) {
        contract_violations_->fetch_add(1, std::memory_order_relaxed);
      }
      s = final_status_;
    }
    return make_ready_future(std::move(s));
  }

 private:
  future<bool> AsyncBool(bool v) {
    promise<bool> p;
    auto f = p.get_future();
    cq_.RunAsync([p = std::move(p), v]() mutable { p.set_value(v); });
    return f;
  }

  void EnqueueResponse(BidiReadObjectResponse resp) {
    std::optional<promise<std::optional<BidiReadObjectResponse>>> waiter;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (closed_) return;
      if (pending_read_.has_value()) {
        waiter = std::move(*pending_read_);
        pending_read_.reset();
      } else {
        queued_.push_back(std::move(resp));
        return;
      }
    }
    cq_.RunAsync([w = std::move(*waiter), r = std::move(resp)]() mutable {
      w.set_value(std::move(r));
    });
  }

  void CloseStream(Status s) {
    std::optional<promise<std::optional<BidiReadObjectResponse>>> waiter;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (closed_) return;
      closed_ = true;
      final_status_ = std::move(s);
      if (pending_read_.has_value()) {
        waiter = std::move(*pending_read_);
        pending_read_.reset();
      }
    }
    if (waiter.has_value()) {
      // Like gRPC, never complete a pending Read() inline from Cancel().
      cq_.RunAsync([w = std::move(*waiter)]() mutable {
        w.set_value(std::nullopt);
      });
    }
  }

  CompletionQueue cq_;
  Config cfg_;
  std::shared_ptr<std::atomic<int>> cancel_calls_;
  std::shared_ptr<std::atomic<int>> writes_done_calls_;
  std::shared_ptr<std::atomic<int>> finish_calls_;
  std::shared_ptr<std::atomic<int>> contract_violations_;
  std::shared_ptr<std::mutex> req_mu_;
  std::shared_ptr<std::vector<BidiReadObjectRequest>> seen_reqs_;

  std::atomic<bool> first_write_seen_{false};
  std::atomic<bool> writes_done_in_flight_{false};
  std::mutex mu_;
  bool closed_ = false;
  Status final_status_{};
  std::deque<BidiReadObjectResponse> queued_;
  std::optional<promise<std::optional<BidiReadObjectResponse>>> pending_read_;
};

struct Harness {
  google::cloud::internal::AutomaticallyCreatedBackgroundThreads bg{4};
  std::shared_ptr<testing::NiceMock<gcs::testing::MockStorageStub>> stub =
      std::make_shared<testing::NiceMock<gcs::testing::MockStorageStub>>();
  std::atomic<int> rpc_creations{0};
  std::shared_ptr<std::atomic<int>> cancel_calls =
      std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::atomic<int>> writes_done_calls =
      std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::atomic<int>> finish_calls =
      std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::atomic<int>> contract_violations =
      std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::mutex> req_mu = std::make_shared<std::mutex>();
  std::shared_ptr<std::vector<BidiReadObjectRequest>> seen_reqs =
      std::make_shared<std::vector<BidiReadObjectRequest>>();
  std::mutex streams_mu;
  std::vector<std::shared_ptr<FakeBidiStream>> created_streams;

  ~Harness() {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    for (int i = 0; i < 3; ++i) {
      promise<void> p;
      auto f = p.get_future();
      bg.cq().RunAsync([&p] { p.set_value(); });
      f.get();
    }
  }

  void InstallDefaultStreamFactory(FakeBidiStream::Config base_cfg = {}) {
    ON_CALL(*stub, AsyncBidiReadObject)
        .WillByDefault([this, base_cfg](CompletionQueue const& cq,
                                        std::shared_ptr<grpc::ClientContext>,
                                        google::cloud::internal::ImmutableOptions) {
          rpc_creations.fetch_add(1, std::memory_order_relaxed);
          auto s = std::make_shared<FakeBidiStream>(
              cq, base_cfg, cancel_calls, writes_done_calls, finish_calls,
              contract_violations, req_mu, seen_reqs);
          {
            std::lock_guard<std::mutex> lk(streams_mu);
            created_streams.push_back(s);
          }
          // Adapter delegating to shared_ptr<FakeBidiStream>.
          class Wrapper
              : public google::cloud::AsyncStreamingReadWriteRpc<
                    BidiReadObjectRequest, BidiReadObjectResponse> {
           public:
            explicit Wrapper(std::shared_ptr<FakeBidiStream> impl)
                : impl_(std::move(impl)) {}
            void Cancel() override { impl_->Cancel(); }
            future<bool> Start() override { return impl_->Start(); }
            future<std::optional<BidiReadObjectResponse>> Read() override {
              return impl_->Read();
            }
            future<bool> Write(BidiReadObjectRequest const& r,
                               grpc::WriteOptions o) override {
              return impl_->Write(r, std::move(o));
            }
            future<bool> WritesDone() override { return impl_->WritesDone(); }
            future<Status> Finish() override { return impl_->Finish(); }

           private:
            std::shared_ptr<FakeBidiStream> impl_;
          };
          return std::make_unique<Wrapper>(std::move(s));
        });
  }

  std::shared_ptr<gcs_internal::AsyncConnectionImpl> MakeConn(Options opts) {
    using ms = std::chrono::milliseconds;
    opts = google::cloud::internal::MergeOptions(
        std::move(opts),
        Options{}
            .set<google::cloud::GrpcNumChannelsOption>(1)
            .set<gcs::BidiOpenTimingsOption>(true)
            .set<gcs_ex::BidiOpenCacheAllowUnversionedOption>(true)
            .set<gcs::AsyncRetryPolicyOption>(
                gcs::LimitedErrorCountAsyncRetryPolicy(3).clone())
            .set<gcs::BackoffPolicyOption>(
                gcs::ExponentialBackoffPolicy(ms(5), ms(10), 2.0).clone()));
    auto conn = gcs_internal::MakeAsyncConnection(
        bg.cq(), stub, gcs_internal::DefaultOptionsAsync(std::move(opts)));
    return std::dynamic_pointer_cast<gcs_internal::AsyncConnectionImpl>(conn);
  }
};

std::string ReadAllFromReader(gcs::AsyncReader reader, gcs::AsyncToken token) {
  std::string out;
  while (token.valid()) {
    auto r = reader.Read(std::move(token)).get();
    EXPECT_TRUE(r.ok()) << r.status();
    if (!r.ok()) break;
    auto [payload, next] = *std::move(r);
    for (auto const& sv : payload.contents()) {
      out.append(sv.data(), sv.size());
    }
    token = std::move(next);
  }
  return out;
}

TEST(BidiOpenCachePreflight, ZeroRttStreamReuseAndMonotonicReadId) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  // Cold Open #1
  {
    auto d1 = client.Open(gcs::BucketName("b1"), "obj1").get();
    ASSERT_TRUE(d1.ok()) << d1.status();
    EXPECT_TRUE(d1->GetOpenTimings().wire_rpc_issued);
    EXPECT_EQ(d1->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeMissCold);
    auto [reader, token] = d1->Read(0, 8);
    EXPECT_EQ(ReadAllFromReader(std::move(reader), std::move(token)),
              "01234567");
  }
  EXPECT_EQ(h.rpc_creations.load(), 1);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().parks, 1);

  // Warm 0-RTT Open #2
  {
    auto d2 = client.Open(gcs::BucketName("b1"), "obj1").get();
    ASSERT_TRUE(d2.ok()) << d2.status();
    EXPECT_FALSE(d2->GetOpenTimings().wire_rpc_issued);
    EXPECT_EQ(d2->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);
    auto [reader, token] = d2->Read(8, 8);
    EXPECT_EQ(ReadAllFromReader(std::move(reader), std::move(token)),
              "89abcdef");
  }

  EXPECT_EQ(h.rpc_creations.load(), 1);
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.requests, 2);
  EXPECT_EQ(st.miss_cold, 1);
  EXPECT_EQ(st.hit_stream, 1);
  EXPECT_EQ(st.wire_open_rpcs, 1);

  // Verify monotonic read_id across checkouts!
  std::lock_guard<std::mutex> lk(*h.req_mu);
  std::vector<std::int64_t> ids;
  for (auto const& req : *h.seen_reqs) {
    for (auto const& rr : req.read_ranges()) ids.push_back(rr.read_id());
  }
  ASSERT_EQ(ids.size(), 2u);
  EXPECT_GT(ids[1], ids[0]);
}

TEST(BidiOpenCachePreflight, EightThreadParallelWaveCheckoutAndLifoReuse) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(8)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(256));
  gcs::AsyncClient client(conn);

  // Wave 1: 8 concurrent splits hold 8 exclusive K=1 streams simultaneously.
  {
    std::vector<gcs::ObjectDescriptor> wave1;
    std::vector<future<StatusOr<gcs::ObjectDescriptor>>> futs;
    for (int i = 0; i < 8; ++i) {
      futs.push_back(client.Open(gcs::BucketName("b1"), "fact_part_0"));
    }
    for (auto& f : futs) {
      auto d = f.get();
      ASSERT_TRUE(d.ok()) << d.status();
      auto [r, t] = d->Read(0, 10);
      EXPECT_EQ(ReadAllFromReader(std::move(r), std::move(t)), "0123456789");
      wave1.push_back(*std::move(d));
    }
    EXPECT_EQ(h.rpc_creations.load(), 8);
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 8);

  // Wave 2: 8 concurrent splits get 8/8 0-RTT stream hits!
  {
    std::vector<gcs::ObjectDescriptor> wave2;
    for (int i = 0; i < 8; ++i) {
      auto d = client.Open(gcs::BucketName("b1"), "fact_part_0").get();
      ASSERT_TRUE(d.ok()) << d.status();
      EXPECT_FALSE(d->GetOpenTimings().wire_rpc_issued);
      auto [r, t] = d->Read(4, 6);
      EXPECT_EQ(ReadAllFromReader(std::move(r), std::move(t)), "456789");
      wave2.push_back(*std::move(d));
    }
  }
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(h.rpc_creations.load(), 8);
  EXPECT_EQ(st.hit_stream, 8);
  EXPECT_EQ(st.miss_cold, 8);
}

TEST(BidiOpenCachePreflight, ActiveReaderOutlivesObjectDescriptor_b588459226) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  std::optional<std::pair<gcs::AsyncReader, gcs::AsyncToken>> active_pair;
  {
    auto d = client.Open(gcs::BucketName("b1"), "obj_s2").get();
    ASSERT_TRUE(d.ok());
    active_pair.emplace(d->Read(0, 16));
    // Destroy `d` (`ObjectDescriptor`) BEFORE reading from `active_pair`!
  }
  // Slot must still be checked out because AsyncReader holds CheckoutToken!
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().active_leases, 1);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().parks, 0);

  std::string data = ReadAllFromReader(std::move(active_pair->first),
                                       std::move(active_pair->second));
  active_pair.reset();
  EXPECT_EQ(data, "0123456789abcdef");
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().active_leases, 0);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().parks, 1);
}

TEST(BidiOpenCachePreflight, UnfinishedReaderEvictsDirtySlot) {
  Harness h;
  FakeBidiStream::Config cfg;
  cfg.stall_reads_forever = true;
  h.InstallDefaultStreamFactory(cfg);
  auto conn = h.MakeConn(Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  {
    auto d = client.Open(gcs::BucketName("b1"), "obj_dirty").get();
    ASSERT_TRUE(d.ok());
    auto [reader, token] = d->Read(0, 16);
    auto pending = reader.Read(std::move(token));
    // Drop `reader` (cancels AsyncReader) while range is still unfinished!
    reader = gcs::AsyncReader{};
    auto res = pending.get();
    EXPECT_FALSE(res.ok());
    EXPECT_EQ(res.status().code(), StatusCode::kCancelled);
  }

  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.parks, 0);
  EXPECT_EQ(st.evict_dirty, 1);
  EXPECT_EQ(st.idle_now, 0);
}

TEST(BidiOpenCachePreflight, ParkedServerDisconnectSuppressesPhantomResume) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  {
    auto d = client.Open(gcs::BucketName("b1"), "obj_goaway").get();
    ASSERT_TRUE(d.ok());
  }
  ASSERT_EQ(h.rpc_creations.load(), 1);
  ASSERT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 1);

  // Server sends GOAWAY / UNAVAILABLE while stream is parked!
  {
    std::lock_guard<std::mutex> lk(h.streams_mu);
    ASSERT_EQ(h.created_streams.size(), 1u);
    h.created_streams[0]->ServerClose(
        Status(StatusCode::kUnavailable, "GOAWAY idle"));
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Must NOT have triggered phantom Resume()!
  EXPECT_EQ(h.rpc_creations.load(), 1);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 0);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().evict_server_closed, 1);
}

TEST(BidiOpenCachePreflight, IdleStreamSurvivesDownloadStallTimeout_b589780421) {
  Harness h;
  h.InstallDefaultStreamFactory();
  // Set DownloadStallTimeoutOption = 1s (`ScaleStallTimeout` => 1000ms), park
  // stream idle for 2200ms (> 2x stall timeout!), then verify 0-RTT hit works!
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs::DownloadStallTimeoutOption>(std::chrono::seconds(1))
          .set<gcs::DownloadStallMinimumRateOption>(1));
  gcs::AsyncClient client(conn);

  {
    auto d1 = client.Open(gcs::BucketName("b1"), "obj_idle_wd").get();
    ASSERT_TRUE(d1.ok());
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(2200));

  auto d2 = client.Open(gcs::BucketName("b1"), "obj_idle_wd").get();
  ASSERT_TRUE(d2.ok()) << d2.status();
  EXPECT_FALSE(d2->GetOpenTimings().wire_rpc_issued);
  auto [r, t] = d2->Read(0, 8);
  EXPECT_EQ(ReadAllFromReader(std::move(r), std::move(t)), "01234567");
  EXPECT_EQ(h.rpc_creations.load(), 1);
}

TEST(BidiOpenCachePreflight, TierAHandleRedirectAndStaleFallback) {
  Harness h;
  std::atomic<int> call_num{0};
  ON_CALL(*h.stub, AsyncBidiReadObject)
      .WillByDefault([&](CompletionQueue const& cq,
                         std::shared_ptr<grpc::ClientContext>,
                         google::cloud::internal::ImmutableOptions) {
        int n = ++call_num;
        FakeBidiStream::Config cfg;
        cfg.generation = 99;
        cfg.omit_metadata_when_handle_present = (n == 3);
        if (n == 1) {
          BidiReadObjectRedirectedError redir;
          redir.set_routing_token("rt-zone-a");
          redir.mutable_read_handle()->set_handle("handle-v1");
          google::rpc::Status proto;
          proto.set_code(static_cast<int>(StatusCode::kAborted));
          proto.add_details()->PackFrom(redir);
          Status s(StatusCode::kAborted, "redirect");
          google::cloud::internal::SetPayload(
              s, google::cloud::internal::StatusPayloadGrpcProto(),
              proto.SerializeAsString());
          cfg.redirect_once_status = s;
        } else if (n == 2) {
          cfg.issue_read_handle = "handle-v1";
        } else if (n == 3) {
          // 1-RTT fast open succeeds with handle-v1 and omits metadata!
          cfg.issue_read_handle = "handle-v2";
        } else if (n == 4) {
          // Simulate expired handle-v2 -> triggers automatic cold fallback (n=5)!
          cfg.fail_if_handle_equals = "handle-v2";
          cfg.fail_if_handle_equals_status =
              Status(StatusCode::kFailedPrecondition, "handle expired");
        }
        auto s = std::make_shared<FakeBidiStream>(
            cq, cfg, h.cancel_calls, h.writes_done_calls, h.finish_calls,
            h.contract_violations, h.req_mu, h.seen_reqs);
        class W : public google::cloud::AsyncStreamingReadWriteRpc<
                      BidiReadObjectRequest, BidiReadObjectResponse> {
         public:
          explicit W(std::shared_ptr<FakeBidiStream> i) : i_(std::move(i)) {}
          void Cancel() override { i_->Cancel(); }
          future<bool> Start() override { return i_->Start(); }
          future<std::optional<BidiReadObjectResponse>> Read() override {
            return i_->Read();
          }
          future<bool> Write(BidiReadObjectRequest const& r,
                             grpc::WriteOptions o) override {
            return i_->Write(r, std::move(o));
          }
          future<bool> WritesDone() override { return i_->WritesDone(); }
          future<Status> Finish() override { return i_->Finish(); }

         private:
          std::shared_ptr<FakeBidiStream> i_;
        };
        return std::make_unique<W>(std::move(s));
      });

  // Set MaxStreams = 0 to isolate Tier-A BidiReadHandle + metadata caching!
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(0));
  gcs::AsyncClient client(conn);

  // Open 1: redirects once (n=1 -> n=2), stores handle-v1 + rt-zone-a + metadata
  {
    auto d1 = client.Open(gcs::BucketName("b1"), "rapid_obj").get();
    ASSERT_TRUE(d1.ok()) << d1.status();
    ASSERT_TRUE(d1->metadata().has_value());
    EXPECT_EQ(d1->metadata()->size(), 32);
  }
  // Open 2: Tier-A 1-RTT hit (n=3) — server omits metadata, seeded from Tier-A!
  {
    auto d2 = client.Open(gcs::BucketName("b1"), "rapid_obj").get();
    ASSERT_TRUE(d2.ok()) << d2.status();
    EXPECT_EQ(d2->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitHandle);
    ASSERT_TRUE(d2->metadata().has_value());
    EXPECT_EQ(d2->metadata()->size(), 32);
    EXPECT_EQ(d2->metadata()->generation(), 99);
  }
  // Open 3: handle-v2 rejected (n=4) -> transparent cold fallback (n=5)!
  {
    auto d3 = client.Open(gcs::BucketName("b1"), "rapid_obj").get();
    ASSERT_TRUE(d3.ok()) << d3.status();
    EXPECT_EQ(
        d3->GetOpenTimings().cache_outcome,
        gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitHandleFallback);
  }

  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.hit_handle, 1);
  EXPECT_EQ(st.hit_handle_fallback, 1);
  EXPECT_EQ(st.miss_cold, 1);
}

TEST(BidiOpenCachePreflight, EmptyWaitCrc32cMismatchNoCrash_b588459940) {
  auto hf = std::make_shared<gcs::internal::Crc32cMessageHashFunction>(
      gcs::internal::CreateNullHashFunction());
  auto hv = gcs::internal::CreateNullHashValidator();
  gcs_internal::ReadRange rr(0, 8, std::move(hf), std::move(hv));

  google::storage::v2::ObjectRangeData bad_chunk;
  gcs_internal::SetContent(*bad_chunk.mutable_checksummed_data(),
                           gcs_internal::ContentType("corrupt!"));
  bad_chunk.mutable_checksummed_data()->set_crc32c(0xdeadbeefU);
  bad_chunk.set_range_end(true);

  // Deliver bad CRC32C chunk BEFORE any caller calls rr.Read() (`!wait_`)!
  rr.OnRead(std::move(bad_chunk));
  auto resp = rr.Read().get();
  ASSERT_TRUE(std::holds_alternative<Status>(resp));
  EXPECT_EQ(std::get<Status>(resp).code(), StatusCode::kInvalidArgument);
}

TEST(BidiOpenCachePreflight, GracefulCloseAndFastDestructor_b578362396) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheIdleStreamTtlOption>(
              std::chrono::milliseconds(200)));
  gcs::AsyncClient client(conn);

  {
    auto d = client.Open(gcs::BucketName("b1"), "obj_ttl").get();
    ASSERT_TRUE(d.ok());
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(550));
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_GE(st.evict_idle_ttl, 1);
  EXPECT_GE(st.graceful_closes, 1);
  EXPECT_GE(h.writes_done_calls->load(), 1);
  EXPECT_EQ(st.timeout_cancels, 0);

  // Now park 32 streams with long TTL and verify Shutdown() cancels in < 50ms!
  auto conn2 = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(32)
          .set<gcs_ex::BidiOpenCacheIdleStreamTtlOption>(
              std::chrono::seconds(60)));
  gcs::AsyncClient client2(conn2);
  {
    std::vector<gcs::ObjectDescriptor> held;
    for (int i = 0; i < 32; ++i) {
      auto d = client2.Open(gcs::BucketName("b1"), "obj_fast_exit").get();
      ASSERT_TRUE(d.ok());
      held.push_back(*std::move(d));
    }
  }
  auto t0 = std::chrono::steady_clock::now();
  conn2->bidi_open_cache()->Shutdown();
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0)
                .count();
  EXPECT_LT(ms, 50);
  EXPECT_EQ(conn2->bidi_open_cache()->GetStats().evict_shutdown, 32);
}

TEST(BidiOpenCachePreflight, BypassOptionsAndWriteInvalidation) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  // 1. Explicit bypass option
  {
    auto d = client
                 .Open(gcs::BucketName("b1"), "obj_byp",
                       Options{}.set<gcs_ex::BidiOpenCacheBypassOption>(true))
                 .get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(
        d->GetOpenTimings().cache_outcome,
        gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeBypassOrDisabled);
  }
  // 2. CustomHeadersOption override bypass
  {
    std::unordered_multimap<std::string, std::string> hdrs{{"x-test", "1"}};
    auto d =
        client
            .Open(gcs::BucketName("b1"), "obj_byp",
                  Options{}.set<google::cloud::CustomHeadersOption>(hdrs))
            .get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(
        d->GetOpenTimings().cache_outcome,
        gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeBypassOrDisabled);
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().bypass, 2);

  // 3. Normal open -> park -> Invalidate -> must evict parked slot!
  {
    auto d = client.Open(gcs::BucketName("b1"), "obj_mut").get();
    ASSERT_TRUE(d.ok());
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 1);
  conn->bidi_open_cache()->InvalidateObject("b1", "obj_mut");
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 0);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().evict_invalidated, 1);
}

TEST(BidiOpenCachePreflight, ChaoticMultiThreadStressAndInvariants) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(16)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(4)
          .set<gcs_ex::BidiOpenCacheMaxEntriesOption>(12));
  gcs::AsyncClient client(conn);

  constexpr int kThreads = 32;
  constexpr int kOpsPerThread = 80;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int tid = 0; tid < kThreads; ++tid) {
    threads.emplace_back([&, tid] {
      for (int op = 0; op < kOpsPerThread; ++op) {
        std::string obj = "stress_obj_" + std::to_string((tid + op) % 16);
        if (op % 29 == 0) {
          conn->bidi_open_cache()->InvalidateObject("b1", obj);
          continue;
        }
        Options call_opts;
        if (op % 19 == 0) {
          call_opts.set<gcs_ex::BidiOpenCacheBypassOption>(true);
        }
        auto d =
            client.Open(gcs::BucketName("b1"), obj, std::move(call_opts)).get();
        ASSERT_TRUE(d.ok()) << d.status();
        auto [r, t] = d->Read(0, 12);
        EXPECT_EQ(ReadAllFromReader(std::move(r), std::move(t)),
                  "0123456789ab");
      }
    });
  }
  for (auto& t : threads) t.join();

  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.active_leases, 0);
  EXPECT_EQ(st.requests, st.hit_stream + st.hit_handle +
                             st.hit_handle_fallback + st.miss_cold + st.bypass);
  EXPECT_GT(st.hit_stream, 0);
  EXPECT_LE(st.idle_now, 16);
  EXPECT_EQ(h.contract_violations->load(), 0);
}

// P0-1 regression: WritesDone() completing BEFORE server EOF must still call
// Finish() once EOF arrives, with zero gRPC contract violations.
TEST(BidiOpenCachePreflight, P0_1_GracefulCloseWritesDoneBeforeEofCallsFinish) {
  Harness h;
  FakeBidiStream::Config cfg;
  cfg.delay_eof_after_writes_done_ms = 60;
  h.InstallDefaultStreamFactory(cfg);
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(1)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(1));
  gcs::AsyncClient client(conn);

  {
    auto d = client.Open(gcs::BucketName("b1"), "obj1").get();
    ASSERT_TRUE(d.ok());
  }
  // Open obj2 -> evicts obj1 via CloseGracefullyAsync (WritesDone before EOF).
  {
    auto d = client.Open(gcs::BucketName("b1"), "obj2").get();
    ASSERT_TRUE(d.ok());
  }
  // Wait for delayed EOF + Finish() to complete.
  for (int i = 0; i < 40 && h.finish_calls->load() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }
  EXPECT_GE(h.writes_done_calls->load(), 1);
  EXPECT_GE(h.finish_calls->load(), 1);
  EXPECT_EQ(h.contract_violations->load(), 0);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().timeout_cancels, 0);
}

// P0-2 regression: unversioned (generation == 0) reads bypass cache by default
// unless BidiOpenCacheAllowUnversionedOption is explicitly set; versioned
// reads cache normally; hard non-sliding max_stream_age evicts even reused
// streams.
TEST(BidiOpenCachePreflight, P0_2_UnversionedDefaultBypassAndHardMaxStreamAge) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheAllowUnversionedOption>(false)
          .set<gcs_ex::BidiOpenCacheMaxStreamAgeOption>(
              std::chrono::milliseconds(120))
          .set<gcs_ex::BidiOpenCacheIdleStreamTtlOption>(
              std::chrono::milliseconds(5000)));
  gcs::AsyncClient client(conn);

  // Unversioned (generation == 0) must bypass by default.
  {
    auto d = client.Open(gcs::BucketName("b1"), "unv").get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(
        d->GetOpenTimings().cache_outcome,
        gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeBypassOrDisabled);
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().bypass, 1);
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 0);

  // Versioned (generation > 0) must cache and hit!
  google::storage::v2::BidiReadObjectSpec vspec;
  vspec.set_bucket("projects/_/buckets/b1");
  vspec.set_object("ver");
  vspec.set_generation(42);
  {
    auto d = client.Open(vspec).get();
    ASSERT_TRUE(d.ok());
  }
  {
    auto d = client.Open(vspec).get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);
  }
  // Keep reusing across max_stream_age (120ms): must eventually evict!
  std::this_thread::sleep_for(std::chrono::milliseconds(180));
  {
    auto d = client.Open(vspec).get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeMissCold);
  }
  EXPECT_GE(conn->bidi_open_cache()->GetStats().evict_max_age, 1);
}

// P0-3 regression: InvalidateObject during in-flight Open() prevents stale
// metadata/handle re-poisoning AND prevents Epoch ABA across entry eviction.
TEST(BidiOpenCachePreflight, P0_3_InvalidateInFlightOpenAndEpochAba) {
  Harness h;
  FakeBidiStream::Config cfg;
  cfg.issue_read_handle = "stale-handle";
  cfg.delay_open_response_ms = 80;
  h.InstallDefaultStreamFactory(cfg);
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxEntriesOption>(2)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(4));
  gcs::AsyncClient client(conn);

  auto fut = client.Open(gcs::BucketName("b1"), "racy_obj");
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  // Invalidate while Open() is still in flight!
  conn->bidi_open_cache()->InvalidateObject("b1", "racy_obj");
  {
    auto d = fut.get();
    ASSERT_TRUE(d.ok());
  }
  // Stale stream must NOT be parked and stale handle must NOT be cached!
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.idle_now, 0);
  EXPECT_GE(st.evict_invalidated, 1);

  // Epoch ABA test: check out slot for objA, evict objA's entry via LRU by
  // opening objB & objC, recreate objA, then return old objA slot.
  auto old_a = client.Open(gcs::BucketName("b1"), "objA").get();
  ASSERT_TRUE(old_a.ok());
  {
    auto b = client.Open(gcs::BucketName("b1"), "objB").get();
    ASSERT_TRUE(b.ok());
    auto c = client.Open(gcs::BucketName("b1"), "objC").get();
    ASSERT_TRUE(c.ok());
  }
  {
    auto new_a = client.Open(gcs::BucketName("b1"), "objA").get();
    ASSERT_TRUE(new_a.ok());
  }
  auto const inv_before =
      conn->bidi_open_cache()->GetStats().evict_invalidated;
  old_a.value() = gcs::ObjectDescriptor{};  // Return old slot!
  EXPECT_GT(conn->bidi_open_cache()->GetStats().evict_invalidated, inv_before);
}

// P0-5 regression: Holding a caller mutex across Open().then() on a Tier-B
// hit must NEVER deadlock (hits dispatch asynchronously via cq_.RunAsync).
TEST(BidiOpenCachePreflight, P0_5_HitContinuationRunsAsyncNotInline) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}.set<gcs_ex::EnableBidiOpenCacheOption>(true));
  gcs::AsyncClient client(conn);

  // Prime cache with 1 idle stream.
  {
    auto d = client.Open(gcs::BucketName("b1"), "async_hit_obj").get();
    ASSERT_TRUE(d.ok());
  }

  std::mutex caller_mu;
  future<int> outcome_fut;
  {
    std::lock_guard<std::mutex> lk(caller_mu);
    outcome_fut =
        client.Open(gcs::BucketName("b1"), "async_hit_obj")
            .then([&caller_mu](auto f) {
              // If hit ran inline, this lock would self-deadlock!
              std::lock_guard<std::mutex> inner_lk(caller_mu);
              auto d = f.get();
              return d.ok() ? d->GetOpenTimings().cache_outcome : -1;
            });
  }
  EXPECT_EQ(outcome_fut.get(),
            gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);
}

// P1-2 regression: Caffeine-style 2-hit scan-resistant admission filter
// rejects one-shot scan files while admitting repeated hot objects.
TEST(BidiOpenCachePreflight, P1_2_AdmissionMinHitsRejectsOneShotScans) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(8)
          .set<gcs_ex::BidiOpenCacheAdmissionMinHitsOption>(2));
  gcs::AsyncClient client(conn);

  // Open 10 one-shot files once each: none should be parked.
  for (int i = 0; i < 10; ++i) {
    auto d = client.Open(gcs::BucketName("b1"), "scan_" + std::to_string(i))
                 .get();
    ASSERT_TRUE(d.ok());
  }
  auto st1 = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st1.idle_now, 0);
  EXPECT_EQ(st1.evict_admission_reject, 10);

  // Open a hot object twice -> 2nd close parks it -> 3rd open hits!
  {
    auto d = client.Open(gcs::BucketName("b1"), "hot_obj").get();
    ASSERT_TRUE(d.ok());
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 0);
  {
    auto d = client.Open(gcs::BucketName("b1"), "hot_obj").get();
    ASSERT_TRUE(d.ok());
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 1);
  {
    auto d = client.Open(gcs::BucketName("b1"), "hot_obj").get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);
  }
}

// P1-4 regression: max_entries == 0 && max_streams > 0 must NOT leak Entry
// objects as distinct keys churn through the stream pool.
TEST(BidiOpenCachePreflight, P1_4_ZeroMaxEntriesDoesNotLeakEntries) {
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxEntriesOption>(0)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(4));
  gcs::AsyncClient client(conn);

  for (int i = 0; i < 40; ++i) {
    auto d = client.Open(gcs::BucketName("b1"), "k_" + std::to_string(i)).get();
    ASSERT_TRUE(d.ok());
  }
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_LE(st.idle_now, 4);
  EXPECT_LE(st.entries_now, 4);
}


struct ScopedEnvVar {
  std::string name;
  std::optional<std::string> prev;
  ScopedEnvVar(std::string n, std::string val) : name(std::move(n)) {
    if (char const* old = std::getenv(name.c_str())) prev = std::string(old);
    ::setenv(name.c_str(), val.c_str(), 1);
  }
  ~ScopedEnvVar() {
    if (prev.has_value()) ::setenv(name.c_str(), prev->c_str(), 1);
    else ::unsetenv(name.c_str());
  }
};

TEST(BidiOpenCachePreflight, V16_Max4RangesPerStreamSpilloverNoCache) {
  ScopedEnvVar env1("GCS_BIDI_MAX_RANGES_PER_STREAM", "4");
  ScopedEnvVar env2("GCS_BIDI_MAX_STREAMS_PER_DESC", "8");
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(false)
          .set<gcs::EnableMultiStreamOptimizationOption>(true));
  gcs::AsyncClient client(conn);

  auto d = client.Open(gcs::BucketName("b1"), "ms_obj").get();
  ASSERT_TRUE(d.ok());

  std::vector<std::pair<gcs::AsyncReader, gcs::AsyncToken>> readers;
  std::vector<google::cloud::future<google::cloud::StatusOr<std::pair<gcs::ReadPayload, gcs::AsyncToken>>>> futs;
  for (int i = 0; i < 9; ++i) {
    readers.push_back(d->Read(i * 100, 10));
    futs.push_back(readers.back().first.Read(std::move(readers.back().second)));
  }
  for (int i = 0; i < 9; ++i) {
    auto r = futs[i].get();
    ASSERT_TRUE(r.ok()) << r.status();
    while (r->second.valid()) {
      r = readers[i].first.Read(std::move(r->second)).get();
      ASSERT_TRUE(r.ok()) << r.status();
    }
  }
  EXPECT_GE(d->ActiveStreamsCount(), 2u);
}

TEST(BidiOpenCachePreflight, V16_Max4RangesPerStreamSpilloverWithCache) {
  ScopedEnvVar env1("GCS_BIDI_MAX_RANGES_PER_STREAM", "4");
  ScopedEnvVar env2("GCS_BIDI_MAX_STREAMS_PER_DESC", "8");
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(16)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(8)
          .set<gcs::EnableMultiStreamOptimizationOption>(true));
  gcs::AsyncClient client(conn);

  // Pre-populate 3 warm idle streams for "hot_ms"
  {
    auto d1 = client.Open(gcs::BucketName("b1"), "hot_ms").get();
    auto d2 = client.Open(gcs::BucketName("b1"), "hot_ms").get();
    auto d3 = client.Open(gcs::BucketName("b1"), "hot_ms").get();
    ASSERT_TRUE(d1.ok() && d2.ok() && d3.ok());
  }
  ASSERT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 3);

  {
    auto d = client.Open(gcs::BucketName("b1"), "hot_ms").get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);

    std::vector<std::pair<gcs::AsyncReader, gcs::AsyncToken>> readers;
    std::vector<google::cloud::future<google::cloud::StatusOr<std::pair<gcs::ReadPayload, gcs::AsyncToken>>>> futs;
    for (int i = 0; i < 9; ++i) {
      readers.push_back(d->Read(i * 100, 10));
      futs.push_back(readers.back().first.Read(std::move(readers.back().second)));
    }
    EXPECT_GE(d->ActiveStreamsCount(), 2u);
    for (int i = 0; i < 9; ++i) {
      auto r = futs[i].get();
      ASSERT_TRUE(r.ok()) << r.status();
      while (r->second.valid()) {
        r = readers[i].first.Read(std::move(r->second)).get();
        ASSERT_TRUE(r.ok()) << r.status();
      }
    }
  }
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.evict_dirty, 0);
  EXPECT_EQ(st.idle_now, 3);
}

TEST(BidiOpenCachePreflight, V16_ParkedMultiStreamReuseAndTracingForwarding) {
  ScopedEnvVar env1("GCS_BIDI_MAX_RANGES_PER_STREAM", "4");
  ScopedEnvVar env2("GCS_BIDI_MAX_STREAMS_PER_DESC", "8");
  ScopedEnvVar env3("GCS_BIDI_PEER_QUARANTINE_MS", "500");
  Harness h;
  h.InstallDefaultStreamFactory();
  auto conn = h.MakeConn(
      Options{}
          .set<gcs_ex::EnableBidiOpenCacheOption>(true)
          .set<gcs_ex::BidiOpenCacheMaxStreamsOption>(16)
          .set<gcs_ex::BidiOpenCacheMaxIdleStreamsPerObjectOption>(8)
          .set<gcs::EnableMultiStreamOptimizationOption>(true));
  gcs::AsyncClient client(conn);

  // 1. Cold open + 9 concurrent reads opens 3 streams inside the descriptor,
  //    then parks ALL 3 streams intact (zero extra opens on 2nd checkout!).
  int opens_after_first = 0;
  {
    auto d = client.Open(gcs::BucketName("b1"), "ms_park_obj").get();
    ASSERT_TRUE(d.ok());
    std::vector<std::pair<gcs::AsyncReader, gcs::AsyncToken>> readers;
    std::vector<google::cloud::future<google::cloud::StatusOr<
        std::pair<gcs::ReadPayload, gcs::AsyncToken>>>>
        futs;
    for (int i = 0; i < 9; ++i) {
      readers.push_back(d->Read(i * 100, 10));
      futs.push_back(
          readers.back().first.Read(std::move(readers.back().second)));
    }
    for (int i = 0; i < 9; ++i) {
      auto r = futs[i].get();
      ASSERT_TRUE(r.ok()) << r.status();
      while (r->second.valid()) {
        r = readers[i].first.Read(std::move(r->second)).get();
        ASSERT_TRUE(r.ok()) << r.status();
      }
    }
    EXPECT_GE(d->ActiveStreamsCount(), 2u);
    opens_after_first = h.rpc_creations.load();
  }
  EXPECT_EQ(conn->bidi_open_cache()->GetStats().idle_now, 1);

  // 2. Second checkout hits in 0 RTT and reuses the already-warm extra streams
  //    with ZERO new wire opens!
  {
    auto d = client.Open(gcs::BucketName("b1"), "ms_park_obj").get();
    ASSERT_TRUE(d.ok());
    EXPECT_EQ(d->GetOpenTimings().cache_outcome,
              gcs::ObjectDescriptorConnection::OpenTimings::kOutcomeHitStream);
    EXPECT_GE(d->ActiveStreamsCount(), 2u);
    std::vector<std::pair<gcs::AsyncReader, gcs::AsyncToken>> readers;
    std::vector<google::cloud::future<google::cloud::StatusOr<
        std::pair<gcs::ReadPayload, gcs::AsyncToken>>>>
        futs;
    for (int i = 0; i < 9; ++i) {
      readers.push_back(d->Read(i * 100, 10));
      futs.push_back(
          readers.back().first.Read(std::move(readers.back().second)));
    }
    for (int i = 0; i < 9; ++i) {
      auto r = futs[i].get();
      ASSERT_TRUE(r.ok()) << r.status();
      while (r->second.valid()) {
        r = readers[i].first.Read(std::move(r->second)).get();
        ASSERT_TRUE(r.ok()) << r.status();
      }
    }
    EXPECT_EQ(h.rpc_creations.load(), opens_after_first);
    // ReportReadOutcome marks dirty and evicts on return.
    d->ReportReadOutcome(1500);
  }
  auto st = conn->bidi_open_cache()->GetStats();
  EXPECT_EQ(st.idle_now, 0);
  EXPECT_GE(st.evict_dirty, 1);
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
