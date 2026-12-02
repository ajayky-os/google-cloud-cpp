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

#include "google/cloud/storage/internal/async/bidi_open_cache.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/internal/async/checksum_helpers.h"
#include "google/cloud/storage/internal/async/options.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/common_options.h"
#include "google/cloud/credentials.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/getenv.h"
#include "absl/strings/str_cat.h"
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <random>
#include <unistd.h>
#include <utility>
#include <vector>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

std::atomic<std::uint64_t> g_cache_instance_seq{0};

constexpr std::size_t kMaxReaperEntriesPerTick = 1024;
constexpr std::size_t kMaxInvalidationTombstones = 100'000;

bool IsClogEnabled() {
  auto v = google::cloud::internal::GetEnv("GOOGLE_CLOUD_CPP_ENABLE_CLOG");
  return v.has_value() && !v->empty();
}

int ParseEnvIntClamped(char const* name, int default_val, int min_val,
                       int max_val) {
  auto v = google::cloud::internal::GetEnv(name);
  if (!v.has_value() || v->empty()) return default_val;
  char* end = nullptr;
  long parsed = std::strtol(v->c_str(), &end, 10);
  if (end == v->c_str()) return default_val;
  if (parsed < min_val) return min_val;
  if (parsed > max_val) return max_val;
  return static_cast<int>(parsed);
}

int NextThreadRandomInt(int max_exclusive) {
  if (max_exclusive <= 1) return 0;
  thread_local std::mt19937_64 rng([] {
    std::random_device rd;
    return (static_cast<std::uint64_t>(rd()) << 32) ^
           static_cast<std::uint64_t>(rd()) ^
           static_cast<std::uint64_t>(::getpid());
  }());
  return static_cast<int>(rng() % static_cast<std::uint64_t>(max_exclusive));
}

void UpdatePeak(std::atomic<std::int64_t>& peak, std::int64_t candidate) {
  std::int64_t cur = peak.load(std::memory_order_relaxed);
  while (candidate > cur &&
         !peak.compare_exchange_weak(cur, candidate,
                                     std::memory_order_relaxed)) {
  }
}

bool IsStaleHandleError(Status const& status) {
  return status.code() == StatusCode::kInvalidArgument ||
         status.code() == StatusCode::kFailedPrecondition ||
         status.code() == StatusCode::kNotFound;
}

template <typename OptionT>
bool OptionValueDiffers(Options const& call_opts, Options const& conn_opts) {
  if (!call_opts.has<OptionT>()) return false;
  if (!conn_opts.has<OptionT>()) return true;
  return call_opts.get<OptionT>() != conn_opts.get<OptionT>();
}

template <typename OptionT>
bool SharedPtrOptionDiffers(Options const& call_opts,
                            Options const& conn_opts) {
  if (!call_opts.has<OptionT>()) return false;
  auto const& call_ptr = call_opts.get<OptionT>();
  if (!conn_opts.has<OptionT>()) return call_ptr != nullptr;
  return call_ptr.get() != conn_opts.get<OptionT>().get();
}

BidiOpenCache::Config ParseConfig(Options const& opts) {
  BidiOpenCache::Config cfg;
  if (opts.has<storage_experimental::EnableBidiOpenCacheOption>()) {
    cfg.enabled = opts.get<storage_experimental::EnableBidiOpenCacheOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheMaxEntriesOption>()) {
    cfg.max_entries =
        opts.get<storage_experimental::BidiOpenCacheMaxEntriesOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheMaxStreamsOption>()) {
    cfg.max_streams =
        opts.get<storage_experimental::BidiOpenCacheMaxStreamsOption>();
  }
  if (opts.has<
          storage_experimental::BidiOpenCacheMaxIdleStreamsPerObjectOption>()) {
    cfg.max_idle_per_object = opts.get<
        storage_experimental::BidiOpenCacheMaxIdleStreamsPerObjectOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheHandleTtlOption>()) {
    cfg.handle_ttl =
        opts.get<storage_experimental::BidiOpenCacheHandleTtlOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheIdleStreamTtlOption>()) {
    cfg.idle_stream_ttl =
        opts.get<storage_experimental::BidiOpenCacheIdleStreamTtlOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheMaxStreamAgeOption>()) {
    cfg.max_stream_age =
        opts.get<storage_experimental::BidiOpenCacheMaxStreamAgeOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheAllowUnversionedOption>()) {
    cfg.allow_unversioned =
        opts.get<storage_experimental::BidiOpenCacheAllowUnversionedOption>();
  }
  if (opts.has<storage_experimental::BidiOpenCacheAdmissionMinHitsOption>()) {
    cfg.admission_min_hits =
        opts.get<storage_experimental::BidiOpenCacheAdmissionMinHitsOption>();
  }
  return cfg;
}

std::string NormalizeBucket(std::string const& b) {
  constexpr absl::string_view kPrefix = "projects/_/buckets/";
  if (b.rfind(kPrefix.data(), 0) == 0) return b;
  return absl::StrCat(kPrefix, b);
}

}  // namespace

class BidiOpenCache::CheckoutToken {
 public:
  CheckoutToken(std::weak_ptr<BidiOpenCache> cache,
                std::shared_ptr<StreamSlot> slot)
      : cache_(std::move(cache)), slot_(std::move(slot)) {}

  ~CheckoutToken() {
    auto slot = std::move(slot_);
    if (!slot) return;
    if (auto c = cache_.lock()) {
      c->ReturnCheckedOutSlot(std::move(slot),
                              dirty_.load(std::memory_order_acquire));
    } else if (slot->descriptor) {
      slot->descriptor->Cancel();
    }
  }

  void MarkDirty() { dirty_.store(true, std::memory_order_release); }

 private:
  std::weak_ptr<BidiOpenCache> cache_;
  std::shared_ptr<StreamSlot> slot_;
  std::atomic<bool> dirty_{false};
};

class BidiOpenCache::ScopedDescriptorLease
    : public storage::ObjectDescriptorConnection {
 public:
  ScopedDescriptorLease(std::weak_ptr<BidiOpenCache> cache, CacheKey key,
                        std::shared_ptr<ObjectDescriptorImpl> impl,
                        std::shared_ptr<CheckoutToken> token, std::string peer,
                        OpenTimings timings, bool multi_stream_enabled,
                        std::size_t max_ranges_per_stream,
                        std::size_t max_slots_per_lease,
                        std::int64_t peer_quarantine_ms)
      : cache_(std::move(cache)),
        key_(std::move(key)),
        primary_impl_(impl),
        timings_(std::move(timings)),
        multi_stream_enabled_(multi_stream_enabled),
        max_ranges_per_stream_(max_ranges_per_stream),
        max_slots_per_lease_(max_slots_per_lease),
        peer_quarantine_ms_(peer_quarantine_ms) {
    slots_.push_back(LeasedSlot{std::move(impl), std::move(token),
                                std::move(peer)});
  }

  ~ScopedDescriptorLease() override = default;

  Options options() const override { return primary_impl_->options(); }

  std::optional<google::storage::v2::Object> metadata() const override {
    return primary_impl_->metadata();
  }

  OpenTimings GetOpenTimings() const override { return timings_; }

  std::unique_ptr<storage::AsyncReaderConnection> Read(ReadParams p) override {
    if (!multi_stream_enabled_ || max_ranges_per_stream_ == 0) {
      auto token = slots_[0].token;
      return primary_impl_->ReadWithLease(p, token,
                                          [token] { token->MarkDirty(); });
    }
    std::shared_ptr<ObjectDescriptorImpl> chosen_impl;
    std::shared_ptr<CheckoutToken> chosen_token;
    std::vector<std::string> existing_peers;
    bool try_extra_checkout = false;
    {
      std::lock_guard<std::mutex> lk(lease_mu_);
      for (auto const& s : slots_) {
        if (!s.impl) continue;
        auto const cap = (std::max)(std::size_t{1}, s.impl->StreamSize()) *
                         max_ranges_per_stream_;
        if (s.impl->ActiveRangesCount() < cap) {
          chosen_impl = s.impl;
          chosen_token = s.token;
          break;
        }
      }
      if (!chosen_impl && slots_.size() < max_slots_per_lease_) {
        try_extra_checkout = true;
        existing_peers.reserve(slots_.size());
        for (auto const& s : slots_) {
          if (!s.peer.empty()) existing_peers.push_back(s.peer);
        }
      }
    }
    if (!chosen_impl && try_extra_checkout) {
      if (auto c = cache_.lock()) {
        if (auto extra = c->TryCheckoutExtraSlotSync(key_, existing_peers)) {
          auto extra_impl = extra->descriptor;
          auto extra_peer = extra->peer;
          auto extra_tok =
              std::make_shared<CheckoutToken>(cache_, std::move(extra));
          std::lock_guard<std::mutex> lk(lease_mu_);
          slots_.push_back(LeasedSlot{extra_impl, extra_tok, extra_peer});
          chosen_impl = std::move(extra_impl);
          chosen_token = std::move(extra_tok);
        }
      }
    }
    if (!chosen_impl) {
      std::lock_guard<std::mutex> lk(lease_mu_);
      std::size_t best_ranges = (std::numeric_limits<std::size_t>::max)();
      for (auto const& s : slots_) {
        if (!s.impl) continue;
        auto const cnt = s.impl->ActiveRangesCount();
        if (cnt < best_ranges) {
          best_ranges = cnt;
          chosen_impl = s.impl;
          chosen_token = s.token;
        }
      }
    }
    if (!chosen_impl) {
      chosen_impl = primary_impl_;
      chosen_token = slots_[0].token;
    }
    auto tok = chosen_token;
    return chosen_impl->ReadWithLease(p, tok, [tok] { tok->MarkDirty(); });
  }

  void MakeSubsequentStream() override {
    if (!multi_stream_enabled_ || max_ranges_per_stream_ == 0) {
      return;
    }
    primary_impl_->MakeSubsequentStream();
  }

  bool IsOpen() const override { return primary_impl_->IsOpen(); }

  std::size_t ActiveStreamsCount() const override {
    std::lock_guard<std::mutex> lk(lease_mu_);
    std::size_t total = 0;
    for (auto const& s : slots_) {
      if (s.impl) total += s.impl->StreamSize();
    }
    return total;
  }

  void ReportReadOutcome(std::int64_t elapsed_ms) override {
    if (peer_quarantine_ms_ <= 0 || elapsed_ms < peer_quarantine_ms_) return;
    std::vector<std::string> bad_peers;
    {
      std::lock_guard<std::mutex> lk(lease_mu_);
      for (auto const& s : slots_) {
        if (s.token) s.token->MarkDirty();
        if (!s.peer.empty() &&
            std::find(bad_peers.begin(), bad_peers.end(), s.peer) ==
                bad_peers.end()) {
          bad_peers.push_back(s.peer);
        }
      }
    }
    if (auto c = cache_.lock()) {
      for (auto const& p : bad_peers) {
        c->QuarantinePeer(p);
      }
    }
  }

 private:
  struct LeasedSlot {
    std::shared_ptr<ObjectDescriptorImpl> impl;
    std::shared_ptr<CheckoutToken> token;
    std::string peer;
  };
  std::weak_ptr<BidiOpenCache> cache_;
  CacheKey key_;
  std::shared_ptr<ObjectDescriptorImpl> primary_impl_;
  OpenTimings timings_;
  bool const multi_stream_enabled_;
  std::size_t const max_ranges_per_stream_;
  std::size_t const max_slots_per_lease_;
  std::int64_t const peer_quarantine_ms_;
  mutable std::mutex lease_mu_;
  std::vector<LeasedSlot> slots_;
};

std::shared_ptr<BidiOpenCache> BidiOpenCache::Create(
    CompletionQueue cq, Options const& connection_options) {
  auto cfg = ParseConfig(connection_options);
  auto cache = std::shared_ptr<BidiOpenCache>(
      new BidiOpenCache(std::move(cq), cfg, connection_options));
  cache->StartReaperLoop();
  return cache;
}

BidiOpenCache::BidiOpenCache(CompletionQueue cq, Config config,
                             Options connection_options)
    : cq_(std::move(cq)),
      config_(config),
      connection_options_(std::move(connection_options)),
      clog_enabled_(IsClogEnabled()),
      instance_id_(absl::StrCat(
          static_cast<long long>(::getpid()), ":",
          static_cast<unsigned long long>(
              g_cache_instance_seq.fetch_add(1, std::memory_order_relaxed) +
              1))),
      profile_force_reopen_pct_(
          ParseEnvIntClamped("GCS_BIDI_PROFILE_FORCE_REOPEN_PCT", 0, 0, 100)),
      profile_hit_jitter_ms_(
          ParseEnvIntClamped("GCS_BIDI_PROFILE_HIT_JITTER_MS", 0, 0, 5000)),
      profile_prewarm_ms_(
          ParseEnvIntClamped("GCS_BIDI_PROFILE_PREWARM_MS", 0, 0, 60000)),
      profile_checkout_fifo_(
          ParseEnvIntClamped("GCS_BIDI_PROFILE_CHECKOUT_FIFO", 0, 0, 1) != 0),
      max_ranges_per_stream_(static_cast<std::size_t>(
          ParseEnvIntClamped("GCS_BIDI_MAX_RANGES_PER_STREAM", 0, 0, 64))),
      max_streams_per_lease_(static_cast<std::size_t>(
          ParseEnvIntClamped("GCS_BIDI_MAX_STREAMS_PER_DESC", 8, 1, 32))),
      peer_quarantine_ms_(
          ParseEnvIntClamped("GCS_BIDI_PEER_QUARANTINE_MS", 0, 0, 60000)) {}

BidiOpenCache::~BidiOpenCache() { Shutdown(); }

void BidiOpenCache::StartReaperLoop() {
  if (!config_.enabled && !clog_enabled_) return;
  ScheduleNextReaperTick();
}

void BidiOpenCache::ScheduleNextReaperTick() {
  auto period = std::chrono::milliseconds(5000);
  if (config_.enabled) {
    if (config_.idle_stream_ttl > std::chrono::milliseconds(0)) {
      period = (std::min)(period,
                          (std::max)(std::chrono::milliseconds(250),
                                     config_.idle_stream_ttl / 4));
    }
    if (config_.max_stream_age > std::chrono::milliseconds(0)) {
      period = (std::min)(period,
                          (std::max)(std::chrono::milliseconds(250),
                                     config_.max_stream_age / 4));
    }
  }
  std::weak_ptr<BidiOpenCache> weak = shared_from_this();
  auto timer = cq_.MakeRelativeTimer(period).then([weak](auto f) {
    if (auto self = weak.lock()) {
      self->OnReaperTick(f.get().ok());
    }
  });
  bool cancel_now = false;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) {
      cancel_now = true;
    } else {
      reaper_timer_ = std::move(timer);
    }
  }
  if (cancel_now && timer.valid()) timer.cancel();
}

bool BidiOpenCache::IsSlotAgeExpired(
    StreamSlot const& slot, std::chrono::steady_clock::time_point now) const {
  return config_.max_stream_age > std::chrono::milliseconds(0) &&
         (now - slot.created_at) >= config_.max_stream_age;
}

bool BidiOpenCache::IsSlotIdleExpired(
    StreamSlot const& slot, std::chrono::steady_clock::time_point now) const {
  return config_.idle_stream_ttl > std::chrono::milliseconds(0) &&
         (now - slot.parked_at) >= config_.idle_stream_ttl;
}

void BidiOpenCache::OnReaperTick(bool timer_ok) {
  if (!timer_ok) return;
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> to_close;
  auto const now = std::chrono::steady_clock::now();
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) return;
    if (config_.enabled) {
      // 1. Reap idle streams exceeding idle_stream_ttl (tail of global LRU).
      while (!global_idle_streams_.empty()) {
        auto const& oldest = global_idle_streams_.back();
        if (!IsSlotIdleExpired(*oldest, now)) break;
        auto slot = oldest;
        global_idle_streams_.pop_back();
        slot->in_pool = false;
        auto eit = entries_.find(slot->key);
        if (eit != entries_.end()) {
          eit->second.idle_streams.erase(slot->entry_idle_it);
          MaybePruneEmptyEntryLocked(slot->key);
        }
        evict_idle_ttl_.fetch_add(1, std::memory_order_relaxed);
        if (slot->descriptor) to_close.push_back(std::move(slot->descriptor));
      }

      // 2. Reap any idle streams exceeding hard non-sliding max_stream_age.
      if (config_.max_stream_age > std::chrono::milliseconds(0)) {
        for (auto it = global_idle_streams_.begin();
             it != global_idle_streams_.end();) {
          auto slot = *it;
          if (!IsSlotAgeExpired(*slot, now)) {
            ++it;
            continue;
          }
          it = global_idle_streams_.erase(it);
          slot->in_pool = false;
          auto eit = entries_.find(slot->key);
          if (eit != entries_.end()) {
            eit->second.idle_streams.erase(slot->entry_idle_it);
            MaybePruneEmptyEntryLocked(slot->key);
          }
          evict_max_age_.fetch_add(1, std::memory_order_relaxed);
          if (slot->descriptor) to_close.push_back(std::move(slot->descriptor));
        }
      }

      // 3. Bounded sweep from tail of entry_lru_ for expired Tier-A handles
      //    and stale routing tokens; prune empty expired entries.
      std::size_t scanned = 0;
      for (auto it = entry_lru_.rbegin();
           it != entry_lru_.rend() && scanned < kMaxReaperEntriesPerTick;
           ++scanned) {
        auto map_it = entries_.find(*it);
        if (map_it == entries_.end()) {
          it = std::list<CacheKey>::reverse_iterator(
              entry_lru_.erase(std::next(it).base()));
          continue;
        }
        auto& e = map_it->second;
        bool expired = false;
        if (!e.read_handle.handle().empty() && now >= e.handle_expires_at) {
          e.read_handle.Clear();
          e.routing_token.clear();
          expired = true;
        }
        if (expired && e.idle_streams.empty()) {
          auto erase_fwd = std::next(it).base();
          auto key_copy = *erase_fwd;
          ++it;
          auto mit = entries_.find(key_copy);
          if (mit != entries_.end()) {
            EraseEntryLocked(mit, to_close, /*count_entry_lru=*/false);
          }
          continue;
        }
        ++it;
      }
    }
  }
  if (!to_close.empty()) {
    CloseGracefullyAsync(std::move(to_close));
  }
  MaybeLogSummary(/*force=*/false);
  ScheduleNextReaperTick();
}

bool BidiOpenCache::ShouldBypass(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options) const {
  if (!config_.enabled) return true;
  if (config_.max_entries == 0 && config_.max_streams == 0) return true;
  if (spec.generation() == 0 && !config_.allow_unversioned) return true;
  if (call_options.has<storage_experimental::BidiOpenCacheBypassOption>() &&
      call_options.get<storage_experimental::BidiOpenCacheBypassOption>()) {
    return true;
  }
  if (call_options.has<ReadRangesOption>()) return true;
  if (spec.has_if_generation_match() || spec.has_if_generation_not_match() ||
      spec.has_if_metageneration_match() ||
      spec.has_if_metageneration_not_match()) {
    return true;
  }
  if (spec.has_read_handle() && !spec.read_handle().handle().empty()) {
    return true;
  }
  if (spec.has_common_object_request_params()) {
    return true;
  }
  if (call_options.has<google::cloud::UserProjectOption>()) {
    std::string const conn_up =
        connection_options_.has<google::cloud::UserProjectOption>()
            ? connection_options_.get<google::cloud::UserProjectOption>()
            : std::string{};
    if (call_options.get<google::cloud::UserProjectOption>() != conn_up) {
      return true;
    }
  }
  if (call_options.has<google::cloud::QuotaUserOption>()) {
    std::string const conn_qu =
        connection_options_.has<google::cloud::QuotaUserOption>()
            ? connection_options_.get<google::cloud::QuotaUserOption>()
            : std::string{};
    if (call_options.get<google::cloud::QuotaUserOption>() != conn_qu) {
      return true;
    }
  }
  if (call_options.has<google::cloud::CustomHeadersOption>()) {
    auto const& call_hdrs =
        call_options.get<google::cloud::CustomHeadersOption>();
    if (!call_hdrs.empty()) {
      if (!connection_options_.has<google::cloud::CustomHeadersOption>() ||
          call_hdrs !=
              connection_options_.get<google::cloud::CustomHeadersOption>()) {
        return true;
      }
    }
  }
  // P1-1: Bypass when per-call options override connection-level timeouts,
  // credentials, or explicitly force multi-stream optimization on.
  if (OptionValueDiffers<storage::TransferStallTimeoutOption>(
          call_options, connection_options_) ||
      OptionValueDiffers<storage::DownloadStallTimeoutOption>(
          call_options, connection_options_) ||
      OptionValueDiffers<storage::DownloadStallMinimumRateOption>(
          call_options, connection_options_) ||
      SharedPtrOptionDiffers<google::cloud::UnifiedCredentialsOption>(
          call_options, connection_options_) ||
      SharedPtrOptionDiffers<google::cloud::GrpcCredentialOption>(
          call_options, connection_options_)) {
    return true;
  }
  if (call_options.has<storage::EnableMultiStreamOptimizationOption>() &&
      call_options.get<storage::EnableMultiStreamOptimizationOption>() &&
      connection_options_.has<storage::EnableMultiStreamOptimizationOption>() &&
      !connection_options_.get<storage::EnableMultiStreamOptimizationOption>()) {
    return true;
  }
  return false;
}

BidiOpenCache::CacheKey BidiOpenCache::MakeKey(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options) const {
  auto const cs = GetDownloadChecksumSettings(call_options);
  return CacheKey{NormalizeBucket(spec.bucket()), spec.object(),
                  spec.generation(), cs.enable_crc32c, cs.enable_md5};
}

std::string BidiOpenCache::MakeObjectId(std::string const& norm_bucket,
                                        std::string const& object) {
  std::string id;
  id.reserve(norm_bucket.size() + 1 + object.size());
  id.append(norm_bucket);
  id.push_back('\0');
  id.append(object);
  return id;
}

void BidiOpenCache::RecordSeenKeyLocked(CacheKey const& key) {
  if (config_.admission_min_hits <= 1) return;
  auto it = seen_counts_.find(key);
  if (it != seen_counts_.end()) {
    ++it->second.count;
    seen_lru_.splice(seen_lru_.begin(), seen_lru_, it->second.lru_it);
    return;
  }
  std::size_t const cap = (std::max)(config_.max_entries, std::size_t{10'000});
  while (seen_counts_.size() >= cap && !seen_lru_.empty()) {
    seen_counts_.erase(seen_lru_.back());
    seen_lru_.pop_back();
  }
  seen_lru_.push_front(key);
  seen_counts_.emplace(key, SeenInfo{1, seen_lru_.begin()});
}

std::size_t BidiOpenCache::GetSeenCountLocked(CacheKey const& key) const {
  auto it = seen_counts_.find(key);
  return it == seen_counts_.end() ? 0 : it->second.count;
}

future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>
BidiOpenCache::DispatchHitAsync(
    std::shared_ptr<storage::ObjectDescriptorConnection> lease) {
  using ReturnType = std::shared_ptr<storage::ObjectDescriptorConnection>;
  auto p = std::make_shared<promise<StatusOr<ReturnType>>>();
  auto f = p->get_future();
  if (profile_hit_jitter_ms_ > 0) {
    int const delay_ms = NextThreadRandomInt(profile_hit_jitter_ms_ + 1);
    if (delay_ms > 0) {
      cq_.MakeRelativeTimer(std::chrono::milliseconds(delay_ms))
          .then([p = std::move(p), lease = std::move(lease)](auto) mutable {
            p->set_value(StatusOr<ReturnType>(std::move(lease)));
          });
      return f;
    }
  }
  // P0-5: Dispatch hit completion onto the CompletionQueue thread so caller
  // `.then()` continuations never run inline while holding caller mutexes.
  cq_.RunAsync([p = std::move(p), lease = std::move(lease)]() mutable {
    p->set_value(StatusOr<ReturnType>(std::move(lease)));
  });
  return f;
}

std::shared_ptr<storage::ObjectDescriptorConnection>
BidiOpenCache::WrapSlotInLease(
    std::shared_ptr<StreamSlot> slot,
    storage::ObjectDescriptorConnection::OpenTimings timings,
    bool multi_stream_enabled) {
  active_leases_.fetch_add(1, std::memory_order_relaxed);
  auto impl = slot->descriptor;
  auto key = slot->key;
  auto peer = slot->peer;
  auto token =
      std::make_shared<CheckoutToken>(shared_from_this(), std::move(slot));
  return std::make_shared<ScopedDescriptorLease>(
      shared_from_this(), std::move(key), std::move(impl), std::move(token),
      std::move(peer), std::move(timings), multi_stream_enabled,
      max_ranges_per_stream_, max_streams_per_lease_, peer_quarantine_ms_);
}

std::shared_ptr<BidiOpenCache::StreamSlot>
BidiOpenCache::TryCheckoutExtraSlotSync(
    CacheKey const& key, std::vector<std::string> const& avoid_peers) {
  if (config_.max_streams == 0 || config_.max_idle_per_object == 0) {
    return nullptr;
  }
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> expired_to_close;
  auto close_expired = [&]() {
    if (!expired_to_close.empty()) {
      CloseGracefullyAsync(std::move(expired_to_close));
      expired_to_close.clear();
    }
  };
  while (true) {
    std::shared_ptr<StreamSlot> candidate;
    bool age_expired = false;
    bool idle_expired = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (shutdown_) break;
      auto it = entries_.find(key);
      if (it == entries_.end() || it->second.idle_streams.empty()) break;
      // Prefer an idle slot on a different DirectPath peer than avoid_peers.
      auto chosen_it = it->second.idle_streams.begin();
      if (!avoid_peers.empty()) {
        for (auto sit = it->second.idle_streams.begin();
             sit != it->second.idle_streams.end(); ++sit) {
          if (*sit &&
              std::find(avoid_peers.begin(), avoid_peers.end(),
                        (*sit)->peer) == avoid_peers.end()) {
            chosen_it = sit;
            break;
          }
        }
      }
      candidate = *chosen_it;
      it->second.idle_streams.erase(chosen_it);
      global_idle_streams_.erase(candidate->global_idle_it);
      candidate->in_pool = false;
      MaybePruneEmptyEntryLocked(key);
      auto const now = std::chrono::steady_clock::now();
      age_expired = IsSlotAgeExpired(*candidate, now);
      idle_expired = !age_expired && IsSlotIdleExpired(*candidate, now);
    }
    if (age_expired || idle_expired) {
      if (age_expired) {
        evict_max_age_.fetch_add(1, std::memory_order_relaxed);
      } else {
        evict_idle_ttl_.fetch_add(1, std::memory_order_relaxed);
      }
      if (candidate && candidate->descriptor) {
        expired_to_close.push_back(std::move(candidate->descriptor));
      }
      continue;
    }
    if (candidate && candidate->descriptor &&
        candidate->descriptor->TryUnparkForCheckout()) {
      close_expired();
      ++candidate->reuse_count;
      extra_stream_hits_.fetch_add(1, std::memory_order_relaxed);
      active_leases_.fetch_add(1, std::memory_order_relaxed);
      return candidate;
    }
    if (candidate && candidate->descriptor) {
      evict_server_closed_.fetch_add(1, std::memory_order_relaxed);
      candidate->descriptor->Cancel();
    }
  }
  close_expired();
  return nullptr;
}

void BidiOpenCache::QuarantinePeer(std::string const& peer) {
  if (peer.empty()) return;
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> to_close;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) return;
    for (auto it = global_idle_streams_.begin();
         it != global_idle_streams_.end();) {
      auto slot = *it;
      if (!slot || slot->peer != peer) {
        ++it;
        continue;
      }
      it = global_idle_streams_.erase(it);
      slot->in_pool = false;
      auto eit = entries_.find(slot->key);
      if (eit != entries_.end()) {
        eit->second.idle_streams.erase(slot->entry_idle_it);
        MaybePruneEmptyEntryLocked(slot->key);
      }
      evict_quarantine_.fetch_add(1, std::memory_order_relaxed);
      if (slot->descriptor) to_close.push_back(std::move(slot->descriptor));
    }
  }
  if (!to_close.empty()) {
    CloseGracefullyAsync(std::move(to_close));
  }
}

void BidiOpenCache::CloseOpenStreamsGracefully(
    std::vector<std::shared_ptr<OpenStream>> streams) {
  if (streams.empty()) return;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) {
      for (auto& s : streams) {
        if (s) s->Cancel();
      }
      return;
    }
    for (auto const& s : streams) {
      if (s) closing_streams_.push_back(s);
    }
  }
  for (auto& s : streams) {
    if (!s) continue;
    graceful_closes_.fetch_add(1, std::memory_order_relaxed);
    s->CloseGracefully(cq_, std::chrono::milliseconds(1000), timeout_cancels_);
  }
}

std::shared_ptr<BidiOpenCache::StreamSlot> BidiOpenCache::MakeManagedSlot(
    CacheKey const& key, std::uint64_t epoch,
    std::shared_ptr<ObjectDescriptorImpl> descriptor) {
  auto slot = std::make_shared<StreamSlot>();
  {
    std::lock_guard<std::mutex> lk(mu_);
    slot->slot_id = ++next_slot_id_;
  }
  slot->epoch = epoch;
  slot->key = key;
  slot->created_at = std::chrono::steady_clock::now();
  slot->channel_age_at_open_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(slot->created_at -
                                                            created_at_)
          .count();
  if (descriptor) {
    slot->peer = descriptor->GetOpenTimings().peer;
  }
  slot->descriptor = std::move(descriptor);

  std::weak_ptr<BidiOpenCache> weak_cache = shared_from_this();
  std::weak_ptr<StreamSlot> weak_slot = slot;
  slot->descriptor->SetCacheCallbacks(
      [weak_cache, weak_slot] {
        if (auto c = weak_cache.lock()) {
          c->OnParkedSlotDisconnected(weak_slot);
        }
      },
      [weak_cache, key, epoch](google::storage::v2::BidiReadHandle handle,
                               std::string routing_token) {
        if (auto c = weak_cache.lock()) {
          c->UpdateHandleFromStream(key, epoch, std::move(handle),
                                    std::move(routing_token));
        }
      });
  return slot;
}

std::optional<
    future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>>
BidiOpenCache::TryCheckoutTierB(
    CacheKey const& key, std::chrono::steady_clock::time_point lookup_start,
    bool multi_stream_enabled) {
  using OpenTimings = storage::ObjectDescriptorConnection::OpenTimings;
  if (config_.max_streams == 0 || config_.max_idle_per_object == 0) {
    return std::nullopt;
  }

  std::vector<std::shared_ptr<ObjectDescriptorImpl>> expired_to_close;
  auto close_expired = [&]() {
    if (!expired_to_close.empty()) {
      CloseGracefullyAsync(std::move(expired_to_close));
      expired_to_close.clear();
    }
  };

  while (true) {
    std::shared_ptr<StreamSlot> candidate;
    bool age_expired = false;
    bool idle_expired = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (shutdown_) break;
      auto it = entries_.find(key);
      if (it == entries_.end() || it->second.idle_streams.empty()) {
        break;
      }
      entry_lru_.splice(entry_lru_.begin(), entry_lru_,
                        it->second.entry_lru_it);
      if (profile_checkout_fifo_) {
        candidate = it->second.idle_streams.back();
        it->second.idle_streams.pop_back();
      } else {
        candidate = it->second.idle_streams.front();
        it->second.idle_streams.pop_front();
      }
      global_idle_streams_.erase(candidate->global_idle_it);
      candidate->in_pool = false;
      MaybePruneEmptyEntryLocked(key);
      auto const now = std::chrono::steady_clock::now();
      age_expired = IsSlotAgeExpired(*candidate, now);
      idle_expired = !age_expired && IsSlotIdleExpired(*candidate, now);
    }
    if (age_expired || idle_expired) {
      if (age_expired) {
        evict_max_age_.fetch_add(1, std::memory_order_relaxed);
      } else {
        evict_idle_ttl_.fetch_add(1, std::memory_order_relaxed);
      }
      if (candidate && candidate->descriptor) {
        expired_to_close.push_back(std::move(candidate->descriptor));
      }
      continue;
    }
    if (candidate && candidate->descriptor &&
        candidate->descriptor->TryUnparkForCheckout()) {
      close_expired();
      hit_stream_.fetch_add(1, std::memory_order_relaxed);
      auto const hit_now = std::chrono::steady_clock::now();
      auto const lookup_ns = (std::max)(
          std::int64_t{0},
          static_cast<std::int64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  hit_now - lookup_start)
                  .count()));
      ++candidate->reuse_count;
      OpenTimings hit_timings{};
      hit_timings.start_ns = 0;
      hit_timings.write_ns = 0;
      hit_timings.reply_ns = 0;
      hit_timings.wire_rpc_issued = false;
      hit_timings.cache_outcome = OpenTimings::kOutcomeHitStream;
      hit_timings.cache_lookup_ns = lookup_ns;
      hit_timings.peer = candidate->peer;
      hit_timings.stream_uid = candidate->slot_id;
      hit_timings.stream_age_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              hit_now - candidate->created_at)
              .count();
      hit_timings.stream_idle_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              hit_now - candidate->parked_at)
              .count();
      hit_timings.stream_reuse_count = candidate->reuse_count;
      hit_timings.stream_bytes_before =
          candidate->descriptor->cumulative_bytes_read();
      hit_timings.channel_age_at_open_ms = candidate->channel_age_at_open_ms;
      return DispatchHitAsync(WrapSlotInLease(
          std::move(candidate), std::move(hit_timings), multi_stream_enabled));
    }
    if (candidate && candidate->descriptor) {
      evict_server_closed_.fetch_add(1, std::memory_order_relaxed);
      candidate->descriptor->Cancel();
    }
  }
  close_expired();
  return std::nullopt;
}

std::optional<
    future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>>
BidiOpenCache::TryFastCheckout(
    google::storage::v2::BidiReadObjectSpec const& read_spec,
    Options const& call_options) {
  if (profile_force_reopen_pct_ > 0) return std::nullopt;
  if (ShouldBypass(read_spec, call_options)) return std::nullopt;
  auto const lookup_start = std::chrono::steady_clock::now();
  CacheKey const key = MakeKey(read_spec, call_options);
  bool const mso_requested =
      call_options.has<storage::EnableMultiStreamOptimizationOption>()
          ? call_options.get<storage::EnableMultiStreamOptimizationOption>()
          : (connection_options_
                 .has<storage::EnableMultiStreamOptimizationOption>()
                 ? connection_options_
                       .get<storage::EnableMultiStreamOptimizationOption>()
                 : true);
  bool const multi_stream_enabled =
      mso_requested && max_ranges_per_stream_ > 0;
  auto hit = TryCheckoutTierB(key, lookup_start, multi_stream_enabled);
  if (hit.has_value()) {
    requests_.fetch_add(1, std::memory_order_relaxed);
    if (config_.admission_min_hits > 1) {
      std::lock_guard<std::mutex> lk(mu_);
      if (!shutdown_) RecordSeenKeyLocked(key);
    }
  }
  return hit;
}

future<StatusOr<std::shared_ptr<storage::ObjectDescriptorConnection>>>
BidiOpenCache::Open(google::storage::v2::BidiReadObjectSpec read_spec,
                    Options call_options, WireOpenFn wire_open,
                    DescriptorBuilderFn build_descriptor) {
  using ReturnType = std::shared_ptr<storage::ObjectDescriptorConnection>;
  using OpenTimings = storage::ObjectDescriptorConnection::OpenTimings;

  requests_.fetch_add(1, std::memory_order_relaxed);
  auto const lookup_start = std::chrono::steady_clock::now();

  if (ShouldBypass(read_spec, call_options)) {
    bypass_.fetch_add(1, std::memory_order_relaxed);
    return wire_open(read_spec).then(
        [read_spec, call_options = std::move(call_options),
         build_descriptor = std::move(build_descriptor)](
            auto f) mutable -> StatusOr<ReturnType> {
          auto res = f.get();
          if (!res) return std::move(res).status();
          res->timings.wire_rpc_issued = true;
          res->timings.cache_outcome = OpenTimings::kOutcomeBypassOrDisabled;
          auto effective_spec = !res->resolved_spec.bucket().empty()
                                    ? res->resolved_spec
                                    : read_spec;
          auto impl = build_descriptor(std::move(effective_spec),
                                       std::move(*res), std::move(call_options));
          return ReturnType(std::move(impl));
        });
  }

  bool const stream_pooling_enabled =
      config_.max_streams > 0 && config_.max_idle_per_object > 0;
  bool const mso_requested =
      call_options.has<storage::EnableMultiStreamOptimizationOption>()
          ? call_options.get<storage::EnableMultiStreamOptimizationOption>()
          : (connection_options_
                 .has<storage::EnableMultiStreamOptimizationOption>()
                 ? connection_options_
                       .get<storage::EnableMultiStreamOptimizationOption>()
                 : true);
  bool const multi_stream_enabled =
      mso_requested && max_ranges_per_stream_ > 0;
  if (stream_pooling_enabled && !multi_stream_enabled) {
    // Force single-stream mode (MSO=false) on pooled K=1 descriptors when
    // multi-stream range-capping is not enabled.
    call_options.set<storage::EnableMultiStreamOptimizationOption>(false);
  }
  CacheKey const key = MakeKey(read_spec, call_options);

  // 1. Attempt Tier-B 0-RTT Idle Stream Checkout (or Step 2 I1 randomized
  // forced re-open on cache hits).
  bool forced_reopen = false;
  std::string avoided_peer;
  if (profile_force_reopen_pct_ > 0 && stream_pooling_enabled) {
    bool has_live_idle = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (!shutdown_) {
        auto it = entries_.find(key);
        if (it != entries_.end() && !it->second.idle_streams.empty()) {
          auto const now = std::chrono::steady_clock::now();
          auto const& cand = profile_checkout_fifo_
                                 ? it->second.idle_streams.back()
                                 : it->second.idle_streams.front();
          if (cand && !IsSlotAgeExpired(*cand, now) &&
              !IsSlotIdleExpired(*cand, now)) {
            has_live_idle = true;
            avoided_peer = cand->peer;
          }
        }
      }
    }
    if (has_live_idle && NextThreadRandomInt(100) < profile_force_reopen_pct_) {
      forced_reopen = true;
    }
  }

  if (!forced_reopen) {
    if (auto hit = TryCheckoutTierB(key, lookup_start, multi_stream_enabled)) {
      if (config_.admission_min_hits > 1) {
        std::lock_guard<std::mutex> lk(mu_);
        if (!shutdown_) RecordSeenKeyLocked(key);
      }
      return *std::move(hit);
    }
  }

  // 2. Check Tier-A cached BidiReadHandle + routing_token + Object metadata.
  bool has_cached_handle = false;
  google::storage::v2::BidiReadHandle cached_handle;
  std::string cached_routing_token;
  std::optional<google::storage::v2::Object> cached_metadata;
  std::uint64_t entry_epoch = 0;
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> lru_evicted;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!shutdown_) {
      RecordSeenKeyLocked(key);
      if (config_.max_entries > 0) {
        auto& entry = TouchOrCreateEntryLocked(key, lru_evicted);
        entry_epoch = entry.epoch;
        cached_routing_token = entry.routing_token;
        cached_metadata = entry.metadata;
        auto const now = std::chrono::steady_clock::now();
        if (!entry.read_handle.handle().empty() &&
            now < entry.handle_expires_at) {
          has_cached_handle = true;
          cached_handle = entry.read_handle;
        }
      } else {
        // max_entries == 0 && max_streams > 0: allocate a monotonic epoch
        // without creating a persistent Entry until a slot is actually parked.
        entry_epoch = ++next_epoch_;
      }
    }
  }
  if (!lru_evicted.empty()) {
    CloseGracefullyAsync(std::move(lru_evicted));
  }

  auto const lookup_ns = (std::max)(
      std::int64_t{0},
      static_cast<std::int64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::steady_clock::now() - lookup_start)
              .count()));

  std::weak_ptr<BidiOpenCache> weak_self = shared_from_this();

  auto wrap_if_pooled = [stream_pooling_enabled, multi_stream_enabled](
                            std::shared_ptr<BidiOpenCache> const& self,
                            CacheKey const& k, std::uint64_t ep,
                            std::shared_ptr<ObjectDescriptorImpl> impl)
      -> ReturnType {
    if (!self || !stream_pooling_enabled) return ReturnType(std::move(impl));
    OpenTimings lease_timings = impl->GetOpenTimings();
    auto slot = self->MakeManagedSlot(k, ep, std::move(impl));
    lease_timings.stream_uid = slot->slot_id;
    lease_timings.channel_age_at_open_ms = slot->channel_age_at_open_ms;
    return self->WrapSlotInLease(std::move(slot), std::move(lease_timings),
                                 multi_stream_enabled);
  };

  if (has_cached_handle && !forced_reopen) {
    auto fast_spec = read_spec;
    *fast_spec.mutable_read_handle() = cached_handle;
    if (!cached_routing_token.empty()) {
      *fast_spec.mutable_routing_token() = cached_routing_token;
    }
    if (fast_spec.generation() == 0 && cached_metadata.has_value() &&
        cached_metadata->generation() > 0) {
      fast_spec.set_generation(cached_metadata->generation());
    }

    return wire_open(fast_spec).then(
        [weak_self, key, entry_epoch, read_spec, cached_metadata, lookup_ns,
         call_options = std::move(call_options), wire_open,
         build_descriptor = std::move(build_descriptor), wrap_if_pooled](
            auto f) mutable -> future<StatusOr<ReturnType>> {
          auto res = f.get();
          auto self = weak_self.lock();
          if (res.ok()) {
            if (self) {
              self->hit_handle_.fetch_add(1, std::memory_order_relaxed);
            }
            res->timings.wire_rpc_issued = true;
            res->timings.cache_outcome = OpenTimings::kOutcomeHitHandle;
            res->timings.cache_lookup_ns = lookup_ns;
            auto effective_spec = !res->resolved_spec.bucket().empty()
                                      ? res->resolved_spec
                                      : read_spec;
            auto impl = build_descriptor(
                effective_spec, std::move(*res), call_options);
            if (!impl->metadata().has_value() && cached_metadata.has_value()) {
              impl->SeedInitialMetadata(*cached_metadata);
            }
            if (self) {
              self->PopulateTierAOnOpen(key, entry_epoch,
                                        impl->GetResolvedSpec(),
                                        impl->metadata());
            }
            return make_ready_future(StatusOr<ReturnType>(
                wrap_if_pooled(self, key, entry_epoch, std::move(impl))));
          }

          if (!IsStaleHandleError(res.status())) {
            if (self) {
              self->hit_handle_error_.fetch_add(1, std::memory_order_relaxed);
            }
            return make_ready_future(
                StatusOr<ReturnType>(std::move(res).status()));
          }

          // Stale or rejected handle: invalidate Tier-A handle and fall back
          // transparently to a clean cold Open().
          if (self) {
            self->hit_handle_fallback_.fetch_add(1, std::memory_order_relaxed);
            std::lock_guard<std::mutex> lk(self->mu_);
            auto it = self->entries_.find(key);
            if (it != self->entries_.end() &&
                it->second.epoch == entry_epoch) {
              it->second.read_handle.Clear();
              it->second.routing_token.clear();
            }
          }
          return wire_open(read_spec).then(
              [weak_self, key, entry_epoch, read_spec, lookup_ns,
               call_options = std::move(call_options),
               build_descriptor = std::move(build_descriptor),
               wrap_if_pooled](auto cold_f) mutable -> StatusOr<ReturnType> {
                auto cold_res = cold_f.get();
                if (!cold_res) return std::move(cold_res).status();
                cold_res->timings.wire_rpc_issued = true;
                cold_res->timings.cache_outcome =
                    OpenTimings::kOutcomeHitHandleFallback;
                cold_res->timings.cache_lookup_ns = lookup_ns;
                auto effective_spec =
                    !cold_res->resolved_spec.bucket().empty()
                        ? cold_res->resolved_spec
                        : read_spec;
                auto impl = build_descriptor(
                    effective_spec, std::move(*cold_res), call_options);
                auto s = weak_self.lock();
                if (s) {
                  s->PopulateTierAOnOpen(key, entry_epoch,
                                         impl->GetResolvedSpec(),
                                         impl->metadata());
                }
                return wrap_if_pooled(s, key, entry_epoch, std::move(impl));
              });
        });
  }

  // 3. Cold Miss: issue normal wire Open() (reusing cached routing_token if
  // available so DirectPath/redirected buckets skip an extra redirect bounce).
  auto cold_spec = read_spec;
  if (!cached_routing_token.empty() && cold_spec.routing_token().empty()) {
    *cold_spec.mutable_routing_token() = cached_routing_token;
  }
  miss_cold_.fetch_add(1, std::memory_order_relaxed);

  return wire_open(std::move(cold_spec))
      .then([weak_self, key, entry_epoch, read_spec, lookup_ns, forced_reopen,
             avoided_peer = std::move(avoided_peer),
             call_options = std::move(call_options),
             build_descriptor = std::move(build_descriptor),
             wrap_if_pooled](auto f) mutable -> StatusOr<ReturnType> {
        auto res = f.get();
        if (!res) return std::move(res).status();
        res->timings.wire_rpc_issued = true;
        res->timings.cache_outcome = OpenTimings::kOutcomeMissCold;
        res->timings.cache_lookup_ns = lookup_ns;
        res->timings.forced_reopen = forced_reopen;
        res->timings.avoided_peer = std::move(avoided_peer);
        auto self = weak_self.lock();
        if (self) {
          res->timings.channel_age_at_open_ms =
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - self->created_at_)
                  .count();
        }
        auto effective_spec = !res->resolved_spec.bucket().empty()
                                  ? res->resolved_spec
                                  : read_spec;
        auto impl =
            build_descriptor(effective_spec, std::move(*res), call_options);
        if (self) {
          self->PopulateTierAOnOpen(key, entry_epoch, impl->GetResolvedSpec(),
                                    impl->metadata());
        }
        return wrap_if_pooled(self, key, entry_epoch, std::move(impl));
      });
}

void BidiOpenCache::ReturnCheckedOutSlot(std::shared_ptr<StreamSlot> slot,
                                         bool caller_marked_dirty) {
  auto const remaining_leases =
      active_leases_.fetch_sub(1, std::memory_order_acq_rel) - 1;
  if (!slot || !slot->descriptor) return;

  if (!config_.enabled || config_.max_streams == 0 ||
      config_.max_idle_per_object == 0) {
    if (caller_marked_dirty) {
      slot->descriptor->Cancel();
    } else {
      auto d = std::move(slot->descriptor);
      CloseGracefullyAsync({std::move(d)});
    }
    return;
  }

  auto const now = std::chrono::steady_clock::now();
  if (IsSlotAgeExpired(*slot, now)) {
    evict_max_age_.fetch_add(1, std::memory_order_relaxed);
    if (caller_marked_dirty) {
      slot->descriptor->Cancel();
    } else {
      auto d = std::move(slot->descriptor);
      CloseGracefullyAsync({std::move(d)});
    }
    return;
  }
  if (profile_prewarm_ms_ > 0 &&
      (slot->created_at - created_at_) <
          std::chrono::milliseconds(profile_prewarm_ms_)) {
    evict_admission_reject_.fetch_add(1, std::memory_order_relaxed);
    if (caller_marked_dirty) {
      slot->descriptor->Cancel();
    } else {
      auto d = std::move(slot->descriptor);
      CloseGracefullyAsync({std::move(d)});
    }
    return;
  }

  std::vector<std::shared_ptr<OpenStream>> extra_streams_to_close;
  auto const park_outcome = slot->descriptor->TryParkAfterCheckout(
      caller_marked_dirty, &extra_streams_to_close);
  if (!extra_streams_to_close.empty()) {
    CloseOpenStreamsGracefully(std::move(extra_streams_to_close));
  }
  if (park_outcome == ObjectDescriptorImpl::ParkOutcome::kEvictCancelledOrClosed) {
    evict_server_closed_.fetch_add(1, std::memory_order_relaxed);
    slot->descriptor->Cancel();
    return;
  }
  if (park_outcome == ObjectDescriptorImpl::ParkOutcome::kEvictDirty) {
    evict_dirty_.fetch_add(1, std::memory_order_relaxed);
    slot->descriptor->Cancel();
    return;
  }

  std::vector<std::shared_ptr<ObjectDescriptorImpl>> victims_to_close;
  bool shut_down_now = false;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) {
      shut_down_now = true;
    } else {
      // Check Caffeine-style scan-resistant admission filter before parking.
      if (config_.admission_min_hits > 1 &&
          GetSeenCountLocked(slot->key) < config_.admission_min_hits) {
        evict_admission_reject_.fetch_add(1, std::memory_order_relaxed);
        victims_to_close.push_back(std::move(slot->descriptor));
      } else {
        auto const obj_id = MakeObjectId(slot->key.bucket, slot->key.object);
        auto inv_it = object_invalidation_epoch_.find(obj_id);
        bool const invalidated_by_tombstone =
            inv_it != object_invalidation_epoch_.end() &&
            slot->epoch < inv_it->second;

        if (invalidated_by_tombstone) {
          evict_invalidated_.fetch_add(1, std::memory_order_relaxed);
          victims_to_close.push_back(std::move(slot->descriptor));
        } else {
          bool epoch_matches = false;
          Entry* entry_ptr = nullptr;
          if (config_.max_entries > 0) {
            auto it = entries_.find(slot->key);
            if (it != entries_.end() && it->second.epoch == slot->epoch) {
              entry_lru_.splice(entry_lru_.begin(), entry_lru_,
                                it->second.entry_lru_it);
              entry_ptr = &it->second;
              epoch_matches = true;
            }
          } else {
            // max_entries == 0 && max_streams > 0: create temporary holder
            // entry keyed to slot->epoch (pruned when idle_streams empties).
            auto it = entries_.find(slot->key);
            if (it == entries_.end()) {
              entry_lru_.push_front(slot->key);
              Entry e;
              e.epoch = slot->epoch;
              e.entry_lru_it = entry_lru_.begin();
              auto [ins_it, ok] = entries_.emplace(slot->key, std::move(e));
              object_index_[obj_id].push_back(slot->key);
              UpdatePeak(peak_entries_,
                         static_cast<std::int64_t>(entries_.size()));
              entry_ptr = &ins_it->second;
              epoch_matches = true;
            } else if (it->second.epoch <= slot->epoch) {
              it->second.epoch = slot->epoch;
              entry_lru_.splice(entry_lru_.begin(), entry_lru_,
                                it->second.entry_lru_it);
              entry_ptr = &it->second;
              epoch_matches = true;
            }
          }

          if (!epoch_matches || !entry_ptr) {
            evict_invalidated_.fetch_add(1, std::memory_order_relaxed);
            victims_to_close.push_back(std::move(slot->descriptor));
          } else {
            auto& entry = *entry_ptr;
            // Enforce per-object idle stream cap (evict oldest idle stream).
            while (entry.idle_streams.size() >= config_.max_idle_per_object) {
              auto victim = entry.idle_streams.back();
              entry.idle_streams.pop_back();
              global_idle_streams_.erase(victim->global_idle_it);
              victim->in_pool = false;
              evict_per_obj_.fetch_add(1, std::memory_order_relaxed);
              if (victim->descriptor) {
                victims_to_close.push_back(std::move(victim->descriptor));
              }
            }
            // Enforce global MaxStreams LRU cap (evict globally oldest idle).
            while (global_idle_streams_.size() >= config_.max_streams) {
              auto victim = global_idle_streams_.back();
              global_idle_streams_.pop_back();
              victim->in_pool = false;
              auto victim_key = victim->key;
              auto eit = entries_.find(victim_key);
              if (eit != entries_.end()) {
                eit->second.idle_streams.erase(victim->entry_idle_it);
                if (victim_key != slot->key) {
                  MaybePruneEmptyEntryLocked(victim_key);
                }
              }
              evict_lru_streams_.fetch_add(1, std::memory_order_relaxed);
              if (victim->descriptor) {
                victims_to_close.push_back(std::move(victim->descriptor));
              }
            }

            slot->parked_at = now;
            slot->in_pool = true;
            entry.idle_streams.push_front(slot);
            slot->entry_idle_it = entry.idle_streams.begin();
            global_idle_streams_.push_front(slot);
            slot->global_idle_it = global_idle_streams_.begin();
            parks_.fetch_add(1, std::memory_order_relaxed);
            UpdatePeak(peak_idle_streams_,
                       static_cast<std::int64_t>(global_idle_streams_.size()));
          }
        }
      }
    }
  }

  if (shut_down_now && slot->descriptor) {
    evict_shutdown_.fetch_add(1, std::memory_order_relaxed);
    slot->descriptor->Cancel();
  }
  if (!victims_to_close.empty()) {
    CloseGracefullyAsync(std::move(victims_to_close));
  }
  if (remaining_leases == 0) {
    MaybeLogSummary(/*force=*/false);
  }
}

void BidiOpenCache::OnParkedSlotDisconnected(
    std::weak_ptr<StreamSlot> weak_slot) {
  auto slot = weak_slot.lock();
  if (!slot) return;
  bool removed = false;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (slot->in_pool) {
      slot->in_pool = false;
      global_idle_streams_.erase(slot->global_idle_it);
      auto eit = entries_.find(slot->key);
      if (eit != entries_.end()) {
        eit->second.idle_streams.erase(slot->entry_idle_it);
        MaybePruneEmptyEntryLocked(slot->key);
      }
      removed = true;
    }
  }
  if (removed) {
    evict_server_closed_.fetch_add(1, std::memory_order_relaxed);
  }
}

void BidiOpenCache::UpdateHandleFromStream(
    CacheKey const& key, std::uint64_t epoch,
    google::storage::v2::BidiReadHandle handle, std::string routing_token) {
  if (handle.handle().empty() || config_.max_entries == 0) return;
  std::lock_guard<std::mutex> lk(mu_);
  if (shutdown_) return;
  auto const obj_id = MakeObjectId(key.bucket, key.object);
  auto inv_it = object_invalidation_epoch_.find(obj_id);
  if (inv_it != object_invalidation_epoch_.end() && epoch < inv_it->second) {
    return;
  }
  auto it = entries_.find(key);
  if (it == entries_.end() || it->second.epoch != epoch) return;
  auto const now = std::chrono::steady_clock::now();
  bool const handle_changed =
      it->second.read_handle.handle() != handle.handle();
  it->second.read_handle = std::move(handle);
  if (!routing_token.empty()) {
    it->second.routing_token = std::move(routing_token);
  }
  // Non-sliding handle TTL: only set expiry when a fresh handle arrives.
  if (handle_changed || it->second.handle_expires_at ==
                            std::chrono::steady_clock::time_point{}) {
    it->second.handle_expires_at = now + config_.handle_ttl;
  }
}

void BidiOpenCache::PopulateTierAOnOpen(
    CacheKey const& key, std::uint64_t expected_epoch,
    google::storage::v2::BidiReadObjectSpec const& resolved_spec,
    std::optional<google::storage::v2::Object> const& metadata) {
  if (!config_.enabled || config_.max_entries == 0) return;
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> evicted;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) return;
    auto const obj_id = MakeObjectId(key.bucket, key.object);
    auto inv_it = object_invalidation_epoch_.find(obj_id);
    if (inv_it != object_invalidation_epoch_.end() &&
        expected_epoch < inv_it->second) {
      return;
    }
    auto it = entries_.find(key);
    if (it == entries_.end() || it->second.epoch != expected_epoch) {
      // P0-3 fix: Entry was invalidated or evicted while Open() was in flight;
      // never re-populate with stale state.
      return;
    }
    entry_lru_.splice(entry_lru_.begin(), entry_lru_, it->second.entry_lru_it);
    auto& entry = it->second;
    if (metadata.has_value()) {
      entry.metadata = *metadata;
    }
    if (!resolved_spec.routing_token().empty()) {
      entry.routing_token = resolved_spec.routing_token();
    }
    if (resolved_spec.has_read_handle() &&
        !resolved_spec.read_handle().handle().empty()) {
      bool const handle_changed =
          entry.read_handle.handle() != resolved_spec.read_handle().handle();
      entry.read_handle = resolved_spec.read_handle();
      if (handle_changed ||
          entry.handle_expires_at == std::chrono::steady_clock::time_point{}) {
        entry.handle_expires_at =
            std::chrono::steady_clock::now() + config_.handle_ttl;
      }
    }
  }
  if (!evicted.empty()) {
    CloseGracefullyAsync(std::move(evicted));
  }
}

void BidiOpenCache::EraseEntryLocked(
    std::unordered_map<CacheKey, Entry, absl::Hash<CacheKey>>::iterator it,
    std::vector<std::shared_ptr<ObjectDescriptorImpl>>& evicted_to_close,
    bool count_entry_lru) {
  CacheKey const key = it->first;
  for (auto& slot : it->second.idle_streams) {
    slot->in_pool = false;
    global_idle_streams_.erase(slot->global_idle_it);
    if (count_entry_lru) {
      evict_entry_lru_.fetch_add(1, std::memory_order_relaxed);
    }
    if (slot->descriptor) {
      evicted_to_close.push_back(std::move(slot->descriptor));
    }
  }
  entry_lru_.erase(it->second.entry_lru_it);
  entries_.erase(it);

  auto const obj_id = MakeObjectId(key.bucket, key.object);
  auto idx_it = object_index_.find(obj_id);
  if (idx_it != object_index_.end()) {
    auto& vec = idx_it->second;
    vec.erase(std::remove(vec.begin(), vec.end(), key), vec.end());
    if (vec.empty()) object_index_.erase(idx_it);
  }
}

void BidiOpenCache::MaybePruneEmptyEntryLocked(CacheKey const& key) {
  if (config_.max_entries != 0) return;
  auto it = entries_.find(key);
  if (it != entries_.end() && it->second.idle_streams.empty()) {
    std::vector<std::shared_ptr<ObjectDescriptorImpl>> unused;
    EraseEntryLocked(it, unused, /*count_entry_lru=*/false);
  }
}

BidiOpenCache::Entry& BidiOpenCache::TouchOrCreateEntryLocked(
    CacheKey const& key,
    std::vector<std::shared_ptr<ObjectDescriptorImpl>>& evicted_to_close) {
  auto it = entries_.find(key);
  if (it != entries_.end()) {
    entry_lru_.splice(entry_lru_.begin(), entry_lru_, it->second.entry_lru_it);
    return it->second;
  }

  while (config_.max_entries > 0 && entries_.size() >= config_.max_entries &&
         !entry_lru_.empty()) {
    CacheKey victim_key = entry_lru_.back();
    auto vit = entries_.find(victim_key);
    if (vit != entries_.end()) {
      EraseEntryLocked(vit, evicted_to_close, /*count_entry_lru=*/true);
    } else {
      entry_lru_.pop_back();
    }
  }

  entry_lru_.push_front(key);
  Entry e;
  // P0-3b: Cache-wide monotonic epoch eliminates Epoch ABA across eviction &
  // recreation.
  e.epoch = ++next_epoch_;
  e.entry_lru_it = entry_lru_.begin();
  auto [ins_it, ok] = entries_.emplace(key, std::move(e));
  object_index_[MakeObjectId(key.bucket, key.object)].push_back(key);
  UpdatePeak(peak_entries_, static_cast<std::int64_t>(entries_.size()));
  return ins_it->second;
}

void BidiOpenCache::InvalidateObject(std::string const& bucket,
                                     std::string const& object) {
  if (!config_.enabled || object.empty()) return;
  std::string const obj_id = MakeObjectId(NormalizeBucket(bucket), object);
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> to_close;
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::uint64_t const inv_epoch = ++next_epoch_;
    if (object_invalidation_epoch_.size() >= kMaxInvalidationTombstones &&
        object_invalidation_epoch_.find(obj_id) ==
            object_invalidation_epoch_.end()) {
      object_invalidation_epoch_.clear();
    }
    object_invalidation_epoch_[obj_id] = inv_epoch;

    // P1-3: O(1) lookup via object_index_ instead of O(N) full scan under mu_.
    auto idx_it = object_index_.find(obj_id);
    if (idx_it != object_index_.end()) {
      auto keys = idx_it->second;
      for (auto const& k : keys) {
        auto eit = entries_.find(k);
        if (eit == entries_.end()) continue;
        auto& e = eit->second;
        e.epoch = inv_epoch;
        e.metadata.reset();
        e.read_handle.Clear();
        e.routing_token.clear();
        e.handle_expires_at = {};
        for (auto& slot : e.idle_streams) {
          slot->in_pool = false;
          global_idle_streams_.erase(slot->global_idle_it);
          evict_invalidated_.fetch_add(1, std::memory_order_relaxed);
          if (slot->descriptor) to_close.push_back(std::move(slot->descriptor));
        }
        e.idle_streams.clear();
        MaybePruneEmptyEntryLocked(k);
      }
    }
  }
  if (!to_close.empty()) {
    CloseGracefullyAsync(std::move(to_close));
  }
}

void BidiOpenCache::CloseGracefullyAsync(
    std::vector<std::shared_ptr<ObjectDescriptorImpl>> descriptors) {
  bool shut_down_now = false;
  {
    std::lock_guard<std::mutex> lk(mu_);
    shut_down_now = shutdown_;
  }
  std::vector<std::shared_ptr<OpenStream>> started;
  for (auto& d : descriptors) {
    if (!d) continue;
    if (shut_down_now) {
      d->Cancel();
      continue;
    }
    graceful_closes_.fetch_add(1, std::memory_order_relaxed);
    auto svec = d->ShutdownGracefully(cq_, std::chrono::milliseconds(1000),
                                      timeout_cancels_);
    for (auto& s : svec) {
      if (s) started.push_back(std::move(s));
    }
  }
  if (!started.empty()) {
    bool cancel_immediately = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (shutdown_) {
        cancel_immediately = true;
      } else {
        if (closing_streams_.size() >= 64) {
          auto out = closing_streams_.begin();
          for (auto& w : closing_streams_) {
            if (!w.expired()) *out++ = std::move(w);
          }
          closing_streams_.erase(out, closing_streams_.end());
        }
        for (auto const& s : started) {
          closing_streams_.push_back(s);
        }
      }
    }
    if (cancel_immediately) {
      for (auto& s : started) s->Cancel();
    }
  }
}

void BidiOpenCache::Shutdown() {
  future<void> timer_to_cancel;
  std::vector<std::shared_ptr<ObjectDescriptorImpl>> to_cancel;
  std::vector<std::shared_ptr<OpenStream>> streams_to_cancel;
  bool already_shutdown = false;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (shutdown_) {
      already_shutdown = true;
    } else {
      shutdown_ = true;
      timer_to_cancel = std::move(reaper_timer_);
      for (auto& slot : global_idle_streams_) {
        slot->in_pool = false;
        evict_shutdown_.fetch_add(1, std::memory_order_relaxed);
        if (slot->descriptor) to_cancel.push_back(std::move(slot->descriptor));
      }
      global_idle_streams_.clear();
      for (auto& w : closing_streams_) {
        if (auto s = w.lock()) streams_to_cancel.push_back(std::move(s));
      }
      closing_streams_.clear();
      for (auto& [k, e] : entries_) {
        e.idle_streams.clear();
      }
      entries_.clear();
      entry_lru_.clear();
      object_index_.clear();
      object_invalidation_epoch_.clear();
      seen_counts_.clear();
      seen_lru_.clear();
    }
  }
  if (already_shutdown) return;
  if (timer_to_cancel.valid()) timer_to_cancel.cancel();
  // Fast Cancel() on shutdown so executor teardown never waits on network RTTs.
  for (auto& d : to_cancel) {
    if (d) d->Cancel();
  }
  for (auto& s : streams_to_cancel) {
    if (s) s->Cancel();
  }
  MaybeLogSummary(/*force=*/true);
}

std::int64_t BidiOpenCache::TotalTrackedEvents() const {
  return requests_.load(std::memory_order_relaxed) +
         parks_.load(std::memory_order_relaxed) +
         evict_idle_ttl_.load(std::memory_order_relaxed) +
         evict_max_age_.load(std::memory_order_relaxed) +
         evict_admission_reject_.load(std::memory_order_relaxed) +
         evict_lru_streams_.load(std::memory_order_relaxed) +
         evict_per_obj_.load(std::memory_order_relaxed) +
         evict_entry_lru_.load(std::memory_order_relaxed) +
         evict_server_closed_.load(std::memory_order_relaxed) +
         evict_dirty_.load(std::memory_order_relaxed) +
         evict_invalidated_.load(std::memory_order_relaxed) +
         evict_shutdown_.load(std::memory_order_relaxed);
}

void BidiOpenCache::MaybeLogSummary(bool force) {
  if (!clog_enabled_) return;
  auto const reqs = requests_.load(std::memory_order_relaxed);
  if (reqs == 0) return;

  auto const events = TotalTrackedEvents();
  auto const now = std::chrono::steady_clock::now();
  std::int64_t idle_now = 0;
  std::int64_t entries_now = 0;
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!force) {
      if (events == last_logged_events_) return;
      bool const quiescent =
          active_leases_.load(std::memory_order_relaxed) == 0;
      if (!quiescent && (now - last_log_time_) < std::chrono::seconds(30)) {
        return;
      }
    }
    last_logged_events_ = events;
    last_log_time_ = now;
    idle_now = static_cast<std::int64_t>(global_idle_streams_.size());
    entries_now = static_cast<std::int64_t>(entries_.size());
  }

  auto const seq = log_seq_.fetch_add(1, std::memory_order_relaxed) + 1;
  std::fprintf(
      stderr,
      "[gcs-bidi-open-cache-summary] instance=%s seq=%lld enabled=%d "
      "max_entries=%zu max_streams=%zu max_idle_per_obj=%zu "
      "idle_ttl_ms=%lld max_age_ms=%lld handle_ttl_ms=%lld "
      "allow_unversioned=%d admission_min_hits=%zu "
      "requests=%lld wire_open_rpcs=%lld hit_stream=%lld hit_handle=%lld "
      "hit_handle_fallback=%lld hit_handle_error=%lld miss_cold=%lld "
      "bypass=%lld parks=%lld evict_idle_ttl=%lld evict_max_age=%lld "
      "evict_admission_reject=%lld evict_lru_streams=%lld evict_per_obj=%lld "
      "evict_entry_lru=%lld evict_server_closed=%lld evict_dirty=%lld "
      "evict_invalidated=%lld evict_shutdown=%lld graceful_closes=%lld "
      "timeout_cancels=%lld active_leases=%lld idle_now=%lld entries_now=%lld "
      "peak_idle_streams=%lld peak_entries=%lld "
      "prof_reopen_pct=%d prof_jitter_ms=%d prof_prewarm_ms=%d prof_fifo=%d "
      "max_rng_per_strm=%zu extra_hits=%lld evict_quarantine=%lld\n",
      instance_id_.c_str(), static_cast<long long>(seq),
      config_.enabled ? 1 : 0, config_.max_entries, config_.max_streams,
      config_.max_idle_per_object,
      static_cast<long long>(config_.idle_stream_ttl.count()),
      static_cast<long long>(config_.max_stream_age.count()),
      static_cast<long long>(config_.handle_ttl.count()),
      config_.allow_unversioned ? 1 : 0, config_.admission_min_hits,
      static_cast<long long>(reqs),
      static_cast<long long>(
          wire_open_rpcs_->load(std::memory_order_relaxed)),
      static_cast<long long>(hit_stream_.load(std::memory_order_relaxed)),
      static_cast<long long>(hit_handle_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          hit_handle_fallback_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          hit_handle_error_.load(std::memory_order_relaxed)),
      static_cast<long long>(miss_cold_.load(std::memory_order_relaxed)),
      static_cast<long long>(bypass_.load(std::memory_order_relaxed)),
      static_cast<long long>(parks_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_idle_ttl_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_max_age_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          evict_admission_reject_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          evict_lru_streams_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_per_obj_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_entry_lru_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          evict_server_closed_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_dirty_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          evict_invalidated_.load(std::memory_order_relaxed)),
      static_cast<long long>(evict_shutdown_.load(std::memory_order_relaxed)),
      static_cast<long long>(graceful_closes_.load(std::memory_order_relaxed)),
      static_cast<long long>(timeout_cancels_->load(std::memory_order_relaxed)),
      static_cast<long long>(active_leases_.load(std::memory_order_relaxed)),
      static_cast<long long>(idle_now), static_cast<long long>(entries_now),
      static_cast<long long>(
          peak_idle_streams_.load(std::memory_order_relaxed)),
      static_cast<long long>(peak_entries_.load(std::memory_order_relaxed)),
      profile_force_reopen_pct_, profile_hit_jitter_ms_, profile_prewarm_ms_,
      profile_checkout_fifo_ ? 1 : 0, max_ranges_per_stream_,
      static_cast<long long>(
          extra_stream_hits_.load(std::memory_order_relaxed)),
      static_cast<long long>(
          evict_quarantine_.load(std::memory_order_relaxed)));
  std::fflush(stderr);
}

BidiOpenCache::StatsSnapshot BidiOpenCache::GetStats() const {
  StatsSnapshot s;
  s.enabled = config_.enabled;
  s.requests = requests_.load(std::memory_order_relaxed);
  s.hit_stream = hit_stream_.load(std::memory_order_relaxed);
  s.hit_handle = hit_handle_.load(std::memory_order_relaxed);
  s.hit_handle_fallback = hit_handle_fallback_.load(std::memory_order_relaxed);
  s.hit_handle_error = hit_handle_error_.load(std::memory_order_relaxed);
  s.miss_cold = miss_cold_.load(std::memory_order_relaxed);
  s.bypass = bypass_.load(std::memory_order_relaxed);
  s.wire_open_rpcs = wire_open_rpcs_->load(std::memory_order_relaxed);
  s.parks = parks_.load(std::memory_order_relaxed);
  s.evict_idle_ttl = evict_idle_ttl_.load(std::memory_order_relaxed);
  s.evict_max_age = evict_max_age_.load(std::memory_order_relaxed);
  s.evict_admission_reject =
      evict_admission_reject_.load(std::memory_order_relaxed);
  s.evict_lru_streams = evict_lru_streams_.load(std::memory_order_relaxed);
  s.evict_per_obj = evict_per_obj_.load(std::memory_order_relaxed);
  s.evict_entry_lru = evict_entry_lru_.load(std::memory_order_relaxed);
  s.evict_server_closed = evict_server_closed_.load(std::memory_order_relaxed);
  s.evict_dirty = evict_dirty_.load(std::memory_order_relaxed);
  s.evict_invalidated = evict_invalidated_.load(std::memory_order_relaxed);
  s.evict_shutdown = evict_shutdown_.load(std::memory_order_relaxed);
  s.graceful_closes = graceful_closes_.load(std::memory_order_relaxed);
  s.timeout_cancels = timeout_cancels_->load(std::memory_order_relaxed);
  s.active_leases = active_leases_.load(std::memory_order_relaxed);
  s.peak_idle_streams = peak_idle_streams_.load(std::memory_order_relaxed);
  s.peak_entries = peak_entries_.load(std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lk(mu_);
    s.idle_now = static_cast<std::int64_t>(global_idle_streams_.size());
    s.entries_now = static_cast<std::int64_t>(entries_.size());
  }
  return s;
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
