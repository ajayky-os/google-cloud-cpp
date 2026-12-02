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

#include "google/cloud/storage/internal/async/open_stream.h"
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

OpenStream::OpenStream(
    std::unique_ptr<StreamingRpc> rpc,
    std::shared_ptr<google::cloud::internal::AsyncStreamReadActivityState>
        activity)
    : rpc_(std::move(rpc)), activity_(std::move(activity)) {}

void OpenStream::Cancel() {
  future<void> timer;
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    cancel_ = true;
    timer = std::move(graceful_timer_);
  }
  if (timer.valid()) timer.cancel();
  rpc_->Cancel();
  std::unique_lock<std::mutex> lk(state_mu_);
  MaybeFinishLocked(std::move(lk));
}

void OpenStream::SetReadActive(bool active) {
  if (activity_) activity_->SetActive(active);
}

void OpenStream::CloseGracefully(
    CompletionQueue& cq, std::chrono::milliseconds timeout,
    std::shared_ptr<std::atomic<std::int64_t>> timeout_cancels_counter) {
  bool must_cancel_instead = false;
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (cancel_ || finish_issued_ || closing_gracefully_) {
      return;
    }
    closing_gracefully_ = true;
    // Keep this OpenStream alive until rpc_->Finish() completes, even after
    // ObjectDescriptorImpl is destroyed by the cache eviction path.
    graceful_keepalive_ = shared_from_this();
    if (pending_start_ || pending_write_) {
      // Cannot legally issue WritesDone() while Start() or Write() is in
      // flight; fall back to Cancel() so gRPC invariants always hold.
      must_cancel_instead = true;
    } else {
      pending_write_ = true;
    }
  }
  SetReadActive(false);
  if (must_cancel_instead) {
    Cancel();
    return;
  }

  std::weak_ptr<OpenStream> weak = shared_from_this();
  auto timer = cq.MakeRelativeTimer(timeout).then(
      [weak, counter = std::move(timeout_cancels_counter)](auto f) {
        if (!f.get().ok()) return;
        if (auto self = weak.lock()) {
          bool should_cancel = false;
          {
            std::lock_guard<std::mutex> lk(self->state_mu_);
            should_cancel = !self->finish_issued_ && !self->cancel_;
          }
          if (should_cancel) {
            if (counter) counter->fetch_add(1, std::memory_order_relaxed);
            self->Cancel();
          }
        }
      });
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (!finish_issued_ && !cancel_) {
      graceful_timer_ = std::move(timer);
    }
  }
  if (timer.valid()) timer.cancel();

  // Hold strong ref across WritesDone() and drive MaybeFinishLocked() on
  // completion. Both orderings (WritesDone-before-EOF and EOF-before-WritesDone)
  // converge in MaybeFinishLocked() once all pending ops have completed.
  rpc_->WritesDone().then([s = shared_from_this()](auto f) mutable {
    auto self = std::move(s);
    auto const ok = f.get();
    bool need_cancel = false;
    {
      std::unique_lock<std::mutex> lk(self->state_mu_);
      self->pending_write_ = false;
      self->writes_done_completed_ = true;
      if (!ok && !self->finish_issued_ && !self->cancel_) {
        need_cancel = true;
      } else {
        self->MaybeFinishLocked(std::move(lk));
        return;
      }
    }
    if (need_cancel) self->Cancel();
  });
}

future<bool> OpenStream::Start() {
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (cancel_ || closing_gracefully_ || finish_issued_) {
      return make_ready_future(false);
    }
    pending_start_ = true;
  }
  return rpc_->Start().then([s = shared_from_this()](auto f) mutable {
    auto self = std::move(s);
    auto const val = f.get();
    bool cancelled = false;
    {
      std::unique_lock<std::mutex> lk(self->state_mu_);
      self->pending_start_ = false;
      cancelled = self->cancel_;
      self->MaybeFinishLocked(std::move(lk));
    }
    if (cancelled) return false;
    return val;
  });
}

future<bool> OpenStream::Write(
    google::storage::v2::BidiReadObjectRequest const& request) {
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (cancel_ || closing_gracefully_ || finish_issued_) {
      return make_ready_future(false);
    }
    pending_write_ = true;
  }
  return rpc_->Write(request, grpc::WriteOptions{})
      .then([s = shared_from_this()](auto f) mutable {
        auto self = std::move(s);
        auto const val = f.get();
        bool cancelled = false;
        {
          std::unique_lock<std::mutex> lk(self->state_mu_);
          self->pending_write_ = false;
          cancelled = self->cancel_;
          self->MaybeFinishLocked(std::move(lk));
        }
        if (cancelled) return false;
        return val;
      });
}

future<bool> OpenStream::WritesDone() {
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (cancel_ || closing_gracefully_ || finish_issued_) {
      return make_ready_future(false);
    }
    pending_write_ = true;
  }
  return rpc_->WritesDone().then([s = shared_from_this()](auto f) mutable {
    auto self = std::move(s);
    auto const val = f.get();
    bool cancelled = false;
    {
      std::unique_lock<std::mutex> lk(self->state_mu_);
      self->pending_write_ = false;
      cancelled = self->cancel_;
      self->MaybeFinishLocked(std::move(lk));
    }
    if (cancelled) return false;
    return val;
  });
}

future<OpenStream::ReadType> OpenStream::Read() {
  {
    std::lock_guard<std::mutex> lk(state_mu_);
    if (cancel_ || closing_gracefully_ || finish_issued_) {
      return make_ready_future(ReadType(std::nullopt));
    }
    pending_read_ = true;
  }
  return rpc_->Read().then([s = shared_from_this()](auto f) mutable {
    auto self = std::move(s);
    auto val = f.get();
    bool cancelled = false;
    bool drain_more = false;
    {
      std::unique_lock<std::mutex> lk(self->state_mu_);
      self->pending_read_ = false;
      cancelled = self->cancel_;
      if (self->closing_gracefully_ && !self->cancel_) {
        if (val.has_value()) {
          // Unexpected late server message while draining a graceful close:
          // keep reading until EOF so Finish() is only called after server EOF.
          self->pending_read_ = true;
          drain_more = true;
        } else {
          self->MaybeFinishLocked(std::move(lk));
          return ReadType(std::nullopt);
        }
      } else {
        self->MaybeFinishLocked(std::move(lk));
      }
    }
    if (drain_more) {
      self->DrainReadLoop();
      return ReadType(std::nullopt);
    }
    if (cancelled) return ReadType(std::nullopt);
    return val;
  });
}

void OpenStream::DrainReadLoop() {
  rpc_->Read().then([self = shared_from_this()](auto rf) mutable {
    auto rval = rf.get();
    bool keep_draining = false;
    {
      std::unique_lock<std::mutex> lk(self->state_mu_);
      self->pending_read_ = false;
      if (self->closing_gracefully_ && !self->cancel_ && rval.has_value()) {
        self->pending_read_ = true;
        keep_draining = true;
      } else {
        self->MaybeFinishLocked(std::move(lk));
        return;
      }
    }
    if (keep_draining) {
      self->DrainReadLoop();
    }
  });
}

future<Status> OpenStream::Finish() {
  std::unique_lock<std::mutex> lk(state_mu_);
  if (finish_issued_ || closing_gracefully_ || finish_requested_) return {};
  if (pending_start_ || pending_read_ || pending_write_) {
    // Defer Finish() until all pending Start/Read/Write operations unwind so
    // we never violate gRPC's contract by calling Finish() concurrently with a
    // pending write or read.
    finish_requested_ = true;
    deferred_finish_promise_ = std::make_shared<promise<Status>>();
    return deferred_finish_promise_->get_future();
  }
  finish_issued_ = true;
  auto timer = std::move(graceful_timer_);
  lk.unlock();
  if (timer.valid()) timer.cancel();
  return rpc_->Finish().then([s = shared_from_this()](auto f) mutable {
    auto result = f.get();
    {
      std::lock_guard<std::mutex> flk(s->state_mu_);
      s->graceful_keepalive_.reset();
    }
    s.reset();
    return result;
  });
}

void OpenStream::OnStart() {
  std::unique_lock<std::mutex> lk(state_mu_);
  pending_start_ = false;
  MaybeFinishLocked(std::move(lk));
}

void OpenStream::OnWrite() {
  std::unique_lock<std::mutex> lk(state_mu_);
  pending_write_ = false;
  MaybeFinishLocked(std::move(lk));
}

void OpenStream::OnRead() {
  std::unique_lock<std::mutex> lk(state_mu_);
  pending_read_ = false;
  MaybeFinishLocked(std::move(lk));
}

void OpenStream::MaybeFinishLocked(std::unique_lock<std::mutex> lk) {
  if (finish_issued_) return;
  bool const ready_for_cancel = cancel_;
  bool const ready_for_graceful = closing_gracefully_ && writes_done_completed_;
  bool const ready_for_deferred = finish_requested_;
  if (!ready_for_cancel && !ready_for_graceful && !ready_for_deferred) return;
  if (pending_start_ || pending_read_ || pending_write_) return;
  finish_issued_ = true;
  auto timer = std::move(graceful_timer_);
  auto deferred = std::move(deferred_finish_promise_);
  lk.unlock();
  if (timer.valid()) timer.cancel();
  LaunchFinish(std::move(deferred));
}

void OpenStream::LaunchFinish(
    std::shared_ptr<promise<Status>> deferred_promise) {
  auto self = shared_from_this();
  rpc_->Finish().then(
      [s = std::move(self), deferred = std::move(deferred_promise)](
          auto f) mutable {
        auto result = f.get();
        if (deferred) deferred->set_value(result);
        {
          std::lock_guard<std::mutex> flk(s->state_mu_);
          s->graceful_keepalive_.reset();
        }
        s.reset();
      });
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google
