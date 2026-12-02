// Copyright 2024 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_INTERNAL_ASYNC_READ_WRITE_STREAM_TIMEOUT_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_INTERNAL_ASYNC_READ_WRITE_STREAM_TIMEOUT_H

#include "google/cloud/async_streaming_read_write_rpc.h"
#include "google/cloud/completion_queue.h"
#include "google/cloud/version.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>

namespace google {
namespace cloud {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace internal {

/**
 * Shared read-demand state between a higher-level multiplexed stream owner
 * (such as `ObjectDescriptorImpl`) and `AsyncStreamingReadWriteRpcTimeout`.
 *
 * When a stream keeps a background `Read()` permanently posted while idle (e.g.
 * to detect server `GOAWAY` / EOF or unsolicited handle refreshes while parked
 * in a pool), `read_active` is set to `false` whenever no ranges are in flight
 * so `per_read_timeout` does not falsely cancel healthy idle streams, while
 * re-arming automatically and enforcing `per_read_timeout` from
 * `max(read_posted_ns, active_since_ns)` as soon as `read_active` becomes
 * `true`.
 */
struct AsyncStreamReadActivityState {
  static std::int64_t NowSteadyNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }

  void SetActive(bool active) {
    if (active) {
      active_since_ns.store(NowSteadyNs(), std::memory_order_release);
      read_active.store(true, std::memory_order_release);
    } else {
      read_active.store(false, std::memory_order_release);
    }
  }

  std::atomic<bool> read_active{true};
  std::atomic<std::int64_t> active_since_ns{NowSteadyNs()};
};

/**
 * A decorator to timeout each `Write*()` and `Read()` call in a streaming
 * read-write RPC.
 *
 * Streaming read-write RPCs are often used to send and/or receive large amounts
 * of data. The total amount of data transferred in a single RPC is often
 * unknown at the time request is started. The canonical example of these
 * requests is "upload a GCS object" or "read a GCS object".
 *
 * An absolute timeout for these requests is very hard to get right. Set the
 * timeout too small, and large requests timeout when they shouldn't. Set the
 * timeout too large, and the request may stall and this goes undetected for
 * too long.
 *
 * gRPC only allows setting timeouts when the request is started, and the size
 * of the request is unknown at that time. We need a different mechanism to
 * detect stalled streaming RPCS.
 *
 * We prefer to estimate a "per write" and "per read" timeout. The size of
 * each message, and thus their expected transfer times are better known. These
 * are still estimations, but we can set a conservative limit; something that
 * implies a minimum "bytes per second" rate. For example, setting the limit to
 * 10s in Google Cloud Storage implies a minimum rate of 200 KiB/s, which is
 * about 3 orders of magnitude smaller than the observed upload rate.
 */
template <typename Request, typename Response>
class AsyncStreamingReadWriteRpcTimeout
    : public AsyncStreamingReadWriteRpc<Request, Response> {
 public:
  AsyncStreamingReadWriteRpcTimeout(
      CompletionQueue cq, std::chrono::milliseconds start_timeout,
      std::chrono::milliseconds per_read_timeout,
      std::chrono::milliseconds per_write_timeout,
      std::unique_ptr<AsyncStreamingReadWriteRpc<Request, Response>> child,
      std::shared_ptr<AsyncStreamReadActivityState> activity = {})
      : state_(std::make_shared<State>(std::move(cq), start_timeout,
                                       per_read_timeout, per_write_timeout,
                                       std::move(child), std::move(activity))) {}

  ~AsyncStreamingReadWriteRpcTimeout() override {
    if (state_) state_->CancelActiveReadWatchdog();
  }

  void Cancel() override { state_->Cancel(); }

  future<bool> Start() override { return state_->Start(); }

  future<std::optional<Response>> Read() override { return state_->Read(); }

  future<bool> Write(Request const& request,
                     grpc::WriteOptions options) override {
    return state_->Write(request, std::move(options));
  }

  future<bool> WritesDone() override { return state_->WritesDone(); }

  future<Status> Finish() override { return state_->child->Finish(); }

  RpcMetadata GetRequestMetadata() const override {
    return state_->child->GetRequestMetadata();
  }

 private:
  // We need to keep the state in a separate object because we will be using
  // `shared_from_this()` (and `WeakFromThis()`) to setup callbacks. Requiring
  // `AsyncStreamingReadWriteRpcTimeout` to be a `shared_ptr<>` would require
  // changes to all the other decorators.
  struct State : public std::enable_shared_from_this<State> {
    State(CompletionQueue c, std::chrono::milliseconds s,
          std::chrono::milliseconds r, std::chrono::milliseconds w,
          std::unique_ptr<AsyncStreamingReadWriteRpc<Request, Response>> ch,
          std::shared_ptr<AsyncStreamReadActivityState> act = {})
        : cq(std::move(c)),
          start_timeout(s),
          per_read_timeout(r),
          per_write_timeout(w),
          child(std::move(ch)),
          activity(std::move(act)) {}

    std::weak_ptr<State> WeakFromThis() { return this->shared_from_this(); }

    struct ReadWatchdogOp
        : public std::enable_shared_from_this<ReadWatchdogOp> {
      std::weak_ptr<State> parent;
      CompletionQueue cq;
      std::chrono::milliseconds per_read_timeout;
      std::shared_ptr<AsyncStreamReadActivityState> activity;
      std::int64_t const read_posted_ns;
      std::mutex mu;
      std::atomic<bool> stopped{false};
      std::atomic<bool> resolved{false};
      future<void> current_chain;
      promise<bool> done;

      ReadWatchdogOp(std::weak_ptr<State> p, CompletionQueue c,
                     std::chrono::milliseconds timeout,
                     std::shared_ptr<AsyncStreamReadActivityState> act)
          : parent(std::move(p)),
            cq(std::move(c)),
            per_read_timeout(timeout),
            activity(std::move(act)),
            read_posted_ns(AsyncStreamReadActivityState::NowSteadyNs()) {}

      future<bool> Start() {
        std::weak_ptr<ReadWatchdogOp> w = this->shared_from_this();
        done = promise<bool>([w] {
          if (auto self = w.lock()) self->CancelTimer();
        });
        auto f = done.get_future();
        Arm(per_read_timeout);
        return f;
      }

      void CancelTimer() {
        future<void> to_cancel;
        {
          std::lock_guard<std::mutex> lk(mu);
          if (stopped.exchange(true, std::memory_order_acq_rel)) return;
          to_cancel = std::move(current_chain);
        }
        if (to_cancel.valid()) to_cancel.cancel();
      }

      void FinishOnce(bool expired) {
        if (resolved.exchange(true, std::memory_order_acq_rel)) return;
        done.set_value(expired);
      }

      void Arm(std::chrono::milliseconds delay) {
        if (delay <= std::chrono::milliseconds(0)) {
          delay = std::chrono::milliseconds(1);
        }
        if (stopped.load(std::memory_order_acquire)) {
          FinishOnce(false);
          return;
        }
        auto self = this->shared_from_this();
        auto chain = cq.MakeRelativeTimer(delay).then([self](auto f) {
          self->OnTimerTick(f.get().ok());
        });
        bool cancel_now = false;
        {
          std::lock_guard<std::mutex> lk(mu);
          if (stopped.load(std::memory_order_acquire)) {
            cancel_now = true;
          } else {
            current_chain = std::move(chain);
          }
        }
        if (cancel_now && chain.valid()) chain.cancel();
      }

      void OnTimerTick(bool timer_ok) {
        if (!timer_ok || stopped.load(std::memory_order_acquire)) {
          FinishOnce(false);
          return;
        }
        auto p = parent.lock();
        if (!p) {
          FinishOnce(false);
          return;
        }
        if (activity &&
            !activity->read_active.load(std::memory_order_acquire)) {
          Arm(per_read_timeout);
          return;
        }
        std::int64_t const now_ns =
            AsyncStreamReadActivityState::NowSteadyNs();
        std::int64_t const active_ns =
            activity ? activity->active_since_ns.load(std::memory_order_acquire)
                     : read_posted_ns;
        std::int64_t const baseline_ns = (std::max)(read_posted_ns, active_ns);
        auto const elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::nanoseconds(
                    (std::max)(std::int64_t{0}, now_ns - baseline_ns)));
        if (elapsed_ms < per_read_timeout) {
          Arm(per_read_timeout - elapsed_ms);
          return;
        }
        p->OnTimer(true);
        FinishOnce(true);
      }
    };

    future<bool> Start() {
      auto watchdog = CreateWatchdog(start_timeout);
      return child->Start().then(
          [watchdog = std::move(watchdog), w = WeakFromThis()](auto f) mutable {
            if (auto self = w.lock()) {
              return self->OnStart(std::move(watchdog), f.get());
            }
            watchdog.cancel();
            return watchdog.then([](auto) { return false; });
          });
    }

    future<bool> OnStart(future<bool> watchdog, bool start) {
      watchdog.cancel();
      return watchdog.then([w = WeakFromThis(), start](auto f) {
        auto expired = f.get();
        return !expired && start;
      });
    }

    future<std::optional<Response>> Read() {
      auto watchdog = CreateReadWatchdog();
      return child->Read().then(
          [wd = std::move(watchdog), w = WeakFromThis()](auto f) mutable {
            if (auto self = w.lock())
              return self->OnRead(std::move(wd), f.get());
            wd.cancel();
            return wd.then([](auto) { return std::optional<Response>{}; });
          });
    }

    future<bool> CreateReadWatchdog() {
      if (per_read_timeout == std::chrono::milliseconds(0)) {
        return make_ready_future(false);
      }
      auto op = std::make_shared<ReadWatchdogOp>(
          WeakFromThis(), cq, per_read_timeout, activity);
      bool already_cancelled = false;
      {
        std::lock_guard<std::mutex> lk(op_mu);
        already_cancelled = cancelled;
        if (!already_cancelled) current_read_op = op;
      }
      if (already_cancelled) return make_ready_future(false);
      return op->Start();
    }

    void CancelActiveReadWatchdog() {
      std::shared_ptr<ReadWatchdogOp> rop;
      std::shared_ptr<ReadWatchdogOp> wop;
      {
        std::lock_guard<std::mutex> lk(op_mu);
        rop = current_read_op.lock();
        wop = current_write_op.lock();
        current_read_op.reset();
        current_write_op.reset();
      }
      if (rop) rop->CancelTimer();
      if (wop) wop->CancelTimer();
    }

    void Cancel() {
      std::shared_ptr<ReadWatchdogOp> rop;
      std::shared_ptr<ReadWatchdogOp> wop;
      {
        std::lock_guard<std::mutex> lk(op_mu);
        cancelled = true;
        rop = current_read_op.lock();
        wop = current_write_op.lock();
        current_read_op.reset();
        current_write_op.reset();
      }
      if (rop) rop->CancelTimer();
      if (wop) wop->CancelTimer();
      child->Cancel();
    }

    future<std::optional<Response>> OnRead(future<bool> watchdog,
                                           std::optional<Response> response) {
      watchdog.cancel();
      return watchdog.then(
          [w = WeakFromThis(), r = std::move(response)](auto f) mutable {
            auto expired = f.get();
            if (expired) return std::optional<Response>{};
            return std::move(r);
          });
    }

    future<bool> Write(Request const& request, grpc::WriteOptions wo) {
      auto watchdog = CreateWatchdog(per_write_timeout);
      return child->Write(request, std::move(wo))
          .then([wd = std::move(watchdog), w = WeakFromThis()](auto f) mutable {
            if (auto self = w.lock()) {
              return self->OnWrite(std::move(wd), f.get());
            }
            wd.cancel();
            return wd.then([](auto) { return false; });
          });
    }

    future<bool> OnWrite(future<bool> watchdog, bool write) {
      watchdog.cancel();
      return watchdog.then([w = WeakFromThis(), write](auto f) mutable {
        auto expired = f.get();
        return !expired && write;
      });
    }

    future<bool> WritesDone() {
      auto watchdog = CreateWatchdog(per_write_timeout);
      return child->WritesDone().then(
          [wd = std::move(watchdog), w = WeakFromThis()](auto f) mutable {
            if (auto self = w.lock()) {
              return self->OnWritesDone(std::move(wd), f.get());
            }
            wd.cancel();
            return wd.then([](auto) { return false; });
          });
    }

    future<bool> OnWritesDone(future<bool> watchdog, bool done) {
      watchdog.cancel();
      return watchdog.then([w = WeakFromThis(), done](auto f) mutable {
        auto expired = f.get();
        return !expired && done;
      });
    }

    future<bool> CreateWatchdog(std::chrono::milliseconds timeout) {
      if (timeout == std::chrono::milliseconds(0)) {
        return make_ready_future(false);
      }
      auto op = std::make_shared<ReadWatchdogOp>(
          WeakFromThis(), cq, timeout,
          std::shared_ptr<AsyncStreamReadActivityState>{});
      bool already_cancelled = false;
      {
        std::lock_guard<std::mutex> lk(op_mu);
        already_cancelled = cancelled;
        if (!already_cancelled) current_write_op = op;
      }
      if (already_cancelled) return make_ready_future(false);
      return op->Start();
    }

    bool OnTimer(bool expired) {
      if (expired) child->Cancel();
      return expired;
    }

    CompletionQueue cq;
    std::chrono::milliseconds start_timeout;
    std::chrono::milliseconds per_read_timeout;
    std::chrono::milliseconds per_write_timeout;
    std::unique_ptr<AsyncStreamingReadWriteRpc<Request, Response>> child;
    std::shared_ptr<AsyncStreamReadActivityState> activity;
    std::mutex op_mu;
    bool cancelled = false;
    std::weak_ptr<ReadWatchdogOp> current_read_op;
    std::weak_ptr<ReadWatchdogOp> current_write_op;
  };
  std::shared_ptr<State> state_;
};

}  // namespace internal
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_INTERNAL_ASYNC_READ_WRITE_STREAM_TIMEOUT_H
