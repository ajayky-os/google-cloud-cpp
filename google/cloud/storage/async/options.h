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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_ASYNC_OPTIONS_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_ASYNC_OPTIONS_H

#include "google/cloud/internal/attributes.h"
#include "google/cloud/version.h"
#include <chrono>
#include <cstdint>
#include <string>

namespace google {
namespace cloud {
namespace storage {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/**
 * If enabled, the client computes (if necessary) and validates the CRC32C
 * checksum of an object during uploads and downloads.
 *
 * The option has no effect if the service does not return a CRC32C hash.
 *
 * @deprecated Use `UploadChecksumValidationOption` and
 * `DownloadChecksumValidationOption` instead.
 */
struct GOOGLE_CLOUD_CPP_DEPRECATED(
    "Use UploadChecksumValidationOption and DownloadChecksumValidationOption "
    "instead") EnableCrc32cValidationOption {
  using Type = bool;
};

/**
 * If this option is present, the client does not compute the MD5 hash of an
 * object during uploads or downloads.
 *
 * Using a known value of the CRC32C checksum can reduce the computation
 * overhead of an object upload or download. It also provides better end to end
 * integrity when the object data is obtained from a source that provides such
 * checksums. Note that this option has no effect if the service does not return
 * or compute a CRC32C checksum.
 */
struct GOOGLE_CLOUD_CPP_DEPRECATED("Use PrecomputedChecksumsOption instead")
    UseCrc32cValueOption {
  using Type = std::uint32_t;
};

/**
 * If enabled, the client computes (if necessary) and validates the MD5 hash
 * of an object during uploads and downloads.
 *
 * The option has no effect for partial downloads or any other circumstance
 * where the service does not return a MD5 hash.
 *
 * @deprecated Use `UploadChecksumValidationOption` and
 * `DownloadChecksumValidationOption` instead.
 */
struct GOOGLE_CLOUD_CPP_DEPRECATED(
    "Use UploadChecksumValidationOption and DownloadChecksumValidationOption "
    "instead") EnableMD5ValidationOption {
  using Type = bool;
};

/**
 * If this option is present, the client does not compute the MD5 hash of an
 * object during uploads or downloads.
 *
 * Using a known value of the MD5 hash can reduce the computation overhead of
 * an object upload or download. It also provides better end to end integrity
 * when the object data is obtained from a source that provides such checksums.
 * Note that this option has no effect if the service does not return or compute
 * a MD5 hash.
 */
struct GOOGLE_CLOUD_CPP_DEPRECATED("Use PrecomputedChecksumsOption instead")
    UseMD5ValueOption {
  using Type = std::string;
};

/**
 * Use this option to limit the size of `ObjectDescriptor::Read()` requests.
 *
 * @par Example
 * @code
 * auto client = gcs::AsyncClient(gcs::MakeAsyncConnection(
 *   Options{}.set<MaximumRangeSizeOption>(128L * 1024 * 1024)));
 * @endcode
 */
struct MaximumRangeSizeOption {
  using Type = std::int64_t;
};

/**
 * If enabled, the client uses multiple streams for downloading
 * objects, which can improve performance for large objects.
 *
 * The option has no effect if the service does not support multi-stream
 * uploads or downloads.
 */
struct EnableMultiStreamOptimizationOption {
  using Type = bool;
};

#define GOOGLE_CLOUD_CPP_HAVE_BIDI_OPEN_TIMINGS 1

/**
 * If enabled, records sub-stage steady_clock durations (`Start`, `Write`, and
 * initial `Read` reply) during `OpenObject` and exposes them via
 * `ObjectDescriptor::GetOpenTimings()`. Defaults to `false` (zero clock reads).
 */
struct BidiOpenTimingsOption {
  using Type = bool;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage

namespace storage_experimental {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

#define GOOGLE_CLOUD_CPP_HAVE_BIDI_OPEN_CACHE 1

/**
 * Enables the SDK-internal `BidiReadObject` open handle & warm-stream cache
 * behind `AsyncClient::Open()`. Defaults to `false` (opt-in).
 */
struct EnableBidiOpenCacheOption {
  using Type = bool;
};

/**
 * Maximum number of object entries (`Tier-A` metadata + `BidiReadHandle` +
 * `routing_token`) retained per `AsyncClient` connection. Defaults to `10,000`.
 */
struct BidiOpenCacheMaxEntriesOption {
  using Type = std::size_t;
};

/**
 * Maximum total idle parked `BidiReadObject` streams (`Tier-B` `K = 1`
 * exclusive-checkout slots) retained per `AsyncClient` connection. Defaults to
 * `256`. Setting `0` disables `Tier-B` stream pooling while keeping `Tier-A`
 * handle/metadata caching active.
 */
struct BidiOpenCacheMaxStreamsOption {
  using Type = std::size_t;
};

/**
 * Maximum idle parked `BidiReadObject` streams retained for any single object
 * key. Defaults to `8`.
 */
struct BidiOpenCacheMaxIdleStreamsPerObjectOption {
  using Type = std::size_t;
};

/**
 * Maximum time-to-live for cached `Tier-A` `BidiReadHandle` / `Object` metadata
 * entries (clamped to server `refresh_after` when present). Defaults to 5 min.
 */
struct BidiOpenCacheHandleTtlOption {
  using Type = std::chrono::milliseconds;
};

/**
 * Maximum idle duration before a parked `Tier-B` `BidiReadObject` stream is
 * gracefully half-closed (`WritesDone`) by the background reaper. Defaults to
 * 60s.
 */
struct BidiOpenCacheIdleStreamTtlOption {
  using Type = std::chrono::milliseconds;
};

/**
 * Hard non-sliding maximum lifetime of any cached `Tier-B` stream from its
 * initial creation time. Prevents unbounded staleness and long-lived backend
 * pinning. `0` disables the hard age cap. Defaults to `60s`.
 */
struct BidiOpenCacheMaxStreamAgeOption {
  using Type = std::chrono::milliseconds;
};

/**
 * Allows caching opens where `BidiReadObjectSpec::generation() == 0`
 * (unversioned reads). Defaults to `false` so read-after-write consistency is
 * preserved by default; enable explicitly only for read-only or bounded-
 * staleness workloads.
 */
struct BidiOpenCacheAllowUnversionedOption {
  using Type = bool;
};

/**
 * Minimum number of recent opens of an object key required before its idle
 * stream is admitted (parked) into the `Tier-B` stream pool (Caffeine-style
 * scan-resistant admission filter). `1` parks on first open; `2` rejects
 * one-shot scan files from polluting the idle stream pool. Defaults to `1`.
 */
struct BidiOpenCacheAdmissionMinHitsOption {
  using Type = std::size_t;
};

/**
 * Reserved / deprecated option kept for ABI/config compatibility. Defaults to
 * `false`.
 */
struct BidiOpenCacheBackgroundRefreshOption {
  using Type = bool;
};

/**
 * Per-call option on `AsyncClient::Open()` that bypasses `BidiOpenCache` lookup
 * and insertion when set to `true`. Defaults to `false`.
 */
struct BidiOpenCacheBypassOption {
  using Type = bool;
};

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_experimental
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_ASYNC_OPTIONS_H
