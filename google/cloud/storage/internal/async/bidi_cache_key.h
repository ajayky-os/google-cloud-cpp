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

#ifndef GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_CACHE_KEY_H
#define GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_CACHE_KEY_H

#include "google/cloud/options.h"
#include "google/cloud/version.h"
#include "google/storage/v2/storage.pb.h"
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

/// Why a `BidiReadObject` request cannot participate in handle or stream
/// caching.
enum class BidiCacheBypassReason {
  kNone,
  kEmptyBucketOrObject,
  kUnversioned,
  kInitialReadRanges,
  kPrecondition,
  kCallerReadHandle,
  kCallerRoutingToken,
  kReadMask,
  kInvalidCsek,
  kPerCallCredentials,
  kPerCallRequestMetadata,
  kPerCallTimeoutOverride,
  kPerCallMultiStreamOverride,
};

/// Returns a stable human-readable label for @p reason.
std::string_view ToString(BidiCacheBypassReason reason);

/**
 * Canonical lookup key shared by Tier-A (`BidiReadHandleCache`) and Tier-B
 * (`BidiStreamPool`).
 *
 * Including `user_project`, `csek_algorithm`, locally computed `csek_sha256`,
 * and download checksum validation settings isolates requester-pays billing
 * contexts, customer-supplied encryption keys (CSEK), and hash validator state
 * across callers sharing an `AsyncConnectionImpl`.
 */
struct BidiCacheKey {
  std::string bucket;
  std::string object;
  std::int64_t generation = 0;
  std::string user_project;
  std::string csek_algorithm;
  std::string csek_sha256;
  bool enable_crc32c = false;
  bool enable_md5 = false;

  friend bool operator==(BidiCacheKey const& lhs, BidiCacheKey const& rhs);
  friend bool operator!=(BidiCacheKey const& lhs, BidiCacheKey const& rhs);
};

/// Hash functor for `BidiCacheKey`.
struct BidiCacheKeyHash {
  std::size_t operator()(BidiCacheKey const& key) const noexcept;
};

/// Strips the `"projects/_/buckets/"` resource prefix if present so writes
/// (which may use bare bucket names) and reads normalize identically.
std::string NormalizeBidiBucketName(std::string_view bucket);

/// Builds a collision-free object identifier (`normalized_bucket + '\0' +
/// object`) used for write invalidation across all generations and keys of an
/// object.
std::string MakeBidiObjectId(std::string_view bucket, std::string_view object);

/**
 * Checks whether a `BidiReadObject` request is safe to serve from or admit
 * into Tier-A (`BidiReadHandleCache`).
 *
 * Enforces security and semantic invariants (bucket/object presence, versioned
 * generation, preconditions, read masks, caller-supplied handle/routing token,
 * local CSEK SHA-256 verification, and per-call credential overrides).
 */
BidiCacheBypassReason CheckBidiHandleCacheEligibility(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options, Options const& connection_options,
    bool allow_unversioned);

/**
 * Checks whether a `BidiReadObject` request is safe to serve from or admit
 * into Tier-B (`BidiStreamPool`).
 *
 * Includes all Tier-A checks plus stream-baked per-call overrides (initial read
 * ranges, custom headers, quota/authority/user-ip/compression/setup options,
 * stall timeouts, and multi-stream optimization overrides).
 */
BidiCacheBypassReason CheckBidiStreamPoolEligibility(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options, Options const& connection_options,
    bool allow_unversioned);

/// Builds the canonical `BidiCacheKey` for an eligible request, computing the
/// 32-byte SHA-256 of any CSEK key material locally rather than trusting
/// caller-supplied digest fields.
BidiCacheKey MakeBidiCacheKey(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options);

/// Returns true only when @p object is finalized (has `finalize_time`).
/// Unfinalized appendable Zonal objects are mutable and must never be cached.
bool IsFinalizedBidiObject(google::storage::v2::Object const& object);

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#endif  // GOOGLE_CLOUD_CPP_GOOGLE_CLOUD_STORAGE_INTERNAL_ASYNC_BIDI_CACHE_KEY_H
