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

#include "google/cloud/internal/disable_deprecation_warnings.inc"
#include "google/cloud/storage/internal/async/bidi_cache_key.h"
#include "google/cloud/storage/async/options.h"
#include "google/cloud/storage/internal/async/checksum_helpers.h"
#include "google/cloud/storage/internal/async/options.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/common_options.h"
#include "google/cloud/credentials.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/sha256_hash.h"
#include <functional>
#include <tuple>
#include <utility>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN

namespace {

constexpr std::string_view kBucketResourcePrefix = "projects/_/buckets/";

void HashCombine(std::size_t& seed, std::size_t value) noexcept {
  // Golden-ratio fractional mixing constant cast to `std::size_t` for 32/64-bit
  // portability without narrowing warnings.
  auto constexpr kGoldenRatio = static_cast<std::size_t>(0x9e3779b97f4a7c15ULL);
  seed ^= value + kGoldenRatio + (seed << 6) + (seed >> 2);
}

template <typename OptionT>
bool OptionValueDiffers(Options const& call_options,
                        Options const& connection_options) {
  if (!call_options.has<OptionT>()) return false;
  if (!connection_options.has<OptionT>()) return true;
  return call_options.get<OptionT>() != connection_options.get<OptionT>();
}

template <typename OptionT>
bool SharedPtrOptionDiffers(Options const& call_options,
                            Options const& connection_options) {
  if (!call_options.has<OptionT>()) return false;
  if (!connection_options.has<OptionT>()) return true;
  return call_options.get<OptionT>().get() !=
         connection_options.get<OptionT>().get();
}

std::string Sha256BytesToString(google::cloud::internal::Sha256Type const& h) {
  return std::string(reinterpret_cast<char const*>(h.data()), h.size());
}

bool HasInvalidCsek(google::storage::v2::BidiReadObjectSpec const& spec) {
  if (!spec.has_common_object_request_params()) return false;
  google::storage::v2::CommonObjectRequestParams const& params =
      spec.common_object_request_params();
  bool const any_csek_field = !params.encryption_algorithm().empty() ||
                              !params.encryption_key_bytes().empty() ||
                              !params.encryption_key_sha256_bytes().empty();
  if (!any_csek_field) return false;

  // Reject keyless (SHA-only) or algorithm-less requests so callers cannot hit
  // a cached CSEK handle/stream without presenting valid key material.
  if (params.encryption_algorithm().empty() ||
      params.encryption_key_bytes().empty()) {
    return true;
  }

  // If the caller also supplied a digest, verify it matches the actual key.
  if (!params.encryption_key_sha256_bytes().empty()) {
    std::string const computed = Sha256BytesToString(
        google::cloud::internal::Sha256Hash(params.encryption_key_bytes()));
    if (params.encryption_key_sha256_bytes() != computed) return true;
  }
  return false;
}

bool HasPerCallStreamMetadataOverride(Options const& call_options,
                                      Options const& connection_options) {
  if (OptionValueDiffers<google::cloud::QuotaUserOption>(call_options,
                                                         connection_options) ||
      OptionValueDiffers<google::cloud::CustomHeadersOption>(
          call_options, connection_options) ||
      OptionValueDiffers<google::cloud::AuthorityOption>(call_options,
                                                         connection_options) ||
      OptionValueDiffers<google::cloud::UserIpOption>(call_options,
                                                      connection_options) ||
      OptionValueDiffers<google::cloud::GrpcCompressionAlgorithmOption>(
          call_options, connection_options)) {
    return true;
  }
  // `GrpcSetupOption` holds a non-comparable `std::function`; conservatively
  // bypass when set on the call without a connection-level counterpart.
  return call_options.has<google::cloud::internal::GrpcSetupOption>() &&
         !connection_options.has<google::cloud::internal::GrpcSetupOption>();
}

bool HasPerCallTimeoutOverride(Options const& call_options,
                               Options const& connection_options) {
  return OptionValueDiffers<storage::TransferStallTimeoutOption>(
             call_options, connection_options) ||
         OptionValueDiffers<storage::DownloadStallTimeoutOption>(
             call_options, connection_options) ||
         OptionValueDiffers<storage::DownloadStallMinimumRateOption>(
             call_options, connection_options);
}

}  // namespace

std::string_view ToString(BidiCacheBypassReason reason) {
  switch (reason) {
    case BidiCacheBypassReason::kNone:
      return "NONE";
    case BidiCacheBypassReason::kEmptyBucketOrObject:
      return "EMPTY_BUCKET_OR_OBJECT";
    case BidiCacheBypassReason::kUnversioned:
      return "UNVERSIONED";
    case BidiCacheBypassReason::kInitialReadRanges:
      return "INITIAL_READ_RANGES";
    case BidiCacheBypassReason::kPrecondition:
      return "PRECONDITION";
    case BidiCacheBypassReason::kCallerReadHandle:
      return "CALLER_READ_HANDLE";
    case BidiCacheBypassReason::kCallerRoutingToken:
      return "CALLER_ROUTING_TOKEN";
    case BidiCacheBypassReason::kReadMask:
      return "READ_MASK";
    case BidiCacheBypassReason::kInvalidCsek:
      return "INVALID_CSEK";
    case BidiCacheBypassReason::kPerCallCredentials:
      return "PER_CALL_CREDENTIALS";
    case BidiCacheBypassReason::kPerCallRequestMetadata:
      return "PER_CALL_REQUEST_METADATA";
    case BidiCacheBypassReason::kPerCallTimeoutOverride:
      return "PER_CALL_TIMEOUT_OVERRIDE";
    case BidiCacheBypassReason::kPerCallMultiStreamOverride:
      return "PER_CALL_MULTI_STREAM_OVERRIDE";
  }
  return "UNKNOWN";
}

bool operator==(BidiCacheKey const& lhs, BidiCacheKey const& rhs) {
  return std::tie(lhs.bucket, lhs.object, lhs.generation, lhs.user_project,
                  lhs.csek_algorithm, lhs.csek_sha256, lhs.enable_crc32c,
                  lhs.enable_md5) ==
         std::tie(rhs.bucket, rhs.object, rhs.generation, rhs.user_project,
                  rhs.csek_algorithm, rhs.csek_sha256, rhs.enable_crc32c,
                  rhs.enable_md5);
}

bool operator!=(BidiCacheKey const& lhs, BidiCacheKey const& rhs) {
  return !(lhs == rhs);
}

std::size_t BidiCacheKeyHash::operator()(
    BidiCacheKey const& key) const noexcept {
  std::size_t seed = std::hash<std::string>{}(key.bucket);
  HashCombine(seed, std::hash<std::string>{}(key.object));
  HashCombine(seed, std::hash<std::int64_t>{}(key.generation));
  HashCombine(seed, std::hash<std::string>{}(key.user_project));
  HashCombine(seed, std::hash<std::string>{}(key.csek_algorithm));
  HashCombine(seed, std::hash<std::string>{}(key.csek_sha256));
  HashCombine(seed, std::hash<bool>{}(key.enable_crc32c));
  HashCombine(seed, std::hash<bool>{}(key.enable_md5));
  return seed;
}

std::string NormalizeBidiBucketName(std::string_view bucket) {
  if (bucket.size() > kBucketResourcePrefix.size() &&
      bucket.substr(0, kBucketResourcePrefix.size()) == kBucketResourcePrefix) {
    return std::string(bucket.substr(kBucketResourcePrefix.size()));
  }
  return std::string(bucket);
}

std::string MakeBidiObjectId(std::string_view bucket, std::string_view object) {
  std::string const normalized = NormalizeBidiBucketName(bucket);
  std::string id;
  id.reserve(normalized.size() + 1 + object.size());
  id.append(normalized);
  id.push_back('\0');
  id.append(object);
  return id;
}

BidiCacheBypassReason CheckBidiHandleCacheEligibility(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options, Options const& connection_options,
    bool allow_unversioned) {
  if (spec.bucket().empty() || spec.object().empty()) {
    return BidiCacheBypassReason::kEmptyBucketOrObject;
  }
  if (spec.generation() == 0 && !allow_unversioned) {
    return BidiCacheBypassReason::kUnversioned;
  }
  if (spec.has_if_generation_match() || spec.has_if_generation_not_match() ||
      spec.has_if_metageneration_match() ||
      spec.has_if_metageneration_not_match()) {
    return BidiCacheBypassReason::kPrecondition;
  }
  if (spec.has_read_handle() && !spec.read_handle().handle().empty()) {
    return BidiCacheBypassReason::kCallerReadHandle;
  }
  if (spec.has_routing_token() && !spec.routing_token().empty()) {
    return BidiCacheBypassReason::kCallerRoutingToken;
  }
  if (spec.has_read_mask() ||
      OptionValueDiffers<google::cloud::FieldMaskOption>(call_options,
                                                         connection_options)) {
    return BidiCacheBypassReason::kReadMask;
  }
  if (HasInvalidCsek(spec)) {
    return BidiCacheBypassReason::kInvalidCsek;
  }
  if (SharedPtrOptionDiffers<google::cloud::UnifiedCredentialsOption>(
          call_options, connection_options) ||
      SharedPtrOptionDiffers<google::cloud::GrpcCredentialOption>(
          call_options, connection_options)) {
    return BidiCacheBypassReason::kPerCallCredentials;
  }
  return BidiCacheBypassReason::kNone;
}

BidiCacheBypassReason CheckBidiStreamPoolEligibility(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options, Options const& connection_options,
    bool allow_unversioned) {
  BidiCacheBypassReason const handle_reason = CheckBidiHandleCacheEligibility(
      spec, call_options, connection_options, allow_unversioned);
  if (handle_reason != BidiCacheBypassReason::kNone) return handle_reason;
  if (call_options.has<ReadRangesOption>()) {
    return BidiCacheBypassReason::kInitialReadRanges;
  }
  if (HasPerCallStreamMetadataOverride(call_options, connection_options)) {
    return BidiCacheBypassReason::kPerCallRequestMetadata;
  }
  if (HasPerCallTimeoutOverride(call_options, connection_options)) {
    return BidiCacheBypassReason::kPerCallTimeoutOverride;
  }
  if (OptionValueDiffers<storage::EnableMultiStreamOptimizationOption>(
          call_options, connection_options)) {
    return BidiCacheBypassReason::kPerCallMultiStreamOverride;
  }
  return BidiCacheBypassReason::kNone;
}

BidiCacheKey MakeBidiCacheKey(
    google::storage::v2::BidiReadObjectSpec const& spec,
    Options const& call_options) {
  ChecksumSettings const checksum = GetDownloadChecksumSettings(call_options);
  std::string user_project =
      call_options.has<google::cloud::UserProjectOption>()
          ? call_options.get<google::cloud::UserProjectOption>()
          : std::string{};
  std::string csek_algorithm;
  std::string csek_sha256;
  if (spec.has_common_object_request_params()) {
    google::storage::v2::CommonObjectRequestParams const& params =
        spec.common_object_request_params();
    if (!params.encryption_key_bytes().empty()) {
      csek_algorithm = params.encryption_algorithm();
      csek_sha256 = Sha256BytesToString(
          google::cloud::internal::Sha256Hash(params.encryption_key_bytes()));
    }
  }
  return BidiCacheKey{NormalizeBidiBucketName(spec.bucket()),
                      spec.object(),
                      spec.generation(),
                      std::move(user_project),
                      std::move(csek_algorithm),
                      std::move(csek_sha256),
                      checksum.enable_crc32c,
                      checksum.enable_md5};
}

bool IsFinalizedBidiObject(google::storage::v2::Object const& object) {
  return object.has_finalize_time();
}

GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#include "google/cloud/internal/diagnostics_pop.inc"
