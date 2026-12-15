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
#include "google/cloud/storage/internal/async/options.h"
#include "google/cloud/storage/options.h"
#include "google/cloud/common_options.h"
#include "google/cloud/credentials.h"
#include "google/cloud/grpc_options.h"
#include "google/cloud/internal/sha256_hash.h"
#include <gmock/gmock.h>
#include <grpcpp/security/credentials.h>
#include <chrono>
#include <memory>
#include <string>
#include <unordered_set>

namespace google {
namespace cloud {
namespace storage_internal {
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_BEGIN
namespace {

using ::testing::Eq;
using ::testing::Ne;
using ::testing::Not;
using ::testing::StrEq;

google::storage::v2::BidiReadObjectSpec MakeVersionedSpec() {
  google::storage::v2::BidiReadObjectSpec spec;
  spec.set_bucket("projects/_/buckets/test-bucket");
  spec.set_object("path/to/object.parquet");
  spec.set_generation(42);
  return spec;
}

std::string ComputeSha256(std::string const& raw_key) {
  google::cloud::internal::Sha256Type const digest =
      google::cloud::internal::Sha256Hash(raw_key);
  return std::string(reinterpret_cast<char const*>(digest.data()),
                     digest.size());
}

/// @test Verify bucket resource prefix normalization handles prefixed and bare
/// bucket names consistently.
TEST(BidiCacheKeyTest, NormalizeBucketName) {
  EXPECT_THAT(NormalizeBidiBucketName("projects/_/buckets/my-bucket"),
              StrEq("my-bucket"));
  EXPECT_THAT(NormalizeBidiBucketName("my-bucket"), StrEq("my-bucket"));
  EXPECT_THAT(NormalizeBidiBucketName("projects/_/buckets/"),
              StrEq("projects/_/buckets/"));
  EXPECT_THAT(NormalizeBidiBucketName(""), StrEq(""));
}

/// @test Verify object IDs normalize bucket names and separate bucket/object
/// with a null delimiter so different splits never collide.
TEST(BidiCacheKeyTest, MakeObjectIdNormalizesAndPreventsCollision) {
  EXPECT_THAT(MakeBidiObjectId("projects/_/buckets/my-bucket", "a/b"),
              Eq(MakeBidiObjectId("my-bucket", "a/b")));
  EXPECT_THAT(MakeBidiObjectId("a", "b/c"), Ne(MakeBidiObjectId("a/b", "c")));
}

/// @test Verify ToString returns distinct labels for all bypass reasons.
TEST(BidiCacheKeyTest, BypassReasonToStringCoversAllValues) {
  std::unordered_set<std::string_view> const labels = {
      ToString(BidiCacheBypassReason::kNone),
      ToString(BidiCacheBypassReason::kEmptyBucketOrObject),
      ToString(BidiCacheBypassReason::kUnversioned),
      ToString(BidiCacheBypassReason::kInitialReadRanges),
      ToString(BidiCacheBypassReason::kPrecondition),
      ToString(BidiCacheBypassReason::kCallerReadHandle),
      ToString(BidiCacheBypassReason::kCallerRoutingToken),
      ToString(BidiCacheBypassReason::kReadMask),
      ToString(BidiCacheBypassReason::kInvalidCsek),
      ToString(BidiCacheBypassReason::kPerCallCredentials),
      ToString(BidiCacheBypassReason::kPerCallRequestMetadata),
      ToString(BidiCacheBypassReason::kPerCallTimeoutOverride),
      ToString(BidiCacheBypassReason::kPerCallMultiStreamOverride),
  };
  EXPECT_THAT(labels.size(), Eq(13U));
  EXPECT_THAT(ToString(BidiCacheBypassReason::kNone), StrEq("NONE"));
}

/// @test Verify versioned requests with matching options are eligible for both
/// handle and stream caches.
TEST(BidiCacheKeyTest, EligibleVersionedRequest) {
  google::storage::v2::BidiReadObjectSpec const spec = MakeVersionedSpec();
  EXPECT_THAT(
      CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
      Eq(BidiCacheBypassReason::kNone));
  EXPECT_THAT(CheckBidiStreamPoolEligibility(spec, Options{}, Options{}, false),
              Eq(BidiCacheBypassReason::kNone));
}

/// @test Verify empty bucket or object names are rejected.
TEST(BidiCacheKeyTest, RejectsEmptyBucketOrObject) {
  google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
  spec.clear_bucket();
  EXPECT_THAT(CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, true),
              Eq(BidiCacheBypassReason::kEmptyBucketOrObject));

  spec = MakeVersionedSpec();
  spec.clear_object();
  EXPECT_THAT(CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, true),
              Eq(BidiCacheBypassReason::kEmptyBucketOrObject));
}

/// @test Verify unversioned requests respect allow_unversioned.
TEST(BidiCacheKeyTest, UnversionedRespectsFlag) {
  google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
  spec.set_generation(0);
  EXPECT_THAT(
      CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
      Eq(BidiCacheBypassReason::kUnversioned));
  EXPECT_THAT(CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, true),
              Eq(BidiCacheBypassReason::kNone));
}

/// @test Verify every precondition field causes bypass.
TEST(BidiCacheKeyTest, RejectsAllPreconditions) {
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.set_if_generation_match(42);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kPrecondition));
  }
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.set_if_generation_not_match(1);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kPrecondition));
  }
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.set_if_metageneration_match(3);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kPrecondition));
  }
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.set_if_metageneration_not_match(4);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kPrecondition));
  }
}

/// @test Verify caller-supplied read handles, routing tokens, and read masks
/// bypass both cache tiers.
TEST(BidiCacheKeyTest, RejectsCallerHandleRoutingTokenAndReadMask) {
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.mutable_read_handle()->set_handle("caller-handle");
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kCallerReadHandle));
  }
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.set_routing_token("caller-token");
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kCallerRoutingToken));
  }
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.mutable_read_mask()->add_paths("size");
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kReadMask));
  }
  {
    google::storage::v2::BidiReadObjectSpec const spec = MakeVersionedSpec();
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(
            spec, Options{}.set<FieldMaskOption>("size"), Options{}, false),
        Eq(BidiCacheBypassReason::kReadMask));
  }
}

/// @test Verify CSEK validation rejects SHA-only (keyless), missing-algorithm,
/// and mismatched-SHA requests, and keys valid requests on the locally computed
/// SHA-256 digest.
TEST(BidiCacheKeyTest, CsekValidationAndKeyIsolation) {
  std::string const raw_key_a(32, 'A');
  std::string const raw_key_b(32, 'B');
  std::string const sha_a = ComputeSha256(raw_key_a);
  std::string const sha_b = ComputeSha256(raw_key_b);

  // Gap A: SHA-only without secret key must be rejected.
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.mutable_common_object_request_params()
        ->set_encryption_key_sha256_bytes(sha_a);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kInvalidCsek));
  }
  // Missing algorithm must be rejected.
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.mutable_common_object_request_params()->set_encryption_key_bytes(
        raw_key_a);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kInvalidCsek));
  }
  // Gap B: Mismatched key + SHA must be rejected.
  {
    google::storage::v2::BidiReadObjectSpec spec = MakeVersionedSpec();
    spec.mutable_common_object_request_params()->set_encryption_algorithm(
        "AES256");
    spec.mutable_common_object_request_params()->set_encryption_key_bytes(
        raw_key_b);
    spec.mutable_common_object_request_params()
        ->set_encryption_key_sha256_bytes(sha_a);
    EXPECT_THAT(
        CheckBidiHandleCacheEligibility(spec, Options{}, Options{}, false),
        Eq(BidiCacheBypassReason::kInvalidCsek));
  }

  // Valid key + matching SHA and valid key with omitted SHA produce the same
  // canonical key, isolated from plaintext and from a different CSEK key.
  google::storage::v2::BidiReadObjectSpec spec_a_full = MakeVersionedSpec();
  spec_a_full.mutable_common_object_request_params()->set_encryption_algorithm(
      "AES256");
  spec_a_full.mutable_common_object_request_params()->set_encryption_key_bytes(
      raw_key_a);
  spec_a_full.mutable_common_object_request_params()
      ->set_encryption_key_sha256_bytes(sha_a);
  EXPECT_THAT(
      CheckBidiHandleCacheEligibility(spec_a_full, Options{}, Options{}, false),
      Eq(BidiCacheBypassReason::kNone));

  google::storage::v2::BidiReadObjectSpec spec_a_no_sha = MakeVersionedSpec();
  spec_a_no_sha.mutable_common_object_request_params()
      ->set_encryption_algorithm("AES256");
  spec_a_no_sha.mutable_common_object_request_params()
      ->set_encryption_key_bytes(raw_key_a);
  EXPECT_THAT(CheckBidiHandleCacheEligibility(spec_a_no_sha, Options{},
                                              Options{}, false),
              Eq(BidiCacheBypassReason::kNone));

  google::storage::v2::BidiReadObjectSpec spec_b = MakeVersionedSpec();
  spec_b.mutable_common_object_request_params()->set_encryption_algorithm(
      "AES256");
  spec_b.mutable_common_object_request_params()->set_encryption_key_bytes(
      raw_key_b);
  spec_b.mutable_common_object_request_params()
      ->set_encryption_key_sha256_bytes(sha_b);

  BidiCacheKey const key_plain =
      MakeBidiCacheKey(MakeVersionedSpec(), Options{});
  BidiCacheKey const key_a_full = MakeBidiCacheKey(spec_a_full, Options{});
  BidiCacheKey const key_a_no_sha = MakeBidiCacheKey(spec_a_no_sha, Options{});
  BidiCacheKey const key_b = MakeBidiCacheKey(spec_b, Options{});

  EXPECT_THAT(key_a_full, Eq(key_a_no_sha));
  EXPECT_THAT(key_a_full.csek_sha256, Eq(sha_a));
  EXPECT_THAT(key_a_full, Ne(key_plain));
  EXPECT_THAT(key_a_full, Ne(key_b));
}

/// @test Verify per-call credential overrides bypass both tiers while stream
/// metadata, timeout, initial range, and multi-stream overrides bypass Tier-B
/// only.
TEST(BidiCacheKeyTest, PerCallOverridesRespectTierBoundary) {
  google::storage::v2::BidiReadObjectSpec const spec = MakeVersionedSpec();

  std::shared_ptr<Credentials> const creds_a = MakeInsecureCredentials();
  std::shared_ptr<Credentials> const creds_b = MakeInsecureCredentials();
  Options const conn_with_creds =
      Options{}.set<UnifiedCredentialsOption>(creds_a);
  EXPECT_THAT(CheckBidiHandleCacheEligibility(
                  spec, Options{}.set<UnifiedCredentialsOption>(creds_a),
                  conn_with_creds, false),
              Eq(BidiCacheBypassReason::kNone));
  EXPECT_THAT(CheckBidiHandleCacheEligibility(
                  spec, Options{}.set<UnifiedCredentialsOption>(creds_b),
                  conn_with_creds, false),
              Eq(BidiCacheBypassReason::kPerCallCredentials));

  std::shared_ptr<grpc::ChannelCredentials> const grpc_creds_a =
      grpc::InsecureChannelCredentials();
  std::shared_ptr<grpc::ChannelCredentials> const grpc_creds_b =
      grpc::InsecureChannelCredentials();
  EXPECT_THAT(CheckBidiHandleCacheEligibility(
                  spec, Options{}.set<GrpcCredentialOption>(grpc_creds_b),
                  Options{}.set<GrpcCredentialOption>(grpc_creds_a), false),
              Eq(BidiCacheBypassReason::kPerCallCredentials));

  // Initial read ranges bypass Tier-B only.
  Options const with_ranges =
      Options{}.set<ReadRangesOption>({ReadRangeConfig{0, 1024}});
  EXPECT_THAT(
      CheckBidiHandleCacheEligibility(spec, with_ranges, Options{}, false),
      Eq(BidiCacheBypassReason::kNone));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(spec, with_ranges, Options{}, false),
      Eq(BidiCacheBypassReason::kInitialReadRanges));

  // CustomHeadersOption: equal headers pass; clearing connection headers to {}
  // triggers bypass.
  Options const conn_hdrs =
      Options{}.set<CustomHeadersOption>({{"x-tenant", "a"}});
  EXPECT_THAT(CheckBidiStreamPoolEligibility(spec, conn_hdrs, conn_hdrs, false),
              Eq(BidiCacheBypassReason::kNone));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec, Options{}.set<CustomHeadersOption>({}), conn_hdrs, false),
      Eq(BidiCacheBypassReason::kPerCallRequestMetadata));

  // Other SetMetadata / ConfigureContext per-call overrides bypass Tier-B.
  EXPECT_THAT(CheckBidiStreamPoolEligibility(
                  spec, Options{}.set<QuotaUserOption>("u1"), Options{}, false),
              Eq(BidiCacheBypassReason::kPerCallRequestMetadata));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec, Options{}.set<AuthorityOption>("alt.host"), Options{}, false),
      Eq(BidiCacheBypassReason::kPerCallRequestMetadata));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec, Options{}.set<UserIpOption>("1.2.3.4"), Options{}, false),
      Eq(BidiCacheBypassReason::kPerCallRequestMetadata));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec,
          Options{}.set<GrpcCompressionAlgorithmOption>(GRPC_COMPRESS_GZIP),
          Options{}, false),
      Eq(BidiCacheBypassReason::kPerCallRequestMetadata));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec,
          Options{}.set<internal::GrpcSetupOption>([](grpc::ClientContext&) {}),
          Options{}, false),
      Eq(BidiCacheBypassReason::kPerCallRequestMetadata));

  // Stall timeout overrides bypass Tier-B.
  EXPECT_THAT(CheckBidiStreamPoolEligibility(
                  spec,
                  Options{}.set<storage::TransferStallTimeoutOption>(
                      std::chrono::seconds(10)),
                  Options{}, false),
              Eq(BidiCacheBypassReason::kPerCallTimeoutOverride));
  EXPECT_THAT(CheckBidiStreamPoolEligibility(
                  spec,
                  Options{}.set<storage::DownloadStallTimeoutOption>(
                      std::chrono::seconds(10)),
                  Options{}, false),
              Eq(BidiCacheBypassReason::kPerCallTimeoutOverride));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec, Options{}.set<storage::DownloadStallMinimumRateOption>(1024),
          Options{}, false),
      Eq(BidiCacheBypassReason::kPerCallTimeoutOverride));

  // Multi-stream optimization override is symmetric in both directions.
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec,
          Options{}.set<storage::EnableMultiStreamOptimizationOption>(true),
          Options{}.set<storage::EnableMultiStreamOptimizationOption>(false),
          false),
      Eq(BidiCacheBypassReason::kPerCallMultiStreamOverride));
  EXPECT_THAT(
      CheckBidiStreamPoolEligibility(
          spec,
          Options{}.set<storage::EnableMultiStreamOptimizationOption>(false),
          Options{}.set<storage::EnableMultiStreamOptimizationOption>(true),
          false),
      Eq(BidiCacheBypassReason::kPerCallMultiStreamOverride));
}

/// @test Verify canonical keys normalize bucket names and isolate user_project
/// and download checksum validation settings.
TEST(BidiCacheKeyTest, MakeKeyEqualityAndHashing) {
  google::storage::v2::BidiReadObjectSpec const spec_prefixed =
      MakeVersionedSpec();
  google::storage::v2::BidiReadObjectSpec spec_bare = MakeVersionedSpec();
  spec_bare.set_bucket("test-bucket");

  BidiCacheKey const key_prefixed = MakeBidiCacheKey(spec_prefixed, Options{});
  BidiCacheKey const key_bare = MakeBidiCacheKey(spec_bare, Options{});
  EXPECT_THAT(key_prefixed, Eq(key_bare));
  EXPECT_THAT(BidiCacheKeyHash{}(key_prefixed),
              Eq(BidiCacheKeyHash{}(key_bare)));

  BidiCacheKey const key_up = MakeBidiCacheKey(
      spec_prefixed, Options{}.set<UserProjectOption>("billing-proj"));
  EXPECT_THAT(key_up, Ne(key_prefixed));

  BidiCacheKey const key_crc = MakeBidiCacheKey(
      spec_prefixed, Options{}.set<storage::DownloadChecksumValidationOption>(
                         storage::ChecksumAlgorithm::kCrc32c));
  BidiCacheKey const key_md5 = MakeBidiCacheKey(
      spec_prefixed, Options{}.set<storage::DownloadChecksumValidationOption>(
                         storage::ChecksumAlgorithm::kMD5));
  EXPECT_THAT(key_crc, Ne(key_md5));
  EXPECT_THAT(key_crc, Not(Eq(key_prefixed)));
}

/// @test Verify unfinalized appendable objects are identified as not finalized.
TEST(BidiCacheKeyTest, IsFinalizedBidiObjectChecksFinalizeTime) {
  google::storage::v2::Object object;
  EXPECT_FALSE(IsFinalizedBidiObject(object));
  // 2026-01-01T00:00:00Z (date -u +%s --date=2026-01-01T00:00:00Z)
  object.mutable_finalize_time()->set_seconds(1767225600);
  EXPECT_TRUE(IsFinalizedBidiObject(object));
}

}  // namespace
GOOGLE_CLOUD_CPP_INLINE_NAMESPACE_END
}  // namespace storage_internal
}  // namespace cloud
}  // namespace google

#include "google/cloud/internal/diagnostics_pop.inc"
