// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <memory_resource>
#include "avocet/extension/cached_storage.h"
#include "avocet/extension/detail/builtin/posting/posting_reference.h"

namespace avocet::detail {
class MatchCounter;

struct WeightedPostingReference : PostingReference {
    template <class Descriptor>
    WeightedPostingReference(const Descriptor& term, uint32_t weight)
        : PostingReference(term), weight(weight) {
    }

    uint32_t weight;
};

// Borrows storage; validated dictionary descriptors address posting entry 2.
class CachedPostings {
 public:
    CachedPostings(CachedStorage& storage,
                   uint64_t bytes,
                   uint32_t crc,
                   uint64_t max_batch_bytes)
        : storage_(storage),
          posting_bytes_(bytes),
          posting_crc_(crc),
          max_batch_bytes_(max_batch_bytes) {
    }

    // OR into a document-domain bitmap; failure may leave partial results.
    void
    Union(std::span<PostingReference> postings,
          std::span<uint64_t> bitmap,
          std::pmr::vector<ByteRange>& ranges,
          milvus::OpContext* context) const;

    // Strict AND of non-singleton postings into an initially zero bitmap.
    // Reuses bounded Read planning/CRC validation; scratch uses ranges' resource.
    void
    Intersect(std::span<PostingReference> postings,
              std::span<uint64_t> bitmap,
              std::pmr::vector<ByteRange>& ranges,
              milvus::OpContext* context) const;

    void
    Match(std::span<WeightedPostingReference> postings,
          std::span<uint64_t> bitmap,
          MatchCounter& counts,
          std::pmr::vector<ByteRange>& ranges,
          milvus::OpContext* context) const;

 private:
    template <class Reference, class Consumer>
    void
    Read(std::span<Reference> postings,
         Consumer&& consume,
         std::pmr::vector<ByteRange>& ranges,
         milvus::OpContext* context) const;
    CachedStorage& storage_;
    uint64_t posting_bytes_;
    uint32_t posting_crc_;
    uint64_t max_batch_bytes_;
};
}  // namespace avocet::detail
