// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <cstdint>
#include <string>
#include <utility>

#include "common/type_c.h"
#include "milvus-storage/format/format_reader.h"
#include "parquet/encryption/encryption.h"
#include "parquet/properties.h"

namespace milvus_storage::api {
class Reader;
}

namespace milvus::storage {

[[nodiscard]] milvus_storage::KeyRetriever
MakeManifestKeyRetriever(bool needed);

void
SetManifestKeyRetriever(milvus_storage::api::Reader& reader, bool needed);

class KeyRetriever : public parquet::DecryptionKeyRetriever {
 public:
    explicit KeyRetriever(const CPluginContext* context = nullptr);

    std::string
    GetKey(const std::string& key_metadata) override;

 private:
    bool has_keyset_{false};
    int64_t bound_ez_id_{0};
    std::string bound_keyset_;
};

// Raw Parquet DEK and footer metadata. Import writers request a fresh DEK
// from the supplied target keyset without changing the ordinary primary.
std::pair<std::string, std::string>
GetWriterEncryptionParams(const CPluginContext* context);

parquet::ReaderProperties
GetReaderProperties(const CPluginContext* context = nullptr);

parquet::ArrowReaderProperties
GetArrowReaderProperties();

// Reader properties for a caller that reads a whole file set at once and wants
// every byte range of a read in flight together.
//
// The configured properties read lazily: arrow fetches a coalesced range only
// when the decoder first touches it, so one file has one request in flight.
// With eager_prebuffer all ranges are instead submitted to arrow's IO pool
// when the read starts. How far adjacent ranges are coalesced is left alone,
// so such a reader issues the same requests as every other one, only together
// rather than one after another. Arrow's read cache never evicts within a
// read, lazy or not, so a read ends up holding the raw bytes of all its row
// groups either way; what bounds that is how many row groups the caller puts
// into one read (the packed reader's buffer size), not this flag. Without it
// the configured properties are returned unchanged.
parquet::ArrowReaderProperties
GetArrowReaderProperties(bool eager_prebuffer);

void
ConfigureArrowReaderProperties(int64_t hole_size_limit_bytes,
                               int64_t range_size_limit_bytes);

std::string
EncodeKeyMetadata(int64_t ez_id, int64_t collection_id, std::string key);

std::shared_ptr<CPluginContext>
DecodeKeyMetadata(const std::string& key_metadata);

}  // namespace milvus::storage
