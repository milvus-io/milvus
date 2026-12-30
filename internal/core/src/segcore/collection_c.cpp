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

#include <cstdint>
#include <exception>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "monitor/scope_metric.h"
#include "segcore/Collection.h"
#include "segcore/collection_c.h"
#include "tantivy/tokenizer.h"

CStatus
NewCollection(const void* schema_proto_blob,
              const int64_t length,
              CCollection* newCollection) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto collection = std::make_unique<milvus::segcore::Collection>(
            schema_proto_blob, length);
        *newCollection = collection.release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
PrepareTextAnalyzers(CCollection collection, const char* analyzer_extra_info) {
    SCOPE_CGO_CALL_METRIC();
    try {
        const std::string bindings =
            analyzer_extra_info ? analyzer_extra_info : "";
        auto schema =
            static_cast<milvus::segcore::Collection*>(collection)->get_schema();
        for (const auto& [id, field] : schema->get_fields()) {
            if (field.enable_match()) {
                schema->SetTextAnalyzer(
                    id,
                    std::make_shared<milvus::tantivy::Tokenizer>(
                        field.get_analyzer_params(), bindings));
            }
        }
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
NewCollectionWithSharedSchema(CCollection owner, CCollection* output) {
    SCOPE_CGO_CALL_METRIC();
    try {
        auto* collection = static_cast<milvus::segcore::Collection*>(owner);
        auto binding = std::make_unique<milvus::segcore::Collection>(
            collection->get_schema());
        *output = binding.release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
UpdateSchema(CCollection collection,
             const void* proto_blob,
             const int64_t length,
             const uint64_t version) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto col = static_cast<milvus::segcore::Collection*>(collection);

        col->parse_schema(proto_blob, length, version);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
UpdateLoadFields(CCollection collection,
                 const int64_t* field_ids,
                 const int64_t length) {
    try {
        auto col = static_cast<milvus::segcore::Collection*>(collection);

        col->get_schema()->UpdateLoadFields(
            std::vector<int64_t>(field_ids, field_ids + length));
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
SetIndexMeta(CCollection collection,
             const void* proto_blob,
             const int64_t length) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto col = static_cast<milvus::segcore::Collection*>(collection);
        col->parseIndexMeta(proto_blob, length);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteCollection(CCollection collection) {
    SCOPE_CGO_CALL_METRIC();

    auto col = static_cast<milvus::segcore::Collection*>(collection);
    delete col;
}
