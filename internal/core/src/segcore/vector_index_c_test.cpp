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

#include <gtest/gtest.h>
#include <string.h>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "common/EasyAssert.h"
#include "knowhere/index/index_static.h"
#include "knowhere/operands.h"
#include "knowhere/version.h"
#include "pb/index_cgo_msg.pb.h"
#include "segcore/vector_index_c.h"

TEST(CApiTest, ValidateHnswPartitionKeyIsolationMinRows) {
    const std::string key = "partition_key_isolation_min_rows";
    auto config = knowhere::IndexStaticFaced<knowhere::fp32>::CreateConfig(
        "HNSW", knowhere::Version::GetCurrentVersion().VersionNumber());
    ASSERT_NE(config, nullptr);
    const bool supported = config->__DICT__.find(key) != config->__DICT__.end();
    for (const std::string value : {"",
                                    "1",
                                    "128",
                                    "2147483647",
                                    "0",
                                    "-1",
                                    "1.5",
                                    "invalid",
                                    "2147483648"}) {
        milvus::proto::indexcgo::IndexParams params;
        for (const auto& [name, setting] :
             std::vector<std::pair<std::string, std::string>>{
                 {"dim", "4"},
                 {"M", "16"},
                 {"efConstruction", "200"},
                 {"metric_type", "L2"}}) {
            auto* param = params.add_params();
            param->set_key(name);
            param->set_value(setting);
        }
        if (!value.empty()) {
            auto* param = params.add_params();
            param->set_key(key);
            param->set_value(value);
        }
        const auto bytes = params.SerializeAsString();
        auto status =
            ValidateIndexParams("HNSW",
                                CDataType::FloatVector,
                                CDataType::None,
                                reinterpret_cast<const uint8_t*>(bytes.data()),
                                bytes.size());
        auto expected = milvus::Success;
        if (!value.empty()) {
            if (!supported) {
                expected = milvus::NotImplemented;
            } else if (value == "0" || value == "-1" || value == "1.5" ||
                       value == "invalid" || value == "2147483648") {
                expected = milvus::ConfigInvalid;
            }
        }
        EXPECT_EQ(status.error_code, expected) << value;
        if (status.error_code != milvus::Success) {
            free(const_cast<char*>(status.error_msg));
        }
    }
}

TEST(CApiTest, GetIndexListSizeAndFeatures) {
    int size = GetIndexListSize();
    ASSERT_GT(size, 0);

    std::vector<const char*> index_keys(size);
    std::vector<uint64_t> index_features(size);

    GetIndexFeatures(index_keys.data(), index_features.data());

    for (int i = 0; i < size; i++) {
        ASSERT_NE(index_keys[i], nullptr);
        ASSERT_GT(strlen(index_keys[i]), 0);
        ASSERT_GT(index_features[i], 0);
    }
}
