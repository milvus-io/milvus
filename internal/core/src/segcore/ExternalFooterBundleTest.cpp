// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <variant>

#include "milvus-storage/properties.h"
#include "storage/loon_ffi/util.h"
#include "storage/storage_c.h"

namespace {

void
FreeCStatusMsg(CStatus& status) {
    if (status.error_code != 0 && status.error_msg != nullptr) {
        std::free(const_cast<char*>(status.error_msg));
        status.error_msg = nullptr;
    }
}

}  // namespace

// Verifies InitFooterBundleConfig -> LoonFFIPropertiesSingleton ->
// MakeStorageProperties / MakeInternalPropertiesFromStorageConfig propagates
// PROPERTY_READER_FOOTER_BUNDLE_ENABLE to native readers.
TEST(ExternalFooterBundleTest, InitFooterBundleConfigPropagatesToProperties) {
    auto restore = folly::makeGuard([] {
        auto st = InitFooterBundleConfig(true);
        FreeCStatusMsg(st);
    });

    CStorageConfig cfg = {};
    cfg.storage_type = "local";
    cfg.root_path = "/tmp";

    auto st = InitFooterBundleConfig(false);
    ASSERT_EQ(st.error_code, 0);
    auto props_off = MakeStorageProperties(cfg);
    EXPECT_FALSE(
        std::get<bool>(props_off->at(PROPERTY_READER_FOOTER_BUNDLE_ENABLE)));
    auto internal_off = MakeInternalPropertiesFromStorageConfig(cfg);
    EXPECT_FALSE(
        std::get<bool>(internal_off->at(PROPERTY_READER_FOOTER_BUNDLE_ENABLE)));

    st = InitFooterBundleConfig(true);
    ASSERT_EQ(st.error_code, 0);
    auto props_on = MakeStorageProperties(cfg);
    EXPECT_TRUE(
        std::get<bool>(props_on->at(PROPERTY_READER_FOOTER_BUNDLE_ENABLE)));
    auto internal_on = MakeInternalPropertiesFromStorageConfig(cfg);
    EXPECT_TRUE(
        std::get<bool>(internal_on->at(PROPERTY_READER_FOOTER_BUNDLE_ENABLE)));
}
