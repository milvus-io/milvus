// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
#pragma once

#include <cstddef>
#include <string>
#include <string_view>
#include <vector>

namespace milvus::grep {

class JsonPathProjector {
 public:
    explicit JsonPathProjector(std::string_view pointer);

    void
    Reset();
    bool
    Full() const;
    bool
    Append(std::string_view json_bytes, bool already_padded);

    // Publish views after the last Append. They remain valid until Reset.
    void
    Finish(std::vector<std::string_view>& texts) const;

 private:
    struct ArenaSpan {
        size_t offset;
        size_t length;
    };

    std::string pointer_;
    std::vector<ArenaSpan> spans_;
    std::string arena_;
    std::string scratch_;
};

}  // namespace milvus::grep
