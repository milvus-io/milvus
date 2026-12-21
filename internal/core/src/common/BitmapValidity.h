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

#pragma once

#include <memory>

#include "common/Types.h"

namespace milvus {

enum class ValidityKind { AllValid, AllNull, Mixed };

// Classify once when immutable storage is published. Uniform masks need
// neither a per-query allocation nor a reference to the index storage.
struct BitmapValidity {
    ValidityKind kind;
    std::shared_ptr<const TargetBitmap> bits{};

    static ValidityKind
    Classify(const TargetBitmap& bits) {
        if (bits.all()) {
            return ValidityKind::AllValid;
        }
        return bits.none() ? ValidityKind::AllNull : ValidityKind::Mixed;
    }

    static BitmapValidity
    Share(ValidityKind kind, std::shared_ptr<const TargetBitmap> bits) {
        return {kind, kind == ValidityKind::Mixed ? std::move(bits) : nullptr};
    }
};
}  // namespace milvus
