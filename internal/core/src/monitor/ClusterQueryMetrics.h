// Copyright (C) 2019-2026 Zilliz. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <cstdint>

namespace milvus::monitor {

void
ObserveClusterLeaf(int64_t hinted, int64_t empty, int64_t ordinary);

}  // namespace milvus::monitor
