// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/bitmap_view.h"

namespace avocet {

/** @brief Write matches directly into the caller's bit range.
 * The descriptor is copied. Its output storage must outlive the search.
 */
struct BitmapCollector {
    BitmapView output;
    BitmapMode mode = BitmapMode::Overwrite;
};

}  // namespace avocet
