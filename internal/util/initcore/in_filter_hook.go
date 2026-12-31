// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package initcore

/*
#cgo pkg-config: milvus_core

#include "segcore/segcore_init_c.h"

extern bool milvusDecideSegmentInFilter(double filterRatio, int64_t segmentRows, int64_t topk, bool isDiskIndex);

static inline void registerMilvusInFilterDecisionHook(void) {
    SegcoreRegisterInFilterDecisionHook(milvusDecideSegmentInFilter);
}
*/
import "C"

import (
	"context"

	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func init() {
	RegisterInFilterDecisionHook()
}

// RegisterInFilterDecisionHook installs the in-process CGO callback that bridges
// segment-level filter sampling in C++ Segcore to the active Go InFilterQueryHook.
func RegisterInFilterDecisionHook() {
	C.registerMilvusInFilterDecisionHook()
}

//export milvusDecideSegmentInFilter
func milvusDecideSegmentInFilter(filterRatio C.double, segmentRows C.int64_t, topk C.int64_t, isDiskIndex C.bool) (res C.bool) {
	defer func() {
		if r := recover(); r != nil {
			mlog.Warn(context.TODO(), "in-filter decision hook panicked, falling back to pre-filter", mlog.Any("panic", r))
			res = false
		}
	}()
	hook := optimizers.ActiveInFilterHook()
	input := extension.SegmentInFilterInput{
		SampledFilterRatio: float64(filterRatio),
		SegmentRows:        int64(segmentRows),
		TopK:               int64(topk),
		IsDiskIndex:        bool(isDiskIndex),
	}
	if hook == nil {
		return C.bool(optimizers.EvaluateBuiltinSegmentInFilter(input))
	}
	return C.bool(hook.DecideSegmentInFilter(input))
}
