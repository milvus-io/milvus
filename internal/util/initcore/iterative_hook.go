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

extern CSegmentFilterDecision milvusDecideSegmentIterative(CSegmentFilterSampleInput input);

static inline void registerMilvusIterativeDecisionHook(void) {
    SegcoreRegisterIterativeDecisionHook(milvusDecideSegmentIterative);
}
*/
import "C"

import (
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/pkg/v3/extension"
)

func init() {
	RegisterIterativeDecisionHook()
}

// RegisterIterativeDecisionHook installs the in-process CGO callback that bridges
// segment-level single-chunk filter sampling in C++ Segcore to the active Go
// IterativeFilterQueryHook (Jump 2).
func RegisterIterativeDecisionHook() {
	C.registerMilvusIterativeDecisionHook()
}

//export milvusDecideSegmentIterative
func milvusDecideSegmentIterative(input C.CSegmentFilterSampleInput) C.CSegmentFilterDecision {
	var out C.CSegmentFilterDecision
	hook := optimizers.ActiveIterativeFilterHook()
	if hook == nil {
		return out
	}
	decision := hook.DecideSegmentIterative(extension.SegmentFilterSampleInput{
		SegmentRows:    int64(input.segment_rows),
		TopK:           int64(input.topk),
		BaseEf:         int64(input.base_ef),
		BaseSearchList: int64(input.base_search_list),
		FilterRatio:    float64(input.filter_ratio),
		Level:          int32(input.level),
		SampledRows:    int32(input.sampled_rows),
		ForTuning:      bool(input.for_tuning),
		HasEf:          bool(input.has_ef),
		HasSearchList:  bool(input.has_search_list),
	})
	out.use_iterative = C.bool(decision.UseIterative)
	out.ef = C.int64_t(decision.Ef)
	out.search_list = C.int64_t(decision.SearchList)
	return out
}
