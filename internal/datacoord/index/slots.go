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

package index

import (
	"math"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func getFMIndexBuildParam(indexParams []*commonpb.KeyValuePair, key string, defaultValue int64) int64 {
	for _, param := range indexParams {
		if param.GetKey() != key {
			continue
		}
		value, err := strconv.ParseInt(param.GetValue(), 10, 64)
		if err == nil && value > 0 {
			return value
		}
		break
	}
	return defaultValue
}

// EstimateFMIndexBuildPeakBytes mirrors the allocations in
// fmindex::FMIndex::Build. payloadBytes is the uncompressed VARCHAR/TEXT payload size;
// numRows determines the per-row object/view/boundary overhead and separator
// count. The larger of suffix-array construction and wavelet construction is
// returned because their scratch buffers do not all overlap.
func EstimateFMIndexBuildPeakBytes(payloadBytes, numRows int64, indexParams []*commonpb.KeyValuePair) int64 {
	payloadBytes = max(payloadBytes, 0)
	numRows = max(numRows, 0)
	saSampleRate := getFMIndexBuildParam(indexParams, indexparamcheck.FmSaSampleRateKey, int64(indexparamcheck.FmSaSampleRateDefault))
	blockBytes := getFMIndexBuildParam(indexParams, indexparamcheck.FmBlockBytesKey, int64(indexparamcheck.FmBlockBytesDefault))

	// One separator per row and one trailing sentinel are appended to the text.
	textSymbols := meta.SaturatingAdd(payloadBytes, numRows, 1)
	rowBitmaps := meta.SaturatingMul(meta.CeilDiv(numRows, 8), 2) // valid + null bitmap
	inputAndRows := meta.SaturatingAdd(
		payloadBytes,
		meta.SaturatingMul(numRows, 32),                       // FieldData std::string objects (libstdc++)
		meta.SaturatingMul(numRows, 32),                       // StringMaterializer and FmIndexBuilder each hold 16-byte views of the same payload
		meta.SaturatingMul(meta.SaturatingAdd(numRows, 1), 8), // document boundaries
		rowBitmaps,
	)

	// The sampled-SA bitmap and its rank9 directory coexist with the suffix
	// array and remain live through wavelet construction.
	sampleWords := meta.CeilDiv(textSymbols, 64)
	sampleBitmap := meta.SaturatingMul(sampleWords, 8)
	sampleDirectory := meta.SaturatingMul(meta.SaturatingAdd(meta.CeilDiv(sampleWords, 8), 1), 16)
	sampleCount := meta.CeilDiv(textSymbols, saSampleRate)
	sampleWidth := int64(4)
	if textSymbols > 1<<32 {
		sampleWidth = 8
	}
	samples := meta.SaturatingMul(sampleCount, sampleWidth)
	shared := meta.SaturatingAdd(inputAndRows, sampleBitmap, sampleDirectory, samples)

	// Both scratch arrays are released before wavelet construction. The SA
	// includes extra workspace for libsais. Additional worst-case allocator
	// and libsais headroom requires empirical calibration.
	// The C++ decision uses the pre-sentinel length, so textSymbols itself can
	// equal INT32_MAX and still use the compact path.
	var suffixArrayScratch int64
	if textSymbols <= math.MaxInt32 {
		suffixArrayScratch = meta.SaturatingAdd(
			meta.SaturatingMul(textSymbols, 4),
			meta.SaturatingMul(meta.SaturatingAdd(textSymbols, fmIndexSuffixArrayExtra), 4),
		)
	} else {
		suffixArrayScratch = meta.SaturatingAdd(
			meta.SaturatingMul(textSymbols, 8),
			meta.SaturatingMul(meta.SaturatingAdd(textSymbols, fmIndexSuffixArrayExtra), 8),
		)
	}
	suffixArrayPeak := meta.SaturatingAdd(shared, suffixArrayScratch)

	// Wavelet construction holds two uint16 ping-pong buffers plus one packed
	// 2-bit vector and rank directory per quad level. Five levels is the maximum
	// for the byte alphabet plus separator/sentinel and is conservative.
	wordsPerBlock := max(blockBytes/8, 1)
	waveletWords := meta.CeilDiv(textSymbols, 32)
	waveletBlocks := meta.CeilDiv(waveletWords, wordsPerBlock)
	waveletSuperBlocks := meta.CeilDiv(waveletBlocks, 64)
	waveletDirectoryPerLevel := meta.SaturatingAdd(
		meta.SaturatingMul(meta.SaturatingAdd(waveletSuperBlocks, 1), 32),
		meta.SaturatingMul(meta.SaturatingAdd(waveletBlocks, 1), 8),
	)
	waveletLevelBytes := meta.SaturatingAdd(meta.SaturatingMul(waveletWords, 8), waveletDirectoryPerLevel)
	waveletPeak := meta.SaturatingAdd(
		shared,
		meta.SaturatingMul(textSymbols, 4),
		meta.SaturatingMul(waveletLevelBytes, 5),
	)

	return max(suffixArrayPeak, waveletPeak)
}

func FmIndexBuildTaskSlots(fieldSize, numRows int64, indexParams []*commonpb.KeyValuePair) int64 {
	return memoryTaskSlots(EstimateFMIndexBuildPeakBytes(fieldSize, numRows, indexParams))
}

func CalculateIndexTaskSlot(fieldSize, numRows int64, indexParams []*commonpb.KeyValuePair) int64 {
	indexType := meta.GetIndexType(indexParams)
	if indexType == indexparamcheck.IndexFMINDEX {
		return FmIndexBuildTaskSlots(fieldSize, numRows, indexParams)
	}
	if vecindexmgr.GetVecIndexMgrInstance().IsVecIndex(indexType) {
		// Input, build workspace and output share a 4x host-memory allowance,
		// regardless of which stages the index implementation accelerates.
		return memoryTaskSlots(meta.SaturatingMul(fieldSize, 4))
	}
	defaultSlots := Params.DataCoordCfg.ScalarIndexTaskSlotUsage.GetAsInt64()
	if fieldSize > 512*1024*1024 {
		taskSlot := max(fieldSize/512/1024/1024, 1) * defaultSlots
		return max(taskSlot, 1)
	} else if fieldSize > 100*1024*1024 {
		return max(defaultSlots/4, 1)
	} else if fieldSize > 10*1024*1024 {
		return max(defaultSlots/16, 1)
	}
	return max(defaultSlots/64, 1)
}

const (
	fmIndexSuffixArrayExtra  = int64(6144)
	bytesPerWorkerMemoryUnit = int64(8 * 1024 * 1024 * 1024)
)

func memoryTaskSlots(peakBytes int64) int64 {
	// CalculateNodeSlots exposes WorkerSlotUnit * BuildParallel slots per 8 GiB
	// memory unit. Use the inverse conversion so the coordinator and worker
	// account for the same amount of memory per slot.
	workerSlotsPerMemoryUnit := meta.SaturatingMul(
		max(Params.DataNodeCfg.WorkerSlotUnit.GetAsInt64(), 1),
		max(Params.DataNodeCfg.BuildParallel.GetAsInt64(), 1),
	)
	if paramtable.GetRole() == typeutil.StandaloneRole {
		workerSlotsPerMemoryUnit = max(
			int64(float64(workerSlotsPerMemoryUnit)*Params.DataNodeCfg.StandaloneSlotRatio.GetAsFloat()),
			1,
		)
	}
	bytesPerSlot := max(bytesPerWorkerMemoryUnit/workerSlotsPerMemoryUnit, 1)
	return max(meta.CeilDiv(peakBytes, bytesPerSlot), 1)
}
