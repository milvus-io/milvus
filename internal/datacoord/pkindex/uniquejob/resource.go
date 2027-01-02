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

package uniquejob

import (
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/taskresource"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const (
	defaultAnchorSampleBytes = 1 << 20  // 1 MiB
	defaultAnchorMaxBytes    = 64 << 10 // 64 KiB
	defaultReconcileTick     = 2 * time.Second
	defaultRetryBackoffBase  = 1 * time.Second
	defaultRetryBackoffMax   = 30 * time.Second

	planSplitMemoryBytes    = 64 << 20  // 64 MiB (reads only Coarse-SST UserProperties)
	scanSortMemoryBytes     = 1 << 30   // 1 GiB (256-512 MiB sort buffer + V3 reader buffers)
	rangeMergePerCoarseMem  = 4 << 20   // 4 MiB OpenReadable sequential read-ahead per Coarse-SST
	rangeMergeBaseMemory    = 128 << 20 // 32 MiB SST writer + uploader buffer + overhead
	uniqueTaskMemoryShare   = 0.5
	minRangeMergeOutputIDs  = 32
	maxRangeMergeOutputIDs  = 65536
	rangeMergeOutputSkewMul = 4
)

// Config holds tunable parameters for PKUniqueJob execution.
type Config struct {
	ScanBatchSegments   int
	MaxScanBatches      int
	BackfillReducers    int32
	ScanSortSlotUsage   int64
	PlanSplitSlotUsage  int64
	RangeMergeSlotUsage int64
	TargetFileSize      int64
	JobTimeout          time.Duration
	FailedJobRetainTTL  time.Duration
	AnchorSampleBytes   int64
	AnchorMaxBytes      int64
	ReconcileInterval   time.Duration
	RetryBackoffBase    time.Duration
	RetryBackoffMax     time.Duration
}

// ConfigFromParams reads the current PKUniqueJob configuration from paramtable.
func ConfigFromParams() Config {
	dc := &paramtable.Get().DataCoordCfg
	cfg := Config{
		ScanBatchSegments:   dc.PKUniqueScanBatchSegments.GetAsInt(),
		MaxScanBatches:      dc.PKUniqueMaxScanBatches.GetAsInt(),
		BackfillReducers:    int32(dc.PKUniqueBackfillReducers.GetAsInt()),
		ScanSortSlotUsage:   dc.PKUniqueScanSortSlotUsage.GetAsInt64(),
		PlanSplitSlotUsage:  dc.PKUniquePlanSplitSlotUsage.GetAsInt64(),
		RangeMergeSlotUsage: dc.PKUniqueRangeMergeSlotUsage.GetAsInt64(),
		TargetFileSize:      dc.PKUniqueTargetFileSize.GetAsInt64(),
		JobTimeout:          dc.PKUniqueJobTimeoutSeconds.GetAsDuration(time.Second),
		FailedJobRetainTTL:  dc.PKUniqueFailedJobRetainSeconds.GetAsDuration(time.Second),
		AnchorSampleBytes:   defaultAnchorSampleBytes,
		AnchorMaxBytes:      defaultAnchorMaxBytes,
		ReconcileInterval:   defaultReconcileTick,
		RetryBackoffBase:    defaultRetryBackoffBase,
		RetryBackoffMax:     defaultRetryBackoffMax,
	}
	return cfg.withDefaults()
}

func (c Config) withDefaults() Config {
	if c.ScanBatchSegments <= 0 {
		c.ScanBatchSegments = 32
	}
	if c.MaxScanBatches <= 0 {
		c.MaxScanBatches = 32
	}
	if c.BackfillReducers <= 0 {
		c.BackfillReducers = 32
	}
	if c.ScanSortSlotUsage <= 0 {
		c.ScanSortSlotUsage = 8
	}
	if c.PlanSplitSlotUsage <= 0 {
		c.PlanSplitSlotUsage = 1
	}
	if c.RangeMergeSlotUsage <= 0 {
		c.RangeMergeSlotUsage = 8
	}
	if c.TargetFileSize <= 0 {
		c.TargetFileSize = 32 << 20
	}
	if c.AnchorSampleBytes <= 0 {
		c.AnchorSampleBytes = defaultAnchorSampleBytes
	}
	if c.AnchorMaxBytes <= 0 {
		c.AnchorMaxBytes = defaultAnchorMaxBytes
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = defaultReconcileTick
	}
	if c.RetryBackoffMax < c.RetryBackoffBase {
		c.RetryBackoffMax = c.RetryBackoffBase
	}
	return c
}

func planSplitResource() taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    1,
		Memory: taskresource.ClampMemory(planSplitMemoryBytes),
	}
}

func scanSortResource() taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    taskresource.MixCompactionCPU(),
		Memory: taskresource.ClampMemory(scanSortMemoryBytes),
	}
}

func rangeMergeResource(numCoarseSSTs int) taskcommon.Resource {
	n := max(numCoarseSSTs, 1)
	mem := int64(n)*rangeMergePerCoarseMem + rangeMergeBaseMemory
	return taskcommon.Resource{
		CPU:    taskresource.DefaultCPU(),
		Memory: taskresource.ClampMemory(mem),
	}
}

// rangeMergeOutputIDCount estimates a generous preallocated SST ID range for
// one reducer so heavy key skew never exhausts [output_id_begin, output_id_end).
func rangeMergeOutputIDCount(totalCoarseBytes, targetFileSize int64, effectiveReducers int32) int64 {
	if targetFileSize <= 0 {
		targetFileSize = 32 << 20
	}
	r := int64(max(effectiveReducers, 1))
	perReducerBytes := (totalCoarseBytes + r - 1) / r
	files := (perReducerBytes + targetFileSize - 1) / targetFileSize
	count := files*rangeMergeOutputSkewMul + 16
	if count < minRangeMergeOutputIDs {
		count = minRangeMergeOutputIDs
	}
	if count > maxRangeMergeOutputIDs {
		count = maxRangeMergeOutputIDs
	}
	return count
}
