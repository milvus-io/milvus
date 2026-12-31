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

package taskcommon

type Type = string

const (
	SnapshotExportCopy        Type = "SnapshotExportCopy"
	TypeNone                  Type = "None"
	PreImport                 Type = "PreImport"
	PreImportV3               Type = "PreImportV3"
	Import                    Type = "Import"
	Reshard                   Type = "Reshard"
	ImportV3                  Type = "ImportV3"
	Compaction                Type = "Compaction"
	Index                     Type = "Index"
	Stats                     Type = "Stats"
	Analyze                   Type = "Analyze"
	RefreshExternalCollection Type = "RefreshExternalCollection"
	CopySegment               Type = "CopySegment"
	// ExternalCopySegment is a fail-closed capability discriminator. Workers
	// predating foreign-source copy support reject it before decoding the task.
	ExternalCopySegment Type = "ExternalCopySegment"
	// PKIndexCompaction merges the tables of a primary key index vchannel.
	PKIndexCompaction Type = "PKIndexCompaction"
	// PKScanSort scans StorageV3 segments and writes a Coarse-SST with embedded anchors.
	PKScanSort Type = "PKScanSort"
	// PKPlanSplit reads Coarse-SST UserProperties anchors and computes deterministic range bounds.
	PKPlanSplit Type = "PKPlanSplit"
	// PKRangeMerge performs K-way range merge over Coarse-SSTs for Backfill or Dedup.
	PKRangeMerge Type = "PKRangeMerge"
)

var TypeList = []Type{
	SnapshotExportCopy,
	PreImport,
	PreImportV3,
	Import,
	Reshard,
	ImportV3,
	Compaction,
	Index,
	Stats,
	Analyze,
	RefreshExternalCollection,
	CopySegment,
	ExternalCopySegment,
	PKIndexCompaction,
	PKScanSort,
	PKPlanSplit,
	PKRangeMerge,
}
