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

package storage

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	snapshotformat "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
)

type InsertBinlogCoverage = snapshotformat.InsertBinlogCoverage

const (
	InsertBinlogCoverageNone     = snapshotformat.InsertBinlogCoverageNone
	InsertBinlogCoverageFullRows = snapshotformat.InsertBinlogCoverageFullRows
	InsertBinlogCoverageComplete = snapshotformat.InsertBinlogCoverageComplete
)

func HasNonEmptySegmentStats(stats *datapb.Statistics) bool {
	return snapshotformat.HasNonEmptySegmentStats(stats)
}

func HasDeltaSegmentStats(stats *datapb.Statistics) bool {
	return snapshotformat.HasDeltaSegmentStats(stats)
}

func NativeManifestColumnGroupFields(manifest *snapshotformat.NativeManifestFiles) [][]int64 {
	return snapshotformat.NativeManifestColumnGroupFields(manifest)
}

func ClassifyInsertBinlogCoverage(binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema, numOfRows int64) InsertBinlogCoverage {
	return snapshotformat.ClassifyInsertBinlogCoverage(binlogs, schema, numOfRows)
}

func ClassifyInsertBinlogCoverageWithManifest(
	binlogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
	manifestColumnGroups [][]int64,
) InsertBinlogCoverage {
	return snapshotformat.ClassifyInsertBinlogCoverageWithManifest(binlogs, schema, numOfRows, manifestColumnGroups)
}

func DeriveSegmentStatsFromBinlogs(
	binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
) (*datapb.Statistics, InsertBinlogCoverage) {
	return snapshotformat.DeriveSegmentStatsFromBinlogs(binlogs, statslogs, bm25logs, deltalogs, schema, numOfRows)
}

func DeriveSegmentStatsFromBinlogsWithManifest(
	binlogs, statslogs, bm25logs, deltalogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	numOfRows int64,
	manifestColumnGroups [][]int64,
) (*datapb.Statistics, InsertBinlogCoverage) {
	return snapshotformat.DeriveSegmentStatsFromBinlogsWithManifest(binlogs, statslogs, bm25logs, deltalogs, schema, numOfRows, manifestColumnGroups)
}

func CapSegmentStatsSize(otherA, otherB, value int64) int64 {
	return snapshotformat.CapSegmentStatsSize(otherA, otherB, value)
}

func CapInsertBinlogSize(stats *datapb.Statistics, insertSize int64) int64 {
	return snapshotformat.CapInsertBinlogSize(stats, insertSize)
}

func MergeMissingSegmentStats(dst, src *datapb.Statistics) {
	snapshotformat.MergeMissingSegmentStats(dst, src)
}
