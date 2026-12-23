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

package clusterparquet

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/compress"
	"github.com/apache/arrow/go/v17/parquet/file"
	"github.com/apache/arrow/go/v17/parquet/metadata"
	"github.com/apache/arrow/go/v17/parquet/pqarrow"

	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	MCLVParquetFormatVersion = "1"

	MCLVKVFormatVersion = "cluster.mclv.format_version"
	MCLVKVGroupID       = "cluster.mclv.group_id"
	MCLVKVNumRows       = "cluster.mclv.num_rows"
	MCLVKVSummary       = "cluster.mclv.summary"

	parquetMagic = "PAR1"
)

func mclvArrowSchema() *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{
		{Name: "cluster_local_id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil)
}

func mclvWriterProperties(numRows int) *parquet.WriterProperties {
	return parquet.NewWriterProperties(
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithMaxRowGroupLength(int64(max(1, numRows))),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(false),
		parquet.WithDictionaryFor("cluster_local_id", true),
	)
}

// MarshalMCLVParquet encodes a normal Vector L2 segment's physical-row-aligned cluster_local_id (> 0)
// assignments into a single-column <log_id>.parquet file with Base64 summary embedded in the Parquet Footer.
func MarshalMCLVParquet(groupID int64, clusterIDs []int32) ([]byte, error) {
	if groupID <= 0 || len(clusterIDs) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid MCLV input group_id=%d rows=%d", groupID, len(clusterIDs))
	}
	summaryB64, err := clusterutil.EncodeMCLVSummaryBase64(clusterIDs)
	if err != nil {
		return nil, err
	}

	mem := memory.DefaultAllocator
	sc := mclvArrowSchema()
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()

	cidB := bldr.Field(0).(*array.Int32Builder)
	cidB.AppendValues(clusterIDs, nil)

	rec := bldr.NewRecord()
	defer rec.Release()

	var buf bytes.Buffer
	props := mclvWriterProperties(len(clusterIDs))
	arrProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))
	fw, err := pqarrow.NewFileWriter(sc, &buf, props, arrProps)
	if err != nil {
		return nil, merr.Wrap(err, "create MCLV parquet writer")
	}
	for _, kv := range [][2]string{
		{MCLVKVFormatVersion, MCLVParquetFormatVersion},
		{MCLVKVGroupID, strconv.FormatInt(groupID, 10)},
		{MCLVKVNumRows, strconv.Itoa(len(clusterIDs))},
		{MCLVKVSummary, summaryB64},
	} {
		if err := fw.AppendKeyValueMetadata(kv[0], kv[1]); err != nil {
			_ = fw.Close()
			return nil, merr.Wrap(err, "append MCLV footer metadata")
		}
	}
	if err := fw.Write(rec); err != nil {
		_ = fw.Close()
		return nil, merr.Wrap(err, "write MCLV record")
	}
	if err := fw.Close(); err != nil {
		return nil, merr.Wrap(err, "close MCLV writer")
	}
	return injectParquetPageCRCs(buf.Bytes())
}

// UnmarshalMCLVParquet decodes the 1-column cluster_local_id (> 0) array, verifies page-level CRC32
// checksums, and cross-checks the decoded column histogram against the Footer summary.
func UnmarshalMCLVParquet(data []byte, expectedRows int64) (int64, []int32, error) {
	reader := bytes.NewReader(data)
	pr, err := file.NewParquetReader(reader)
	if err != nil {
		return 0, nil, merr.WrapErrDataIntegrity(err, "open MCLV parquet")
	}
	defer pr.Close()

	fmd := pr.MetaData()
	kv := kvMetadataMap(fmd.KeyValueMetadata())
	if kv[MCLVKVFormatVersion] != MCLVParquetFormatVersion {
		return 0, nil, merr.WrapErrDataIntegrityMsg("invalid MCLV format_version %q", kv[MCLVKVFormatVersion])
	}
	groupID, err := strconv.ParseInt(kv[MCLVKVGroupID], 10, 64)
	if err != nil || groupID <= 0 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("invalid MCLV group_id %q", kv[MCLVKVGroupID])
	}
	numRows, err := strconv.ParseInt(kv[MCLVKVNumRows], 10, 64)
	if err != nil || numRows <= 0 || numRows != fmd.NumRows || (expectedRows > 0 && numRows != expectedRows) {
		return 0, nil, merr.WrapErrDataIntegrityMsg("MCLV row count mismatch (meta=%q, parquet=%d, expected=%d)", kv[MCLVKVNumRows], fmd.NumRows, expectedRows)
	}
	footerSummary, err := clusterutil.DecodeMCLVSummaryBase64(kv[MCLVKVSummary], numRows)
	if err != nil {
		return 0, nil, err
	}
	if err := verifyParquetPageCRCs(context.Background(), reader, fmd, true); err != nil {
		return 0, nil, err
	}

	fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return 0, nil, merr.WrapErrDataIntegrity(err, "create MCLV arrow reader")
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		return 0, nil, merr.WrapErrDataIntegrity(err, "read MCLV table")
	}
	defer tbl.Release()
	if tbl.NumCols() != 1 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("MCLV parquet must have 1 column, got %d", tbl.NumCols())
	}
	cids, err := extractInt32Column(tbl.Column(0), int(numRows))
	if err != nil {
		return 0, nil, err
	}
	for i, id := range cids {
		if id <= 0 || id == math.MaxInt32 {
			return 0, nil, merr.WrapErrDataIntegrityMsg("invalid MCLV cluster_local_id %d at row %d", id, i)
		}
	}
	actualSummary, err := (&clusterutil.VectorRowStats{ClusterIDs: cids}).Summary()
	if err != nil {
		return 0, nil, merr.WrapErrDataIntegrity(err, "summarize decoded MCLV column")
	}
	if !slices.Equal(actualSummary, footerSummary) {
		return 0, nil, merr.WrapErrDataIntegrityMsg(
			"MCLV decoded column histogram (%d buckets) does not match footer summary (%d buckets)",
			len(actualSummary), len(footerSummary),
		)
	}
	return groupID, cids, nil
}

// ReadMCLVSummaryTwoStep implements the StreamingNode two-step adaptive tail read (default initialTailBytes = 16384):
//  1. Read [max(0, fileSize - initialTailBytes), fileSize) in 1 RTT (0 HEAD RPCs);
//  2. Parse trailing 8 bytes (uint32 LE footer_len + "PAR1"); if footer_len + 8 > len(buf1),
//     issue a 2nd exact ReadAt(fileSize - 8 - footer_len, footer_len + 8);
//  3. Deserialize Parquet Thrift FileMetaData and decode Base64 cluster.mclv.summary without reading column pages.
func ReadMCLVSummaryTwoStep(
	ctx context.Context,
	fileSize int64,
	initialTailBytes int64,
	readAt RangeReadFunc,
) (groupID int64, numRows int64, entries []clusterutil.ClusterSummaryEntry, rttCount int, err error) {
	if fileSize < 12 || readAt == nil {
		return 0, 0, nil, 0, merr.WrapErrDataIntegrityMsg("invalid MCLV file_size %d for tail read", fileSize)
	}
	if initialTailBytes <= 8 {
		initialTailBytes = clusterutil.DefaultMCLVTailReadBytes
	}
	off1 := max(int64(0), fileSize-initialTailBytes)
	len1 := fileSize - off1
	buf1, err := readAt(ctx, off1, len1)
	if err != nil {
		return 0, 0, nil, 1, err
	}
	rttCount = 1
	if int64(len(buf1)) != len1 || len1 < 8 {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("truncated MCLV tail read got=%d want=%d", len(buf1), len1)
	}
	if string(buf1[len(buf1)-4:]) != parquetMagic {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("missing Parquet trailing magic PAR1 in MCLV")
	}
	footerLen := int64(binary.LittleEndian.Uint32(buf1[len(buf1)-8 : len(buf1)-4]))
	if footerLen <= 0 || footerLen+8 > fileSize {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("invalid MCLV Parquet footer_len %d for file_size %d", footerLen, fileSize)
	}

	var footerBytes []byte
	if footerLen+8 <= int64(len(buf1)) {
		start := int64(len(buf1)) - 8 - footerLen
		footerBytes = buf1[start : int64(len(buf1))-8]
	} else {
		off2 := fileSize - 8 - footerLen
		len2 := footerLen + 8
		buf2, err2 := readAt(ctx, off2, len2)
		rttCount = 2
		if err2 != nil {
			return 0, 0, nil, rttCount, err2
		}
		if int64(len(buf2)) != len2 || string(buf2[len(buf2)-4:]) != parquetMagic {
			return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("invalid 2nd-step MCLV footer read got=%d want=%d", len(buf2), len2)
		}
		footerBytes = buf2[:footerLen]
	}

	fmd, err := metadata.NewFileMetaData(footerBytes, nil)
	if err != nil {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrity(err, "deserialize MCLV Parquet FileMetaData")
	}
	kv := kvMetadataMap(fmd.KeyValueMetadata())
	if kv[MCLVKVFormatVersion] != MCLVParquetFormatVersion {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("invalid MCLV footer format_version %q", kv[MCLVKVFormatVersion])
	}
	groupID, err = strconv.ParseInt(kv[MCLVKVGroupID], 10, 64)
	if err != nil || groupID <= 0 {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("invalid MCLV footer group_id %q", kv[MCLVKVGroupID])
	}
	numRows, err = strconv.ParseInt(kv[MCLVKVNumRows], 10, 64)
	if err != nil || numRows <= 0 || numRows != fmd.NumRows {
		return 0, 0, nil, rttCount, merr.WrapErrDataIntegrityMsg("invalid MCLV footer num_rows %q (parquet=%d)", kv[MCLVKVNumRows], fmd.NumRows)
	}
	entries, err = clusterutil.DecodeMCLVSummaryBase64(kv[MCLVKVSummary], numRows)
	if err != nil {
		return 0, 0, nil, rttCount, err
	}
	return groupID, numRows, entries, rttCount, nil
}
