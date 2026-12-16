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
	"hash/crc32"
	"io"
	"math"
	"slices"
	"sync"

	"github.com/apache/arrow/go/v17/parquet"
	"github.com/apache/arrow/go/v17/parquet/metadata"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Thrift CompactProtocol type IDs used in Parquet PageHeader structs.
const (
	compactStop        byte = 0x00
	compactBoolTrue    byte = 0x01
	compactBoolFalse   byte = 0x02
	compactByte        byte = 0x03
	compactI16         byte = 0x04
	compactI32         byte = 0x05
	compactI64         byte = 0x06
	compactDouble      byte = 0x07
	compactBinary      byte = 0x08
	compactList        byte = 0x09
	compactSet         byte = 0x0a
	compactMap         byte = 0x0b
	compactStruct      byte = 0x0c
	compactUUID        byte = 0x0d
	maxCompactSkipNest      = 16

	parquetPageTypeDictionary  int32 = 2
	maxParquetPageHeaderBytes  int   = 1 << 20 // 1 MiB safety cap
	maxCRCVerifyChunkBytes     int64 = 1 << 20 // 1 MiB bounded streaming buffer per worker
	maxFooterTailCacheBytes    int   = 128 * 1024
	maxCoalescedRowGroupBytes  int64 = 1 << 20 // 1 MiB coalesced RowGroup read + verify
	maxSingleColumnCacheBytes  int64 = 1 << 20 // 1 MiB single-shot column read + verify
	minColumnStreamPrefetch    int64 = 256 * 1024
	maxBufferedPageBytes       int64 = 2 << 20 // 2 MiB max single-page retention in sliding window
	slidingWindowTrimThreshold int   = 512 * 1024
)

type parsedParquetPageHeader struct {
	pageType          int32
	uncompressedSize  int32
	compressedSize    int32
	hasCRC            bool
	crc               int32
	afterField3Offset int
	afterField4Offset int
	nextFieldAfter3ID int16
	headerLen         int
}

func zigzagEncode32(n int32) uint64 {
	return uint64(uint32((n << 1) ^ (n >> 31)))
}

func zigzagDecode32(u uint32) int32 {
	return int32(u>>1) ^ -int32(u&1)
}

func zigzagDecode16(u uint32) int16 {
	return int16(zigzagDecode32(u))
}

func readCompactUVarint32(buf []byte, pos int) (uint32, int, bool) {
	var out uint32
	var shift uint
	for i := 0; i < 5; i++ {
		if pos+i >= len(buf) {
			return 0, 0, false
		}
		b := buf[pos+i]
		out |= uint32(b&0x7f) << shift
		if (b & 0x80) == 0 {
			return out, pos + i + 1, true
		}
		shift += 7
	}
	return 0, 0, false
}

func readCompactUVarint64(buf []byte, pos int) (uint64, int, bool) {
	var out uint64
	var shift uint
	for i := 0; i < 10; i++ {
		if pos+i >= len(buf) {
			return 0, 0, false
		}
		b := buf[pos+i]
		out |= uint64(b&0x7f) << shift
		if (b & 0x80) == 0 {
			return out, pos + i + 1, true
		}
		shift += 7
	}
	return 0, 0, false
}

func readCompactFieldHeader(buf []byte, pos int, prevFieldID int16) (fieldID int16, ctype byte, nextPos int, ok bool) {
	if pos >= len(buf) {
		return 0, 0, 0, false
	}
	b := buf[pos]
	pos++
	if b == compactStop {
		return 0, compactStop, pos, true
	}
	delta := int16((b >> 4) & 0x0f)
	ctype = b & 0x0f
	if delta == 0 {
		rawID, p2, ok2 := readCompactUVarint32(buf, pos)
		if !ok2 {
			return 0, 0, 0, false
		}
		return zigzagDecode16(rawID), ctype, p2, true
	}
	return prevFieldID + delta, ctype, pos, true
}

func skipCompactElement(buf []byte, pos int, ctype byte, depth int, inContainer bool) (int, bool) {
	if depth > maxCompactSkipNest {
		return 0, false
	}
	switch ctype {
	case compactBoolTrue, compactBoolFalse:
		if inContainer {
			if pos+1 > len(buf) {
				return 0, false
			}
			return pos + 1, true
		}
		return pos, true
	case compactByte:
		if pos+1 > len(buf) {
			return 0, false
		}
		return pos + 1, true
	case compactI16, compactI32:
		_, next, ok := readCompactUVarint32(buf, pos)
		return next, ok
	case compactI64:
		_, next, ok := readCompactUVarint64(buf, pos)
		return next, ok
	case compactDouble:
		if pos+8 > len(buf) {
			return 0, false
		}
		return pos + 8, true
	case compactUUID:
		if pos+16 > len(buf) {
			return 0, false
		}
		return pos + 16, true
	case compactBinary:
		uLen, next, ok := readCompactUVarint32(buf, pos)
		if !ok || int(uLen) < 0 || next+int(uLen) > len(buf) {
			return 0, false
		}
		return next + int(uLen), true
	case compactList, compactSet:
		if pos >= len(buf) {
			return 0, false
		}
		hdr := buf[pos]
		pos++
		size := int((hdr >> 4) & 0x0f)
		elemType := hdr & 0x0f
		if size == 0x0f {
			uSize, next, ok := readCompactUVarint32(buf, pos)
			if !ok || int(uSize) < 0 || int(uSize) > len(buf) {
				return 0, false
			}
			size = int(uSize)
			pos = next
		}
		for i := 0; i < size; i++ {
			var ok bool
			pos, ok = skipCompactElement(buf, pos, elemType, depth+1, true)
			if !ok {
				return 0, false
			}
		}
		return pos, true
	case compactMap:
		uSize, next, ok := readCompactUVarint32(buf, pos)
		if !ok || int(uSize) < 0 || int(uSize) > len(buf) {
			return 0, false
		}
		pos = next
		if uSize == 0 {
			return pos, true
		}
		if pos >= len(buf) {
			return 0, false
		}
		kvTypes := buf[pos]
		pos++
		kType := (kvTypes >> 4) & 0x0f
		vType := kvTypes & 0x0f
		for i := 0; i < int(uSize); i++ {
			pos, ok = skipCompactElement(buf, pos, kType, depth+1, true)
			if !ok {
				return 0, false
			}
			pos, ok = skipCompactElement(buf, pos, vType, depth+1, true)
			if !ok {
				return 0, false
			}
		}
		return pos, true
	case compactStruct:
		var prevID int16
		for {
			fid, ft, next, ok := readCompactFieldHeader(buf, pos, prevID)
			if !ok {
				return 0, false
			}
			pos = next
			if ft == compactStop {
				return pos, true
			}
			prevID = fid
			pos, ok = skipCompactElement(buf, pos, ft, depth+1, false)
			if !ok {
				return 0, false
			}
		}
	default:
		return 0, false
	}
}

// parseParquetPageHeader parses a Thrift CompactProtocol Parquet PageHeader from the prefix of buf.
// It returns ok=false when buf is truncated (allowing streaming callers to grow their peek buffer)
// and err!=nil when the header violates Parquet structural invariants.
func parseParquetPageHeader(buf []byte) (parsedParquetPageHeader, bool, error) {
	var out parsedParquetPageHeader
	var prevID int16
	var hasType, hasUncomp, hasComp bool
	pos := 0
	for {
		fieldStart := pos
		fid, ctype, next, ok := readCompactFieldHeader(buf, pos, prevID)
		if !ok {
			return out, false, nil
		}
		pos = next
		if ctype == compactStop {
			out.headerLen = pos
			if !hasType || !hasUncomp || !hasComp {
				return out, true, merr.WrapErrDataIntegrityMsg("Parquet PageHeader missing required fields")
			}
			if out.uncompressedSize < 0 || out.compressedSize < 0 {
				return out, true, merr.WrapErrDataIntegrityMsg(
					"Parquet PageHeader negative sizes (uncompressed=%d, compressed=%d)",
					out.uncompressedSize, out.compressedSize,
				)
			}
			return out, true, nil
		}
		if prevID == 3 && out.nextFieldAfter3ID == 0 {
			out.nextFieldAfter3ID = fid
		}
		prevID = fid
		switch {
		case fid == 1 && ctype == compactI32:
			u, p2, ok2 := readCompactUVarint32(buf, pos)
			if !ok2 {
				return out, false, nil
			}
			out.pageType = zigzagDecode32(u)
			hasType = true
			pos = p2
		case fid == 2 && ctype == compactI32:
			u, p2, ok2 := readCompactUVarint32(buf, pos)
			if !ok2 {
				return out, false, nil
			}
			out.uncompressedSize = zigzagDecode32(u)
			hasUncomp = true
			pos = p2
		case fid == 3 && ctype == compactI32:
			u, p2, ok2 := readCompactUVarint32(buf, pos)
			if !ok2 {
				return out, false, nil
			}
			out.compressedSize = zigzagDecode32(u)
			hasComp = true
			pos = p2
			out.afterField3Offset = pos
		case fid == 4 && ctype == compactI32:
			u, p2, ok2 := readCompactUVarint32(buf, pos)
			if !ok2 {
				return out, false, nil
			}
			out.hasCRC = true
			out.crc = zigzagDecode32(u)
			pos = p2
			out.afterField4Offset = pos
			if out.afterField3Offset == 0 {
				out.afterField3Offset = fieldStart
			}
		default:
			p2, ok2 := skipCompactElement(buf, pos, ctype, 1, false)
			if !ok2 {
				return out, false, nil
			}
			pos = p2
		}
	}
}

func splicePageHeaderCRC(origHdr []byte, parsed parsedParquetPageHeader, crc int32) ([]byte, error) {
	if parsed.afterField3Offset <= 0 || parsed.afterField3Offset >= len(origHdr) {
		return nil, merr.WrapErrServiceInternalMsg("unexpected Parquet PageHeader layout while splicing CRC")
	}
	out := make([]byte, 0, len(origHdr)+6)
	out = append(out, origHdr[:parsed.afterField3Offset]...)
	// Field 4 (crc: i32) immediately follows Field 3 -> delta = 1, compact type = compactI32 (0x05) -> 0x15.
	out = append(out, (1<<4)|compactI32)
	out = binary.AppendUvarint(out, zigzagEncode32(crc))

	tailPos := parsed.afterField3Offset
	if parsed.hasCRC {
		// Replace existing Field 4 in-place; the field after Field 4 already carries delta relative to 4.
		tailPos = parsed.afterField4Offset
		out = append(out, origHdr[tailPos:]...)
		return out, nil
	}

	nextByte := origHdr[tailPos]
	if nextByte == compactStop {
		out = append(out, compactStop)
		return out, nil
	}
	oldDelta := (nextByte >> 4) & 0x0f
	lowType := nextByte & 0x0f
	if oldDelta == 0 {
		// Long-form field header encodes absolute field ID; unchanged when prevFieldID changes from 3 to 4.
		out = append(out, origHdr[tailPos:]...)
		return out, nil
	}
	if oldDelta < 2 {
		return nil, merr.WrapErrServiceInternalMsg("unexpected post-field-3 delta %d in Parquet PageHeader", oldDelta)
	}
	// Field ID was 3 + oldDelta (>= 5); relative to newly inserted Field 4 its delta is oldDelta - 1 (>= 1).
	out = append(out, ((oldDelta-1)<<4)|lowType)
	out = append(out, origHdr[tailPos+1:]...)
	return out, nil
}

// injectParquetPageCRCs populates standard IEEE CRC-32 checksums (PageHeader.crc, Thrift field 4)
// on every Dictionary and Data page of an unencrypted Parquet buffer emitted by Arrow Go v17,
// updating all ColumnChunk and RowGroup offsets in FileMetaData.
func injectParquetPageCRCs(raw []byte) ([]byte, error) {
	if len(raw) < 12 || string(raw[:4]) != parquetMagic || string(raw[len(raw)-4:]) != parquetMagic {
		return nil, merr.WrapErrServiceInternalMsg("invalid Parquet buffer for page CRC injection")
	}
	footerLen := int64(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
	footerStart := int64(len(raw)) - 8 - footerLen
	if footerLen <= 0 || footerStart < 4 {
		return nil, merr.WrapErrServiceInternalMsg("invalid Parquet footer_len %d for buffer len %d", footerLen, len(raw))
	}
	fmd, err := metadata.NewFileMetaData(raw[footerStart:len(raw)-8], nil)
	if err != nil {
		return nil, merr.Wrap(err, "parse Parquet FileMetaData for page CRC injection")
	}

	var out bytes.Buffer
	out.Grow(len(raw) + 64*max(1, len(fmd.RowGroups)))
	_, _ = out.WriteString(parquetMagic)

	for rgIdx, rg := range fmd.RowGroups {
		var rgFirstColStart int64
		var rgTotalCompressed int64
		var rgTotalUncompressed int64

		for colIdx, cc := range rg.Columns {
			cm := cc.GetMetaData()
			if cm == nil {
				return nil, merr.WrapErrServiceInternalMsg("missing ColumnMetaData at rg=%d col=%d", rgIdx, colIdx)
			}
			origStart := cm.GetDataPageOffset()
			hasDict := cm.IsSetDictionaryPageOffset() && cm.GetDictionaryPageOffset() > 0
			if hasDict && cm.GetDictionaryPageOffset() < origStart {
				origStart = cm.GetDictionaryPageOffset()
			}
			origLen := cm.GetTotalCompressedSize()
			if origStart < 4 || origLen <= 0 || origLen > footerStart-origStart {
				return nil, merr.WrapErrServiceInternalMsg(
					"out-of-bounds ColumnChunk offsets start=%d len=%d at rg=%d col=%d",
					origStart, origLen, rgIdx, colIdx,
				)
			}
			origEnd := origStart + origLen

			colStartOut := int64(out.Len())
			var newDictOffset int64
			var newDataOffset int64
			var newColCompressed int64
			var newColUncompressed int64

			pos := origStart
			for pos < origEnd {
				parsed, complete, pErr := parseParquetPageHeader(raw[pos:origEnd])
				if pErr != nil {
					return nil, pErr
				}
				if !complete || parsed.headerLen <= 0 || int64(parsed.headerLen) > origEnd-pos {
					return nil, merr.WrapErrServiceInternalMsg("truncated Parquet PageHeader at offset %d", pos)
				}
				payloadStart := pos + int64(parsed.headerLen)
				if parsed.compressedSize < 0 || int64(parsed.compressedSize) > origEnd-payloadStart {
					return nil, merr.WrapErrServiceInternalMsg(
						"Parquet page payload (start=%d, len=%d) exceeds column end %d",
						payloadStart, parsed.compressedSize, origEnd,
					)
				}
				payloadEnd := payloadStart + int64(parsed.compressedSize)
				payload := raw[payloadStart:payloadEnd]
				crc := int32(crc32.ChecksumIEEE(payload))

				pageOutPos := int64(out.Len())
				if hasDict && pos == cm.GetDictionaryPageOffset() {
					newDictOffset = pageOutPos
				} else if newDictOffset == 0 && parsed.pageType == parquetPageTypeDictionary {
					newDictOffset = pageOutPos
				}
				if pos == cm.GetDataPageOffset() || (newDataOffset == 0 && parsed.pageType != parquetPageTypeDictionary) {
					newDataOffset = pageOutPos
				}

				newHdr, sErr := splicePageHeaderCRC(raw[pos:payloadStart], parsed, crc)
				if sErr != nil {
					return nil, sErr
				}
				_, _ = out.Write(newHdr)
				_, _ = out.Write(payload)

				newColCompressed += int64(len(newHdr)) + int64(len(payload))
				newColUncompressed += int64(len(newHdr)) + int64(parsed.uncompressedSize)
				pos = payloadEnd
			}

			if hasDict && newDictOffset > 0 {
				cm.DictionaryPageOffset = &newDictOffset
			}
			if newDataOffset == 0 {
				newDataOffset = colStartOut
			}
			cm.DataPageOffset = newDataOffset
			cm.TotalCompressedSize = newColCompressed
			cm.TotalUncompressedSize = newColUncompressed
			// Parquet 2.x standard when ColumnMetaData is carried in FileMetaData footer.
			cc.FileOffset = 0

			if colIdx == 0 {
				rgFirstColStart = colStartOut
			}
			rgTotalCompressed += newColCompressed
			rgTotalUncompressed += newColUncompressed
		}

		rg.FileOffset = &rgFirstColStart
		rg.TotalCompressedSize = &rgTotalCompressed
		rg.TotalByteSize = rgTotalUncompressed
	}

	footerBytes, err := fmd.Serialize(context.Background())
	if err != nil {
		return nil, merr.Wrap(err, "serialize Parquet FileMetaData with page CRCs")
	}
	if len(footerBytes) > math.MaxInt32 {
		return nil, merr.WrapErrServiceInternalMsg("Parquet footer size %d overflows uint32", len(footerBytes))
	}
	_, _ = out.Write(footerBytes)
	var tail [8]byte
	binary.LittleEndian.PutUint32(tail[:4], uint32(len(footerBytes)))
	copy(tail[4:], parquetMagic)
	_, _ = out.Write(tail[:])
	return out.Bytes(), nil
}

func readExactRangeAt(ctx context.Context, tp transportErrProvider, r parquet.ReaderAtSeeker, dst []byte, off int64) error {
	total := 0
	for total < len(dst) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		n, err := r.ReadAt(dst[total:], off+int64(total))
		total += n
		if total == len(dst) {
			return nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) || (errors.Is(err, io.ErrUnexpectedEOF) && !isWrappedTransportErr(err)) {
				return merr.WrapErrDataIntegrityMsg("truncated Parquet page read at offset %d (got %d/%d)", off, total, len(dst))
			}
			return wrapParquetReadError(ctx, tp, err, "read Parquet page range")
		}
		if n == 0 {
			return merr.WrapErrDataIntegrityMsg("zero-progress Parquet ReadAt at offset %d", off+int64(total))
		}
	}
	return nil
}

func validateColumnChunkBounds(
	hasMeta bool,
	dataPageOffset int64,
	hasDictOffset bool,
	dictPageOffset int64,
	colLen int64,
	fileSize int64,
	rgIdx, colIdx int,
) (int64, int64, int64, error) {
	if !hasMeta {
		return 0, 0, 0, merr.WrapErrDataIntegrityMsg("missing ColumnMetaData at rg=%d col=%d", rgIdx, colIdx)
	}
	colStart := dataPageOffset
	if hasDictOffset && dictPageOffset < colStart {
		colStart = dictPageOffset
	}
	if colStart < 4 || colLen <= 0 || colLen > math.MaxInt64-colStart {
		return 0, 0, 0, merr.WrapErrDataIntegrityMsg("invalid ColumnChunk range start=%d len=%d at rg=%d col=%d", colStart, colLen, rgIdx, colIdx)
	}
	colEnd := colStart + colLen
	if fileSize > 0 && (fileSize < 12 || colEnd > fileSize-8) {
		return 0, 0, 0, merr.WrapErrDataIntegrityMsg("out-of-bounds ColumnChunk [%d, %d) for fileSize=%d at rg=%d col=%d", colStart, colEnd, fileSize, rgIdx, colIdx)
	}
	return colStart, colLen, colEnd, nil
}

func verifyColumnChunkBytes(colBuf []byte, rgIdx, colIdx int, requireCRC bool) (int, error) {
	colLen := int64(len(colBuf))
	if colLen <= 0 {
		return 0, merr.WrapErrDataIntegrityMsg("empty ColumnChunk buffer at rg=%d col=%d", rgIdx, colIdx)
	}
	pos := int64(0)
	pagesVerified := 0
	for pos < colLen {
		parsed, complete, pErr := parseParquetPageHeader(colBuf[pos:])
		if pErr != nil {
			return 0, pErr
		}
		if !complete || parsed.headerLen <= 0 || int64(parsed.headerLen) > colLen-pos {
			return 0, merr.WrapErrDataIntegrityMsg("truncated Parquet PageHeader at rg=%d col=%d pos=%d", rgIdx, colIdx, pos)
		}
		payloadStart := pos + int64(parsed.headerLen)
		if parsed.compressedSize < 0 || int64(parsed.compressedSize) > colLen-payloadStart {
			return 0, merr.WrapErrDataIntegrityMsg("Parquet page exceeds column chunk bounds at rg=%d col=%d", rgIdx, colIdx)
		}
		payloadEnd := payloadStart + int64(parsed.compressedSize)
		if !parsed.hasCRC {
			if requireCRC {
				return 0, merr.WrapErrDataIntegrityMsg("missing required Parquet PageHeader.crc at rg=%d col=%d", rgIdx, colIdx)
			}
		} else {
			actual := int32(crc32.ChecksumIEEE(colBuf[payloadStart:payloadEnd]))
			if actual != parsed.crc {
				return 0, merr.WrapErrDataIntegrityMsg(
					"Parquet page CRC mismatch at rg=%d col=%d (got=0x%08x, want=0x%08x)",
					rgIdx, colIdx, uint32(actual), uint32(parsed.crc),
				)
			}
		}
		pagesVerified++
		pos = payloadEnd
	}
	if pagesVerified < 1 {
		return 0, merr.WrapErrDataIntegrityMsg("ColumnChunk verified 0 pages at rg=%d col=%d", rgIdx, colIdx)
	}
	return pagesVerified, nil
}

// verifyParquetPageCRCs verifies IEEE CRC-32 checksums on every Dictionary and Data page across
// all RowGroups and ColumnChunks using bounded streaming buffers (<= 1 MiB per worker).
func verifyParquetPageCRCs(ctx context.Context, r parquet.ReaderAtSeeker, fmd *metadata.FileMetaData, requireCRC bool) error {
	if r == nil || fmd == nil {
		return merr.WrapErrDataIntegrityMsg("nil reader or FileMetaData in Parquet page CRC check")
	}
	tr := newTrackedReaderAtSeeker(r)
	fileSize, seekErr := tr.Seek(0, io.SeekEnd)
	if seekErr != nil {
		return wrapParquetReadError(ctx, tr, seekErr, "seek Parquet end for page CRC check")
	}
	var maxChunk int64
	for _, rg := range fmd.RowGroups {
		for _, cc := range rg.Columns {
			if cm := cc.GetMetaData(); cm != nil && cm.GetTotalCompressedSize() > maxChunk {
				maxChunk = cm.GetTotalCompressedSize()
			}
		}
	}
	bufCap := min(maxCRCVerifyChunkBytes, max(int64(4096), maxChunk))
	buf := make([]byte, bufCap)
	crcHash := crc32.NewIEEE()

	for rgIdx, rg := range fmd.RowGroups {
		for colIdx, cc := range rg.Columns {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			cm := cc.GetMetaData()
			if cm == nil {
				return merr.WrapErrDataIntegrityMsg("missing ColumnMetaData at rg=%d col=%d", rgIdx, colIdx)
			}
			colStart, colLen, colEnd, bErr := validateColumnChunkBounds(
				true,
				cm.GetDataPageOffset(),
				cm.IsSetDictionaryPageOffset() && cm.GetDictionaryPageOffset() > 0,
				cm.GetDictionaryPageOffset(),
				cm.GetTotalCompressedSize(),
				fileSize,
				rgIdx,
				colIdx,
			)
			if bErr != nil {
				return bErr
			}

			// Fast single-ReadAt path when the entire column chunk fits in buf (<= 1 MiB).
			if colLen <= int64(len(buf)) {
				colBuf := buf[:colLen]
				if err := readExactRangeAt(ctx, tr, tr, colBuf, colStart); err != nil {
					return err
				}
				if _, err := verifyColumnChunkBytes(colBuf, rgIdx, colIdx, requireCRC); err != nil {
					return err
				}
				continue
			}

			// Large column chunk (> 1 MiB): stream page headers and payloads in <= 1 MiB chunks.
			pos := colStart
			pagesVerified := 0
			var hdrScratch []byte
			for pos < colEnd {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rem := colEnd - pos
				peek := int(min(int64(1024), rem))
				var parsed parsedParquetPageHeader
				for {
					var slice []byte
					if peek <= len(buf) {
						slice = buf[:peek]
					} else {
						if cap(hdrScratch) < peek {
							hdrScratch = make([]byte, peek)
						}
						slice = hdrScratch[:peek]
					}
					if err := readExactRangeAt(ctx, tr, tr, slice, pos); err != nil {
						return err
					}
					var complete bool
					var pErr error
					parsed, complete, pErr = parseParquetPageHeader(slice)
					if pErr != nil {
						return pErr
					}
					if complete && parsed.headerLen > 0 {
						break
					}
					if int64(peek) >= rem || peek >= maxParquetPageHeaderBytes {
						return merr.WrapErrDataIntegrityMsg("oversized or truncated Parquet PageHeader at offset %d", pos)
					}
					peek = int(min(int64(maxParquetPageHeaderBytes), min(rem, int64(peek*2))))
				}

				if int64(parsed.headerLen) > colEnd-pos {
					return merr.WrapErrDataIntegrityMsg("truncated Parquet PageHeader at rg=%d col=%d", rgIdx, colIdx)
				}
				payloadStart := pos + int64(parsed.headerLen)
				if parsed.compressedSize < 0 || int64(parsed.compressedSize) > colEnd-payloadStart {
					return merr.WrapErrDataIntegrityMsg("Parquet page payload exceeds column end at rg=%d col=%d", rgIdx, colIdx)
				}
				payloadEnd := payloadStart + int64(parsed.compressedSize)
				if !parsed.hasCRC {
					if requireCRC {
						return merr.WrapErrDataIntegrityMsg("missing required Parquet PageHeader.crc at rg=%d col=%d", rgIdx, colIdx)
					}
				} else {
					crcHash.Reset()
					cur := payloadStart
					for cur < payloadEnd {
						chunkLen := int(min(int64(len(buf)), payloadEnd-cur))
						if err := readExactRangeAt(ctx, tr, tr, buf[:chunkLen], cur); err != nil {
							return err
						}
						_, _ = crcHash.Write(buf[:chunkLen])
						cur += int64(chunkLen)
					}
					actual := int32(crcHash.Sum32())
					if actual != parsed.crc {
						return merr.WrapErrDataIntegrityMsg(
							"Parquet page CRC mismatch at rg=%d col=%d (got=0x%08x, want=0x%08x)",
							rgIdx, colIdx, uint32(actual), uint32(parsed.crc),
						)
					}
				}
				pagesVerified++
				pos = payloadEnd
			}
			if pagesVerified < 1 {
				return merr.WrapErrDataIntegrityMsg("ColumnChunk verified 0 pages at rg=%d col=%d", rgIdx, colIdx)
			}
		}
	}
	return nil
}

type deltaColStream struct {
	rgIdx         int
	colIdx        int
	colStart      int64
	colLen        int64
	colEnd        int64
	mu            sync.Mutex
	verifiedPos   int64
	pagesVerified int
	rawStart      int64
	rawBuf        []byte
	stickyErr     error
}

// deltaVerifyingReader wraps a parquet.ReaderAtSeeker so page-level IEEE CRC-32 verification
// and pqarrow column decoding share the exact same single buffered read pass (<= 1x remote ReadAt)
// within a bounded per-worker memory window.
type deltaVerifyingReader struct {
	ctx          context.Context
	tr           *trackedReaderAtSeeker
	mu           sync.Mutex
	crcEnabled   bool
	requireCRC   bool
	tailStart    int64
	tailBuf      []byte
	cols         []*deltaColStream
	rgGroups     [][]*deltaColStream
	rgPrefetched []bool
	rgMu         []sync.Mutex
	iErr         error
}

func newDeltaVerifyingReader(ctx context.Context, r parquet.ReaderAtSeeker) *deltaVerifyingReader {
	return &deltaVerifyingReader{
		ctx: ctx,
		tr:  newTrackedReaderAtSeeker(r),
	}
}

func (dr *deltaVerifyingReader) transportError() error {
	return dr.tr.transportError()
}

func (dr *deltaVerifyingReader) recordIntegrityErr(err error) {
	if err == nil {
		return
	}
	dr.mu.Lock()
	if dr.iErr == nil {
		dr.iErr = err
	}
	dr.mu.Unlock()
}

func (dr *deltaVerifyingReader) integrityError() error {
	dr.mu.Lock()
	defer dr.mu.Unlock()
	return dr.iErr
}

func (dr *deltaVerifyingReader) Seek(offset int64, whence int) (int64, error) {
	return dr.tr.Seek(offset, whence)
}

func (dr *deltaVerifyingReader) enablePageCRCVerification(fmd *metadata.FileMetaData, requireCRC bool) error {
	if fmd == nil {
		return merr.WrapErrDataIntegrityMsg("nil FileMetaData in CompactionDelta page CRC check")
	}
	fileSize, err := dr.tr.Seek(0, io.SeekEnd)
	if err != nil {
		return wrapParquetReadError(dr.ctx, dr.tr, err, "seek CompactionDelta end")
	}
	numRG := len(fmd.RowGroups)
	rgGroups := make([][]*deltaColStream, numRG)
	var allCols []*deltaColStream
	for rgIdx, rg := range fmd.RowGroups {
		if len(rg.Columns) == 0 {
			return merr.WrapErrDataIntegrityMsg("empty RowGroup %d in CompactionDelta parquet", rgIdx)
		}
		groupCols := make([]*deltaColStream, 0, len(rg.Columns))
		for colIdx, cc := range rg.Columns {
			cm := cc.GetMetaData()
			if cm == nil {
				return merr.WrapErrDataIntegrityMsg("missing ColumnMetaData at rg=%d col=%d", rgIdx, colIdx)
			}
			colStart, colLen, colEnd, bErr := validateColumnChunkBounds(
				true,
				cm.GetDataPageOffset(),
				cm.IsSetDictionaryPageOffset() && cm.GetDictionaryPageOffset() > 0,
				cm.GetDictionaryPageOffset(),
				cm.GetTotalCompressedSize(),
				fileSize,
				rgIdx,
				colIdx,
			)
			if bErr != nil {
				return bErr
			}
			cs := &deltaColStream{
				rgIdx:       rgIdx,
				colIdx:      colIdx,
				colStart:    colStart,
				colLen:      colLen,
				colEnd:      colEnd,
				verifiedPos: colStart,
				rawStart:    colStart,
			}
			groupCols = append(groupCols, cs)
			allCols = append(allCols, cs)
		}
		rgGroups[rgIdx] = groupCols
	}
	slices.SortFunc(allCols, func(a, b *deltaColStream) int {
		if a.colStart < b.colStart {
			return -1
		}
		if a.colStart > b.colStart {
			return 1
		}
		return 0
	})
	for i := 1; i < len(allCols); i++ {
		if allCols[i].colStart < allCols[i-1].colEnd {
			return merr.WrapErrDataIntegrityMsg(
				"overlapping ColumnChunk ranges [%d, %d) and [%d, %d)",
				allCols[i-1].colStart, allCols[i-1].colEnd, allCols[i].colStart, allCols[i].colEnd,
			)
		}
	}
	dr.mu.Lock()
	dr.cols = allCols
	dr.rgGroups = rgGroups
	dr.rgPrefetched = make([]bool, numRG)
	dr.rgMu = make([]sync.Mutex, numRG)
	dr.requireCRC = requireCRC
	dr.crcEnabled = true
	dr.mu.Unlock()
	return nil
}

func (dr *deltaVerifyingReader) readUnderlyingRange(dst []byte, off int64) error {
	if len(dst) == 0 {
		return nil
	}
	dr.mu.Lock()
	tStart := dr.tailStart
	tBuf := dr.tailBuf
	dr.mu.Unlock()

	tEnd := tStart + int64(len(tBuf))
	reqEnd := off + int64(len(dst))
	if len(tBuf) > 0 && off >= tStart && reqEnd <= tEnd {
		copy(dst, tBuf[off-tStart:reqEnd-tStart])
		return nil
	}
	if len(tBuf) > 0 && off < tStart && reqEnd > tStart && reqEnd <= tEnd {
		prefixLen := int(tStart - off)
		if err := readExactRangeAt(dr.ctx, dr.tr, dr.tr, dst[:prefixLen], off); err != nil {
			return err
		}
		copy(dst[prefixLen:], tBuf[:reqEnd-tStart])
		return nil
	}
	return readExactRangeAt(dr.ctx, dr.tr, dr.tr, dst, off)
}

func (dr *deltaVerifyingReader) findColContaining(off int64) *deltaColStream {
	// Binary search for largest colStart <= off.
	lo, hi := 0, len(dr.cols)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if dr.cols[mid].colStart <= off {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return nil
	}
	cand := dr.cols[lo-1]
	if off >= cand.colStart && off < cand.colEnd {
		return cand
	}
	return nil
}

func (dr *deltaVerifyingReader) maybePrefetchRowGroup(rgIdx int) error {
	dr.rgMu[rgIdx].Lock()
	defer dr.rgMu[rgIdx].Unlock()
	if dr.rgPrefetched[rgIdx] {
		return nil
	}
	dr.rgPrefetched[rgIdx] = true
	groupCols := dr.rgGroups[rgIdx]
	minStart := groupCols[0].colStart
	maxEnd := groupCols[0].colEnd
	for _, c := range groupCols[1:] {
		if c.colStart < minStart {
			minStart = c.colStart
		}
		if c.colEnd > maxEnd {
			maxEnd = c.colEnd
		}
	}
	span := maxEnd - minStart
	if span <= 0 || span > maxCoalescedRowGroupBytes {
		return nil
	}
	rgBuf := make([]byte, span)
	if err := dr.readUnderlyingRange(rgBuf, minStart); err != nil {
		return err
	}
	for _, c := range groupCols {
		c.mu.Lock()
		if c.verifiedPos == c.colStart {
			s := c.colStart - minStart
			e := c.colEnd - minStart
			slice := rgBuf[s:e:e]
			pages, vErr := verifyColumnChunkBytes(slice, c.rgIdx, c.colIdx, dr.requireCRC)
			if vErr != nil {
				c.stickyErr = vErr
				c.mu.Unlock()
				dr.recordIntegrityErr(vErr)
				return vErr
			}
			c.rawStart = c.colStart
			c.rawBuf = slice
			c.verifiedPos = c.colEnd
			c.pagesVerified = pages
		}
		c.mu.Unlock()
	}
	return nil
}

func (dr *deltaVerifyingReader) ReadAt(p []byte, off int64) (int, error) {
	dr.mu.Lock()
	enabled := dr.crcEnabled
	dr.mu.Unlock()

	if !enabled {
		n, err := dr.tr.ReadAt(p, off)
		if n > 0 && n <= maxFooterTailCacheBytes && (err == nil || errors.Is(err, io.EOF)) {
			dr.mu.Lock()
			dr.tailStart = off
			dr.tailBuf = append(dr.tailBuf[:0], p[:n]...)
			dr.mu.Unlock()
		}
		return n, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	total := 0
	for total < len(p) {
		curOff := off + int64(total)
		c := dr.findColContaining(curOff)
		if c == nil {
			// Outside any ColumnChunk (e.g. footer or inter-chunk padding): check tail cache first.
			dr.mu.Lock()
			tStart := dr.tailStart
			tBuf := dr.tailBuf
			dr.mu.Unlock()
			tEnd := tStart + int64(len(tBuf))
			remEnd := curOff + int64(len(p)-total)
			if len(tBuf) > 0 && curOff >= tStart && remEnd <= tEnd {
				n := copy(p[total:], tBuf[curOff-tStart:remEnd-tStart])
				total += n
				return total, nil
			}
			n, err := dr.tr.ReadAt(p[total:], curOff)
			total += n
			return total, err
		}
		if err := dr.maybePrefetchRowGroup(c.rgIdx); err != nil {
			return total, err
		}
		subLen := min(int64(len(p)-total), c.colEnd-curOff)
		n, err := c.readVerifiedAt(dr, p[total:total+int(subLen)], curOff)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (c *deltaColStream) ensureBufferedToLocked(dr *deltaVerifyingReader, targetEnd int64) error {
	if len(c.rawBuf) == 0 {
		c.rawStart = c.verifiedPos
	}
	curEnd := c.rawStart + int64(len(c.rawBuf))
	if targetEnd <= curEnd {
		return nil
	}
	need := targetEnd - curEnd
	fetchLen := min(c.colEnd-curEnd, max(need, minColumnStreamPrefetch))
	oldLen := len(c.rawBuf)
	newLen := oldLen + int(fetchLen)
	if cap(c.rawBuf) < newLen {
		grown := make([]byte, newLen, max(newLen, oldLen*2))
		copy(grown, c.rawBuf)
		c.rawBuf = grown
	} else {
		c.rawBuf = c.rawBuf[:newLen]
	}
	if err := dr.readUnderlyingRange(c.rawBuf[oldLen:newLen], curEnd); err != nil {
		c.rawBuf = c.rawBuf[:oldLen]
		return err
	}
	return nil
}

func (c *deltaColStream) verifyNextPageLocked(dr *deltaVerifyingReader) error {
	pos := c.verifiedPos
	rem := c.colEnd - pos
	if rem <= 0 {
		return nil
	}
	peek := min(int64(1024), rem)
	var parsed parsedParquetPageHeader
	for {
		if err := c.ensureBufferedToLocked(dr, pos+peek); err != nil {
			return err
		}
		hdrSlice := c.rawBuf[pos-c.rawStart : pos-c.rawStart+peek]
		var complete bool
		var pErr error
		parsed, complete, pErr = parseParquetPageHeader(hdrSlice)
		if pErr != nil {
			return pErr
		}
		if complete && parsed.headerLen > 0 {
			break
		}
		if peek >= rem || peek >= int64(maxParquetPageHeaderBytes) {
			return merr.WrapErrDataIntegrityMsg("oversized or truncated Parquet PageHeader at offset %d", pos)
		}
		peek = min(int64(maxParquetPageHeaderBytes), min(rem, peek*2))
	}

	if int64(parsed.headerLen) > rem {
		return merr.WrapErrDataIntegrityMsg("truncated Parquet PageHeader at rg=%d col=%d", c.rgIdx, c.colIdx)
	}
	payloadStart := pos + int64(parsed.headerLen)
	if parsed.compressedSize < 0 || int64(parsed.compressedSize) > c.colEnd-payloadStart {
		return merr.WrapErrDataIntegrityMsg("Parquet page payload exceeds column end at rg=%d col=%d", c.rgIdx, c.colIdx)
	}
	payloadEnd := payloadStart + int64(parsed.compressedSize)
	if !parsed.hasCRC {
		if dr.requireCRC {
			return merr.WrapErrDataIntegrityMsg("missing required Parquet PageHeader.crc at rg=%d col=%d", c.rgIdx, c.colIdx)
		}
		c.pagesVerified++
		c.verifiedPos = payloadEnd
		return nil
	}

	pageLen := payloadEnd - pos
	if pageLen <= maxBufferedPageBytes {
		if err := c.ensureBufferedToLocked(dr, payloadEnd); err != nil {
			return err
		}
		payload := c.rawBuf[payloadStart-c.rawStart : payloadEnd-c.rawStart]
		actual := int32(crc32.ChecksumIEEE(payload))
		if actual != parsed.crc {
			return merr.WrapErrDataIntegrityMsg(
				"Parquet page CRC mismatch at rg=%d col=%d (got=0x%08x, want=0x%08x)",
				c.rgIdx, c.colIdx, uint32(actual), uint32(parsed.crc),
			)
		}
		c.pagesVerified++
		c.verifiedPos = payloadEnd
		return nil
	}

	// Giant single page (> 2 MiB): verify CRC streaming without growing rawBuf unboundedly.
	h := crc32.NewIEEE()
	cur := payloadStart
	bufEnd := c.rawStart + int64(len(c.rawBuf))
	if cur < bufEnd {
		inBufEnd := min(payloadEnd, bufEnd)
		_, _ = h.Write(c.rawBuf[cur-c.rawStart : inBufEnd-c.rawStart])
		cur = inBufEnd
	}
	if cur < payloadEnd {
		scratch := make([]byte, min(maxCRCVerifyChunkBytes, payloadEnd-cur))
		for cur < payloadEnd {
			chunkLen := int(min(int64(len(scratch)), payloadEnd-cur))
			if err := dr.readUnderlyingRange(scratch[:chunkLen], cur); err != nil {
				return err
			}
			_, _ = h.Write(scratch[:chunkLen])
			cur += int64(chunkLen)
		}
	}
	actual := int32(h.Sum32())
	if actual != parsed.crc {
		return merr.WrapErrDataIntegrityMsg(
			"Parquet page CRC mismatch at rg=%d col=%d (got=0x%08x, want=0x%08x)",
			c.rgIdx, c.colIdx, uint32(actual), uint32(parsed.crc),
		)
	}
	if payloadEnd > bufEnd {
		c.rawBuf = c.rawBuf[:0]
		c.rawStart = payloadEnd
	}
	c.pagesVerified++
	c.verifiedPos = payloadEnd
	return nil
}

func (c *deltaColStream) readVerifiedAt(dr *deltaVerifyingReader, p []byte, off int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.stickyErr != nil {
		return 0, c.stickyErr
	}
	reqEnd := off + int64(len(p))
	if c.verifiedPos == c.colEnd && off >= c.rawStart && reqEnd <= c.rawStart+int64(len(c.rawBuf)) {
		return copy(p, c.rawBuf[off-c.rawStart:reqEnd-c.rawStart]), nil
	}
	if c.verifiedPos == c.colStart && c.colLen <= maxSingleColumnCacheBytes {
		colBuf := make([]byte, c.colLen)
		if err := dr.readUnderlyingRange(colBuf, c.colStart); err != nil {
			if errors.Is(err, merr.ErrDataIntegrity) {
				c.stickyErr = err
				dr.recordIntegrityErr(err)
			}
			return 0, err
		}
		pages, vErr := verifyColumnChunkBytes(colBuf, c.rgIdx, c.colIdx, dr.requireCRC)
		if vErr != nil {
			c.stickyErr = vErr
			dr.recordIntegrityErr(vErr)
			return 0, vErr
		}
		c.rawStart = c.colStart
		c.rawBuf = colBuf
		c.verifiedPos = c.colEnd
		c.pagesVerified = pages
		return copy(p, c.rawBuf[off-c.rawStart:reqEnd-c.rawStart]), nil
	}

	for c.verifiedPos < reqEnd {
		if err := c.verifyNextPageLocked(dr); err != nil {
			if errors.Is(err, merr.ErrDataIntegrity) {
				c.stickyErr = err
				dr.recordIntegrityErr(err)
			}
			return 0, err
		}
	}
	if off >= c.rawStart && reqEnd <= c.rawStart+int64(len(c.rawBuf)) {
		n := copy(p, c.rawBuf[off-c.rawStart:reqEnd-c.rawStart])
		consumed := int(off - c.rawStart)
		if consumed >= slidingWindowTrimThreshold && len(c.rawBuf) > int(maxSingleColumnCacheBytes) {
			copy(c.rawBuf, c.rawBuf[consumed:])
			c.rawBuf = c.rawBuf[:len(c.rawBuf)-consumed]
			c.rawStart += int64(consumed)
		}
		return n, nil
	}
	if err := dr.readUnderlyingRange(p, off); err != nil {
		if errors.Is(err, merr.ErrDataIntegrity) {
			c.stickyErr = err
			dr.recordIntegrityErr(err)
		}
		return 0, err
	}
	return len(p), nil
}

func (dr *deltaVerifyingReader) finishAndVerifyRemaining() error {
	if iErr := dr.integrityError(); iErr != nil {
		return iErr
	}
	for _, c := range dr.cols {
		c.mu.Lock()
		if c.stickyErr != nil {
			err := c.stickyErr
			c.mu.Unlock()
			return err
		}
		for c.verifiedPos < c.colEnd {
			if c.verifiedPos > c.rawStart && len(c.rawBuf) > 0 {
				drop := min(len(c.rawBuf), int(c.verifiedPos-c.rawStart))
				copy(c.rawBuf, c.rawBuf[drop:])
				c.rawBuf = c.rawBuf[:len(c.rawBuf)-drop]
				c.rawStart += int64(drop)
			}
			if err := c.verifyNextPageLocked(dr); err != nil {
				if errors.Is(err, merr.ErrDataIntegrity) {
					c.stickyErr = err
					dr.recordIntegrityErr(err)
				}
				c.mu.Unlock()
				return err
			}
		}
		if c.pagesVerified < 1 {
			err := merr.WrapErrDataIntegrityMsg("ColumnChunk verified 0 pages at rg=%d col=%d", c.rgIdx, c.colIdx)
			c.stickyErr = err
			dr.recordIntegrityErr(err)
			c.mu.Unlock()
			return err
		}
		c.rawBuf = nil
		c.mu.Unlock()
	}
	return nil
}
