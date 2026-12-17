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

package frame

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"strings"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

// searchIteratorCursorVersion prefixes the opaque cursor token returned to the
// SDK for SearchIterator v2. The token encodes the last returned (bound, pk[,
// element_index]) so the next page resumes exactly after it; the SDK echoes it
// verbatim.
const (
	searchIteratorCursorVersion = "c1"
	cursorFlagHasPK             = 1 << 0
	cursorFlagHasElemIdx        = 1 << 1
)

// EncodeSearchIterCursor packs (last_bound, pk_type, pk_bytes, elem_idx) into
// the opaque cursor token: 4-byte little-endian float bound, 1-byte flags
// (hasPK / hasElemIdx), 1-byte pk type, optional 4-byte little-endian element
// index, and optional pk bytes (INT64 -> 8-byte big-endian; VARCHAR/String ->
// raw bytes).
func EncodeSearchIterCursor(bound float32, pkType schemapb.DataType, hasPK bool, pkBytes []byte, elemIdx *int32) string {
	extra := len(pkBytes)
	if elemIdx != nil {
		extra += 4
	}
	buf := make([]byte, 6, 6+extra)
	binary.LittleEndian.PutUint32(buf, math.Float32bits(bound))
	var flags byte
	if hasPK {
		flags |= cursorFlagHasPK
	}
	if elemIdx != nil {
		flags |= cursorFlagHasElemIdx
	}
	buf[4] = flags
	buf[5] = byte(pkType)
	if elemIdx != nil {
		var elemBuf [4]byte
		binary.LittleEndian.PutUint32(elemBuf[:], uint32(*elemIdx))
		buf = append(buf, elemBuf[:]...)
	}
	if hasPK {
		buf = append(buf, pkBytes...)
	}
	return searchIteratorCursorVersion + ":" + base64.RawStdEncoding.EncodeToString(buf)
}

// DecodeSearchIterCursor parses an opaque cursor returned in
// SearchIteratorV2Results.Cursor and echoed via SearchIterCursorKey.
// Returns ok=false for malformed input.
func DecodeSearchIterCursor(cursor string) (bound float32, pkType schemapb.DataType, hasPK bool, pkBytes []byte, elemIdx *int32, ok bool) {
	prefix := searchIteratorCursorVersion + ":"
	if !strings.HasPrefix(cursor, prefix) {
		return 0, 0, false, nil, nil, false
	}
	raw, err := base64.RawStdEncoding.DecodeString(strings.TrimPrefix(cursor, prefix))
	if err != nil || len(raw) < 6 {
		return 0, 0, false, nil, nil, false
	}
	bound = math.Float32frombits(binary.LittleEndian.Uint32(raw[:4]))
	flags := raw[4]
	if flags&^(cursorFlagHasPK|cursorFlagHasElemIdx) != 0 {
		return 0, 0, false, nil, nil, false
	}
	pkType = schemapb.DataType(raw[5])
	pos := 6
	if flags&cursorFlagHasElemIdx != 0 {
		if len(raw) < pos+4 {
			return 0, 0, false, nil, nil, false
		}
		v := int32(binary.LittleEndian.Uint32(raw[pos : pos+4]))
		elemIdx = &v
		pos += 4
	}
	if flags&cursorFlagHasPK != 0 {
		hasPK = true
		pkBytes = raw[pos:]
	} else if pos != len(raw) {
		return 0, 0, false, nil, nil, false
	}
	return bound, pkType, hasPK, pkBytes, elemIdx, true
}

// Int64ToBigEndianBytes encodes an int64 as 8-byte big-endian, matching the
// core-side continuation-pk encoding.
func Int64ToBigEndianBytes(v int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(v))
	return buf
}

// LastPageCursorState returns the primary key (and optional element index for
// element-level searches) of the last item of the page in the wire encoding
// expected by the continuation cursor. Returns hasPK=false for an empty page.
func LastPageCursorState(results *schemapb.SearchResultData) (hasPK bool, pkBytes []byte, elemIdx *int32) {
	if results == nil || results.Ids == nil {
		return false, nil, nil
	}
	idCount := 0
	if intId := results.Ids.GetIntId(); intId != nil {
		data := intId.GetData()
		if len(data) == 0 {
			return false, nil, nil
		}
		idCount = len(data)
		pkBytes = Int64ToBigEndianBytes(data[idCount-1])
		hasPK = true
	} else if strId := results.Ids.GetStrId(); strId != nil {
		data := strId.GetData()
		if len(data) == 0 {
			return false, nil, nil
		}
		idCount = len(data)
		pkBytes = []byte(data[idCount-1])
		hasPK = true
	}
	if !hasPK {
		return false, nil, nil
	}
	if results.ElementIndices != nil {
		elems := results.ElementIndices.GetData()
		if len(elems) == idCount {
			v := int32(elems[idCount-1])
			elemIdx = &v
		}
	}
	return true, pkBytes, elemIdx
}
