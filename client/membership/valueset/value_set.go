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

// Package valueset builds the blob for
// membership_match(field, {blob}, type=value_set): an exact set of integers or
// strings. The format, MVS1, is described in
// docs/design-docs/design_docs/20261222-membership-value-set.md.
//
// The server checks a blob with its own code (pkg/v3/util/valueset), because
// this module does not depend on the server's.
package valueset

import (
	"encoding/binary"
	"slices"
	"unicode/utf8"

	"github.com/cockroachdb/errors"
)

const (
	// Magic starts every blob.
	Magic = "MVS1"
	// Version is the version of the format that this package writes.
	Version uint16 = 1
	// HeaderSize is the size of the header in bytes.
	HeaderSize = 32
	// MaxBodyBytes is the largest body, the part after the header, of a blob.
	MaxBodyBytes = 128 * 1024 * 1024

	typeInt64  uint16 = 1
	typeString uint16 = 2
)

// BuildSigned encodes integers, in any order and with any repeats.
func BuildSigned[T ~int | ~int8 | ~int16 | ~int32 | ~int64](members []T) ([]byte, error) {
	values := make([]int64, len(members))
	for i, member := range members {
		values[i] = int64(member)
	}
	slices.Sort(values)
	values = slices.Compact(values)

	blob, err := newBlob(typeInt64, len(values), len(values)*8)
	if err != nil {
		return nil, err
	}
	for i, value := range values {
		binary.LittleEndian.PutUint64(blob[HeaderSize+i*8:], uint64(value))
	}
	return blob, nil
}

// BuildString encodes strings, in any order and with any repeats. They must be
// valid UTF-8, like the values of a VARCHAR field.
func BuildString[T ~string](members []T) ([]byte, error) {
	for i, member := range members {
		if !utf8.ValidString(string(member)) {
			return nil, errors.Errorf("value set member %d is not valid UTF-8", i)
		}
	}
	values := slices.Clone(members)
	slices.Sort(values)
	values = slices.Compact(values)

	offsetsLen, dataLen := (len(values)+1)*4, 0
	for _, value := range values {
		dataLen += len(value)
		if offsetsLen+dataLen > MaxBodyBytes {
			break // newBlob refuses it, and the sum of all lengths can overflow a 32-bit int
		}
	}
	blob, err := newBlob(typeString, len(values), offsetsLen+dataLen)
	if err != nil {
		return nil, err
	}
	data, offsets := blob[HeaderSize:HeaderSize+dataLen], blob[HeaderSize+dataLen:]
	end := 0
	for i, value := range values {
		end += copy(data[end:], value)
		binary.LittleEndian.PutUint32(offsets[(i+1)*4:], uint32(end))
	}
	return blob, nil
}

func newBlob(valueType uint16, count, bodyLen int) ([]byte, error) {
	if bodyLen > MaxBodyBytes {
		return nil, errors.Errorf("value set needs at least %d bytes, more than the maximum of %d", bodyLen, MaxBodyBytes)
	}
	blob := make([]byte, HeaderSize+bodyLen)
	copy(blob, Magic)
	binary.LittleEndian.PutUint16(blob[4:], Version)
	binary.LittleEndian.PutUint16(blob[6:], valueType)
	binary.LittleEndian.PutUint64(blob[8:], uint64(count))
	binary.LittleEndian.PutUint64(blob[16:], uint64(bodyLen))
	return blob, nil
}
