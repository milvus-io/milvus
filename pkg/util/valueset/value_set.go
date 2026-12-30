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

// Package valueset encodes an exact set of int64 or string values into the MVS1
// envelope carried by planpb.ValueSetExpr. It replaces the per-value
// GenericValue messages of a large IN list with one contiguous buffer.
//
// The server builds sets with this package. Clients build them with their SDK
// and pass them to membership_match; Parse checks those before they enter a
// plan. segcore decodes both (internal/core/src/common/ValueSet.cpp).
package valueset

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"unicode/utf8"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// MVS1 layout, all integers little-endian:
//
//	offset  size  field
//	0       4     magic "MVS1"
//	4       2     version
//	6       2     value type
//	8       8     value count
//	16      8     body length
//	24      8     reserved, must be 0
//	32      -     body
//
// The int64 body is count 8-byte values. The string body is the concatenated
// value bytes followed by count+1 uint32 offsets into them. Strings are valid
// UTF-8. Values are strictly ascending (strings bytewise), which makes them
// distinct and lets a sorted index be walked in step with them.
const (
	Magic             = "MVS1"
	Version    uint16 = 1
	HeaderSize        = 32
	// MaxBodyBytes is the largest body a set may have.
	MaxBodyBytes = 128 * 1024 * 1024

	int64Size  = 8
	offsetSize = 4
)

// ValueType is the type of every value in one set.
type ValueType uint16

const (
	Int64  ValueType = 1
	String ValueType = 2
)

func (t ValueType) String() string {
	switch t {
	case Int64:
		return "int64"
	case String:
		return "string"
	default:
		return fmt.Sprintf("ValueType(%d)", uint16(t))
	}
}

// Set is one encoded set. Only Parse, the builders and Empty make sets, so its
// type cannot disagree with its blob. The zero Set is no set: its type is 0.
type Set struct {
	blob []byte
}

// Empty returns the set of the given type, Int64 or String, that has no values.
func Empty(valueType ValueType) Set {
	size := HeaderSize
	if valueType == String {
		size += offsetSize // n values have n+1 offsets
	}
	return seal(make([]byte, size), valueType, 0)
}

// Blob returns the encoded set, which must not be changed.
func (s Set) Blob() []byte {
	return s.blob
}

// Type returns the type of the values, or 0 for the zero Set.
func (s Set) Type() ValueType {
	if len(s.blob) == 0 {
		return 0
	}
	return ValueType(binary.LittleEndian.Uint16(s.blob[6:]))
}

// Len returns the number of values.
func (s Set) Len() int {
	if len(s.blob) == 0 {
		return 0
	}
	return int(binary.LittleEndian.Uint64(s.blob[8:]))
}

// Parse checks a set that a client has built, down to every single value. The
// returned Set shares the blob. Errors do not contain values.
func Parse(blob []byte) (Set, error) {
	if len(blob) < HeaderSize {
		return Set{}, invalid("has %d bytes, fewer than its header", len(blob))
	}
	if string(blob[:4]) != Magic {
		return Set{}, invalid("does not start with %q", Magic)
	}
	if version := binary.LittleEndian.Uint16(blob[4:]); version != Version {
		return Set{}, invalid("has version %d, expected %d", version, Version)
	}
	body := blob[HeaderSize:]
	if declared := binary.LittleEndian.Uint64(blob[16:]); declared != uint64(len(body)) {
		return Set{}, invalid("declares a body of %d bytes but has %d", declared, len(body))
	}
	if len(body) > MaxBodyBytes {
		return Set{}, errTooLarge(MaxBodyBytes)
	}
	if binary.LittleEndian.Uint64(blob[24:]) != 0 {
		return Set{}, invalid("has a reserved field that is not 0")
	}
	valueType := ValueType(binary.LittleEndian.Uint16(blob[6:]))
	count := binary.LittleEndian.Uint64(blob[8:])
	var err error
	switch valueType {
	case Int64:
		err = checkInt64Body(body, count)
	case String:
		err = checkStringBody(body, count)
	default:
		err = invalid("has unknown value type %d", uint16(valueType))
	}
	if err != nil {
		return Set{}, err
	}
	return Set{blob: blob}, nil
}

func checkInt64Body(body []byte, count uint64) error {
	if len(body)%int64Size != 0 || count != uint64(len(body)/int64Size) {
		return invalid("declares %d values, which does not fit its body of %d bytes", count, len(body))
	}
	for i := int64Size; i < len(body); i += int64Size {
		last := int64(binary.LittleEndian.Uint64(body[i-int64Size:]))
		if last >= int64(binary.LittleEndian.Uint64(body[i:])) {
			return invalid("is not strictly ascending at value %d", i/int64Size)
		}
	}
	return nil
}

func checkStringBody(body []byte, count uint64) error {
	// count+1 offsets follow the value bytes. count is untrusted, so divide: the
	// product could wrap.
	if len(body) < offsetSize || count > uint64(len(body)/offsetSize-1) {
		return invalid("declares %d values, which does not fit its body of %d bytes", count, len(body))
	}
	n := int(count)
	data, offsets := body[:len(body)-(n+1)*offsetSize], body[len(body)-(n+1)*offsetSize:]
	begin := 0
	if binary.LittleEndian.Uint32(offsets) != 0 {
		return invalid("has a first offset that is not 0")
	}
	// If the text as a whole is valid, a value is valid unless it ends inside a
	// character. For ASCII that is much faster to check than value by value.
	validText := utf8.Valid(data)
	var last []byte
	for i := 0; i < n; i++ {
		end := int(binary.LittleEndian.Uint32(offsets[(i+1)*offsetSize:]))
		if end < begin || end > len(data) {
			return invalid("has a wrong offset at the end of value %d", i)
		}
		value := data[begin:end]
		validValue := end == len(data) || utf8.RuneStart(data[end])
		if !validText {
			validValue = utf8.Valid(value)
		}
		if !validValue {
			return invalid("is not valid UTF-8 at value %d", i)
		}
		if i > 0 && bytes.Compare(last, value) >= 0 {
			return invalid("is not strictly ascending at value %d", i)
		}
		last, begin = value, end
	}
	if begin != len(data) {
		return invalid("has %d bytes that belong to no value", len(data)-begin)
	}
	return nil
}

func invalid(format string, args ...any) error {
	return merr.WrapErrParameterInvalidMsg("value set "+format, args...)
}

// seal fills in the header that the builder left room for.
func seal(blob []byte, valueType ValueType, count int) Set {
	if cap(blob) > 2*len(blob) {
		blob = slices.Clone(blob) // dropping repeats has left most of the buffer unused
	}
	copy(blob, Magic)
	binary.LittleEndian.PutUint16(blob[4:], Version)
	binary.LittleEndian.PutUint16(blob[6:], uint16(valueType))
	binary.LittleEndian.PutUint64(blob[8:], uint64(count))
	binary.LittleEndian.PutUint64(blob[16:], uint64(len(blob)-HeaderSize))
	binary.LittleEndian.PutUint64(blob[24:], 0)
	return Set{blob: blob}
}

func errTooLarge(maxBodyBytes int) error {
	return merr.WrapErrParameterTooLarge(fmt.Sprintf("value set exceeds %d bytes", maxBodyBytes))
}

// Int64Builder accumulates int64 values directly in their encoded form.
//
// The size limit applies to the distinct values. Repeats of the previous value are
// dropped at once. Others can only be found by sorting, which the builder does
// when unordered input takes up twice the limit. Meanwhile it needs four to eight
// times the limit. Once the limit is exceeded, every call returns the error.
type Int64Builder struct {
	blob         []byte
	maxBodyBytes int
	last         int64
	unordered    bool
	err          error
}

// NewInt64Builder returns a builder that holds up to maxBodyBytes of values,
// and never more than MaxBodyBytes.
func NewInt64Builder(maxBodyBytes int) *Int64Builder {
	return &Int64Builder{
		blob:         make([]byte, HeaderSize),
		maxBodyBytes: min(maxBodyBytes, MaxBodyBytes),
	}
}

// Len returns the number of values held.
func (b *Int64Builder) Len() int {
	return b.bodyBytes() / int64Size
}

func (b *Int64Builder) bodyBytes() int {
	return len(b.blob) - HeaderSize
}

// Add appends one value.
func (b *Int64Builder) Add(value int64) error {
	if b.unordered && b.bodyBytes()+int64Size > 2*b.maxBodyBytes {
		b.compact()
	}
	if b.err != nil {
		return b.err
	}
	if b.Len() > 0 {
		if value == b.last {
			return nil
		}
		b.unordered = b.unordered || value < b.last
	}
	if !b.unordered && b.bodyBytes()+int64Size > b.maxBodyBytes {
		b.err = errTooLarge(b.maxBodyBytes)
		return b.err
	}
	b.last = value
	b.blob = binary.LittleEndian.AppendUint64(b.blob, uint64(value))
	return nil
}

// Finish returns the encoded set. The builder must not be used afterwards.
func (b *Int64Builder) Finish() (Set, error) {
	if b.unordered {
		b.compact()
	}
	if b.err != nil {
		return Set{}, b.err
	}
	return seal(b.blob, Int64, b.Len()), nil
}

// compact sorts the values and drops repeats.
func (b *Int64Builder) compact() {
	values := make([]int64, b.Len())
	for i := range values {
		values[i] = int64(binary.LittleEndian.Uint64(b.blob[HeaderSize+i*int64Size:]))
	}
	slices.Sort(values)
	values = slices.Compact(values)
	b.blob = b.blob[:HeaderSize]
	for _, value := range values {
		b.blob = binary.LittleEndian.AppendUint64(b.blob, uint64(value))
	}
	b.last, b.unordered = values[len(values)-1], false
	if b.bodyBytes() > b.maxBodyBytes {
		b.err = errTooLarge(b.maxBodyBytes)
	}
}

// StringBuilder accumulates strings directly in their encoded form, so the
// caller does not have to keep the values it has added. It treats repeats and the
// size limit like Int64Builder.
type StringBuilder struct {
	blob         []byte
	offsets      []uint32
	maxBodyBytes int
	unordered    bool
	err          error
}

// NewStringBuilder returns a builder that holds up to maxBodyBytes of values
// and offsets, and never more than MaxBodyBytes.
func NewStringBuilder(maxBodyBytes int) *StringBuilder {
	return &StringBuilder{
		blob:         make([]byte, HeaderSize),
		offsets:      []uint32{0},
		maxBodyBytes: min(maxBodyBytes, MaxBodyBytes),
	}
}

// Len returns the number of values held.
func (b *StringBuilder) Len() int {
	return len(b.offsets) - 1
}

func (b *StringBuilder) bodyBytes() int {
	return len(b.blob) - HeaderSize + len(b.offsets)*offsetSize
}

func (b *StringBuilder) at(i int) []byte {
	return b.blob[HeaderSize+int(b.offsets[i]) : HeaderSize+int(b.offsets[i+1])]
}

// Add appends one value, which must be valid UTF-8.
func (b *StringBuilder) Add(value string) error {
	if !utf8.ValidString(value) {
		return merr.WrapErrServiceInternalMsg("a value set cannot hold a string that is not valid UTF-8")
	}
	size := len(value) + offsetSize
	if b.unordered && b.bodyBytes()+size > 2*b.maxBodyBytes {
		b.compact()
	}
	if b.err != nil {
		return b.err
	}
	if n := b.Len(); n > 0 {
		last := b.at(n - 1)
		if value == string(last) {
			return nil
		}
		b.unordered = b.unordered || value < string(last)
	}
	// A value that does not fit alone, with the two offsets of its set, never fits.
	if size+offsetSize > b.maxBodyBytes || !b.unordered && b.bodyBytes()+size > b.maxBodyBytes {
		b.err = errTooLarge(b.maxBodyBytes)
		return b.err
	}
	b.blob = append(b.blob, value...)
	b.offsets = append(b.offsets, uint32(len(b.blob)-HeaderSize))
	return nil
}

// Finish returns the encoded set. The builder must not be used afterwards.
func (b *StringBuilder) Finish() (Set, error) {
	if b.unordered {
		b.compact()
	}
	if b.err != nil {
		return Set{}, b.err
	}
	count := b.Len()
	b.blob = slices.Grow(b.blob, len(b.offsets)*offsetSize)
	for _, offset := range b.offsets {
		b.blob = binary.LittleEndian.AppendUint32(b.blob, offset)
	}
	return seal(b.blob, String, count), nil
}

// compact sorts the values and drops repeats.
func (b *StringBuilder) compact() {
	order := make([]uint32, b.Len())
	for i := range order {
		order[i] = uint32(i)
	}
	sort.Slice(order, func(i, j int) bool {
		return string(b.at(int(order[i]))) < string(b.at(int(order[j])))
	})
	blob := make([]byte, HeaderSize, len(b.blob)+len(b.offsets)*offsetSize)
	offsets := make([]uint32, 1, len(b.offsets))
	for i, index := range order {
		value := b.at(int(index))
		if i > 0 && string(value) == string(b.at(int(order[i-1]))) {
			continue
		}
		blob = append(blob, value...)
		offsets = append(offsets, uint32(len(blob)-HeaderSize))
	}
	b.blob, b.offsets, b.unordered = blob, offsets, false
	if b.bodyBytes() > b.maxBodyBytes {
		b.err = errTooLarge(b.maxBodyBytes)
	}
}
