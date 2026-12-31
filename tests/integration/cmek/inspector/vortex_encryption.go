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

package inspector

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"fmt"
	"runtime"
	"strings"

	"github.com/cockroachdb/errors"
	flatbuffers "github.com/google/flatbuffers/go"
)

const vortexEncryptionOverhead = 12 + 16 // GCM nonce and tag

// VortexEnvelope borrows the same object bytes for all key modes.
// It authenticates encoded segments without implementing the array codecs.
// The wire format is zilliztech/vortex@074b7ab, vortex-file's footer.fbs
// and encryption/cipher.rs. This fixture expects a single AES_GCM_V1 key.
type VortexEnvelope struct {
	EDEK     string
	contents []byte
	fileID   []byte
	metadata [4][]byte // dtype, layout, statistics, footer
}

// FlatBuffers Go accessors can panic on out-of-bounds input. Reject truncated
// files as invalid without logging file contents or swallowing unrelated panics.
func rejectInvalidVortex(err *error) {
	if cause := recover(); cause != nil {
		if _, ok := cause.(runtime.Error); !ok {
			panic(cause)
		}
		*err = errors.New("malformed Vortex FlatBuffer")
	}
}

func vortexTable(parent flatbuffers.Table, slot flatbuffers.VOffsetT) (flatbuffers.Table, bool) {
	off := parent.Offset(slot)
	if off == 0 {
		return flatbuffers.Table{}, false
	}
	return flatbuffers.Table{Bytes: parent.Bytes, Pos: parent.Indirect(parent.Pos + flatbuffers.UOffsetT(off))}, true
}

func vortexBytes(t flatbuffers.Table, slot flatbuffers.VOffsetT) []byte {
	off := t.Offset(slot)
	if off == 0 {
		return nil
	}
	return t.ByteVector(t.Pos + flatbuffers.UOffsetT(off))
}

func vortexSegment(raw []byte, start uint64, length uint32) ([]byte, error) {
	if start > uint64(len(raw)) || uint64(length) > uint64(len(raw))-start || length == 0 {
		return nil, errors.New("invalid Vortex segment bounds")
	}
	return raw[start : start+uint64(length)], nil
}

// InspectVortex checks the postscript of a file written by this fixture.
// A plaintext snapshot (ezID == 0) must have no encryption specs. Otherwise
// the caller must also authenticate the file with the returned EDEK.
func InspectVortex(raw []byte, ezID, collectionID int64) (_ *VortexEnvelope, err error) {
	defer rejectInvalidVortex(&err)
	if len(raw) < 8 || string(raw[len(raw)-4:]) != "VTXF" {
		return nil, errors.New("missing Vortex EOF marker")
	}
	eof := raw[len(raw)-8:]
	size := int(binary.LittleEndian.Uint16(eof[2:]))
	if binary.LittleEndian.Uint16(eof) != 1 || size < 4 || size > len(raw)-8 {
		return nil, errors.New("invalid Vortex version or postscript length")
	}
	ps := raw[len(raw)-8-size : len(raw)-8]
	root := flatbuffers.Table{Bytes: ps, Pos: flatbuffers.GetUOffsetT(ps)}
	envelope := &VortexEnvelope{contents: raw[:len(raw)-8-size]}
	prefix := fmt.Sprintf("%d_%d_", ezID, collectionID)
	for i, slot := range []flatbuffers.VOffsetT{4, 6, 8, 10} {
		segment, ok := vortexTable(root, slot)
		if !ok {
			if i == 0 || i == 2 {
				continue
			}
			return nil, errors.New("missing Vortex layout or footer")
		}
		envelope.metadata[i], err = vortexSegment(envelope.contents, segment.GetUint64Slot(4, 0), segment.GetUint32Slot(6, 0))
		if err != nil {
			return nil, err
		}
		spec, ok := vortexTable(segment, 12)
		if ezID == 0 {
			if ok {
				return nil, errors.New("unexpected encryption spec in plaintext Vortex file")
			}
			continue
		}
		if !ok {
			return nil, errors.New("plaintext Vortex metadata segment: no encryption spec")
		}
		if len(envelope.metadata[i]) < vortexEncryptionOverhead {
			return nil, errors.New("truncated Vortex metadata")
		}
		if spec.GetByteSlot(4, 0) != 1 || spec.GetBoolSlot(10, false) {
			return nil, errors.New("expected Vortex AES_GCM_V1 without an external AAD prefix")
		}
		edek, found := strings.CutPrefix(string(vortexBytes(spec, 6)), prefix)
		fileID := vortexBytes(spec, 8)
		if !found || edek == "" || len(fileID) != 16 {
			return nil, errors.New("invalid Vortex key metadata or file identity")
		}
		if envelope.EDEK != "" && (envelope.EDEK != edek || !bytes.Equal(envelope.fileID, fileID)) {
			return nil, errors.New("inconsistent Vortex encryption specs")
		}
		envelope.EDEK, envelope.fileID = edek, fileID
	}
	return envelope, nil
}

// Authenticate checks the protected footer and all data segments it lists.
// Vortex stores ciphertext || nonce || tag. Go GCM takes the nonce separately.
func (v *VortexEnvelope) Authenticate(key []byte) (err error) {
	if v.EDEK == "" {
		return errors.New("no encryption metadata on plaintext Vortex file")
	}
	if len(key) == 0 {
		return errors.New("missing Vortex decryption key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return err
	}
	open := func(raw, role []byte) ([]byte, error) {
		// Empty AAD prefix (u32 length), file identity, then role-specific bytes.
		aad := append(make([]byte, 4), v.fileID...)
		aad = append(aad, role...)
		tag := len(raw) - gcm.Overhead()
		nonce := tag - gcm.NonceSize()
		ciphertext := append(bytes.Clone(raw[:nonce]), raw[tag:]...)
		return gcm.Open(nil, raw[nonce:tag], ciphertext, aad)
	}
	var footer []byte
	for i, segment := range v.metadata {
		if segment == nil {
			continue
		}
		role := []byte{byte(i + 1)}
		if i == 3 {
			// Bind the presence of dtype/statistics and zero user metadata.
			role = append(role, make([]byte, 9)...)
			if v.metadata[0] != nil {
				role[1] |= 1
			}
			if v.metadata[2] != nil {
				role[1] |= 2
			}
		}
		plaintext, err := open(segment, role)
		if err != nil {
			return errors.Wrap(err, "Vortex metadata authentication failed")
		}
		if i == 3 {
			footer = plaintext
		}
	}
	return v.authenticateData(footer, open)
}

func (v *VortexEnvelope) authenticateData(footer []byte, open func([]byte, []byte) ([]byte, error)) (err error) {
	defer rejectInvalidVortex(&err)
	table := flatbuffers.Table{Bytes: footer, Pos: flatbuffers.GetUOffsetT(footer)}
	specs := flatbuffers.UOffsetT(table.Offset(8))
	if specs == 0 || table.VectorLen(specs) == 0 {
		return errors.New("Vortex footer has no data segments")
	}
	count, start := table.VectorLen(specs), int(table.Vector(specs))
	// SegmentSpec is a fixed-width 16-byte FlatBuffers struct.
	if start < 0 || count < 0 || start > len(footer) || count > (len(footer)-start)/16 {
		return errors.New("invalid Vortex segment table")
	}
	for i := 0; i < count; i++ {
		entry := footer[start+i*16:]
		segment, err := vortexSegment(v.contents, binary.LittleEndian.Uint64(entry), binary.LittleEndian.Uint32(entry[8:]))
		if err != nil {
			return err
		}
		if len(segment) < vortexEncryptionOverhead {
			return errors.New("truncated Vortex data segment")
		}
		role := binary.LittleEndian.AppendUint32([]byte{0}, uint32(i))
		if _, err = open(segment, role); err != nil {
			return errors.Wrapf(err, "Vortex data segment %d authentication failed", i)
		}
	}
	return nil
}
