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
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"fmt"
	"runtime"
	"strings"

	flatbuffers "github.com/google/flatbuffers/go"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Vortex 074b7ab, vortex-flatbuffers/flatbuffers/vortex-file/footer.fbs.
// The same single-key AES_GCM_V1 format backs both column groups and TEXT LOBs.
type vortexKeySpec struct {
	metadata string
	fileID   [16]byte
}

type vortexPostscript struct {
	key      vortexKeySpec
	segments [4][]byte // optional DType, Layout, optional Statistics, Footer
	dataEnd  uint64
}

// InspectEncryptedVortex validates the cleartext postscript and key identity.
// ReadEncryptedVortex then authenticates the file with the fixture-derived key.
func InspectEncryptedVortex(raw []byte, expectedEZID, expectedCollectionID int64) (string, error) {
	ps, err := parseVortexPostscript(raw)
	if err != nil {
		return "", err
	}
	edek, ok := strings.CutPrefix(ps.key.metadata, fmt.Sprintf("%d_%d_", expectedEZID, expectedCollectionID))
	if !ok || edek == "" {
		return "", merr.WrapErrDataIntegrityMsg("invalid Vortex key metadata for EZ %d collection %d", expectedEZID, expectedCollectionID)
	}
	return edek, nil
}

// The Go FlatBuffers accessors panic on out-of-bounds offsets. Restrict
// recovery to decoding on-disk FlatBuffers, outside decryption.
func catchVortexBounds(err *error) {
	if failure := recover(); failure != nil {
		cause, ok := failure.(runtime.Error)
		if !ok || !strings.Contains(cause.Error(), "out of range") {
			panic(failure)
		}
		*err = merr.WrapErrDataIntegrity(cause, "malformed Vortex FlatBuffer")
	}
}

func vortexTable(buf []byte, offset flatbuffers.UOffsetT) flatbuffers.Table {
	return flatbuffers.Table{Bytes: buf[:len(buf):len(buf)], Pos: flatbuffers.GetIndirectOffset(buf, offset)}
}

func vortexBytes(table flatbuffers.Table, slot flatbuffers.VOffsetT) []byte {
	offset := table.Offset(slot)
	if offset == 0 {
		return nil
	}
	return table.ByteVector(table.Pos + flatbuffers.UOffsetT(offset))
}

func readVortexKey(spec flatbuffers.Table) (vortexKeySpec, error) {
	// EncryptionSpec requires AES-GCM, opaque key metadata, a per-file
	// identifier and no application-defined AAD prefix for Milvus files.
	if spec.GetByteSlot(4, 0) != 1 || spec.GetByteSlot(10, 0) != 0 {
		return vortexKeySpec{}, merr.WrapErrDataIntegrityMsg("expected Vortex AES_GCM_V1 encryption spec")
	}
	metadata, fileID := vortexBytes(spec, 6), vortexBytes(spec, 8)
	if len(metadata) == 0 || len(fileID) != 16 {
		return vortexKeySpec{}, merr.WrapErrDataIntegrityMsg("invalid Vortex key metadata or file ID")
	}
	return vortexKeySpec{string(metadata), [16]byte(fileID)}, nil
}

func parseVortexPostscript(raw []byte) (ps vortexPostscript, err error) {
	if len(raw) < 12 || string(raw[:4]) != "VTXF" || string(raw[len(raw)-4:]) != "VTXF" {
		return ps, merr.WrapErrDataIntegrityMsg("invalid Vortex magic")
	}
	eof := len(raw) - 8
	size := int(binary.LittleEndian.Uint16(raw[eof+2:]))
	start := eof - size
	// Both Vortex writer strategies use file version 1 in the EOF marker.
	if binary.LittleEndian.Uint16(raw[eof:]) != 1 || size < 4 || size > 65527 || start < 4 {
		return ps, merr.WrapErrDataIntegrityMsg("invalid Vortex version or postscript size")
	}
	defer catchVortexBounds(&err)
	root := vortexTable(raw[start:eof], 0)
	previousEnd := uint64(4)
	for i := range ps.segments {
		slot := root.Offset(flatbuffers.VOffsetT(4 + 2*i))
		if slot == 0 {
			if i == 0 || i == 2 { // DType and Statistics are optional.
				continue
			}
			return ps, merr.WrapErrDataIntegrityMsg("missing Vortex postscript segment %d", i)
		}
		segment := vortexTable(root.Bytes, root.Pos+flatbuffers.UOffsetT(slot))
		offset, length := segment.GetUint64Slot(4, 0), uint64(segment.GetUint32Slot(6, 0))
		const gcmTrailer = 12 + 16 // nonce + tag
		if offset < previousEnd || offset > uint64(start) || length <= gcmTrailer || length > uint64(start)-offset {
			return ps, merr.WrapErrDataIntegrityMsg("invalid Vortex postscript segment %d range", i)
		}
		enc := segment.Offset(12)
		if enc == 0 {
			return ps, merr.WrapErrDataIntegrityMsg("unencrypted Vortex postscript segment %d", i)
		}
		key, err := readVortexKey(vortexTable(root.Bytes, segment.Pos+flatbuffers.UOffsetT(enc)))
		if err != nil {
			return ps, err
		}
		if ps.dataEnd == 0 {
			ps.key, ps.dataEnd = key, offset
		} else if key != ps.key {
			return ps, merr.WrapErrDataIntegrityMsg("inconsistent Vortex encryption specs")
		}
		previousEnd = offset + length
		ps.segments[i] = raw[offset:previousEnd]
	}
	return ps, nil
}

// ReadEncryptedVortex authenticates every metadata and data segment and returns
// the encrypted root Layout's row count. Milvus itself decodes the column values.
func ReadEncryptedVortex(raw, key []byte) (int64, error) {
	ps, err := parseVortexPostscript(raw)
	if err != nil {
		return 0, err
	}
	if len(key) == 0 {
		return 0, merr.WrapErrServiceInternalMsg("missing Vortex decryption key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return 0, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return 0, err
	}
	// vortex-file/src/encryption/cipher.rs binds each segment to the file
	// and its role. The four leading bytes encode an empty AAD prefix.
	prefix := append(make([]byte, 4, 30), ps.key.fileID[:]...)
	var binding [9]byte // DType/Statistics presence, followed by a zero uint64
	for i, segment := range ps.segments {
		if segment == nil {
			continue
		}
		aad := append(prefix, byte(i+1))
		switch i {
		case 0:
			binding[0] |= 1
		case 2:
			binding[0] |= 2
		case 3:
			aad = append(aad, binding[:]...)
		}
		ps.segments[i], err = openVortexSegment(gcm, segment, aad)
		if err != nil {
			return 0, err
		}
	}
	rows, specs, err := ps.dataSegments()
	if err != nil {
		return 0, err
	}
	// As in vortex-file/src/footer/mod.rs, segments are ordered and disjoint.
	// Each 16-byte SegmentSpec has a uint64 offset and uint32 stored length.
	previousEnd := uint64(4)
	for id := range len(specs) / 16 {
		spec := specs[id*16:]
		offset := binary.LittleEndian.Uint64(spec)
		length := uint64(binary.LittleEndian.Uint32(spec[8:]))
		if offset < previousEnd || offset > ps.dataEnd || length > ps.dataEnd-offset {
			return 0, merr.WrapErrDataIntegrityMsg("invalid Vortex data segment %d range", id)
		}
		previousEnd = offset + length
		aad := binary.LittleEndian.AppendUint32(append(prefix, 0), uint32(id))
		if _, err := openVortexSegment(gcm, raw[offset:previousEnd], aad); err != nil {
			return 0, err
		}
	}
	return rows, nil
}

func openVortexSegment(gcm cipher.AEAD, segment, aad []byte) ([]byte, error) {
	// Vortex stores ciphertext || nonce || tag, including the nonce and tag
	// for an empty plaintext. Keep the source immutable across key modes.
	n := len(segment) - gcm.NonceSize() - gcm.Overhead()
	if n < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("truncated Vortex encrypted segment")
	}
	sealed := make([]byte, n+gcm.Overhead())
	copy(sealed, segment[:n])
	copy(sealed[n:], segment[n+gcm.NonceSize():])
	return gcm.Open(sealed[:0], segment[n:n+gcm.NonceSize()], sealed, aad)
}

func (ps *vortexPostscript) dataSegments() (rows int64, specs []byte, err error) {
	defer catchVortexBounds(&err)
	layout, footer := vortexTable(ps.segments[1], 0), vortexTable(ps.segments[3], 0)
	keys := flatbuffers.UOffsetT(footer.Offset(12))
	if keys == 0 || footer.VectorLen(keys) != 1 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("expected one encrypted Vortex footer key")
	}
	key, err := readVortexKey(vortexTable(footer.Bytes, footer.Vector(keys)))
	if err != nil {
		return 0, nil, err
	}
	if key != ps.key {
		return 0, nil, merr.WrapErrDataIntegrityMsg("Vortex footer and postscript keys differ")
	}
	// Layout.encoding is an index into Footer.layout_specs.
	encoding := layout.GetUint16Slot(4, 0)
	layouts := flatbuffers.UOffsetT(footer.Offset(6))
	if layouts == 0 || int(encoding) >= footer.VectorLen(layouts) {
		return 0, nil, merr.WrapErrDataIntegrityMsg("invalid Vortex layout encoding")
	}
	root := vortexTable(footer.Bytes, footer.Vector(layouts)+4*flatbuffers.UOffsetT(encoding))
	if string(vortexBytes(root, 4)) != "vortex.encrypted" {
		return 0, nil, merr.WrapErrDataIntegrityMsg("expected encrypted Vortex root layout")
	}
	rows = int64(layout.GetUint64Slot(6, 0))
	segments := flatbuffers.UOffsetT(footer.Offset(8))
	if rows <= 0 || segments == 0 || footer.VectorLen(segments) == 0 {
		return 0, nil, merr.WrapErrDataIntegrityMsg("empty Vortex layout or segment map")
	}
	start := int(footer.Vector(segments))
	return rows, footer.Bytes[start : start+16*footer.VectorLen(segments)], nil
}
