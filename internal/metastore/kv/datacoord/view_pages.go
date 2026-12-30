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

package datacoord

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Zero is an illegal protobuf tag. Small historical and new DataViews remain
// regular protobufs. A large snapshot is published by a single root write,
// while its chunks live under sibling prefix coord/dv-chunk/ so DataView
// scans and watches on coord/dv/ never visit chunk pages.
const (
	viewPageMagic   = "\x00DV1"
	retiredViewRoot = "\x00DV-GC"
	viewPageBytes   = metastore.DataCoordMetadataPageBytes
	viewChunkRoot   = "coord/dv-chunk"
)

func viewChunkBasePrefix(viewKeyOrPrefix string) string {
	return viewChunkRoot + strings.TrimPrefix(viewKeyOrPrefix, metastore.DataViewType.Root)
}

func viewChunkKeyPrefix(viewKey string) string {
	return viewChunkBasePrefix(viewKey) + "/chunk/"
}

func (kc *Catalog) prepareDataView(ctx context.Context, v *viewpb.DataViewOfCollection) (string, string, string, error) {
	if v == nil || v.GetDataVersion() == nil {
		return "", "", "", merr.WrapErrServiceInternalMsg("datacoord catalog: nil DataView or DataVersion")
	}
	key, err := recordKey(metastore.DataViewType, metastore.DataViewType.Coordinate(v))
	if err != nil {
		return "", "", "", err
	}
	value, err := proto.MarshalOptions{Deterministic: true}.Marshal(v)
	if err != nil || len(value) <= viewPageBytes {
		return key, string(value), "", err
	}
	digest := sha256.Sum256(value)
	prefix := viewChunkKeyPrefix(key) + hex.EncodeToString(digest[:]) + "/"
	for start := 0; start < len(value); start += viewPageBytes {
		if err := kc.MetaKv.Save(ctx, prefix+strconv.Itoa(start/viewPageBytes), string(value[start:min(len(value), start+viewPageBytes)])); err != nil {
			kc.cleanupOrphanViewChunks(ctx, "", "", prefix)
			return "", "", "", err
		}
	}
	root := binary.BigEndian.AppendUint64([]byte(viewPageMagic), uint64(len(value)))
	return key, string(append(root, digest[:]...)), prefix, nil
}

func (kc *Catalog) cleanupOrphanViewChunks(ctx context.Context, viewKey, viewValue, chunkPrefix string) {
	if chunkPrefix == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if viewKey != "" {
		got, loadErr := kc.MetaKv.Load(cleanupCtx, viewKey)
		if !errors.Is(loadErr, merr.ErrIoKeyNotFound) && (loadErr != nil || got == viewValue) {
			return
		}
	}
	_ = kc.MetaKv.RemoveWithPrefix(cleanupCtx, chunkPrefix)
}

func (kc *Catalog) readViewPagesAt(ctx context.Context, key string, root []byte, revision int64) ([]byte, error) {
	if len(root) != len(viewPageMagic)+8+sha256.Size {
		return nil, merr.WrapErrDataIntegrityMsg("invalid paged DataView root at %s", key)
	}
	size := binary.BigEndian.Uint64(root[len(viewPageMagic):])
	digest := root[len(viewPageMagic)+8:]
	if size <= viewPageBytes {
		return nil, merr.WrapErrDataIntegrityMsg("invalid paged DataView key or size at %s", key)
	}
	prefix := viewChunkKeyPrefix(key) + hex.EncodeToString(digest) + "/"
	numPages := (size + viewPageBytes - 1) / viewPageBytes
	var data []byte
	if scanner, ok := kc.MetaKv.(pageScanner); ok {
		pages := make([][]byte, numPages)
		seen := make([]bool, numPages)
		after := ""
		for {
			var last string
			rev, more, err := scanner.WalkPrefixPage(ctx, prefix, after, 0, revision, func(k, v []byte) error {
				last = string(k)
				rel := strings.TrimPrefix(last, prefix)
				idx, parseErr := strconv.ParseUint(rel, 10, 64)
				if parseErr != nil || idx >= numPages || seen[idx] {
					return merr.WrapErrDataIntegrityMsg("unexpected DataView page key %s for %s", last, key)
				}
				wantLen := min(uint64(viewPageBytes), size-idx*viewPageBytes)
				if uint64(len(v)) != wantLen {
					return merr.WrapErrDataIntegrityMsg("incorrect DataView page length at %s", key)
				}
				pages[idx] = slices.Clone(v)
				seen[idx] = true
				return nil
			})
			if err != nil {
				return nil, err
			}
			if revision == 0 {
				revision = rev
			}
			if !more || last == "" {
				break
			}
			after = last
		}
		data = make([]byte, 0, size)
		for i := uint64(0); i < numPages; i++ {
			if !seen[i] {
				return nil, merr.WrapErrDataIntegrityMsg("missing DataView page %d at %s", i, key)
			}
			data = append(data, pages[i]...)
		}
	} else {
		data = make([]byte, 0, size)
		for offset := uint64(0); offset < size; {
			value, err := kc.MetaKv.Load(ctx, prefix+strconv.FormatUint(offset/viewPageBytes, 10))
			if err != nil {
				return nil, err
			}
			if uint64(len(value)) != min(uint64(viewPageBytes), size-offset) {
				return nil, merr.WrapErrDataIntegrityMsg("incorrect DataView page length at %s", key)
			}
			data = append(data, value...)
			offset += uint64(len(value))
		}
	}
	actual := sha256.Sum256(data)
	if string(actual[:]) != string(digest) {
		return nil, merr.WrapErrDataIntegrityMsg("paged DataView checksum mismatch at %s", key)
	}
	return data, nil
}

func (kc *Catalog) forgetRetiredDataView(ctx context.Context, key string) error {
	err := kc.MetaKv.MultiSaveAndRemove(ctx, nil, []string{key}, predicates.ValueEqual(key, retiredViewRoot))
	if errors.Is(err, predicates.ErrNotMet) {
		return nil
	}
	return err
}
