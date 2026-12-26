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
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Zero is an illegal protobuf tag. Small historical and new DataViews remain
// regular protobufs. A large snapshot is published by a single root write.
const (
	viewPageMagic   = "\x00DV1"
	retiredViewRoot = "\x00DV-GC"
	viewPageBytes   = metastore.DataCoordMetadataPageBytes
)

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
	prefix := key + "/chunk/" + hex.EncodeToString(digest[:]) + "/"
	for start := 0; start < len(value); start += viewPageBytes {
		if err := kc.MetaKv.Save(ctx, prefix+strconv.Itoa(start/viewPageBytes), string(value[start:min(len(value), start+viewPageBytes)])); err != nil {
			if start > 0 {
				kc.cleanupOrphanViewChunks(ctx, "", "", prefix)
			}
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

func (kc *Catalog) readViewPages(ctx context.Context, key string, root []byte) ([]byte, error) {
	if len(root) != len(viewPageMagic)+8+sha256.Size {
		return nil, merr.WrapErrDataIntegrityMsg("invalid paged DataView root at %s", key)
	}
	size := binary.BigEndian.Uint64(root[len(viewPageMagic):])
	digest := root[len(viewPageMagic)+8:]
	if size <= viewPageBytes {
		return nil, merr.WrapErrDataIntegrityMsg("invalid paged DataView key or size at %s", key)
	}
	prefix := key + "/chunk/" + hex.EncodeToString(digest) + "/"
	var data []byte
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
