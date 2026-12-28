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

package snapshotio

import (
	"context"
	"unsafe"

	"github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/snapshotio/internal/native"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	storageV2 int64 = 2
	storageV3 int64 = 3
)

// ProjectNativeManifestFiles projects a borrowed, non-nil LoonManifest from the
// same milvus-storage ABI into Go-owned file paths. The caller retains ownership
// and frees the handle after this call returns.
func ProjectNativeManifestFiles(handle unsafe.Pointer, manifestPath string) (*format.NativeManifestFiles, error) {
	return native.ProjectManifestFiles(handle, manifestPath)
}

// DecodeManifest decodes one native manifest without performing storage I/O.
// basePath is the original segment base key, not the manifest object's directory.
// The decoder must resolve native relative paths (including partition LOBs) into
// complete keys and return Go-owned values. It must support the same historical
// formats as milvus-storage. ManifestFile is set by the reader, not the decoder.
// Decoding uses the backup/restore serde API; live reads and writes keep transactions.
func DecodeManifest(data []byte, basePath string) (*format.NativeManifestFiles, error) {
	return native.DecodeManifest(data, basePath)
}

// ManifestReader resolves one pinned native manifest into Go-owned references.
type ManifestReader func(context.Context, string) (*format.NativeManifestFiles, error)

func unmarshalManifestPath(descriptor string) (string, int64, error) {
	base, version, err := storagev2.UnmarshalManifestPath(descriptor)
	if err != nil {
		return "", 0, merr.WrapErrDataIntegrity(err, "invalid manifest descriptor")
	}
	return base, version, nil
}

func readManifestBytes(ctx context.Context, src *objectStoreIO, bucket, sourceMetadataURI, descriptor string, includeStats bool) (*format.NativeManifestFiles, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	base, version, err := unmarshalManifestPath(descriptor)
	if err != nil {
		return nil, err
	}
	if base == "" || version < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("manifest inventory requires a base and pinned revision")
	}
	if sourceIdentity, completeSourceURI, err := format.ParseSnapshotURIIdentity(sourceMetadataURI); err != nil {
		return nil, err
	} else if completeSourceURI {
		if err := format.ValidateSnapshotURIIdentity(sourceIdentity, base); err != nil {
			return nil, err
		}
	}
	if err := format.ValidateSnapshotObjectPathForBucket("native manifest base", base, bucket); err != nil {
		return nil, err
	}
	if version == 0 {
		return &format.NativeManifestFiles{}, nil
	}
	base = format.NormalizeSnapshotObjectPath(base)
	key := storagev2.ManifestObjectPath(base, version)
	data, err := src.Read(ctx, key)
	if err != nil {
		return nil, merr.Wrap(err, "read pinned native manifest")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var files *format.NativeManifestFiles
	if includeStats {
		files, err = native.DecodeManifestWithStats(data, base)
	} else {
		files, err = DecodeManifest(data, base)
	}
	if err != nil {
		return nil, merr.Wrap(err, "decode pinned native manifest")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if files == nil {
		return nil, merr.WrapErrServiceInternalMsg("manifest decoder returned nil inventory")
	}
	files.ManifestFile = key
	return files, nil
}
