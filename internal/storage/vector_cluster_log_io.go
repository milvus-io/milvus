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

package storage

import (
	"context"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// WithVectorClusterRows requests a cluster-aware writer that persists row-aligned
// cluster statistics alongside physical insert chunks.
func WithVectorClusterRows() RwOption {
	return func(opts *rwOptions) { opts.clusterRows = true }
}

func (o *rwOptions) readClusterBlob(ctx context.Context, key string) ([]byte, error) {
	if o.downloader == nil {
		return packed.ReadFile(o.storageConfig, key)
	}
	blobs, err := o.downloader(ctx, []string{key})
	if err != nil {
		return nil, err
	}
	if len(blobs) != 1 {
		return nil, merr.WrapErrDataIntegrityMsg("missing cluster object %q", key)
	}
	return blobs[0], nil
}

func (o *rwOptions) writeClusterBlob(ctx context.Context, key string, data []byte) error {
	if o.uploader != nil {
		return o.uploader(ctx, map[string][]byte{key: data})
	}
	return packed.WriteFile(o.storageConfig, key, data)
}
