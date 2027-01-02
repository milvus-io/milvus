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

package segmentload

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCreateStorageConfigTalonStages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mode   string
		stages string
		want   uint32
		mask   uint32
	}{
		{name: "all_reads", mode: "1", stages: "all", want: 1, mask: ^uint32(0)},
		{name: "small_reads", mode: "2", stages: "all", want: 2, mask: ^uint32(0)},
		{name: "load_open_only", mode: "1", stages: "load_open", want: 1, mask: 1},
		{name: "load_open_small_reads", mode: "2", stages: "load_open", want: 2, mask: 1},
		{name: "take_only", mode: "1", stages: "take", want: 1, mask: 4},
		{name: "take_and_metadata", mode: "2", stages: "load_open,manifest,take", want: 2, mask: 7},
		{name: "disabled", mode: "0", stages: "all", want: 0, mask: ^uint32(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := &paramtable.ComponentParam{}
			params.Init(paramtable.NewBaseTable(paramtable.SkipRemote(true), paramtable.SkipEnv(true), paramtable.Files(nil)))
			defer mockey.Mock(paramtable.Get).Return(params).Build().UnPatch()
			require.NoError(t, params.Save("common.storage.talon.mode", tc.mode))
			require.NoError(t, params.Save("common.storage.talon.enabledStages", tc.stages))
			require.NoError(t, params.Save("common.storage.talon.enableForExternalTable", "true"))
			require.NoError(t, params.Save("common.cloud.clusterId", "cluster-1"))
			for _, storageType := range []string{"remote", "local"} {
				require.NoError(t, params.Save(params.CommonCfg.StorageType.Key, storageType))
				config := packed.CreateStorageConfig()
				assert.Equal(t, tc.want, config.GetTalonMode(), storageType)
				assert.Equal(t, tc.mask, config.GetTalonEnabledStages(), storageType)
				assert.Equal(t, params.CommonCfg.TalonNamespace(), config.GetTalonNamespace(), storageType)
				assert.True(t, config.GetTalonEnableForExternalTable())
				assert.Equal(t, tc.mode, params.CommonCfg.StorageTalonMode.GetValue())
				packedConfig := packed.CreateStorageConfig()
				assert.Equal(t, tc.want, packedConfig.GetTalonMode())
				assert.Equal(t, tc.mask, packedConfig.GetTalonEnabledStages())
				assert.Equal(t, config.GetTalonNamespace(), packedConfig.GetTalonNamespace())
			}
		})
	}
}

func TestReadExternalFiles(t *testing.T) {
	storageConfig := &indexpb.StorageConfig{StorageType: "local"}
	extfs := packed.ExternalSpecContext{
		CollectionID: 100,
		Source:       "s3://bucket/source",
		Spec:         `{"format":"milvus-table"}`,
	}
	paths := []string{
		"s3://bucket/source/_delta/1",
		"files/insert_log/100/10/20/_delta/2",
	}

	var gotPaths []string
	var gotExtfs []packed.ExternalSpecContext
	patchRead := mockey.Mock(packed.ReadFileWithExternalSpec).
		To(func(sc *indexpb.StorageConfig, filePath string, ctx packed.ExternalSpecContext) ([]byte, error) {
			assert.Same(t, storageConfig, sc)
			gotPaths = append(gotPaths, filePath)
			gotExtfs = append(gotExtfs, ctx)
			return []byte("delta:" + filePath), nil
		}).Build()
	defer patchRead.UnPatch()

	data, err := readExternalFiles(context.Background(), storageConfig, extfs, paths)

	assert.NoError(t, err)
	assert.Equal(t, paths, gotPaths)
	assert.Equal(t, []packed.ExternalSpecContext{extfs, extfs}, gotExtfs)
	assert.Equal(t, [][]byte{
		[]byte("delta:s3://bucket/source/_delta/1"),
		[]byte("delta:files/insert_log/100/10/20/_delta/2"),
	}, data)
}
