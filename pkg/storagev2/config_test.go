// Copyright 2026 Zilliz
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storagev2

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
)

func TestStoragePropertiesTalonStageGating(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cfg      *indexpb.StorageConfig
		wantMode string
	}{
		{
			name: "legacy zero stage mask enables talon",
			cfg: &indexpb.StorageConfig{
				StorageType: "remote",
				TalonMode:   2,
			},
			wantMode: "2",
		},
		{
			name: "all stages mask enables talon",
			cfg: &indexpb.StorageConfig{
				StorageType:        "remote",
				TalonMode:          2,
				TalonEnabledStages: common.TalonStagesAll,
			},
			wantMode: "2",
		},
		{
			name: "scoped stage mask disables talon for unscoped properties",
			cfg: &indexpb.StorageConfig{
				StorageType:        "remote",
				TalonMode:          2,
				TalonEnabledStages: common.TalonStageLoadOpen,
			},
			wantMode: "0",
		},
		{
			name: "local storage always disables talon",
			cfg: &indexpb.StorageConfig{
				StorageType:        "local",
				TalonMode:          2,
				TalonEnabledStages: common.TalonStagesAll,
			},
			wantMode: "0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			props := StorageProperties(tc.cfg)
			require.Equal(t, tc.wantMode, props["fs.talon.mode"])
		})
	}
}
