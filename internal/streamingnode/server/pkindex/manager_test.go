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

package pkindex

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestParamsFromConfig(t *testing.T) {
	paramtable.Init()
	p := ParamsFromConfig()
	assert.Equal(t, 12*time.Hour, p.ReuploadAfter, "half of the grace window of the garbage collection")
	assert.Equal(t, time.Second, p.BackoffBase)
	assert.Equal(t, 60*time.Second, p.MaxBackoff)
	assert.EqualValues(t, 64<<20, p.ActiveBytes)
	assert.Equal(t, 12, p.MaxActiveL0Files)
	assert.EqualValues(t, 2<<30, p.TailBytes)
	assert.EqualValues(t, 8<<30, p.SoftWatermark)
	assert.EqualValues(t, 32<<20, p.MemTableSize)
}

// TestNewManagerWithoutACommitterPanics checks that a Manager needs a
// Committer: an index that can not commit is never recovered.
func TestNewManagerWithoutACommitterPanics(t *testing.T) {
	assert.Panics(t, func() { NewManager(ManagerConfig{}) })
}

func TestParamsFromConfigClampsNegativeSizes(t *testing.T) {
	assert.Zero(t, nonNegativeUint64(-1))
	assert.Zero(t, nonNegativeUint64(0))
	assert.Equal(t, uint64(42), nonNegativeUint64(42))
	assert.Zero(t, nonNegativeInt(-1))
	assert.Zero(t, nonNegativeInt(0))
	assert.Equal(t, 12, nonNegativeInt(12))

	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.PKIndexHandoverActiveBytes.Key, "-1")
	defer params.Reset(params.StreamingCfg.PKIndexHandoverActiveBytes.Key)
	assert.Zero(t, ParamsFromConfig().ActiveBytes)

	params.Save(params.StreamingCfg.PKIndexHandoverMaxActiveL0Files.Key, "-5")
	defer params.Reset(params.StreamingCfg.PKIndexHandoverMaxActiveL0Files.Key)
	assert.Zero(t, ParamsFromConfig().MaxActiveL0Files)
}
