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

package dql

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func Test_ParseGuaranteeTs(t *testing.T) {
	strongTs := typeutil.Timestamp(0)
	boundedTs := typeutil.Timestamp(2)
	tsNow := tsoutil.ComposeTSByTime(time.Now())
	tsMax := tsoutil.ComposeTSByTime(time.Now())

	assert.Equal(t, tsMax, parseGuaranteeTs(strongTs, tsMax))
	ratio := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	assert.Equal(t, tsoutil.AddPhysicalDurationOnTs(tsMax, -ratio), parseGuaranteeTs(boundedTs, tsMax))
	assert.Equal(t, tsNow, parseGuaranteeTs(tsNow, tsMax))
}

func Test_ParseGuaranteeTsFromConsistency(t *testing.T) {
	strong := commonpb.ConsistencyLevel_Strong
	bounded := commonpb.ConsistencyLevel_Bounded
	eventually := commonpb.ConsistencyLevel_Eventually
	session := commonpb.ConsistencyLevel_Session
	customized := commonpb.ConsistencyLevel_Customized

	tsDefault := typeutil.Timestamp(0)
	tsEventually := typeutil.Timestamp(1)
	tsNow := tsoutil.ComposeTSByTime(time.Now())
	tsMax := tsoutil.ComposeTSByTime(time.Now())

	assert.Equal(t, tsMax, ParseGuaranteeTsFromConsistency(tsDefault, tsMax, strong))
	ratio := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	assert.Equal(t, tsoutil.AddPhysicalDurationOnTs(tsMax, -ratio), ParseGuaranteeTsFromConsistency(tsDefault, tsMax, bounded))
	assert.Equal(t, tsNow, ParseGuaranteeTsFromConsistency(tsNow, tsMax, session))
	assert.Equal(t, tsNow, ParseGuaranteeTsFromConsistency(tsNow, tsMax, customized))
	assert.Equal(t, tsEventually, ParseGuaranteeTsFromConsistency(tsDefault, tsMax, eventually))
}

func Test_NQLimit(t *testing.T) {
	paramtable.Init()
	assert.Nil(t, validateNQLimit(16384))
	assert.Nil(t, validateNQLimit(1))
	assert.Error(t, validateNQLimit(16385))
	assert.Error(t, validateNQLimit(0))
}

func Test_TopKLimit(t *testing.T) {
	paramtable.Init()
	assert.Nil(t, validateLimit(16384, false))
	assert.Nil(t, validateLimit(1, false))
	assert.Error(t, validateLimit(16385, false))
	assert.Error(t, validateLimit(0, false))
}

func Test_LargeTopKLimit(t *testing.T) {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().QuotaConfig.TopKLimit.Key, "100")
	paramtable.Get().Save(paramtable.Get().QuotaConfig.LargeTopKLimit.Key, "200")
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.TopKLimit.Key)
	defer paramtable.Get().Reset(paramtable.Get().QuotaConfig.LargeTopKLimit.Key)

	assert.Nil(t, validateLimit(100, false))
	assert.Error(t, validateLimit(101, false))

	assert.Nil(t, validateLimit(200, true))
	assert.Nil(t, validateLimit(150, true))
	assert.Error(t, validateLimit(201, true))
	assert.Error(t, validateLimit(0, true))
}

func TestFormatTimestamptzFieldsKeepsPublicAdapter(t *testing.T) {
	col := &schemapb.FieldData{Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
		Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{0}}},
	}}}
	require.NoError(t, FormatTimestamptzFields([]*schemapb.FieldData{col}, "UTC"))
	require.Equal(t, []string{"1970-01-01T00:00:00Z"}, col.GetScalars().GetStringData().GetData())
}
