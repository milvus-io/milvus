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

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReconstructQueryOutputNames(t *testing.T) {
	t.Run("preserve repeated projections and append missing exports once", func(t *testing.T) {
		avg := &schemapb.FieldData{FieldName: "avg(val)"}
		result := &milvuspb.QueryResults{
			OutputFields: []string{"val", "val", "avg(val)", "avg(val)"},
			FieldsData: []*schemapb.FieldData{
				{FieldId: 101, FieldName: "val"},
				{FieldId: 101, FieldName: "val"},
				avg, avg,
				{FieldName: "score"},
				{FieldName: "rank"},
				{FieldName: "score"},
			},
		}
		reconstructStructFieldDataForQuery(result, testSchema())
		assert.Equal(t, []string{"val", "val", "avg(val)", "avg(val)", "score", "rank"}, result.OutputFields)
	})

	t.Run("stored fields need no name set", func(t *testing.T) {
		schema := testSchema()
		result := &milvuspb.QueryResults{
			OutputFields: []string{"val"},
			FieldsData:   []*schemapb.FieldData{{FieldId: 100, FieldName: "pk"}, {FieldId: 101, FieldName: "val"}},
		}
		allocs := testing.AllocsPerRun(100, func() {
			reconstructStructFieldDataForQuery(result, schema)
		})
		assert.Zero(t, allocs)
		assert.Equal(t, []string{"val"}, result.OutputFields)
	})
}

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
