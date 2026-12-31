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

package taskcommon

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestProperties_AppendType_AllValidTypes(t *testing.T) {
	assert.Contains(t, TypeList, PKScanSort)
	assert.Contains(t, TypeList, PKPlanSplit)
	assert.Contains(t, TypeList, PKRangeMerge)
	for _, tt := range TypeList {
		t.Run(tt, func(t *testing.T) {
			props := NewProperties(nil)
			props.AppendTaskID(1)
			props.AppendType(tt)
			taskType, err := props.GetTaskType()
			assert.NoError(t, err)
			assert.Equal(t, tt, taskType)
		})
	}
}

func TestProperties_AppendType_InvalidType(t *testing.T) {
	props := NewProperties(nil)
	props.AppendTaskID(1)
	props.AppendType("InvalidType")
	assert.Equal(t, TypeNone, props[TypeKey])
}

func TestProperties_GetTaskType_Missing(t *testing.T) {
	props := NewProperties(nil)
	props.AppendTaskID(1)
	_, err := props.GetTaskType()
	assert.Error(t, err)
}

func TestProperties_GetTaskType_Unrecognized(t *testing.T) {
	props := NewProperties(map[string]string{
		TypeKey:   "UnknownType",
		TaskIDKey: "1",
	})
	taskType, err := props.GetTaskType()
	assert.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	assert.Equal(t, "UnknownType", taskType)
}

func TestProperties_CollectionLabels(t *testing.T) {
	t.Run("append and get", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendCollectionName("docs")
		props.AppendDatabaseID(7)
		props.AppendDatabaseName("analytics")
		assert.Equal(t, "docs", props[CollectionNameKey])
		assert.Equal(t, "7", props[DatabaseIDKey])
		assert.Equal(t, "analytics", props[DatabaseNameKey])
		assert.Equal(t, "docs", props.GetCollectionName())
		assert.Equal(t, int64(7), props.GetDatabaseID())
		assert.Equal(t, "analytics", props.GetDatabaseName())
	})

	t.Run("missing reads as zero values", func(t *testing.T) {
		props := NewProperties(nil)
		assert.Equal(t, "", props.GetCollectionName())
		assert.Equal(t, int64(0), props.GetDatabaseID())
		assert.Equal(t, "", props.GetDatabaseName())
	})

	t.Run("invalid database ID reads as zero", func(t *testing.T) {
		props := NewProperties(map[string]string{DatabaseIDKey: "not_a_number"})
		assert.Equal(t, int64(0), props.GetDatabaseID())
	})
}

func TestProperties_CollectionID(t *testing.T) {
	t.Run("append and get", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendCollectionID(123456789)
		assert.Equal(t, "123456789", props[CollectionIDKey])
		collectionID, err := props.GetCollectionID()
		assert.NoError(t, err)
		assert.Equal(t, int64(123456789), collectionID)
	})

	t.Run("get missing returns error", func(t *testing.T) {
		props := NewProperties(nil)
		_, err := props.GetCollectionID()
		assert.Error(t, err)
	})

	t.Run("get invalid returns error", func(t *testing.T) {
		props := NewProperties(map[string]string{
			CollectionIDKey: "not_a_number",
		})
		_, err := props.GetCollectionID()
		assert.Error(t, err)
	})

	t.Run("zero value round-trip", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendCollectionID(0)
		assert.Equal(t, "0", props[CollectionIDKey])
		collectionID, err := props.GetCollectionID()
		assert.NoError(t, err)
		assert.Equal(t, int64(0), collectionID)
	})

	t.Run("negative value round-trip", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendCollectionID(-1)
		collectionID, err := props.GetCollectionID()
		assert.NoError(t, err)
		assert.Equal(t, int64(-1), collectionID)
	})
}

func TestProperties_CostFields(t *testing.T) {
	t.Run("append and get", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendCostTime(123)
		props.AppendCostCPUNum(4)

		assert.Equal(t, int64(123), props.GetCostTime())
		assert.Equal(t, int64(4), props.GetCostCPUNum())
	})

	t.Run("missing keys", func(t *testing.T) {
		props := NewProperties(nil)
		assert.Equal(t, int64(0), props.GetCostTime())
		assert.Equal(t, int64(0), props.GetCostCPUNum())
	})

	t.Run("invalid values", func(t *testing.T) {
		props := NewProperties(map[string]string{
			CostTimeKey:   "abc",
			CostCPUNumKey: "xyz",
		})
		assert.Equal(t, int64(0), props.GetCostTime())
		assert.Equal(t, int64(0), props.GetCostCPUNum())
	})
}

func TestProperties_TaskResource(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendTaskID(1)
		props.AppendTaskResource(Resource{CPU: 2, Memory: 1 << 30})

		assert.Equal(t, "2", props[CPUKey])
		assert.Equal(t, "1073741824", props[MemoryKey])

		resource, err := props.GetTaskResource()
		assert.NoError(t, err)
		assert.Equal(t, Resource{CPU: 2, Memory: 1 << 30}, resource)
	})

	t.Run("zero round trip", func(t *testing.T) {
		props := NewProperties(nil)
		props.AppendTaskID(1)
		props.AppendTaskResource(Resource{})

		resource, err := props.GetTaskResource()
		assert.NoError(t, err)
		assert.True(t, resource.IsZero())
	})

	// A coordinator that predates the keys sends neither. CreateTask converts
	// the empty estimate from its scalar slot at the RPC boundary.
	t.Run("both keys absent use legacy estimate", func(t *testing.T) {
		props := NewProperties(map[string]string{TaskIDKey: "1"})
		resource, err := props.GetTaskResource()
		assert.NoError(t, err)
		assert.Equal(t, Resource{}, resource)
	})

	t.Run("partial resource is malformed", func(t *testing.T) {
		for _, key := range []string{CPUKey, MemoryKey} {
			props := Properties{TaskIDKey: "1", CPUKey: "2", MemoryKey: "1024"}
			delete(props, key)
			_, err := props.GetTaskResource()
			assert.ErrorIs(t, err, merr.ErrServiceInternal)
			assert.ErrorContains(t, err, key)
		}
	})

	t.Run("unparsable values", func(t *testing.T) {
		for _, key := range []string{CPUKey, MemoryKey} {
			props := Properties{TaskIDKey: "1", CPUKey: "2", MemoryKey: "1024"}
			props[key] = "abc"
			_, err := props.GetTaskResource()
			assert.ErrorIs(t, err, merr.ErrServiceInternal)
			assert.ErrorIs(t, err, strconv.ErrSyntax)
			assert.ErrorContains(t, err, key)
		}
	})
}

func TestProperties_NegativeTaskResource(t *testing.T) {
	for _, resource := range []Resource{{CPU: -1, Memory: 1024}, {CPU: 1, Memory: -1}} {
		props := NewProperties(nil)
		props.AppendTaskResource(resource)
		_, err := props.GetTaskResource()
		assert.ErrorIs(t, err, merr.ErrServiceInternal)
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	}
}
