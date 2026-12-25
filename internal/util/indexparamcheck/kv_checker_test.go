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

package indexparamcheck

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestKVChecker(t *testing.T) {
	c := newKVChecker()
	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	assert.NoError(t, c.CheckValidDataType(IndexKV, pk))
	assert.ErrorIs(t, c.CheckValidDataType(IndexKV, &schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int64}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, c.CheckValidDataType(IndexKV, &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, c.CheckValidDataType(IndexKV, &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int32}), merr.ErrParameterInvalid)
	vc := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar}
	assert.NoError(t, c.CheckValidDataType(IndexKV, vc))
	assert.False(t, IsSegmentLevelIndex(IndexKV))
	assert.True(t, IsSegmentLevelIndex(IndexINVERTED))
	assert.ErrorIs(t, ValidateMmapIndexParams(IndexKV, map[string]string{common.MmapEnabledKey: "true"}), merr.ErrParameterInvalid)

	// Valid CheckTrain with unique=true (including bool casing).
	assert.NoError(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
		common.IndexTypeKey:   IndexKV,
		common.IndexUniqueKey: "true",
	}))
	assert.NoError(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
		common.IndexTypeKey:   IndexKV,
		common.IndexUniqueKey: "TRUE",
	}))

	// Missing unique, unique=false, invalid bool unique.
	assert.ErrorIs(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
		common.IndexTypeKey: IndexKV,
	}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
		common.IndexTypeKey:   IndexKV,
		common.IndexUniqueKey: "false",
	}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
		common.IndexTypeKey:   IndexKV,
		common.IndexUniqueKey: "invalid",
	}), merr.ErrParameterInvalid)

	// Extra params (including mmap.enabled=false and visible) rejected.
	for _, extra := range []struct {
		k, v string
	}{
		{common.MmapEnabledKey, "true"},
		{common.MmapEnabledKey, "false"},
		{common.IndexVisibleKey, "true"},
		{common.IndexVisibleKey, "false"},
		{"foo", "bar"},
	} {
		assert.ErrorIs(t, c.CheckTrain(schemapb.DataType_Int64, schemapb.DataType_None, map[string]string{
			common.IndexTypeKey:   IndexKV,
			common.IndexUniqueKey: "true",
			extra.k:               extra.v,
		}), merr.ErrParameterInvalid, "extra param %s=%s should be rejected", extra.k, extra.v)
	}

	checker, err := GetIndexCheckerMgrInstance().GetChecker(IndexKV)
	assert.NoError(t, err)
	assert.NotNil(t, checker)
	assert.False(t, IsScalarIndexType(IndexKV))

	// Old PRIMARY_KEY type is no longer registered.
	_, err = GetIndexCheckerMgrInstance().GetChecker("PRIMARY_KEY")
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestValidateUniqueIndexParams(t *testing.T) {
	// KV cases
	assert.NoError(t, ValidateUniqueIndexParams(IndexKV, map[string]string{common.IndexUniqueKey: "true"}))
	assert.NoError(t, ValidateUniqueIndexParams(IndexKV, map[string]string{common.IndexUniqueKey: "TRUE"}))
	assert.ErrorIs(t, ValidateUniqueIndexParams(IndexKV, map[string]string{}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, ValidateUniqueIndexParams(IndexKV, map[string]string{common.IndexUniqueKey: "false"}), merr.ErrParameterInvalid)
	assert.ErrorIs(t, ValidateUniqueIndexParams(IndexKV, map[string]string{common.IndexUniqueKey: "not_a_bool"}), merr.ErrParameterInvalid)

	// Non-KV cases
	for _, idxType := range []IndexType{IndexINVERTED, IndexSTLSORT, AutoIndex, "HNSW", ""} {
		assert.NoError(t, ValidateUniqueIndexParams(idxType, map[string]string{}))
		assert.ErrorIs(t, ValidateUniqueIndexParams(idxType, map[string]string{common.IndexUniqueKey: "true"}), merr.ErrParameterInvalid)
		assert.ErrorIs(t, ValidateUniqueIndexParams(idxType, map[string]string{common.IndexUniqueKey: "false"}), merr.ErrParameterInvalid)
		assert.ErrorIs(t, ValidateUniqueIndexParams(idxType, map[string]string{common.IndexUniqueKey: "invalid"}), merr.ErrParameterInvalid)
	}
}
