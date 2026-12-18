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

package metastore

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestModelTypeRegistry(t *testing.T) {
	got, ok := ModelTypeOf(&model.SegmentChangeGroup{})
	require.True(t, ok)
	require.Same(t, SegmentGroupType, got)
	got, ok = ModelTypeOf(&indexpb.AnalyzeTask{})
	require.True(t, ok)
	require.Same(t, AnalyzeTaskType, got)
	_, ok = ModelTypeOf(model.SegmentChangeGroup{})
	require.False(t, ok, "only the registered Go type, a pointer, matches")

	require.True(t, SegmentGroupType.Registered())
	copied := *SegmentGroupType
	require.False(t, (&copied).Registered(), "a copy was not returned by RegisterModelType")
	require.False(t, (*ModelType)(nil).Registered())

	require.Equal(t, 2, SegmentGroupType.Depth())
	require.Equal(t, "datacoord-meta/segment-change-group", SegmentGroupType.Root())
}

// Test-only Go types, one per registration.
type (
	probe          struct{}
	probeA         struct{}
	probeB         struct{}
	probeSingleton struct{}
	probeTrailing  struct{}
)

// probeType returns a complete model type of Go type *T at layout whose
// coordinate has depth components.
func probeType[T any](layout string, depth int) ModelType {
	return ModelType{
		Layout:     layout,
		GoType:     reflect.TypeOf((*T)(nil)),
		Coordinate: func(v any) []string { _ = v.(*T); return make([]string, depth) },
		Marshal:    func(any) ([]byte, error) { return nil, nil },
		Unmarshal:  func([]string, []byte) (any, error) { return new(T), nil },
	}
}

// Registered once for the package's tests:
//
//	probe-test/dir/{}/a/{}     two kinds under one directory,
//	probe-test/dir/{}/b/{}     told apart by a literal
//	probe-test/singleton       a singleton
//	probe-test/x/{}/trailing   a literal after a component
var (
	probeAType         = RegisterModelType(probeType[probeA]("probe-test/dir/{}/a/{}", 2))
	probeBType         = RegisterModelType(probeType[probeB]("probe-test/dir/{}/b/{}", 2))
	probeSingletonType = RegisterModelType(probeType[probeSingleton]("probe-test/singleton", 0))
	probeTrailingType  = RegisterModelType(probeType[probeTrailing]("probe-test/x/{}/trailing", 1))
)

func TestRegisterModelType_Rejects(t *testing.T) {
	incomplete := probeType[probe]("probe/{}", 1)
	incomplete.Marshal = nil
	duplicate := probeType[probe]("probe/{}", 1)
	duplicate.GoType = SegmentGroupType.GoType
	notPointer := probeType[probe]("probe/{}", 1)
	notPointer.GoType = reflect.TypeOf(probe{})
	mismatched := probeType[probe]("probe/{}", 1)
	mismatched.GoType = reflect.TypeOf((*int)(nil))
	tests := []struct {
		name string
		t    ModelType
	}{
		{"incomplete", incomplete},
		{"empty layout", probeType[probe]("", 1)},
		{"absolute layout", probeType[probe]("/probe/{}", 1)},
		{"trailing slash", probeType[probe]("probe/{}/", 1)},
		{"empty segment", probeType[probe]("a//{}", 1)},
		{"dot segment", probeType[probe]("a/../{}", 1)},
		{"brace in a literal", probeType[probe]("a/{x}", 0)},
		{"component first", probeType[probe]("{}/a", 1)},
		{"Go type registered twice", duplicate},
		{"Go type not a pointer", notPointer},
		{"functions of another Go type", mismatched},
		{"coordinate of the wrong depth", probeType[probe]("probe/{}", 2)},
		{"inside another layout", probeType[probe](SegmentGroupType.Layout+"/x", 2)},
		{"directory of another layout", probeType[probe]("datacoord-meta/{}", 1)},
		{"same keys as another layout", probeType[probe]("datacoord-meta/segment-change-group/{}/{}", 2)},
		{"component over another's literal", probeType[probe]("probe-test/{}/{}", 2)},
		{"under another record", probeType[probe]("probe-test/dir/{}/a/{}/x/{}", 3)},
		{"directory of another record", probeType[probe]("probe-test/dir/{}/a", 1)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Panics(t, func() { RegisterModelType(tt.t) })
		})
	}
}

func TestModelType_Keys(t *testing.T) {
	tests := []struct {
		name      string
		typ       *ModelType
		record    []string
		key       string
		prefix    []string
		prefixKey string
	}{
		{
			"record and prefix", SegmentGroupType,
			[]string{"10", "7"},
			"datacoord-meta/segment-change-group/10/7",
			[]string{"10"},
			"datacoord-meta/segment-change-group/10/",
		},
		{
			"whole type", SegmentGroupType,
			[]string{"10", "7"},
			"datacoord-meta/segment-change-group/10/7",
			nil, "datacoord-meta/segment-change-group/",
		},
		{
			"literal between components", probeAType,
			[]string{"p", "c"},
			"probe-test/dir/p/a/c",
			[]string{"p"},
			"probe-test/dir/p/a/",
		},
		{
			"literal after a component", probeTrailingType,
			[]string{"p"},
			"probe-test/x/p/trailing",
			nil, "probe-test/x/",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			key, err := tt.typ.RecordKey(tt.record)
			require.NoError(t, err)
			require.Equal(t, tt.key, key)
			prefixKey, err := tt.typ.PrefixKey(tt.prefix)
			require.NoError(t, err)
			require.Equal(t, tt.prefixKey, prefixKey)
		})
	}

	key, err := probeSingletonType.RecordKey(nil)
	require.NoError(t, err)
	require.Equal(t, "probe-test/singleton", key)
	require.Equal(t, "probe-test/singleton", probeSingletonType.Root())
	_, err = probeSingletonType.PrefixKey(nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal, "a singleton has no prefix")

	for _, bad := range [][]string{{"10"}, {"10", "7", "1"}, {"10", ""}, {"10", "a/b"}, {"10", ".."}} {
		_, err := SegmentGroupType.RecordKey(bad)
		require.ErrorIs(t, err, merr.ErrServiceInternal, "%q", bad)
	}
	_, err = SegmentGroupType.PrefixKey([]string{"10", "7"})
	require.ErrorIs(t, err, merr.ErrServiceInternal, "a full coordinate is not a prefix")
}

func TestModelType_MatchKey(t *testing.T) {
	tests := []struct {
		name  string
		typ   *ModelType
		key   string
		match KeyMatch
		coord []string
	}{
		{"record", SegmentGroupType, "datacoord-meta/segment-change-group/10/7", KeyRecord, []string{"10", "7"}},
		{"too deep", SegmentGroupType, "datacoord-meta/segment-change-group/10/7/1", KeyMalformed, nil},
		{"too shallow", SegmentGroupType, "datacoord-meta/segment-change-group/10", KeyMalformed, nil},
		{"empty component", SegmentGroupType, "datacoord-meta/segment-change-group/10/", KeyMalformed, nil},
		{"record between literals", probeAType, "probe-test/dir/p/a/c", KeyRecord, []string{"p", "c"}},
		{"sibling kind", probeAType, "probe-test/dir/p/b/c", KeyOther, nil},
		{"key under a record", probeAType, "probe-test/dir/p/a/c/x", KeyMalformed, nil},
		{"directory of records", probeAType, "probe-test/dir/p/a", KeyMalformed, nil},
		{"unknown sibling kind", probeTrailingType, "probe-test/x/p/newer-kind", KeyOther, nil},
		{"unknown sibling directory", probeTrailingType, "probe-test/x/p/newer-kind/1", KeyOther, nil},
		{"malformed trailing record", probeTrailingType, "probe-test/x/p/trailing/1", KeyMalformed, nil},
		{"singleton", probeSingletonType, "probe-test/singleton", KeyRecord, []string{}},
		{"slash in last component", PrivilegeGroupType, "root-coord/privilege-group/historical/group", KeyRecord, []string{"historical/group"}},
		{"empty last component", PrivilegeGroupType, "root-coord/privilege-group/", KeyMalformed, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			coord, match := tt.typ.MatchKey(tt.key)
			require.Equal(t, tt.match, match)
			if tt.coord != nil {
				require.Equal(t, tt.coord, coord)
			}
		})
	}
}
