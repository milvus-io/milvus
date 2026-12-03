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

package analyzecgowrapper

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestClusterOwnershipAcrossBatches(t *testing.T) {
	centers := &clusteringpb.ClusteringCentroidsStats{}
	for _, x := range []float32{0, 10} {
		centers.Centroids = append(centers.Centroids, &schemapb.VectorField{
			Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{x}}},
		})
	}
	raw, err := proto.Marshal(centers)
	require.NoError(t, err)
	matcher, err := OpenClusterOwnership(raw, schemapb.DataType_FloatVector, "L2", TestClusterBackend())
	if errors.Is(err, merr.ErrSegcoreUnsupported) {
		t.Skip("clustering backend is unavailable")
	}
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, matcher.Close()) })
	clear(raw) // The matcher must own the frozen centroids after Open returns.

	encode := func(values ...float32) []byte {
		var result []byte
		for _, x := range values {
			result = binary.LittleEndian.AppendUint32(result, math.Float32bits(x))
		}
		return result
	}
	hits, err := matcher.Measure(encode(1, 5, 9), []uint32{0, 1, 0})
	require.NoError(t, err)
	require.Equal(t, []byte{1, 1, 0}, hits)
	_, err = matcher.Measure(encode(10), []uint32{2})
	require.Error(t, err)
	_, err = matcher.Measure(encode(0), []uint32{0, 1})
	require.Error(t, err)
	// Chunk readers may return a byte range starting at an unaligned address.
	chunk := append([]byte{0}, encode(9, 1)...)
	hits, err = matcher.Measure(chunk[1:], []uint32{1, 1})
	require.NoError(t, err)
	require.Equal(t, []byte{1, 0}, hits)
	hits, err = matcher.Measure(nil, nil)
	require.NoError(t, err)
	require.Empty(t, hits)
	require.NoError(t, matcher.Close())
	_, err = matcher.Measure(encode(1), []uint32{0})
	require.Error(t, err)
}

func TestNilClusterOwnership(t *testing.T) {
	var owner *ClusterOwnership
	require.NoError(t, owner.Close())
	_, err := owner.Measure(nil, nil)
	require.Error(t, err)
}
