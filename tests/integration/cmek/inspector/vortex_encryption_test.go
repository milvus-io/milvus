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

package inspector

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVortexRejectsInvalidPostscript(t *testing.T) {
	for _, raw := range [][]byte{
		nil, []byte("PARE"),
		[]byte("\x01\x00\x00\x00VTXF"),
		[]byte("\x01\x00\xff\xffVTXF"),
		[]byte("\x00\x00\x00\x00\x01\x00\x04\x00VTXF"),
		[]byte("\xff\xff\xff\xff\x01\x00\x04\x00VTXF"),
	} {
		envelope, err := InspectVortex(raw, 1, 2)
		require.Error(t, err)
		require.Nil(t, envelope)
	}
}

func TestVortexRejectsInvalidSegmentRanges(t *testing.T) {
	data := make([]byte, 48)
	for _, tc := range []struct {
		start uint64
		size  uint32
	}{
		{0, 0}, {49, 1}, {1, 48}, {^uint64(0), 2}, {47, ^uint32(0)},
	} {
		_, err := vortexSegment(data, tc.start, tc.size)
		require.ErrorContains(t, err, "segment bounds")
	}
	got, err := vortexSegment(data, 16, 32)
	require.NoError(t, err)
	require.Len(t, got, 32)
}
