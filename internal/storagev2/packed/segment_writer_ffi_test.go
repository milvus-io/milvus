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

package packed

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSegmentWriterBufferLimit(t *testing.T) {
	cfg := &SegmentWriterConfig{BufferSize: 8 << 20}
	require.Equal(t, "8388608", segmentWriterProperties(nil, cfg)[PropertyWriterBufferSize])
	cfg.BufferSize = 64 << 20
	require.Equal(t, "67108864", segmentWriterProperties(nil, cfg)[PropertyWriterBufferSize])
	cfg.BufferSize = 1 << 32
	require.Equal(t, "2147483647", segmentWriterProperties(nil, cfg)[PropertyWriterBufferSize])
	cfg.BufferSize = 0
	require.NotContains(t, segmentWriterProperties(nil, cfg), PropertyWriterBufferSize)
}
