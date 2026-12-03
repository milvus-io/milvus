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

package compaction

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLogCorrectionsOncePerSet(t *testing.T) {
	ctx := context.Background()
	bad := []correction{{field: "L0Trigger", from: "1", to: "2"}}
	logCorrections(ctx, nil)
	require.True(t, logCorrections(ctx, bad))
	require.Equal(t, "L0Trigger:1->2", lastCorrections)
	require.False(t, logCorrections(ctx, bad))
	require.True(t, logCorrections(ctx, []correction{{field: "L0Trigger", from: "0", to: "2"}}))
	require.False(t, logCorrections(ctx, nil))
	require.Equal(t, "", lastCorrections)
}

func TestTargetFileSizeMinimum(t *testing.T) {
	for _, size := range []int64{1, minTargetFileSize - 1} {
		cfg, fixes := (Config{TargetFileSize: size}).normalize()
		require.Equal(t, minTargetFileSize, cfg.TargetFileSize)
		require.Contains(t, fixes, correction{field: "TargetFileSize", from: fmt.Sprint(size), to: fmt.Sprint(minTargetFileSize)})
	}
	for _, size := range []int64{minTargetFileSize, 128 << 20} {
		require.Equal(t, size, (Config{TargetFileSize: size}).normalized().TargetFileSize)
	}
}
