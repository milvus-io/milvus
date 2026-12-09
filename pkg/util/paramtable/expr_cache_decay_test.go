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

package paramtable

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExprCacheAdmissionDecayInterval(t *testing.T) {
	params := &ComponentParam{}
	params.Init(NewBaseTable(SkipRemote(true), SkipEnv(true), Files(nil)))
	item := &params.QueryNodeCfg.ExprResCacheAdmissionDecayInterval
	require.Equal(t, int64(100000), item.GetAsInt64())
	for _, tc := range []struct {
		value string
		want  int64
	}{
		{"1", 1},
		{"200000", 200000},
		{"9223372036854775807", 9223372036854775807},
		{"0", 100000},
		{"-1", 100000},
		{"invalid", 100000},
		{"1.5", 100000},
		{"9223372036854775808", 100000},
	} {
		t.Run(tc.value, func(t *testing.T) {
			require.NoError(t, params.Save(item.Key, tc.value))
			require.Equal(t, tc.want, item.GetAsInt64())
		})
	}
	require.NoError(t, params.Reset(item.Key))
	require.Equal(t, int64(100000), item.GetAsInt64())
}
