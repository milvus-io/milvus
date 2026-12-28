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

package propagationimport

import (
	"flag"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestImportBackupSelection(t *testing.T) {
	for _, tc := range []struct {
		name, filter    string
		backups, v2, v3 int
	}{
		{"excluded", "^TestFlush$", 0, 0, 0},
		{"selected", "^TestBackup$", 4, 8, 10},
		{"all", "", 4, 8, 10},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := flag.Lookup("testify.m").Value.String()
			t.Cleanup(func() { require.NoError(t, flag.Set("testify.m", old)) })
			require.NoError(t, flag.Set("testify.m", tc.filter))

			var backups int
			imports := make(map[int]int)
			runImportMatrix(t, func(group, first *testing.T, protocol int, source bool) importTarget {
				backups++
				prefix := fmt.Sprintf("%s/protocol%d/source=%t", t.Name(), protocol, source)
				require.Equal(first, prefix, group.Name())
				return func(t *testing.T, encrypted bool, stage string) {
					require.Equal(t, fmt.Sprintf("%s/target=%t/fault=%s/TestBackup", prefix, encrypted, stage), t.Name())
					imports[protocol]++
				}
			})
			require.Equal(t, tc.backups, backups)
			require.Equal(t, tc.v2, imports[2])
			require.Equal(t, tc.v3, imports[3])
		})
	}
}
