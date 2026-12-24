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

package spill

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
)

func TestSpillPreservesForeignLockAndDatabase(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		withDB  bool
	}{
		{"plain lock", "caller-owned", false},
		{"lock and database", "caller-owned", true},
		{"empty lock and database", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			node := filepath.Join(base, "101")
			require.NoError(t, os.Mkdir(node, 0o750))
			lock := filepath.Join(node, "LOCK")
			require.NoError(t, os.WriteFile(lock, []byte(tc.content), 0o600))
			data := filepath.Join(node, "db", "data")
			if tc.withDB {
				require.NoError(t, os.Mkdir(filepath.Dir(data), 0o750))
				require.NoError(t, os.WriteFile(data, []byte("original"), 0o600))
			}

			cleanIdleDatabases(base, filepath.Join(base, "102"))
			_, err := lockNodeDirectory(node)
			require.Error(t, err)
			require.NoFileExists(t, filepath.Join(node, spillOwnerMarker))
			content, err := os.ReadFile(lock)
			require.NoError(t, err)
			require.Equal(t, tc.content, string(content))
			if tc.withDB {
				content, err = os.ReadFile(data)
				require.NoError(t, err)
				require.Equal(t, "original", string(content))
			}
		})
	}
}

func TestSpillRejectsInvalidOwnershipFiles(t *testing.T) {
	for _, name := range []string{spillOwnerMarker, "LOCK"} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			node := filepath.Join(base, "101")
			lock, err := lockNodeDirectory(node)
			require.NoError(t, err)
			require.NoError(t, lock.Close())
			dir := filepath.Join(node, "db")
			require.NoError(t, os.Mkdir(dir, 0o750))
			path := filepath.Join(node, name)
			require.NoError(t, os.Remove(path))
			target := filepath.Join(base, "other")
			require.NoError(t, os.WriteFile(target, nil, 0o600))
			require.NoError(t, os.Symlink(target, path))

			cleanIdleDatabases(base, filepath.Join(base, "102"))
			_, err = lockNodeDirectory(node)
			require.Error(t, err)
			require.DirExists(t, dir)

			require.NoError(t, os.Remove(path))
			require.NoError(t, os.WriteFile(path, []byte("foreign"), 0o600))
			cleanIdleDatabases(base, filepath.Join(base, "102"))
			_, err = lockNodeDirectory(node)
			require.Error(t, err)
			require.DirExists(t, dir)
			content, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "foreign", string(content))
		})
	}
}

func TestConcurrentSpillDirectoryClaim(t *testing.T) {
	base := t.TempDir()
	node := filepath.Join(base, "101")
	locks := make(chan *pebble.Lock, 2)
	for range 2 {
		go func() {
			lock, _ := lockNodeDirectory(node)
			locks <- lock
		}()
	}
	first, second := <-locks, <-locks
	require.NotEqual(t, first == nil, second == nil)
	if first == nil {
		first = second
	}
	dir := filepath.Join(node, "db")
	require.NoError(t, os.Mkdir(dir, 0o750))
	cleanIdleDatabases(base, filepath.Join(base, "102"))
	require.DirExists(t, dir)
	require.NoError(t, first.Close())
	cleanIdleDatabases(base, filepath.Join(base, "102"))
	require.NoDirExists(t, dir)
	require.FileExists(t, filepath.Join(node, spillOwnerMarker))
}
