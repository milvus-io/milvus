// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License.

package hardware

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/containerd/cgroups/v3"
	"github.com/containerd/cgroups/v3/cgroup2"
	"github.com/stretchr/testify/require"
)

func TestCgroupV2ProcessMemoryLimit(t *testing.T) {
	for _, tc := range []struct {
		name, group string
	}{
		{"private_namespace", "/"},
		{"host_namespace", "/kubepods/pod/container"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("MEM_LIMIT", "")
			defer mockey.Mock(cgroups.Mode).IncludeCurrentGoRoutine().Return(cgroups.Unified).Build().UnPatch()

			// Keep the real cgroup2 stat reader, but mount a fixture in place of /sys/fs/cgroup.
			root := t.TempDir()
			var load func(string, ...cgroup2.InitOpts) (*cgroup2.Manager, error)
			withMountpoint := func(group string, opts ...cgroup2.InitOpts) (*cgroup2.Manager, error) {
				return load(group, append(opts, cgroup2.WithMountpoint(root))...)
			}
			defer mockey.Mock(cgroup2.Load).IncludeCurrentGoRoutine().Origin(&load).To(withMountpoint).Build().UnPatch()

			if tc.group != "/" {
				// The host root exposes the controller but has no memory.max.
				require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("memory"), 0o600))
			}
			dir := filepath.Join(root, tc.group)
			require.NoError(t, os.MkdirAll(dir, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup.controllers"), []byte("memory"), 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte("17179869184"), 0o600))

			defer mockey.Mock(cgroup2.NestedGroupPath).IncludeCurrentGoRoutine().Return(tc.group, nil).Build().UnPatch()
			limit, err := getContainerMemLimit()
			require.NoError(t, err)
			require.Equal(t, uint64(16<<30), limit)
		})
	}
}

func TestCgroupV2PathError(t *testing.T) {
	t.Setenv("MEM_LIMIT", "")
	defer mockey.Mock(cgroups.Mode).IncludeCurrentGoRoutine().Return(cgroups.Unified).Build().UnPatch()
	defer mockey.Mock(cgroup2.NestedGroupPath).IncludeCurrentGoRoutine().Return("", os.ErrPermission).Build().UnPatch()

	_, err := getContainerMemLimit()
	require.ErrorIs(t, err, os.ErrPermission)

	// An explicit limit must not depend on access to /proc/self/cgroup.
	t.Setenv("MEM_LIMIT", "8Gi")
	limit, err := getContainerMemLimit()
	require.NoError(t, err)
	require.Equal(t, uint64(8<<30), limit)
}
